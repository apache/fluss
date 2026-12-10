/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.tablet;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Bounded native log forwarding that borrows the TabletServer's shared RPC client.
 *
 * <p>A deadline only completes the business result. Source payloads and admission remain owned
 * until the private native future terminates. This adapter never disconnects or closes the shared
 * client, and never replays submitted requests. Network bytes whose cleanup cannot be confirmed
 * remain charged for the configured retention period.
 */
@Internal
@ThreadSafe
public final class InternalLogWriteClient implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(InternalLogWriteClient.class);

    private final RpcClient rpcClient;
    private final InternalLogWriteConfig limits;
    private final LongSupplier nanoTime;
    private final ScheduledThreadPoolExecutor control;
    private final AtomicBoolean closing = new AtomicBoolean();
    private final CompletableFuture<Void> drained = new CompletableFuture<>();
    private final Object admissionLock = new Object();

    @GuardedBy("admissionLock")
    private int admittedRequests;

    @GuardedBy("admissionLock")
    @Nullable
    private Throwable cleanupFailure;

    @GuardedBy("admissionLock")
    private long activeBytes;

    @GuardedBy("admissionLock")
    private long unconfirmedNetworkBytes;

    @GuardedBy("admissionLock")
    private int timedOutRequests;

    @GuardedBy("admissionLock")
    private long timedOutBytes;

    // Only the control thread accesses endpoint state. Admission reserves at most one submission,
    // one timeout and one completion event per request, so cleanup events never compete for slots.
    private final Map<EndpointKey, EndpointState> endpoints = new HashMap<>();
    private boolean shutdownWhenDrained;

    /**
     * Borrows a server-owned RPC client without taking ownership of its connections or lifecycle.
     */
    public InternalLogWriteClient(RpcClient rpcClient, InternalLogWriteConfig limits) {
        this(rpcClient, limits, System::nanoTime);
    }

    @VisibleForTesting
    InternalLogWriteClient(
            RpcClient rpcClient, InternalLogWriteConfig limits, LongSupplier nanoTime) {
        this(
                rpcClient,
                limits,
                nanoTime,
                new ScheduledThreadPoolExecutor(
                        1, new ExecutorThreadFactory("kafka-log-forwarding")));
    }

    @VisibleForTesting
    InternalLogWriteClient(
            RpcClient rpcClient,
            InternalLogWriteConfig limits,
            LongSupplier nanoTime,
            ScheduledThreadPoolExecutor control) {
        this.rpcClient = checkNotNull(rpcClient);
        this.limits = checkNotNull(limits);
        this.nanoTime = checkNotNull(nanoTime);
        this.control = checkNotNull(control);
        control.setRemoveOnCancelPolicy(true);
        control.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    /** Returns the active byte budget for one physical server endpoint. */
    public long maxBytesPerEndpoint() {
        return limits.maxBytesPerEndpoint;
    }

    /** Includes space for framing and the largest timeout varint filled in at dispatch. */
    public static long estimatedFrameBytes(ProduceLogRequest request) {
        return (long) request.totalSize() + 32;
    }

    /**
     * Transfers ownership of a prepared payload and forwards its request before a monotonic
     * deadline.
     *
     * <p>The release callback is invoked exactly once, including admission rejection. Callers must
     * not mutate the request or payload after this call. The returned business future may finish
     * before payload release and must not be used as a signal to recycle the payload.
     */
    public CompletableFuture<ProduceLogResponse> produceLog(
            ServerNode node,
            ProduceLogRequest request,
            long deadlineNanos,
            Runnable releasePayload) {
        checkNotNull(releasePayload);
        final Attempt attempt;
        try {
            checkNotNull(node);
            checkNotNull(request);
            long bytes = estimatedFrameBytes(request);
            attempt = new Attempt(node, request, deadlineNanos, releasePayload, bytes);
        } catch (Throwable failure) {
            release(releasePayload);
            return FutureUtils.completedExceptionally(failure);
        }
        boolean rejected;
        synchronized (admissionLock) {
            rejected =
                    closing.get()
                            || cleanupFailure != null
                            || admittedRequests >= limits.maxRequests
                            || unconfirmedNetworkBytes >= limits.maxUnconfirmedNetworkBytes
                            || attempt.bytes * 2
                                    > limits.maxBytes - activeBytes - unconfirmedNetworkBytes;
            if (!rejected) {
                admittedRequests++;
                activeBytes += attempt.bytes * 2;
                // Closing cannot shut down the executor while an admitted request is unsettled.
                control.execute(() -> dispatch(attempt));
            }
        }
        if (rejected) {
            release(releasePayload);
            return FutureUtils.completedExceptionally(
                    new RejectedExecutionException(
                            "Kafka forwarding is closed or its request/cleanup budget is exhausted."));
        }
        return attempt.result;
    }

    /**
     * Stops admission and business waiting without closing the borrowed RPC client. Native
     * completions continue to release source data, including after a failed drain wait.
     */
    public void stop() {
        synchronized (admissionLock) {
            if (!closing.compareAndSet(false, true)) {
                return;
            }
            // Serialize stop with accepted submissions. Queued dispatches see closing and release
            // their payloads; submitted requests retain their source data until native completion.
            control.execute(
                    () -> {
                        for (EndpointState endpoint : new ArrayList<>(endpoints.values())) {
                            for (Attempt attempt : new ArrayList<>(endpoint.attempts)) {
                                cancelTimer(attempt);
                                attempt.result.completeExceptionally(
                                        new RejectedExecutionException(
                                                "Kafka forwarding is closing."));
                            }
                        }
                        shutdownWhenDrained = true;
                        completeDrain();
                    });
        }
    }

    /**
     * Stops forwarding and waits at most the configured timeout for source-data cleanup. The
     * TabletServer must close its shared RPC client before this wait if native requests are stuck.
     * A timed-out wait leaves the cleanup executor alive and can be retried after native
     * completion.
     */
    @Override
    public void close() throws Exception {
        stop();
        try {
            drained.get(limits.closeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException failure) {
            LOG.warn("Kafka forwarding stopped with source payload cleanup still pending.");
            throw failure;
        }
    }

    /** Returns whether every accepted payload has been released, for safe server shutdown. */
    public boolean arePayloadsReleased() {
        synchronized (admissionLock) {
            return admittedRequests == 0 && cleanupFailure == null;
        }
    }

    void registerMetrics(MetricGroup metrics) {
        metrics.gauge("kafka_forwarding_admitted_requests", this::admittedRequests);
        metrics.gauge("kafka_forwarding_unconfirmed_network_bytes", this::retainedNetworkBytes);
        metrics.gauge(
                "kafka_forwarding_source_cleanup_failed",
                () -> {
                    synchronized (admissionLock) {
                        return cleanupFailure == null ? 0 : 1;
                    }
                });
        metrics.gauge(
                "kafka_forwarding_active_bytes",
                () -> {
                    synchronized (admissionLock) {
                        return activeBytes;
                    }
                });
        metrics.gauge(
                "kafka_forwarding_timed_out_requests",
                () -> {
                    synchronized (admissionLock) {
                        return timedOutRequests;
                    }
                });
        metrics.gauge(
                "kafka_forwarding_timed_out_bytes",
                () -> {
                    synchronized (admissionLock) {
                        return timedOutBytes;
                    }
                });
    }

    @VisibleForTesting
    CompletableFuture<Void> checkTimeouts() {
        CompletableFuture<Void> checked = new CompletableFuture<>();
        control.execute(
                () -> {
                    for (EndpointState endpoint : new ArrayList<>(endpoints.values())) {
                        for (Attempt attempt : new ArrayList<>(endpoint.attempts)) {
                            if (attempt.deadlineNanos - nanoTime.getAsLong() <= 0) {
                                expire(attempt);
                            }
                        }
                    }
                    checked.complete(null);
                });
        return checked;
    }

    @VisibleForTesting
    long retainedNetworkBytes() {
        synchronized (admissionLock) {
            return unconfirmedNetworkBytes;
        }
    }

    @VisibleForTesting
    int admittedRequests() {
        synchronized (admissionLock) {
            return admittedRequests;
        }
    }

    private void dispatch(Attempt attempt) {
        if (closing.get()) {
            finish(attempt, null, new RejectedExecutionException("Kafka forwarding is closing."));
            return;
        }
        boolean cleanupBudgetExhausted;
        synchronized (admissionLock) {
            cleanupBudgetExhausted =
                    cleanupFailure != null
                            || unconfirmedNetworkBytes >= limits.maxUnconfirmedNetworkBytes
                            || activeBytes + unconfirmedNetworkBytes > limits.maxBytes;
        }
        if (cleanupBudgetExhausted) {
            finish(
                    attempt,
                    null,
                    new RejectedExecutionException(
                            "Kafka forwarding cleanup budget is exhausted."));
            return;
        }
        long remaining = attempt.deadlineNanos - nanoTime.getAsLong();
        if (remaining <= 0) {
            finish(
                    attempt,
                    null,
                    new TimeoutException("Kafka forwarding expired before submission."));
            return;
        }
        EndpointKey key = new EndpointKey(attempt.node);
        EndpointState endpoint = endpoints.get(key);
        if (attempt.bytes > limits.maxBytesPerEndpoint
                || endpoint != null
                        && (endpoint.attempts.size() >= limits.maxRequestsPerEndpoint
                                || attempt.bytes > limits.maxBytesPerEndpoint - endpoint.bytes)) {
            finish(
                    attempt,
                    null,
                    new RejectedExecutionException("Kafka forwarding endpoint window is full."));
            return;
        }
        if (endpoint == null) {
            endpoint = new EndpointState(key);
            endpoints.put(key, endpoint);
        }
        attempt.endpoint = endpoint;
        endpoint.attempts.add(attempt);
        endpoint.bytes += attempt.bytes;
        attempt.request.setTimeoutMs(
                (int)
                        Math.min(
                                Integer.MAX_VALUE,
                                Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))));
        attempt.timer = control.schedule(() -> expire(attempt), remaining, TimeUnit.NANOSECONDS);
        try {
            attempt.rawFuture =
                    checkNotNull(
                            rpcClient.sendRequest(
                                    attempt.node, ApiKeys.PRODUCE_LOG, attempt.request));
            attempt.rawFuture.whenComplete(
                    (response, failure) ->
                            control.execute(() -> onResponse(attempt, response, failure)));
        } catch (Throwable failure) {
            // The native client rejects synchronously before retaining the request. A future
            // returned by sendRequest is kept private so callers cannot fake native completion.
            finish(attempt, null, failure);
        }
    }

    private void onResponse(
            Attempt attempt, @Nullable ApiMessage response, @Nullable Throwable failure) {
        if (attempt.finished) {
            return;
        }
        if (failure != null) {
            // Native failure does not prove physical network-buffer cleanup. Charge only this
            // attempt, without resetting a connection also used by replication and other callers.
            retainUnconfirmedNetworkBytes(attempt.bytes);
            finish(attempt, null, failure);
        } else if (!(response instanceof ProduceLogResponse)) {
            Throwable invalid = new IllegalStateException("Unexpected native produce response.");
            finish(attempt, null, invalid);
        } else {
            finish(attempt, (ProduceLogResponse) response, null);
        }
    }

    private void retainUnconfirmedNetworkBytes(long bytes) {
        synchronized (admissionLock) {
            unconfirmedNetworkBytes += bytes;
        }
        // Retain only the charge. The source payload can be released as soon as the RPC finishes.
        control.schedule(
                () -> {
                    synchronized (admissionLock) {
                        unconfirmedNetworkBytes = Math.max(0L, unconfirmedNetworkBytes - bytes);
                    }
                },
                limits.unconfirmedNetworkBytesTtlMillis,
                TimeUnit.MILLISECONDS);
    }

    private void expire(Attempt attempt) {
        if (attempt.finished || attempt.rawFuture != null && attempt.rawFuture.isDone()) {
            return;
        }
        TimeoutException failure =
                new TimeoutException(
                        "Kafka forwarding request timed out; its write outcome may be unknown.");
        if (attempt.result.completeExceptionally(failure)) {
            attempt.timedOut = true;
            synchronized (admissionLock) {
                timedOutRequests++;
                timedOutBytes += attempt.bytes;
            }
        }
        cancelTimer(attempt);
    }

    private void finish(
            Attempt attempt, @Nullable ProduceLogResponse response, @Nullable Throwable failure) {
        if (attempt.finished) {
            return;
        }
        attempt.finished = true;
        cancelTimer(attempt);
        if (attempt.endpoint != null) {
            EndpointState endpoint = attempt.endpoint;
            endpoint.attempts.remove(attempt);
            endpoint.bytes -= attempt.bytes;
            if (endpoint.attempts.isEmpty()) {
                endpoints.remove(endpoint.key, endpoint);
            }
        }
        boolean payloadReleased = release(attempt.releasePayload);
        synchronized (admissionLock) {
            admittedRequests--;
            // A failed release may have left the source allocated. Keep its estimate charged and
            // refuse further admission rather than claiming a successful source-data drain.
            activeBytes -= attempt.bytes * (payloadReleased ? 2 : 1);
            if (attempt.timedOut) {
                timedOutRequests--;
                timedOutBytes -= attempt.bytes;
            }
        }
        if (failure == null) {
            attempt.result.complete(response);
        } else {
            attempt.result.completeExceptionally(failure);
        }
        completeDrain();
    }

    private void completeDrain() {
        synchronized (admissionLock) {
            if (shutdownWhenDrained && admittedRequests == 0) {
                // Shutdown cancels the delayed byte releases. They own no source payloads.
                control.shutdown();
                unconfirmedNetworkBytes = 0;
                if (cleanupFailure == null) {
                    drained.complete(null);
                } else {
                    drained.completeExceptionally(cleanupFailure);
                }
            }
        }
    }

    private static void cancelTimer(Attempt attempt) {
        if (attempt.timer != null) {
            attempt.timer.cancel(false);
            attempt.timer = null;
        }
    }

    private boolean release(Runnable releasePayload) {
        try {
            releasePayload.run();
            return true;
        } catch (Throwable failure) {
            synchronized (admissionLock) {
                if (cleanupFailure == null) {
                    cleanupFailure = failure;
                }
            }
            // Do not retry a callback that may already have released part of the payload.
            LOG.error(
                    "Failed to release Kafka forwarding source payload; stopping admission.",
                    failure);
            return false;
        }
    }

    private static final class Attempt {
        private final ServerNode node;
        private final ProduceLogRequest request;
        private final long deadlineNanos;
        private final Runnable releasePayload;
        private final long bytes;
        private final CompletableFuture<ProduceLogResponse> result = new CompletableFuture<>();
        private EndpointState endpoint;
        private CompletableFuture<ApiMessage> rawFuture;
        private ScheduledFuture<?> timer;
        private boolean finished;
        private boolean timedOut;

        private Attempt(
                ServerNode node,
                ProduceLogRequest request,
                long deadlineNanos,
                Runnable releasePayload,
                long bytes) {
            this.node = node;
            this.request = request;
            this.deadlineNanos = deadlineNanos;
            this.releasePayload = releasePayload;
            this.bytes = bytes;
        }
    }

    private static final class EndpointState {
        private final EndpointKey key;
        private final Set<Attempt> attempts = new HashSet<>();
        private long bytes;

        private EndpointState(EndpointKey key) {
            this.key = key;
        }
    }

    private static final class EndpointKey {
        private final String uid;
        private final String host;
        private final int port;

        private EndpointKey(ServerNode node) {
            uid = node.uid();
            host = node.host();
            port = node.port();
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof EndpointKey)) {
                return false;
            }
            EndpointKey that = (EndpointKey) other;
            return port == that.port && uid.equals(that.uid) && host.equals(that.host);
        }

        @Override
        public int hashCode() {
            return Objects.hash(uid, host, port);
        }
    }
}
