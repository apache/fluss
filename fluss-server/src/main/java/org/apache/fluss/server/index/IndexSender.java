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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PbPutIndexRespForBucket;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.utils.FatalErrorHandler;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.concurrent.ShutdownableThread;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntFunction;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Asynchronously delivers one claimed batch per target bucket, in queue order. */
@Internal
@ThreadSafe
final class IndexSender implements AutoCloseable {
    @FunctionalInterface
    interface LeaderResolver {
        OptionalInt resolveLeader(long indexTableId, int indexBucket);
    }

    private static final Logger LOG = LoggerFactory.getLogger(IndexSender.class);
    static final long DEFAULT_SHUTDOWN_TIMEOUT_MS = 10_000L;
    private final long shutdownTimeoutMs;
    private final IndexSendBuffer sendBuffer;
    private final LeaderResolver leaderResolver;
    private final IntFunction<TabletServerGateway> gatewayProvider;
    private final CompletableFuture<Void> closeSignal = new CompletableFuture<>();
    private final Consumer<TableBucket> onRetry;
    private final FatalErrorHandler fatalErrorHandler;
    private final SenderWorker[] workers;
    private final long targetRequestBytes;
    private final long maxTransportRequestBytes;
    private final long requestTimeoutMs;
    private final Object lifecycleLock = new Object();
    private volatile boolean closed;

    // Closing can finish local request handling before the underlying RPC completes.
    @GuardedBy("lifecycleLock")
    private int pendingRequests;

    IndexSender(
            IndexSendBuffer sendBuffer,
            LeaderResolver leaderResolver,
            IntFunction<TabletServerGateway> gatewayProvider,
            Consumer<TableBucket> onRetry,
            FatalErrorHandler fatalErrorHandler,
            int numWorkers,
            long targetRequestBytes,
            long maxTransportRequestBytes,
            long requestTimeoutMs) {
        this(
                sendBuffer,
                leaderResolver,
                gatewayProvider,
                onRetry,
                fatalErrorHandler,
                numWorkers,
                targetRequestBytes,
                maxTransportRequestBytes,
                requestTimeoutMs,
                DEFAULT_SHUTDOWN_TIMEOUT_MS);
    }

    IndexSender(
            IndexSendBuffer sendBuffer,
            LeaderResolver leaderResolver,
            IntFunction<TabletServerGateway> gatewayProvider,
            Consumer<TableBucket> onRetry,
            FatalErrorHandler fatalErrorHandler,
            int numWorkers,
            long targetRequestBytes,
            long maxTransportRequestBytes,
            long requestTimeoutMs,
            long shutdownTimeoutMs) {
        checkArgument(shutdownTimeoutMs > 0, "Shutdown timeout must be positive");
        this.shutdownTimeoutMs = shutdownTimeoutMs;
        checkArgument(maxTransportRequestBytes > 0, "Request limit must be positive");
        this.sendBuffer = checkNotNull(sendBuffer, "sendBuffer");
        this.leaderResolver = checkNotNull(leaderResolver, "leaderResolver");
        this.gatewayProvider = checkNotNull(gatewayProvider, "gatewayProvider");
        this.onRetry = checkNotNull(onRetry, "onRetry");
        this.fatalErrorHandler = checkNotNull(fatalErrorHandler, "fatalErrorHandler");
        this.targetRequestBytes = targetRequestBytes;
        this.maxTransportRequestBytes = maxTransportRequestBytes;
        this.requestTimeoutMs = requestTimeoutMs;
        workers = new SenderWorker[numWorkers];
        for (int index = 0; index < numWorkers; index++) {
            workers[index] = new SenderWorker(index);
        }
        sendBuffer.setBucketScheduler(this::enqueue);
    }

    void start() {
        for (SenderWorker worker : workers) {
            worker.start();
        }
    }

    static LeaderResolver leaderResolver(TabletServerMetadataCache metadataCache) {
        return (tableId, bucket) -> {
            BucketMetadata metadata =
                    metadataCache.getSnapshot().getBucketMetadataForTable(tableId).get(bucket);
            return metadata == null ? OptionalInt.empty() : metadata.getLeaderId();
        };
    }

    static IntFunction<TabletServerGateway> gatewayProvider(
            TabletServerMetadataCache cache, String listener, RpcClient client) {
        Map<Integer, TabletServerGateway> gateways = new ConcurrentHashMap<>();
        return serverId ->
                gateways.computeIfAbsent(serverId, id -> gateway(cache, listener, client, id));
    }

    private static TabletServerGateway gateway(
            TabletServerMetadataCache cache, String listener, RpcClient client, int serverId) {
        return GatewayClientProxy.createGatewayProxy(
                () ->
                        cache.getTabletServer(serverId, listener)
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "TabletServer unavailable: " + serverId)),
                client,
                TabletServerGateway.class);
    }

    private void enqueue(TableBucket bucket, long delayNanos) {
        workers[Math.floorMod(bucket.hashCode(), workers.length)].enqueue(bucket, delayNanos);
    }

    /**
     * Workers and pending callbacks share a shutdown deadline. On timeout they retain their claims
     * and release the pages themselves when they finish.
     */
    @Override
    public synchronized void close() {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownTimeoutMs);
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            closed = true;
        }
        sendBuffer.setBucketScheduler((bucket, delay) -> {});
        closeSignal.complete(null);
        for (SenderWorker worker : workers) {
            worker.initiateShutdown();
        }
        List<String> stillRunningWorkers = ShutdownableThread.awaitShutdown(workers, deadlineNanos);
        // Preserve interruptions from the worker wait across draining and timeout logging.
        boolean interrupted = Thread.interrupted();
        int remainingPending;
        synchronized (lifecycleLock) {
            while (pendingRequests != 0) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(lifecycleLock, remainingNanos);
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
            remainingPending = pendingRequests;
        }
        if (stillRunningWorkers.isEmpty() && remainingPending == 0) {
            sendBuffer.discardClaims();
        } else {
            LOG.warn(
                    "Index sender shutdown timed out after {} ms. Still running workers: {}, pending requests: {}. Workers and callbacks retain in-flight claims and will release them on completion.",
                    shutdownTimeoutMs,
                    stillRunningWorkers,
                    remainingPending);
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private final class SenderWorker extends ShutdownableThread {
        private final Object signal = new Object();

        @GuardedBy("signal")
        private final Set<TableBucket> ready = new LinkedHashSet<>();

        @GuardedBy("signal")
        private final Set<TableBucket> delayed = new LinkedHashSet<>();

        @GuardedBy("signal")
        private long nextRetryNanos;

        private SenderWorker(int index) {
            super("index-sender-" + index, false);
        }

        private void enqueue(TableBucket bucket, long delayNanos) {
            synchronized (signal) {
                if (delayNanos <= 0) {
                    delayed.remove(bucket);
                    ready.add(bucket);
                    signal.notifyAll();
                } else if (!ready.contains(bucket)) {
                    long deadline = System.nanoTime() + delayNanos;
                    if (delayed.isEmpty() || deadline - nextRetryNanos < 0) {
                        nextRetryNanos = deadline;
                        signal.notifyAll();
                    }
                    delayed.add(bucket);
                }
            }
        }

        @Override
        public boolean initiateShutdown() {
            boolean initiated = super.initiateShutdown();
            synchronized (signal) {
                signal.notifyAll();
            }
            return initiated;
        }

        @Override
        public void doWork() throws InterruptedException {
            Set<TableBucket> candidates;
            synchronized (signal) {
                while (isRunning() && ready.isEmpty()) {
                    if (delayed.isEmpty()) {
                        signal.wait();
                    } else {
                        long remaining = nextRetryNanos - System.nanoTime();
                        if (remaining <= 0) {
                            break;
                        }
                        TimeUnit.NANOSECONDS.timedWait(signal, remaining);
                    }
                }
                if (!isRunning()) {
                    return;
                }
                candidates = new LinkedHashSet<>(ready);
                ready.clear();
                if (!delayed.isEmpty() && nextRetryNanos - System.nanoTime() <= 0) {
                    candidates.addAll(delayed);
                    delayed.clear();
                }
            }
            Map<Tuple2<Integer, Long>, List<IndexBatch>> batchesByServerAndTable = new HashMap<>();
            for (TableBucket bucket : candidates) {
                IndexBatch batch = sendBuffer.tryClaimHead(bucket);
                if (batch != null) {
                    route(batch, batchesByServerAndTable);
                }
            }
            for (Map.Entry<Tuple2<Integer, Long>, List<IndexBatch>> entry :
                    batchesByServerAndTable.entrySet()) {
                Tuple2<Integer, Long> key = entry.getKey();
                PutIndexRequestFactory.splitBySize(
                        entry.getValue(),
                        requestTimeoutMs,
                        targetRequestBytes,
                        maxTransportRequestBytes,
                        group -> sendRequest(key.f0, key.f1, group));
            }
        }
    }

    private void route(
            IndexBatch batch,
            Map<Tuple2<Integer, Long>, List<IndexBatch>> batchesByServerAndTable) {
        TableBucket bucket = batch.targetBucket;
        if (closed || !batch.window.isActive()) {
            sendBuffer.completeClaimedBatch(batch);
            return;
        }
        try {
            OptionalInt leader =
                    leaderResolver.resolveLeader(bucket.getTableId(), bucket.getBucket());
            if (leader.isPresent()) {
                batchesByServerAndTable
                        .computeIfAbsent(
                                Tuple2.of(leader.getAsInt(), bucket.getTableId()),
                                ignored -> new ArrayList<>())
                        .add(batch);
                return;
            }
            if (!batch.window.hasWindowFailure()) {
                LOG.warn(
                        "No leader for index bucket {} from {} at window end {}",
                        bucket,
                        batch.window.sourceBucket,
                        batch.window.windowEndOffset);
            } else {
                LOG.debug("Still no leader for index bucket {}", bucket);
            }
        } catch (RuntimeException failure) {
            LOG.warn(
                    "Cannot route index bucket {} from {} at window end {}",
                    bucket,
                    batch.window.sourceBucket,
                    batch.window.windowEndOffset,
                    failure);
        }
        retry(batch);
    }

    private void sendRequest(int serverId, long indexTableId, List<IndexBatch> batches) {
        batches.removeIf(
                batch -> {
                    if (batch.window.isActive()) {
                        return false;
                    }
                    sendBuffer.completeClaimedBatch(batch);
                    return true;
                });
        if (batches.isEmpty()) {
            return;
        }
        TabletServerGateway gateway;
        PutIndexRequest request;
        try {
            gateway = gatewayProvider.apply(serverId);
            request = PutIndexRequestFactory.build(indexTableId, batches, requestTimeoutMs);
        } catch (RuntimeException failure) {
            LOG.warn("Cannot prepare PutIndex for server {}", serverId, failure);
            batches.forEach(this::retry);
            return;
        }
        boolean send;
        synchronized (lifecycleLock) {
            send = !closed;
            if (send) {
                pendingRequests++;
            }
        }
        if (!send) {
            batches.forEach(sendBuffer::completeClaimedBatch);
            return;
        }
        long startNanos = System.nanoTime();
        CompletableFuture<PutIndexResponse> future;
        try {
            future = gateway.putIndex(request);
            FutureUtils.orTimeout(
                    future,
                    requestTimeoutMs,
                    TimeUnit.MILLISECONDS,
                    "PutIndex timed out for table " + indexTableId);
        } catch (Throwable error) {
            onRequestComplete(serverId, indexTableId, batches, startNanos, null, error);
            return;
        }
        CompletableFuture.anyOf(future, closeSignal)
                .whenComplete(
                        (response, error) -> {
                            if (closed) {
                                future.cancel(false);
                            }
                            onRequestComplete(
                                    serverId,
                                    indexTableId,
                                    batches,
                                    startNanos,
                                    (PutIndexResponse) response,
                                    error);
                        });
    }

    private void onRequestComplete(
            int serverId,
            long indexTableId,
            List<IndexBatch> batches,
            long startNanos,
            @Nullable PutIndexResponse response,
            @Nullable Throwable error) {
        try {
            Throwable cause = ExceptionUtils.stripFutureException(error);
            if (cause != null) {
                ExceptionUtils.rethrowIfFatalErrorOrOOM(cause);
            }
            if (closed) {
                batches.forEach(sendBuffer::completeClaimedBatch);
                return;
            }
            long elapsed = System.nanoTime() - startNanos;
            batches.get(0).window.recordRequestLatency(elapsed);
            if (cause != null) {
                LOG.warn(
                        "PutIndex failed for server {}, index table {} (batches={})",
                        serverId,
                        indexTableId,
                        batches.size(),
                        cause);
                for (IndexBatch batch : batches) {
                    LOG.debug(
                            "PutIndex failed for {} from {} at window end {}",
                            batch.targetBucket,
                            batch.window.sourceBucket,
                            batch.window.windowEndOffset);
                    retry(batch);
                }
            } else {
                handleBucketResults(batches, response);
            }
        } catch (Error fatal) {
            batches.forEach(sendBuffer::completeClaimedBatch);
            // Shutdown waits for this callback and may also join the sending thread.
            CompletableFuture.runAsync(() -> fatalErrorHandler.onFatalError(fatal));
        } finally {
            synchronized (lifecycleLock) {
                if (--pendingRequests == 0) {
                    lifecycleLock.notifyAll();
                }
            }
        }
    }

    private void handleBucketResults(List<IndexBatch> batches, PutIndexResponse response) {
        Map<Integer, PbPutIndexRespForBucket> results = new HashMap<>();
        for (PbPutIndexRespForBucket result : response.getBucketsRespsList()) {
            results.put(result.getIndexBucketId(), result);
        }
        List<IndexBatch> acknowledged = new ArrayList<>(batches.size());
        for (IndexBatch batch : batches) {
            PbPutIndexRespForBucket result = results.get(batch.targetBucket.getBucket());
            if (result == null || result.hasErrorCode()) {
                LOG.warn(
                        "PutIndex failed for {} from {} at window end {}: {}",
                        batch.targetBucket,
                        batch.window.sourceBucket,
                        batch.window.windowEndOffset,
                        result == null ? "missing response" : ApiError.fromErrorMessage(result));
                retry(batch);
            } else if (sendBuffer.completeClaimedBatch(batch)) {
                acknowledged.add(batch);
            }
        }
        for (IndexBatch batch : acknowledged) {
            if (!closed) {
                batch.window.onBatchAcked();
            }
        }
    }

    private void retry(IndexBatch batch) {
        if (closed) {
            sendBuffer.completeClaimedBatch(batch);
        } else if (sendBuffer.scheduleRetry(batch)) {
            onRetry.accept(batch.window.sourceBucket);
        }
    }
}
