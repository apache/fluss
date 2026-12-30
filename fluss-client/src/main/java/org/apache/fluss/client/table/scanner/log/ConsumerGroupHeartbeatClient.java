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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.metrics.ScannerMetricGroup;
import org.apache.fluss.client.table.scanner.log.internals.ConsumerGroupClient;
import org.apache.fluss.client.utils.ClientRpcMessageUtils;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FencedMemberEpochException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.UnknownMemberIdException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbAssignedPartitionBuckets;
import org.apache.fluss.rpc.messages.PbAssignedTableBuckets;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.utils.ExceptionUtils.stripFutureException;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Manages group membership for a scanner. Only the heartbeat thread handles RPC results and changes
 * the protocol state. The application thread consumes detached events and acknowledges ownership
 * only after completing its callbacks. Restarting consumption after {@code stopConsume()} uses
 * fresh queues.
 */
final class ConsumerGroupHeartbeatClient implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConsumerGroupHeartbeatClient.class);
    private static final long RETRY_BACKOFF_MS = 100L;

    private final ConsumerGroupClient group;
    private final ScannerMetricGroup metrics;
    private final Runnable signalRebalance;
    private final Clock clock;
    private final long startNanos;
    private final String groupId;
    private final String clientId;
    @Nullable private final Long boundTableId;
    private final int maxPollIntervalMs;
    private final long requestTimeoutMs;
    private final AtomicLong lastPollTimestampMs = new AtomicLong();
    private final BlockingQueue<ApplicationEvent> applicationEvents = new LinkedBlockingQueue<>();
    private final Queue<BackgroundEvent> backgroundEvents = new ConcurrentLinkedQueue<>();
    private final HeartbeatThread thread;
    private final CompletableFuture<Void> left = new CompletableFuture<>();
    private final Object membershipLock = new Object();
    private volatile boolean closed;

    ConsumerGroupHeartbeatClient(
            Configuration conf,
            ConsumerGroupClient group,
            ScannerMetricGroup metrics,
            Runnable signalRebalance,
            Clock clock,
            @Nullable Long boundTableId) {
        this.group = group;
        this.metrics = metrics;
        this.signalRebalance = signalRebalance;
        this.clock = clock;
        this.startNanos = clock.nanoseconds();
        this.boundTableId = boundTableId;
        groupId = conf.get(ConfigOptions.CLIENT_CONSUMER_GROUP_ID);
        clientId = conf.get(ConfigOptions.CLIENT_ID);
        long interval = conf.get(ConfigOptions.CLIENT_CONSUMER_MAX_POLL_INTERVAL).toMillis();
        checkArgument(
                interval > 0 && interval <= Integer.MAX_VALUE,
                "client.consumer.max-poll-interval must fit in a positive 32-bit millisecond value.");
        maxPollIntervalMs = (int) interval;
        requestTimeoutMs = conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis();
        group.resetMembership();
        recordPoll();
        thread = new HeartbeatThread();
        thread.start();
    }

    void consume(Set<TablePath> tables) {
        applicationEvents.add(new SubscriptionChangeEvent(tables));
    }

    void recordPoll() {
        lastPollTimestampMs.set(elapsedMs());
    }

    private long elapsedMs() {
        return TimeUnit.NANOSECONDS.toMillis(clock.nanoseconds() - startNanos);
    }

    @Nullable
    BackgroundEvent pollEvent() {
        return backgroundEvents.poll();
    }

    void reconciled(AssignmentChangeEvent assignment, Set<TableBucket> owned) {
        applicationEvents.add(new ReconcileCompletedEvent(assignment, owned));
    }

    private void publish(BackgroundEvent event) {
        backgroundEvents.add(event);
        signalRebalance.run();
    }

    /** Requests a group leave and stops the heartbeat thread. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        applicationEvents.add(new StopConsumeEvent(left));
        try {
            left.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            LOG.warn("Could not confirm that the scanner left consumer group {}", groupId, e);
        } finally {
            synchronized (membershipLock) {
                closed = true;
                group.clearMembership();
            }
            thread.interrupt();
        }
    }

    private interface ApplicationEvent {
        void apply(HeartbeatThread heartbeat);
    }

    private static final class SubscriptionChangeEvent implements ApplicationEvent {
        private final Set<TablePath> tables;

        private SubscriptionChangeEvent(Set<TablePath> tables) {
            this.tables = tables;
        }

        @Override
        public void apply(HeartbeatThread heartbeat) {
            heartbeat.changeSubscription(tables);
        }
    }

    private static final class ReconcileCompletedEvent implements ApplicationEvent {
        private final AssignmentChangeEvent assignment;
        private final Set<TableBucket> owned;

        private ReconcileCompletedEvent(AssignmentChangeEvent assignment, Set<TableBucket> owned) {
            this.assignment = assignment;
            this.owned = owned;
        }

        @Override
        public void apply(HeartbeatThread heartbeat) {
            // A delayed acknowledgement from before a loss must never release a new assignment.
            if (heartbeat.active && assignment == heartbeat.target) {
                heartbeat.lastReconciled = this;
                heartbeat.acknowledgementPending = true;
                heartbeat.nextHeartbeatMs = 0;
            }
        }
    }

    private static final class StopConsumeEvent implements ApplicationEvent {
        private final CompletableFuture<Void> left;

        private StopConsumeEvent(CompletableFuture<Void> left) {
            this.left = left;
        }

        @Override
        public void apply(HeartbeatThread heartbeat) {
            heartbeat.stop = true;
            heartbeat
                    .leave()
                    .whenComplete((ignored, error) -> FutureUtils.doForward(null, error, left));
        }
    }

    interface BackgroundEvent {}

    static final class AssignmentChangeEvent implements BackgroundEvent {
        final Set<TableBucket> targetBuckets;
        final Map<Long, TablePath> tablePathsByTableId;
        final int memberEpoch;

        private AssignmentChangeEvent(ConsumerGroupHeartbeatResponse response) {
            memberEpoch = response.getMemberEpoch();
            targetBuckets =
                    ClientRpcMessageUtils.toAssignedBuckets(
                            response.getAssignment().getTablesList());
            tablePathsByTableId = new HashMap<>();
            for (PbAssignedTableBuckets table : response.getAssignment().getTablesList()) {
                PbTablePath path = table.getTablePath();
                tablePathsByTableId.put(
                        table.getTableId(),
                        TablePath.of(path.getDatabaseName(), path.getTableName()));
            }
        }
    }

    static final class BucketsLostEvent implements BackgroundEvent {
        final Throwable reason;
        final boolean recoverable;

        private BucketsLostEvent(Throwable reason, boolean recoverable) {
            this.reason = reason;
            this.recoverable = recoverable;
        }
    }

    static final class TableInvalidatedEvent implements BackgroundEvent {
        final TablePath tablePath;

        private TableInvalidatedEvent(TablePath tablePath) {
            this.tablePath = tablePath;
        }
    }

    static final class ErrorEvent implements BackgroundEvent {
        final Throwable error;

        private ErrorEvent(Throwable error) {
            this.error = error;
        }
    }

    /**
     * Serializes subscription changes, RPC completions and timers without blocking on network I/O.
     */
    private final class HeartbeatThread extends Thread {
        private boolean stop;
        private boolean active;
        private String memberId;
        private int epoch;
        private Set<TablePath> tables = Collections.emptySet();
        @Nullable private Set<TablePath> joiningTables;
        private boolean subscriptionChanged;
        private boolean sendFullHeartbeat;
        @Nullable private AssignmentChangeEvent target;
        // The scanner may still own buckets from the previous target until callbacks finish.
        @Nullable private ReconcileCompletedEvent lastReconciled;
        private boolean acknowledgementPending;
        @Nullable private ConsumerGroupHeartbeatRequest inFlight;
        private long nextHeartbeatMs;

        private HeartbeatThread() {
            super("fluss-consumer-heartbeat-" + groupId);
            setDaemon(true);
        }

        @Override
        public void run() {
            try {
                while (!closed && !stop) {
                    long now = elapsedMs();
                    long waitMs = Long.MAX_VALUE;
                    if (active) {
                        long remaining = maxPollIntervalMs - (now - lastPollTimestampMs.get());
                        if (remaining <= 0) {
                            leave();
                            lose(new TimeoutException("Maximum poll interval exceeded"));
                            continue;
                        }
                        if (inFlight == null && now >= nextHeartbeatMs) {
                            sendHeartbeat();
                        }
                        waitMs =
                                inFlight == null
                                        ? Math.min(remaining, nextHeartbeatMs - now)
                                        : remaining;
                    }
                    ApplicationEvent event = applicationEvents.poll(waitMs, TimeUnit.MILLISECONDS);
                    if (event != null) {
                        event.apply(this);
                    }
                }
            } catch (InterruptedException e) {
                if (!closed) {
                    publish(new ErrorEvent(e));
                    left.completeExceptionally(e);
                }
            } catch (Throwable error) {
                publish(new ErrorEvent(error));
                left.completeExceptionally(error);
            }
        }

        private void changeSubscription(Set<TablePath> subscription) {
            if (!active) {
                memberId = UUID.randomUUID().toString();
                joiningTables = subscription;
                sendFullHeartbeat = true;
                epoch = 0;
                active = true;
            } else if (tables.equals(subscription)) {
                return;
            }
            tables = subscription;
            subscriptionChanged = true;
            nextHeartbeatMs = 0;
        }

        private ConsumerGroupHeartbeatRequest request(int memberEpoch) {
            return new ConsumerGroupHeartbeatRequest()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setMemberEpoch(memberEpoch);
        }

        private void sendHeartbeat() {
            ConsumerGroupHeartbeatRequest request = request(epoch);
            if (sendFullHeartbeat || (subscriptionChanged && epoch > 0)) {
                request.setHasSubscribedTables(true);
                // The owner ignores subscription updates on an epoch-zero retry. Preserve the
                // original join and send any newer subscription once the epoch advances.
                for (TablePath path : joiningTables != null ? joiningTables : tables) {
                    writePath(request.addSubscribedTable(), path);
                }
                if (boundTableId != null) {
                    request.setBoundTableId(boundTableId);
                }
                if (joiningTables != null) {
                    request.setRebalanceTimeoutMs(maxPollIntervalMs).setClientId(clientId);
                }
                subscriptionChanged = joiningTables != null && !joiningTables.equals(tables);
            }
            if (sendFullHeartbeat || acknowledgementPending) {
                if (lastReconciled == null) {
                    request.setHasOwnedBuckets(true);
                } else {
                    writeOwnedBuckets(
                            request,
                            lastReconciled.owned,
                            lastReconciled.assignment.tablePathsByTableId);
                }
                acknowledgementPending = false;
            }
            inFlight = request;
            send(request)
                    .whenComplete(
                            (response, error) ->
                                    applicationEvents.add(
                                            heartbeat -> {
                                                if (inFlight != request || closed) {
                                                    return;
                                                }
                                                inFlight = null;
                                                if (error == null) {
                                                    onSuccess(response);
                                                } else {
                                                    onFailure(stripFutureException(error));
                                                }
                                            }));
        }

        private CompletableFuture<ConsumerGroupHeartbeatResponse> send(
                ConsumerGroupHeartbeatRequest request) {
            // Marshal discovery back to the worker. A late discovery must never send a join
            // after a leave, even when both requests shared the same discovery future.
            Executor dispatch =
                    request.getMemberEpoch() == -1
                            ? Runnable::run
                            : task ->
                                    applicationEvents.add(
                                            worker -> {
                                                if (worker.inFlight == request && !closed) {
                                                    task.run();
                                                }
                                            });
            CompletableFuture<ConsumerGroupHeartbeatResponse> result =
                    group.getOrDiscoverOwner()
                            .thenComposeAsync(
                                    gateway -> {
                                        metrics.recordHeartbeatSent();
                                        return gateway.consumerGroupHeartbeat(request);
                                    },
                                    dispatch)
                            .thenApply(
                                    response -> {
                                        ApiError error = ApiError.fromErrorMessage(response);
                                        if (error.isFailure()) {
                                            throw error.exception();
                                        }
                                        return response;
                                    });
            return FutureUtils.orTimeout(
                    result,
                    requestTimeoutMs,
                    TimeUnit.MILLISECONDS,
                    "Timed out sending heartbeat for " + groupId);
        }

        private void onSuccess(ConsumerGroupHeartbeatResponse response) {
            metrics.recordHeartbeatSuccess();
            joiningTables = null;
            epoch = response.getMemberEpoch();
            publishMembership();
            if (response.hasAssignment()) {
                AssignmentChangeEvent change = new AssignmentChangeEvent(response);
                if (target == null || !target.targetBuckets.equals(change.targetBuckets)) {
                    target = change;
                    acknowledgementPending = false;
                    publish(change);
                }
            }
            sendFullHeartbeat = false;
            nextHeartbeatMs =
                    (subscriptionChanged && epoch > 0) || acknowledgementPending
                            ? 0
                            : elapsedMs() + Math.max(1, response.getHeartbeatIntervalMs());
        }

        private void onFailure(Throwable error) {
            if (error instanceof RetriableException || error instanceof TimeoutException) {
                group.markOwnerUnknown();
                // The owner may have granted buckets without changing the member epoch.
                sendFullHeartbeat = true;
                nextHeartbeatMs = elapsedMs() + RETRY_BACKOFF_MS;
            } else if (error instanceof FencedMemberEpochException
                    || error instanceof UnknownMemberIdException) {
                lose(error);
            } else {
                active = false;
                if (error instanceof InvalidTableException && boundTableId != null) {
                    publish(new TableInvalidatedEvent(tables.iterator().next()));
                } else {
                    publish(new ErrorEvent(error));
                }
            }
        }

        private void lose(Throwable reason) {
            active = false;
            inFlight = null;
            memberId = null;
            target = null;
            lastReconciled = null;
            acknowledgementPending = false;
            publishMembership();
            backgroundEvents.clear();
            publish(new BucketsLostEvent(reason, true));
        }

        private void publishMembership() {
            // A timed-out leave can return while this worker is still processing a response.
            synchronized (membershipLock) {
                if (closed) {
                    return;
                }
                if (memberId == null) {
                    group.resetMembership();
                } else {
                    group.updateMembership(memberId, epoch);
                }
            }
        }

        private CompletableFuture<Void> leave() {
            if (memberId == null) {
                return CompletableFuture.completedFuture(null);
            }
            return send(request(-1)).thenApply(ignored -> null);
        }
    }

    private static void writePath(PbTablePath destination, TablePath path) {
        destination.setDatabaseName(path.getDatabaseName()).setTableName(path.getTableName());
    }

    private static void writeOwnedBuckets(
            ConsumerGroupHeartbeatRequest request,
            Set<TableBucket> owned,
            Map<Long, TablePath> paths) {
        request.setHasOwnedBuckets(true);
        Map<Long, PbAssignedTableBuckets> tables = new HashMap<>();
        Map<Long, PbAssignedPartitionBuckets> partitions = new HashMap<>();
        for (TableBucket bucket : owned) {
            PbAssignedTableBuckets table =
                    tables.computeIfAbsent(
                            bucket.getTableId(),
                            id -> {
                                PbAssignedTableBuckets entry =
                                        request.addOwnedBucket().setTableId(id);
                                writePath(entry.setTablePath(), paths.get(id));
                                return entry;
                            });
            if (bucket.getPartitionId() == null) {
                table.addBucketId(bucket.getBucket());
            } else {
                partitions
                        .computeIfAbsent(
                                bucket.getPartitionId(),
                                id -> table.addPartition().setPartitionId(id))
                        .addBucketId(bucket.getBucket());
            }
        }
    }
}
