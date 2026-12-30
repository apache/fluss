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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.ConsumerGroupOwnerLoadingException;
import org.apache.fluss.exception.FencedMemberEpochException;
import org.apache.fluss.exception.GroupMaxSizeReachedException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.NotConsumerGroupOwnerException;
import org.apache.fluss.exception.UnknownMemberIdException;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.server.metadata.ServerMetadataSnapshot;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.ConsumerGroupMetricGroup;
import org.apache.fluss.server.replica.ReplicaLeadershipListener;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.delay.DelayedOperation;
import org.apache.fluss.server.replica.delay.DelayedOperationManager;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Owns managed groups on local consumer-offsets leaders. A bucket instance fences callbacks from
 * previous leadership terms, including stop and recreation at the same epoch. Each offsets bucket
 * and all of its groups are confined to one event thread.
 */
@Internal
@ThreadSafe
public final class ConsumerGroupCoordinator implements ReplicaLeadershipListener, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConsumerGroupCoordinator.class);
    private static final int NUM_SHARDS = 4;
    private static final long RETRY_DELAY_MS = 1000L;
    private static final ServerBucketAssignor ASSIGNOR = new UniformServerBucketAssignor();

    private final ConsumerGroupEventProcessor events = new ConsumerGroupEventProcessor(NUM_SHARDS);
    private final ConsumerGroupConfig config;
    private final ConsumerGroupMetadataStore store;
    private final TabletServerMetadataCache cache;
    private final ConsumerGroupMetricGroup metrics;
    private final Clock clock;
    private final Executor ioExecutor;
    private final Consumer<DelayedOperation> schedule;
    private final Runnable shutdown;
    private final AtomicBoolean closed = new AtomicBoolean();
    @Nullable private ReplicaManager replicas;

    /** Starts timers and subscribes to replica changes before serving RPCs. */
    public static ConsumerGroupCoordinator start(
            int serverId,
            Configuration conf,
            ConsumerGroupManager store,
            ReplicaManager replicas,
            TabletServerMetadataCache cache,
            Clock clock,
            Executor ioExecutor) {
        ConsumerGroupConfig config = new ConsumerGroupConfig(conf);
        DelayedOperationManager<DelayedOperation> timers =
                new DelayedOperationManager<>("consumer-group", serverId, 1000);
        ConsumerGroupCoordinator coordinator =
                new ConsumerGroupCoordinator(
                        config,
                        store,
                        cache,
                        replicas.getServerMetricGroup().consumerGroups(),
                        clock,
                        ioExecutor,
                        timers::addTimeout,
                        timers::shutdown);
        coordinator.replicas = replicas;
        replicas.registerReplicaLeadershipListener(coordinator);
        return coordinator;
    }

    ConsumerGroupCoordinator(
            ConsumerGroupConfig config,
            ConsumerGroupMetadataStore store,
            TabletServerMetadataCache cache,
            ConsumerGroupMetricGroup metrics,
            Clock clock,
            Executor ioExecutor,
            Consumer<DelayedOperation> schedule,
            Runnable shutdown) {
        this.config = config;
        this.store = store;
        this.cache = cache;
        this.metrics = metrics;
        this.clock = clock;
        this.ioExecutor = ioExecutor;
        this.schedule = schedule;
        this.shutdown = shutdown;
    }

    /** Detaches the request from its RPC buffer before dispatching it to the owning shard. */
    public CompletableFuture<ConsumerGroupHeartbeatResponse> heartbeat(
            GroupId groupId,
            ConsumerGroupHeartbeatRequest request,
            String clientHost,
            @Nullable Consumer<TablePath> authorize) {
        try {
            validateRequest(request);
            TableBucket key = store.ownerBucket(groupId);
            Heartbeat heartbeat = new Heartbeat(groupId, request, clientHost);
            CompletableFuture<ConsumerGroupHeartbeatResponse> result = new CompletableFuture<>();
            if (closed.get()
                    || !events.enqueue(
                            key, () -> processHeartbeat(key, heartbeat, authorize, result))) {
                result.complete(errorResponse(notOwner(key)));
            }
            return result;
        } catch (ApiException e) {
            return CompletableFuture.completedFuture(errorResponse(e));
        }
    }

    /** {@inheritDoc} */
    @Override
    public void onBecomeLeader(TableBucket key, int leaderEpoch) {
        events.enqueue(key, () -> activate(key, leaderEpoch));
    }

    /** {@inheritDoc} */
    @Override
    public void onBecomeFollower(TableBucket key, int leaderEpoch) {
        onStopReplica(key);
    }

    /** {@inheritDoc} */
    @Override
    public void onStopReplica(TableBucket key) {
        events.enqueue(key, () -> unload(key));
    }

    /** Fences outstanding work and cancels deadlines before replica shutdown. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (replicas != null) {
            replicas.unregisterReplicaLeadershipListener(this);
        }
        events.close();
        shutdown.run();
    }

    /**
     * Runs test assertions in queue order without publishing live group state to another thread.
     */
    @VisibleForTesting
    CompletableFuture<Void> withGroup(TableBucket key, String id, Consumer<ConsumerGroup> action) {
        return CompletableFuture.runAsync(
                () -> {
                    Bucket bucket = events.buckets(key).get(key);
                    action.accept(bucket == null ? null : bucket.groups.get(id));
                },
                events.executor(key));
    }

    private void activate(TableBucket key, int leaderEpoch) {
        ConsumerGroupMetadataStore.Leader leader = store.localLeader(key);
        if (closed.get()
                || leader == null
                || leader.epoch() != leaderEpoch
                || !leader.isCurrent()) {
            return;
        }
        Map<TableBucket, Bucket> buckets = events.buckets(key);
        Bucket previous = buckets.get(key);
        if (previous != null && previous.leader.isCurrent()) {
            return;
        }
        unload(key);
        Bucket bucket = new Bucket(key, leader);
        buckets.put(key, bucket);
        load(bucket);
    }

    private void unload(TableBucket key) {
        Bucket bucket = events.buckets(key).remove(key);
        if (bucket != null) {
            bucket.unload();
        }
    }

    private static void validateRequest(ConsumerGroupHeartbeatRequest request) {
        if (request.getMemberEpoch() < -1) {
            throw new FencedMemberEpochException(
                    "Invalid member epoch " + request.getMemberEpoch());
        }
        if (request.getMemberEpoch() == 0) {
            try {
                UUID id = UUID.fromString(request.getMemberId());
                if (id.version() != 4
                        || id.variant() != 2
                        || !id.toString().equalsIgnoreCase(request.getMemberId())) {
                    throw new InvalidRequestException("Expected a UUID v4 member ID.");
                }
            } catch (IllegalArgumentException e) {
                throw new InvalidRequestException("Expected a UUID v4 member ID.");
            }
        }
        if (request.getSubscribedTablesCount() > 0 && !hasSubscriptions(request)
                || request.getOwnedBucketsCount() > 0 && !hasOwnedBuckets(request)) {
            throw new InvalidRequestException(
                    "Repeated heartbeat fields require their presence flags.");
        }
    }

    private void processHeartbeat(
            TableBucket key,
            Heartbeat request,
            @Nullable Consumer<TablePath> authorize,
            CompletableFuture<ConsumerGroupHeartbeatResponse> result) {
        try {
            Bucket bucket = events.buckets(key).get(key);
            if (bucket == null || !bucket.ready || !isCurrent(bucket)) {
                if (closed.get() || store.localLeader(key) == null) {
                    throw notOwner(key);
                }
                throw new ConsumerGroupOwnerLoadingException("Loading consumer groups for " + key);
            }
            if (authorize != null && request.subscriptions != null) {
                request.subscriptions.forEach(authorize);
            }
            String id = request.groupId.getGroupId();
            ConsumerGroup group = bucket.groups.get(id);
            if (group == null) {
                if (request.memberEpoch != 0) {
                    throw unknownMember(request);
                }
                // Do not create unbounded empty groups for rejected joins.
                validateBinding(
                        request.subscriptions == null
                                ? Collections.emptySet()
                                : request.subscriptions,
                        request.boundTableId,
                        cache.getSnapshot());
                group = new ConsumerGroup(request.groupId, metrics);
                group.activate();
                bucket.groups.put(id, group);
            }
            handleHeartbeat(bucket, group, request, authorize)
                    .whenComplete(
                            (response, failure) ->
                                    FutureUtils.doForward(response, failure, result));
        } catch (AuthorizationException denied) {
            result.completeExceptionally(denied);
        } catch (ApiException e) {
            result.complete(errorResponse(e));
        } catch (Exception e) {
            result.completeExceptionally(e);
        }
    }

    private CompletableFuture<ConsumerGroupHeartbeatResponse> handleHeartbeat(
            Bucket bucket,
            ConsumerGroup group,
            Heartbeat request,
            @Nullable Consumer<TablePath> authorize) {
        Set<TablePath> requested = request.subscriptions;
        ConsumerGroupMember member = group.members.get(request.memberId);
        boolean joining = member == null;
        int epoch = request.memberEpoch;
        if (joining) {
            if (epoch != 0) {
                throw unknownMember(request);
            }
            if (group.members.size() >= config.maxSize) {
                throw new GroupMaxSizeReachedException("Consumer group " + group.id + " is full.");
            }
            member = new ConsumerGroupMember(request.memberId);
            member.clientHost = request.clientHost;
            member.rebalanceTimeoutMs = config.maxRebalanceTimeoutMs;
        } else if (epoch > 0 && epoch != member.memberEpoch) {
            throw new FencedMemberEpochException(
                    "Expected member epoch " + member.memberEpoch + ", received " + epoch);
        }

        boolean retry = !joining && epoch == 0;
        Set<TablePath> subscriptions =
                !retry && requested != null ? requested : member.subscriptions;
        if (authorize != null) {
            if (subscriptions != requested) {
                subscriptions.forEach(authorize);
            }
            // A changed subscription can still have outstanding buckets from the previous one.
            if (subscriptions != member.subscriptions
                    || !member.bucketsPendingRevocation.isEmpty()) {
                Set<TablePath> remaining = new HashSet<>();
                member.assignedBuckets.forEach(b -> remaining.add(group.paths.get(b.getTableId())));
                member.bucketsPendingRevocation.forEach(
                        b -> remaining.add(group.paths.get(b.getTableId())));
                remaining.removeAll(subscriptions);
                remaining.forEach(authorize);
            }
        }

        ConsumerGroupHeartbeatResponse response =
                new ConsumerGroupHeartbeatResponse()
                        .setMemberId(member.id)
                        .setHeartbeatIntervalMs(config.heartbeatIntervalMs);
        if (epoch == -1) {
            evict(bucket, group, member);
            return afterWrite(bucket, group, null, response.setMemberEpoch(-1));
        }

        Long bound = member.boundTableId;
        if (bound != null && request.boundTableId != null && !bound.equals(request.boundTableId)) {
            throw new InvalidTableException("Cannot replace the bound table ID of a live member.");
        }
        if (!retry && request.boundTableId != null) {
            bound = request.boundTableId;
        }
        // Resolve bindings, targets and partition names against the same topology.
        ServerMetadataSnapshot snapshot = cache.getSnapshot();
        validateBinding(subscriptions, bound, snapshot);
        boolean rebalance =
                joining
                        || !subscriptions.equals(member.subscriptions)
                        || !Objects.equals(bound, member.boundTableId);
        boolean changed = rebalance;
        if (joining) {
            group.add(member);
        }
        if (!retry) {
            if (request.clientId != null && !request.clientId.equals(member.clientId)) {
                member.clientId = request.clientId;
                changed = true;
            }
            if (request.rebalanceTimeoutMs != null) {
                int timeout = config.clampTimeout(request.rebalanceTimeoutMs);
                changed |= timeout != member.rebalanceTimeoutMs;
                member.rebalanceTimeoutMs = timeout;
            }
        }
        if (rebalance) {
            member.boundTableId = bound;
            member.subscriptions = subscriptions;
            group.rebalance(ASSIGNOR, snapshot, clock);
        }

        Set<TableBucket> owned = request.ownedBuckets;
        int before = member.assignedBuckets.size();
        changed |= group.reconcile(member, owned);
        resetSession(bucket, group, member);
        armRevocation(bucket, group, member);
        response.setMemberEpoch(member.memberEpoch);
        // A grant can be lost when a waiting member becomes stable at the same epoch. A full
        // heartbeat reports what the client actually received, even after a leader change.
        if (epoch == 0
                || before != member.assignedBuckets.size()
                || member.state != ConsumerGroupMember.State.STABLE
                || (owned != null && !owned.equals(member.assignedBuckets))) {
            ConsumerGroupBuckets.encode(
                    member.assignedBuckets, group.paths, response.setAssignment()::addTable);
        }
        if (changed
                || group.currentWrite.isCompletedExceptionally()
                || clock.milliseconds() - group.groupStateTimestamp >= config.renewalIntervalMs) {
            persist(bucket, group);
        }
        return afterWrite(bucket, group, member, response);
    }

    private static void validateBinding(
            Set<TablePath> paths, @Nullable Long bound, ServerMetadataSnapshot snapshot) {
        if (bound != null) {
            if (paths.size() != 1) {
                throw new InvalidRequestException(
                        "A bound table ID requires exactly one subscription.");
            }
            TablePath path = paths.iterator().next();
            if (!bound.equals(snapshot.getTableIdByPath().get(path))) {
                throw new InvalidTableException(
                        "Bound table " + path + " no longer has ID " + bound);
            }
        }
    }

    private void evict(Bucket bucket, ConsumerGroup group, ConsumerGroupMember member) {
        group.remove(member);
        ServerMetadataSnapshot snapshot = cache.getSnapshot();
        group.rebalance(ASSIGNOR, snapshot, clock);
        persist(bucket, group);
    }

    private void resetSession(Bucket bucket, ConsumerGroup group, ConsumerGroupMember member) {
        member.sessionDeadline = monotonicMs() + config.sessionTimeoutMs;
        // Refresh the deadline in place. A steady heartbeat needs no timer-wheel mutation.
        if (member.sessionTimer == null) {
            scheduleSession(bucket, group, member, config.sessionTimeoutMs);
        }
    }

    private void enqueueIfCurrent(Bucket bucket, Runnable event) {
        events.enqueue(
                bucket.key,
                () -> {
                    if (bucket.unloaded) {
                        return;
                    }
                    if (isCurrent(bucket)) {
                        event.run();
                    } else {
                        // A failed leader activation can fence the replica before any notification.
                        unload(bucket.key);
                    }
                });
    }

    private ConsumerGroupTimeout scheduleTimeout(
            Bucket bucket, long delay, Consumer<ConsumerGroupTimeout> expiration) {
        ConsumerGroupTimeout timeout =
                new ConsumerGroupTimeout(
                        delay, timer -> enqueueIfCurrent(bucket, () -> expiration.accept(timer)));
        schedule.accept(timeout);
        return timeout;
    }

    private void scheduleSession(
            Bucket bucket, ConsumerGroup group, ConsumerGroupMember member, long delay) {
        member.sessionTimer =
                scheduleTimeout(
                        bucket,
                        delay,
                        timer -> {
                            if (member.sessionTimer != timer) {
                                return;
                            }
                            long remaining = member.sessionDeadline - monotonicMs();
                            if (remaining > 0) {
                                scheduleSession(bucket, group, member, remaining);
                            } else {
                                evict(bucket, group, member);
                            }
                        });
    }

    private void armRevocation(Bucket bucket, ConsumerGroup group, ConsumerGroupMember member) {
        if (!member.bucketsPendingRevocation.isEmpty() && member.rebalanceTimer == null) {
            member.rebalanceTimer =
                    scheduleTimeout(
                            bucket,
                            member.rebalanceTimeoutMs,
                            timer -> {
                                if (member.rebalanceTimer == timer) {
                                    evict(bucket, group, member);
                                }
                            });
        }
    }

    /** Check the replica both when queued I/O starts and when its result reaches the shard. */
    private <T> void runIo(
            Bucket bucket,
            Function<ConsumerGroupMetadataStore.Leader, CompletableFuture<T>> operation,
            BiConsumer<T, Throwable> completion) {
        CompletableFuture.completedFuture(bucket.leader)
                .thenComposeAsync(
                        leader -> {
                            if (!isCurrent(bucket)) {
                                throw notOwner(bucket.key);
                            }
                            return operation.apply(leader);
                        },
                        ioExecutor)
                .whenComplete(
                        (value, failure) ->
                                enqueueIfCurrent(bucket, () -> completion.accept(value, failure)));
    }

    private void load(Bucket bucket) {
        long start = monotonicMs();
        runIo(
                bucket,
                leader -> CompletableFuture.completedFuture(leader.scanGroupMetadata()),
                (records, failure) -> {
                    if (failure != null) {
                        retryLoad(bucket, failure);
                    } else {
                        finishLoad(bucket, start, records);
                    }
                });
    }

    private void finishLoad(Bucket bucket, long start, List<ConsumerGroupMetadataRecord> records) {
        Map<String, ConsumerGroup> restored = new HashMap<>();
        try {
            for (ConsumerGroupMetadataRecord record : records) {
                if (record.getGroupEpoch() != null) {
                    checkState(
                            ASSIGNOR.name().equals(record.getAssignorName()),
                            "Unsupported persisted assignor %s",
                            record.getAssignorName());
                    restored.put(
                            record.getGroupId().getGroupId(),
                            ConsumerGroup.restore(record, metrics));
                }
            }
        } catch (Exception e) {
            retryLoad(bucket, e);
            return;
        }

        List<CompletableFuture<Void>> repairs = new ArrayList<>();
        bucket.groups.putAll(restored);
        for (ConsumerGroup group : restored.values()) {
            group.activate();
            for (ConsumerGroupMember member : group.members.values()) {
                resetSession(bucket, group, member);
                armRevocation(bucket, group, member);
            }
            if (group.refreshTarget(ASSIGNOR, cache.getSnapshot(), clock)) {
                group.recoveryWrite = new CompletableFuture<>();
                repairs.add(group.recoveryWrite);
                persist(bucket, group);
            } else if (group.members.isEmpty()) {
                scheduleEmptyCheck(bucket, group);
            }
        }
        // Failed repairs use the normal write retry. Never serve their uncommitted epochs.
        FutureUtils.completeAll(repairs)
                .thenRun(
                        () -> {
                            if (isCurrent(bucket)) {
                                bucket.ready = true;
                                metrics.recordLoad(monotonicMs() - start);
                            }
                        });
    }

    private void retryLoad(Bucket bucket, Throwable failure) {
        LOG.warn("Failed loading consumer groups for {}, retrying.", bucket.key, failure);
        bucket.loadRetry =
                scheduleTimeout(
                        bucket,
                        RETRY_DELAY_MS,
                        timer -> {
                            if (bucket.loadRetry == timer) {
                                bucket.loadRetry = null;
                                load(bucket);
                            }
                        });
    }

    private void persist(Bucket bucket, ConsumerGroup group) {
        if (!group.currentWrite.isDone()) {
            // All mutations before the next snapshot share its durability future.
            if (group.pendingWrite == null) {
                group.pendingWrite = new CompletableFuture<>();
            }
            return;
        }
        if (group.writeRetry != null) {
            group.writeRetry.cancel();
            group.writeRetry = null;
        }
        startWrite(bucket, group, new CompletableFuture<>());
    }

    private void startWrite(Bucket bucket, ConsumerGroup group, CompletableFuture<Void> write) {
        ConsumerGroupMetadataRecord record = group.snapshot(ASSIGNOR.name(), clock.milliseconds());
        group.currentWrite = write;
        runIo(
                bucket,
                leader -> leader.persistGroupMetadata(record),
                (ignored, failure) -> finishWrite(bucket, group, failure));
    }

    private void finishWrite(Bucket bucket, ConsumerGroup group, @Nullable Throwable failure) {
        FutureUtils.doForward(null, failure, group.currentWrite);
        if (group.pendingWrite != null) {
            // A complete snapshot supersedes even a failed write, but must never overtake it.
            CompletableFuture<Void> next = group.pendingWrite;
            group.pendingWrite = null;
            startWrite(bucket, group, next);
        } else if (failure != null) {
            LOG.warn("Failed persisting consumer group {}, retrying.", group.id, failure);
            group.writeRetry =
                    scheduleTimeout(
                            bucket,
                            RETRY_DELAY_MS,
                            timer -> {
                                if (group.writeRetry == timer) {
                                    persist(bucket, group);
                                }
                            });
        } else {
            if (group.recoveryWrite != null) {
                group.recoveryWrite.complete(null);
                group.recoveryWrite = null;
            }
            if (group.members.isEmpty()) {
                scheduleEmptyCheck(bucket, group);
            }
        }
    }

    private void scheduleEmptyCheck(Bucket bucket, ConsumerGroup group) {
        if (config.retentionMs > 0) {
            group.emptyTimer =
                    scheduleTimeout(
                            bucket,
                            config.retentionMs,
                            timer -> {
                                if (group.emptyTimer == timer) {
                                    checkEmptyGroup(bucket, group, timer);
                                }
                            });
        }
    }

    private void checkEmptyGroup(Bucket bucket, ConsumerGroup group, ConsumerGroupTimeout timer) {
        // An offset commit may have renewed the row since the last managed heartbeat.
        // Only discard the epoch after the KV store has actually expired the row.
        GroupId id = group.id;
        runIo(
                bucket,
                leader -> CompletableFuture.completedFuture(leader.hasGroupMetadata(id)),
                (present, failure) -> {
                    if (group.emptyTimer != timer) {
                        return;
                    }
                    if (failure != null) {
                        LOG.warn("Could not check retention for consumer group {}.", id, failure);
                    }
                    if (failure != null || present) {
                        scheduleEmptyCheck(bucket, group);
                    } else if (bucket.groups.remove(id.getGroupId(), group)) {
                        group.unload();
                    }
                });
    }

    private CompletableFuture<ConsumerGroupHeartbeatResponse> afterWrite(
            Bucket bucket,
            ConsumerGroup group,
            @Nullable ConsumerGroupMember member,
            ConsumerGroupHeartbeatResponse response) {
        CompletableFuture<Void> durable =
                group.pendingWrite == null ? group.currentWrite : group.pendingWrite;
        return durable.handle(
                (ignored, failure) -> {
                    if (!isCurrent(bucket)) {
                        return errorResponse(notOwner(bucket.key));
                    }
                    if (failure != null) {
                        return errorResponse(failure);
                    }
                    // A delayed ISR acknowledgement can arrive after eviction and rejoin.
                    if (member != null && group.members.get(member.id) != member) {
                        return errorResponse(
                                new UnknownMemberIdException("Member has left " + group.id));
                    }
                    if (member != null && member.memberEpoch != response.getMemberEpoch()) {
                        return errorResponse(
                                new FencedMemberEpochException("Member epoch has advanced."));
                    }
                    return response;
                });
    }

    private boolean isCurrent(Bucket bucket) {
        return !closed.get() && !bucket.unloaded && bucket.leader.isCurrent();
    }

    private long monotonicMs() {
        return TimeUnit.NANOSECONDS.toMillis(clock.nanoseconds());
    }

    private static boolean hasSubscriptions(ConsumerGroupHeartbeatRequest request) {
        return request.hasHasSubscribedTables() && request.isHasSubscribedTables();
    }

    private static boolean hasOwnedBuckets(ConsumerGroupHeartbeatRequest request) {
        return request.hasHasOwnedBuckets() && request.isHasOwnedBuckets();
    }

    private static NotConsumerGroupOwnerException notOwner(TableBucket key) {
        return new NotConsumerGroupOwnerException("Lost ownership of " + key);
    }

    private static UnknownMemberIdException unknownMember(Heartbeat request) {
        return new UnknownMemberIdException("Unknown member " + request.memberId);
    }

    private static ConsumerGroupHeartbeatResponse errorResponse(Throwable failure) {
        ApiError error = ApiError.fromThrowable(failure);
        return new ConsumerGroupHeartbeatResponse()
                .setErrorCode(error.error().code())
                .setErrorMessage(error.messageWithFallback());
    }

    private static final class Heartbeat {
        final GroupId groupId;
        final String memberId;
        final int memberEpoch;
        final String clientHost;
        @Nullable final String clientId;
        @Nullable final String instanceId;
        @Nullable final Integer rebalanceTimeoutMs;
        @Nullable final Long boundTableId;
        @Nullable final Set<TablePath> subscriptions;
        @Nullable final Set<TableBucket> ownedBuckets;

        Heartbeat(GroupId groupId, ConsumerGroupHeartbeatRequest request, String clientHost) {
            this.groupId = groupId;
            this.clientHost = clientHost;
            memberId = request.getMemberId();
            memberEpoch = request.getMemberEpoch();
            clientId = request.hasClientId() ? request.getClientId() : null;
            // Reserved for static membership. It must not affect dynamic member identity.
            instanceId = request.hasInstanceId() ? request.getInstanceId() : null;
            rebalanceTimeoutMs =
                    request.hasRebalanceTimeoutMs() ? request.getRebalanceTimeoutMs() : null;
            boundTableId = request.hasBoundTableId() ? request.getBoundTableId() : null;
            subscriptions =
                    hasSubscriptions(request)
                            ? Collections.unmodifiableSet(
                                    ConsumerGroupMember.subscriptions(
                                            request.getSubscribedTablesList()))
                            : null;
            ownedBuckets =
                    hasOwnedBuckets(request)
                            ? Collections.unmodifiableSet(
                                    ConsumerGroupBuckets.decode(request.getOwnedBucketsList()))
                            : null;
        }
    }

    static final class Bucket {
        final TableBucket key;
        final ConsumerGroupMetadataStore.Leader leader;
        final Map<String, ConsumerGroup> groups = new HashMap<>();
        boolean ready;
        // The I/O executor checks this fence before starting queued work.
        volatile boolean unloaded;
        @Nullable ConsumerGroupTimeout loadRetry;

        Bucket(TableBucket key, ConsumerGroupMetadataStore.Leader leader) {
            this.key = key;
            this.leader = leader;
        }

        void unload() {
            unloaded = true;
            if (loadRetry != null) {
                loadRetry.cancel();
            }
            for (ConsumerGroup group : groups.values()) {
                group.unload();
                // The store's acknowledgement may never arrive after leadership loss.
                if (!group.currentWrite.isDone()) {
                    group.currentWrite.completeExceptionally(notOwner(key));
                }
                if (group.pendingWrite != null) {
                    group.pendingWrite.completeExceptionally(notOwner(key));
                }
            }
        }
    }
}
