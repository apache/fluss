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
import org.apache.fluss.exception.ConsumerGroupIdNotFoundException;
import org.apache.fluss.exception.ConsumerGroupOwnerLoadingException;
import org.apache.fluss.exception.FencedMemberEpochException;
import org.apache.fluss.exception.GroupMaxSizeReachedException;
import org.apache.fluss.exception.GroupNotEmptyException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.NotConsumerGroupOwnerException;
import org.apache.fluss.exception.StaleMemberEpochException;
import org.apache.fluss.exception.UnknownMemberIdException;
import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroup;
import org.apache.fluss.rpc.messages.PbListedGroup;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.metadata.MetadataChangeListener;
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
import java.util.Collection;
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
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Owns managed groups on local consumer-offsets leaders. A bucket instance fences callbacks from
 * previous leadership terms, including stop and recreation at the same epoch. Each offsets bucket
 * and all of its groups are confined to one event thread.
 */
@Internal
@ThreadSafe
public final class ConsumerGroupCoordinator
        implements ReplicaLeadershipListener, MetadataChangeListener, AutoCloseable {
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

    /** Starts timers and subscribes to topology and leadership changes before serving RPCs. */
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
        cache.registerMetadataChangeListener(coordinator);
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

    /** Validates the member and orders its commit before any subsequent membership change. */
    public CompletableFuture<Map<TableBucket, Errors>> commitOffsets(
            GroupId id,
            CommitConsumerOffsetsRequest request,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets) {
        // The RPC buffer can be recycled before the event runs.
        int epoch = request.hasMemberEpoch() ? request.getMemberEpoch() : -1;
        String memberId = request.hasMemberId() ? request.getMemberId() : null;
        return submit(
                id,
                (bucket, group) -> {
                    if (epoch >= 0) {
                        validateCommit(id, group, memberId, epoch, offsets.keySet());
                    } else {
                        requireEmpty(group);
                    }
                    if (offsets.isEmpty()) {
                        return CompletableFuture.completedFuture(Collections.emptyMap());
                    }
                    if (group == null) {
                        return appendOffsets(
                                bucket,
                                id,
                                offsets,
                                ConsumerGroupMetadataRecord.simple(id),
                                CompletableFuture.completedFuture(null));
                    }

                    // Freeze any coalesced snapshot before a later membership change can replace
                    // the epoch we validated. Its failure must also fail this commit.
                    if (group.currentWrite.isCompletedExceptionally()) {
                        persist(bucket, group);
                    }
                    flushPending(bucket, group);
                    if (epoch < 0) {
                        // Keep the empty managed epoch and invalidate any in-flight expiry check.
                        scheduleEmptyCheck(bucket, group);
                        return appendOffsets(
                                bucket,
                                id,
                                offsets,
                                group.snapshot(ASSIGNOR.name(), clock.milliseconds()),
                                group.currentWrite);
                    }
                    return commitManagedOffsets(bucket, group, offsets);
                });
    }

    private static void validateCommit(
            GroupId id,
            @Nullable ConsumerGroup group,
            @Nullable String memberId,
            int epoch,
            Set<TableBucket> sources) {
        ConsumerGroupMember member =
                group == null || memberId == null ? null : group.members.get(memberId);
        if (member == null) {
            throw new UnknownMemberIdException("Unknown member of " + id);
        }
        if (epoch > member.memberEpoch) {
            throw new StaleMemberEpochException(
                    "Commit epoch " + epoch + " exceeds member epoch " + member.memberEpoch);
        }
        // Assignment epochs survive unrelated rebalances and pending revocation, and are
        // removed at release. Validate the entire request before appending any of its rows.
        for (TableBucket source : sources) {
            Integer assigned = member.assignmentEpoch(source);
            if (assigned == null
                    || epoch < assigned
                    || !member.id.equals(group.currentBucketOwner.get(source))) {
                throw new StaleMemberEpochException(
                        "Member " + member.id + " does not own " + source + " at epoch " + epoch);
            }
        }
    }

    private CompletableFuture<Map<TableBucket, Errors>> commitManagedOffsets(
            Bucket bucket,
            ConsumerGroup group,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets) {
        long now = clock.milliseconds();
        long previous = group.groupStateTimestamp;
        CompletableFuture<Void> snapshot = group.currentWrite;
        ConsumerGroupMetadataRecord renewal =
                now - previous >= config.renewalIntervalMs
                        ? group.snapshot(ASSIGNOR.name(), now)
                        : null;
        CompletableFuture<Map<TableBucket, Errors>> result =
                appendOffsets(bucket, group.id, offsets, renewal, snapshot)
                        .whenComplete(
                                (results, failure) -> {
                                    if (failure == null) {
                                        long committed = clock.milliseconds();
                                        results.forEach(
                                                (source, error) -> {
                                                    if (error == Errors.NONE) {
                                                        group.recordCommit(source, committed);
                                                    }
                                                });
                                    }
                                    if (renewal != null
                                            && (failure != null
                                                    || !results.containsValue(Errors.NONE))
                                            && group.currentWrite == snapshot
                                            && group.groupStateTimestamp == now) {
                                        group.groupStateTimestamp = previous;
                                    }
                                });
        if (renewal != null || now - group.lastOffsetRenewal >= config.renewalIntervalMs) {
            // Select idle rows only after recording which offsets this commit refreshed.
            trackWrite(bucket, group.id, result);
            scheduleOffsetRenewal(bucket, group, now);
        }
        return result;
    }

    private CompletableFuture<Map<TableBucket, Errors>> appendOffsets(
            Bucket bucket,
            GroupId id,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets,
            @Nullable ConsumerGroupMetadataRecord marker,
            CompletableFuture<Void> snapshot) {
        // Order local appends, but allow the next one to proceed while the ISR ack is pending.
        Function<ConsumerGroupMetadataStore.Leader, CompletableFuture<Map<TableBucket, Errors>>>
                append = leader -> leader.commitOffsets(id, offsets, marker);
        CompletableFuture<CompletableFuture<Map<TableBucket, Errors>>> appended =
                ordered(
                        bucket,
                        id,
                        () -> snapshot.thenCompose(ignored -> supplyIo(bucket, append)));
        return appended.thenCompose(ack -> awaitAck(bucket, ack));
    }

    /** Orders tombstones with renewals so an earlier lookup cannot resurrect a deleted offset. */
    public CompletableFuture<Map<TableBucket, Errors>> deleteOffsets(
            GroupId id, List<TableBucket> requestedBuckets) {
        return submit(
                id,
                (bucket, group) ->
                        orderedIo(
                                bucket, id, leader -> leader.deleteOffsets(id, requestedBuckets)));
    }

    /** Deletes one inactive group after its outstanding snapshots and commits have finished. */
    public CompletableFuture<Void> deleteGroup(GroupId id) {
        return submit(
                id,
                (bucket, group) -> {
                    requireEmpty(group);
                    if (group != null) {
                        flushPending(bucket, group);
                        group.deleting = true;
                        group.cancelMaintenance();
                    }
                    CompletableFuture<Void> deletion =
                            orderedIo(bucket, id, leader -> leader.deleteGroup(id));
                    if (group == null) {
                        return deletion;
                    }
                    return deletion.whenComplete(
                            (ignored, failure) -> {
                                if (bucket.unloaded) {
                                    return;
                                }
                                group.deleting = false;
                                if (failure == null) {
                                    bucket.removeGroup(group);
                                } else if (group.currentWrite.isCompletedExceptionally()) {
                                    retryWrite(bucket, group);
                                } else {
                                    scheduleEmptyCheck(bucket, group);
                                }
                            });
                });
    }

    /** Returns a detached snapshot, looking up a simple group's marker only on a cache miss. */
    public CompletableFuture<PbDescribedConsumerGroup> describeGroup(GroupId id) {
        return submit(
                id,
                (bucket, group) -> {
                    if (group != null) {
                        return CompletableFuture.completedFuture(describe(group));
                    }
                    return supplyIo(bucket, leader -> leader.hasGroupMetadata(id))
                            .thenApply(
                                    present -> {
                                        ConsumerGroup joined = bucket.groups.get(id.getGroupId());
                                        if (joined != null) {
                                            ensureAvailable(joined);
                                            return describe(joined);
                                        }
                                        if (!present) {
                                            throw new ConsumerGroupIdNotFoundException(
                                                    "Unknown consumer group " + id);
                                        }
                                        return new PbDescribedConsumerGroup()
                                                .setGroupId(id.getGroupId())
                                                .setGroupState(ConsumerGroupState.EMPTY.getCode())
                                                .setGroupEpoch(-1)
                                                .setTargetAssignmentEpoch(-1)
                                                .setIsSimpleConsumerGroup(true);
                                    });
                });
    }

    private static PbDescribedConsumerGroup describe(ConsumerGroup group) {
        PbDescribedConsumerGroup result =
                new PbDescribedConsumerGroup()
                        .setGroupId(group.id.getGroupId())
                        .setGroupState(group.state.getCode())
                        .setGroupEpoch(group.groupEpoch)
                        .setTargetAssignmentEpoch(group.targetAssignmentEpoch)
                        .setAssignorName(ASSIGNOR.name())
                        .setIsSimpleConsumerGroup(false);
        for (ConsumerGroupMember member : group.members.values()) {
            member.describe(result.addMember(), group.paths);
        }
        return result;
    }

    /** Lists live managed states, scanning simple markers only when EMPTY can match. */
    public CompletableFuture<List<PbListedGroup>> listGroups(
            Supplier<List<String>> simpleGroupIds, int[] statesFilter) {
        Set<Integer> filter = new HashSet<>();
        for (int state : statesFilter) {
            filter.add(state);
        }
        Set<String> simple =
                filter.isEmpty() || filter.contains(ConsumerGroupState.EMPTY.getCode())
                        ? new HashSet<>(simpleGroupIds.get())
                        : Collections.emptySet();
        return events.mapShards(this::managedStates)
                .thenApply(shards -> mergeListings(shards, simple, filter));
    }

    private static List<PbListedGroup> mergeListings(
            Collection<Map<String, ConsumerGroupState>> shards,
            Set<String> simple,
            Set<Integer> filter) {
        List<PbListedGroup> results = new ArrayList<>();
        for (Map<String, ConsumerGroupState> shard : shards) {
            // The first managed join may race with the earlier scan of simple markers.
            simple.removeAll(shard.keySet());
            shard.forEach(
                    (id, state) -> {
                        if (filter.isEmpty() || filter.contains(state.getCode())) {
                            results.add(
                                    new PbListedGroup()
                                            .setGroupId(id)
                                            .setGroupState(state.getCode())
                                            .setIsSimpleConsumerGroup(false));
                        }
                    });
        }
        for (String id : simple) {
            results.add(
                    new PbListedGroup()
                            .setGroupId(id)
                            .setGroupState(ConsumerGroupState.EMPTY.getCode())
                            .setIsSimpleConsumerGroup(true));
        }
        return results;
    }

    private Map<String, ConsumerGroupState> managedStates(Collection<Bucket> buckets) {
        Map<String, ConsumerGroupState> states = new HashMap<>();
        for (Bucket bucket : buckets) {
            if (!isCurrent(bucket)) {
                throw notOwner(bucket.key);
            }
            if (!bucket.ready) {
                throw new ConsumerGroupOwnerLoadingException(
                        "Loading consumer groups for " + bucket.key);
            }
            bucket.groups.forEach((id, group) -> states.put(id, group.state));
        }
        return states;
    }

    private void scheduleOffsetRenewal(Bucket bucket, ConsumerGroup group, long now) {
        long previous = group.lastOffsetRenewal;
        group.lastOffsetRenewal = now;
        // The queue covers lookup through rewrite. A newer commit or tombstone cannot land
        // between them, and failed maintenance does not fail the triggering RPC.
        ordered(bucket, group.id, () -> renewIdleOffsets(bucket, group))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null && !bucket.unloaded) {
                                if (group.lastOffsetRenewal == now) {
                                    group.lastOffsetRenewal = previous;
                                }
                                LOG.warn(
                                        "Failed renewing idle offsets for group {}.",
                                        group.id,
                                        failure);
                            }
                        });
    }

    private CompletableFuture<Void> renewIdleOffsets(Bucket bucket, ConsumerGroup group) {
        List<TableBucket> idle =
                group.idleBuckets(
                        clock.milliseconds(), config.renewalIntervalMs, cache.getSnapshot());
        if (idle.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return submitIo(bucket, leader -> leader.renewOffsets(group.id, idle))
                .thenAccept(
                        renewed -> {
                            long now = clock.milliseconds();
                            renewed.forEach(source -> group.recordCommit(source, now));
                        });
    }

    private <T> CompletableFuture<T> submit(
            GroupId id, BiFunction<Bucket, ConsumerGroup, CompletableFuture<T>> action) {
        TableBucket key = store.ownerBucket(id);
        CompletableFuture<T> result = new CompletableFuture<>();
        Runnable event =
                () -> {
                    try {
                        Bucket bucket = readyBucket(key);
                        ConsumerGroup group = bucket.groups.get(id.getGroupId());
                        ensureAvailable(group);
                        action.apply(bucket, group)
                                .whenComplete(
                                        (value, failure) ->
                                                FutureUtils.doForward(value, failure, result));
                    } catch (Exception e) {
                        result.completeExceptionally(e);
                    }
                };
        if (closed.get() || !events.enqueue(key, event)) {
            result.completeExceptionally(notOwner(key));
        }
        return result;
    }

    private Bucket readyBucket(TableBucket key) {
        Bucket bucket = events.buckets(key).get(key);
        if (bucket == null || !bucket.ready || !isCurrent(bucket)) {
            if (closed.get() || store.localLeader(key) == null) {
                throw notOwner(key);
            }
            throw new ConsumerGroupOwnerLoadingException("Loading consumer groups for " + key);
        }
        return bucket;
    }

    private static void ensureAvailable(@Nullable ConsumerGroup group) {
        if (group != null && group.deleting) {
            throw new ConsumerGroupOwnerLoadingException("Group is being removed " + group.id);
        }
    }

    private static void requireEmpty(@Nullable ConsumerGroup group) {
        if (group != null && !group.members.isEmpty()) {
            throw new GroupNotEmptyException("Consumer group " + group.id + " has active members.");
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

    /** {@inheritDoc} */
    @Override
    public void onMetadataChanged(Set<TablePath> changedTablePaths) {
        if (closed.get() || changedTablePaths.isEmpty()) {
            return;
        }
        events.broadcast(buckets -> reconcileTopology(buckets, changedTablePaths));
    }

    private void reconcileTopology(Collection<Bucket> buckets, Set<TablePath> changedTablePaths) {
        for (Bucket bucket : buckets) {
            if (!bucket.ready || bucket.groupsByTable.isEmpty() || !isCurrent(bucket)) {
                continue;
            }
            Set<ConsumerGroup> affected = new HashSet<>();
            for (TablePath path : changedTablePaths) {
                affected.addAll(bucket.groupsByTable.getOrDefault(path, Collections.emptySet()));
            }
            for (ConsumerGroup group : affected) {
                if (!group.deleting && group.refreshTarget(ASSIGNOR, cache.getSnapshot(), clock)) {
                    persist(bucket, group);
                }
            }
        }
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
        cache.unregisterMetadataChangeListener(this);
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
            Bucket bucket = readyBucket(key);
            if (authorize != null && request.subscriptions != null) {
                request.subscriptions.forEach(authorize);
            }
            String id = request.groupId.getGroupId();
            ConsumerGroup group = bucket.groups.get(id);
            ensureAvailable(group);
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
            if (request.instanceId != null && !request.instanceId.equals(member.instanceId)) {
                member.instanceId = request.instanceId;
                changed = true;
            }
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
            bucket.updateSubscriptions(group);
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
        long now = clock.milliseconds();
        if (changed
                || group.currentWrite.isCompletedExceptionally()
                || now - group.groupStateTimestamp >= config.renewalIntervalMs) {
            persist(bucket, group);
        } else if (now - group.lastOffsetRenewal >= config.renewalIntervalMs) {
            scheduleOffsetRenewal(bucket, group, now);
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
        bucket.updateSubscriptions(group);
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

    // The same per-group queue orders writes across simple/managed transitions. Only the
    // owning shard advances it. An offset failure must not poison later metadata snapshots.
    private <T> CompletableFuture<T> ordered(
            Bucket bucket, GroupId id, Supplier<CompletableFuture<T>> action) {
        CompletableFuture<?> previous = bucket.pendingWrites.get(id);
        if (previous == null) {
            previous = CompletableFuture.completedFuture(null);
        }
        CompletableFuture<T> next =
                previous.handle(
                                (ignored, failure) -> {
                                    if (!isCurrent(bucket)) {
                                        throw notOwner(bucket.key);
                                    }
                                    return action.get();
                                })
                        .thenCompose(Function.identity());
        trackWrite(bucket, id, next);
        return next;
    }

    private static void trackWrite(Bucket bucket, GroupId id, CompletableFuture<?> next) {
        bucket.pendingWrites.put(id, next);
        next.whenComplete((ignored, failure) -> bucket.pendingWrites.remove(id, next));
    }

    private <T> CompletableFuture<T> orderedIo(
            Bucket bucket,
            GroupId id,
            Function<ConsumerGroupMetadataStore.Leader, CompletableFuture<T>> operation) {
        return ordered(bucket, id, () -> submitIo(bucket, operation));
    }

    private <T> CompletableFuture<T> supplyIo(
            Bucket bucket, Function<ConsumerGroupMetadataStore.Leader, T> operation) {
        return submitIo(
                bucket, leader -> CompletableFuture.completedFuture(operation.apply(leader)));
    }

    private <T> CompletableFuture<T> submitIo(
            Bucket bucket,
            Function<ConsumerGroupMetadataStore.Leader, CompletableFuture<T>> operation) {
        CompletableFuture<T> result = bucket.trackIo();
        runIo(bucket, operation, (value, failure) -> FutureUtils.doForward(value, failure, result));
        return result;
    }

    private <T> CompletableFuture<T> awaitAck(Bucket bucket, CompletableFuture<T> ack) {
        if (ack.isDone()) {
            return ack;
        }
        CompletableFuture<T> result = bucket.trackIo();
        ack.whenComplete(
                (value, failure) ->
                        enqueueIfCurrent(
                                bucket, () -> FutureUtils.doForward(value, failure, result)));
        return result;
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
        ServerMetadataSnapshot snapshot = cache.getSnapshot();
        bucket.groups.putAll(restored);
        for (ConsumerGroup group : restored.values()) {
            group.activate();
            bucket.updateSubscriptions(group);
            for (ConsumerGroupMember member : group.members.values()) {
                resetSession(bucket, group, member);
                armRevocation(bucket, group, member);
            }
            if (group.refreshTarget(ASSIGNOR, snapshot, clock)) {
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
                                // Notifications processed while recovery writes were outstanding
                                // skipped this bucket. Catch up before its first heartbeat.
                                if (!repairs.isEmpty() && cache.getSnapshot() != snapshot) {
                                    reconcileTopology(
                                            Collections.singleton(bucket),
                                            bucket.groupsByTable.keySet());
                                }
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

    private void flushPending(Bucket bucket, ConsumerGroup group) {
        if (group.pendingWrite != null) {
            CompletableFuture<Void> next = group.pendingWrite;
            group.pendingWrite = null;
            startWrite(bucket, group, next);
        }
    }

    private void startWrite(Bucket bucket, ConsumerGroup group, CompletableFuture<Void> write) {
        long now = clock.milliseconds();
        boolean renew =
                !group.members.isEmpty()
                        && now - Math.min(group.groupStateTimestamp, group.lastOffsetRenewal)
                                >= config.renewalIntervalMs;
        ConsumerGroupMetadataRecord record = group.snapshot(ASSIGNOR.name(), now);
        group.currentWrite = write;
        orderedIo(bucket, group.id, leader -> leader.persistGroupMetadata(record))
                .whenComplete(
                        (ignored, failure) -> {
                            FutureUtils.doForward(null, failure, write);
                            if (!bucket.unloaded
                                    && group.currentWrite == write
                                    && !group.deleting) {
                                finishWrite(bucket, group, failure);
                            }
                        });
        if (renew) {
            scheduleOffsetRenewal(bucket, group, now);
        }
    }

    private void finishWrite(Bucket bucket, ConsumerGroup group, @Nullable Throwable failure) {
        if (group.pendingWrite != null) {
            // A complete snapshot supersedes even a failed write, but must never overtake it.
            flushPending(bucket, group);
        } else if (failure != null) {
            LOG.warn("Failed persisting consumer group {}, retrying.", group.id, failure);
            retryWrite(bucket, group);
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

    private void retryWrite(Bucket bucket, ConsumerGroup group) {
        group.writeRetry =
                scheduleTimeout(
                        bucket,
                        RETRY_DELAY_MS,
                        timer -> {
                            if (group.writeRetry == timer) {
                                persist(bucket, group);
                            }
                        });
    }

    private void scheduleEmptyCheck(Bucket bucket, ConsumerGroup group) {
        if (config.retentionMs > 0) {
            group.cancelEmptyTimer();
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
                    } else {
                        bucket.removeGroup(group);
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
        final Map<TablePath, Set<ConsumerGroup>> groupsByTable = new HashMap<>();
        final Map<GroupId, CompletableFuture<?>> pendingWrites = new HashMap<>();
        final Set<CompletableFuture<?>> inFlight = new HashSet<>();
        boolean ready;
        // The I/O executor checks this fence before starting queued work.
        volatile boolean unloaded;
        @Nullable ConsumerGroupTimeout loadRetry;

        Bucket(TableBucket key, ConsumerGroupMetadataStore.Leader leader) {
            this.key = key;
            this.leader = leader;
        }

        void updateSubscriptions(ConsumerGroup group) {
            Set<TablePath> subscriptions = new HashSet<>();
            for (ConsumerGroupMember member : group.members.values()) {
                subscriptions.addAll(member.subscriptions);
            }
            setSubscriptions(group, subscriptions);
        }

        void removeGroup(ConsumerGroup group) {
            if (groups.remove(group.id.getGroupId(), group)) {
                setSubscriptions(group, Collections.emptySet());
                group.unload();
            }
        }

        private void setSubscriptions(ConsumerGroup group, Set<TablePath> subscriptions) {
            for (TablePath path : group.subscriptions) {
                if (!subscriptions.contains(path)) {
                    Set<ConsumerGroup> subscribers = groupsByTable.get(path);
                    subscribers.remove(group);
                    if (subscribers.isEmpty()) {
                        groupsByTable.remove(path);
                    }
                }
            }
            for (TablePath path : subscriptions) {
                if (!group.subscriptions.contains(path)) {
                    groupsByTable.computeIfAbsent(path, ignored -> new HashSet<>()).add(group);
                }
            }
            group.subscriptions = subscriptions;
        }

        <T> CompletableFuture<T> trackIo() {
            CompletableFuture<T> result = new CompletableFuture<>();
            inFlight.add(result);
            result.whenComplete((ignored, failure) -> inFlight.remove(result));
            return result;
        }

        void unload() {
            unloaded = true;
            groupsByTable.clear();
            for (CompletableFuture<?> result : new ArrayList<>(inFlight)) {
                result.completeExceptionally(notOwner(key));
            }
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
