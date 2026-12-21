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
import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.ServerMetadataSnapshot;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.ConsumerGroupMetricGroup;
import org.apache.fluss.server.replica.ReplicaLeadershipListener;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.delay.DelayedOperation;
import org.apache.fluss.server.replica.delay.DelayedOperationManager;
import org.apache.fluss.shaded.guava32.com.google.common.util.concurrent.MoreExecutors;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Owns managed groups on local consumer-offsets leaders. A bucket instance fences callbacks from
 * previous leadership terms, including stop and recreation at the same epoch. The lifecycle lock
 * protects publication and removal. It is always acquired before any group lock.
 */
@Internal
@ThreadSafe
public final class ConsumerGroupCoordinator implements ReplicaLeadershipListener, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConsumerGroupCoordinator.class);
    private static final long RETRY_DELAY_MS = 1000L;
    private static final ServerBucketAssignor ASSIGNOR = new UniformServerBucketAssignor();

    private final Object lifecycleLock = new Object();
    private final Map<TableBucket, Bucket> buckets = new ConcurrentHashMap<>();
    private final Map<TablePath, Set<String>> tableToGroups = new ConcurrentHashMap<>();
    private final ConsumerGroupConfig config;
    private final ConsumerGroupMetadataStore store;
    private final TabletServerMetadataCache cache;
    private final ConsumerGroupMetricGroup metrics;
    private final Clock clock;
    private final Executor ioExecutor;
    private final Executor leadershipExecutor;
    private final Consumer<DelayedOperation> schedule;
    private final Runnable shutdown;
    @Nullable private ReplicaManager replicas;
    private volatile boolean closed;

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
        // ReplicaManager notifies us under its state lock. Defer all replica lookups and group
        // locking, preserving the order of transitions even on a multi-threaded IO executor.
        this.leadershipExecutor = MoreExecutors.newSequentialExecutor(ioExecutor);
        this.schedule = schedule;
        this.shutdown = shutdown;
    }

    /**
     * Processes one member synchronously while the request buffer and caller session are valid.
     * Only immutable metadata records and detached responses cross the asynchronous write boundary.
     */
    public CompletableFuture<ConsumerGroupHeartbeatResponse> heartbeat(
            GroupId groupId,
            ConsumerGroupHeartbeatRequest request,
            String clientHost,
            @Nullable Consumer<TablePath> authorize) {
        try {
            TableBucket key = store.ownerBucket(groupId);
            Bucket bucket = buckets.get(key);
            if (bucket == null || !bucket.ready || !isCurrent(bucket)) {
                if (closed || store.localLeader(key) == null) {
                    throw notOwner(key);
                }
                throw new ConsumerGroupOwnerLoadingException("Loading consumer groups for " + key);
            }
            validateRequest(request);
            Set<TablePath> requested =
                    hasSubscriptions(request)
                            ? ConsumerGroupMember.subscriptions(request.getSubscribedTablesList())
                            : null;
            if (authorize != null && requested != null) {
                requested.forEach(authorize);
            }
            ConsumerGroup group = bucket.groups.get(groupId.getGroupId());
            if (group == null) {
                if (request.getMemberEpoch() != 0) {
                    throw unknownMember(request);
                }
                // Do not create unbounded empty groups for rejected joins.
                validateBinding(
                        requested == null ? Collections.emptySet() : requested,
                        request.hasBoundTableId() ? request.getBoundTableId() : null,
                        cache.getSnapshot());
                synchronized (lifecycleLock) {
                    ensureCurrent(bucket);
                    group =
                            bucket.groups.computeIfAbsent(
                                    groupId.getGroupId(),
                                    ignored -> {
                                        ConsumerGroup created = new ConsumerGroup(groupId, metrics);
                                        created.activate();
                                        return created;
                                    });
                }
            }
            synchronized (group.lock) {
                ensureCurrent(bucket);
                if (group.state == ConsumerGroupState.DEAD) {
                    throw new ConsumerGroupOwnerLoadingException(
                            "Group expired while joining " + groupId);
                }
                return handleHeartbeat(bucket, group, request, requested, clientHost, authorize);
            }
        } catch (AuthorizationException denied) {
            throw denied;
        } catch (ApiException e) {
            return CompletableFuture.completedFuture(errorResponse(e));
        }
    }

    /** {@inheritDoc} */
    @Override
    public void onBecomeLeader(TableBucket key, int leaderEpoch) {
        leadershipExecutor.execute(() -> activate(key, leaderEpoch));
    }

    /** {@inheritDoc} */
    @Override
    public void onBecomeFollower(TableBucket key, int leaderEpoch) {
        onStopReplica(key);
    }

    /** {@inheritDoc} */
    @Override
    public void onStopReplica(TableBucket key) {
        leadershipExecutor.execute(
                () -> {
                    synchronized (lifecycleLock) {
                        unload(key);
                    }
                });
    }

    /** Schedules reconciliation after a metadata update, including ID-only table tombstones. */
    public void onMetadataChanged(ClusterMetadata update, ServerMetadataSnapshot previous) {
        if (tableToGroups.isEmpty()) {
            return;
        }
        Set<TablePath> paths = new HashSet<>();
        for (TableMetadata table : update.getTableMetadataList()) {
            paths.add(table.getTableInfo().getTablePath());
            if (table.isDeleted()) {
                previous.getTablePath(table.getTableInfo().getTableId()).ifPresent(paths::add);
            }
        }
        ServerMetadataSnapshot snapshot = cache.getSnapshot();
        for (PartitionMetadata partition : update.getPartitionMetadataList()) {
            snapshot.getTablePath(partition.getTableId()).ifPresent(paths::add);
        }
        if (!paths.isEmpty()) {
            ioExecutor.execute(() -> reconcileTopology(paths));
        }
    }

    /** Fences outstanding work and cancels deadlines before replica shutdown. */
    @Override
    public void close() {
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            closed = true;
            if (replicas != null) {
                replicas.unregisterReplicaLeadershipListener(this);
            }
            new HashSet<>(buckets.keySet()).forEach(this::unload);
        }
        shutdown.run();
    }

    @VisibleForTesting
    ConsumerGroup group(TableBucket bucket, String id) {
        return buckets.get(bucket).groups.get(id);
    }

    private void activate(TableBucket key, int leaderEpoch) {
        ConsumerGroupMetadataStore.Leader leader = store.localLeader(key);
        if (leader == null || leader.epoch() != leaderEpoch) {
            return;
        }
        Bucket bucket = new Bucket(key, leader);
        synchronized (lifecycleLock) {
            if (closed || !leader.isCurrent()) {
                return;
            }
            Bucket previous = buckets.get(key);
            if (previous != null && previous.leader.isCurrent()) {
                return;
            }
            unload(key);
            buckets.put(key, bucket);
        }
        ioExecutor.execute(() -> load(bucket));
    }

    private void reconcileTopology(Set<TablePath> paths) {
        Set<String> affected = new HashSet<>();
        for (TablePath path : paths) {
            affected.addAll(tableToGroups.getOrDefault(path, Collections.emptySet()));
        }
        if (affected.isEmpty()) {
            return;
        }
        for (Bucket bucket : buckets.values()) {
            for (String id : affected) {
                ConsumerGroup group = bucket.groups.get(id);
                if (group == null) {
                    continue;
                }
                synchronized (group.lock) {
                    if (isCurrent(bucket)
                            && !Collections.disjoint(group.subscriptions, paths)
                            && group.refreshTarget(ASSIGNOR, cache.getSnapshot(), clock)) {
                        persist(bucket, group);
                    }
                }
            }
        }
    }

    private void validateRequest(ConsumerGroupHeartbeatRequest request) {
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

    private CompletableFuture<ConsumerGroupHeartbeatResponse> handleHeartbeat(
            Bucket bucket,
            ConsumerGroup group,
            ConsumerGroupHeartbeatRequest request,
            @Nullable Set<TablePath> requested,
            String clientHost,
            @Nullable Consumer<TablePath> authorize) {
        ConsumerGroupMember member = group.members.get(request.getMemberId());
        boolean joining = member == null;
        int epoch = request.getMemberEpoch();
        if (joining) {
            if (epoch != 0) {
                throw unknownMember(request);
            }
            if (group.members.size() >= config.maxSize) {
                throw new GroupMaxSizeReachedException("Consumer group " + group.id + " is full.");
            }
            member = new ConsumerGroupMember(request.getMemberId());
            member.clientHost = clientHost;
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
        if (bound != null && request.hasBoundTableId() && bound != request.getBoundTableId()) {
            throw new InvalidTableException("Cannot replace the bound table ID of a live member.");
        }
        if (!retry && request.hasBoundTableId()) {
            bound = request.getBoundTableId();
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
            if (request.hasClientId() && !request.getClientId().equals(member.clientId)) {
                member.clientId = request.getClientId();
                changed = true;
            }
            if (request.hasRebalanceTimeoutMs()) {
                int timeout = config.clampTimeout(request.getRebalanceTimeoutMs());
                changed |= timeout != member.rebalanceTimeoutMs;
                member.rebalanceTimeoutMs = timeout;
            }
        }
        if (rebalance) {
            member.boundTableId = bound;
            member.subscriptions = subscriptions;
            reindex(group);
            group.rebalance(ASSIGNOR, snapshot, clock);
        }

        Set<TableBucket> owned =
                hasOwnedBuckets(request)
                        ? ConsumerGroupBuckets.decode(request.getOwnedBucketsList())
                        : null;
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
                || group.writes.isCompletedExceptionally()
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
        reindex(group);
        ServerMetadataSnapshot snapshot = cache.getSnapshot();
        group.rebalance(ASSIGNOR, snapshot, clock);
        persist(bucket, group);
    }

    private void reindex(ConsumerGroup group) {
        Set<TablePath> next = new HashSet<>();
        group.members.values().forEach(member -> next.addAll(member.subscriptions));
        updateIndex(group, next);
    }

    private void updateIndex(ConsumerGroup group, Set<TablePath> next) {
        String id = group.id.getGroupId();
        for (TablePath path : group.subscriptions) {
            if (!next.contains(path)) {
                tableToGroups.computeIfPresent(
                        path,
                        (key, groups) -> {
                            groups.remove(id);
                            return groups.isEmpty() ? null : groups;
                        });
            }
        }
        for (TablePath path : next) {
            if (!group.subscriptions.contains(path)) {
                tableToGroups.compute(
                        path,
                        (key, groups) -> {
                            if (groups == null) {
                                groups = ConcurrentHashMap.newKeySet();
                            }
                            groups.add(id);
                            return groups;
                        });
            }
        }
        group.subscriptions = next;
    }

    private void resetSession(Bucket bucket, ConsumerGroup group, ConsumerGroupMember member) {
        member.sessionDeadline = monotonicMs() + config.sessionTimeoutMs;
        // Refresh the deadline in place. A steady heartbeat needs no timer-wheel mutation.
        if (member.sessionTimer == null) {
            scheduleSession(bucket, group, member, config.sessionTimeoutMs);
        }
    }

    private void scheduleSession(
            Bucket bucket, ConsumerGroup group, ConsumerGroupMember member, long delay) {
        member.sessionTimer =
                new ConsumerGroupTimeout(
                        delay,
                        timer -> {
                            synchronized (group.lock) {
                                if (isCurrent(bucket) && member.sessionTimer == timer) {
                                    long remaining = member.sessionDeadline - monotonicMs();
                                    if (remaining > 0) {
                                        scheduleSession(bucket, group, member, remaining);
                                    } else {
                                        evict(bucket, group, member);
                                    }
                                }
                            }
                        });
        schedule.accept(member.sessionTimer);
    }

    private void armRevocation(Bucket bucket, ConsumerGroup group, ConsumerGroupMember member) {
        if (!member.bucketsPendingRevocation.isEmpty() && member.rebalanceTimer == null) {
            member.rebalanceTimer =
                    new ConsumerGroupTimeout(
                            member.rebalanceTimeoutMs,
                            timer -> {
                                synchronized (group.lock) {
                                    if (isCurrent(bucket) && member.rebalanceTimer == timer) {
                                        evict(bucket, group, member);
                                    }
                                }
                            });
            schedule.accept(member.rebalanceTimer);
        }
    }

    private void load(Bucket bucket) {
        if (!isCurrent(bucket)) {
            return;
        }
        long start = monotonicMs();
        Map<String, ConsumerGroup> restored = new HashMap<>();
        try {
            for (ConsumerGroupMetadataRecord record : bucket.leader.scanGroupMetadata()) {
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
            synchronized (lifecycleLock) {
                if (isCurrent(bucket)) {
                    LOG.warn("Failed loading consumer groups for {}, retrying.", bucket.key, e);
                    bucket.loadRetry =
                            new ConsumerGroupTimeout(
                                    RETRY_DELAY_MS,
                                    ignored -> ioExecutor.execute(() -> load(bucket)));
                    schedule.accept(bucket.loadRetry);
                }
            }
            return;
        }
        synchronized (lifecycleLock) {
            if (!isCurrent(bucket)) {
                return;
            }
            List<CompletableFuture<Void>> repairs = new ArrayList<>();
            bucket.groups.putAll(restored);
            for (ConsumerGroup group : restored.values()) {
                synchronized (group.lock) {
                    group.activate();
                    reindex(group);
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
    }

    private void unload(TableBucket key) {
        Bucket bucket = buckets.remove(key);
        if (bucket != null) {
            if (bucket.loadRetry != null) {
                bucket.loadRetry.cancel();
            }
            for (ConsumerGroup group : bucket.groups.values()) {
                synchronized (group.lock) {
                    updateIndex(group, Collections.emptySet());
                    group.unload();
                }
            }
        }
    }

    private void persist(Bucket bucket, ConsumerGroup group) {
        if (group.writePending) {
            // All mutations before the next snapshot share its durability future.
            return;
        }
        if (group.writeRetry != null) {
            group.writeRetry.cancel();
            group.writeRetry = null;
        }
        CompletableFuture<ConsumerGroupMetadataRecord> snapshot;
        if (group.writes.isDone()) {
            snapshot =
                    CompletableFuture.completedFuture(
                            group.snapshot(ASSIGNOR.name(), clock.milliseconds()));
        } else {
            // A complete snapshot supersedes a failed write, but must never overtake it.
            group.writePending = true;
            snapshot =
                    group.writes.handleAsync(
                            (ignored, failure) -> {
                                synchronized (group.lock) {
                                    group.writePending = false;
                                    ensureCurrent(bucket);
                                    return group.snapshot(ASSIGNOR.name(), clock.milliseconds());
                                }
                            },
                            ioExecutor);
        }
        CompletableFuture<Void> write =
                snapshot.thenComposeAsync(
                        record -> {
                            ensureCurrent(bucket);
                            return bucket.leader.persistGroupMetadata(record);
                        },
                        ioExecutor);
        group.writes = write;
        write.whenComplete(
                (ignored, failure) -> {
                    synchronized (group.lock) {
                        if (!isCurrent(bucket) || group.writes != write) {
                            return;
                        }
                        if (failure != null) {
                            LOG.warn(
                                    "Failed persisting consumer group {}, retrying.",
                                    group.id,
                                    failure);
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
                });
    }

    private void retryWrite(Bucket bucket, ConsumerGroup group) {
        group.writeRetry =
                new ConsumerGroupTimeout(
                        RETRY_DELAY_MS,
                        timer -> {
                            synchronized (group.lock) {
                                if (isCurrent(bucket) && group.writeRetry == timer) {
                                    persist(bucket, group);
                                }
                            }
                        });
        schedule.accept(group.writeRetry);
    }

    private void scheduleEmptyCheck(Bucket bucket, ConsumerGroup group) {
        if (config.retentionMs > 0) {
            group.emptyTimer =
                    new ConsumerGroupTimeout(
                            config.retentionMs,
                            timer ->
                                    ioExecutor.execute(
                                            () -> checkEmptyGroup(bucket, group, timer)));
            schedule.accept(group.emptyTimer);
        }
    }

    private void checkEmptyGroup(Bucket bucket, ConsumerGroup group, ConsumerGroupTimeout timer) {
        if (!isCurrent(bucket)) {
            return;
        }
        // An offset commit may have renewed the row since the last managed heartbeat.
        // Only discard the epoch after the KV store has actually expired the row.
        boolean present = true;
        try {
            present = bucket.leader.hasGroupMetadata(group.id);
        } catch (Exception failure) {
            LOG.warn("Could not check retention for consumer group {}.", group.id, failure);
        }
        synchronized (group.lock) {
            if (!isCurrent(bucket) || group.emptyTimer != timer) {
                return;
            }
            if (present) {
                scheduleEmptyCheck(bucket, group);
            } else if (bucket.groups.remove(group.id.getGroupId(), group)) {
                group.unload();
            }
        }
    }

    private CompletableFuture<ConsumerGroupHeartbeatResponse> afterWrite(
            Bucket bucket,
            ConsumerGroup group,
            @Nullable ConsumerGroupMember member,
            ConsumerGroupHeartbeatResponse response) {
        return group.writes.handle(
                (ignored, failure) -> {
                    synchronized (group.lock) {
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
                    }
                });
    }

    private boolean isCurrent(Bucket bucket) {
        return !closed && buckets.get(bucket.key) == bucket && bucket.leader.isCurrent();
    }

    private void ensureCurrent(Bucket bucket) {
        if (!isCurrent(bucket)) {
            throw notOwner(bucket.key);
        }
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

    private static UnknownMemberIdException unknownMember(ConsumerGroupHeartbeatRequest request) {
        return new UnknownMemberIdException("Unknown member " + request.getMemberId());
    }

    private static ConsumerGroupHeartbeatResponse errorResponse(Throwable failure) {
        ApiError error = ApiError.fromThrowable(failure);
        return new ConsumerGroupHeartbeatResponse()
                .setErrorCode(error.error().code())
                .setErrorMessage(error.messageWithFallback());
    }

    private static final class Bucket {
        final TableBucket key;
        final ConsumerGroupMetadataStore.Leader leader;
        final Map<String, ConsumerGroup> groups = new ConcurrentHashMap<>();
        volatile boolean ready;
        @Nullable ConsumerGroupTimeout loadRetry;

        Bucket(TableBucket key, ConsumerGroupMetadataStore.Leader leader) {
            this.key = key;
            this.leader = leader;
        }
    }
}
