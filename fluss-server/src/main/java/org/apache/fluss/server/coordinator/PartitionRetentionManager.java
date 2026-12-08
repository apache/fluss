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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.coordinator.event.CheckPartitionDropTasksEvent;
import org.apache.fluss.server.coordinator.event.EventManager;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrRequestContext;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrResponseReceivedEvent;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;

/**
 * Freezes expired lake partitions and deletes them once every bucket leader confirms lake coverage.
 */
@NotThreadSafe
public class PartitionRetentionManager implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(PartitionRetentionManager.class);
    private static final long CHECK_INTERVAL_MS = 30_000;
    private static final int MAX_CHECKS_PER_ROUND = 128;
    private static final int MAX_INFLIGHT_PER_SERVER = 32;

    private final MetadataManager metadataManager;
    private final ZooKeeperClient zkClient;
    private final EventManager eventManager;
    private final CoordinatorContext context;
    private final AutoPartitionManager autoPartitionManager;
    private final Scheduler scheduler;
    private final Clock clock;
    private final Executor ioExecutor;
    private final CoordinatorRequestBatch requestBatch;
    private final Map<TablePartition, DropTask> tasks = new LinkedHashMap<>();
    private final Map<TablePartition, PendingFreeze> pendingFreezes = new HashMap<>();
    private final Map<Long, LakeProgress> lakeProgressByTable = new HashMap<>();
    private ScheduledFuture<?> periodicCheck;
    private long nextCheckId;
    private boolean recovered;
    private volatile boolean closed;

    /** Creates a coordinator using the existing role request batch and shared scheduler. */
    public PartitionRetentionManager(
            MetadataManager metadataManager,
            ZooKeeperClient zkClient,
            CoordinatorChannelManager channelManager,
            EventManager eventManager,
            CoordinatorContext context,
            AutoPartitionManager autoPartitionManager,
            Scheduler scheduler,
            Clock clock,
            Executor ioExecutor) {
        this.metadataManager = metadataManager;
        this.zkClient = zkClient;
        this.eventManager = eventManager;
        this.context = context;
        this.autoPartitionManager = autoPartitionManager;
        this.scheduler = scheduler;
        this.clock = clock == null ? SystemClock.getInstance() : clock;
        this.ioExecutor = ioExecutor;
        this.requestBatch =
                new CoordinatorRequestBatch(channelManager, eventManager, context, b -> null);
    }

    /** Starts periodic reconciliation; the scheduler never accesses task state. */
    public void startup() {
        periodicCheck =
                scheduler.schedule(
                        "partition-retention",
                        () -> {
                            if (!closed) {
                                eventManager.put(new CheckPartitionDropTasksEvent());
                            }
                        },
                        0,
                        CHECK_INTERVAL_MS);
    }

    /** Submits a candidate; eligibility is rechecked before the durable freeze boundary. */
    public void tryDrop(TableInfo table, String partitionName) {
        if (!closed) {
            eventManager.put(
                    new AccessContextEvent<Void>(
                            ignored -> {
                                beginDrop(table, partitionName);
                                return null;
                            }));
        }
    }

    private void beginDrop(TableInfo candidate, String name) {
        if (closed) {
            return;
        }
        try {
            if (!recoverTasks()) {
                return;
            }
            TablePath path = candidate.getTablePath();
            Optional<PartitionRegistration> stored = zkClient.getPartition(path, name);
            if (!stored.isPresent() || stored.get().getTableId() != candidate.getTableId()) {
                return;
            }
            PartitionRegistration partition = stored.get();
            if (!partition.isFrozen()) {
                int tableVersion = zkClient.getTableWithVersion(path).get().zkVersion();
                TableInfo current = metadataManager.getTable(path);
                if (current.getTableId() != candidate.getTableId()
                        || !autoPartitionManager.isExpired(current, name)) {
                    return;
                }
                if (!current.getTableConfig().isDataLakeEnabled()) {
                    metadataManager.dropPartition(
                            path,
                            ResolvedPartitionSpec.fromPartitionName(
                                    current.getPartitionKeys(), name),
                            true);
                    return;
                }
                TablePartition target = partition.toTablePartition();
                PendingFreeze freeze =
                        new PendingFreeze(PhysicalTablePath.of(path, name), tableVersion);
                try {
                    stored = persistFreeze(target, freeze);
                } catch (Exception e) {
                    // A lost reply can hide a committed freeze. Do not activate a new leader
                    // for this partition until the Coordinator knows the outcome.
                    pendingFreezes.putIfAbsent(target, freeze);
                    context.setPartitionFreezePending(partition.getPartitionId(), true);
                    throw e;
                }
                if (!stored.isPresent()) {
                    return;
                }
            }
            register(PhysicalTablePath.of(path, name), stored.get());
            checkTasks();
        } catch (Exception e) {
            // The freeze may have committed before a connection failure. Discover it even if
            // retention is subsequently disabled and this candidate is never submitted again.
            recovered = false;
            LOG.warn(
                    "Failed to start retention for partition {} in {}.",
                    name,
                    candidate.getTablePath(),
                    e);
        }
    }

    /** Checks persisted tasks and sends bounded batches, independently of retention discovery. */
    void checkTasks() {
        if (closed || !recoverTasks()) {
            return;
        }
        requestBatch.newBatch();
        resolvePendingFreezes();
        lakeProgressByTable.forEach(this::loadLakeProgress);
        Map<Integer, Integer> inflightByServer = countInFlightChecks();
        int sent = 0;
        // Rotate visited tasks so a large set of waiting partitions cannot starve later tasks.
        for (TablePartition partition : new ArrayList<>(tasks.keySet())) {
            DropTask task = tasks.remove(partition);
            if (!context.containsPartitionId(partition.getPartitionId())
                    || context.isPartitionQueuedForDeletion(partition)) {
                removeLakeProgressIfUnused(partition.getTableId());
                continue;
            }
            tasks.put(partition, task);
            try {
                if (tryFinish(partition, task)) {
                    continue;
                }
                for (Integer bucketId : context.getPartitionAssignment(partition).keySet()) {
                    TableBucket bucket =
                            new TableBucket(
                                    partition.getTableId(), partition.getPartitionId(), bucketId);
                    BucketCheck check = task.checks.get(bucket);
                    LeaderAndIsr role = context.getBucketLeaderAndIsr(bucket).orElse(null);
                    if ((check != null && !check.isDue(clock.milliseconds()))
                            || role == null
                            || role.leader() < 0
                            || !context.getLiveTabletServers().containsKey(role.leader())
                            || context.shuttingDownTabletServers().contains(role.leader())
                            || inflightByServer.getOrDefault(role.leader(), 0)
                                    >= MAX_INFLIGHT_PER_SERVER) {
                        continue;
                    }
                    long id = ++nextCheckId;
                    requestBatch.addPartitionDropCheck(task.path, bucket, role, id);
                    task.checks
                            .computeIfAbsent(bucket, ignored -> new BucketCheck())
                            .start(
                                    new NotifyLeaderAndIsrRequestContext(
                                            context.getCoordinatorEpoch(),
                                            role.leader(),
                                            role.leaderEpoch(),
                                            role.bucketEpoch(),
                                            null,
                                            id));
                    inflightByServer.merge(role.leader(), 1, Integer::sum);
                    if (++sent >= MAX_CHECKS_PER_ROUND) {
                        break;
                    }
                }
            } catch (Exception e) {
                LOG.warn("Failed to reconcile frozen partition {}.", task.path, e);
            }
            if (sent >= MAX_CHECKS_PER_ROUND) {
                break;
            }
        }
        // A transport timeout retains the control queue head. Its token stays in checks until
        // a terminal callback, channel removal or role change; never enqueue duplicate retries.
        requestBatch.sendRequestToTabletServers(context.getCoordinatorEpoch());
    }

    /** Applies acknowledgements only to the exact current check and role. */
    void onResponse(NotifyLeaderAndIsrResponseReceivedEvent event) {
        if (closed) {
            return;
        }
        Map<TableBucket, NotifyLeaderAndIsrResultForBucket> results = new HashMap<>();
        event.getNotifyLeaderAndIsrResultForBuckets()
                .forEach(r -> results.put(r.getTableBucket(), r));
        for (Map.Entry<TableBucket, NotifyLeaderAndIsrRequestContext> entry :
                event.getRequestContexts().entrySet()) {
            TableBucket bucket = entry.getKey();
            NotifyLeaderAndIsrRequestContext sent = entry.getValue();
            if (bucket.getPartitionId() == null || sent.getPartitionDropCheckId() == 0) {
                continue;
            }
            TablePartition partition =
                    new TablePartition(bucket.getTableId(), bucket.getPartitionId());
            DropTask task = tasks.get(partition);
            BucketCheck check = task == null ? null : task.checks.get(bucket);
            if (check == null
                    || check.state != CheckState.IN_FLIGHT
                    || check.request.getPartitionDropCheckId() != sent.getPartitionDropCheckId()
                    || !isCurrent(bucket, sent)
                    || event.getResponseServerId() != sent.getLeader()) {
                continue;
            }
            NotifyLeaderAndIsrResultForBucket result = results.get(bucket);
            if (result == null || result.failed()) {
                check.retryAfterFailure(clock.milliseconds());
                continue;
            }
            Long offset = result.getFrozenLogEndOffset();
            if (result.hasUnloggedBase()) {
                check.acknowledge(null);
            } else if (offset != null && offset >= 0) {
                check.acknowledge(offset);
                if (offset > 0) {
                    loadLakeProgress(
                            bucket.getTableId(),
                            lakeProgressByTable.computeIfAbsent(
                                    bucket.getTableId(), ignored -> new LakeProgress()));
                }
            } else {
                check.retryAfterFailure(clock.milliseconds());
                continue;
            }
            tryFinishAfterProgress(partition, task);
        }
    }

    /** Refreshes the durable lake progress of tables with acknowledged frozen buckets. */
    void onLakeSnapshotCommit(Set<Long> tableIds) {
        if (closed) {
            return;
        }
        for (Long tableId : tableIds) {
            LakeProgress progress = lakeProgressByTable.get(tableId);
            if (progress != null) {
                progress.refreshNeeded = true;
                loadLakeProgress(tableId, progress);
            }
        }
    }

    private void loadLakeProgress(long tableId, LakeProgress progress) {
        if (progress.loading || !progress.refreshNeeded) {
            return;
        }
        progress.loading = true;
        progress.refreshNeeded = false;
        CompletableFuture<LakeTableSnapshot> load;
        try {
            load =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return zkClient.getLakeTableSnapshot(tableId, null)
                                            .orElse(null);
                                } catch (Exception e) {
                                    throw new CompletionException(e);
                                }
                            },
                            ioExecutor);
        } catch (RuntimeException e) {
            lakeProgressLoadFailed(tableId, progress, e);
            return;
        }
        load.whenComplete(
                (snapshot, failure) ->
                        eventManager.put(
                                new AccessContextEvent<Void>(
                                        ignored -> {
                                            applyLakeProgress(tableId, progress, snapshot, failure);
                                            return null;
                                        })));
    }

    private void applyLakeProgress(
            long tableId,
            LakeProgress progress,
            @Nullable LakeTableSnapshot snapshot,
            @Nullable Throwable failure) {
        if (closed || lakeProgressByTable.get(tableId) != progress) {
            return;
        }
        progress.loading = false;
        if (failure != null) {
            lakeProgressLoadFailed(tableId, progress, failure);
            return;
        }
        progress.snapshot = snapshot;
        for (TablePartition partition : new ArrayList<>(tasks.keySet())) {
            if (partition.getTableId() == tableId) {
                tryFinishAfterProgress(partition, tasks.get(partition));
            }
        }
        if (lakeProgressByTable.get(tableId) == progress) {
            // A newer commit may have arrived while the durable snapshot was being read.
            loadLakeProgress(tableId, progress);
        }
    }

    private void lakeProgressLoadFailed(long tableId, LakeProgress progress, Throwable failure) {
        progress.loading = false;
        progress.refreshNeeded = true;
        LOG.warn(
                "Failed to read committed lake progress for table {}; will retry.",
                tableId,
                failure);
    }

    private void tryFinishAfterProgress(TablePartition partition, DropTask task) {
        try {
            tryFinish(partition, task);
        } catch (Exception e) {
            LOG.warn("Failed to finish deletion of frozen partition {}.", task.path, e);
        }
    }

    private Map<Integer, Integer> countInFlightChecks() {
        Map<Integer, Integer> inflightByServer = new HashMap<>();
        for (DropTask task : tasks.values()) {
            Iterator<Map.Entry<TableBucket, BucketCheck>> iterator =
                    task.checks.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<TableBucket, BucketCheck> entry = iterator.next();
                BucketCheck check = entry.getValue();
                if (!isCurrent(entry.getKey(), check.request)) {
                    iterator.remove();
                } else if (check.state == CheckState.IN_FLIGHT) {
                    int leader = check.request.getLeader();
                    if (context.getLiveTabletServers().containsKey(leader)) {
                        inflightByServer.merge(leader, 1, Integer::sum);
                    } else {
                        check.state = CheckState.RETRY;
                    }
                }
            }
        }
        return inflightByServer;
    }

    private boolean isCurrent(TableBucket bucket, NotifyLeaderAndIsrRequestContext sent) {
        LeaderAndIsr role = context.getBucketLeaderAndIsr(bucket).orElse(null);
        return role != null
                && sent.getCoordinatorEpoch() == context.getCoordinatorEpoch()
                && role.leader() == sent.getLeader()
                && role.leaderEpoch() == sent.getLeaderEpoch()
                && role.bucketEpoch() == sent.getBucketEpoch();
    }

    private boolean tryFinish(TablePartition partition, DropTask task) {
        Map<Integer, List<Integer>> assignment = context.getPartitionAssignment(partition);
        if (assignment.isEmpty()) {
            return false;
        }
        LakeProgress progress = lakeProgressByTable.get(partition.getTableId());
        LakeTableSnapshot snapshot = progress == null ? null : progress.snapshot;
        for (Integer bucketId : assignment.keySet()) {
            TableBucket bucket =
                    new TableBucket(partition.getTableId(), partition.getPartitionId(), bucketId);
            BucketCheck check = task.checks.get(bucket);
            if (check == null
                    || check.state != CheckState.ACKNOWLEDGED
                    || check.frozenLogEndOffset == null
                    || !isCurrent(bucket, check.request)) {
                return false;
            }
            if (check.frozenLogEndOffset > 0
                    && (snapshot == null
                            || snapshot.getLogEndOffset(bucket).orElse(-1L)
                                    < check.frozenLogEndOffset)) {
                return false;
            }
        }
        if (metadataManager.dropFrozenPartition(
                task.path.getTablePath(),
                task.path.getPartitionName(),
                partition.getTableId(),
                partition.getPartitionId(),
                context.getCoordinatorZkVersion())) {
            tasks.remove(partition);
            removeLakeProgressIfUnused(partition.getTableId());
            LOG.info(
                    "Deleted frozen partition {} after current leaders confirmed lake coverage.",
                    task.path);
            return true;
        }
        return false;
    }

    private void removeLakeProgressIfUnused(long tableId) {
        if (tasks.keySet().stream().noneMatch(partition -> partition.getTableId() == tableId)) {
            lakeProgressByTable.remove(tableId);
        }
    }

    private boolean recoverTasks() {
        if (recovered) {
            return true;
        }
        try {
            for (TablePath path : context.allTables().values()) {
                for (String name : zkClient.getPartitions(path)) {
                    Optional<PartitionRegistration> partition = zkClient.getPartition(path, name);
                    if (partition.isPresent() && partition.get().isFrozen()) {
                        register(PhysicalTablePath.of(path, name), partition.get());
                    }
                }
            }
            recovered = true;
            return true;
        } catch (Exception e) {
            LOG.warn("Failed to recover frozen partition deletions; will retry.", e);
            return false;
        }
    }

    private void register(PhysicalTablePath path, PartitionRegistration partition) {
        if (!HISTORICAL_PARTITION_VALUE.equals(path.getPartitionName())) {
            context.markPartitionFrozen(partition.getPartitionId());
            tasks.computeIfAbsent(partition.toTablePartition(), ignored -> new DropTask(path));
        }
    }

    private Optional<PartitionRegistration> persistFreeze(
            TablePartition partition, PendingFreeze freeze) {
        return metadataManager.markPartitionFrozen(
                freeze.path.getTablePath(),
                freeze.path.getPartitionName(),
                partition.getTableId(),
                partition.getPartitionId(),
                freeze.tableVersion,
                context.getCoordinatorZkVersion());
    }

    private void resolvePendingFreezes() {
        Iterator<Map.Entry<TablePartition, PendingFreeze>> iterator =
                pendingFreezes.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<TablePartition, PendingFreeze> entry = iterator.next();
            TablePartition partition = entry.getKey();
            PendingFreeze freeze = entry.getValue();
            try {
                // Read the table version first. Once it changes, the original freeze multi can
                // no longer commit, and the following read observes any freeze that did commit.
                boolean sameTableVersion =
                        zkClient.getTableWithVersion(freeze.path.getTablePath())
                                .filter(table -> table.zkVersion() == freeze.tableVersion)
                                .isPresent();
                Optional<PartitionRegistration> stored =
                        zkClient.getPartition(
                                        freeze.path.getTablePath(), freeze.path.getPartitionName())
                                .filter(
                                        registration ->
                                                registration.toTablePartition().equals(partition));
                if (stored.isPresent() && !stored.get().isFrozen() && sameTableVersion) {
                    stored = persistFreeze(partition, freeze);
                }
                context.setPartitionFreezePending(partition.getPartitionId(), false);
                iterator.remove();
                if (stored.isPresent()) {
                    if (stored.get().isFrozen()) {
                        register(freeze.path, stored.get());
                    } else {
                        notifyCurrentLeaders(partition, freeze.path);
                    }
                }
            } catch (Exception e) {
                LOG.warn("Failed to verify the freeze of partition {}.", freeze.path, e);
            }
        }
    }

    private void notifyCurrentLeaders(TablePartition partition, PhysicalTablePath path) {
        context.getPartitionAssignment(partition)
                .forEach(
                        (bucketId, replicas) -> {
                            TableBucket bucket =
                                    new TableBucket(
                                            partition.getTableId(),
                                            partition.getPartitionId(),
                                            bucketId);
                            context.getBucketLeaderAndIsr(bucket)
                                    .filter(role -> role.leader() >= 0)
                                    .ifPresent(
                                            role ->
                                                    requestBatch
                                                            .addNotifyLeaderRequestForTabletServers(
                                                                    Collections.singleton(
                                                                            role.leader()),
                                                                    path,
                                                                    bucket,
                                                                    replicas,
                                                                    role));
                        });
    }

    @Override
    public void close() {
        closed = true;
        if (periodicCheck != null) {
            periodicCheck.cancel(false);
        }
    }

    private static final class PendingFreeze {
        private final PhysicalTablePath path;
        private final int tableVersion;

        private PendingFreeze(PhysicalTablePath path, int tableVersion) {
            this.path = path;
            this.tableVersion = tableVersion;
        }
    }

    private static final class DropTask {
        private final PhysicalTablePath path;
        private final Map<TableBucket, BucketCheck> checks = new HashMap<>();

        private DropTask(PhysicalTablePath path) {
            this.path = path;
        }
    }

    private enum CheckState {
        IN_FLIGHT,
        ACKNOWLEDGED,
        RETRY
    }

    private static final class LakeProgress {
        private boolean refreshNeeded = true;
        private boolean loading;
        private @Nullable LakeTableSnapshot snapshot;
    }

    private static final class BucketCheck {
        private NotifyLeaderAndIsrRequestContext request;
        private CheckState state;
        private @Nullable Long frozenLogEndOffset;
        private long retryAt;
        private int backoffShift;

        private void start(NotifyLeaderAndIsrRequestContext request) {
            this.request = request;
            this.state = CheckState.IN_FLIGHT;
        }

        private boolean isDue(long now) {
            return state == CheckState.RETRY && now >= retryAt;
        }

        private void acknowledge(@Nullable Long offset) {
            state = CheckState.ACKNOWLEDGED;
            frozenLogEndOffset = offset;
        }

        private void retryAfterFailure(long now) {
            state = CheckState.RETRY;
            retryAt = now + (CHECK_INTERVAL_MS << backoffShift);
            backoffShift = Math.min(3, backoffShift + 1);
        }
    }
}
