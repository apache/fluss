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
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledFuture;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;

/**
 * Coordinates durable partition freezes and current-leader acknowledgements on the CS event thread.
 */
@NotThreadSafe
public class LakeAwarePartitionDropManager implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(LakeAwarePartitionDropManager.class);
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
    private final CoordinatorRequestBatch requestBatch;
    private final Map<TablePartition, DropTask> tasks = new LinkedHashMap<>();
    private ScheduledFuture<?> periodicCheck;
    private long nextCheckId;
    private boolean recovered;
    private volatile boolean closed;

    /** Creates a coordinator using the existing role request batch and shared scheduler. */
    public LakeAwarePartitionDropManager(
            MetadataManager metadataManager,
            ZooKeeperClient zkClient,
            CoordinatorChannelManager channelManager,
            EventManager eventManager,
            CoordinatorContext context,
            AutoPartitionManager autoPartitionManager,
            Scheduler scheduler,
            Clock clock) {
        this.metadataManager = metadataManager;
        this.zkClient = zkClient;
        this.eventManager = eventManager;
        this.context = context;
        this.autoPartitionManager = autoPartitionManager;
        this.scheduler = scheduler;
        this.clock = clock == null ? SystemClock.getInstance() : clock;
        this.requestBatch =
                new CoordinatorRequestBatch(channelManager, eventManager, context, b -> null);
    }

    /** Starts periodic reconciliation; the scheduler never accesses task state. */
    public void startup() {
        periodicCheck =
                scheduler.schedule(
                        "lake-aware-partition-drop",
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
                stored =
                        metadataManager.markPartitionFrozen(
                                path,
                                name,
                                partition.getTableId(),
                                partition.getPartitionId(),
                                tableVersion,
                                context.getCoordinatorZkVersion());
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
                    "Failed to start lake-aware deletion of {} in {}.",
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
        Map<Integer, Integer> inflightByServer = new HashMap<>();
        for (DropTask task : tasks.values()) {
            task.lastRoles
                    .entrySet()
                    .removeIf(
                            e -> {
                                if (isCurrent(e.getKey(), e.getValue())) {
                                    return false;
                                }
                                task.nextCheck.remove(e.getKey());
                                task.attempts.remove(e.getKey());
                                return true;
                            });
            task.checks
                    .entrySet()
                    .removeIf(
                            e ->
                                    !isCurrent(e.getKey(), e.getValue())
                                            || !context.getLiveTabletServers()
                                                    .containsKey(e.getValue().getLeader()));
            task.ready.entrySet().removeIf(e -> !isCurrent(e.getKey(), e.getValue()));
            task.checks
                    .values()
                    .forEach(c -> inflightByServer.merge(c.getLeader(), 1, Integer::sum));
        }
        int sent = 0;
        // Rotate visited tasks so a large set of waiting partitions cannot starve later tasks.
        for (TablePartition partition : new ArrayList<>(tasks.keySet())) {
            DropTask task = tasks.remove(partition);
            if (!context.containsPartitionId(partition.getPartitionId())
                    || context.isPartitionQueuedForDeletion(partition)) {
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
                    LeaderAndIsr role = context.getBucketLeaderAndIsr(bucket).orElse(null);
                    if (task.ready.containsKey(bucket)
                            || task.checks.containsKey(bucket)
                            || clock.milliseconds() < task.nextCheck.getOrDefault(bucket, 0L)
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
                    task.checks.put(
                            bucket,
                            new NotifyLeaderAndIsrRequestContext(
                                    context.getCoordinatorEpoch(),
                                    role.leader(),
                                    role.leaderEpoch(),
                                    role.bucketEpoch(),
                                    null,
                                    id));
                    task.lastRoles.put(bucket, task.checks.get(bucket));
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
        if (sent > 0) {
            requestBatch.sendRequestToTabletServers(context.getCoordinatorEpoch());
        }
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
            NotifyLeaderAndIsrRequestContext check = task == null ? null : task.checks.get(bucket);
            if (check == null
                    || check.getPartitionDropCheckId() != sent.getPartitionDropCheckId()
                    || !isCurrent(bucket, sent)
                    || event.getResponseServerId() != sent.getLeader()) {
                continue;
            }
            task.checks.remove(bucket);
            NotifyLeaderAndIsrResultForBucket result = results.get(bucket);
            if (result != null && !result.failed() && result.isSafeToDrop()) {
                task.ready.put(bucket, sent);
                task.attempts.remove(bucket);
                task.nextCheck.remove(bucket);
            } else {
                int attempt = Math.min(4, task.attempts.getOrDefault(bucket, 0) + 1);
                task.attempts.put(bucket, attempt);
                task.nextCheck.put(
                        bucket,
                        clock.milliseconds()
                                + Math.min(300_000L, CHECK_INTERVAL_MS << (attempt - 1)));
            }
            try {
                tryFinish(partition, task);
            } catch (Exception e) {
                LOG.warn("Failed to finish deletion of frozen partition {}.", task.path, e);
            }
        }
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
        for (Integer bucketId : assignment.keySet()) {
            TableBucket bucket =
                    new TableBucket(partition.getTableId(), partition.getPartitionId(), bucketId);
            NotifyLeaderAndIsrRequestContext ready = task.ready.get(bucket);
            if (ready == null || ready.getLeader() < 0 || !isCurrent(bucket, ready)) {
                task.ready.remove(bucket);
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
            LOG.info(
                    "Deleted frozen partition {} after current leaders confirmed lake coverage.",
                    task.path);
            return true;
        }
        return false;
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
            tasks.computeIfAbsent(partition.toTablePartition(), ignored -> new DropTask(path));
        }
    }

    /** Whether a durable deletion task fences metadata publication for this partition. */
    boolean isFrozen(TablePartition partition) {
        if (tasks.containsKey(partition)) {
            return true;
        }
        Optional<PhysicalTablePath> path = context.getPhysicalTablePath(partition.getPartitionId());
        return path.isPresent()
                && metadataManager
                        .getOptionalPartitionRegistration(
                                path.get().getTablePath(), path.get().getPartitionName())
                        .filter(
                                p ->
                                        p.getPartitionId() == partition.getPartitionId()
                                                && p.isFrozen())
                        .isPresent();
    }

    @Override
    public void close() {
        closed = true;
        if (periodicCheck != null) {
            periodicCheck.cancel(false);
        }
    }

    private static final class DropTask {
        private final PhysicalTablePath path;
        private final Map<TableBucket, NotifyLeaderAndIsrRequestContext> ready = new HashMap<>();
        private final Map<TableBucket, NotifyLeaderAndIsrRequestContext> checks = new HashMap<>();
        private final Map<TableBucket, NotifyLeaderAndIsrRequestContext> lastRoles =
                new HashMap<>();
        private final Map<TableBucket, Long> nextCheck = new HashMap<>();
        private final Map<TableBucket, Integer> attempts = new HashMap<>();

        private DropTask(PhysicalTablePath path) {
            this.path = path;
        }
    }
}
