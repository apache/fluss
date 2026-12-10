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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.function.FunctionUtils.uncheckedFunction;

/**
 * Drops expired lake-enabled partitions after their logs have been tiered.
 *
 * <pre>
 * Retention selects an expired partition
 *     |
 *     v
 * Persist the freeze in ZooKeeper
 *     |
 *     v
 * Freeze writes on each bucket leader and record its log end offset
 *     |
 *     v
 * Wait until committed lake offsets cover every positive frozen log end offset
 *     |
 *     v
 * Drop the partition
 * </pre>
 *
 * <p>The coordinator tracks acknowledgements for the current leader and ISR state of each bucket. A
 * change in that state requires a new acknowledgement.
 *
 * <p>On restart, the coordinator resumes pending drops from the persisted freezes.
 *
 * <p>Lake offsets are read asynchronously on demand and on commit notifications, with periodic
 * checks as a fallback.
 */
@NotThreadSafe
public class LakeEnabledPartitionDropManager implements AutoCloseable {
    private static final Logger LOG =
            LoggerFactory.getLogger(LakeEnabledPartitionDropManager.class);
    // How often to revisit pending drops and how long to wait after a failed freeze request.
    private static final long PARTITION_DROP_RETRY_INTERVAL_MS = 30_000;
    // Wait this long after a lake offset read request before polling ZooKeeper again.
    private static final long LAKE_OFFSET_POLL_INTERVAL_MS = 600_000;
    // Count freeze requests by bucket across all tablet servers in the batch.
    private static final int MAX_BUCKETS_PER_FREEZE_BATCH = 128;

    private final MetadataManager metadataManager;
    private final ZooKeeperClient zkClient;
    private final EventManager eventManager;
    private final CoordinatorContext context;
    private final Scheduler scheduler;
    private final Clock clock;
    private final Executor ioExecutor;
    private final CoordinatorRequestBatch requestBatch;
    private final Map<Long, PendingPartitionDrops> pendingDrops = new LinkedHashMap<>();
    private ScheduledFuture<?> partitionDropSchedule;
    private long nextFreezeRequestId;
    private volatile boolean closed;

    /** Creates a coordinator using the existing role request batch and shared scheduler. */
    public LakeEnabledPartitionDropManager(
            MetadataManager metadataManager,
            ZooKeeperClient zkClient,
            CoordinatorChannelManager channelManager,
            EventManager eventManager,
            CoordinatorContext context,
            Scheduler scheduler,
            Clock clock,
            Executor ioExecutor) {
        this.metadataManager = metadataManager;
        this.zkClient = zkClient;
        this.eventManager = eventManager;
        this.context = context;
        this.scheduler = scheduler;
        this.clock = clock == null ? SystemClock.getInstance() : clock;
        this.ioExecutor = ioExecutor;
        this.requestBatch =
                new CoordinatorRequestBatch(channelManager, eventManager, context, b -> null);
    }

    /** Starts retries for unfinished tasks on the coordinator event thread. */
    public void startup() {
        partitionDropSchedule =
                scheduler.schedule(
                        "lake-enabled-partition-drop",
                        () -> enqueue(this::processPendingPartitionDrops),
                        0,
                        PARTITION_DROP_RETRY_INTERVAL_MS);
    }

    /** Requests deletion of an expired partition once its data has been tiered. */
    public void requestDrop(TablePath tablePath, long tableId, String partitionName) {
        PhysicalTablePath path = PhysicalTablePath.of(tablePath, partitionName);
        enqueue(() -> beginFreeze(path, tableId));
    }

    private void enqueue(Runnable action) {
        if (!closed) {
            eventManager.put(
                    new AccessContextEvent<Void>(
                            ignored -> {
                                action.run();
                                return null;
                            }));
        }
    }

    private void beginFreeze(PhysicalTablePath path, long tableId) {
        if (closed || HISTORICAL_PARTITION_VALUE.equals(path.getPartitionName())) {
            return;
        }
        Long partitionId = context.getPartitionId(path).orElse(null);
        if (partitionId == null) {
            return;
        }
        TablePartition partition = new TablePartition(tableId, partitionId);
        PendingPartitionDrops table = pendingDrops.get(tableId);
        if (table != null && table.partitions.containsKey(partition)) {
            return;
        }
        Optional<PartitionRegistration> stored;
        try {
            stored =
                    metadataManager.markPartitionFrozen(
                            path.getTablePath(), path.getPartitionName(), partition);
        } catch (Exception e) {
            LOG.warn("Failed to freeze partition {} for retention.", path, e);
            return;
        }
        if (stored.isPresent()) {
            PartitionRegistration registration = stored.get();
            registerFrozenPartition(path, registration);
            processFrozenPartitions(Collections.singletonList(registration.toTablePartition()));
        }
    }

    /** Retries unfinished work and sends bounded batches independently of retention discovery. */
    void processPendingPartitionDrops() {
        if (closed) {
            return;
        }
        List<TablePartition> partitions = new ArrayList<>();
        for (PendingPartitionDrops table : pendingDrops.values()) {
            partitions.addAll(table.partitions.keySet());
        }
        processFrozenPartitions(partitions);
    }

    private void processFrozenPartitions(List<TablePartition> partitions) {
        if (partitions.isEmpty()) {
            return;
        }
        Set<Integer> liveServers = context.liveTabletServerSet();
        liveServers.removeIf(serverId -> serverId < 0);
        long now = clock.milliseconds();
        // Count buckets toward the batch limit because one RPC can carry several buckets.
        int queuedBuckets = 0;
        // Both callers pass registered partitions on the coordinator event thread.
        for (TablePartition partition : partitions) {
            long tableId = partition.getTableId();
            PendingPartitionDrops table = pendingDrops.get(tableId);
            if (!context.containsPartitionId(partition.getPartitionId())
                    || context.isPartitionQueuedForDeletion(partition)) {
                // An explicit drop can start while retention is waiting for lake tiering.
                removePendingDrop(partition, table);
                continue;
            }
            // Updating a LinkedHashMap entry keeps its position. Reinsert at the end so other
            // tables and partitions get a turn when the batch fills up.
            PendingPartitionDrop pendingDrop = table.partitions.remove(partition);
            table.partitions.put(partition, pendingDrop);
            pendingDrops.remove(tableId);
            pendingDrops.put(tableId, table);
            try {
                if (tryDropPartition(partition, table, pendingDrop)) {
                    continue;
                }
                for (Integer bucketId : context.getPartitionAssignment(partition).keySet()) {
                    TableBucket bucket =
                            new TableBucket(
                                    partition.getTableId(), partition.getPartitionId(), bucketId);
                    LeaderAndIsr leaderAndIsr = context.getBucketLeaderAndIsr(bucket).orElse(null);
                    if (leaderAndIsr == null || !liveServers.contains(leaderAndIsr.leader())) {
                        pendingDrop.freezeAttempts.remove(bucketId);
                        continue;
                    }
                    FreezeAttempt attempt = pendingDrop.freezeAttempts.get(bucketId);
                    // A leader or epoch change needs a new freeze request. Otherwise, wait for the
                    // in-flight request or its retry deadline, and keep any acknowledged freeze.
                    if (attempt != null && attempt.shouldSkipFreezeRequest(leaderAndIsr, now)) {
                        // Recheck durable lake progress even if no tiering notification arrives.
                        if (attempt.frozenLogEndOffset != null
                                && now >= table.nextLakeOffsetPollAt
                                && table.lakeOffsetsRead.isDone()
                                && !attempt.isCoveredBy(
                                        leaderAndIsr, table.getLakeOffset(bucket))) {
                            requestLakeOffsets(tableId, table);
                        }
                        continue;
                    }
                    // Validate the batch only when there is a bucket to add.
                    if (queuedBuckets == 0) {
                        requestBatch.newBatch();
                    }
                    long requestId = ++nextFreezeRequestId;
                    requestBatch.addPartitionFreezeRequest(
                            pendingDrop.path, bucket, leaderAndIsr, requestId);
                    pendingDrop.freezeAttempts.put(
                            bucketId, new FreezeAttempt(leaderAndIsr, requestId));
                    // Keep the batch bounded and leave the remaining buckets for the next pass.
                    if (++queuedBuckets == MAX_BUCKETS_PER_FREEZE_BATCH) {
                        break;
                    }
                }
            } catch (Exception e) {
                LOG.warn("Failed to process frozen partition {}.", pendingDrop.path, e);
            }
            if (queuedBuckets == MAX_BUCKETS_PER_FREEZE_BATCH) {
                break;
            }
        }
        if (queuedBuckets > 0) {
            requestBatch.sendRequestToTabletServers(context.getCoordinatorEpoch());
        }
    }

    /** Matches each reply to its pending freeze request. */
    void onResponse(NotifyLeaderAndIsrResponseReceivedEvent event) {
        if (closed || pendingDrops.isEmpty()) {
            return;
        }
        Map<TableBucket, NotifyLeaderAndIsrResultForBucket> results = new HashMap<>();
        event.getNotifyLeaderAndIsrResultForBuckets()
                .forEach(r -> results.put(r.getTableBucket(), r));
        for (Map.Entry<TableBucket, NotifyLeaderAndIsrRequestContext> entry :
                event.getRequestContexts().entrySet()) {
            TableBucket bucket = entry.getKey();
            Long partitionId = bucket.getPartitionId();
            Long freezeRequestId = entry.getValue().getPartitionFreezeRequestId();
            if (partitionId == null || freezeRequestId == null) {
                continue;
            }
            TablePartition partition = new TablePartition(bucket.getTableId(), partitionId);
            PendingPartitionDrops table = pendingDrops.get(bucket.getTableId());
            PendingPartitionDrop pendingDrop =
                    table == null ? null : table.partitions.get(partition);
            if (pendingDrop == null) {
                continue;
            }
            FreezeAttempt attempt = pendingDrop.freezeAttempts.get(bucket.getBucket());
            if (attempt == null || !freezeRequestId.equals(attempt.pendingRequestId)) {
                continue;
            }
            NotifyLeaderAndIsrResultForBucket result = results.get(bucket);
            Long offset = result == null || result.failed() ? null : result.getFrozenLogEndOffset();
            attempt.onResponse(offset, clock.milliseconds());
            if (attempt.frozenLogEndOffset == null) {
                continue;
            }
            // A non-empty frozen bucket needs lake coverage. Share the table's read across buckets.
            if (attempt.frozenLogEndOffset > 0 && table.needsLakeOffsets()) {
                requestLakeOffsets(partition.getTableId(), table);
            }
            tryDropPartition(partition, table, pendingDrop);
        }
    }

    /** Refreshes the durable lake progress of tables with partitions pending deletion. */
    void onLakeSnapshotCommit(Set<Long> tableIds) {
        if (closed) {
            return;
        }
        for (long tableId : tableIds) {
            PendingPartitionDrops table = pendingDrops.get(tableId);
            if (table != null) {
                requestLakeOffsets(tableId, table);
            }
        }
    }

    private void requestLakeOffsets(long tableId, PendingPartitionDrops table) {
        table.nextLakeOffsetPollAt = clock.milliseconds() + LAKE_OFFSET_POLL_INTERVAL_MS;
        // Apply reads in order so an older snapshot cannot replace newer offsets.
        table.lakeOffsetsRead =
                table.lakeOffsetsRead
                        .thenApplyAsync(
                                uncheckedFunction(ignored -> readLakeOffsets(tableId)), ioExecutor)
                        .handle(
                                (offsets, failure) -> {
                                    if (failure == null) {
                                        enqueue(
                                                () ->
                                                        handleLakeOffsetsReadResult(
                                                                tableId, table, offsets));
                                    } else {
                                        LOG.warn(
                                                "Failed to read committed lake progress for table {}.",
                                                tableId,
                                                failure);
                                    }
                                    return offsets;
                                });
    }

    private Map<TableBucket, Long> readLakeOffsets(long tableId) throws Exception {
        return zkClient.getLakeTableSnapshot(tableId, null)
                .map(LakeTableSnapshot::getBucketLogEndOffset)
                .orElseGet(Collections::emptyMap);
    }

    private void handleLakeOffsetsReadResult(
            long tableId, PendingPartitionDrops table, Map<TableBucket, Long> offsets) {
        if (closed || pendingDrops.get(tableId) != table) {
            return;
        }
        table.lakeOffsets = offsets;
        for (TablePartition partition : new ArrayList<>(table.partitions.keySet())) {
            tryDropPartition(partition, table, table.partitions.get(partition));
        }
    }

    private boolean tryDropPartition(
            TablePartition partition,
            PendingPartitionDrops table,
            PendingPartitionDrop pendingDrop) {
        Set<Integer> buckets = context.getPartitionAssignment(partition).keySet();
        if (buckets.isEmpty()) {
            return false;
        }
        long tableId = partition.getTableId();
        for (Integer bucketId : buckets) {
            TableBucket bucket = new TableBucket(tableId, partition.getPartitionId(), bucketId);
            FreezeAttempt attempt = pendingDrop.freezeAttempts.get(bucketId);
            LeaderAndIsr leaderAndIsr = context.getBucketLeaderAndIsr(bucket).orElse(null);
            if (attempt == null
                    || !attempt.isCoveredBy(leaderAndIsr, table.getLakeOffset(bucket))) {
                return false;
            }
        }
        try {
            TableInfo tableInfo = context.getTableInfoById(tableId);
            if (tableInfo != null
                    && metadataManager.dropFrozenPartition(
                            tableInfo,
                            pendingDrop.path.getPartitionName(),
                            partition.getPartitionId())) {
                removePendingDrop(partition, table);
                LOG.info(
                        "Deleted frozen partition {} after lake tiering completed.",
                        pendingDrop.path);
                return true;
            }
        } catch (Exception e) {
            LOG.warn("Failed to delete frozen partition {}.", pendingDrop.path, e);
        }
        return false;
    }

    private void removePendingDrop(TablePartition partition, PendingPartitionDrops table) {
        table.partitions.remove(partition);
        if (table.partitions.isEmpty()) {
            pendingDrops.remove(partition.getTableId());
        }
    }

    /** Registers a freeze already persisted in ZooKeeper, including during coordinator startup. */
    void registerFrozenPartition(PhysicalTablePath path, PartitionRegistration partition) {
        if (!HISTORICAL_PARTITION_VALUE.equals(path.getPartitionName())) {
            context.markPartitionFrozen(partition.getPartitionId());
            pendingDrops
                    .computeIfAbsent(partition.getTableId(), ignored -> new PendingPartitionDrops())
                    .partitions
                    .computeIfAbsent(
                            partition.toTablePartition(),
                            ignored -> new PendingPartitionDrop(path));
        }
    }

    @Override
    public void close() {
        closed = true;
        if (partitionDropSchedule != null) {
            partitionDropSchedule.cancel(false);
        }
    }

    private static final class PendingPartitionDrops {
        private final Map<TablePartition, PendingPartitionDrop> partitions = new LinkedHashMap<>();
        // An empty map is a successful read with no committed offsets.
        private @Nullable Map<TableBucket, Long> lakeOffsets;
        private CompletableFuture<Map<TableBucket, Long>> lakeOffsetsRead = completedFuture(null);
        // Earliest polling time in milliseconds. Commit notifications can request a read sooner.
        private long nextLakeOffsetPollAt;

        private @Nullable Long getLakeOffset(TableBucket bucket) {
            return lakeOffsets == null ? null : lakeOffsets.get(bucket);
        }

        private boolean needsLakeOffsets() {
            return lakeOffsets == null
                    && lakeOffsetsRead.isDone()
                    && lakeOffsetsRead.getNow(null) == null;
        }
    }

    private static final class PendingPartitionDrop {
        private final PhysicalTablePath path;
        // The latest attempt per bucket ID, used to match freeze replies and check lake coverage.
        private final Map<Integer, FreezeAttempt> freezeAttempts = new HashMap<>();

        private PendingPartitionDrop(PhysicalTablePath path) {
            this.path = path;
        }
    }

    private static final class FreezeAttempt {
        // A freeze acknowledgement is valid only for this leader and ISR state.
        private final LeaderAndIsr leaderAndIsr;
        // Set while awaiting a reply and used to ignore replies from earlier attempts.
        private @Nullable Long pendingRequestId;
        // The log end offset after freezing, or null until the leader confirms the freeze.
        private @Nullable Long frozenLogEndOffset;
        // Earliest retry time in milliseconds after failure for the same leader and ISR state.
        private long retryAt;

        private FreezeAttempt(LeaderAndIsr leaderAndIsr, long requestId) {
            this.leaderAndIsr = leaderAndIsr;
            this.pendingRequestId = requestId;
        }

        private void onResponse(@Nullable Long offset, long now) {
            pendingRequestId = null;
            if (offset == null || offset < 0) {
                retryAt = now + PARTITION_DROP_RETRY_INTERVAL_MS;
            } else {
                frozenLogEndOffset = offset;
            }
        }

        private boolean shouldSkipFreezeRequest(LeaderAndIsr currentLeaderAndIsr, long now) {
            return leaderAndIsr.equals(currentLeaderAndIsr)
                    && (pendingRequestId != null || frozenLogEndOffset != null || now < retryAt);
        }

        private boolean isCoveredBy(@Nullable LeaderAndIsr current, @Nullable Long lakeOffset) {
            return frozenLogEndOffset != null
                    && leaderAndIsr.equals(current)
                    && (frozenLogEndOffset == 0
                            || (lakeOffset != null && frozenLogEndOffset <= lakeOffset));
        }
    }
}
