/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.coordinator;

import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.LakeTableHelper.SnapshotRetention;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTable.LakeSnapshotMetadata;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;

import static org.apache.fluss.lake.committer.LakeCommitResult.KEEP_ALL_PREVIOUS;

/**
 * Cleans up position index history for tables with deletion vectors.
 *
 * <p>Each lake snapshot registered in ZooKeeper points to one table-wide index delta. Its manifest
 * identifies the base snapshot and the buckets that changed. Each bucket's part updates the mapping
 * from primary keys to data files and row positions.
 *
 * <p>A checkpoint holds one bucket's full index after applying a particular delta. Its manifest
 * lists the index SSTs and maps file IDs to data files. Recovery locates the checkpoint by bucket
 * and delta ID, then replays that bucket's changes from later deltas in registration order.
 *
 * <p>The delta manifest path registered in ZooKeeper supplies the same {@code deltaId} used in the
 * checkpoint path. This lets us look up a bucket's checkpoint without listing directories, even if
 * the delta did not touch that bucket. Delta IDs are random, so registration order determines which
 * checkpoint is newer. See {@link org.apache.fluss.lake.deletionvectors.index.IndexLayout
 * IndexLayout} for the file paths.
 *
 * <p>Since all buckets share the delta history, cleanup needs a checkpoint for every live tiered
 * bucket, including idle ones. Buckets of dropped partitions no longer need recovery. The earliest
 * of the live buckets' latest checkpoints determines the first registration needed for recovery. If
 * no live buckets remain, we use the latest registration. We also keep {@value
 * #EXTRA_DELTAS_TO_KEEP} preceding registrations as a safety margin.
 *
 * <p>For example, to recover at R10, bucket A loads checkpoint CP5. It already includes A's changes
 * through D5, so replay starts at D6. Bucket B can start from CP8 and replay just D9 and D10. Each
 * bucket skips deltas that do not touch it.
 *
 * <pre>
 * Registration       R1   R2 | R3   R4 | R5     R6     R7     R8     R9     R10
 * Table delta        D1   D2 | D3   D4 | D5     D6     D7     D8     D9     D10
 * Recover bucket A           |         | CP5 -> D6  -> D7  -> D8  -> D9  -> D10
 * Recover bucket B           |         |                      CP8 -> D9  -> D10
 * Retention          drop    | margin  | keep for recovery
 * </pre>
 *
 * <p>Bucket A needs the registration at R5 to find its checkpoint. Keeping two extra deltas moves
 * the first retained registration to R3, so only R1 and R2 can be dropped.
 *
 * <p>The asynchronous check only identifies the first registration to keep. A later registration
 * drops the older entries in the same ZooKeeper write that appends its snapshot. Only after that
 * write succeeds can cleanup delete the unreferenced offsets, checkpoints and deltas.
 */
final class PositionIndexRetentionManager {
    private static final Logger LOG = LoggerFactory.getLogger(PositionIndexRetentionManager.class);

    // Check retention when the retained delta count reaches a multiple of this value.
    private static final int INDEX_DELTAS_PER_RETENTION_CHECK = 20;

    // Keep this many deltas before the oldest of the live buckets' latest checkpoints.
    private static final int EXTRA_DELTAS_TO_KEEP = 2;

    private final ZooKeeperClient zkClient;
    private final Executor executor;

    // Once applied, the boundary is the first retained snapshot. Reusing it drops nothing.
    private final ConcurrentMap<Long, Long> earliestSnapshotIdsToKeep = new ConcurrentHashMap<>();

    /** Uses the coordinator's I/O executor to check and clean up position index history. */
    PositionIndexRetentionManager(ZooKeeperClient zkClient, Executor executor) {
        this.zkClient = zkClient;
        this.executor = executor;
    }

    long earliestSnapshotIdToKeep(long tableId) {
        return earliestSnapshotIdsToKeep.getOrDefault(tableId, KEEP_ALL_PREVIOUS);
    }

    void maybeScheduleCleanup(
            TableInfo table, PositionIndexStore store, SnapshotRetention retention) {
        try {
            if (!retention.dropped.isEmpty()) {
                executor.execute(() -> deleteFilesForDroppedSnapshots(store, retention));
            }
            // The retained history size survives coordinator failover.
            if (retention.kept.size() % INDEX_DELTAS_PER_RETENTION_CHECK == 0) {
                earliestSnapshotIdsToKeep.putIfAbsent(
                        table.getTableId(), retention.kept.get(0).getSnapshotId());
                executor.execute(
                        () -> updateEarliestSnapshotIdToKeep(table, store, retention.kept));
            }
        } catch (RuntimeException e) {
            LOG.warn(
                    "Could not schedule position index cleanup for table {}.",
                    table.getTableId(),
                    e);
        }
    }

    void removeTable(long tableId) {
        earliestSnapshotIdsToKeep.remove(tableId);
    }

    private void updateEarliestSnapshotIdToKeep(
            TableInfo table, PositionIndexStore store, List<LakeSnapshotMetadata> history) {
        long tableId = table.getTableId();
        try {
            // The merged offsets cover all tiered buckets, including idle ones.
            Set<TableBucket> buckets =
                    new LakeTable(history)
                            .getOrReadLatestTableSnapshot()
                            .getBucketLogEndOffset()
                            .keySet();
            int firstKept =
                    findOldestCheckpoint(table, store, history, buckets) - EXTRA_DELTAS_TO_KEEP;
            if (firstKept > 0) {
                // Ignore a late check if the boundary already advanced or the table was dropped.
                earliestSnapshotIdsToKeep.replace(
                        tableId,
                        history.get(0).getSnapshotId(),
                        history.get(firstKept).getSnapshotId());
            }
        } catch (Exception e) {
            LOG.warn("Failed to check position index retention for table {}.", tableId, e);
        }
    }

    /**
     * Finds each live bucket's latest checkpoint and returns the earliest of those positions in
     * {@code history}. Each bucket needs all deltas after its checkpoint to recover.
     *
     * <p>Returns {@code -1} if any live bucket lacks a checkpoint recent enough to allow cleanup,
     * or the last index in {@code history} if no live buckets remain.
     */
    private int findOldestCheckpoint(
            TableInfo table,
            PositionIndexStore store,
            List<LakeSnapshotMetadata> history,
            Set<TableBucket> buckets)
            throws Exception {
        // Offsets outlive partition TTL. A recreated partition has a new ID.
        Set<Long> livePartitions =
                table.isPartitioned() ? getLivePartitionIds(table) : Collections.emptySet();
        int oldest = history.size() - 1;
        for (TableBucket bucket : buckets) {
            if (bucket.getPartitionId() != null
                    && !livePartitions.contains(bucket.getPartitionId())) {
                continue;
            }
            // A checkpoint at index i lets us delete the first i - EXTRA_DELTAS_TO_KEEP deltas.
            int latestCheckpoint = -1;
            for (int i = history.size() - 1; i > EXTRA_DELTAS_TO_KEEP; i--) {
                // Check known paths newest first to find the latest readable checkpoint
                // without listing the bucket's checkpoint directory.
                if (store.getCheckpoint(bucket, registeredDelta(history.get(i))) != null) {
                    latestCheckpoint = i;
                    break;
                }
            }
            if (latestCheckpoint == -1) {
                return -1;
            }
            oldest = Math.min(oldest, latestCheckpoint);
        }
        return oldest;
    }

    private Set<Long> getLivePartitionIds(TableInfo table) throws Exception {
        TablePath path = table.getTablePath();
        Set<Long> ids = new HashSet<>();
        for (PartitionRegistration partition : zkClient.getPartitionRegistrations(path).values()) {
            if (partition.getTableId() != table.getTableId()) {
                throw new IOException("Table changed while checking index retention for " + path);
            }
            ids.add(partition.getPartitionId());
        }
        return ids;
    }

    private static RegisteredIndexDelta registeredDelta(LakeSnapshotMetadata record) {
        LakeIndexRegistration index = record.getIndexRegistration();
        return new RegisteredIndexDelta(
                index.getBaseSnapshotId(), record.getSnapshotId(), index.getManifest());
    }

    private static void deleteFilesForDroppedSnapshots(
            PositionIndexStore store, SnapshotRetention result) {
        result.discardUnusedOffsets();
        Set<String> retained = new HashSet<>();
        result.kept.forEach(record -> retained.add(record.getIndexRegistration().getManifest()));
        for (LakeSnapshotMetadata record : result.dropped) {
            RegisteredIndexDelta delta = registeredDelta(record);
            if (retained.contains(delta.getManifest())) {
                continue;
            }
            try {
                store.deleteDelta(delta.getManifest());
            } catch (IOException e) {
                LOG.warn("Failed to delete index delta {}.", delta, e);
            }
        }
    }
}
