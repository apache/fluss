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

package org.apache.fluss.server.zk.data.lake;

import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTable.LakeSnapshotMetadata;
import org.apache.fluss.server.zk.data.lake.LakeTableHelper.SnapshotRetention;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;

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
 * <p>Under the table's lake snapshot directory, deltas are grouped by delta ID and checkpoints by
 * bucket. Only partitioned tables include the bracketed path component.
 *
 * <pre>
 * rowPos/
 * |-- deltas/{deltaId}/
 * |   |-- rowpos-delta.manifest                  base snapshot and changed buckets
 * |   |-- [{partitionId}/]rowpos.manifest        changes per bucket in this partition
 * |   +-- [{partitionId}/]{bucket}/sst_N.sst     position changes for this bucket
 * +-- checkpoints/[{partitionId}/]{bucket}/{deltaId}/
 *     |-- rowpos-checkpoint.manifest             published SSTs and data file map
 *     +-- {attempt}.sst                          full bucket index for one writer attempt
 * </pre>
 *
 * <p>The delta manifest path registered in ZooKeeper supplies the same {@code deltaId} used in the
 * checkpoint path. This lets us look up a bucket's checkpoint without listing directories, even if
 * the delta did not touch that bucket. Delta IDs are random, so registration order determines which
 * checkpoint is newer.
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
 * <p>Cleanup removes the old registrations from ZooKeeper only if the table version has not changed
 * since the check began. Only then can it delete the unreferenced offsets, checkpoints and deltas.
 */
final class PositionIndexRetentionManager {
    private static final Logger LOG = LoggerFactory.getLogger(PositionIndexRetentionManager.class);

    // Check retention when the retained delta count reaches a multiple of this value.
    private static final int INDEX_DELTAS_PER_RETENTION_CHECK = 20;

    // Keep this many deltas before the oldest of the live buckets' latest checkpoints.
    private static final int EXTRA_DELTAS_TO_KEEP = 2;

    private final ZooKeeperClient zkClient;
    private final Executor executor;

    /** Uses the coordinator's I/O executor to check and clean up position index history. */
    PositionIndexRetentionManager(ZooKeeperClient zkClient, Executor executor) {
        this.zkClient = zkClient;
        this.executor = executor;
    }

    void maybeCleanUp(TableInfo table, PositionIndexStore store, int numRetainedSnapshots) {
        // Use the retained history size so checks resume at the same threshold after failover.
        if (numRetainedSnapshots == 0
                || numRetainedSnapshots % INDEX_DELTAS_PER_RETENTION_CHECK != 0) {
            return;
        }
        try {
            executor.execute(
                    () -> {
                        try {
                            cleanUp(table, store);
                        } catch (Exception e) {
                            LOG.warn(
                                    "Failed to clean up position index history for table {}.",
                                    table.getTableId(),
                                    e);
                        }
                    });
        } catch (RuntimeException e) {
            LOG.warn(
                    "Could not schedule position index cleanup for table {}.",
                    table.getTableId(),
                    e);
        }
    }

    private void cleanUp(TableInfo tableInfo, PositionIndexStore store) throws Exception {
        long tableId = tableInfo.getTableId();
        VersionedData<LakeTable> read = zkClient.getLakeTableWithVersion(tableId).orElse(null);
        if (read == null) {
            return;
        }
        LakeTable table = read.data();
        List<LakeSnapshotMetadata> history = table.getLakeSnapshotMetadatas();
        if (history == null || history.isEmpty()) {
            return;
        }
        // The merged offsets cover all tiered buckets, including idle ones.
        Set<TableBucket> buckets =
                table.getOrReadLatestTableSnapshot().getBucketLogEndOffset().keySet();
        int firstKept =
                findOldestCheckpoint(tableInfo, store, history, buckets) - EXTRA_DELTAS_TO_KEEP;
        if (firstKept <= 0) {
            return;
        }
        SnapshotRetention retention =
                new SnapshotRetention(
                        history.subList(firstKept, history.size()), history.subList(0, firstKept));
        // If another snapshot was registered during the check, leave all files in place.
        if (zkClient.tryWriteLakeTable(tableId, new LakeTable(retention.kept), read.zkVersion())) {
            retention.discardUnusedOffsets();
            deleteFilesForDroppedSnapshots(store, retention, buckets);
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
            PositionIndexStore store, SnapshotRetention result, Set<TableBucket> buckets) {
        Set<String> retained = new HashSet<>();
        result.kept.forEach(record -> retained.add(record.getIndexRegistration().getManifest()));
        for (LakeSnapshotMetadata record : result.dropped) {
            RegisteredIndexDelta delta = registeredDelta(record);
            if (retained.contains(delta.getManifest())) {
                continue;
            }
            // A checkpoint can finish during the retention check.
            for (TableBucket bucket : buckets) {
                try {
                    store.deleteCheckpoint(bucket, delta);
                } catch (IOException e) {
                    LOG.warn("Failed to delete checkpoint of {} at {}.", bucket, delta, e);
                }
            }
            try {
                store.deleteDelta(delta.getManifest());
            } catch (IOException e) {
                LOG.warn("Failed to delete index delta {}.", delta, e);
            }
        }
    }
}
