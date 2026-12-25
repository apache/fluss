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

import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.StorageException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.json.TableBucketOffsets;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;

import static org.apache.fluss.metrics.registry.MetricRegistry.LOG;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The helper to handle {@link LakeTable}. */
public class LakeTableHelper {

    private static final LakeTable EMPTY_TABLE = new LakeTable(Collections.emptyList());

    private final ZooKeeperClient zkClient;
    private final PositionIndexRetentionManager positionIndexRetentionManager;

    /** Creates a helper that runs position index maintenance on the supplied executor. */
    public LakeTableHelper(ZooKeeperClient zkClient, Executor ioExecutor) {
        this(zkClient, new PositionIndexRetentionManager(zkClient, ioExecutor));
    }

    LakeTableHelper(
            ZooKeeperClient zkClient, PositionIndexRetentionManager positionIndexRetentionManager) {
        this.zkClient = zkClient;
        this.positionIndexRetentionManager = positionIndexRetentionManager;
    }

    /**
     * Upserts a lake table snapshot for the given table, stored in v1 format. Note: this method is
     * just for back compatibility.
     *
     * @param tableId the table ID
     * @param lakeTableSnapshot the new snapshot to upsert
     * @throws Exception if the operation fails
     */
    public void registerLakeTableSnapshotV1(long tableId, LakeTableSnapshot lakeTableSnapshot)
            throws Exception {
        Optional<LakeTable> optPreviousLakeTable = zkClient.getLakeTable(tableId);
        // Merge with previous snapshot if exists
        if (optPreviousLakeTable.isPresent()) {
            TableBucketOffsets tableBucketOffsets =
                    mergeTableBucketOffsets(
                            optPreviousLakeTable.get(),
                            new TableBucketOffsets(
                                    tableId, lakeTableSnapshot.getBucketLogEndOffset()));
            lakeTableSnapshot = new LakeTableSnapshot(tableId, tableBucketOffsets.getOffsets());
        }
        zkClient.upsertLakeTable(
                tableId, new LakeTable(lakeTableSnapshot), optPreviousLakeTable.isPresent());
    }

    public void registerLakeTableSnapshotV2(
            long tableId, LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata) throws Exception {
        registerLakeTableSnapshotV2(tableId, lakeSnapshotMetadata, null);
    }

    /**
     * Register a lake table snapshot and clean up old snapshots based on the table type.
     *
     * @param tableId the table ID
     * @param lakeSnapshotMetadata the new snapshot metadata to register
     * @param earliestSnapshotIDToKeep the earliest snapshot ID to keep. If null, only the latest
     *     snapshot will be kept. If -1, all snapshots are kept (infinite retention); no previous
     *     snapshots are discarded.
     * @throws Exception if the operation fails
     */
    public void registerLakeTableSnapshotV2(
            long tableId,
            LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata,
            @Nullable Long earliestSnapshotIDToKeep)
            throws Exception {
        SnapshotRetention retention =
                register(tableId, lakeSnapshotMetadata, earliestSnapshotIDToKeep, null, null);
        checkNotNull(retention).discardUnusedOffsets();
    }

    /**
     * Registers a lake table snapshot as {@link #registerLakeTableSnapshotV2(long,
     * LakeTable.LakeSnapshotMetadata, Long)} does, with the position index delta whose delta
     * manifest is at {@code deltaManifest} in {@code indexStore}.
     *
     * <p>The registrations of a table's index form one linear history: a delta is registered only
     * on the latest registered snapshot, and its largest file id is not below that snapshot's.
     * Registering the same delta again is a no-op that reads nothing remote, so a tiering service
     * that lost the response can retry.
     *
     * @param earliestSnapshotIDToKeep the retention boundary for tables without deletion vectors.
     *     DV tables use the boundary from the last completed checkpoint check.
     * @throws InvalidRequestException if the delta manifest is not one of the table's, if the
     *     snapshot is registered with another delta, if the delta does not apply to the latest
     *     registered snapshot, or if it uses lower file ids
     * @throws StorageException if the delta manifest cannot be read, or if another registration of
     *     the table came first; the same registration can be retried
     * @throws UnsupportedVersionException if the delta manifest has a format version the
     *     coordinator cannot read, for example one written by a newer tiering service
     */
    public void registerLakeTableSnapshotV2(
            TableInfo table,
            LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata,
            @Nullable Long earliestSnapshotIDToKeep,
            PositionIndexStore indexStore,
            String deltaManifest)
            throws Exception {
        long tableId = table.getTableId();
        boolean deletionVectorsEnabled = table.getTableConfig().isDeletionVectorsEnabled();
        if (deletionVectorsEnabled) {
            earliestSnapshotIDToKeep =
                    positionIndexRetentionManager.earliestSnapshotIdToKeep(tableId);
        } else if (earliestSnapshotIDToKeep == null) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index registration of lake snapshot %d of table %d"
                                    + " does not say the earliest snapshot to keep.",
                            lakeSnapshotMetadata.getSnapshotId(), tableId));
        }
        SnapshotRetention retention =
                register(
                        tableId,
                        lakeSnapshotMetadata,
                        earliestSnapshotIDToKeep,
                        indexStore,
                        checkNotNull(deltaManifest));
        if (retention == null) {
            return;
        }
        if (deletionVectorsEnabled) {
            positionIndexRetentionManager.maybeScheduleCleanup(table, indexStore, retention);
        } else {
            retention.discardUnusedOffsets();
        }
    }

    /**
     * Appends the snapshot and drops old entries in one versioned write. Returns {@code null} if
     * the delta was already registered.
     */
    @Nullable
    private SnapshotRetention register(
            long tableId,
            LakeTable.LakeSnapshotMetadata snapshot,
            @Nullable Long earliestSnapshotIDToKeep,
            @Nullable PositionIndexStore indexStore,
            @Nullable String deltaManifest)
            throws Exception {
        long snapshotId = snapshot.getSnapshotId();
        Optional<VersionedData<LakeTable>> read = zkClient.getLakeTableWithVersion(tableId);
        LakeTable table = read.map(VersionedData::data).orElse(EMPTY_TABLE);
        Integer zkVersion = read.map(VersionedData::zkVersion).orElse(null);
        if (deltaManifest != null) {
            if (alreadyRegistered(tableId, table, snapshotId, deltaManifest)) {
                return null;
            }
            LakeIndexRegistration index =
                    readIndexRegistration(
                            tableId, snapshotId, checkNotNull(indexStore), deltaManifest);
            validateIndex(tableId, snapshotId, table.getLatestLakeSnapshotMetadata(), index);
            snapshot = snapshot.withIndexRegistration(index);
        }

        SnapshotRetention retention = retain(table, snapshot, earliestSnapshotIDToKeep);
        // First, write to ZK. Only after success, we discard old snapshots.
        if (!tryWrite(tableId, new LakeTable(retention.kept), zkVersion)) {
            throw registrationConflict(tableId, snapshotId, deltaManifest != null);
        }
        return retention;
    }

    private boolean tryWrite(long tableId, LakeTable lakeTable, @Nullable Integer zkVersion)
            throws Exception {
        try {
            return zkClient.tryWriteLakeTable(tableId, lakeTable, zkVersion);
        } catch (Exception e) {
            LOG.warn("Failed to upsert lake table snapshot to zk.", e);
            throw e;
        }
    }

    /**
     * Returns the error of a registration that lost to another write of the lake table. It is
     * retriable only with a position index delta, whose base check protects the snapshot that the
     * other write registered. Without one, a retry could discard that snapshot.
     */
    private static RuntimeException registrationConflict(
            long tableId, long snapshotId, boolean indexed) {
        String message =
                String.format(
                        "The lake table of table %d changed while lake snapshot %d was being"
                                + " registered.",
                        tableId, snapshotId);
        return indexed ? new StorageException(message) : new FlussRuntimeException(message);
    }

    /**
     * Returns whether lake snapshot {@code snapshotId} is registered with the delta of {@code
     * deltaManifest} already, without reading anything remote, so a replay succeeds even if the
     * delta is gone. Throws if the snapshot is registered without it.
     */
    private static boolean alreadyRegistered(
            long tableId, LakeTable table, long snapshotId, String deltaManifest) {
        LakeTable.LakeSnapshotMetadata metadata = table.getLakeSnapshotMetadata(snapshotId);
        if (metadata == null) {
            return false;
        }
        LakeIndexRegistration index = metadata.getIndexRegistration();
        if (index != null && index.getManifest().equals(deltaManifest)) {
            return true;
        }
        throw new InvalidRequestException(
                String.format(
                        "Lake snapshot %d of table %d is registered with %s; it cannot be"
                                + " registered again with the position index delta %s.",
                        snapshotId,
                        tableId,
                        index == null
                                ? "no position index delta"
                                : "the position index delta " + index.getManifest(),
                        deltaManifest));
    }

    /** Reads the registration of the delta whose manifest is at {@code deltaManifest}. */
    private static LakeIndexRegistration readIndexRegistration(
            long tableId, long snapshotId, PositionIndexStore indexStore, String deltaManifest) {
        try {
            return indexStore.readDeltaManifest(deltaManifest).registration(deltaManifest);
        } catch (IllegalArgumentException e) {
            throw new InvalidRequestException(
                    String.format(
                            "Lake snapshot %d of table %d names a position index delta that is"
                                    + " not the table's: %s",
                            snapshotId, tableId, e.getMessage()));
        } catch (IOException e) {
            throw manifestReadFailure(tableId, snapshotId, deltaManifest, e);
        }
    }

    /**
     * Checks that the delta {@code index} applies to {@code latest}, the latest registered
     * snapshot, and does not number its files below it, which would reuse file ids of the index.
     */
    private static void validateIndex(
            long tableId,
            long snapshotId,
            @Nullable LakeTable.LakeSnapshotMetadata latest,
            LakeIndexRegistration index) {
        long latestId = latest == null ? LakeIndexRegistration.EMPTY_LAKE : latest.getSnapshotId();
        if (index.getBaseSnapshotId() != latestId) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index delta of lake snapshot %d of table %d applies to"
                                    + " snapshot %d, but the latest registered snapshot is %d.",
                            snapshotId, tableId, index.getBaseSnapshotId(), latestId));
        }
        LakeIndexRegistration previous = latest == null ? null : latest.getIndexRegistration();
        long previousMaxFileId =
                previous == null ? LakeIndexRegistration.NO_FILE_ID : previous.getMaxFileId();
        if (index.getMaxFileId() < previousMaxFileId) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index of lake snapshot %d of table %d uses file ids up"
                                    + " to %d, below the %d registered so far.",
                            snapshotId, tableId, index.getMaxFileId(), previousMaxFileId));
        }
    }

    /** Maps a failed read of a delta manifest to the error the commit fails with. */
    private static RuntimeException manifestReadFailure(
            long tableId, long snapshotId, String manifest, IOException e) {
        if (e.getCause() instanceof IllegalArgumentException) {
            // an unknown format version stays unknown on a retry
            return new UnsupportedVersionException(
                    String.format(
                            "Cannot read the position index delta %s of lake snapshot %d of"
                                    + " table %d: %s. A tiering service newer than the"
                                    + " coordinator wrote it; upgrade the coordinator and the"
                                    + " tablet servers before the tiering service.",
                            manifest, snapshotId, tableId, e.getCause().getMessage()),
                    e);
        }
        return new StorageException(
                String.format(
                        "Cannot read the position index delta %s of lake snapshot %d of table %d:"
                                + " %s",
                        manifest, snapshotId, tableId, e));
    }

    /**
     * Returns which snapshots of {@code table} to keep next to {@code snapshot}, based on the
     * timeline according to {@code earliestSnapshotIDToKeep}.
     */
    private static SnapshotRetention retain(
            LakeTable table,
            LakeTable.LakeSnapshotMetadata snapshot,
            @Nullable Long earliestSnapshotIDToKeep) {
        List<LakeTable.LakeSnapshotMetadata> previous =
                table.getLakeSnapshotMetadatas() == null
                        ? Collections.emptyList()
                        : table.getLakeSnapshotMetadatas();
        // without a retention boundary, keep only the new snapshot
        int firstKept = previous.size();
        if (earliestSnapshotIDToKeep != null) {
            // If ID not found, play safe: keep everything
            firstKept = 0;
            // by position, not by comparing snapshot ids, as the ids of e.g. Iceberg aren't
            // monotonic
            for (int i = 0; i < previous.size(); i++) {
                if (previous.get(i).getSnapshotId() == earliestSnapshotIDToKeep) {
                    firstKept = i;
                    break;
                }
            }
        }
        List<LakeTable.LakeSnapshotMetadata> kept =
                new ArrayList<>(previous.subList(firstKept, previous.size()));
        kept.add(snapshot);
        return new SnapshotRetention(kept, new ArrayList<>(previous.subList(0, firstKept)));
    }

    /** The snapshots a registration keeps, the new one last, and those it drops. */
    static final class SnapshotRetention {
        final List<LakeTable.LakeSnapshotMetadata> kept;
        final List<LakeTable.LakeSnapshotMetadata> dropped;

        SnapshotRetention(
                List<LakeTable.LakeSnapshotMetadata> kept,
                List<LakeTable.LakeSnapshotMetadata> dropped) {
            this.kept = kept;
            this.dropped = dropped;
        }

        /**
         * Deletes the offsets files of the dropped snapshots, once the registration is in
         * ZooKeeper. A dropped snapshot may share them with a kept one, across both offset types,
         * so those files stay.
         */
        void discardUnusedOffsets() {
            if (dropped.isEmpty()) {
                return;
            }
            Set<FsPath> retainedOffsetFilePaths = new HashSet<>();
            for (LakeTable.LakeSnapshotMetadata metadata : kept) {
                retainedOffsetFilePaths.add(metadata.getTieredOffsetsFilePath());
                if (metadata.getReadableOffsetsFilePath() != null) {
                    retainedOffsetFilePaths.add(metadata.getReadableOffsetsFilePath());
                }
            }
            for (LakeTable.LakeSnapshotMetadata metadata : dropped) {
                metadata.discard(retainedOffsetFilePaths);
            }
        }
    }

    public TableBucketOffsets mergeTableBucketOffsets(
            LakeTable previousLakeTable, TableBucketOffsets newTableBucketOffsets)
            throws Exception {
        // Merge current  with previous one since the current request
        // may not carry all buckets for the table. It typically only carries buckets
        // that were written after the previous commit.

        // merge log end offsets, current will override the previous
        Map<TableBucket, Long> bucketLogEndOffset =
                new HashMap<>(
                        previousLakeTable.getOrReadLatestTableSnapshot().getBucketLogEndOffset());
        bucketLogEndOffset.putAll(newTableBucketOffsets.getOffsets());
        return new TableBucketOffsets(newTableBucketOffsets.getTableId(), bucketLogEndOffset);
    }

    public FsPath storeLakeTableOffsetsFile(
            String remoteDataDir, TablePath tablePath, TableBucketOffsets tableBucketOffsets)
            throws Exception {
        // get the remote file path to store the lake table snapshot offset information
        long tableId = tableBucketOffsets.getTableId();
        FsPath remoteLakeTableSnapshotOffsetPath =
                FlussPaths.remoteLakeTableSnapshotOffsetPath(remoteDataDir, tablePath, tableId);
        // check whether the parent directory exists, if not, create the directory
        FileSystem fileSystem = remoteLakeTableSnapshotOffsetPath.getFileSystem();
        if (!fileSystem.exists(remoteLakeTableSnapshotOffsetPath.getParent())) {
            fileSystem.mkdirs(remoteLakeTableSnapshotOffsetPath.getParent());
        }
        // serialize table offsets to json bytes, and write to file
        byte[] jsonBytes = tableBucketOffsets.toJsonBytes();

        try (FSDataOutputStream outputStream =
                fileSystem.create(
                        remoteLakeTableSnapshotOffsetPath, FileSystem.WriteMode.OVERWRITE)) {
            outputStream.write(jsonBytes);
        }
        return remoteLakeTableSnapshotOffsetPath;
    }
}
