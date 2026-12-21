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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.StorageException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.RowPosDeltaManifest;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.function.ThrowingRunnable;
import org.apache.fluss.utils.json.TableBucketOffsets;
import org.apache.fluss.utils.types.Tuple2;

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

import static org.apache.fluss.metrics.registry.MetricRegistry.LOG;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The helper to handle {@link LakeTable}. */
public class LakeTableHelper {

    private final ZooKeeperClient zkClient;

    @Nullable private ThrowingRunnable<Exception> beforeWrite;

    public LakeTableHelper(ZooKeeperClient zkClient) {
        this.zkClient = zkClient;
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
        register(tableId, lakeSnapshotMetadata, earliestSnapshotIDToKeep, null, null);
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
     * @param earliestSnapshotIDToKeep the earliest snapshot ID to keep; it must be set, since
     *     keeping only the new snapshot would cut the history of the index
     * @throws InvalidRequestException if the delta manifest is not one of the table's, if the
     *     snapshot is registered with another delta, if the delta does not apply to the latest
     *     registered snapshot, or if it uses lower file ids
     * @throws StorageException if the delta manifest cannot be read; a retry may succeed
     * @throws UnsupportedVersionException if the delta manifest has a format version the
     *     coordinator cannot read, for example one written by a newer tiering service
     */
    public void registerLakeTableSnapshotV2(
            long tableId,
            LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata,
            @Nullable Long earliestSnapshotIDToKeep,
            PositionIndexStore indexStore,
            String deltaManifest)
            throws Exception {
        if (earliestSnapshotIDToKeep == null) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index registration of lake snapshot %d of table %d"
                                    + " does not say the earliest snapshot to keep.",
                            lakeSnapshotMetadata.getSnapshotId(), tableId));
        }
        register(
                tableId,
                lakeSnapshotMetadata,
                earliestSnapshotIDToKeep,
                indexStore,
                checkNotNull(deltaManifest));
    }

    /**
     * Registers the snapshot with one versioned read of the lake table and one write conditional on
     * that version, then discards the snapshots it drops. If another write lands in between, a
     * registration with a position index delta reads the lake table once more, to accept a replay
     * of itself or refuse a stale base; any other conflict fails the registration, and the caller
     * can retry.
     */
    private void register(
            long tableId,
            LakeTable.LakeSnapshotMetadata snapshot,
            @Nullable Long earliestSnapshotIDToKeep,
            @Nullable PositionIndexStore indexStore,
            @Nullable String deltaManifest)
            throws Exception {
        long snapshotId = snapshot.getSnapshotId();
        Optional<VersionedData<LakeTable>> previousTable =
                zkClient.getLakeTableWithVersion(tableId);
        List<LakeTable.LakeSnapshotMetadata> previous = metadatasOf(previousTable);
        LakeIndexRegistration index = null;
        if (deltaManifest != null) {
            if (isRegistered(tableId, previous, snapshotId, deltaManifest)) {
                return;
            }
            index =
                    readIndexRegistration(
                            tableId, previous, snapshotId, checkNotNull(indexStore), deltaManifest);
            snapshot = snapshot.withIndexRegistration(index);
        }

        // Determine which snapshots to keep and which to discard (but don't discard yet)
        Tuple2<List<LakeTable.LakeSnapshotMetadata>, List<LakeTable.LakeSnapshotMetadata>> result =
                determineSnapshotsToKeepAndDiscard(previous, snapshot, earliestSnapshotIDToKeep);
        if (beforeWrite != null) {
            beforeWrite.run();
        }
        // First, write to ZK. Only after success, we discard old snapshots.
        if (!tryWrite(tableId, new LakeTable(result.f0), previousTable)) {
            if (index != null) {
                List<LakeTable.LakeSnapshotMetadata> current =
                        metadatasOf(zkClient.getLakeTableWithVersion(tableId));
                if (isRegistered(tableId, current, snapshotId, deltaManifest)) {
                    return;
                }
                checkAppliesToLatest(tableId, current, snapshotId, index);
            }
            throw new FlussRuntimeException(
                    String.format(
                            "The lake table of table %d changed while lake snapshot %d was being"
                                    + " registered; please retry.",
                            tableId, snapshotId));
        }
        discard(result);
    }

    /**
     * Writes the lake table, conditional on the version {@code read} found, and returns false if
     * another write came first.
     */
    private boolean tryWrite(
            long tableId, LakeTable lakeTable, Optional<VersionedData<LakeTable>> read)
            throws Exception {
        try {
            return zkClient.tryWriteLakeTable(
                    tableId, lakeTable, read.map(VersionedData::zkVersion).orElse(null));
        } catch (Exception e) {
            LOG.warn("Failed to upsert lake table snapshot to zk.", e);
            throw e;
        }
    }

    /**
     * Sets code to run between reading the lake table and writing it, so a test can write another
     * registration in between.
     */
    @VisibleForTesting
    void setBeforeWrite(@Nullable ThrowingRunnable<Exception> beforeWrite) {
        this.beforeWrite = beforeWrite;
    }

    private static List<LakeTable.LakeSnapshotMetadata> metadatasOf(
            Optional<VersionedData<LakeTable>> table) {
        return table.map(t -> t.data().getLakeSnapshotMetadatas()).orElse(Collections.emptyList());
    }

    /**
     * Returns whether lake snapshot {@code snapshotId} is registered with the delta of {@code
     * deltaManifest} already, without reading anything remote, so a replay succeeds even if the
     * delta is gone. Throws if the snapshot is registered without it.
     */
    private static boolean isRegistered(
            long tableId,
            List<LakeTable.LakeSnapshotMetadata> registered,
            long snapshotId,
            String deltaManifest) {
        LakeTable.LakeSnapshotMetadata metadata = find(registered, snapshotId);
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

    /**
     * Reads the registration of the delta whose manifest is at {@code deltaManifest}, and checks
     * that lake snapshot {@code snapshotId} can register it on top of {@code registered}.
     */
    private static LakeIndexRegistration readIndexRegistration(
            long tableId,
            List<LakeTable.LakeSnapshotMetadata> registered,
            long snapshotId,
            PositionIndexStore indexStore,
            String deltaManifest) {
        RowPosDeltaManifest delta;
        try {
            delta = indexStore.readDeltaManifest(deltaManifest);
        } catch (IllegalArgumentException e) {
            throw new InvalidRequestException(
                    String.format(
                            "Lake snapshot %d of table %d names a position index delta that is"
                                    + " not the table's: %s",
                            snapshotId, tableId, e.getMessage()));
        } catch (IOException e) {
            throw manifestReadFailure(tableId, snapshotId, deltaManifest, e);
        }
        LakeIndexRegistration index = delta.registration(deltaManifest);
        if (index.getMaxFileId() < LakeIndexRegistration.NO_FILE_ID) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index of lake snapshot %d of table %d uses file ids up"
                                    + " to %d, outside the ids of the index.",
                            snapshotId, tableId, index.getMaxFileId()));
        }
        LakeTable.LakeSnapshotMetadata latest =
                checkAppliesToLatest(tableId, registered, snapshotId, index);
        LakeIndexRegistration latestIndex = latest == null ? null : latest.getIndexRegistration();
        // a delta that numbered its files from a lower id would reuse file ids of the index
        if (latestIndex != null && index.getMaxFileId() < latestIndex.getMaxFileId()) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index of lake snapshot %d of table %d uses file ids"
                                    + " up to %d, below the %d of the latest registered"
                                    + " snapshot %d.",
                            snapshotId,
                            tableId,
                            index.getMaxFileId(),
                            latestIndex.getMaxFileId(),
                            latest.getSnapshotId()));
        }
        return index;
    }

    /**
     * Returns the latest registered snapshot, or null if there is none. Throws if the delta {@code
     * index} does not apply to it. The latest registered snapshot only moves forward, so a delta
     * that does not apply to it now never will.
     */
    @Nullable
    private static LakeTable.LakeSnapshotMetadata checkAppliesToLatest(
            long tableId,
            List<LakeTable.LakeSnapshotMetadata> registered,
            long snapshotId,
            LakeIndexRegistration index) {
        LakeTable.LakeSnapshotMetadata latest =
                registered.isEmpty() ? null : registered.get(registered.size() - 1);
        long latestId = latest == null ? LakeIndexRegistration.EMPTY_LAKE : latest.getSnapshotId();
        if (index.getBaseSnapshotId() != latestId) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index delta of lake snapshot %d of table %d applies to"
                                    + " snapshot %d, but the latest registered snapshot is %d.",
                            snapshotId, tableId, index.getBaseSnapshotId(), latestId));
        }
        return latest;
    }

    @Nullable
    private static LakeTable.LakeSnapshotMetadata find(
            List<LakeTable.LakeSnapshotMetadata> metadatas, long snapshotId) {
        for (LakeTable.LakeSnapshotMetadata m : metadatas) {
            if (m.getSnapshotId() == snapshotId) {
                return m;
            }
        }
        return null;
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
     * Discards the snapshots a registration dropped, after the registration is in ZooKeeper. A
     * discarded snapshot may share offsets files with a kept snapshot, of either offset type, so
     * those files are kept.
     */
    private static void discard(
            Tuple2<List<LakeTable.LakeSnapshotMetadata>, List<LakeTable.LakeSnapshotMetadata>>
                    keptAndDropped) {
        if (keptAndDropped.f1.isEmpty()) {
            return;
        }
        // TODO: deleting the position index deltas and checkpoints that no kept snapshot needs
        // comes with the trim of the registered history, #5310.
        Set<FsPath> retainedOffsetFilePaths = new HashSet<>();
        for (LakeTable.LakeSnapshotMetadata metadata : keptAndDropped.f0) {
            retainedOffsetFilePaths.add(metadata.getTieredOffsetsFilePath());
            if (metadata.getReadableOffsetsFilePath() != null) {
                retainedOffsetFilePaths.add(metadata.getReadableOffsetsFilePath());
            }
        }
        for (LakeTable.LakeSnapshotMetadata metadata : keptAndDropped.f1) {
            metadata.discard(retainedOffsetFilePaths);
        }
    }

    /**
     * Determines which snapshots should be retained or discarded based on the timeline according to
     * {@code earliestSnapshotIDToKeep}.
     */
    private Tuple2<List<LakeTable.LakeSnapshotMetadata>, List<LakeTable.LakeSnapshotMetadata>>
            determineSnapshotsToKeepAndDiscard(
                    List<LakeTable.LakeSnapshotMetadata> previousMetadatas,
                    LakeTable.LakeSnapshotMetadata newSnapshotMetadata,
                    @Nullable Long earliestSnapshotIDToKeep) {
        // Scenario 1: No retention boundary or no history -> Keep only latest
        if (earliestSnapshotIDToKeep == null || previousMetadatas.isEmpty()) {
            return new Tuple2<>(
                    Collections.singletonList(newSnapshotMetadata),
                    new ArrayList<>(previousMetadatas));
        }

        // Scenario 2: Find the split point based on position (
        // not compare snapshot id directly for non-monotonic IDs, like iceberg)
        int splitIndex = -1;
        for (int i = 0; i < previousMetadatas.size(); i++) {
            if (previousMetadatas.get(i).getSnapshotId() == earliestSnapshotIDToKeep) {
                splitIndex = i;
                break;
            }
        }

        // If ID not found, play safe: keep everything
        if (splitIndex == -1) {
            List<LakeTable.LakeSnapshotMetadata> kept = new ArrayList<>(previousMetadatas);
            kept.add(newSnapshotMetadata);
            return new Tuple2<>(kept, Collections.emptyList());
        }

        List<LakeTable.LakeSnapshotMetadata> toDiscard =
                new ArrayList<>(previousMetadatas.subList(0, splitIndex));
        List<LakeTable.LakeSnapshotMetadata> toKeep =
                new ArrayList<>(previousMetadatas.subList(splitIndex, previousMetadatas.size()));
        toKeep.add(newSnapshotMetadata);
        return new Tuple2<>(toKeep, toDiscard);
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
