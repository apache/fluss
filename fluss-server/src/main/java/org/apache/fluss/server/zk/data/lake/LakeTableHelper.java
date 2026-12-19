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
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.StorageException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.RowPosDeltaManifest;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.ZkData.LakeTableZNode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.function.ThrowingRunnable;
import org.apache.fluss.utils.json.TableBucketOffsets;
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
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
        discard(upsertLakeTableSnapshotV2(tableId, lakeSnapshotMetadata, earliestSnapshotIDToKeep));
    }

    /**
     * Registers the snapshot in ZooKeeper and returns the snapshots it keeps and the older ones it
     * drops, which the caller then {@link #discard discards}.
     *
     * <p>A snapshot with a position index delta is registered only on top of the latest registered
     * snapshot, so the registrations form one linear history of the index. {@link #withIndexDelta}
     * has already checked the delta's file ids against that snapshot. Registering the same delta
     * again is a no-op, so a tiering service that lost the response can retry. The write is
     * conditional on the version it read: if another registration lands between the read and the
     * write, this one is checked again against it, so only one of two registrations on the same
     * base succeeds.
     */
    private Tuple2<List<LakeTable.LakeSnapshotMetadata>, List<LakeTable.LakeSnapshotMetadata>>
            upsertLakeTableSnapshotV2(
                    long tableId,
                    LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata,
                    @Nullable Long earliestSnapshotIDToKeep)
                    throws Exception {
        if (lakeSnapshotMetadata.getIndexManifest() != null && earliestSnapshotIDToKeep == null) {
            // without it, only the new snapshot would be kept, cutting the index's history
            throw new InvalidRequestException(
                    String.format(
                            "The position index registration of lake snapshot %d of table %d"
                                    + " does not say the earliest snapshot to keep.",
                            lakeSnapshotMetadata.getSnapshotId(), tableId));
        }
        while (true) {
            Optional<ZooKeeperClient.VersionedData<LakeTable>> previousTable =
                    zkClient.getLakeTableWithVersion(tableId);
            List<LakeTable.LakeSnapshotMetadata> previousMetadatas =
                    previousTable
                            .map(table -> table.data().getLakeSnapshotMetadatas())
                            .orElse(Collections.emptyList());
            if (lakeSnapshotMetadata.getIndexManifest() != null
                    && isIndexRegistered(tableId, previousMetadatas, lakeSnapshotMetadata)) {
                return new Tuple2<>(previousMetadatas, Collections.emptyList());
            }

            // Determine which snapshots to keep and which to discard (but don't discard yet)
            Tuple2<List<LakeTable.LakeSnapshotMetadata>, List<LakeTable.LakeSnapshotMetadata>>
                    result =
                            determineSnapshotsToKeepAndDiscard(
                                    previousMetadatas,
                                    lakeSnapshotMetadata,
                                    earliestSnapshotIDToKeep);
            LakeTable lakeTable = new LakeTable(result.f0);
            if (beforeWrite != null) {
                beforeWrite.run();
            }
            try {
                // First, write to ZK. Only after success, we discard old snapshots.
                if (previousTable.isPresent()) {
                    zkClient.getCuratorClient()
                            .setData()
                            .withVersion(previousTable.get().zkVersion())
                            .forPath(
                                    LakeTableZNode.path(tableId), LakeTableZNode.encode(lakeTable));
                } else {
                    zkClient.upsertLakeTable(tableId, lakeTable, false);
                }
                return result;
            } catch (KeeperException.BadVersionException | KeeperException.NodeExistsException e) {
                LOG.info(
                        "The lake table of table {} changed while lake snapshot {} was being"
                                + " registered; checking the registration again.",
                        tableId,
                        lakeSnapshotMetadata.getSnapshotId());
            } catch (Exception e) {
                LOG.warn("Failed to upsert lake table snapshot to zk.", e);
                throw e;
            }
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

    /**
     * Returns whether the snapshot is already registered with the same index delta. Throws if it
     * cannot be registered, because it is registered with another delta or its delta does not apply
     * to the latest registered snapshot.
     */
    private static boolean isIndexRegistered(
            long tableId,
            List<LakeTable.LakeSnapshotMetadata> previous,
            LakeTable.LakeSnapshotMetadata registering) {
        LakeTable.LakeSnapshotMetadata registered = find(previous, registering.getSnapshotId());
        if (registered != null) {
            if (registering.getIndexManifest().equals(registered.getIndexManifest())
                    && registering.getIndexBaseSnapshotId()
                            == registered.getIndexBaseSnapshotId()) {
                return true;
            }
            throw new InvalidRequestException(
                    String.format(
                            "Lake snapshot %d of table %d is registered with %s; it cannot be"
                                    + " registered again with %s.",
                            registering.getSnapshotId(),
                            tableId,
                            describeIndexDelta(registered),
                            describeIndexDelta(registering)));
        }
        checkOnLatest(tableId, previous, registering);
        return false;
    }

    /**
     * Returns the latest registered snapshot, or null if there is none. Throws if the snapshot's
     * index delta does not apply to it.
     */
    @Nullable
    private static LakeTable.LakeSnapshotMetadata checkOnLatest(
            long tableId,
            List<LakeTable.LakeSnapshotMetadata> previous,
            LakeTable.LakeSnapshotMetadata registering) {
        LakeTable.LakeSnapshotMetadata latest =
                previous.isEmpty() ? null : previous.get(previous.size() - 1);
        long latestId = latest == null ? LakeIndexRegistration.EMPTY_LAKE : latest.getSnapshotId();
        if (registering.getIndexBaseSnapshotId() != latestId) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index delta of lake snapshot %d of table %d applies to"
                                    + " snapshot %d, but the latest registered snapshot is %d.",
                            registering.getSnapshotId(),
                            tableId,
                            registering.getIndexBaseSnapshotId(),
                            latestId));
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

    private static String describeIndexDelta(LakeTable.LakeSnapshotMetadata m) {
        return String.format(
                "the position index delta %s on snapshot %d",
                m.getIndexManifest(), m.getIndexBaseSnapshotId());
    }

    /**
     * Returns {@code snapshot} with the position index delta of the delta manifest at {@code
     * manifest}. The manifest records the delta's base snapshot and must belong to the table's
     * position index under {@code lakeTableDir}. If the snapshot is already registered with this
     * manifest, it is returned without reading anything, so a retry whose response was lost
     * succeeds.
     *
     * <p>The delta's largest file id is kept only in its manifest. It must not be lower than the
     * largest file id of the latest registered snapshot's delta, which is read here: a delta that
     * numbered its files from a lower id would reuse file ids of the registered index. {@link
     * #registerLakeTableSnapshotV2} then registers the delta only on top of that snapshot, so the
     * check stays valid without reading again.
     *
     * @throws InvalidRequestException if {@code manifest} is not a delta manifest of the table, if
     *     its delta does not apply to the latest registered snapshot, if it uses lower file ids, or
     *     if the latest registered snapshot's delta manifest is missing, so no delta can be checked
     *     against it
     * @throws StorageException if a manifest cannot be read; a retry may succeed
     * @throws UnsupportedVersionException if a manifest has a format version the coordinator cannot
     *     read, for example one written by a newer tiering service
     */
    public LakeTable.LakeSnapshotMetadata withIndexDelta(
            long tableId,
            LakeTable.LakeSnapshotMetadata snapshot,
            FsPath lakeTableDir,
            String manifest)
            throws Exception {
        long snapshotId = snapshot.getSnapshotId();
        try {
            PositionIndexStore.checkDeltaManifestPath(lakeTableDir, manifest);
        } catch (IllegalArgumentException e) {
            throw new InvalidRequestException(
                    String.format(
                            "Lake snapshot %d of table %d names a position index delta that is"
                                    + " not the table's: %s",
                            snapshotId, tableId, e.getMessage()));
        }
        List<LakeTable.LakeSnapshotMetadata> previous =
                zkClient.getLakeTable(tableId)
                        .map(LakeTable::getLakeSnapshotMetadatas)
                        .orElse(Collections.emptyList());
        LakeTable.LakeSnapshotMetadata registered = find(previous, snapshotId);
        if (registered != null && manifest.equals(registered.getIndexManifest())) {
            return withIndexDelta(snapshot, manifest, registered.getIndexBaseSnapshotId());
        }
        PositionIndexStore store = new FlussPositionIndexStore(lakeTableDir);
        RowPosDeltaManifest delta;
        try {
            delta = store.readDeltaManifest(manifest);
        } catch (IOException e) {
            throw manifestReadFailure(tableId, snapshotId, manifest, e);
        }
        LakeTable.LakeSnapshotMetadata registering =
                withIndexDelta(snapshot, manifest, delta.getBaseSnapshotId());
        if (delta.getMaxFileId() < LakeIndexRegistration.NO_FILE_ID) {
            throw new InvalidRequestException(
                    String.format(
                            "The position index of lake snapshot %d of table %d uses file ids up"
                                    + " to %d, outside the ids of the index.",
                            snapshotId, tableId, delta.getMaxFileId()));
        }
        if (registered != null) {
            // registered with another delta; the registration refuses it
            return registering;
        }
        // The latest registered snapshot only moves forward, so a delta that does not apply to it
        // now can never be registered, and one that does is registered only while it stays latest.
        LakeTable.LakeSnapshotMetadata latest = checkOnLatest(tableId, previous, registering);
        if (latest != null && latest.getIndexManifest() != null) {
            long latestMaxFileId;
            try {
                latestMaxFileId = store.readDeltaManifest(latest.getIndexManifest()).getMaxFileId();
            } catch (FileNotFoundException e) {
                throw new InvalidRequestException(
                        String.format(
                                "The position index delta manifest %s of lake snapshot %d, the"
                                        + " latest registered snapshot of table %d, is missing,"
                                        + " so lake snapshot %d cannot be checked against it.",
                                latest.getIndexManifest(),
                                latest.getSnapshotId(),
                                tableId,
                                snapshotId));
            } catch (IOException e) {
                throw manifestReadFailure(
                        tableId, latest.getSnapshotId(), latest.getIndexManifest(), e);
            }
            if (delta.getMaxFileId() < latestMaxFileId) {
                throw new InvalidRequestException(
                        String.format(
                                "The position index of lake snapshot %d of table %d uses file ids"
                                        + " up to %d, below the %d of the latest registered"
                                        + " snapshot %d.",
                                snapshotId,
                                tableId,
                                delta.getMaxFileId(),
                                latestMaxFileId,
                                latest.getSnapshotId()));
            }
        }
        return registering;
    }

    private static LakeTable.LakeSnapshotMetadata withIndexDelta(
            LakeTable.LakeSnapshotMetadata snapshot, String manifest, long baseSnapshotId) {
        return new LakeTable.LakeSnapshotMetadata(
                snapshot.getSnapshotId(),
                snapshot.getTieredOffsetsFilePath(),
                snapshot.getReadableOffsetsFilePath(),
                manifest,
                baseSnapshotId);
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
