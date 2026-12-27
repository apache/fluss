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

package org.apache.fluss.client.tiering;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.FlussPaths;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.NO_FILE_ID;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Engine-agnostic tiering committer that commits write results to a lake and the Fluss cluster.
 *
 * <p>This class extracts the core commit logic from engine-specific operators so that any compute
 * engine (Flink, Spark, etc.) can reuse the same commit protocol.
 *
 * @param <WriteResult> the type of individual write results produced by lake writers
 * @param <Committable> the type of the aggregated committable for the lake
 */
public class TieringCommitter<WriteResult, Committable> {

    private static final Logger LOG = LoggerFactory.getLogger(TieringCommitter.class);

    private final Admin admin;
    private final Configuration flussConf;
    private final Configuration lakeTieringConfig;
    private final LakeTieringFactory<WriteResult, Committable> lakeTieringFactory;
    private final FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter;

    /**
     * Creates a committer with dependencies shared by all table commit rounds.
     *
     * <p>The caller owns and closes the admin and snapshot committer. A lake committer is created
     * and closed for each call to {@link #commitWriteResults}.
     */
    public TieringCommitter(
            Admin admin,
            Configuration flussConf,
            Configuration lakeTieringConfig,
            LakeTieringFactory<WriteResult, Committable> lakeTieringFactory,
            FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter) {
        this.admin = admin;
        this.flussConf = flussConf;
        this.lakeTieringConfig = lakeTieringConfig;
        this.lakeTieringFactory = lakeTieringFactory;
        this.flussTableLakeSnapshotCommitter = flussTableLakeSnapshotCommitter;
    }

    /**
     * Commits the collected write results for one table to the lake and Fluss. When buckets
     * advanced their tiered offsets without writing any data (e.g. splits only covering empty WAL
     * batches), an empty lake snapshot is committed to persist the tiering progress.
     *
     * <p>Always returns a non-null {@link TieringCommitResult}. When nothing needs to be committed,
     * {@link TieringCommitResult#getCommittable()} is {@code null} and stats are {@code null}.
     *
     * <p>If a bucket's split failed ({@link TableBucketWriteResult#failureReason()}), the round of
     * tiering fails: the files of the other buckets are aborted and nothing is committed.
     */
    public TieringCommitResult<Committable> commitWriteResults(
            long tableId,
            TablePath tablePath,
            List<TableBucketWriteResult<WriteResult>> committableWriteResults)
            throws Exception {
        // collect the write results, the first failed split and the tiered offsets of all buckets,
        // including those finished without writing data, otherwise their splits would be
        // regenerated
        // forever; buckets with unknown progress (e.g. splits skipped in this round) are excluded
        List<WriteResult> writeResults = new ArrayList<>();
        Map<TableBucket, Long> logEndOffsets = new HashMap<>();
        Map<TableBucket, Long> logMaxTieredTimestamps = new HashMap<>();
        Exception firstSplitFailure = null;
        for (TableBucketWriteResult<WriteResult> writeResult : committableWriteResults) {
            if (writeResult.writeResult() != null) {
                writeResults.add(writeResult.writeResult());
            }
            if (firstSplitFailure == null && writeResult.failureReason() != null) {
                firstSplitFailure =
                        new IllegalStateException(
                                String.format(
                                        "The split of bucket %s of table %s failed: %s",
                                        writeResult.tableBucket(),
                                        tablePath,
                                        writeResult.failureReason()));
            }
            if (writeResult.logEndOffset() < 0) {
                continue;
            }
            TableBucket tableBucket = writeResult.tableBucket();
            logEndOffsets.put(tableBucket, writeResult.logEndOffset());
            if (writeResult.maxTimestamp() >= 0) {
                logMaxTieredTimestamps.put(tableBucket, writeResult.maxTimestamp());
            }
        }
        boolean hasTieringProgress = !writeResults.isEmpty() || !logEndOffsets.isEmpty();

        TableInfo currentTableInfo = getAndValidateTableInfo(tablePath, tableId);
        try (LakeCommitter<WriteResult, Committable> lakeCommitter =
                lakeTieringFactory.createLakeCommitter(
                        new TieringCommitterInitContext(
                                tablePath, currentTableInfo, lakeTieringConfig, flussConf))) {
            // to committable
            Committable committable = lakeCommitter.toCommittable(writeResults);
            if (currentTableInfo.getTableConfig().isDeletionVectorsEnabled()) {
                return commitWithDeletionVectors(
                        currentTableInfo,
                        lakeCommitter,
                        committable,
                        committableWriteResults,
                        logEndOffsets,
                        logMaxTieredTimestamps,
                        firstSplitFailure);
            }
            if (firstSplitFailure != null) {
                if (!writeResults.isEmpty()) {
                    abortQuietly(lakeCommitter, committable, tablePath);
                }
                throw firstSplitFailure;
            }
            if (!hasTieringProgress) {
                LOG.info(
                        "Commit tiering write results is empty for table {}, table path {}",
                        tableId,
                        tablePath);
            } else if (writeResults.isEmpty()) {
                LOG.info(
                        "No data was written for table {} (table path {}) but buckets {} advanced "
                                + "their tiered offsets, committing an empty lake snapshot to "
                                + "persist the tiering progress.",
                        tableId,
                        tablePath,
                        logEndOffsets.keySet());
            }
            // before commit to lake, check fluss not missing any lake snapshot committed by fluss
            LakeSnapshot flussCurrentLakeSnapshot = getLatestLakeSnapshot(tablePath);
            Long knownSnapshotId =
                    flussCurrentLakeSnapshot == null
                            ? null
                            : flussCurrentLakeSnapshot.getSnapshotId();
            CommittedLakeSnapshot recoveredSnapshot =
                    checkMissingLakeSnapshotAndRecover(
                            tablePath,
                            tableId,
                            lakeCommitter,
                            committable,
                            knownSnapshotId,
                            hasTieringProgress);
            if (recoveredSnapshot != null) {
                knownSnapshotId = recoveredSnapshot.getLakeSnapshotId();
            }
            boolean markDoneSupported =
                    lakeTieringConfig.get(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED)
                            && lakeTieringFactory.supportsPartitionMarkDone();
            // Empty rounds only prepare mark-done after a lake snapshot exists, so initialization
            // alone does not create the first snapshot.
            boolean markDoneStateChanged =
                    markDoneSupported
                            && (hasTieringProgress || knownSnapshotId != null)
                            && preparePartitionMarkDone(lakeCommitter, committable);
            if (!hasTieringProgress && !markDoneStateChanged) {
                // Nothing was written, no tiered offset advanced, and no partition mark-done
                // state changed, so there is nothing to commit.
                return new TieringCommitResult<>(null, null);
            }

            // The coordinator prepares the same merge when writing the offsets file. Pass the
            // complete map to the lake committer so it does not need access to that file.
            Map<TableBucket, Long> tieredLogEndOffsets = new HashMap<>();
            if (flussCurrentLakeSnapshot != null) {
                tieredLogEndOffsets.putAll(flussCurrentLakeSnapshot.getTableBucketsOffset());
            }
            tieredLogEndOffsets.putAll(logEndOffsets);

            // get the lake bucket offsets file storing the log end offsets
            String lakeBucketTieredOffsetsFile =
                    flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                            tableId, tablePath, logEndOffsets);
            // record the lake snapshot bucket offsets file to snapshot property
            Map<String, String> snapshotProperties =
                    Collections.singletonMap(
                            FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, lakeBucketTieredOffsetsFile);
            LakeCommitResult lakeCommitResult =
                    lakeCommitter.commit(
                            committable,
                            new LakeCommitter.CommitContext(
                                    snapshotProperties,
                                    tieredLogEndOffsets,
                                    knownSnapshotId == null ? EMPTY_LAKE : knownSnapshotId));
            // commit to fluss
            flussTableLakeSnapshotCommitter.commit(
                    tableId,
                    tablePath,
                    lakeCommitResult,
                    lakeBucketTieredOffsetsFile,
                    logEndOffsets,
                    logMaxTieredTimestamps);
            return new TieringCommitResult<>(
                    hasTieringProgress ? committable : null,
                    hasTieringProgress ? lakeCommitResult.getTieringStats() : null);
        } catch (Exception failure) {
            // A catalog error during setup or recovery can hide the original split failure.
            if (firstSplitFailure != null && failure != firstSplitFailure) {
                failure.addSuppressed(firstSplitFailure);
            }
            throw failure;
        }
    }

    private TieringCommitResult<Committable> commitWithDeletionVectors(
            TableInfo table,
            LakeCommitter<WriteResult, Committable> lake,
            Committable committable,
            List<TableBucketWriteResult<WriteResult>> results,
            Map<TableBucket, Long> tieredLogEndOffsets,
            Map<TableBucket, Long> timestamps,
            @Nullable Exception firstSplitFailure)
            throws Exception {
        long tableId = table.getTableId();
        TablePath path = table.getTablePath();
        FsPath lakeTableSnapshotDir = FlussPaths.remoteLakeTableSnapshotDir(table, flussConf);
        PositionIndexStore store = new FlussPositionIndexStore(lakeTableSnapshotDir);
        String offsets = null;
        String manifest = null;
        PositionIndexDeltaBase base;
        Long fileChangeTargetSnapshotId;
        try {
            LakeSnapshot previous = getLatestLakeSnapshot(path);
            Long baseSnapshotId = previous == null ? null : previous.getSnapshotId();
            // Recover first even if a split failed because its base snapshot expired in the lake.
            CommittedLakeSnapshot missing = lake.getMissingLakeSnapshot(baseSnapshotId);
            if (missing != null) {
                registerMissingLakeSnapshot(tableId, lakeTableSnapshotDir, missing);
            }
            if (firstSplitFailure != null) {
                throw firstSplitFailure;
            }
            fileChangeTargetSnapshotId = getFileChangeTargetSnapshotId(results, path);
            if (fileChangeTargetSnapshotId != null) {
                checkState(
                        tieredLogEndOffsets.isEmpty(),
                        "Unexpected log progress while updating the position index of %s.",
                        path);
                // Recovery or another tiering instance may have already registered the target.
                if (missing != null || fileChangeTargetSnapshotId.equals(baseSnapshotId)) {
                    return TieringCommitResult.lakeFileChangesProcessed(fileChangeTargetSnapshotId);
                }
            } else if (tieredLogEndOffsets.isEmpty()) {
                return new TieringCommitResult<>(null, null);
            } else if (missing != null) {
                throw new IllegalStateException(
                        String.format(
                                "Recovered a lake snapshot for table %s (previousSnapshotId=%s,"
                                        + " recoveredSnapshotId=%s). Replan the tiering splits.",
                                path, baseSnapshotId, missing.getLakeSnapshotId()));
            }

            long registeredBase = baseSnapshotId == null ? EMPTY_LAKE : baseSnapshotId;
            for (TableBucketWriteResult<WriteResult> result : results) {
                // Lake file changes have no log offset, but skipping the base check could let
                // a delayed result roll back the registered snapshot.
                if (!result.isLakeFileChange() && result.logEndOffset() < 0) {
                    continue;
                }
                checkState(
                        result.baseLakeSnapshotId() == registeredBase,
                        "Bucket %s was planned on snapshot %s, but the registered snapshot is %s."
                                + " Replan the tiering splits from the registered snapshot.",
                        result.tableBucket(),
                        result.baseLakeSnapshotId(),
                        registeredBase);
            }
            base = loadPositionIndexDeltaBase(tableId, lake, store, baseSnapshotId);
            offsets =
                    flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                            tableId, path, tieredLogEndOffsets);
            manifest = publishPositionIndexDelta(store, base, results);
        } catch (Exception failure) {
            abortDeletionVectorCommit(lake, committable, path, store, offsets, manifest, failure);
            throw failure;
        } finally {
            // The published delta has its own SSTs, so the lake commit no longer needs staging.
            deleteStagedPositionIndexDeltas(tableId, store, results);
        }

        if (fileChangeTargetSnapshotId != null) {
            registerExistingLakeSnapshot(tableId, fileChangeTargetSnapshotId, offsets, manifest);
            return TieringCommitResult.lakeFileChangesProcessed(fileChangeTargetSnapshotId);
        }

        Map<String, String> properties = new HashMap<>();
        properties.put(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, offsets);
        properties.put(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY, manifest);
        LakeCommitter.CommitContext context =
                new LakeCommitter.CommitContext(
                        properties, tieredLogEndOffsets, base.getSnapshotId());
        // Only a definite rejection makes it safe to undo files after entering commit.
        LakeCommitResult committed;
        try {
            committed = lake.commit(committable, context);
        } catch (LakeCommitRejectedException | TableNoLongerTierableException rejected) {
            abortDeletionVectorCommit(lake, committable, path, store, offsets, manifest, rejected);
            throw rejected;
        }

        flussTableLakeSnapshotCommitter.commit(
                tableId,
                committed.getCommittedSnapshotId(),
                offsets,
                offsets,
                manifest,
                tieredLogEndOffsets,
                timestamps,
                LakeCommitResult.KEEP_ALL_PREVIOUS);
        return new TieringCommitResult<>(committable, committed.getTieringStats());
    }

    @Nullable
    private static Long getFileChangeTargetSnapshotId(
            List<? extends TableBucketWriteResult<?>> results, TablePath path) {
        Long targetSnapshotId = results.isEmpty() ? null : results.get(0).targetLakeSnapshotId();
        for (TableBucketWriteResult<?> result : results) {
            checkState(
                    Objects.equals(targetSnapshotId, result.targetLakeSnapshotId()),
                    "Mixed target lake snapshots for %s.",
                    path);
        }
        return targetSnapshotId;
    }

    private void abortDeletionVectorCommit(
            LakeCommitter<WriteResult, Committable> lake,
            Committable committable,
            TablePath path,
            PositionIndexStore store,
            @Nullable String offsets,
            @Nullable String manifest,
            Exception failure) {
        abortQuietly(lake, committable, path);
        if (manifest != null) {
            try {
                store.deleteDelta(manifest);
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
        if (offsets != null) {
            try {
                FsPath file = new FsPath(offsets);
                file.getFileSystem().delete(file, false);
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    private void deleteStagedPositionIndexDeltas(
            long tableId,
            PositionIndexStore store,
            List<TableBucketWriteResult<WriteResult>> results) {
        for (TableBucketWriteResult<WriteResult> result : results) {
            try {
                StagedBucketDelta part = result.positionIndexDelta();
                if (part != null && part.getBucket().getTableId() == tableId) {
                    store.deleteStaged(part);
                }
            } catch (Exception e) {
                LOG.warn("Failed to delete staged position index of {}", result.tableBucket(), e);
            }
        }
    }

    private String publishPositionIndexDelta(
            PositionIndexStore store,
            PositionIndexDeltaBase base,
            List<TableBucketWriteResult<WriteResult>> results)
            throws IOException {
        try (IndexDeltaWriter writer = store.newDelta(base)) {
            for (TableBucketWriteResult<WriteResult> result : results) {
                StagedBucketDelta part = result.positionIndexDelta();
                if (part != null) {
                    checkState(
                            result.tableBucket().equals(part.getBucket()),
                            "Mismatched staged index for %s.",
                            result.tableBucket());
                    writer.addStagedBucket(part);
                } else {
                    // A split can advance past empty WAL batches without staging an index delta.
                    checkState(
                            result.writeResult() == null,
                            "Missing staged index for %s.",
                            result.tableBucket());
                }
            }
            return writer.finish().getManifest();
        }
    }

    private PositionIndexDeltaBase loadPositionIndexDeltaBase(
            long tableId,
            LakeCommitter<?, ?> lake,
            PositionIndexStore store,
            @Nullable Long baseSnapshotId)
            throws Exception {
        if (baseSnapshotId == null) {
            return PositionIndexDeltaBase.EMPTY_LAKE;
        }
        String manifest =
                lake.getSnapshotProperties(baseSnapshotId)
                        .get(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY);
        if (manifest == null || manifest.isEmpty()) {
            // An external rewrite only has a manifest in the Fluss registration.
            manifest = admin.getPositionIndexDeltaManifestPath(tableId, baseSnapshotId).get();
        }
        long maxFileId = store.readDeltaManifest(manifest).getMaxFileId();
        checkState(
                maxFileId >= NO_FILE_ID,
                "Invalid position index file ID %s on snapshot %s.",
                maxFileId,
                baseSnapshotId);
        return new PositionIndexDeltaBase(baseSnapshotId, maxFileId);
    }

    private void registerMissingLakeSnapshot(
            long tableId, FsPath lakeTableSnapshotDir, CommittedLakeSnapshot missing)
            throws IOException {
        Map<String, String> properties = missing.getSnapshotProperties();
        String offsets = properties.get(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY);
        checkState(
                offsets != null
                        && new FsPath(lakeTableSnapshotDir, "metadata")
                                .equals(new FsPath(offsets).getParent())
                        && offsets.endsWith(".offsets"),
                "Missing or invalid offsets for snapshot %s of table %s.",
                missing.getLakeSnapshotId(),
                tableId);
        String manifest = properties.get(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY);
        checkState(
                manifest != null && !manifest.isEmpty(),
                "Missing position index manifest for snapshot %s.",
                missing.getLakeSnapshotId());
        registerExistingLakeSnapshot(tableId, missing.getLakeSnapshotId(), offsets, manifest);
    }

    private void registerExistingLakeSnapshot(
            long tableId, long snapshotId, String offsets, String manifest) throws IOException {
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                snapshotId,
                offsets,
                offsets,
                manifest,
                Collections.emptyMap(),
                Collections.emptyMap(),
                LakeCommitResult.KEEP_ALL_PREVIOUS);
    }

    /** Deletes, on a best-effort basis, the files written in a failed round of tiering. */
    private void abortQuietly(
            LakeCommitter<WriteResult, Committable> lakeCommitter,
            Committable committable,
            TablePath tablePath) {
        try {
            lakeCommitter.abort(committable);
        } catch (Exception e) {
            LOG.warn(
                    "Failed to delete the files of the failed round of tiering of table {}; they"
                            + " are left for the orphan files cleanup.",
                    tablePath,
                    e);
        }
    }

    private TableInfo getAndValidateTableInfo(TablePath tablePath, long tableId) throws Exception {
        // Check if the table was dropped and recreated during tiering.
        // If the current table id differs from the committable's table id, fail this commit
        // to avoid dirty commit to a newly created table.
        TableInfo currentTableInfo = admin.getTableInfo(tablePath).get();
        if (currentTableInfo.getTableId() != tableId) {
            throw new IllegalStateException(
                    String.format(
                            "The current table id %s for table path %s is different from the table id %s in the committable. "
                                    + "This usually happens when a table was dropped and recreated during tiering. "
                                    + "Aborting commit to prevent dirty commit.",
                            currentTableInfo.getTableId(), tablePath, tableId));
        }
        return currentTableInfo;
    }

    @SuppressWarnings("unchecked")
    private boolean preparePartitionMarkDone(
            LakeCommitter<WriteResult, Committable> lakeCommitter, Committable committable)
            throws IOException {
        checkState(
                lakeCommitter instanceof PartitionMarkDoneCommitter,
                "Lake tiering factory %s declares partition mark-done support but its committer does not.",
                lakeTieringFactory.getClass().getName());
        return ((PartitionMarkDoneCommitter<WriteResult, Committable>) lakeCommitter)
                .preparePartitionMarkDone(committable);
    }

    @Nullable
    private LakeSnapshot getLatestLakeSnapshot(TablePath tablePath) throws Exception {
        LakeSnapshot flussCurrentLakeSnapshot;
        try {
            flussCurrentLakeSnapshot = admin.getLatestLakeSnapshot(tablePath).get();
        } catch (Exception e) {
            Throwable throwable = e.getCause();
            if (throwable instanceof LakeTableSnapshotNotExistException) {
                // do-nothing
                flussCurrentLakeSnapshot = null;
            } else {
                throw e;
            }
        }
        return flussCurrentLakeSnapshot;
    }

    @Nullable
    private CommittedLakeSnapshot checkMissingLakeSnapshotAndRecover(
            TablePath tablePath,
            long tableId,
            LakeCommitter<WriteResult, Committable> lakeCommitter,
            Committable committable,
            @Nullable Long knownSnapshotId,
            boolean hasTieringProgress)
            throws Exception {
        // get Fluss missing lake snapshot in Lake
        CommittedLakeSnapshot missingCommittedSnapshot =
                lakeCommitter.getMissingLakeSnapshot(knownSnapshotId);
        if (missingCommittedSnapshot == null) {
            return null;
        }
        String lakeSnapshotOffsetPath =
                missingCommittedSnapshot
                        .getSnapshotProperties()
                        .get(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY);

        // should only will happen in v0.7 which won't put offsets info
        // to properties
        if (lakeSnapshotOffsetPath == null) {
            throw new IllegalStateException(
                    String.format(
                            "Can't find %s field from snapshot property.",
                            FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY));
        }

        // the fluss-offsets will be a json string if it's tiered by v0.8,
        // since this code path should be rare, we do not consider backward compatibility
        // and throw IllegalStateException directly
        String trimmedPath = lakeSnapshotOffsetPath.trim();
        if (trimmedPath.contains("{")) {
            throw new IllegalStateException(
                    String.format(
                            "The %s field in snapshot property is a JSON string (tiered by v0.8), "
                                    + "which is not supported to restore. Snapshot ID: %d, Table: {tablePath=%s, tableId=%d}.",
                            FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY,
                            missingCommittedSnapshot.getLakeSnapshotId(),
                            tablePath,
                            tableId));
        }

        // Offsets path: .../lake/{database}/{tableName}-{tableId}/metadata/{uuid}.offsets.
        String tableDirName = new FsPath(lakeSnapshotOffsetPath).getParent().getParent().getName();
        long snapshotTableId =
                Long.parseLong(tableDirName.substring(tableDirName.lastIndexOf('-') + 1));
        // A recreated Fluss table can reuse a lake table containing the old table's snapshots.
        if (snapshotTableId != tableId) {
            LOG.warn(
                    "Skipping recovery of lake snapshot {} for table {} (tableId={}) because "
                            + "offsets file {} belongs to tableId={}. Continuing the current table's commit.",
                    missingCommittedSnapshot.getLakeSnapshotId(),
                    tablePath,
                    tableId,
                    lakeSnapshotOffsetPath,
                    snapshotTableId);
            return null;
        }

        // commit this missing snapshot to fluss
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                missingCommittedSnapshot.getLakeSnapshotId(),
                lakeSnapshotOffsetPath,
                // don't care readable snapshot and offsets,
                null,
                null,
                // use empty log offsets, log max timestamp, since we can't know that
                // in last tiering, it doesn't matter for they are just used to
                // report metrics
                Collections.emptyMap(),
                Collections.emptyMap(),
                LakeCommitResult.KEEP_ALL_PREVIOUS);
        if (hasTieringProgress) {
            // Fluss's known snapshot is older than the lake snapshot committed by Fluss.
            // This round read from stale offsets, so its data has already been committed to
            // the lake. Fail the commit to avoid writing duplicate data.
            // Abort this committable to delete the written files before retrying from the
            // recovered snapshot.
            lakeCommitter.abort(committable);
            throw new IllegalStateException(
                    String.format(
                            "The current Fluss's lake snapshot %d is less than"
                                    + " lake actual snapshot %d committed by Fluss for table: {tablePath=%s, tableId=%d},"
                                    + " missing snapshot: %s.",
                            knownSnapshotId,
                            missingCommittedSnapshot.getLakeSnapshotId(),
                            tablePath,
                            tableId,
                            missingCommittedSnapshot));
        }
        return missingCommittedSnapshot;
    }
}
