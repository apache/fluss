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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManageSnapshots;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.Transactions;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;
import static org.apache.iceberg.TableProperties.COMMIT_MAX_RETRY_WAIT_MS;
import static org.apache.iceberg.TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS;
import static org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES;
import static org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES_DEFAULT;
import static org.apache.iceberg.TableProperties.COMMIT_TOTAL_RETRY_TIME_MS;
import static org.apache.iceberg.TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT;

/** Implementation of {@link LakeCommitter} for Iceberg. */
public class IcebergLakeCommitter implements LakeCommitter<IcebergWriteResult, IcebergCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergLakeCommitter.class);

    private static final String COMMITTER_USER = "commit-user";
    private static final String REGISTERED_TAG = "fluss-registered";

    private final Catalog icebergCatalog;
    private final Table icebergTable;
    private final boolean deletionVectors;
    private final boolean autoExpire;

    IcebergLakeCommitter(
            Catalog icebergCatalog,
            Table icebergTable,
            boolean deletionVectors,
            boolean autoExpire) {
        this.icebergCatalog = icebergCatalog;
        this.icebergTable = icebergTable;
        this.deletionVectors = deletionVectors;
        this.autoExpire = autoExpire;
    }

    @Override
    public IcebergCommittable toCommittable(List<IcebergWriteResult> icebergWriteResults) {
        // Aggregate all write results into a single committable
        IcebergCommittable.Builder builder =
                IcebergCommittable.builder().addSpecs(icebergTable.specs());

        for (IcebergWriteResult result : icebergWriteResults) {
            WriteResult writeResult = result.getWriteResult();

            // Add data files
            for (DataFile dataFile : writeResult.dataFiles()) {
                builder.addDataFile(dataFile);
            }
            // Add delete files
            for (DeleteFile deleteFile : writeResult.deleteFiles()) {
                builder.addDeleteFile(deleteFile);
            }
            for (DeleteFile replaced : writeResult.rewrittenDeleteFiles()) {
                builder.addRewrittenDeleteFile(replaced);
            }

            RewriteDataFileResult rewriteDataFileResult = result.rewriteDataFileResult();
            if (rewriteDataFileResult != null) {
                builder.addRewriteDataFileResult(rewriteDataFileResult);
            }
        }

        return builder.build();
    }

    @Override
    public LakeCommitResult commit(IcebergCommittable committable, CommitContext context)
            throws IOException {
        if (deletionVectors && !hasManifest(context.snapshotProperties())) {
            throw new LakeCommitRejectedException(
                    "Missing recovery manifest for " + icebergTable.name(), null);
        }
        TableOperations ops = ((HasTableOperations) icebergTable).operations();
        Tasks.Builder<TableOperations> attempts = Tasks.foreach(ops);
        if (!deletionVectors) {
            // Ordinary writes can retry on a newer base. DV positions belong to the original base.
            TableMetadata metadata = ops.current();
            attempts.retry(metadata.propertyAsInt(COMMIT_NUM_RETRIES, COMMIT_NUM_RETRIES_DEFAULT))
                    .exponentialBackoff(
                            metadata.propertyAsInt(
                                    COMMIT_MIN_RETRY_WAIT_MS, COMMIT_MIN_RETRY_WAIT_MS_DEFAULT),
                            metadata.propertyAsInt(
                                    COMMIT_MAX_RETRY_WAIT_MS, COMMIT_MAX_RETRY_WAIT_MS_DEFAULT),
                            metadata.propertyAsInt(
                                    COMMIT_TOTAL_RETRY_TIME_MS, COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT),
                            2.0)
                    .onlyRetryOn(LakeBaseChangedException.class);
        }
        AtomicLong committed = new AtomicLong();
        attempts.run(
                operations -> committed.set(commitSnapshot(operations, committable, context)),
                IOException.class);

        long snapshotId = committed.get();
        // Ordinary compaction is best effort. DV rewrites already landed with the row changes.
        if (!deletionVectors && !committable.rewriteDataFileResults().isEmpty()) {
            Long rewritten =
                    commitRewrite(
                            committable.rewriteDataFileResults(), context.snapshotProperties());
            if (rewritten != null) {
                snapshotId = rewritten;
            }
        }
        if (autoExpire) {
            expireSnapshots();
        }
        return LakeCommitResult.committedIsReadable(snapshotId);
    }

    private long commitSnapshot(
            TableOperations ops, IcebergCommittable committable, CommitContext context)
            throws IOException {
        long base = context.baseSnapshotId();
        Snapshot pending = null;
        try {
            Transaction transaction = Transactions.newTransaction(icebergTable.name(), ops);
            TableOperations staged = ((HasTableOperations) transaction.table()).operations();
            TableMetadata start = staged.current();
            if (deletionVectors) {
                validateBase(transaction.table(), base);
            }
            if (base != EMPTY_LAKE) {
                updateRegisteredTag(transaction, base);
            }

            // Use the staged operations directly so Iceberg cleans up intermediate manifests
            // without waiting for commitTransaction().
            Table table = new BaseTable(staged, icebergTable.name());
            commitUpdate(newSnapshotUpdate(table, committable, base), context.snapshotProperties());
            pending = table.currentSnapshot();

            // commitTransaction() can reapply updates on a newer base. Publish the tag and
            // the files together against exactly the metadata we checked.
            ops.commit(start, staged.current());
            return pending.snapshotId();
        } catch (TableNoLongerTierableException e) {
            throw e;
        } catch (RuntimeException e) {
            if (pending != null && !(e instanceof CleanableFailure)) {
                throw new IOException("Unknown commit outcome for " + icebergTable.name(), e);
            }
            if (pending != null) {
                deleteUncommittedManifests(pending);
            }
            if (e instanceof CommitFailedException) {
                throw new LakeBaseChangedException(
                        "Concurrent commit to " + icebergTable.name(), e);
            }
            throw new LakeCommitRejectedException("Failed to commit to " + icebergTable.name(), e);
        }
    }

    private void deleteUncommittedManifests(Snapshot pending) {
        try {
            // Older manifests are shared with the base snapshot.
            List<String> paths =
                    pending.allManifests(icebergTable.io()).stream()
                            .filter(
                                    manifest ->
                                            Objects.equals(
                                                    manifest.snapshotId(), pending.snapshotId()))
                            .map(ManifestFile::path)
                            .collect(Collectors.toList());
            paths.add(pending.manifestListLocation());
            CatalogUtil.deleteFiles(icebergTable.io(), paths, "manifest", true);
        } catch (RuntimeException e) {
            LOG.warn(
                    "Failed to clean up manifests for rejected snapshot {}",
                    pending.snapshotId(),
                    e);
        }
    }

    private SnapshotUpdate<?> newSnapshotUpdate(Table table, IcebergCommittable files, long base)
            throws LakeBaseChangedException {
        if (!deletionVectors && files.getDeleteFiles().isEmpty()) {
            AppendFiles append = table.newAppend();
            files.getDataFiles().forEach(append::appendFile);
            return append;
        }

        RowDelta delta = table.newRowDelta();
        files.getDataFiles().forEach(delta::addRows);
        files.getDeleteFiles().forEach(delta::addDeletes);
        if (!deletionVectors) {
            // Ordinary position deletes only reference files added in this commit.
            return delta;
        }

        if (base != EMPTY_LAKE) {
            delta.validateFromSnapshot(base);
        }
        files.getRewrittenDeleteFiles().forEach(delta::removeDeletes);
        for (RewriteDataFileResult rewrite : files.rewriteDataFileResults()) {
            if (rewrite.snapshotId() != base) {
                throw new LakeBaseChangedException(
                        "Rewrite planned on a different snapshot from " + base, null);
            }
            rewrite.deletedDataFiles().forEach(delta::removeRows);
            rewrite.addedDataFiles().forEach(delta::addRows);
        }
        return delta;
    }

    // Protect the previous snapshot until Fluss registers this round.
    private static void updateRegisteredTag(Transaction transaction, long base) {
        ManageSnapshots refs = transaction.manageSnapshots();
        if (transaction.table().refs().containsKey(REGISTERED_TAG)) {
            refs.replaceTag(REGISTERED_TAG, base);
        } else {
            refs.createTag(REGISTERED_TAG, base);
        }
        refs.setMaxRefAgeMs(REGISTERED_TAG, Long.MAX_VALUE).commit();
    }

    private static void validateBase(Table table, long base) throws IOException {
        long head = snapshotId(table.currentSnapshot());
        if (head == base) {
            return;
        }

        // Check the whole lineage first. A rewrite can hide a foreign write further back.
        if (findMissingSnapshot(table, base) != null) {
            throw new LakeBaseChangedException("Unregistered snapshot after " + base, null);
        }

        // Only REPLACE snapshots remain. Manifest rewrites preserve file positions.
        for (Snapshot snapshot : SnapshotUtil.ancestorsBetween(table, head, base)) {
            if (snapshot.addedDataFiles(table.io()).iterator().hasNext()
                    || snapshot.removedDataFiles(table.io()).iterator().hasNext()
                    || snapshot.addedDeleteFiles(table.io()).iterator().hasNext()
                    || snapshot.removedDeleteFiles(table.io()).iterator().hasNext()) {
                throw new LakeBaseChangedException("Files changed after snapshot " + base, null);
            }
        }
    }

    /** Walks back to the registered snapshot, keeping the earliest unregistered Fluss round. */
    @Nullable
    private static Snapshot findMissingSnapshot(Table table, long base) throws IOException {
        long head = snapshotId(table.currentSnapshot());
        long id = head;
        Snapshot missing = null;
        while (id != base) {
            Snapshot snapshot = id == EMPTY_LAKE ? null : table.snapshot(id);
            if (snapshot == null) {
                String reason =
                        id == EMPTY_LAKE
                                ? "rolled back past the registered snapshot"
                                : "missing ancestor " + id;
                throw stopped(table, base, head, reason);
            }
            Map<String, String> summary = snapshot.summary();
            if (summary != null
                    && FLUSS_LAKE_TIERING_COMMIT_USER.equals(summary.get(COMMITTER_USER))) {
                if (!hasManifest(summary)) {
                    throw new IOException("Missing recovery manifest for snapshot " + id);
                }
                missing = snapshot;
            } else if (!DataOperations.REPLACE.equals(snapshot.operation())) {
                throw stopped(table, base, head, "another engine changed rows at snapshot " + id);
            }
            id = snapshot.parentId() == null ? EMPTY_LAKE : snapshot.parentId();
        }
        return missing;
    }

    private static boolean hasManifest(Map<String, String> properties) {
        String manifest = properties.get(FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY);
        return manifest != null && !manifest.isEmpty();
    }

    private void expireSnapshots() {
        try {
            icebergTable.expireSnapshots().commit();
        } catch (RuntimeException e) {
            // Maintenance cannot turn a published round into a failed commit.
            LOG.warn("Failed to expire snapshots of Iceberg table {}", icebergTable.name(), e);
        }
    }

    private static long snapshotId(@Nullable Snapshot snapshot) {
        return snapshot == null ? EMPTY_LAKE : snapshot.snapshotId();
    }

    private static TableNoLongerTierableException stopped(
            Table table, long base, long current, String reason) {
        // TODO: Pass this ID via FailedTieringEvent so TieringSourceEnumerator skips this
        // table until getLatestSnapshotId changes, then recheck its lineage.
        return new TableNoLongerTierableException(
                String.format(
                        "Cannot tier %s from registered snapshot %d to current snapshot %d: %s",
                        table.name(), base, current, reason),
                current);
    }

    private Long commitRewrite(
            List<RewriteDataFileResult> rewriteDataFileResults,
            Map<String, String> snapshotProperties) {
        boolean commitAttempted = false;
        try {
            Transaction transaction = icebergTable.newTransaction();
            RewriteFiles rewriteFiles = transaction.newRewrite();
            if (rewriteDataFileResults.stream()
                            .map(RewriteDataFileResult::snapshotId)
                            .distinct()
                            .count()
                    > 1) {
                throw new IllegalArgumentException(
                        "Rewrite data file results must have same snapshot id.");
            }
            rewriteFiles.validateFromSnapshot(rewriteDataFileResults.get(0).snapshotId());
            for (RewriteDataFileResult rewriteDataFileResult : rewriteDataFileResults) {
                rewriteDataFileResult.addedDataFiles().forEach(rewriteFiles::addFile);
                rewriteDataFileResult.deletedDataFiles().forEach(rewriteFiles::deleteFile);
            }
            commitUpdate(rewriteFiles, snapshotProperties);
            commitAttempted = true;
            transaction.commitTransaction();
            return transaction.table().currentSnapshot().snapshotId();
        } catch (Exception e) {
            List<String> rewriteAddedDataFiles =
                    rewriteDataFileResults.stream()
                            .flatMap(
                                    rewriteDataFileResult ->
                                            rewriteDataFileResult.addedDataFiles().stream())
                            .map(ContentFile::location)
                            .collect(Collectors.toList());
            // Like Iceberg's SnapshotProducer with strict cleanup (as REST catalogs require), only
            // clean up when the commit definitely failed. Otherwise (CommitStateUnknownException
            // on a REST 5xx/timeout in particular) the rewrite snapshot may be live and reference
            // these files, so deleting them would corrupt the table; at worst they are orphans.
            if (!commitAttempted || e instanceof CleanableFailure) {
                LOG.error(
                        "Failed to commit rewrite files to iceberg table {}, delete rewrite added files {}.",
                        icebergTable.name(),
                        rewriteAddedDataFiles,
                        e);
                CatalogUtil.deleteFiles(
                        icebergTable.io(), rewriteAddedDataFiles, "data file", true);
            } else {
                LOG.warn(
                        "Commit state of the rewrite of iceberg table {} (validated from snapshot {}) "
                                + "is unknown, keep rewrite added files {} as a committed snapshot "
                                + "may reference them.",
                        icebergTable.name(),
                        rewriteDataFileResults.get(0).snapshotId(),
                        rewriteAddedDataFiles,
                        e);
            }
            // The same as a rejected rewrite: the caller falls back to the data snapshot.
            return null;
        }
    }

    private static void commitUpdate(
            SnapshotUpdate<?> update, Map<String, String> snapshotProperties) {
        snapshotProperties.forEach(update::set);
        update.set(COMMITTER_USER, FLUSS_LAKE_TIERING_COMMIT_USER);
        update.commit();
    }

    @Override
    public void abort(IcebergCommittable committable) {
        List<String> dataFilesToDelete =
                committable.getDataFiles().stream()
                        .map(ContentFile::location)
                        .collect(Collectors.toList());
        if (deletionVectors) {
            for (RewriteDataFileResult rewrite : committable.rewriteDataFileResults()) {
                rewrite.addedDataFiles().forEach(file -> dataFilesToDelete.add(file.location()));
            }
        }
        CatalogUtil.deleteFiles(icebergTable.io(), dataFilesToDelete, "data file", true);

        List<String> deleteFilesToDelete =
                committable.getDeleteFiles().stream()
                        .map(ContentFile::location)
                        .distinct()
                        .collect(Collectors.toList());
        CatalogUtil.deleteFiles(icebergTable.io(), deleteFilesToDelete, "delete file", true);
    }

    @Nullable
    @Override
    public CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long latestLakeSnapshotIdOfFluss)
            throws IOException {
        if (deletionVectors) {
            icebergTable.refresh();
            long base =
                    latestLakeSnapshotIdOfFluss == null ? EMPTY_LAKE : latestLakeSnapshotIdOfFluss;
            Snapshot missing = findMissingSnapshot(icebergTable, base);
            return missing == null
                    ? null
                    : new CommittedLakeSnapshot(missing.snapshotId(), missing.summary());
        }
        Snapshot latestLakeSnapshot =
                getCommittedLatestSnapshotOfLake(FLUSS_LAKE_TIERING_COMMIT_USER);

        if (latestLakeSnapshot == null) {
            return null;
        }

        // Check if there's a gap between Fluss and Iceberg snapshots
        if (latestLakeSnapshotIdOfFluss != null) {
            Snapshot latestLakeSnapshotOfFluss = icebergTable.snapshot(latestLakeSnapshotIdOfFluss);
            if (latestLakeSnapshotOfFluss == null) {
                throw new IllegalStateException(
                        "Referenced Fluss snapshot "
                                + latestLakeSnapshotIdOfFluss
                                + " not found in Iceberg table");
            }
            // note: we need to use sequence number to compare,
            // we can't use snapshot id as the snapshot id is not ordered
            if (latestLakeSnapshot.sequenceNumber() <= latestLakeSnapshotOfFluss.sequenceNumber()) {
                return null;
            }
        }

        // Reconstruct bucket offsets from snapshot properties
        Map<String, String> properties = latestLakeSnapshot.summary();
        if (properties == null) {
            throw new IOException(
                    "Failed to load committed lake snapshot properties from Iceberg.");
        }

        return new CommittedLakeSnapshot(latestLakeSnapshot.snapshotId(), properties);
    }

    @Override
    public void close() throws Exception {
        try {
            if (icebergCatalog != null && icebergCatalog instanceof AutoCloseable) {
                ((AutoCloseable) icebergCatalog).close();
            }
        } catch (Exception e) {
            throw new IOException("Failed to close IcebergLakeCommitter.", e);
        }
    }

    @Nullable
    private Snapshot getCommittedLatestSnapshotOfLake(String commitUser) {
        icebergTable.refresh();

        // Find the latest snapshot committed by Fluss
        List<Snapshot> snapshots = (List<Snapshot>) icebergTable.snapshots();
        // snapshots() returns snapshots in chronological order (oldest to newest), Reverse to find
        // most recent snapshot committed by Fluss
        for (int i = snapshots.size() - 1; i >= 0; i--) {
            Snapshot snapshot = snapshots.get(i);
            Map<String, String> summary = snapshot.summary();
            if (summary != null && commitUser.equals(summary.get(COMMITTER_USER))) {
                return snapshot;
            }
        }
        return null;
    }
}
