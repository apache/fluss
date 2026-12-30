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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.Transactions;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;

/** Implementation of {@link LakeCommitter} for Iceberg. */
public class IcebergLakeCommitter implements LakeCommitter<IcebergWriteResult, IcebergCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergLakeCommitter.class);

    private static final String COMMITTER_USER = "commit-user";
    private static final String REGISTERED_TAG = "fluss-registered";

    private final Catalog icebergCatalog;
    private final Table icebergTable;
    private final boolean deletionVectors;

    /** Creates a committer for the Iceberg table mapped to the Fluss table. */
    public IcebergLakeCommitter(
            IcebergCatalogProvider icebergCatalogProvider, CommitterInitContext context)
            throws IOException {
        TableInfo tableInfo = context.tableInfo();
        this.deletionVectors =
                tableInfo
                        .getProperties()
                        .get(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED);

        TablePath tablePath = tableInfo.getLakeTablePath();
        this.icebergCatalog = icebergCatalogProvider.get();
        try {
            this.icebergTable = icebergCatalog.loadTable(toIceberg(tablePath));
        } catch (RuntimeException e) {
            if (icebergCatalog instanceof AutoCloseable) {
                IOUtils.closeQuietly((AutoCloseable) icebergCatalog, "iceberg-catalog-committer");
            }
            throw new IOException("Failed to get table " + tablePath + " in Iceberg.", e);
        }
    }

    @VisibleForTesting
    IcebergLakeCommitter(Catalog icebergCatalog, Table icebergTable, boolean deletionVectors) {
        this.icebergCatalog = icebergCatalog;
        this.icebergTable = icebergTable;
        this.deletionVectors = deletionVectors;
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
        if (deletionVectors && !hasPositionIndexDeltaManifest(context.snapshotProperties())) {
            throw new LakeCommitRejectedException(
                    "Missing position index delta manifest path for table " + icebergTable.name(),
                    null);
        }
        long snapshotId = commitSnapshot(committable, context);
        // Ordinary compaction is best effort. DV rewrites already landed with the row changes.
        if (!deletionVectors && !committable.rewriteDataFileResults().isEmpty()) {
            Long rewritten =
                    commitRewrite(
                            committable.rewriteDataFileResults(), context.snapshotProperties());
            if (rewritten != null) {
                snapshotId = rewritten;
            }
        }
        // TODO: When auto-expiry is enabled, expire snapshots after a successful DV commit
        // using the Iceberg table's retention properties.
        return LakeCommitResult.committedIsReadable(snapshotId);
    }

    private long commitSnapshot(IcebergCommittable committable, CommitContext context)
            throws IOException {
        long base = context.baseSnapshotId();
        Transaction transaction;
        try {
            transaction =
                    deletionVectors
                            ? newDeletionVectorTransaction(base)
                            : icebergTable.newTransaction();
            commitUpdate(
                    newSnapshotUpdate(transaction.table(), committable, base),
                    context.snapshotProperties());
        } catch (TableNoLongerTierableException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new LakeCommitRejectedException(
                    "Failed to prepare commit to " + icebergTable.name(), e);
        }

        try {
            transaction.commitTransaction();
            return transaction.table().currentSnapshot().snapshotId();
        } catch (RuntimeException e) {
            if (e instanceof CleanableFailure) {
                throw new LakeCommitRejectedException(
                        "Failed to commit to " + icebergTable.name(), e);
            }
            throw new IOException("Unknown commit outcome for " + icebergTable.name(), e);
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

    private Transaction newDeletionVectorTransaction(long baseSnapshotId) throws IOException {
        TableOperations ops = ((HasTableOperations) icebergTable).operations();
        TableMetadata start = ops.refresh();
        validateBaseSnapshot(start, baseSnapshotId);

        // Iceberg can replay updates on a newer snapshot even on the first attempt.
        // Pin the validated metadata so the catalog rejects any concurrent change.
        TableOperations transactionOps =
                new StaticTableOperations(start, ops.io()) {
                    private TableMetadata current = start;

                    @Override
                    public TableMetadata current() {
                        return current;
                    }

                    @Override
                    public TableOperations temp(TableMetadata metadata) {
                        return ops.temp(metadata);
                    }

                    @Override
                    public void commit(TableMetadata base, TableMetadata update) {
                        update = withRegisteredTag(update, update.currentSnapshot());
                        try {
                            ops.commit(base, update);
                        } catch (CommitFailedException e) {
                            // Iceberg cleans up a validation failure without retrying the commit.
                            throw new ValidationException(
                                    e, "Cannot retry a deletion vector commit");
                        }
                        current = update;
                    }
                };
        return Transactions.newTransaction(icebergTable.name(), transactionOps);
    }

    @Override
    public void protectSnapshot(long snapshotId) throws IOException {
        TableOperations ops = ((HasTableOperations) icebergTable).operations();
        TableMetadata metadata = ops.refresh();
        Snapshot snapshot = metadata.snapshot(snapshotId);
        if (snapshot == null) {
            throw new IOException("Missing Iceberg snapshot " + snapshotId);
        }
        TableMetadata update = withRegisteredTag(metadata, snapshot);
        if (update != metadata) {
            // Commit against the checked metadata so a concurrent commit cannot lose its tag.
            ops.commit(metadata, update);
        }
    }

    private static TableMetadata withRegisteredTag(TableMetadata metadata, Snapshot snapshot) {
        SnapshotRef existing = metadata.ref(REGISTERED_TAG);
        if (existing != null) {
            ValidationException.check(existing.isTag(), "%s is a branch", REGISTERED_TAG);
            // A delayed retry must not move the tag back to an older snapshot.
            Snapshot tagged = metadata.snapshot(existing.snapshotId());
            if (tagged.sequenceNumber() >= snapshot.sequenceNumber()) {
                return metadata;
            }
        }
        SnapshotRef tag =
                SnapshotRef.tagBuilder(snapshot.snapshotId()).maxRefAgeMs(Long.MAX_VALUE).build();
        return TableMetadata.buildFrom(metadata).setRef(REGISTERED_TAG, tag).build();
    }

    @Nullable
    @Override
    public CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long registeredSnapshotId)
            throws IOException {
        TableMetadata metadata = ((HasTableOperations) icebergTable).operations().refresh();
        Snapshot missing = findUnregisteredSnapshot(metadata, registeredSnapshotId);
        return missing == null
                ? null
                : new CommittedLakeSnapshot(missing.snapshotId(), missing.summary());
    }

    // Return the latest Fluss snapshot only if its parent chain reaches the registered snapshot.
    @Nullable
    private Snapshot findUnregisteredSnapshot(TableMetadata metadata, @Nullable Long base)
            throws IOException {
        // Iceberg uses a null parent ID at the start of the snapshot history.
        if (Objects.equals(base, EMPTY_LAKE)) {
            base = null;
        }
        Snapshot current = metadata.currentSnapshot();
        Long id = current == null ? null : current.snapshotId();
        Snapshot missing = null;
        while (!Objects.equals(id, base)) {
            Snapshot snapshot = id == null ? null : metadata.snapshot(id);
            if (deletionVectors) {
                validateDvSnapshot(snapshot, id, base, current);
            }
            if (snapshot == null) {
                Snapshot registered = base == null ? null : metadata.snapshot(base);
                if (missing != null && registered != null) {
                    // A rollback does not reset the table's last sequence number.
                    // After rolling back from registered S2 to S1 and committing S3,
                    // seq(S1) < seq(S2) < seq(S3), so only S3 needs recovery.
                    return missing.sequenceNumber() > registered.sequenceNumber() ? missing : null;
                }

                // In S1 (registered) -> R (manifest rewrite) -> S2 (unregistered),
                // recover S2 even if both R and S1 have expired.
                return id == null ? null : missing;
            }
            if (missing == null && isFlussSnapshot(snapshot)) {
                missing = snapshot;
            }
            id = snapshot.parentId();
        }
        return missing;
    }

    private void validateDvSnapshot(
            @Nullable Snapshot snapshot,
            @Nullable Long id,
            @Nullable Long base,
            @Nullable Snapshot current)
            throws IOException {
        if (snapshot == null) {
            String reason =
                    id == null
                            ? "rolled back past the registered snapshot"
                            : "missing ancestor " + id;
            throw stopped(base, current, reason);
        }
        if (isFlussSnapshot(snapshot)) {
            if (!hasPositionIndexDeltaManifest(snapshot.summary())) {
                throw new IOException(
                        "Missing position index delta manifest path for snapshot " + id);
            }
        } else if (DataOperations.REPLACE.equals(snapshot.operation())) {
            FileIO io = icebergTable.io();
            if (snapshot.addedDataFiles(io).iterator().hasNext()
                    && !snapshot.removedDataFiles(io).iterator().hasNext()) {
                throw stopped(base, current, "rewrite only added data files at snapshot " + id);
            }
        } else if (changesFiles(snapshot, icebergTable.io())) {
            throw stopped(base, current, "another engine changed rows at snapshot " + id);
        }
    }

    private void validateBaseSnapshot(TableMetadata metadata, long base) throws IOException {
        if (findUnregisteredSnapshot(metadata, base) != null) {
            throw new LakeBaseChangedException("Unregistered snapshot after " + base, null);
        }

        // The lineage check already rejected file changes outside of REPLACE snapshots.
        Snapshot current = metadata.currentSnapshot();
        if (current == null || current.snapshotId() == base) {
            return;
        }
        for (Snapshot snapshot :
                SnapshotUtil.ancestorsBetween(current.snapshotId(), base, metadata::snapshot)) {
            if (DataOperations.REPLACE.equals(snapshot.operation())
                    && changesFiles(snapshot, icebergTable.io())) {
                throw new LakeBaseChangedException("Files changed after snapshot " + base, null);
            }
        }
    }

    private static boolean changesFiles(Snapshot snapshot, FileIO io) {
        return snapshot.addedDataFiles(io).iterator().hasNext()
                || snapshot.removedDataFiles(io).iterator().hasNext()
                || snapshot.addedDeleteFiles(io).iterator().hasNext()
                || snapshot.removedDeleteFiles(io).iterator().hasNext();
    }

    private static boolean isFlussSnapshot(Snapshot snapshot) {
        Map<String, String> summary = snapshot.summary();
        return summary != null
                && FLUSS_LAKE_TIERING_COMMIT_USER.equals(summary.get(COMMITTER_USER));
    }

    private static boolean hasPositionIndexDeltaManifest(Map<String, String> properties) {
        String path = properties.get(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY);
        return path != null && !path.isEmpty();
    }

    private TableNoLongerTierableException stopped(
            @Nullable Long base, @Nullable Snapshot current, String reason) {
        long registered = base == null ? EMPTY_LAKE : base;
        // TODO: Pass the observed head separately in FailedTieringEvent so TieringSourceEnumerator
        // can recheck the table's lineage when getLatestSnapshotId changes.
        long head = current == null ? EMPTY_LAKE : current.snapshotId();
        return new TableNoLongerTierableException(
                String.format(
                        "Cannot tier %s from registered snapshot %d to current snapshot %d: %s",
                        icebergTable.name(), registered, head, reason),
                registered);
    }

    private Long commitRewrite(
            List<RewriteDataFileResult> rewriteDataFileResults,
            Map<String, String> snapshotProperties) {
        boolean commitAttempted = false;
        try {
            if (rewriteDataFileResults.stream()
                            .map(RewriteDataFileResult::snapshotId)
                            .distinct()
                            .count()
                    > 1) {
                throw new IllegalArgumentException(
                        "Rewrite data file results must have same snapshot id.");
            }
            long base = rewriteDataFileResults.get(0).snapshotId();
            Transaction transaction = icebergTable.newTransaction();
            RewriteFiles rewriteFiles = transaction.newRewrite().validateFromSnapshot(base);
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
}
