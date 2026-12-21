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
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.testutils.IcebergTestUtils;
import org.apache.fluss.utils.function.ThrowingRunnable;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DataFileSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests deletion vector commits and recovery through {@link IcebergLakeCommitter}. */
class IcebergLakeCommitterDvTest {

    private static final String REGISTERED_TAG = "fluss-registered";
    private static final TableIdentifier ID = TableIdentifier.of("db", "orders");
    private final InMemoryCatalog catalog = new InMemoryCatalog();
    private Table table;
    private IcebergLakeCommitter committer;

    @BeforeEach
    void setUp() {
        catalog.initialize("test", emptyMap());
        catalog.createNamespace(ID.namespace());
        table =
                catalog.createTable(
                        ID,
                        new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
        committer = new IcebergLakeCommitter(catalog, table, true, false);
    }

    @AfterEach
    void close() throws IOException {
        catalog.close();
    }

    @Test
    void testRecoveryOnlyFollowsCurrentBranch() throws IOException {
        assertThat(committer.getMissingLakeSnapshot(null)).isNull();
        long first = commit(EMPTY_LAKE, "first");
        assertThat(committer.getMissingLakeSnapshot(null).getLakeSnapshotId()).isEqualTo(first);
        long second = commit(first, "second");
        assertThatThrownBy(() -> commit(first, "stale"))
                .isInstanceOf(LakeBaseChangedException.class);
        CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(first);
        assertThat(missing.getLakeSnapshotId()).isEqualTo(second);
        assertThat(missing.getSnapshotProperties())
                .containsEntry("fluss-position-index-manifest", "second");

        table.manageSnapshots().rollbackTo(first).commit();
        assertThat(committer.getMissingLakeSnapshot(first)).isNull();
        assertStopped(second);
        long third = commit(first, "third");
        assertThat(committer.getMissingLakeSnapshot(first).getLakeSnapshotId()).isEqualTo(third);
    }

    @Test
    void testForeignChangeStopsUntilRollback() throws IOException {
        long first = commit(EMPTY_LAKE, "first");
        table.newAppend().appendFile(file("external")).commit();
        long foreign = head();
        assertStopped(first);
        table.newRewrite().deleteFile(file("external")).addFile(file("rewritten")).commit();
        assertStopped(first);
        table.manageSnapshots().rollbackTo(first).commit();
        assertThat(committer.getMissingLakeSnapshot(first)).isNull();
        assertThat(commit(first, "resumed")).isNotEqualTo(foreign);
    }

    @Test
    void testExpiredIntermediateSnapshotStopsRecovery() throws IOException {
        long first = commit(EMPTY_LAKE, "first");
        long second = commit(first, "second");
        commit(second, "third");
        table.manageSnapshots().removeTag(REGISTERED_TAG).commit();
        table.expireSnapshots().expireSnapshotId(second).commit();
        assertThat(table.snapshot(first)).isNotNull();
        assertStopped(first);
    }

    @Test
    void testRewriteNeedsReplanningButDoesNotStopTiering() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        table.newRewrite().deleteFile(file("base")).addFile(file("compacted")).commit();
        assertThat(committer.getMissingLakeSnapshot(base)).isNull();
        assertThatThrownBy(() -> commit(base, "stale"))
                .isInstanceOf(LakeBaseChangedException.class);
    }

    @Test
    void testRewriteAndNewRowsShareOneSnapshot() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        RewriteDataFileResult rewrite =
                new RewriteDataFileResult(
                        base,
                        DataFileSet.of(singletonList(file("base"))),
                        DataFileSet.of(singletonList(file("compacted"))));
        IcebergCommittable files =
                IcebergCommittable.builder()
                        .addRewriteDataFileResult(rewrite)
                        .addDataFile(file("new"))
                        .build();
        long committed = committer.commit(files, context(base, "round")).getCommittedSnapshotId();
        table.refresh();
        Snapshot snapshot = table.currentSnapshot();
        assertThat(snapshot.parentId()).isEqualTo(base);
        assertThat(snapshot.addedDataFiles(table.io()))
                .extracting(DataFile::location)
                .containsExactlyInAnyOrder("/compacted.parquet", "/new.parquet");
        assertThat(snapshot.removedDataFiles(table.io()))
                .extracting(DataFile::location)
                .containsExactly("/base.parquet");
        assertThatThrownBy(() -> committer.commit(files, context(committed, "stale rewrite")))
                .isInstanceOf(LakeBaseChangedException.class);
    }

    @Test
    void testManifestRewriteKeepsPositions() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        table.rewriteManifests().clusterBy(data -> 0).commit();
        long rewritten = head();
        assertThat(rewritten).isNotEqualTo(base);
        long next = commit(base, "next");
        assertThat(table.snapshot(next).parentId()).isEqualTo(rewritten);
        assertThat(committer.getMissingLakeSnapshot(base).getLakeSnapshotId()).isEqualTo(next);
    }

    @Test
    void testCommitAndRecoveryRequireManifest() {
        CommitContext noManifest = new CommitContext(emptyMap(), emptyMap());
        assertThatThrownBy(() -> committer.commit(files("first"), noManifest))
                .isInstanceOf(LakeCommitRejectedException.class);
        assertThat(table.currentSnapshot()).isNull();
        table.newAppend().set("commit-user", FLUSS_LAKE_TIERING_COMMIT_USER).commit();
        assertThatThrownBy(() -> committer.getMissingLakeSnapshot(null))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Missing recovery manifest");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testConcurrentRoundCannotRebase(boolean firstRound) throws IOException {
        long base = firstRound ? EMPTY_LAKE : commit(EMPTY_LAKE, "base");
        IcebergLakeCommitter loser = withConcurrentCommit(true, () -> commit(base, "winner"));
        assertThatThrownBy(() -> loser.commit(files("loser"), context(base, "loser")))
                .isInstanceOf(LakeBaseChangedException.class);
        table.refresh();
        assertThat(table.snapshots()).hasSize(firstRound ? 1 : 2);
        assertThat(committer.getMissingLakeSnapshot(base).getSnapshotProperties())
                .containsEntry(FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY, "winner");
    }

    @Test
    void testConcurrentAppendCanRetryWithoutDeletionVectors() throws IOException {
        table.newAppend().appendFile(file("base")).commit();
        long base = head();
        IcebergLakeCommitter ordinary =
                withConcurrentCommit(
                        false, () -> table.newAppend().appendFile(file("external")).commit());
        CommitContext context = new CommitContext(emptyMap(), emptyMap(), base);
        long committed = ordinary.commit(files("ours"), context).getCommittedSnapshotId();
        table.refresh();
        assertThat(head()).isEqualTo(committed);
        assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.APPEND);
        Snapshot parent = table.snapshot(table.currentSnapshot().parentId());
        assertThat(parent.addedDataFiles(table.io()))
                .extracting(DataFile::location)
                .containsExactly("/external.parquet");
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(base);
    }

    @Test
    void testRejectedCommitCleansUpNewManifests() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        InMemoryFileIO io = (InMemoryFileIO) table.io();
        List<String> rejectedFiles = new ArrayList<>();
        IcebergLakeCommitter rejected =
                interceptCommit(
                        true,
                        (pending, original) -> {
                            rejectedFiles.add(pending.manifestListLocation());
                            for (ManifestFile manifest : pending.allManifests(io)) {
                                if (manifest.snapshotId() == pending.snapshotId()) {
                                    rejectedFiles.add(manifest.path());
                                }
                            }
                            throw new ValidationException("rejected");
                        });
        assertThatThrownBy(() -> rejected.commit(files("refused"), context(base, "refused")))
                .isExactlyInstanceOf(LakeCommitRejectedException.class);
        assertThat(rejectedFiles).hasSizeGreaterThan(1).noneMatch(io::fileExists);
        table.refresh();
        assertThat(head()).isEqualTo(base);
        assertThat(table.refs()).doesNotContainKey(REGISTERED_TAG);
        assertThat(table.currentSnapshot().addedDataFiles(io))
                .extracting(DataFile::location)
                .containsExactly("/base.parquet");
    }

    @Test
    void testLostCommitResponseKeepsSnapshotRecoverable() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        IcebergLakeCommitter unknown =
                interceptCommit(
                        true,
                        (pending, original) -> {
                            original.run();
                            throw new CommitStateUnknownException(new IOException("lost response"));
                        });
        assertThatThrownBy(() -> unknown.commit(files("lost"), context(base, "lost")))
                .isExactlyInstanceOf(IOException.class)
                .hasCauseInstanceOf(CommitStateUnknownException.class);
        table.refresh();
        assertThat(table.currentSnapshot().addedDataFiles(table.io()))
                .extracting(DataFile::location)
                .containsExactly("/lost.parquet");
        assertThat(committer.getMissingLakeSnapshot(base).getSnapshotProperties())
                .containsEntry(FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY, "lost");
        assertThat(table.refs().get(REGISTERED_TAG).snapshotId()).isEqualTo(base);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testExpireByTablePropertiesAndProtectRegisteredSnapshot(boolean autoExpire)
            throws IOException {
        table.updateProperties()
                .set(TableProperties.MAX_SNAPSHOT_AGE_MS, "0")
                .set(TableProperties.MAX_REF_AGE_MS, "0")
                .commit();
        committer = new IcebergLakeCommitter(catalog, table, true, autoExpire);
        long first = commit(EMPTY_LAKE, "first");
        assertThat(table.refs()).doesNotContainKey(REGISTERED_TAG);
        long second = commit(first, "second");
        assertThat(table.refs().get(REGISTERED_TAG).snapshotId()).isEqualTo(first);
        waitUntil(
                () -> System.currentTimeMillis() > table.snapshot(second).timestampMillis(),
                Duration.ofSeconds(5),
                "The registered snapshot must be old enough for expiry");
        long third = commit(second, "third");
        assertThat(table.snapshots()).hasSize(autoExpire ? 2 : 3);
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(second);
        assertThat(table.refs().get(REGISTERED_TAG).maxRefAgeMs()).isEqualTo(Long.MAX_VALUE);
        assertThat(committer.getMissingLakeSnapshot(second).getLakeSnapshotId()).isEqualTo(third);
    }

    @Test
    void testExpiryFailureDoesNotRejectCommittedRound() throws IOException {
        table.updateProperties().set(TableProperties.GC_ENABLED, "false").commit();
        committer = new IcebergLakeCommitter(catalog, table, true, true);
        long committed = commit(EMPTY_LAKE, "first");
        assertThat(committer.getMissingLakeSnapshot(null).getLakeSnapshotId()).isEqualTo(committed);
    }

    private void assertStopped(long registered) {
        long current = head();
        assertThatExceptionOfType(TableNoLongerTierableException.class)
                .isThrownBy(() -> committer.getMissingLakeSnapshot(registered))
                .withMessageContaining(String.valueOf(registered))
                .withMessageContaining(String.valueOf(current))
                .satisfies(failure -> assertThat(failure.lakeSnapshotId()).isEqualTo(current));
        assertThatThrownBy(() -> commit(registered, "unsafe"))
                .isInstanceOf(TableNoLongerTierableException.class);
    }

    private long head() {
        return table.currentSnapshot() == null ? EMPTY_LAKE : table.currentSnapshot().snapshotId();
    }

    private long commit(long base, String name) throws IOException {
        long id = committer.commit(files(name), context(base, name)).getCommittedSnapshotId();
        table.refresh();
        assertThat(head()).isEqualTo(id);
        return id;
    }

    private static CommitContext context(long base, String name) {
        return new CommitContext(
                singletonMap(FLUSS_LAKE_SNAP_DV_MANIFEST_PROPERTY, name), emptyMap(), base);
    }

    private static IcebergCommittable files(String name) {
        return IcebergCommittable.builder().addDataFile(file(name)).build();
    }

    private static DataFile file(String name) {
        return DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/" + name + ".parquet")
                .withFileSizeInBytes(100L)
                .withRecordCount(1L)
                .build();
    }

    // Run the competing writer after validation, just before the first catalog commit.
    private IcebergLakeCommitter withConcurrentCommit(
            boolean deletionVectors, ThrowingRunnable<IOException> write) {
        long base = head();
        return interceptCommit(
                deletionVectors,
                (pending, original) -> {
                    if (head() == base) {
                        ThrowingRunnable.unchecked(write).run();
                    }
                    original.run();
                });
    }

    private IcebergLakeCommitter interceptCommit(
            boolean deletionVectors, BiConsumer<Snapshot, Runnable> interceptor) {
        Table writer = IcebergTestUtils.interceptCommit(catalog.loadTable(ID), interceptor);
        return new IcebergLakeCommitter(catalog, writer, deletionVectors, false);
    }
}
