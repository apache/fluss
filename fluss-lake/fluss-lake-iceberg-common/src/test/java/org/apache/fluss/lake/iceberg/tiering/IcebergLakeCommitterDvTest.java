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
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DataFileSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;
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
        committer = new IcebergLakeCommitter(catalog, table, true);
    }

    @AfterEach
    void close() throws IOException {
        catalog.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOrdinaryRecoveryAfterRollback(boolean expireParent) throws IOException {
        committer = new IcebergLakeCommitter(catalog, table, false);
        long parent = commit(EMPTY_LAKE, "parent");
        long first = commit(parent, "first");
        long second = commit(first, "second");
        table.manageSnapshots().rollbackTo(first).commit();
        if (expireParent) {
            table.expireSnapshots().expireSnapshotId(parent).commit();
        }
        table.newAppend().appendFile(file("external")).commit();

        assertThat(committer.getMissingLakeSnapshot(null))
                .extracting(CommittedLakeSnapshot::getLakeSnapshotId)
                .isEqualTo(first);
        assertThat(committer.getMissingLakeSnapshot(first)).isNull();
        assertThat(committer.getMissingLakeSnapshot(second)).isNull();

        commit(second, "third");
        assertRecovered(second, "third");
    }

    @Test
    void testRecoveryOnlyFollowsCurrentBranch() throws IOException {
        assertThat(committer.getMissingLakeSnapshot(null)).isNull();
        long first = commit(EMPTY_LAKE, "first");
        assertRecovered(null, "first");
        long second = commit(first, "second");
        assertThatThrownBy(() -> commit(first, "stale"))
                .isInstanceOf(LakeBaseChangedException.class);
        assertRecovered(first, "second");
        assertThat(committer.getMissingLakeSnapshot(second)).isNull();

        table.manageSnapshots().rollbackTo(first).commit();
        assertThat(committer.getMissingLakeSnapshot(first)).isNull();
        assertStopped(second);
        commit(first, "third");
        assertRecovered(first, "third");
    }

    @Test
    void testExternalDeleteStopsTieringOnlyWhenFilesChange() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        table.newDelete().deleteFromRowFilter(Expressions.alwaysFalse()).commit();
        assertThat(head()).isNotEqualTo(base);
        assertThat(committer.getMissingLakeSnapshot(base)).isNull();
        long next = commit(base, "next");

        table.newDelete().deleteFile(file("base")).commit();
        assertStopped(next);
    }

    @Test
    void testForeignChangeStopsUntilRollback() throws IOException {
        long first = commit(EMPTY_LAKE, "first");
        table.newAppend().appendFile(file("external")).commit();
        assertStopped(first);
        table.newRewrite().deleteFile(file("external")).addFile(file("rewritten")).commit();
        assertStopped(first);
        table.manageSnapshots().rollbackTo(first).commit();
        assertThat(committer.getMissingLakeSnapshot(first)).isNull();
        long resumed = commit(first, "resumed");
        assertThat(table.snapshot(resumed).parentId()).isEqualTo(first);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRecoveryWithExpiredIntermediateSnapshot(boolean deletionVectors) throws IOException {
        committer = new IcebergLakeCommitter(catalog, table, deletionVectors);
        long base = commit(EMPTY_LAKE, "base");
        table.rewriteManifests().clusterBy(data -> 0).commit();
        long intermediate = head();
        commit(base, "next");
        table.expireSnapshots().expireSnapshotId(intermediate).commit();
        assertThat(table.snapshot(base)).isNotNull();
        if (deletionVectors) {
            assertStopped(base);
        } else {
            assertRecovered(base, "next");
            table.expireSnapshots().expireSnapshotId(base).commit();
            assertRecovered(base, "next");
        }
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
        assertRecovered(base, "next");
    }

    @Test
    void testCommitAndRecoveryRequirePositionIndexDeltaManifest() {
        CommitContext noManifest = new CommitContext(emptyMap(), emptyMap());
        assertThatThrownBy(() -> committer.commit(files("first"), noManifest))
                .isInstanceOf(LakeCommitRejectedException.class)
                .hasMessage("Missing position index delta manifest path for table " + table.name());
        assertThat(table.currentSnapshot()).isNull();
        table.newAppend().set("commit-user", FLUSS_LAKE_TIERING_COMMIT_USER).commit();
        assertThatThrownBy(() -> committer.getMissingLakeSnapshot(null))
                .isInstanceOf(IOException.class)
                .hasMessage("Missing position index delta manifest path for snapshot " + head());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testConcurrentRoundCannotRebase(boolean firstRound) throws IOException {
        long base = firstRound ? EMPTY_LAKE : commit(EMPTY_LAKE, "base");
        IcebergLakeCommitter loser = withConcurrentCommit(true, () -> commit(base, "winner"));
        assertThatThrownBy(() -> loser.commit(files("loser"), context(base, "loser")))
                .isExactlyInstanceOf(LakeCommitRejectedException.class)
                .hasRootCauseInstanceOf(CommitFailedException.class);
        table.refresh();
        assertThat(table.snapshots()).hasSize(firstRound ? 1 : 2);
        assertRecovered(base, "winner");
    }

    @Test
    void testFailedDvCommitIsNotRetried() {
        AtomicInteger attempts = new AtomicInteger();
        committer =
                interceptCommit(
                        true,
                        (pending, original) -> {
                            attempts.incrementAndGet();
                            throw new CommitFailedException("Failed to acquire lock");
                        });
        assertThatThrownBy(() -> commit(EMPTY_LAKE, "first"))
                .isExactlyInstanceOf(LakeCommitRejectedException.class)
                .hasRootCauseInstanceOf(CommitFailedException.class);
        assertThat(attempts).hasValue(1);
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
        assertThat(table.refs()).doesNotContainKey(REGISTERED_TAG);
    }

    @Test
    void testRejectedCommitCleansUpNewManifests() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        InMemoryFileIO io = (InMemoryFileIO) table.io();
        Set<String> baseFiles = manifestPaths(table.currentSnapshot());
        Set<String> rejectedFiles = new HashSet<>();
        committer =
                interceptCommit(
                        true,
                        (pending, original) -> {
                            rejectedFiles.addAll(manifestPaths(pending));
                            rejectedFiles.removeAll(baseFiles);
                            throw new ValidationException("rejected");
                        });
        assertThatThrownBy(() -> commit(base, "refused"))
                .isExactlyInstanceOf(LakeCommitRejectedException.class);
        assertThat(rejectedFiles).hasSizeGreaterThan(1).noneMatch(io::fileExists);
        assertThat(baseFiles).allMatch(io::fileExists);
        table.refresh();
        assertThat(head()).isEqualTo(base);
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(base);
    }

    @Test
    void testLostCommitResponseKeepsSnapshotRecoverable() throws IOException {
        long base = commit(EMPTY_LAKE, "base");
        committer =
                interceptCommit(
                        true,
                        (pending, original) -> {
                            original.run();
                            throw new CommitStateUnknownException(new IOException("lost response"));
                        });
        assertThatThrownBy(() -> commit(base, "lost"))
                .isExactlyInstanceOf(IOException.class)
                .hasCauseInstanceOf(CommitStateUnknownException.class);
        table.refresh();
        assertThat(table.currentSnapshot().addedDataFiles(table.io()))
                .extracting(DataFile::location)
                .containsExactly("/lost.parquet");
        assertRecovered(base, "lost");
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(head());
    }

    @Test
    void testTagProtectsLatestFlussSnapshotFromExpiry() throws IOException {
        long first = commit(EMPTY_LAKE, "first");
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(first);
        long second = commit(first, "second");

        // Move the Iceberg head so only the tag protects the latest Fluss snapshot.
        table.rewriteManifests().clusterBy(data -> 0).commit();
        assertThat(head()).isNotEqualTo(second);
        table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).commit();
        assertThat(table.snapshot(first)).isNull();
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(second);
        assertThat(table.refs().get(REGISTERED_TAG).maxRefAgeMs()).isEqualTo(Long.MAX_VALUE);
        assertThat(committer.getMissingLakeSnapshot(first).getLakeSnapshotId()).isEqualTo(second);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testProtectSnapshotAcrossRetries(boolean deletionVectors) throws IOException {
        IcebergLakeCommitter protector = new IcebergLakeCommitter(catalog, table, deletionVectors);
        long base = commit(EMPTY_LAKE, "base");
        table.rewriteManifests().clusterBy(data -> 0).commit();
        long intermediate = head();
        table.newRewrite().deleteFile(file("base")).addFile(file("first")).commit();
        long first = head();
        assertThat(committer.getMissingLakeSnapshot(first)).isNull();
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(base);

        // A second rewrite can advance the head before we protect the first.
        table.newRewrite().deleteFile(file("first")).addFile(file("second")).commit();
        long second = head();
        table.expireSnapshots().expireSnapshotId(intermediate).commit();
        protector.protectSnapshot(first);
        table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).commit();
        assertThat(table.snapshot(first)).isNotNull();
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(first);
        assertThat(head()).isEqualTo(second);

        // A Fluss commit wins the race to update the tag for the second rewrite.
        IcebergLakeCommitter stale =
                withConcurrentCommit(deletionVectors, () -> commit(second, "winner"));
        assertThatThrownBy(() -> stale.protectSnapshot(second))
                .isInstanceOf(CommitFailedException.class);
        assertRecovered(second, "winner");
        long winner = head();

        // Retrying before or after expiry must leave the winner protected.
        protector.protectSnapshot(second);
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(winner);
        table.expireSnapshots().expireSnapshotId(second).commit();
        assertThatThrownBy(() -> protector.protectSnapshot(second))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(String.valueOf(second));
        assertThat(table.snapshot(REGISTERED_TAG).snapshotId()).isEqualTo(winner);
    }

    private Set<String> manifestPaths(Snapshot snapshot) {
        Set<String> paths = new HashSet<>();
        paths.add(snapshot.manifestListLocation());
        snapshot.allManifests(table.io()).forEach(manifest -> paths.add(manifest.path()));
        return paths;
    }

    private void assertRecovered(@Nullable Long registered, String manifest) throws IOException {
        CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(registered);
        assertThat(missing).isNotNull();
        assertThat(missing.getLakeSnapshotId()).isEqualTo(head());
        assertThat(missing.getSnapshotProperties())
                .containsEntry("fluss-position-index-delta-manifest", manifest);
    }

    private void assertStopped(long registered) {
        long current = head();
        assertThatExceptionOfType(TableNoLongerTierableException.class)
                .isThrownBy(() -> committer.getMissingLakeSnapshot(registered))
                .withMessageContaining(String.valueOf(registered))
                .withMessageContaining(String.valueOf(current))
                .satisfies(failure -> assertThat(failure.lakeSnapshotId()).isEqualTo(registered));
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
                singletonMap(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY, name),
                emptyMap(),
                base);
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
        return new IcebergLakeCommitter(catalog, writer, deletionVectors);
    }
}
