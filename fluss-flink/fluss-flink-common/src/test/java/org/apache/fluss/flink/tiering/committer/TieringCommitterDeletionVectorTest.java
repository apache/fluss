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

package org.apache.fluss.flink.tiering.committer;

import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.FlussTableLakeSnapshotCommitter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringCommitResult;
import org.apache.fluss.client.tiering.TieringCommitter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory.TestingLakeCommitter;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.writer.StagedBucketProvider;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.utils.FlussPaths;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the DV committer against a real coordinator and position index store. */
class TieringCommitterDeletionVectorTest extends FlinkTestBase {
    private final Configuration conf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
    private final TestingSnapshotCommitter snapshots = new TestingSnapshotCommitter(conf);
    private final DvLakeCommitter lake = new DvLakeCommitter();
    private final TestingLakeTieringFactory factory = new TestingLakeTieringFactory(lake);
    private final TieringCommitter<TestingWriteResult, TestingCommittable> committer =
            new TieringCommitter<>(admin, conf, new Configuration(), factory, snapshots);

    private long tableId;
    private TableBucket bucket;
    private Replica idleLeader;
    private FsPath lakeTableSnapshotDir;
    private PositionIndexStore store;

    @BeforeEach
    void createDeletionVectorTable() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DEFAULT_PK_TABLE_SCHEMA)
                        .distributedBy(2, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                                KvValueLayout.TAGGED.version())
                        .build()
                        .withReplicationFactor(1);
        tableId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTable(
                                defaultTablePath,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                descriptor,
                                TableAssignment.builder()
                                        .add(0, BucketAssignment.of(0))
                                        .add(1, BucketAssignment.of(1))
                                        .build(),
                                false);
        bucket = new TableBucket(tableId, 0);
        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
        idleLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(tableId, 1));
        lakeTableSnapshotDir =
                FlussPaths.remoteLakeTableSnapshotDir(
                        FLUSS_CLUSTER_EXTENSION.getMetadataManager().getTable(defaultTablePath),
                        conf);
        store = new FlussPositionIndexStore(lakeTableSnapshotDir);
        snapshots.open();
    }

    @AfterEach
    void closeSnapshots() throws Exception {
        snapshots.close();
    }

    @Test
    void testCommitWithDeletionVectors() throws Exception {
        commitBucket(EMPTY_LAKE, 1);
        assertThat(maxFileId()).isZero();

        commitBucket(1, 2);
        assertThat(maxFileId()).isOne();
        assertThat(latestSnapshot().getSnapshotId()).isEqualTo(2);
        assertThat(readableOffsets()).containsEntry(bucket, 2L);
        assertIdleLeaderNotified(2);

        // Only the other bucket advances in snapshot 3. Fluss retains both offsets.
        TableBucket otherBucket = new TableBucket(tableId, 1);
        TableBucketWriteResult<TestingWriteResult> progress =
                new TableBucketWriteResult<>(
                        defaultTablePath, otherBucket, null, null, 4, -1, 1, null, 2L);
        assertThat(commit(progress).hasProcessedLakeFileChanges()).isFalse();
        assertThat(lake.context.tieredLogEndOffsets())
                .isEqualTo(Collections.singletonMap(otherBucket, 4L));
        Map<TableBucket, Long> tiered = latestSnapshot().getTableBucketsOffset();
        assertThat(tiered).containsEntry(bucket, 2L).containsEntry(otherBucket, 4L);
        assertThat(readableOffsets()).isEqualTo(tiered);
    }

    @Test
    void testFileRewriteKeepsOffsets() throws Exception {
        commitBucket(EMPTY_LAKE, 7);
        long originalFileId = maxFileId();
        Map<TableBucket, Long> offsets = latestSnapshot().getTableBucketsOffset();

        registerRewrite();

        assertThat(lake.latest).isNull();
        LakeSnapshot after = latestSnapshot();
        assertThat(after.getSnapshotId()).isEqualTo(10);
        assertThat(lake.protectedSnapshotId).isEqualTo(10L);
        assertThat(after.getTableBucketsOffset()).isEqualTo(offsets);
        assertThat(readableOffsets()).isEqualTo(offsets);
        assertIdleLeaderNotified(10);

        // The next write must use the registered manifest even though the rewrite has none.
        commitBucket(10, 8);
        assertThat(maxFileId()).isEqualTo(originalFileId + 2);
    }

    @Test
    void testRetryFailedRewriteRegistration() throws Exception {
        commitBucket(EMPTY_LAKE, 7);
        String originalManifest = committedManifest();
        snapshots.failNextRegistration = true;
        assertThatThrownBy(this::registerRewrite).hasMessageContaining("Failed to register");
        assertThat(latestSnapshot().getSnapshotId()).isOne();
        assertThat(lake.protectedSnapshotId).isEqualTo(10L);

        registerRewrite();
        assertThat(latestSnapshot().getSnapshotId()).isEqualTo(10);
        assertThat(admin.getPositionIndexDeltaManifestPath(tableId, 1).get())
                .isEqualTo(originalManifest);
        assertThat(admin.listPositionIndexDeltaManifestPaths(tableId).get())
                .containsExactly(
                        originalManifest,
                        admin.getPositionIndexDeltaManifestPath(tableId, 10).get());
        assertThatThrownBy(() -> admin.getPositionIndexDeltaManifestPath(tableId, 2).get())
                .cause()
                .isInstanceOf(LakeTableSnapshotNotExistException.class);
    }

    @Test
    void testLostRewriteRegistrationResponse() throws Exception {
        commitBucket(EMPTY_LAKE, 7);
        snapshots.loseNextRegistrationResponse = true;
        assertThatThrownBy(this::registerRewrite)
                .hasMessageContaining("Lost registration response");

        // Registration succeeded, so the next round can write against the rewrite.
        commitBucket(10, 8);
        assertThat(maxFileId()).isEqualTo(2);
    }

    @Test
    void testRejectedCommitDeletesFiles() throws Exception {
        lake.setCommitFailure(new LakeCommitRejectedException("rejected", null));
        assertThatThrownBy(() -> commitBucket(EMPTY_LAKE, 1))
                .isInstanceOf(LakeCommitRejectedException.class);
        assertThat(lake.getAbortedCommittables()).hasSize(1);
        assertCommitFilesExist(false);
    }

    @Test
    void testCommitDeletesFilesWhenTableIsNoLongerTierable() throws Exception {
        lake.tieringFailure = new TableNoLongerTierableException("Another engine changed rows");
        assertThatThrownBy(() -> commitBucket(EMPTY_LAKE, 1)).isSameAs(lake.tieringFailure);
        assertThat(lake.getAbortedCommittables()).hasSize(1);
        assertCommitFilesExist(false);
    }

    @Test
    void testRecoverAfterLostCommitResponse() throws Exception {
        lake.loseNextResponse = true;
        assertThatThrownBy(() -> commitBucket(EMPTY_LAKE, 1))
                .isInstanceOf(IOException.class)
                .hasMessage("Lost commit response");
        verifySnapshotRecovery();
    }

    @Test
    void testRecoverAfterFailedSnapshotRegistration() throws Exception {
        snapshots.failNextRegistration = true;
        assertThatThrownBy(() -> commitBucket(EMPTY_LAKE, 1))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to register lake snapshot");
        verifySnapshotRecovery();
    }

    private void verifySnapshotRecovery() throws Exception {
        assertThat(lake.latest.getLakeSnapshotId()).isOne();
        assertThatThrownBy(this::latestSnapshot)
                .cause()
                .isInstanceOf(LakeTableSnapshotNotExistException.class);
        assertThat(lake.getAbortedCommittables()).isEmpty();
        assertCommitFilesExist(true);
        assertThat(maxFileId()).isZero();

        // Register snapshot 1 and discard the files staged by the retry.
        assertThatThrownBy(() -> commitBucket(EMPTY_LAKE, 2))
                .hasMessageContaining("previousSnapshotId=null, recoveredSnapshotId=1");
        assertThat(lake.latest.getLakeSnapshotId()).isOne();
        assertThat(lake.getAbortedCommittables()).hasSize(1);
        assertThat(latestSnapshot().getSnapshotId()).isOne();
        assertThat(readableOffsets()).containsEntry(bucket, 1L);

        commitBucket(1, 2);
        assertThat(maxFileId()).isOne();
        assertThat(latestSnapshot().getSnapshotId()).isEqualTo(2);
        assertIdleLeaderNotified(2);
    }

    @Test
    void testRecoverMissingSnapshotOnSplitFailure() throws Exception {
        commitBucket(EMPTY_LAKE, 10);
        lake.loseNextResponse = true;
        assertThatThrownBy(() -> commitBucket(1, 20)).hasMessage("Lost commit response");
        assertThat(latestSnapshot().getSnapshotId()).isOne();

        // The retry still reads snapshot 1, which has already expired in the lake.
        TableBucketWriteResult<TestingWriteResult> failed =
                new TableBucketWriteResult<>(
                        defaultTablePath, bucket, null, null, -1, -1, 1, "expired base", 1L);
        assertThatThrownBy(() -> commit(failed))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expired base");

        assertThat(latestSnapshot().getSnapshotId()).isEqualTo(2);
        assertThat(readableOffsets()).containsEntry(bucket, 20L);
        assertThat(lake.latest.getLakeSnapshotId()).isEqualTo(2);
        assertCommitFilesExist(true);
    }

    @ParameterizedTest
    @ValueSource(longs = {12L, 30L})
    void testRejectStaleOffsetOnlyResult(long endOffset) throws Exception {
        commitBucket(EMPTY_LAKE, 10);
        TableBucketWriteResult<TestingWriteResult> delayed =
                new TableBucketWriteResult<>(
                        defaultTablePath, bucket, null, null, endOffset, -1, 1, null, 1L);

        // Another service registers snapshot 2 before this result reaches the committer.
        commitBucket(1, 20);
        assertThatThrownBy(() -> commit(delayed))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("planned on snapshot 1");
        assertThat(lake.latest.getLakeSnapshotId()).isEqualTo(2);
        assertThat(readableOffsets()).containsEntry(bucket, 20L);
    }

    @Test
    void testRejectStaleFileChangeWithoutLogProgress() throws Exception {
        commitBucket(EMPTY_LAKE, 7);
        // An empty rewrite has neither a log offset nor a staged delta to catch a stale base.
        TableBucketWriteResult<TestingWriteResult> delayed =
                new TableBucketWriteResult<>(
                        defaultTablePath, bucket, null, null, -1, -1, 1, null, 1L, 9L, null);
        registerRewrite();

        assertThatThrownBy(() -> commit(delayed))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("planned on snapshot 1");
        assertThat(latestSnapshot().getSnapshotId()).isEqualTo(10);
    }

    @Test
    void testRejectStalePositionIndexDelta() throws Exception {
        commitBucket(EMPTY_LAKE, 1);
        commitBucket(1, 2);

        // The split's base is current, but its staged delta belongs to an older snapshot.
        try (StagedBucketWriter writer = store.stageBucket(bucket, 1)) {
            DvWriteResult result = new DvWriteResult(writer.finish());
            TableBucketWriteResult<TestingWriteResult> stale =
                    new TableBucketWriteResult<>(
                            defaultTablePath, bucket, null, result, 3, 0, 1, null, 2L);
            assertThatThrownBy(() -> commit(stale)).hasMessageContaining("staged on snapshot 1");
        }
        assertThat(lake.latest.getLakeSnapshotId()).isEqualTo(2);
    }

    @Test
    void testMissingPositionIndexManifest() throws Exception {
        snapshots.failNextRegistration = true;
        assertThatThrownBy(() -> commitBucket(EMPTY_LAKE, 1))
                .hasMessageContaining("Failed to register");
        lake.latest
                .getSnapshotProperties()
                .remove(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY);
        assertThatThrownBy(() -> commitBucket(1, 2))
                .hasMessageContaining("Missing position index manifest for snapshot 1");
        assertThat(lake.latest.getLakeSnapshotId()).isOne();
    }

    @Test
    void testSplitFailureDeletesStagedPositionIndexDeltas() throws Exception {
        StagedBucketDelta staged;
        try (StagedBucketWriter writer = store.stageBucket(bucket, EMPTY_LAKE)) {
            writer.delete(new byte[] {1});
            staged = writer.finish();
        }
        FsPath stageDir = new FsPath(lakeTableSnapshotDir, "rowPos/staging/" + staged.getStageId());
        assertThat(stageDir.getFileSystem().exists(stageDir)).isTrue();
        TableBucketWriteResult<TestingWriteResult> success =
                new TableBucketWriteResult<>(
                        defaultTablePath,
                        bucket,
                        null,
                        new DvWriteResult(staged),
                        1,
                        0,
                        2,
                        null,
                        EMPTY_LAKE);
        TableBucket failedBucket = new TableBucket(tableId, 1);
        TableBucketWriteResult<TestingWriteResult> failed =
                new TableBucketWriteResult<>(
                        defaultTablePath,
                        failedBucket,
                        null,
                        null,
                        -1,
                        -1,
                        2,
                        "split failed",
                        EMPTY_LAKE);

        assertThatThrownBy(() -> commit(success, failed))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("split failed");
        assertThat(lake.context).isNull();
        assertThat(lake.getAbortedCommittables()).hasSize(1);
        assertThat(stageDir.getFileSystem().exists(stageDir)).isFalse();
    }

    private void commitBucket(long baseSnapshotId, long endOffset) throws Exception {
        try (StagedBucketWriter writer = store.stageBucket(bucket, baseSnapshotId)) {
            writer.addFile(0, "file-" + endOffset);
            DvWriteResult result = new DvWriteResult(writer.finish());
            TableBucketWriteResult<TestingWriteResult> writeResult =
                    new TableBucketWriteResult<>(
                            defaultTablePath,
                            bucket,
                            null,
                            result,
                            endOffset,
                            0,
                            1,
                            null,
                            baseSnapshotId);
            commit(writeResult);
        }
    }

    private void registerRewrite() throws Exception {
        // Snapshot 10 was created by another engine and carries no Fluss properties.
        lake.latest = null;
        try (StagedBucketWriter writer = store.stageBucket(bucket, 1)) {
            writer.removeFile("file-7");
            writer.addFile(0, "replacement");
            StagedBucketDelta delta = writer.finish();
            TableBucketWriteResult<TestingWriteResult> rewrite =
                    new TableBucketWriteResult<>(
                            defaultTablePath, bucket, null, null, -1, -1, 1, null, 1, 10L, delta);
            TieringCommitResult<TestingCommittable> result = commit(rewrite);
            assertThat(result.hasProcessedLakeFileChanges()).isTrue();
            assertThat(result.getTargetLakeSnapshotId()).isEqualTo(10L);
            assertThat(result.getCommittable()).isNull();
        }
    }

    @SafeVarargs
    private final TieringCommitResult<TestingCommittable> commit(
            TableBucketWriteResult<TestingWriteResult>... results) throws Exception {
        return committer.commitWriteResults(tableId, defaultTablePath, Arrays.asList(results));
    }

    private LakeSnapshot latestSnapshot() throws Exception {
        return admin.getLatestLakeSnapshot(defaultTablePath).get();
    }

    private Map<TableBucket, Long> readableOffsets() throws Exception {
        return admin.getReadableLakeSnapshot(defaultTablePath).get().getTableBucketsOffset();
    }

    private String committedManifest() {
        return lake.context
                .snapshotProperties()
                .get(FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY);
    }

    private long maxFileId() throws IOException {
        return store.readDeltaManifest(committedManifest()).getMaxFileId();
    }

    private void assertCommitFilesExist(boolean expected) throws IOException {
        for (String key :
                Arrays.asList(
                        FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY,
                        FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY)) {
            FsPath path = new FsPath(lake.context.snapshotProperties().get(key));
            assertThat(path.getFileSystem().exists(path)).as(key).isEqualTo(expected);
        }
    }

    private static final class DvWriteResult extends TestingWriteResult
            implements StagedBucketProvider {
        private final StagedBucketDelta staged;

        private DvWriteResult(StagedBucketDelta staged) {
            super(1);
            this.staged = staged;
        }

        @Override
        public StagedBucketDelta stagedBucket() {
            return staged;
        }
    }

    private static final class TestingSnapshotCommitter extends FlussTableLakeSnapshotCommitter {
        private boolean failNextRegistration;
        private boolean loseNextRegistrationResponse;

        private TestingSnapshotCommitter(Configuration conf) {
            super(conf);
        }

        @Override
        public void commit(
                long tableId,
                long snapshotId,
                String offsets,
                @Nullable String readableOffsets,
                @Nullable String manifest,
                Map<TableBucket, Long> logEndOffsets,
                Map<TableBucket, Long> timestamps,
                @Nullable Long earliestSnapshotIdToKeep)
                throws IOException {
            if (failNextRegistration) {
                failNextRegistration = false;
                throw new IOException("Failed to register lake snapshot");
            }
            super.commit(
                    tableId,
                    snapshotId,
                    offsets,
                    readableOffsets,
                    manifest,
                    logEndOffsets,
                    timestamps,
                    earliestSnapshotIdToKeep);
            if (loseNextRegistrationResponse) {
                loseNextRegistrationResponse = false;
                throw new IOException("Lost registration response");
            }
        }
    }

    private static final class DvLakeCommitter extends TestingLakeCommitter {
        private CommitContext context;
        private CommittedLakeSnapshot latest;
        @Nullable private Long protectedSnapshotId;
        @Nullable private TableNoLongerTierableException tieringFailure;
        private boolean loseNextResponse;

        @Override
        public LakeCommitResult commit(TestingCommittable committable, CommitContext context)
                throws IOException {
            this.context = context;
            if (tieringFailure != null) {
                throw tieringFailure;
            }
            LakeCommitResult result = super.commit(committable, context);
            latest =
                    new CommittedLakeSnapshot(
                            result.getCommittedSnapshotId(), context.snapshotProperties());
            if (loseNextResponse) {
                loseNextResponse = false;
                throw new IOException("Lost commit response");
            }
            return result;
        }

        @Override
        public void protectSnapshot(long snapshotId) {
            protectedSnapshotId = snapshotId;
        }

        @Override
        public @Nullable CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long registeredId) {
            return latest == null || Objects.equals(registeredId, latest.getLakeSnapshotId())
                    ? null
                    : latest;
        }
    }

    private void assertIdleLeaderNotified(long snapshotId) {
        retry(
                Duration.ofSeconds(30),
                () -> {
                    assertThat(idleLeader.getLogTablet().getLakeTableSnapshotId())
                            .isEqualTo(snapshotId);
                    assertThat(idleLeader.getLogTablet().getLakeLogEndOffset()).isEqualTo(-1L);
                });
    }
}
