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

import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshotLegacyJsonSerde;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.json.JsonSerdeUtils;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.NO_FILE_ID;
import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FlussTableLakeSnapshotCommitter}. */
class FlussTableLakeSnapshotCommitterITCase extends ClientToServerITCaseBase {

    private final TestTableNames tableNames = new TestTableNames();

    private FlussTableLakeSnapshotCommitter flussTableLakeSnapshotCommitter;

    @BeforeEach
    public void beforeEach() {
        flussTableLakeSnapshotCommitter =
                new FlussTableLakeSnapshotCommitter(FLUSS_CLUSTER_EXTENSION.getClientConfig());
        flussTableLakeSnapshotCommitter.open();
    }

    @AfterEach
    void afterEach() throws Exception {
        if (flussTableLakeSnapshotCommitter != null) {
            flussTableLakeSnapshotCommitter.close();
        }
    }

    @Test
    void testCommitLakeSnapshotOffsets() throws Exception {
        TablePath path = tableNames.tablePath("fluss", "initial_snapshot_offsets");
        long tableId = createTable(path, false).f0;
        Map<TableBucket, Long> offsets = Collections.singletonMap(new TableBucket(tableId, 0), 73L);
        flussTableLakeSnapshotCommitter.commitLakeSnapshot(tableId, path, 1L, offsets);
        assertThat(admin.getReadableLakeSnapshot(path).get().getTableBucketsOffset())
                .isEqualTo(offsets);

        // The explicit map describes the complete source snapshot, including an empty selection.
        flussTableLakeSnapshotCommitter.commitLakeSnapshot(
                tableId, path, 2L, Collections.emptyMap());
        assertThat(admin.getReadableLakeSnapshot(path).get().getTableBucketsOffset()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCommit(boolean isPartitioned) throws Exception {
        TablePath tablePath =
                tableNames.tablePath(
                        "fluss", "test_commit" + (isPartitioned ? "_partitioned" : ""));
        Tuple2<Long, Collection<Long>> tableIdAndPartitions = createTable(tablePath, isPartitioned);
        long tableId = tableIdAndPartitions.f0;
        Collection<Long> partitions = tableIdAndPartitions.f1;

        Map<TableBucket, Long> expectedOffsets = mockLogEndOffsets(tableId, partitions);

        long snapshotId1 = 1;

        String lakeSnapshotFilePath1 =
                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                        tableId, tablePath, expectedOffsets);

        // commit offsets
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                snapshotId1,
                lakeSnapshotFilePath1,
                // don't care readable snapshot and offsets,
                null,
                null,
                // don't care end offsets, maxTieredTimestamps
                Collections.emptyMap(),
                Collections.emptyMap(),
                // test null which only keep one snapshot
                null);
        LakeSnapshot lakeSnapshot = admin.getLatestLakeSnapshot(tablePath).get();
        assertThat(lakeSnapshot.getSnapshotId()).isEqualTo(snapshotId1);
        // get and check the offsets
        Map<TableBucket, Long> bucketLogOffsets = lakeSnapshot.getTableBucketsOffset();
        assertThat(bucketLogOffsets).isEqualTo(expectedOffsets);

        // verify no any readable lake snapshot
        assertThatThrownBy(() -> admin.getReadableLakeSnapshot(tablePath).get())
                .rootCause()
                .isInstanceOf(LakeTableSnapshotNotExistException.class)
                .hasMessageContaining(
                        "Lake table readable snapshot doesn't exist for table: fluss.test_commit");

        // commit with readable snapshot
        long snapshotId2 = 2;
        String lakeSnapshotFilePath2 =
                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                        tableId, tablePath, expectedOffsets);
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                snapshotId2,
                lakeSnapshotFilePath2,
                // make readable file path is same to lakeSnapshotFilePath
                lakeSnapshotFilePath2,
                null,
                // don't care end offsets, maxTieredTimestamps
                Collections.emptyMap(),
                Collections.emptyMap(),
                LakeCommitResult.KEEP_ALL_PREVIOUS);

        // test get readable snapshot
        LakeSnapshot readLakeSnapshot = admin.getLatestLakeSnapshot(tablePath).get();
        assertThat(readLakeSnapshot.getSnapshotId()).isEqualTo(snapshotId2);
        assertThat(readLakeSnapshot.getTableBucketsOffset()).isEqualTo(bucketLogOffsets);

        // verify we can still get snapshot id 1
        LakeSnapshot lakeSnapshot1 = admin.getLakeSnapshot(tablePath, snapshotId1).get();
        assertThat(lakeSnapshot1.getSnapshotId()).isEqualTo(snapshotId1);
        assertThat(lakeSnapshot1.getTableBucketsOffset()).isEqualTo(bucketLogOffsets);

        // commit with readable snapshot again, but update earliest to keep
        long snapshotId3 = 3L;
        String lakeSnapshotFilePath3 =
                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                        tableId, tablePath, expectedOffsets);
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                snapshotId3,
                lakeSnapshotFilePath3,
                // make readable file path null
                null,
                null,
                // don't care end offsets, maxTieredTimestamps
                Collections.emptyMap(),
                Collections.emptyMap(),
                snapshotId2);

        // now, verify we can't get snapshot 1
        assertThatThrownBy(() -> admin.getLakeSnapshot(tablePath, snapshotId1).get())
                .rootCause()
                .isInstanceOf(LakeTableSnapshotNotExistException.class)
                .hasMessageContaining(
                        "Lake table snapshot doesn't exist for table: fluss.test_commit")
                .hasMessageContaining(", snapshot id: 1");

        // verify latest snapshot
        LakeSnapshot latestLakeSnapshot = admin.getLatestLakeSnapshot(tablePath).get();
        assertThat(latestLakeSnapshot.getSnapshotId()).isEqualTo(snapshotId3);

        // verify readable snapshot
        readLakeSnapshot = admin.getReadableLakeSnapshot(tablePath).get();
        assertThat(readLakeSnapshot.getSnapshotId()).isEqualTo(snapshotId2);
        assertThat(readLakeSnapshot.getTableBucketsOffset()).isEqualTo(bucketLogOffsets);
    }

    @Test
    void testListPositionIndexDeltaManifestPaths() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "test_list_delta_manifests");
        long tableId = createTable(tablePath, false).f0;
        PositionIndexStore store =
                new FlussPositionIndexStore(
                        FlussPaths.remoteLakeTableSnapshotDir(
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(), tablePath, tableId));

        flussTableLakeSnapshotCommitter.commitLakeSnapshot(
                tableId, tablePath, 1L, Collections.emptyMap());
        assertThat(admin.listPositionIndexDeltaManifestPaths(tablePath).get()).isEmpty();

        List<String> manifests = new ArrayList<>();
        for (long baseSnapshotId = 1; baseSnapshotId <= 2; baseSnapshotId++) {
            try (IndexDeltaWriter delta =
                    store.newDelta(new PositionIndexDeltaBase(baseSnapshotId, NO_FILE_ID))) {
                manifests.add(delta.finish().getManifest());
            }
            String offsets =
                    flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                            tableId, tablePath, Collections.emptyMap());
            flussTableLakeSnapshotCommitter.commit(
                    tableId,
                    baseSnapshotId + 1,
                    offsets,
                    offsets,
                    manifests.get(manifests.size() - 1),
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    LakeCommitResult.KEEP_ALL_PREVIOUS);
        }
        assertThat(admin.listPositionIndexDeltaManifestPaths(tablePath).get()).isEqualTo(manifests);
    }

    @Test
    void testCommitCurrentCompactWithSeparateReadableOffsets() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "test_current_compact_readable");
        long tableId = createTable(tablePath, DATA1_TABLE_DESCRIPTOR, true);
        // The coordinator learns about the new table asynchronously; committing before it does
        // fails with TableNotExistException.
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        TableBucket bucket = new TableBucket(tableId, 0);
        long previousSnapshotId = 1L;
        long compactSnapshotId = 2L;
        Map<TableBucket, Long> tieredOffsets = Collections.singletonMap(bucket, 5L);
        Map<TableBucket, Long> readableOffsets = Collections.singletonMap(bucket, 3L);

        // Snapshot 1 has tiered data, but no readable DV snapshot yet.
        String previousOffsetsPath =
                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                        tableId, tablePath, Collections.singletonMap(bucket, 3L));
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                tablePath,
                LakeCommitResult.unknownReadableSnapshot(previousSnapshotId),
                previousOffsetsPath,
                Collections.emptyMap(),
                Collections.emptyMap());

        // Simulate a Paimon DV COMPACT as snapshot 2: data through offset 5 is tiered, but only
        // data through offset 3 is readable. The committed and readable IDs are both 2.
        String compactOffsetsPath =
                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                        tableId, tablePath, tieredOffsets);
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                tablePath,
                LakeCommitResult.withReadableSnapshot(
                        compactSnapshotId,
                        compactSnapshotId,
                        tieredOffsets,
                        readableOffsets,
                        LakeCommitResult.KEEP_LATEST),
                compactOffsetsPath,
                tieredOffsets,
                Collections.emptyMap());

        // Fluss must register snapshot 2 once with both offset views. Registering it again as
        // tiered-only would overwrite its readable offsets.
        LakeSnapshot latest = admin.getLatestLakeSnapshot(tablePath).get();
        LakeSnapshot readable = admin.getReadableLakeSnapshot(tablePath).get();
        assertThat(latest.getSnapshotId()).isEqualTo(compactSnapshotId);
        assertThat(latest.getTableBucketsOffset()).isEqualTo(tieredOffsets);
        assertThat(readable.getSnapshotId()).isEqualTo(compactSnapshotId);
        assertThat(readable.getTableBucketsOffset()).isEqualTo(readableOffsets);

        // KEEP_LATEST removes snapshot 1 from the ZK metadata list.
        assertThat(
                        FLUSS_CLUSTER_EXTENSION
                                .getZooKeeperClient()
                                .getLakeTable(tableId)
                                .get()
                                .getLakeSnapshotMetadatas())
                .extracting(metadata -> metadata.getSnapshotId())
                .containsExactly(compactSnapshotId);
        assertThatThrownBy(() -> admin.getLakeSnapshot(tablePath, previousSnapshotId).get())
                .rootCause()
                .isInstanceOf(LakeTableSnapshotNotExistException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCompatibilityWithOldCommitter(boolean isPartitioned) throws Exception {
        // test commit lake snapshot with old behavior
        TablePath tablePath =
                tableNames.tablePath(
                        "fluss",
                        "test_legacy_version_commit" + (isPartitioned ? "_partitioned" : ""));
        Tuple2<Long, Collection<Long>> tableIdAndPartitions = createTable(tablePath, isPartitioned);
        long tableId = tableIdAndPartitions.f0;
        Collection<Long> partitions = tableIdAndPartitions.f1;

        Map<TableBucket, Long> logEndOffsets = mockLogEndOffsets(tableId, partitions);
        long snapshotId = 3;

        // mock old behavior to commit
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                new CommitLakeTableSnapshotRequest();
        commitLakeTableSnapshotRequest =
                flussTableLakeSnapshotCommitter.addLogEndOffsets(
                        commitLakeTableSnapshotRequest,
                        tableId,
                        snapshotId,
                        logEndOffsets,
                        Collections.emptyMap());
        flussTableLakeSnapshotCommitter
                .getCoordinatorGateway()
                .commitLakeTableSnapshot(commitLakeTableSnapshotRequest)
                .get();

        // make sure it can be deserialized with v1
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        byte[] jsonBytes = zkClient.getOrEmpty(ZkData.LakeTableZNode.path(tableId)).get();

        LakeTableSnapshot lakeTableSnapshot =
                JsonSerdeUtils.readValue(jsonBytes, LakeTableSnapshotLegacyJsonSerde.INSTANCE);
        assertThat(lakeTableSnapshot.getSnapshotId()).isEqualTo(snapshotId);
        assertThat(lakeTableSnapshot.getBucketLogEndOffset()).isEqualTo(logEndOffsets);
    }

    @Test
    void testPrepareLakeSnapshotSurfacesServerError() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "test_prepare_error");
        Tuple2<Long, Collection<Long>> tableIdAndPartitions = createTable(tablePath, false);
        long tableId = tableIdAndPartitions.f0;
        Map<TableBucket, Long> offsets = mockLogEndOffsets(tableId, tableIdAndPartitions.f1);

        String offsetsPath =
                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(tableId, tablePath, offsets);
        flussTableLakeSnapshotCommitter.commit(
                tableId,
                1L,
                offsetsPath,
                null,
                null,
                Collections.emptyMap(),
                Collections.emptyMap(),
                null);

        // delete that file so the server's merge-read fails on the next prepare
        FsPath offsetsFile = new FsPath(offsetsPath);
        offsetsFile.getFileSystem().delete(offsetsFile, false);

        assertThatThrownBy(
                        () ->
                                flussTableLakeSnapshotCommitter.prepareLakeSnapshot(
                                        tableId, tablePath, offsets))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Fail to prepare commit table lake snapshot")
                .rootCause()
                .isInstanceOf(ApiException.class);
    }

    private Map<TableBucket, Long> mockLogEndOffsets(long tableId, Collection<Long> partitionsIds) {
        Map<TableBucket, Long> logEndOffsets = new HashMap<>();
        for (int bucket = 0; bucket < 3; bucket++) {
            long bucketOffset = bucket * bucket;
            for (Long partitionId : partitionsIds) {
                if (partitionId == null) {
                    logEndOffsets.put(new TableBucket(tableId, bucket), bucketOffset);
                } else {
                    logEndOffsets.put(new TableBucket(tableId, partitionId, bucket), bucketOffset);
                }
            }
        }
        return logEndOffsets;
    }

    private Tuple2<Long, Collection<Long>> createTable(TablePath tablePath, boolean isPartitioned)
            throws Exception {
        long tableId =
                createTable(
                        tablePath,
                        isPartitioned ? DATA1_PARTITIONED_TABLE_DESCRIPTOR : DATA1_TABLE_DESCRIPTOR,
                        true);
        Collection<Long> partitions;
        if (!isPartitioned) {
            partitions = Collections.singletonList(null);
            FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        } else {
            partitions = FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath).values();
        }
        return new Tuple2<>(tableId, partitions);
    }
}
