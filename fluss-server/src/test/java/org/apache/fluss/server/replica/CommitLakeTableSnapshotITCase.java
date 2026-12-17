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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.utils.FileSystemUtils;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.RowPosDeltaManifest;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestData;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotResponse;
import org.apache.fluss.rpc.messages.PbCommitLakeTableSnapshotRespForTable;
import org.apache.fluss.rpc.messages.PbLakeTableOffsetForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotInfo;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotMetadata;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.testutils.RpcMessageTestUtils;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;

/** IT case for commit lakehouse data. */
class CommitLakeTableSnapshotITCase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(initConfig())
                    .setNumOfTabletServers(3)
                    .build();

    private static final int BUCKET_NUM = 3;

    private static ZooKeeperClient zkClient;

    private final TestTableNames tableNames = new TestTableNames();
    private final TablePath data1TablePath = tableNames.tablePath(TestData.DATA1_TABLE_PATH);

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        // set default datalake format for the cluster and enable datalake tables
        conf.set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        return conf;
    }

    @BeforeAll
    static void beforeAll() {
        zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
    }

    @Test
    void testCommitDataLakeData() throws Exception {
        long tableId = createLogTable();

        for (int bucket = 0; bucket < BUCKET_NUM; bucket++) {
            TableBucket tb = new TableBucket(tableId, bucket);
            // get the leader server
            int leaderServer = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
            TabletServerGateway leaderGateWay =
                    FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leaderServer);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(tb);

            for (int i = 0; i < 10; i++) {
                leaderGateWay
                        .produceLog(
                                RpcMessageTestUtils.newProduceLogRequest(
                                        tableId,
                                        tb.getBucket(),
                                        -1,
                                        genMemoryLogRecordsByObject(DATA1)))
                        .get();
            }
        }

        // now, let's commit the lake table snapshot
        CoordinatorGateway coordinatorGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        long snapshotId = 1;
        long dataLakeLogEndOffset = 50;
        long dataLakeMaxTimestamp = System.currentTimeMillis();
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                genCommitLakeTableSnapshotRequest(
                        tableId,
                        BUCKET_NUM,
                        snapshotId,
                        dataLakeLogEndOffset,
                        dataLakeMaxTimestamp);
        coordinatorGateway.commitLakeTableSnapshot(commitLakeTableSnapshotRequest).get();

        Map<TableBucket, Long> bucketsLogEndOffset = new HashMap<>();
        for (int bucket = 0; bucket < BUCKET_NUM; bucket++) {
            TableBucket tb = new TableBucket(tableId, bucket);
            bucketsLogEndOffset.put(tb, dataLakeLogEndOffset);
            Replica replica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
            retry(
                    Duration.ofMinutes(2),
                    () -> {
                        LogTablet logTablet = replica.getLogTablet();
                        assertThat(logTablet.getLakeLogEndOffset()).isEqualTo(dataLakeLogEndOffset);
                        assertThat(logTablet.getLakeMaxTimestamp()).isEqualTo(dataLakeMaxTimestamp);
                    });
        }

        LakeTableSnapshot expectedDataLakeTieredInfo =
                new LakeTableSnapshot(snapshotId, bucketsLogEndOffset);
        checkLakeTableDataInZk(tableId, expectedDataLakeTieredInfo);
    }

    private void checkLakeTableDataInZk(long tableId, LakeTableSnapshot expected) throws Exception {
        LakeTableSnapshot lakeTableSnapshot = zkClient.getLakeTableSnapshot(tableId, null).get();
        assertThat(lakeTableSnapshot).isEqualTo(expected);
    }

    private static CommitLakeTableSnapshotRequest genCommitLakeTableSnapshotRequest(
            long tableId, int buckets, long snapshotId, long logEndOffset, long maxTimestamp) {
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                new CommitLakeTableSnapshotRequest();
        PbLakeTableSnapshotInfo reqForTable = commitLakeTableSnapshotRequest.addTablesReq();
        reqForTable.setTableId(tableId);
        reqForTable.setSnapshotId(snapshotId);
        for (int bucket = 0; bucket < buckets; bucket++) {
            TableBucket tb = new TableBucket(tableId, bucket);
            PbLakeTableOffsetForBucket lakeTableOffsetForBucket = reqForTable.addBucketsReq();
            if (tb.getPartitionId() != null) {
                lakeTableOffsetForBucket.setPartitionId(tb.getPartitionId());
            }
            lakeTableOffsetForBucket.setBucketId(tb.getBucket());
            lakeTableOffsetForBucket.setLogEndOffset(logEndOffset);
            lakeTableOffsetForBucket.setMaxTimestamp(maxTimestamp);
        }
        return commitLakeTableSnapshotRequest;
    }

    private long createLogTable() throws Exception {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(BUCKET_NUM, "a")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                        .build();
        return RpcMessageTestUtils.createTable(
                FLUSS_CLUSTER_EXTENSION, data1TablePath, tableDescriptor);
    }

    @Test
    void testCommitLakeTableSnapshotV2RejectedAfterDropTable() throws Exception {
        long tableId = createLogTable();
        TablePath tablePath = data1TablePath;

        CoordinatorGateway coordinatorGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        coordinatorGateway
                .dropTable(
                        RpcMessageTestUtils.newDropTableRequest(
                                tablePath.getDatabaseName(), tablePath.getTableName(), false))
                .get();

        // Wait for the table to be fully deleted from ZK
        retry(
                Duration.ofMinutes(2),
                () -> {
                    assertThat(zkClient.tableExist(tablePath)).isFalse();
                    assertThat(zkClient.getTableAssignment(tableId)).isEmpty();
                });

        // Try to commit a V2 lake table snapshot for the dropped tableId
        PbLakeTableSnapshotMetadata metadata =
                new PbLakeTableSnapshotMetadata()
                        .setTableId(tableId)
                        .setSnapshotId(1L)
                        .setTieredBucketOffsetsFilePath("/tmp/fake/path.offsets");

        CommitLakeTableSnapshotRequest commitRequest = new CommitLakeTableSnapshotRequest();
        commitRequest.addAllLakeTableSnapshotMetadatas(Collections.singletonList(metadata));

        CommitLakeTableSnapshotResponse response =
                coordinatorGateway.commitLakeTableSnapshot(commitRequest).get();

        // Verify the response contains an error for the dropped table
        assertThat(response.getTableRespsCount()).isEqualTo(1);
        PbCommitLakeTableSnapshotRespForTable tableResp = response.getTableRespAt(0);
        assertThat(tableResp.getTableId()).isEqualTo(tableId);
        assertThat(tableResp.getErrorCode()).isNotZero();
        assertThat(tableResp.getErrorMessage()).contains("not found");
    }

    /**
     * A tiering service that sends no position index manifest predates deletion vectors and would
     * keep a round's old rows, so it cannot commit to a table with deletion vectors.
     */
    @Test
    void testCommitWithoutIndexManifestOfTableWithDeletionVectorsIsRejected() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_without_manifest");
        long tableId = createIndexedTable(tablePath, true);

        PbCommitLakeTableSnapshotRespForTable resp = commit(tableId, 1, null);
        assertThat(resp.getErrorCode()).isEqualTo(Errors.UNSUPPORTED_VERSION.code());
        assertThat(resp.getErrorMessage())
                .contains(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key())
                .contains("carries no position index manifest");
        assertThat(zkClient.getLakeTable(tableId)).isEmpty();
    }

    /**
     * A commit names its position index delta by the path of its delta manifest, and the
     * coordinator reads the delta's base from it.
     */
    @Test
    void testIndexRegistrationIsReadFromItsManifest() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_by_manifest");
        long tableId = createIndexedTable(tablePath, true);
        PositionIndexStore store = indexStore(tablePath, tableId);

        String m1 = emptyDelta(store, -1, 0);
        assertAccepted(commit(tableId, 1, m1));
        String m2 = emptyDelta(store, 1, 3);
        assertAccepted(commit(tableId, 2, m2));
        assertThat(zkClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .extracting(
                        LakeTable.LakeSnapshotMetadata::getIndexManifest,
                        LakeTable.LakeSnapshotMetadata::getIndexBaseSnapshotId)
                .containsExactly(tuple(m1, -1L), tuple(m2, 1L));
    }

    /**
     * A delta that does not apply to the latest registered snapshot is refused with an error a
     * retry would not fix. The other rules of the history are covered by {@code
     * LakeTableHelperTest}.
     */
    @Test
    void testIndexRegistrationOffTheLatestSnapshotIsRejected() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_off_latest");
        long tableId = createIndexedTable(tablePath, true);
        PositionIndexStore store = indexStore(tablePath, tableId);
        assertAccepted(commit(tableId, 1, emptyDelta(store, -1, 0)));

        PbCommitLakeTableSnapshotRespForTable refused =
                commit(tableId, 2, emptyDelta(store, -1, 0));

        assertThat(refused.getErrorCode()).isEqualTo(Errors.INVALID_REQUEST.code());
        assertThat(refused.getErrorMessage())
                .contains("applies to snapshot -1, but the latest registered snapshot is 1");
        assertRegistered(tableId, 1);
    }

    /**
     * A tiering service that lost the response registers the same delta again, which changes and
     * reads nothing, so it succeeds even after the manifest is gone. A new delta can't be checked
     * against a latest registered delta whose manifest is gone, and a retry would not bring it
     * back.
     */
    @Test
    void testLatestManifestGoneAllowsOnlyARetry() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_manifest_gone");
        long tableId = createIndexedTable(tablePath, true);
        PositionIndexStore store = indexStore(tablePath, tableId);
        String m1 = emptyDelta(store, -1, 0);
        assertAccepted(commit(tableId, 1, m1));
        FsPath m1Path = new FsPath(m1);
        assertThat(m1Path.getFileSystem().delete(m1Path, false)).isTrue();

        assertAccepted(commit(tableId, 1, m1));
        PbCommitLakeTableSnapshotRespForTable onMissing =
                commit(tableId, 2, emptyDelta(store, 1, 0));

        assertThat(onMissing.getErrorCode()).isEqualTo(Errors.INVALID_REQUEST.code());
        assertThat(onMissing.getErrorMessage()).contains(m1).contains("is missing");
        assertRegistered(tableId, 1);
    }

    /** A manifest that cannot be read fails the commit with an error a later round retries. */
    @Test
    void testUnreadableManifestFailsTheCommitRetriably() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_unreadable");
        long tableId = createIndexedTable(tablePath, true);
        String written = emptyDelta(indexStore(tablePath, tableId), -1, 0);
        // a delta id nobody wrote, in the table's position index
        String unwritten =
                new FsPath(
                                new FsPath(written).getParent().getParent(),
                                "15/" + RowPosDeltaManifest.FILE_NAME)
                        .toString();

        PbCommitLakeTableSnapshotRespForTable unreadable = commit(tableId, 1, unwritten);

        assertThat(unreadable.getErrorCode()).isEqualTo(Errors.STORAGE_EXCEPTION.code());
        assertThat(Errors.forCode(unreadable.getErrorCode()).exception(""))
                .isInstanceOf(RetriableException.class);
        assertThat(unreadable.getErrorMessage()).contains(unwritten);
        assertThat(zkClient.getLakeTable(tableId)).isEmpty();
    }

    /** A manifest outside the table's position index is refused without being read. */
    @Test
    void testManifestOfAnotherTableIsRejected() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_foreign");
        long tableId = createIndexedTable(tablePath, true);
        TablePath otherPath = tableNames.tablePath("fluss", "dv_commit_foreign_other");
        long otherTableId = createIndexedTable(otherPath, true);
        String foreign = emptyDelta(indexStore(otherPath, otherTableId), -1, 0);

        PbCommitLakeTableSnapshotRespForTable notOfTheTable = commit(tableId, 1, foreign);

        assertThat(notOfTheTable.getErrorCode()).isEqualTo(Errors.INVALID_REQUEST.code());
        assertThat(notOfTheTable.getErrorMessage()).contains("is not a delta manifest");
        assertThat(zkClient.getLakeTable(tableId)).isEmpty();
    }

    /**
     * A manifest in a format version the coordinator cannot read comes from a newer tiering
     * service, so the commit fails with an error that a retry would not fix.
     */
    @Test
    void testManifestOfNewerFormatVersionIsRejected() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "dv_commit_by_newer_manifest");
        long tableId = createIndexedTable(tablePath, true);
        String newer = emptyDelta(indexStore(tablePath, tableId), -1, 0);
        FsPath newerPath = new FsPath(newer);
        try (FSDataOutputStream out =
                newerPath.getFileSystem().create(newerPath, FileSystem.WriteMode.OVERWRITE)) {
            out.write("{\"version\":2}".getBytes(StandardCharsets.UTF_8));
        }

        PbCommitLakeTableSnapshotRespForTable resp = commit(tableId, 1, newer);
        assertThat(resp.getErrorCode()).isEqualTo(Errors.UNSUPPORTED_VERSION.code());
        assertThat(Errors.forCode(resp.getErrorCode()).exception(""))
                .isNotInstanceOf(RetriableException.class);
        assertThat(resp.getErrorMessage())
                .contains(newer)
                .contains("Unsupported position index delta manifest version: 2")
                .contains("A tiering service newer than the coordinator wrote it")
                .contains("upgrade the coordinator");
        assertThat(zkClient.getLakeTable(tableId)).isEmpty();
    }

    /**
     * A commit that names a position index manifest registers its delta, or fails, even on a table
     * without deletion vectors: the coordinator never drops a registration it receives.
     */
    @Test
    void testIndexManifestOfTableWithoutDeletionVectorsIsRegistered() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "plain_commit_by_manifest");
        long tableId = createIndexedTable(tablePath, false);
        PositionIndexStore store = indexStore(tablePath, tableId);

        String m1 = emptyDelta(store, -1, 0);
        assertAccepted(commit(tableId, 1, m1));
        assertThat(zkClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .extracting(
                        LakeTable.LakeSnapshotMetadata::getIndexManifest,
                        LakeTable.LakeSnapshotMetadata::getIndexBaseSnapshotId)
                .containsExactly(tuple(m1, -1L));

        String staleBase = emptyDelta(store, -1, 0);
        assertThat(commit(tableId, 2, staleBase).getErrorCode())
                .isEqualTo(Errors.INVALID_REQUEST.code());
        assertRegistered(tableId, 1);
    }

    private static long createIndexedTable(TablePath tablePath, boolean deletionVectors)
            throws Exception {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("f1", DataTypes.INT())
                                        .primaryKey("f1")
                                        .build())
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true");
        if (!deletionVectors) {
            return RpcMessageTestUtils.createTable(
                    FLUSS_CLUSTER_EXTENSION, tablePath, builder.build());
        }
        // the API refuses tables with deletion vectors until they are turned on
        TableDescriptor descriptor =
                builder.property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build()
                        .withReplicationFactor(1);
        long tableId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTable(
                                tablePath,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                descriptor,
                                TableAssignment.builder().add(0, BucketAssignment.of(0)).build(),
                                false);
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        return tableId;
    }

    private static String remoteDataDir(TablePath tablePath) throws Exception {
        String own = zkClient.getTable(tablePath).get().remoteDataDir;
        return own != null ? own : zkClient.getDefaultRemoteDataDir();
    }

    /** The table's position index, where the coordinator looks for its manifests. */
    private static PositionIndexStore indexStore(TablePath tablePath, long tableId)
            throws Exception {
        return new FlussPositionIndexStore(
                FlussPaths.remoteLakeTableSnapshotDir(
                        remoteDataDir(tablePath), tablePath, tableId));
    }

    /** Writes an empty position index delta on {@code base}, and returns its delta manifest. */
    private static String emptyDelta(PositionIndexStore store, long base, long maxFileId)
            throws IOException {
        try (IndexDeltaWriter delta = store.newDelta(new IndexBase(base, maxFileId))) {
            return delta.finish().getManifest();
        }
    }

    private static PbCommitLakeTableSnapshotRespForTable commit(
            long tableId, long snapshotId, @Nullable String manifest) throws Exception {
        PbLakeTableSnapshotMetadata metadata =
                new PbLakeTableSnapshotMetadata()
                        .setTableId(tableId)
                        .setSnapshotId(snapshotId)
                        .setTieredBucketOffsetsFilePath(
                                writeOffsets(tableId, snapshotId).toString());
        if (manifest != null) {
            metadata.setIndexManifest(manifest);
            // the registrations are the index history, so keep all of them as tiering does
            metadata.setEarliestSnapshotIdToKeep(LakeCommitResult.KEEP_ALL_PREVIOUS);
        }
        CommitLakeTableSnapshotRequest request = new CommitLakeTableSnapshotRequest();
        request.addLakeTableSnapshotMetadata().copyFrom(metadata);
        PbCommitLakeTableSnapshotRespForTable resp =
                FLUSS_CLUSTER_EXTENSION
                        .newCoordinatorClient()
                        .commitLakeTableSnapshot(request)
                        .get()
                        .getTableRespAt(0);
        assertThat(resp.getTableId()).isEqualTo(tableId);
        return resp;
    }

    /** Writes the (empty) tiered offsets of a snapshot, which GetLakeSnapshot reads. */
    private static FsPath writeOffsets(long tableId, long snapshotId) throws IOException {
        FsPath offsets =
                new FsPath(
                        FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                        "index-it/" + tableId + "-" + snapshotId + ".offsets");
        FileSystemUtils.writeBytes(
                offsets,
                new TableBucketOffsets(tableId, Collections.emptyMap()).toJsonBytes(),
                FileSystem.WriteMode.OVERWRITE);
        return offsets;
    }

    private static void assertAccepted(PbCommitLakeTableSnapshotRespForTable resp) {
        assertThat(resp.hasErrorCode())
                .as("%s", resp.hasErrorMessage() ? resp.getErrorMessage() : "")
                .isFalse();
    }

    private static void assertRegistered(long tableId, long snapshotId) throws Exception {
        assertThat(
                        zkClient.getLakeTable(tableId)
                                .get()
                                .getLatestLakeSnapshotMetadata()
                                .getSnapshotId())
                .isEqualTo(snapshotId);
    }
}
