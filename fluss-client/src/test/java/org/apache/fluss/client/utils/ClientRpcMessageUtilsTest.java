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

package org.apache.fluss.client.utils;

import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.write.KvWriteBatch;
import org.apache.fluss.client.write.ReadyWriteBatch;
import org.apache.fluss.exception.ConsumerGroupIdNotFoundException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.PreAllocatedPagedOutputView;
import org.apache.fluss.metadata.BucketInfo;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DescribeBucketsResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.PbBucketInfo;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbKeyValue;
import org.apache.fluss.rpc.messages.PbPartitionInfo;
import org.apache.fluss.rpc.messages.PbPartitionSpec;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.utils.ServerRpcMessageUtils;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ClientRpcMessageUtils}.
 *
 * <p>Focuses on MergeMode consistency validation in makePutKvRequest and consumer-offset RPC
 * conversions.
 */
class ClientRpcMessageUtilsTest {

    private static final long TABLE_ID = DATA1_TABLE_ID_PK;
    private static final int ACKS = 1;
    private static final int TIMEOUT_MS = 30000;

    @Test
    void testMakeGetConsumerOffsetsRequestWithNullAndEmptyBuckets() {
        GetConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeGetConsumerOffsetsRequest("group-1", null);
        assertThat(request.getGroupId()).isEqualTo("group-1");
        assertThat(request.isAllOffsets()).isTrue();
        assertThat(request.getTablesCount()).isZero();

        request =
                ClientRpcMessageUtils.makeGetConsumerOffsetsRequest(
                        "group-1", Collections.emptySet());
        assertThat(request.isAllOffsets()).isFalse();
        assertThat(request.getTablesCount()).isZero();
    }

    @Test
    void testMakeGetConsumerOffsetsRequestGroupsBucketsByTable() {
        GetConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeGetConsumerOffsetsRequest(
                        "group-1",
                        new HashSet<>(
                                Arrays.asList(
                                        new TableBucket(1L, null, 0),
                                        new TableBucket(1L, 2L, 3),
                                        new TableBucket(2L, null, 1))));
        assertThat(request.getGroupId()).isEqualTo("group-1");
        assertThat(request.isAllOffsets()).isFalse();
        assertThat(request.getTablesCount()).isEqualTo(2);

        Set<TableBucket> decoded = new HashSet<>();
        for (PbGetConsumerOffsetsRequestTable table : request.getTablesList()) {
            for (PbGetConsumerOffsetsRequestBucket bucket : table.getBucketsList()) {
                decoded.add(
                        new TableBucket(
                                table.getTableId(),
                                bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                                bucket.getBucketId()));
            }
        }
        assertThat(decoded)
                .containsExactlyInAnyOrder(
                        new TableBucket(1L, null, 0),
                        new TableBucket(1L, 2L, 3),
                        new TableBucket(2L, null, 1));
    }

    @Test
    void testMakeCommitConsumerOffsetsRequest() {
        Map<TableBucket, OffsetMetadata> offsets = new HashMap<>();
        offsets.put(new TableBucket(1L, null, 0), new OffsetMetadata(10L, "checkpoint"));
        offsets.put(new TableBucket(2L, 5L, 1), new OffsetMetadata(0L, ""));

        CommitConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeCommitConsumerOffsetsRequest("group-1", offsets);
        assertThat(request.getGroupId()).isEqualTo("group-1");
        assertThat(request.getTablesCount()).isEqualTo(2);

        Map<TableBucket, OffsetMetadata> decoded = new HashMap<>();
        for (PbCommitConsumerOffsetsRequestTable table : request.getTablesList()) {
            for (PbCommitConsumerOffsetsRequestBucket bucket : table.getBucketsList()) {
                decoded.put(
                        new TableBucket(
                                table.getTableId(),
                                bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                                bucket.getBucketId()),
                        new OffsetMetadata(bucket.getOffset(), bucket.getMetadata()));
            }
        }
        assertThat(decoded).isEqualTo(offsets);
    }

    @Test
    void testMakeDeleteConsumerOffsetsRequest() {
        DeleteConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeDeleteConsumerOffsetsRequest(
                        "group-1",
                        new HashSet<>(
                                Arrays.asList(
                                        new TableBucket(1L, null, 0), new TableBucket(1L, 2L, 3))));
        assertThat(request.getGroupId()).isEqualTo("group-1");
        assertThat(request.getTablesCount()).isEqualTo(1);

        Set<TableBucket> decoded = new HashSet<>();
        for (PbDeleteConsumerOffsetsRequestTable table : request.getTablesList()) {
            for (PbDeleteConsumerOffsetsRequestBucket bucket : table.getBucketsList()) {
                decoded.add(
                        new TableBucket(
                                table.getTableId(),
                                bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                                bucket.getBucketId()));
            }
        }
        assertThat(decoded)
                .containsExactlyInAnyOrder(
                        new TableBucket(1L, null, 0), new TableBucket(1L, 2L, 3));
    }

    @Test
    void testToConsumerOffsetsDecodesCommittedOffsets() {
        GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
        response.addTable()
                .setTableId(1L)
                .addBucket()
                .setBucketId(0)
                .setOffset(42L)
                .setMetadata("checkpoint");
        response.addTable()
                .setTableId(2L)
                .addBucket()
                .setPartitionId(5L)
                .setBucketId(1)
                .setOffset(7L);

        Map<TableBucket, OffsetMetadata> offsets =
                ClientRpcMessageUtils.toConsumerOffsets(response);
        assertThat(offsets)
                .containsEntry(new TableBucket(1L, null, 0), new OffsetMetadata(42L, "checkpoint"))
                .containsEntry(new TableBucket(2L, 5L, 1), new OffsetMetadata(7L, ""));
        assertThatThrownBy(() -> offsets.put(new TableBucket(9L, null, 9), new OffsetMetadata(1L)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testToConsumerOffsetsSkipsMissingOffsetAndDecodesZero() {
        GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
        response.addTable()
                .setTableId(3L)
                .addBucket()
                .setBucketId(0)
                .setOffset(0L)
                .setMetadata("checkpoint");
        response.getTableAt(0).addBucket().setBucketId(1);

        Map<TableBucket, OffsetMetadata> offsets =
                ClientRpcMessageUtils.toConsumerOffsets(response);
        assertThat(offsets).containsOnlyKeys(new TableBucket(3L, null, 0));
        assertThat(offsets.get(new TableBucket(3L, null, 0)).getOffset()).isZero();
        assertThat(offsets.get(new TableBucket(3L, null, 0)).getMetadata()).isEqualTo("checkpoint");
    }

    @Test
    void testToConsumerOffsetsRejectsUnexpectedNegativeOffset() {
        GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
        response.addTable().setTableId(3L).addBucket().setBucketId(0).setOffset(-1L);

        assertThatThrownBy(() -> ClientRpcMessageUtils.toConsumerOffsets(response))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("offset");
    }

    @Test
    void testToConsumerOffsetsThrowsOnError() {
        GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
        response.addTable()
                .setTableId(1L)
                .addBucket()
                .setBucketId(0)
                .setErrorCode(Errors.CONSUMER_GROUP_ID_NOT_FOUND.code())
                .setErrorMessage("group not found");

        assertThatThrownBy(() -> ClientRpcMessageUtils.toConsumerOffsets(response))
                .isInstanceOf(ConsumerGroupIdNotFoundException.class)
                .hasMessageContaining("group not found");
    }

    @Test
    void testToDeleteConsumerOffsetsErrors() {
        DeleteConsumerOffsetsResponse response = new DeleteConsumerOffsetsResponse();
        response.addTable().setTableId(1L).addBucket().setBucketId(0);
        response.addTable()
                .setTableId(1L)
                .addBucket()
                .setPartitionId(2L)
                .setBucketId(3)
                .setErrorCode(Errors.CONSUMER_GROUP_ID_NOT_FOUND.code())
                .setErrorMessage("offset deletion rejected for partition 2");

        Map<TableBucket, ApiError> errors =
                ClientRpcMessageUtils.toDeleteConsumerOffsetsErrors(response);
        assertThat(errors.get(new TableBucket(1L, null, 0)).isSuccess()).isTrue();
        ApiError failure = errors.get(new TableBucket(1L, 2L, 3));
        assertThat(failure.error()).isEqualTo(Errors.CONSUMER_GROUP_ID_NOT_FOUND);
        assertThat(failure.exception())
                .isInstanceOf(ConsumerGroupIdNotFoundException.class)
                .hasMessage("offset deletion rejected for partition 2");
    }

    @Test
    void testToDeleteConsumerGroupsErrors() {
        DeleteConsumerGroupsResponse response = new DeleteConsumerGroupsResponse();
        response.addGroup().setGroupId("group-1");
        response.addGroup()
                .setGroupId("group-2")
                .setErrorCode(Errors.CONSUMER_GROUP_ID_NOT_FOUND.code())
                .setErrorMessage("group deletion rejected by owner");

        Map<String, ApiError> errors = ClientRpcMessageUtils.toDeleteConsumerGroupsErrors(response);
        assertThat(errors.get("group-1").isSuccess()).isTrue();
        ApiError failure = errors.get("group-2");
        assertThat(failure.error()).isEqualTo(Errors.CONSUMER_GROUP_ID_NOT_FOUND);
        assertThat(failure.exception())
                .isInstanceOf(ConsumerGroupIdNotFoundException.class)
                .hasMessage("group deletion rejected by owner");
    }

    @Test
    void testToDeletionVectors() {
        GetDeletionVectorsResponse response =
                new GetDeletionVectorsResponse()
                        .setReadableSnapshotId(7L)
                        .setLogStartOffset(5L)
                        .setLogEndOffset(20L)
                        .setLogDvBitmap(new byte[] {1, 2});
        response.addLakeDvEntry()
                .setFilePath("data-1.parquet")
                .setDeletedPositionsBitmap(new byte[] {3});
        response.addLakeDvEntry()
                .setFilePath("data-2.parquet")
                .setDeletedPositionsBitmap(new byte[] {4});

        DeletionVectors deletionVectors = ClientRpcMessageUtils.toDeletionVectors(response);
        assertThat(deletionVectors.getLakeSnapshotId()).isEqualTo(7L);
        assertThat(deletionVectors.getLogStartOffset()).isEqualTo(5L);
        assertThat(deletionVectors.getLogEndOffset()).isEqualTo(20L);
        assertThat(deletionVectors.getLogDeletionVector()).containsExactly(1, 2);
        assertThat(deletionVectors.getLakeDeletionVectors())
                .containsOnlyKeys("data-1.parquet", "data-2.parquet");
        assertThat(deletionVectors.getLakeDeletionVectors().get("data-1.parquet"))
                .containsExactly(3);
        assertThat(deletionVectors.getLakeDeletionVectors().get("data-2.parquet"))
                .containsExactly(4);

        // no log deletion vector when no log offset is masked
        assertThat(
                        ClientRpcMessageUtils.toDeletionVectors(
                                        new GetDeletionVectorsResponse()
                                                .setReadableSnapshotId(-1L)
                                                .setLogStartOffset(0L)
                                                .setLogEndOffset(0L))
                                .getLogDeletionVector())
                .isNull();
    }

    @Test
    void testToDeletionVectorsRejectsDuplicateDataFile() {
        GetDeletionVectorsResponse response =
                new GetDeletionVectorsResponse()
                        .setReadableSnapshotId(7L)
                        .setLogStartOffset(5L)
                        .setLogEndOffset(20L);
        response.addLakeDvEntry()
                .setFilePath("data-1.parquet")
                .setDeletedPositionsBitmap(new byte[] {3});
        response.addLakeDvEntry()
                .setFilePath("data-1.parquet")
                .setDeletedPositionsBitmap(new byte[] {4});

        assertThatThrownBy(() -> ClientRpcMessageUtils.toDeletionVectors(response))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("data-1.parquet");
    }

    @Test
    void testToCommitConsumerOffsetsErrors() {
        CommitConsumerOffsetsResponse response = new CommitConsumerOffsetsResponse();
        response.addTable().setTableId(1L).addBucket().setBucketId(0);
        response.addTable()
                .setTableId(1L)
                .addBucket()
                .setPartitionId(2L)
                .setBucketId(1)
                .setErrorCode(Errors.CONSUMER_GROUP_ID_NOT_FOUND.code())
                .setErrorMessage("group not found");

        Map<TableBucket, ApiError> errors =
                ClientRpcMessageUtils.toCommitConsumerOffsetsErrors(response);
        assertThat(errors.get(new TableBucket(1L, null, 0)).isSuccess()).isTrue();
        ApiError failure = errors.get(new TableBucket(1L, 2L, 1));
        assertThat(failure.error()).isEqualTo(Errors.CONSUMER_GROUP_ID_NOT_FOUND);
        assertThat(failure.exception())
                .isInstanceOf(ConsumerGroupIdNotFoundException.class)
                .hasMessage("group not found");
    }

    @Test
    void testMakePutKvRequestWithConsistentMergeMode() throws Exception {
        // Create two batches with same mergeMode (DEFAULT)
        KvWriteBatch batch1 = createKvWriteBatch(0, MergeMode.DEFAULT);
        KvWriteBatch batch2 = createKvWriteBatch(1, MergeMode.DEFAULT);

        List<ReadyWriteBatch> readyBatches =
                Arrays.asList(
                        new ReadyWriteBatch(new TableBucket(TABLE_ID, 0), batch1),
                        new ReadyWriteBatch(new TableBucket(TABLE_ID, 1), batch2));

        // Should succeed without exception
        PutKvRequest request =
                ClientRpcMessageUtils.makePutKvRequest(TABLE_ID, ACKS, TIMEOUT_MS, readyBatches);

        // Verify mergeMode is set correctly in request
        assertThat(request.hasAggMode()).isTrue();
        assertThat(request.getAggMode()).isEqualTo(MergeMode.DEFAULT.getProtoValue());
    }

    @Test
    void testMakePutKvRequestWithOverwriteMode() throws Exception {
        // Create batches with OVERWRITE mode
        KvWriteBatch batch1 = createKvWriteBatch(0, MergeMode.OVERWRITE);
        KvWriteBatch batch2 = createKvWriteBatch(1, MergeMode.OVERWRITE);

        List<ReadyWriteBatch> readyBatches =
                Arrays.asList(
                        new ReadyWriteBatch(new TableBucket(TABLE_ID, 0), batch1),
                        new ReadyWriteBatch(new TableBucket(TABLE_ID, 1), batch2));

        PutKvRequest request =
                ClientRpcMessageUtils.makePutKvRequest(TABLE_ID, ACKS, TIMEOUT_MS, readyBatches);

        // Verify OVERWRITE mode is set correctly
        assertThat(request.hasAggMode()).isTrue();
        assertThat(request.getAggMode()).isEqualTo(MergeMode.OVERWRITE.getProtoValue());
    }

    @Test
    void testMakePutKvRequestWithInconsistentMergeMode() throws Exception {
        // Create batches with different mergeModes
        KvWriteBatch defaultBatch = createKvWriteBatch(0, MergeMode.DEFAULT);
        KvWriteBatch overwriteBatch = createKvWriteBatch(1, MergeMode.OVERWRITE);

        List<ReadyWriteBatch> readyBatches =
                Arrays.asList(
                        new ReadyWriteBatch(new TableBucket(TABLE_ID, 0), defaultBatch),
                        new ReadyWriteBatch(new TableBucket(TABLE_ID, 1), overwriteBatch));

        // Should throw exception due to inconsistent mergeMode
        assertThatThrownBy(
                        () ->
                                ClientRpcMessageUtils.makePutKvRequest(
                                        TABLE_ID, ACKS, TIMEOUT_MS, readyBatches))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "All the write batches to make put kv request should have the same mergeMode")
                .hasMessageContaining("DEFAULT")
                .hasMessageContaining("OVERWRITE");
    }

    @Test
    void testMakePutKvRequestWithSingleBatch() throws Exception {
        // Single batch should always succeed
        KvWriteBatch batch = createKvWriteBatch(0, MergeMode.OVERWRITE);

        List<ReadyWriteBatch> readyBatches =
                Collections.singletonList(new ReadyWriteBatch(new TableBucket(TABLE_ID, 0), batch));

        PutKvRequest request =
                ClientRpcMessageUtils.makePutKvRequest(TABLE_ID, ACKS, TIMEOUT_MS, readyBatches);

        assertThat(request.getAggMode()).isEqualTo(MergeMode.OVERWRITE.getProtoValue());
    }

    @Test
    void testAlterTablePreservesOrderAndLegacyAddEncoding() {
        AlterTableRequest request =
                ClientRpcMessageUtils.makeAlterTableRequest(
                        DATA1_TABLE_PATH_PK,
                        Arrays.asList(
                                TableChange.modifyColumn("p.b", DataTypes.BIGINT(), null, null),
                                TableChange.renameColumn("p.b", "amount"),
                                TableChange.modifyColumn("c", DataTypes.DOUBLE(), null, null)),
                        false);
        List<TableChange> changes = ServerRpcMessageUtils.toAlterTableSchemaChanges(request);
        assertThat(((TableChange.ModifyColumn) changes.get(0)).getName()).isEqualTo("p.b");
        assertThat(((TableChange.RenameColumn) changes.get(1)).getNewColumnName())
                .isEqualTo("amount");
        assertThat(((TableChange.ModifyColumn) changes.get(2)).getName()).isEqualTo("c");

        AlterTableRequest add =
                ClientRpcMessageUtils.makeAlterTableRequest(
                        DATA1_TABLE_PATH_PK,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "x",
                                        DataTypes.INT(),
                                        null,
                                        TableChange.ColumnPosition.after("a"))),
                        false);
        assertThat(add.getAddColumnAt(0).getColumnPositionType()).isZero();
        TableChange.AddColumn decoded =
                (TableChange.AddColumn) ServerRpcMessageUtils.toAlterTableSchemaChanges(add).get(0);
        assertThat(((TableChange.After) decoded.getPosition()).columnName()).isEqualTo("a");
    }

    @Test
    void testMakeAlterTableRequestWithBucketCountChange() {
        AlterTableRequest request =
                ClientRpcMessageUtils.makeAlterTableRequest(
                        DATA1_TABLE_PATH_PK,
                        Collections.singletonList(TableChange.modifyBucketCount(8)),
                        false);

        assertThat(request.hasModifyBucketCount()).isTrue();
        assertThat(request.getModifyBucketCount().getNewBucketCount()).isEqualTo(8);
        assertThat(request.getConfigChangesList()).isEmpty();
    }

    @Test
    void testToPartitionInfosParsesBucketCount() {
        // one partition with bucket_count set, one without (simulating an old cluster / old
        // partition that did not persist per-partition bucket count)
        ListPartitionInfosResponse response =
                new ListPartitionInfosResponse()
                        .addAllPartitionsInfos(
                                Arrays.asList(
                                        makePbPartitionInfo(1L, "20240101", "file://dir1", 8),
                                        makePbPartitionInfo(2L, "20240102", null, null)));

        List<PartitionInfo> partitionInfos = ClientRpcMessageUtils.toPartitionInfos(response, 4);

        assertThat(partitionInfos).hasSize(2);

        PartitionInfo withBucketCount = partitionInfos.get(0);
        assertThat(withBucketCount.getPartitionId()).isEqualTo(1L);
        assertThat(withBucketCount.getPartitionName()).isEqualTo("20240101");
        assertThat(withBucketCount.getRemoteDataDir()).isEqualTo("file://dir1");
        assertThat(withBucketCount.getBucketCount()).isEqualTo(8);

        // backward compatibility: missing bucket_count must resolve to the given table-level
        // default, not the proto default 0
        PartitionInfo withoutBucketCount = partitionInfos.get(1);
        assertThat(withoutBucketCount.getPartitionId()).isEqualTo(2L);
        assertThat(withoutBucketCount.getPartitionName()).isEqualTo("20240102");
        assertThat(withoutBucketCount.getRemoteDataDir()).isNull();
        assertThat(withoutBucketCount.getBucketCount()).isEqualTo(4);
    }

    private static PbPartitionInfo makePbPartitionInfo(
            long partitionId,
            String partitionValue,
            @Nullable String remoteDataDir,
            @Nullable Integer bucketCount) {
        PbPartitionSpec partitionSpec = new PbPartitionSpec();
        PbKeyValue keyValue = new PbKeyValue().setKey("dt").setValue(partitionValue);
        partitionSpec.addAllPartitionKeyValues(Collections.singletonList(keyValue));

        PbPartitionInfo pbPartitionInfo =
                new PbPartitionInfo().setPartitionId(partitionId).setPartitionSpec(partitionSpec);
        if (remoteDataDir != null) {
            pbPartitionInfo.setRemoteDataDir(remoteDataDir);
        }
        if (bucketCount != null) {
            pbPartitionInfo.setBucketCount(bucketCount);
        }
        return pbPartitionInfo;
    }

    @Test
    void testToBucketInfos() {
        DescribeBucketsResponse response = new DescribeBucketsResponse().setTableId(10L);
        response.setTablePath().setDatabaseName("db").setTableName("table");
        PbBucketInfo tableBucket = response.addBucketInfo().setBucketId(0).setLeaderId(1);
        tableBucket.setLeaderEpoch(7);
        tableBucket.setBucketEpoch(8);
        tableBucket.addReplicaId(1);
        tableBucket.addReplicaId(2);
        tableBucket.addReplicaId(3);
        tableBucket.addIsr(1);
        tableBucket.addIsr(3);

        PbBucketInfo partitionBucket = response.addBucketInfo().setBucketId(1);
        partitionBucket.setPartitionId(100L).setPartitionName("p1");
        partitionBucket.addReplicaId(2);
        partitionBucket.addReplicaId(3);

        List<BucketInfo> bucketInfos = ClientRpcMessageUtils.toBucketInfos(response);

        assertThat(bucketInfos).hasSize(2);
        BucketInfo tableBucketInfo = bucketInfos.get(0);
        assertThat(tableBucketInfo.getTablePath()).isEqualTo(TablePath.of("db", "table"));
        assertThat(tableBucketInfo.getTableId()).isEqualTo(10L);
        assertThat(tableBucketInfo.getPartitionId()).isEmpty();
        assertThat(tableBucketInfo.getPartitionName()).isNull();
        assertThat(tableBucketInfo.getBucketId()).isEqualTo(0);
        assertThat(tableBucketInfo.getLeaderId()).hasValue(1);
        assertThat(tableBucketInfo.getLeaderEpoch()).hasValue(7);
        assertThat(tableBucketInfo.getBucketEpoch()).hasValue(8);
        assertThat(tableBucketInfo.getReplicas()).containsExactly(1, 2, 3);
        assertThat(tableBucketInfo.getIsr()).containsExactly(1, 3);

        BucketInfo partitionBucketInfo = bucketInfos.get(1);
        assertThat(partitionBucketInfo.getTablePath()).isEqualTo(TablePath.of("db", "table"));
        assertThat(partitionBucketInfo.getPartitionId()).hasValue(100L);
        assertThat(partitionBucketInfo.getPartitionName()).isEqualTo("p1");
        assertThat(partitionBucketInfo.getBucketId()).isEqualTo(1);
        assertThat(partitionBucketInfo.getLeaderId()).isEmpty();
        assertThat(partitionBucketInfo.getLeaderEpoch()).isEmpty();
        assertThat(partitionBucketInfo.getBucketEpoch()).isEmpty();
        assertThat(partitionBucketInfo.getReplicas()).containsExactly(2, 3);
        assertThat(partitionBucketInfo.getIsr()).isEmpty();
    }

    private KvWriteBatch createKvWriteBatch(int bucketId, MergeMode mergeMode) throws Exception {
        MemorySegment segment = MemorySegment.allocateHeapMemory(1024);
        PreAllocatedPagedOutputView outputView =
                new PreAllocatedPagedOutputView(Collections.singletonList(segment));
        return new KvWriteBatch(
                DATA1_TABLE_ID_PK,
                bucketId,
                DATA1_TABLE_INFO_PK.getNumBuckets(),
                PhysicalTablePath.of(DATA1_TABLE_PATH_PK),
                DATA1_TABLE_INFO_PK.getSchemaId(),
                KvFormat.COMPACTED,
                Integer.MAX_VALUE,
                outputView,
                null,
                mergeMode,
                false,
                false,
                System.currentTimeMillis());
    }
}
