/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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

package org.apache.fluss.server.utils;

import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DropAclsResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.ListAclsResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.LookupResponse;
import org.apache.fluss.rpc.messages.PbAclInfo;
import org.apache.fluss.rpc.messages.PbBucketMetadata;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbDeletedGroup;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbListedGroup;
import org.apache.fluss.rpc.messages.PbPartitionMetadata;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.PbPutKvReqForBucket;
import org.apache.fluss.rpc.messages.PbPutKvRespForBucket;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.messages.PbVariantFieldProjection;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.util.CommonRpcMessageUtils;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.fluss.server.authorizer.AclDeleteResult;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.ProduceLogDataForBucket;
import org.apache.fluss.server.entity.PutKvDataForBucket;
import org.apache.fluss.server.log.FetchReaderContext;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetAndMetadata;
import org.apache.fluss.utils.FlussPaths;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA_1_WITH_KEY_AND_VALUE;
import static org.apache.fluss.server.metadata.BucketMetadata.NO_LEADER_ISR_STATE_EPOCH;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getUpdateMetadataRequestData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link ServerRpcMessageUtils}. */
class ServerRpcMessageUtilsTest {

    @Test
    void testRejectIncompleteOrInvalidSchemaChangeOrder() {
        AlterTableRequest request = new AlterTableRequest();
        request.addSchemaChangeOrder(5);
        request.addDropColumn().setColumnName("x");
        request.addRenameColumn().setOldColumnName("x").setNewColumnName("y");
        assertThatThrownBy(() -> ServerRpcMessageUtils.toAlterTableSchemaChanges(request))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Incomplete schema change order");
        request.addSchemaChangeOrder(5);
        assertThatThrownBy(() -> ServerRpcMessageUtils.toAlterTableSchemaChanges(request))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Invalid schema change order");
    }

    @Test
    void testLegacyRequestCannotAddNestedField() {
        AlterTableRequest request = new AlterTableRequest();
        request.addAddColumn().setColumnName("user.age").setColumnPositionType(0);
        assertThatThrownBy(() -> ServerRpcMessageUtils.toAlterTableSchemaChanges(request))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("only top-level ADD COLUMN LAST");
    }

    @Test
    void testPartitionTombstonesRemainInternalMetadata() {
        PartitionTombstone[] snapshots = {
            null, PartitionTombstone.EMPTY, PartitionTombstone.EMPTY.withDeletedPartition(1L << 40)
        };
        for (PartitionTombstone snapshot : snapshots) {
            TableMetadata table =
                    new TableMetadata(DATA1_TABLE_INFO, Collections.emptyList(), false, snapshot);
            PbTableMetadata publicMetadata =
                    ServerRpcMessageUtils.buildMetadataResponse(
                                    null,
                                    Collections.emptySet(),
                                    Collections.singletonList(table),
                                    Collections.emptyList())
                            .getTableMetadatasList()
                            .get(0);
            PbTableMetadata internalMetadata =
                    makeUpdateMetadataRequest(
                                    null,
                                    null,
                                    Collections.emptySet(),
                                    Collections.singletonList(table),
                                    Collections.emptyList())
                            .getTableMetadatasList()
                            .get(0);
            assertThat(publicMetadata.hasDeletedPartitionIdsBitmap()).isFalse();
            assertThat(internalMetadata.hasDeletedPartitionIdsBitmap()).isEqualTo(snapshot != null);
            assertThat(publicMetadata.getTableJson()).isEqualTo(internalMetadata.getTableJson());
            if (snapshot != null) {
                assertThat(
                                PartitionTombstone.fromBitmapBytes(
                                        internalMetadata.getDeletedPartitionIdsBitmap()))
                        .isEqualTo(snapshot);
            }
        }
    }

    @Test
    void testUnknownPartitionCountRemainsAbsentOnWire() {
        PartitionMetadata partition =
                new PartitionMetadata(
                        1,
                        "p",
                        2,
                        Collections.singletonList(
                                new BucketMetadata(0, null, null, Collections.emptyList())),
                        null);
        UpdateMetadataRequest request =
                makeUpdateMetadataRequest(
                        null,
                        null,
                        Collections.emptySet(),
                        Collections.emptyList(),
                        Collections.singletonList(partition));
        assertThat(request.getPartitionMetadatasList().get(0).hasBucketCount()).isFalse();
    }

    @Test
    void testCommitConsumerOffsetsRequestKeepsLastOffsetPerBucket() {
        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId("group-1");
        request.addTable().setTableId(2L).addBucket().setBucketId(1).setOffset(40L);
        request.addTable()
                .setTableId(2L)
                .addBucket()
                .setBucketId(1)
                .setOffset(30L)
                .setMetadata("last");

        TableBucket bucket = new TableBucket(2L, 1);
        assertThat(ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .containsOnly(entry(bucket, new ConsumerOffsetAndMetadata(30L, "last")));
    }

    @Test
    void testCommitConsumerOffsetsRequestRejectsNegativeOffset() {
        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId("group-1");
        request.addTable().setTableId(2L).addBucket().setBucketId(1).setOffset(-1L);

        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("offset");

        request.getTableAt(0).addBucket().setBucketId(1).setOffset(0L);
        assertThat(ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .containsOnly(
                        entry(new TableBucket(2L, 1), new ConsumerOffsetAndMetadata(0L, null)));

        request.getTableAt(0).getBucketAt(1).setOffset(-2L);
        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("offset");
    }

    @Test
    void testCommitConsumerOffsetsRequestRejectsReservedPartitionId() {
        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId("group-1");
        request.addTable()
                .setTableId(2L)
                .addBucket()
                .setBucketId(1)
                .setPartitionId(-1L)
                .setOffset(10L);

        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("partition_id=-1")
                .hasMessageContaining("omit partition_id");
    }

    @Test
    void testDecodeGetConsumerOffsetsRequest() {
        GetConsumerOffsetsRequest allOffsets =
                new GetConsumerOffsetsRequest().setGroupId("group-1").setAllOffsets(true);
        assertThat(ServerRpcMessageUtils.decodeGetConsumerOffsetsRequest(allOffsets)).isNull();

        GetConsumerOffsetsRequest empty =
                new GetConsumerOffsetsRequest().setGroupId("group-1").setAllOffsets(false);
        assertThat(ServerRpcMessageUtils.decodeGetConsumerOffsetsRequest(empty)).isEmpty();

        PbGetConsumerOffsetsRequestBucket bucket =
                new PbGetConsumerOffsetsRequestBucket().setBucketId(2);
        PbGetConsumerOffsetsRequestTable table =
                new PbGetConsumerOffsetsRequestTable()
                        .setTableId(3L)
                        .addAllBuckets(Collections.singletonList(bucket));
        GetConsumerOffsetsRequest selected =
                new GetConsumerOffsetsRequest()
                        .setGroupId("group-1")
                        .setAllOffsets(false)
                        .addAllTables(Collections.singletonList(table));
        assertThat(ServerRpcMessageUtils.decodeGetConsumerOffsetsRequest(selected))
                .containsExactly(new TableBucket(3L, 2));
    }

    @Test
    void testGetConsumerOffsetsRequestRejectsReservedPartitionId() {
        GetConsumerOffsetsRequest request = new GetConsumerOffsetsRequest().setGroupId("group-1");
        request.addTable().setTableId(2L).addBucket().setBucketId(1).setPartitionId(-1L);

        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeGetConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("partition_id=-1")
                .hasMessageContaining("omit partition_id");
    }

    @Test
    void testGetConsumerOffsetsRequestRejectsInvalidCombinations() {
        PbGetConsumerOffsetsRequestBucket bucket =
                new PbGetConsumerOffsetsRequestBucket().setBucketId(2);
        PbGetConsumerOffsetsRequestTable table =
                new PbGetConsumerOffsetsRequestTable()
                        .setTableId(3L)
                        .addAllBuckets(Arrays.asList(bucket, bucket));

        GetConsumerOffsetsRequest allOffsetsWithBuckets =
                new GetConsumerOffsetsRequest()
                        .setGroupId("group-1")
                        .setAllOffsets(true)
                        .addAllTables(Collections.singletonList(table));
        assertThatThrownBy(
                        () ->
                                ServerRpcMessageUtils.decodeGetConsumerOffsetsRequest(
                                        allOffsetsWithBuckets))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("all_offsets");

        GetConsumerOffsetsRequest duplicateBuckets =
                new GetConsumerOffsetsRequest()
                        .setGroupId("group-1")
                        .setAllOffsets(false)
                        .addAllTables(Collections.singletonList(table));
        assertThatThrownBy(
                        () ->
                                ServerRpcMessageUtils.decodeGetConsumerOffsetsRequest(
                                        duplicateBuckets))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Duplicate table bucket");
    }

    @Test
    void testBuildGetConsumerOffsetsResponsePreservesOrderAndRequiredMetadata() {
        TableBucket committedBucket = new TableBucket(2L, 3);
        TableBucket missingBucket = new TableBucket(2L, 1);
        Map<TableBucket, ConsumerOffsetAndMetadata> offsets = new LinkedHashMap<>();
        offsets.put(committedBucket, new ConsumerOffsetAndMetadata(42L, "metadata"));
        offsets.put(missingBucket, null);

        GetConsumerOffsetsResponse response =
                ServerRpcMessageUtils.makeGetConsumerOffsetsResponse(offsets);

        List<PbGetConsumerOffsetsResponseBucket> buckets =
                response.getTablesList().get(0).getBucketsList();
        assertThat(buckets)
                .extracting(PbGetConsumerOffsetsResponseBucket::getBucketId)
                .containsExactly(3, 1);
        assertThat(buckets.get(0).getOffset()).isEqualTo(42L);
        assertThat(buckets.get(0).getMetadata()).isEqualTo("metadata");
        assertThat(buckets.get(1).hasOffset()).isFalse();
        assertThat(buckets.get(1).hasMetadata()).isFalse();
    }

    @Test
    void testMakeListConsumerGroupsResponsePreservesOrder() {
        ListConsumerGroupsResponse response =
                ServerRpcMessageUtils.makeListConsumerGroupsResponse(
                        Arrays.asList("group-b", "group-a"));
        assertThat(response.getGroupsList())
                .extracting(PbListedGroup::getGroupId)
                .containsExactly("group-b", "group-a");
    }

    @Test
    void testDecodeDeleteConsumerOffsetsRequestRejectsDuplicateBucket() {
        PbDeleteConsumerOffsetsRequestBucket bucket =
                new PbDeleteConsumerOffsetsRequestBucket().setBucketId(2);
        PbDeleteConsumerOffsetsRequestTable table =
                new PbDeleteConsumerOffsetsRequestTable()
                        .setTableId(3L)
                        .addAllBuckets(Arrays.asList(bucket, bucket));
        DeleteConsumerOffsetsRequest request =
                new DeleteConsumerOffsetsRequest()
                        .setGroupId("group-1")
                        .addAllTables(Collections.singletonList(table));

        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeDeleteConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Duplicate table bucket");
    }

    @Test
    void testDeleteConsumerOffsetsRequestRejectsReservedPartitionId() {
        DeleteConsumerOffsetsRequest request =
                new DeleteConsumerOffsetsRequest().setGroupId("group-1");
        PbDeleteConsumerOffsetsRequestBucket bucket =
                request.addTable().setTableId(2L).addBucket().setBucketId(1);
        assertThat(ServerRpcMessageUtils.decodeDeleteConsumerOffsetsRequest(request))
                .containsExactly(new TableBucket(2L, 1));

        bucket.setPartitionId(-1L);

        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeDeleteConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("partition_id=-1")
                .hasMessageContaining("omit partition_id");
    }

    @Test
    void testMakeDeleteConsumerGroupsResponseReturnsAllResults() {
        Map<String, Errors> results = new HashMap<>();
        results.put("group-b", Errors.NONE);
        results.put("group-a", Errors.CONSUMER_GROUP_ID_NOT_FOUND);

        DeleteConsumerGroupsResponse response =
                ServerRpcMessageUtils.makeDeleteConsumerGroupsResponse(results);
        List<PbDeletedGroup> groups = response.getGroupsList();
        assertThat(groups)
                .extracting(PbDeletedGroup::getGroupId)
                .containsExactlyInAnyOrder("group-a", "group-b");
        assertThat(groups)
                .anySatisfy(
                        group -> {
                            assertThat(group.getGroupId()).isEqualTo("group-b");
                            assertThat(group.hasErrorCode()).isFalse();
                        });
        assertThat(groups)
                .anySatisfy(
                        group -> {
                            assertThat(group.getGroupId()).isEqualTo("group-a");
                            assertThat(group.getErrorCode())
                                    .isEqualTo(Errors.CONSUMER_GROUP_ID_NOT_FOUND.code());
                        });
    }

    @Test
    void testMakeDeleteConsumerOffsetsResponseReportsEveryRequestedBucket() {
        TableBucket successful = new TableBucket(2L, 3);
        TableBucket missing = new TableBucket(2L, 1);
        TableBucket failed = new TableBucket(2L, 5);
        Map<TableBucket, Errors> bucketErrors = new LinkedHashMap<>();
        bucketErrors.put(successful, Errors.NONE);
        bucketErrors.put(missing, Errors.NONE);
        bucketErrors.put(failed, Errors.NOT_CONSUMER_GROUP_OWNER);

        DeleteConsumerOffsetsResponse response =
                ServerRpcMessageUtils.makeDeleteConsumerOffsetsResponse(bucketErrors);

        assertThat(response.getTablesList().get(0).getBucketsList())
                .extracting(bucket -> bucket.getBucketId())
                .containsExactly(3, 1, 5);
        assertThat(response.getTablesList().get(0).getBucketsList().get(0).hasErrorCode())
                .isFalse();
        assertThat(response.getTablesList().get(0).getBucketsList().get(1).hasErrorCode())
                .isFalse();
        assertThat(response.getTablesList().get(0).getBucketsList().get(2).getErrorCode())
                .isEqualTo(Errors.NOT_CONSUMER_GROUP_OWNER.code());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCommitConsumerOffsetsRequestRejectsPartitionSentinelAlias(boolean sentinelFirst) {
        PbCommitConsumerOffsetsRequestBucket absentPartition =
                new PbCommitConsumerOffsetsRequestBucket().setBucketId(1).setOffset(10L);
        PbCommitConsumerOffsetsRequestBucket sentinelPartition =
                new PbCommitConsumerOffsetsRequestBucket()
                        .setBucketId(1)
                        .setPartitionId(-1L)
                        .setOffset(20L);
        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId("group-1");
        request.addTable()
                .setTableId(2L)
                .addAllBuckets(
                        sentinelFirst
                                ? Arrays.asList(sentinelPartition, absentPartition)
                                : Arrays.asList(absentPartition, sentinelPartition));

        assertThatThrownBy(() -> ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("partition_id=-1");
    }

    @Test
    void testCommitConsumerOffsetsRequestPreservesDistinctPartitions() {
        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId("group-1");
        request.addTable().setTableId(2L).addBucket().setBucketId(1).setOffset(10L);
        PbCommitConsumerOffsetsRequestTable table = request.addTable().setTableId(3L);
        table.addBucket().setBucketId(1).setPartitionId(100L).setOffset(20L);
        table.addBucket().setBucketId(1).setPartitionId(101L).setOffset(30L);

        assertThat(ServerRpcMessageUtils.decodeCommitConsumerOffsetsRequest(request))
                .containsOnly(
                        entry(new TableBucket(2L, 1), new ConsumerOffsetAndMetadata(10L, null)),
                        entry(
                                new TableBucket(3L, 100L, 1),
                                new ConsumerOffsetAndMetadata(20L, null)),
                        entry(
                                new TableBucket(3L, 101L, 1),
                                new ConsumerOffsetAndMetadata(30L, null)));
    }

    @Test
    void testCommitConsumerOffsetsResponseGroupsBucketResultsByTable() {
        Map<TableBucket, Errors> results = new HashMap<>();
        results.put(new TableBucket(2L, 3), Errors.NONE);
        results.put(new TableBucket(2L, 1), Errors.NOT_CONSUMER_GROUP_OWNER);
        results.put(new TableBucket(1L, 2), Errors.NONE);

        CommitConsumerOffsetsResponse response =
                ServerRpcMessageUtils.makeCommitConsumerOffsetsResponse(results);

        List<PbCommitConsumerOffsetsResponseTable> tables = response.getTablesList();
        assertThat(tables)
                .extracting(PbCommitConsumerOffsetsResponseTable::getTableId)
                .containsExactlyInAnyOrder(2L, 1L);
        Map<TableBucket, Errors> bucketResults = new HashMap<>();
        for (PbCommitConsumerOffsetsResponseTable table : tables) {
            for (PbCommitConsumerOffsetsResponseBucket bucket : table.getBucketsList()) {
                TableBucket key = new TableBucket(table.getTableId(), bucket.getBucketId());
                Errors error =
                        bucket.hasErrorCode() ? Errors.forCode(bucket.getErrorCode()) : Errors.NONE;
                assertThat(bucket.hasErrorCode()).isEqualTo(error != Errors.NONE);
                assertThat(bucketResults.put(key, error)).isNull();
            }
        }
        assertThat(bucketResults).isEqualTo(results);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFetchLogResponsePreservesRemoteLogTabletDir(boolean partitioned) {
        TablePath tablePath = TablePath.of("db", "table");
        PhysicalTablePath physicalPath =
                PhysicalTablePath.of(tablePath, partitioned ? "dt=2026-10-10" : null);
        TableBucket bucket = new TableBucket(1L, partitioned ? 2L : null, 0);
        for (String root :
                Arrays.asList(
                        "file:/tmp/remote/log", "s3://bucket/log", "s3://bucket/nested/log")) {
            FsPath remoteLogDir = new FsPath(root);
            FsPath tabletDir = FlussPaths.remoteLogTabletDir(remoteLogDir, physicalPath, bucket);
            RemoteLogSegment segment =
                    RemoteLogSegment.Builder.builder()
                            .physicalTablePath(physicalPath)
                            .tableBucket(bucket)
                            .remoteLogSegmentId(UUID.randomUUID())
                            .remoteLogStartOffset(0L)
                            .remoteLogEndOffset(10L)
                            .maxTimestamp(100L)
                            .segmentSizeInBytes(1024)
                            .build();
            FetchLogResponse response =
                    ServerRpcMessageUtils.makeFetchLogResponse(
                            Collections.singletonMap(
                                    bucket,
                                    FetchLogResultForBucket.remote(
                                            bucket,
                                            new RemoteLogFetchInfo(
                                                    tabletDir.toString(),
                                                    physicalPath.getPartitionName(),
                                                    Collections.singletonList(segment),
                                                    0),
                                            10L)));
            RemoteLogFetchInfo decoded =
                    CommonRpcMessageUtils.getFetchLogResultForBucket(
                                    bucket,
                                    tablePath,
                                    response.getTablesRespsList()
                                            .get(0)
                                            .getBucketsRespsList()
                                            .get(0))
                            .remoteLogFetchInfo();
            assertThat(decoded.remoteLogTabletDir()).isEqualTo(tabletDir.toString());
            assertThat(decoded.remoteLogSegmentList()).containsExactly(segment);
        }
    }

    @Test
    void testFetchLogRequestPreservesInterleavedBucketOrder() {
        FetchLogRequest request = new FetchLogRequest();
        request.addAllTablesReqs(
                Arrays.asList(
                        fetchTableRequest(1L, 1),
                        fetchTableRequest(2L, 0),
                        fetchTableRequest(1L, 0)));

        assertThat(ServerRpcMessageUtils.getFetchLogData(request).keySet())
                .containsExactly(
                        new TableBucket(1L, 1), new TableBucket(2L, 0), new TableBucket(1L, 0));
    }

    @Test
    void testFetchLogVariantFieldHints() {
        FetchLogRequest request = new FetchLogRequest();
        PbFetchLogReqForTable table = fetchTableRequest(10, 0);
        table.setProjectionPushdownEnabled(true).setProjectedFields(new int[] {1, 3});
        table.addVariantFieldProjection()
                .setColumnIndex(3)
                .addAllFieldNames(Arrays.asList("x", "y", "z"));
        request.addAllTablesReqs(Collections.singletonList(table));
        FetchReqInfo decoded =
                ServerRpcMessageUtils.getFetchLogData(request).get(new TableBucket(10, 0));
        assertThat(decoded.getProjectFields()).containsExactly(1, 3);
        assertThat(decoded.getVariantFields()).containsEntry(3, Arrays.asList("x", "y", "z"));
        request.getTablesReqAt(0).clearVariantFieldProjections();
        assertThat(decoded.getVariantFields()).containsEntry(3, Arrays.asList("x", "y", "z"));
    }

    @Test
    void testFieldIdSelectionIsIndependentOfPhysicalPushdown() {
        for (boolean pushdown : new boolean[] {false, true}) {
            FetchLogRequest request = new FetchLogRequest();
            PbFetchLogReqForTable table =
                    request.addTablesReq()
                            .copyFrom(fetchTableRequest(10, 0))
                            .setReaderSchemaId(2)
                            .setProjectionPushdownEnabled(pushdown);
            for (int[] ids : new int[][] {null, {}, {4, 2, 4}}) {
                if (ids != null) {
                    table.setProjection().setProjectedFieldIds(ids);
                }
                FetchReqInfo decoded =
                        ServerRpcMessageUtils.getFetchLogData(request).get(new TableBucket(10, 0));
                assertThat(decoded.getReader()).isEqualTo(new FetchReaderContext(2, ids, pushdown));
                assertThat(decoded.getProjectFields()).isNull();
                assertThat(decoded.isProjectionPushdownEnabled()).isEqualTo(pushdown);
            }
        }
    }

    @Test
    void testRejectAmbiguousFieldIdSelections() {
        FetchLogRequest request = new FetchLogRequest();
        PbFetchLogReqForTable table = request.addTablesReq().copyFrom(fetchTableRequest(10, 0));
        table.setProjection();
        assertThatThrownBy(() -> ServerRpcMessageUtils.getFetchLogData(request))
                .isInstanceOf(InvalidColumnProjectionException.class)
                .hasMessageContaining("requires reader_schema_id");
        table.setReaderSchemaId(2).setProjectedFields(new int[] {1});
        assertThatThrownBy(() -> ServerRpcMessageUtils.getFetchLogData(request))
                .isInstanceOf(InvalidColumnProjectionException.class)
                .hasMessageContaining("positional projected_fields");
        table.clearProjectedFields().setReaderSchemaId(-1);
        assertThatThrownBy(() -> ServerRpcMessageUtils.getFetchLogData(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Invalid reader_schema_id");
    }

    @Test
    void testInvalidVariantFieldHints() {
        for (int invalidCase = 0; invalidCase < 4; invalidCase++) {
            FetchLogRequest request = new FetchLogRequest();
            PbFetchLogReqForTable table =
                    request.addTablesReq()
                            .setTableId(10)
                            .setProjectionPushdownEnabled(invalidCase != 0)
                            .setProjectedFields(new int[] {1});
            PbVariantFieldProjection hint = table.addVariantFieldProjection();
            if (invalidCase != 1) {
                hint.setColumnIndex(1);
            }
            if (invalidCase != 2) {
                hint.addFieldName("x");
            }
            if (invalidCase == 3) {
                table.addVariantFieldProjection().setColumnIndex(1).addFieldName("y");
            }
            assertThatThrownBy(() -> ServerRpcMessageUtils.getFetchLogData(request))
                    .isInstanceOf(InvalidColumnProjectionException.class);
        }
    }

    private static PbFetchLogReqForTable fetchTableRequest(long tableId, int bucketId) {
        PbFetchLogReqForTable request =
                new PbFetchLogReqForTable().setTableId(tableId).setProjectionPushdownEnabled(false);
        request.addAllBucketsReqs(
                Collections.singletonList(
                        new PbFetchLogReqForBucket()
                                .setBucketId(bucketId)
                                .setFetchOffset(0L)
                                .setMaxFetchBytes(1024)));
        return request;
    }

    @Test
    void testAlterTableDistributionChanges() {
        AlterTableRequest request = new AlterTableRequest();
        assertThat(ServerRpcMessageUtils.toAlterTableDistributionChanges(request)).isEmpty();

        request.setModifyBucketCount().setNewBucketCount(8);
        assertThat(ServerRpcMessageUtils.toAlterTableDistributionChanges(request))
                .containsExactly(TableChange.modifyBucketCount(8));
    }

    @Test
    void testFetchLogResponsePreservesFollowerOffsets() {
        TableBucket bucket = new TableBucket(1L, 0);
        assertFetchRoundTrip(
                FetchLogResultForBucket.records(bucket, MemoryLogRecords.EMPTY, 30L, -1L, -1L),
                -1L,
                -1L);
        assertFetchRoundTrip(
                FetchLogResultForBucket.records(bucket, MemoryLogRecords.EMPTY, 30L, -1L, 10L),
                10L,
                -1L);
        assertFetchRoundTrip(
                FetchLogResultForBucket.records(
                        bucket, MemoryLogRecords.EMPTY, 30L, -1L, 0L, 0L, null),
                0L,
                0L);
        assertFetchRoundTrip(
                FetchLogResultForBucket.records(
                        bucket, MemoryLogRecords.EMPTY, 30L, -1L, 10L, 15L, null),
                10L,
                15L);
        RemoteLogFetchInfo remote =
                new RemoteLogFetchInfo("file:/tmp/log", null, Collections.emptyList(), 0);
        assertFetchRoundTrip(FetchLogResultForBucket.remote(bucket, remote, 30L), -1L, -1L);
        assertFetchRoundTrip(
                FetchLogResultForBucket.remote(bucket, remote, 30L, 8L, 12L, null), 8L, 12L);
        assertFetchRoundTrip(
                FetchLogResultForBucket.records(
                        bucket, MemoryLogRecords.EMPTY, 30L, -1L, -1L, -1L, 0L),
                -1L,
                -1L);
        assertFetchRoundTrip(
                FetchLogResultForBucket.remote(bucket, remote, 30L, -1L, -1L, 12L), -1L, -1L);
    }

    private static void assertFetchRoundTrip(
            FetchLogResultForBucket result, long expectedRetain, long expectedAck) {
        TableBucket bucket = result.getTableBucket();
        FetchLogResponse response =
                ServerRpcMessageUtils.makeFetchLogResponse(
                        Collections.singletonMap(bucket, result));
        PbFetchLogRespForBucket wire =
                response.getTablesRespsList().get(0).getBucketsRespsList().get(0);
        assertThat(wire.hasMinRetainOffset()).isEqualTo(expectedRetain >= 0);
        assertThat(wire.hasAllIndexAckedOffset()).isEqualTo(expectedAck >= 0);
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(
                        bucket, TablePath.of("db", "table"), wire);
        assertThat(decoded.fetchFromRemote()).isEqualTo(result.fetchFromRemote());
        assertThat(decoded.getHighWatermark()).isEqualTo(30L);
        assertThat(decoded.getSyncIndexWatermark()).isEqualTo(result.getSyncIndexWatermark());
        assertThat(decoded.getReadBoundaryOffset())
                .isEqualTo(
                        result.getSyncIndexWatermark() == null
                                ? 30L
                                : result.getSyncIndexWatermark());
        assertThat(decoded.getMinRetainOffset()).isEqualTo(expectedRetain);
        assertThat(decoded.getAllIndexAckedOffset()).isEqualTo(expectedAck);
    }

    @Test
    void testLookupResponseSupportsMixedValueLayouts() {
        byte[] plainValue = new byte[] {1, 0, 11, 12};
        byte[] taggedValue = new byte[] {0, 0, 0, 0, 0, 0, 0, 7, 1, 0, 21, 22};
        LookupResultForBucket result =
                new LookupResultForBucket(
                        new TableBucket(1L, 0),
                        Arrays.asList(
                                KvValueLayout.PLAIN.toValueBodySlice(plainValue),
                                KvValueLayout.TAGGED.toValueBodySlice(taggedValue)),
                        "dt=2025-01-01");

        LookupResponse response =
                ServerRpcMessageUtils.makeLookupResponse(Collections.singletonList(result));

        assertThat(response.getBucketsRespAt(0).getValuesList())
                .extracting(value -> value.getValues())
                .containsExactly(new byte[] {1, 0, 11, 12}, new byte[] {1, 0, 21, 22});
    }

    @Test
    void testHistoricalProduceLogRequestAndResponsePreserveOriginalPartitions() {
        long tableId = 1L;
        long partitionId = 2L;
        PbProduceLogReqForBucket firstBucketRequest =
                new PbProduceLogReqForBucket()
                        .setPartitionId(partitionId)
                        .setBucketId(0)
                        .setRecords(new byte[0])
                        .setOriginalPartitionName("dt=2025-01-01");
        ProduceLogRequest request =
                new ProduceLogRequest().setTableId(tableId).setAcks(1).setTimeoutMs(10_000);
        request.addAllBucketsReqs(
                Arrays.asList(
                        firstBucketRequest,
                        new PbProduceLogReqForBucket()
                                .copyFrom(firstBucketRequest)
                                .setOriginalPartitionName("dt=2025-01-02")));

        TableBucket tableBucket = new TableBucket(tableId, partitionId, 0);
        List<ProduceLogDataForBucket> decoded =
                ServerRpcMessageUtils.toProduceLogDataForBuckets(request);
        assertThat(decoded)
                .extracting(ProduceLogDataForBucket::tableBucket)
                .containsOnly(tableBucket);
        assertThat(decoded)
                .extracting(ProduceLogDataForBucket::originalPartitionName)
                .containsExactly("dt=2025-01-01", "dt=2025-01-02");

        ProduceLogResponse response =
                ServerRpcMessageUtils.makeProduceLogResponse(
                        Arrays.asList(
                                ProduceLogResultForBucket.historicalSuccess(
                                        tableBucket, 0L, 1L, "dt=2025-01-01"),
                                ProduceLogResultForBucket.historicalSuccess(
                                        tableBucket, 1L, 2L, "dt=2025-01-02")));
        assertThat(response.getBucketsRespsList())
                .extracting(PbProduceLogRespForBucket::getOriginalPartitionName)
                .containsExactly("dt=2025-01-01", "dt=2025-01-02");

        request.addAllBucketsReqs(Collections.singletonList(firstBucketRequest));
        assertThatThrownBy(() -> ServerRpcMessageUtils.toProduceLogDataForBuckets(request))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate table bucket");
    }

    @Test
    void testHistoricalPutKvRequestAndResponsePreserveOriginalPartitions() throws Exception {
        long tableId = 1L;
        long partitionId = 2L;
        KvRecordBatch records = genKvRecordBatch(DATA_1_WITH_KEY_AND_VALUE);
        PutKvRequest request = newPutKvRequest(tableId, 0, 1, records);
        PbPutKvReqForBucket bucketRequest = request.getBucketsReqsList().get(0);
        bucketRequest.setPartitionId(partitionId).setOriginalPartitionName("dt=2025-01-01");
        request.addAllBucketsReqs(
                Collections.singletonList(
                        new PbPutKvReqForBucket()
                                .copyFrom(bucketRequest)
                                .setOriginalPartitionName("dt=2025-01-02")));

        TableBucket tableBucket = new TableBucket(tableId, partitionId, 0);
        List<PutKvDataForBucket> decoded = ServerRpcMessageUtils.toPutKvDataForBuckets(request);
        assertThat(decoded).extracting(PutKvDataForBucket::tableBucket).containsOnly(tableBucket);
        assertThat(decoded)
                .extracting(PutKvDataForBucket::originalPartitionName)
                .containsExactly("dt=2025-01-01", "dt=2025-01-02");
        assertThat(decoded).extracting(PutKvDataForBucket::records).containsOnly(records);

        PutKvResponse response =
                ServerRpcMessageUtils.makePutKvResponse(
                        Arrays.asList(
                                PutKvResultForBucket.historicalSuccess(
                                        tableBucket, 1L, "dt=2025-01-01"),
                                PutKvResultForBucket.historicalSuccess(
                                        tableBucket, 2L, "dt=2025-01-02")));
        assertThat(response.getBucketsRespsList())
                .extracting(PbPutKvRespForBucket::getOriginalPartitionName)
                .containsExactly("dt=2025-01-01", "dt=2025-01-02");

        request.addAllBucketsReqs(
                Collections.singletonList(new PbPutKvReqForBucket().copyFrom(bucketRequest)));
        assertThatThrownBy(() -> ServerRpcMessageUtils.toPutKvDataForBuckets(request))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate table bucket");
    }

    @Test
    void testAuthoritativeBucketMetadataTableAndPartitionRoundTrip() {
        List<BucketMetadata> bucketMetadata =
                Arrays.asList(
                        new BucketMetadata(0, 1, 2, Arrays.asList(1, 2, 3), Arrays.asList(1, 2), 3),
                        new BucketMetadata(
                                1,
                                null,
                                null,
                                Arrays.asList(1, 2, 3),
                                Collections.emptyList(),
                                NO_LEADER_ISR_STATE_EPOCH),
                        new BucketMetadata(
                                2, 2, 4, Arrays.asList(2, 3), Collections.emptyList(), 5));
        TableMetadata tableMetadata = new TableMetadata(DATA1_TABLE_INFO, bucketMetadata);
        PartitionMetadata partitionMetadata =
                new PartitionMetadata(
                        DATA1_TABLE_INFO.getTableId(), "p1", 10L, bucketMetadata, null);

        UpdateMetadataRequest request =
                makeUpdateMetadataRequest(
                        null,
                        null,
                        Collections.emptySet(),
                        Collections.singletonList(tableMetadata),
                        Collections.singletonList(partitionMetadata));

        PbTableMetadata pbTableMetadata = request.getTableMetadatasList().get(0);
        assertThat(pbTableMetadata.getBucketCount()).isEqualTo(DATA1_TABLE_INFO.getNumBuckets());
        assertAuthoritativeWireMetadata(pbTableMetadata.getBucketMetadatasList());
        PbPartitionMetadata pbPartitionMetadata = request.getPartitionMetadatasList().get(0);
        assertAuthoritativeWireMetadata(pbPartitionMetadata.getBucketMetadatasList());

        ClusterMetadata decoded = getUpdateMetadataRequestData(request);
        assertThat(decoded.getTableMetadataList().get(0).getBucketMetadataList())
                .containsExactlyElementsOf(bucketMetadata);
        assertThat(decoded.getPartitionMetadataList().get(0).getBucketMetadataList())
                .containsExactlyElementsOf(bucketMetadata);
    }

    @Test
    void testLegacyBucketMetadataRoundTripOmitsBucketEpoch() {
        BucketMetadata legacy = new BucketMetadata(0, 1, 2, Arrays.asList(1, 2, 3));
        UpdateMetadataRequest request =
                makeUpdateMetadataRequest(
                        null,
                        null,
                        Collections.emptySet(),
                        Collections.singletonList(
                                new TableMetadata(
                                        DATA1_TABLE_INFO, Collections.singletonList(legacy))),
                        Collections.emptyList());

        PbBucketMetadata pbBucketMetadata =
                request.getTableMetadatasList().get(0).getBucketMetadatasList().get(0);
        assertThat(pbBucketMetadata.hasBucketEpoch()).isFalse();
        assertThat(pbBucketMetadata.getIsrs()).isEmpty();

        BucketMetadata decoded =
                getUpdateMetadataRequestData(request)
                        .getTableMetadataList()
                        .get(0)
                        .getBucketMetadataList()
                        .get(0);
        assertThat(decoded).isEqualTo(legacy);
        assertThat(decoded.getBucketEpoch()).isNull();
    }

    @Test
    void testListAclsResponseFiltersGroupAclsForVersionZero() {
        AclBinding databaseAcl = aclBinding(Resource.database("db1"));
        AclBinding groupAcl = aclBinding(Resource.group("group1"));

        ListAclsResponse versionZero =
                ServerRpcMessageUtils.makeListAclsResponse(
                        Arrays.asList(databaseAcl, groupAcl), false);
        assertThat(versionZero.getAclsList())
                .extracting(PbAclInfo::getResourceType)
                .containsExactly((int) ResourceType.DATABASE.getCode());

        ListAclsResponse versionOne =
                ServerRpcMessageUtils.makeListAclsResponse(
                        Arrays.asList(databaseAcl, groupAcl), true);
        assertThat(versionOne.getAclsList())
                .extracting(PbAclInfo::getResourceType)
                .containsExactlyInAnyOrder(
                        (int) ResourceType.DATABASE.getCode(), (int) ResourceType.GROUP.getCode());
    }

    @Test
    void testDropAclsResponseFiltersGroupAclsForVersionZero() {
        assertThat(ApiKeys.DROP_ACLS.highestSupportedVersion).isEqualTo((short) 1);
        AclDeleteResult result =
                new AclDeleteResult(
                        Arrays.asList(
                                new AclDeleteResult.AclBindingDeleteResult(
                                        aclBinding(Resource.database("db1")), null),
                                new AclDeleteResult.AclBindingDeleteResult(
                                        aclBinding(Resource.group("group1")), null)));

        DropAclsResponse versionZero =
                ServerRpcMessageUtils.makeDropAclsResponse(
                        Collections.singletonList(result), false);
        assertThat(versionZero.getFilterResultsList())
                .singleElement()
                .satisfies(
                        filterResult ->
                                assertThat(filterResult.getMatchingAclsList())
                                        .extracting(
                                                matchingAcl ->
                                                        matchingAcl.getAcl().getResourceType())
                                        .containsExactly((int) ResourceType.DATABASE.getCode()));

        DropAclsResponse versionOne =
                ServerRpcMessageUtils.makeDropAclsResponse(Collections.singletonList(result), true);
        assertThat(versionOne.getFilterResultsList())
                .singleElement()
                .satisfies(
                        filterResult ->
                                assertThat(filterResult.getMatchingAclsList())
                                        .extracting(
                                                matchingAcl ->
                                                        matchingAcl.getAcl().getResourceType())
                                        .containsExactlyInAnyOrder(
                                                (int) ResourceType.DATABASE.getCode(),
                                                (int) ResourceType.GROUP.getCode()));
    }

    private static AclBinding aclBinding(Resource resource) {
        return new AclBinding(
                resource,
                new AccessControlEntry(
                        new FlussPrincipal("consumer", "User"),
                        "*",
                        OperationType.DESCRIBE,
                        PermissionType.ALLOW));
    }

    private static void assertAuthoritativeWireMetadata(List<PbBucketMetadata> bucketMetadata) {
        assertThat(bucketMetadata.get(0).getBucketId()).isEqualTo(0);
        assertThat(bucketMetadata.get(0).getLeaderId()).isEqualTo(1);
        assertThat(bucketMetadata.get(0).getLeaderEpoch()).isEqualTo(2);
        assertThat(bucketMetadata.get(0).getReplicaIds()).containsExactly(1, 2, 3);
        assertThat(bucketMetadata.get(0).hasBucketEpoch()).isTrue();
        assertThat(bucketMetadata.get(0).getBucketEpoch()).isEqualTo(3);
        assertThat(bucketMetadata.get(0).getIsrs()).containsExactly(1, 2);

        assertThat(bucketMetadata.get(1).hasBucketEpoch()).isTrue();
        assertThat(bucketMetadata.get(1).getBucketEpoch()).isEqualTo(NO_LEADER_ISR_STATE_EPOCH);
        assertThat(bucketMetadata.get(1).getIsrs()).isEmpty();

        assertThat(bucketMetadata.get(2).hasBucketEpoch()).isTrue();
        assertThat(bucketMetadata.get(2).getBucketEpoch()).isEqualTo(5);
        assertThat(bucketMetadata.get(2).getIsrs()).isEmpty();
    }
}
