/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.admin;

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.utils.TestingRpcClient;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.ConsumerOffsetMetadataTooLargeException;
import org.apache.fluss.exception.InvalidConsumerGroupIdException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.StaleMetadataException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DescribeClusterResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetTableInfoResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.ListPartitionInfosRequest;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.PbPartitionMetadata;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.PartitionUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlussAdmin}. */
class FlussAdminTest {

    private static final ServerNode OLD_COORDINATOR =
            new ServerNode(0, "old-coordinator", 9123, ServerType.COORDINATOR);
    private static final ServerNode TABLET_SERVER =
            new ServerNode(1, "tablet", 9124, ServerType.TABLET_SERVER);
    private static final TablePath TABLE = TablePath.of("db", "events");

    @Test
    void testListBucketOffsetsAcrossPartitions() throws Exception {
        BucketOffsetsClient client = new BucketOffsetsClient(DATA1_PARTITIONED_TABLE_DESCRIPTOR);
        MetadataUpdater updater = metadataUpdater(client, TABLET_SERVER);
        try (Admin admin = new FlussAdmin(client, updater)) {
            TableBucket first = new TableBucket(1L, 10L, 0);
            TableBucket second = new TableBucket(1L, 10L, 1);
            TableBucket other = new TableBucket(1L, 20L, 0);
            ListBucketOffsetsResult result =
                    admin.listBucketOffsets(
                            TABLE,
                            Arrays.asList(first, second, other, first),
                            new OffsetSpec.TimestampSpec(123L));

            assertThat(result.all().get(10, TimeUnit.SECONDS))
                    .hasSize(3)
                    .containsEntry(first, 10L)
                    .containsEntry(second, 11L)
                    .containsEntry(other, 20L);
            assertThat(result.bucketResult(new TableBucket(1L, 20L, 1))).isNull();
            assertThat(client.tableLookups).isOne();
            assertThat(client.metadataRequests).hasSize(1);
            assertThat(client.metadataRequests.get(0).getPartitionsIds())
                    .containsExactlyInAnyOrder(10L, 20L);
            assertThat(client.offsetRequests).hasSize(2);
            for (ListOffsetsRequest request : client.offsetRequests) {
                assertThat(request.getTableId()).isEqualTo(1L);
                assertThat(request.getBucketIds())
                        .containsExactlyInAnyOrder(
                                request.getPartitionId() == 10L ? new int[] {0, 1} : new int[] {0});
                assertThat(request.getRoutingBucketCount()).isEqualTo(2);
                assertThat(request.getOffsetType())
                        .isEqualTo(OffsetSpec.LIST_OFFSET_FROM_TIMESTAMP);
                assertThat(request.getStartTimestamp()).isEqualTo(123L);
            }
            assertThat(updater.getCluster().getPartitionName(10L)).contains("p10");
            assertThat(updater.getCluster().getPartitionName(20L)).contains("p20");
        }
    }

    @Test
    void testListBucketOffsetsIsolatesMissingPartitionsInMetadata() throws Exception {
        BucketOffsetsClient client = new BucketOffsetsClient(DATA1_PARTITIONED_TABLE_DESCRIPTOR);
        client.missing.add(3563L);
        client.missing.add(3564L);
        try (Admin admin = createAdmin(client, TABLET_SERVER)) {
            TableBucket first = new TableBucket(1L, 10L, 0);
            TableBucket second = new TableBucket(1L, 20L, 0);
            TableBucket deleted = new TableBucket(1L, 3563L, 0);
            TableBucket alsoDeleted = new TableBucket(1L, 3563L, 1);
            TableBucket another = new TableBucket(1L, 3564L, 0);
            ListBucketOffsetsResult result =
                    admin.listBucketOffsets(
                            TABLE,
                            Arrays.asList(first, deleted, alsoDeleted, another, second),
                            new OffsetSpec.LatestSpec());

            assertThatThrownBy(() -> result.all().get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PartitionNotExistException.class);
            for (TableBucket bucket : Arrays.asList(deleted, alsoDeleted, another)) {
                assertThatThrownBy(() -> result.bucketResult(bucket).get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PartitionNotExistException.class);
            }
            assertThat(result.bucketResult(first).get(10, TimeUnit.SECONDS)).isEqualTo(10L);
            assertThat(result.bucketResult(second).get(10, TimeUnit.SECONDS)).isEqualTo(20L);
            assertThat(client.tableLookups).isOne();
            assertThat(client.offsetRequests)
                    .extracting(ListOffsetsRequest::getPartitionId)
                    .containsExactlyInAnyOrder(10L, 20L);
        }
    }

    @Test
    void testListBucketOffsetsRefreshesOnlyMissingRoutes() throws Exception {
        BucketOffsetsClient client = new BucketOffsetsClient(DATA1_PARTITIONED_TABLE_DESCRIPTOR);
        try (Admin admin = createAdmin(client, TABLET_SERVER)) {
            TableBucket live = new TableBucket(1L, 10L, 0);
            TableBucket deleted = new TableBucket(1L, 3563L, 0);
            client.missing.add(deleted.getPartitionId());
            List<TableBucket> buckets = Arrays.asList(live, deleted);
            ListBucketOffsetsResult first =
                    admin.listBucketOffsets(TABLE, buckets, new OffsetSpec.EarliestSpec());
            assertThat(first.bucketResult(live).get(10, TimeUnit.SECONDS)).isEqualTo(10L);
            client.metadataRequests.clear();

            ListBucketOffsetsResult second =
                    admin.listBucketOffsets(TABLE, buckets, new OffsetSpec.LatestSpec());
            assertThat(second.bucketResult(live).get(10, TimeUnit.SECONDS)).isEqualTo(10L);
            assertThatThrownBy(() -> second.bucketResult(deleted).get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PartitionNotExistException.class);
            assertThat(client.metadataRequests).hasSize(1);
            assertThat(client.metadataRequests.get(0).getPartitionsIds()).containsExactly(3563L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testListBucketOffsetsIsolatesPartitionDroppedAfterMetadata(boolean synchronous)
            throws Exception {
        PartitionNotExistException missing = new PartitionNotExistException("dropped");
        BucketOffsetsClient client =
                new BucketOffsetsClient(DATA1_PARTITIONED_TABLE_DESCRIPTOR) {
                    @Override
                    CompletableFuture<ApiMessage> offsets(ListOffsetsRequest request) {
                        if (request.getPartitionId() != 10L) {
                            return super.offsets(request);
                        }
                        if (synchronous) {
                            throw missing;
                        }
                        return failed(missing);
                    }
                };
        try (Admin admin = createAdmin(client, TABLET_SERVER)) {
            TableBucket dropped = new TableBucket(1L, 10L, 0);
            TableBucket live = new TableBucket(1L, 20L, 0);
            ListBucketOffsetsResult result =
                    admin.listBucketOffsets(
                            TABLE, Arrays.asList(dropped, live), new OffsetSpec.EarliestSpec());
            assertThatThrownBy(() -> result.bucketResult(dropped).get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isSameAs(missing);
            assertThat(result.bucketResult(live).get(10, TimeUnit.SECONDS)).isEqualTo(20L);
        }
    }

    @Test
    void testListBucketOffsetsForNonPartitionedTableAndEmptySelection() throws Exception {
        BucketOffsetsClient client = new BucketOffsetsClient(DATA1_TABLE_DESCRIPTOR);
        try (Admin admin = createAdmin(client, TABLET_SERVER)) {
            OffsetSpec earliest = new OffsetSpec.EarliestSpec();
            assertThat(
                            admin.listBucketOffsets(TABLE, Collections.emptyList(), earliest)
                                    .all()
                                    .join())
                    .isEmpty();
            assertThat(client.tableLookups).isZero();
            TableBucket bucket = new TableBucket(1L, 0);
            ListBucketOffsetsResult result =
                    admin.listBucketOffsets(TABLE, Collections.singleton(bucket), earliest);
            assertThat(result.all().get(10, TimeUnit.SECONDS)).containsEntry(bucket, 0L);
            assertThat(client.offsetRequests).hasSize(1);
            assertThat(client.offsetRequests.get(0).hasPartitionId()).isFalse();
        }
    }

    @Test
    void testListBucketOffsetsRejectsMismatchedTableOrPartitioning() throws Exception {
        BucketOffsetsClient client = new BucketOffsetsClient(DATA1_PARTITIONED_TABLE_DESCRIPTOR);
        try (Admin admin = createAdmin(client, TABLET_SERVER)) {
            for (TableBucket invalid :
                    Arrays.asList(new TableBucket(2L, 10L, 0), new TableBucket(1L, 0))) {
                assertThatThrownBy(
                                () ->
                                        admin.listBucketOffsets(
                                                TABLE,
                                                Collections.singleton(invalid),
                                                new OffsetSpec.LatestSpec()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThat(client.metadataRequests).isEmpty();
            assertThat(client.offsetRequests).isEmpty();
        }
    }

    @Test
    void testListBucketOffsetsChecksTableAccessBeforeMetadataLookup() throws Exception {
        AuthorizationException denied = new AuthorizationException("table DESCRIBE denied");
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.GET_TABLE_INFO);
                            return failed(denied);
                        });
        try (Admin admin = createAdmin(client, TABLET_SERVER)) {
            assertThatThrownBy(
                            () ->
                                    admin.listBucketOffsets(
                                            TABLE,
                                            Collections.singleton(new TableBucket(1L, 3563L, 0)),
                                            new OffsetSpec.EarliestSpec()))
                    .rootCause()
                    .isSameAs(denied);
        }
    }

    private static class BucketOffsetsClient extends TestingRpcClient {
        private final List<Long> missing = new ArrayList<>();
        private final List<MetadataRequest> metadataRequests = new ArrayList<>();
        private final List<ListOffsetsRequest> offsetRequests = new ArrayList<>();
        private final TableDescriptor table;
        private int tableLookups;

        BucketOffsetsClient(TableDescriptor table) {
            super(
                    (node, api) -> {
                        throw new AssertionError("Unexpected RPC: " + api);
                    });
            this.table = table.withBucketCount(2);
        }

        @Override
        public CompletableFuture<ApiMessage> sendRequest(
                ServerNode node, ApiKeys api, ApiMessage request) {
            if (api == ApiKeys.GET_TABLE_INFO) {
                tableLookups++;
                return CompletableFuture.completedFuture(
                        new GetTableInfoResponse()
                                .setTableId(1L)
                                .setSchemaId(1)
                                .setTableJson(table.toJsonBytes())
                                .setCreatedTime(0L)
                                .setModifiedTime(0L));
            }
            if (api == ApiKeys.GET_METADATA) {
                MetadataRequest metadata = (MetadataRequest) request;
                metadataRequests.add(metadata);
                assertThat(metadata.getPartitionsPathsList()).isEmpty();
                for (long id : metadata.getPartitionsIds()) {
                    if (missing.contains(id)) {
                        return failed(new PartitionNotExistException("Missing partition " + id));
                    }
                }
                return CompletableFuture.completedFuture(
                        metadataResponse(metadata.getPartitionsIds()));
            }
            if (api == ApiKeys.LIST_OFFSETS) {
                ListOffsetsRequest offsets = (ListOffsetsRequest) request;
                offsetRequests.add(offsets);
                return offsets(offsets);
            }
            return super.sendRequest(node, api, request);
        }

        CompletableFuture<ApiMessage> offsets(ListOffsetsRequest request) {
            ListOffsetsResponse response = new ListOffsetsResponse();
            for (int bucket : request.getBucketIds()) {
                long base = request.hasPartitionId() ? request.getPartitionId() : 0L;
                response.addBucketsResp().setBucketId(bucket).setOffset(base + bucket);
            }
            return CompletableFuture.completedFuture(response);
        }

        private MetadataResponse metadataResponse(long[] ids) {
            MetadataResponse response = new MetadataResponse();
            response.addTabletServer()
                    .setNodeId(TABLET_SERVER.id())
                    .setHost(TABLET_SERVER.host())
                    .setPort(TABLET_SERVER.port());
            PbTableMetadata parent =
                    response.addTableMetadata().setTableId(1L).setTableJson(table.toJsonBytes());
            parent.setTablePath()
                    .setDatabaseName(TABLE.getDatabaseName())
                    .setTableName(TABLE.getTableName());
            if (ids.length == 0) {
                parent.addBucketMetadata().setBucketId(0).setLeaderId(TABLET_SERVER.id());
            }
            for (long id : ids) {
                PbPartitionMetadata partition =
                        response.addPartitionMetadata()
                                .setTableId(1L)
                                .setPartitionId(id)
                                .setPartitionName("p" + id)
                                .setBucketCount(2);
                partition.addBucketMetadata().setBucketId(0).setLeaderId(TABLET_SERVER.id());
                partition.addBucketMetadata().setBucketId(1).setLeaderId(TABLET_SERVER.id());
            }
            return response;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListPartitionInfosByPredicateFiltersLegacyResponse(boolean includeSystemPartitions)
            throws Exception {
        TableInfo tableInfo =
                TableInfo.of(
                        TablePath.of("test_db", "test_table"),
                        1L,
                        0,
                        TableDescriptor.builder()
                                .schema(Schema.newBuilder().column("pt", DataTypes.INT()).build())
                                .distributedBy(1)
                                .partitionedBy("pt")
                                .build(),
                        "file:///tmp",
                        0L,
                        0L);
        ListPartitionInfosResponse response = new ListPartitionInfosResponse();
        for (int value : new int[] {2, 10}) {
            response.addPartitionsInfo()
                    .setPartitionId(value)
                    .setBucketCount(1)
                    .setPartitionSpec()
                    .addPartitionKeyValue()
                    .setKey("pt")
                    .setValue(String.valueOf(value));
        }

        if (includeSystemPartitions) {
            response.setSystemPartitionsIncluded(true);
            response.addPartitionsInfo()
                    .setPartitionId(20)
                    .setBucketCount(1)
                    .setPartitionSpec()
                    .addPartitionKeyValue()
                    .setKey("pt")
                    .setValue(PartitionUtils.HISTORICAL_PARTITION_VALUE);
        }

        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.LIST_PARTITION_INFOS);
                            return CompletableFuture.completedFuture(response);
                        }) {
                    @Override
                    public CompletableFuture<ApiMessage> sendRequest(
                            ServerNode node, ApiKeys api, ApiMessage request) {
                        assertThat(((ListPartitionInfosRequest) request).hasPartitionPredicate())
                                .isTrue();
                        // A legacy server ignores the predicate and returns all partitions.
                        return super.sendRequest(node, api, request);
                    }
                };
        MetadataUpdater updater =
                new MetadataUpdater(client, new Configuration(), Cluster.empty()) {
                    @Override
                    public ServerNode getRandomTabletServer() {
                        return new ServerNode(0, "tablet", 9123, ServerType.TABLET_SERVER);
                    }
                };
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            PredicateBuilder builder =
                    new PredicateBuilder(PartitionUtils.partitionRowType(tableInfo));
            assertThat(
                            admin.listPartitionInfosByPredicate(
                                            tableInfo,
                                            builder.greaterThan(0, 2),
                                            includeSystemPartitions)
                                    .get(10, TimeUnit.SECONDS))
                    .extracting(PartitionInfo::getPartitionName)
                    .containsExactly(
                            includeSystemPartitions
                                    ? new String[] {"10", PartitionUtils.HISTORICAL_PARTITION_VALUE}
                                    : new String[] {"10"});
            assertThat(
                            admin.listPartitionInfosByPredicate(
                                            tableInfo,
                                            builder.greaterThan(0, 999),
                                            includeSystemPartitions)
                                    .get(10, TimeUnit.SECONDS))
                    .extracting(PartitionInfo::getPartitionName)
                    .containsExactly(
                            includeSystemPartitions
                                    ? new String[] {PartitionUtils.HISTORICAL_PARTITION_VALUE}
                                    : new String[0]);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "NETWORK_EXCEPTION, true, new-coordinator, 9123",
        "NETWORK_EXCEPTION, false, new-coordinator, 9123",
        "NOT_COORDINATOR_LEADER_EXCEPTION, true, new-coordinator, 9123",
        "NOT_COORDINATOR_LEADER_EXCEPTION, false, new-coordinator, 9123",
        "NETWORK_EXCEPTION, true, old-coordinator, 9124",
        "NETWORK_EXCEPTION, false, old-coordinator, 9124",
        "NOT_COORDINATOR_LEADER_EXCEPTION, true, old-coordinator, 9124",
        "NOT_COORDINATOR_LEADER_EXCEPTION, false, old-coordinator, 9124"
    })
    void testDescribeClusterRefreshesAndRetriesOnce(
            Errors error, boolean retrySucceeds, String host, int port) throws Exception {
        ServerNode newCoordinator =
                new ServerNode(OLD_COORDINATOR.id(), host, port, ServerType.COORDINATOR);
        RuntimeException failure = error.exception("coordinator unavailable");
        AtomicInteger refreshes = new AtomicInteger();
        List<ServerNode> contactedNodes = new ArrayList<>();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.DESCRIBE_CLUSTER);
                            contactedNodes.add(node);
                            if (node.equals(OLD_COORDINATOR) || !retrySucceeds) {
                                return failed(failure);
                            }
                            DescribeClusterResponse response = new DescribeClusterResponse();
                            response.setCoordinatorServer()
                                    .setNodeId(node.id())
                                    .setHost(node.host())
                                    .setPort(node.port());
                            return CompletableFuture.completedFuture(response);
                        });
        MetadataUpdater updater =
                new MetadataUpdater(client, new Configuration(), Cluster.empty()) {
                    @Override
                    public ServerNode getCoordinatorServer() {
                        return refreshes.get() == 0 ? OLD_COORDINATOR : newCoordinator;
                    }

                    @Override
                    public void refreshClusterUntilAvailable() {
                        refreshes.incrementAndGet();
                    }
                };
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            if (retrySucceeds) {
                assertThat(admin.describeCluster().get(10, TimeUnit.SECONDS).getCoordinatorServer())
                        .contains(newCoordinator);
            } else {
                assertThatThrownBy(() -> admin.describeCluster().get(10, TimeUnit.SECONDS))
                        .rootCause()
                        .isSameAs(failure);
            }
            assertThat(contactedNodes).containsExactly(OLD_COORDINATOR, newCoordinator);
            assertThat(refreshes).hasValue(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDescribeClusterDoesNotHideNonRetriableFailures(boolean unsupported) throws Exception {
        RuntimeException error =
                unsupported
                        ? new UnsupportedVersionException("DescribeCluster is unavailable")
                        : new AuthorizationException("cluster DESCRIBE denied");
        AtomicInteger requests = new AtomicInteger();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.DESCRIBE_CLUSTER);
                            requests.incrementAndGet();
                            return failed(error);
                        });
        MetadataUpdater updater =
                new MetadataUpdater(client, new Configuration(), Cluster.empty()) {
                    @Override
                    public ServerNode getCoordinatorServer() {
                        return OLD_COORDINATOR;
                    }

                    @Override
                    public void refreshClusterUntilAvailable() {
                        throw new AssertionError(
                                "Non-retriable failures must not refresh metadata");
                    }
                };
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            assertThatThrownBy(() -> admin.describeCluster().get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isSameAs(error);
            assertThat(requests).hasValue(1);
        }
    }

    @Test
    void testDiscoveryUsesMetadataWithoutDescribeCluster() throws Exception {
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.GET_METADATA);
                            MetadataResponse response = new MetadataResponse();
                            response.setCoordinatorServer()
                                    .setNodeId(0)
                                    .setHost("coordinator")
                                    .setPort(9123);
                            response.addTabletServer().setNodeId(1).setHost("tablet").setPort(9124);
                            return CompletableFuture.completedFuture(response);
                        });
        MetadataUpdater updater =
                new MetadataUpdater(client, new Configuration(), Cluster.empty()) {
                    @Override
                    public ServerNode getRandomTabletServer() {
                        return new ServerNode(1, "tablet", 9124, ServerType.TABLET_SERVER);
                    }
                };
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            assertThat(admin.getServerNodes().get(10, TimeUnit.SECONDS))
                    .containsExactly(
                            new ServerNode(0, "coordinator", 9123, ServerType.COORDINATOR),
                            new ServerNode(1, "tablet", 9124, ServerType.TABLET_SERVER));
        }
    }

    @Test
    void testListConsumerGroupsUsesDiscoveredTabletServerEndpoints() throws Exception {
        ServerNode oldEndpoint = new ServerNode(1, "old-tablet", 9124, ServerType.TABLET_SERVER);
        ServerNode newEndpoint = new ServerNode(1, "new-tablet", 9125, ServerType.TABLET_SERVER);
        ServerNode added = new ServerNode(2, "added-tablet", 9126, ServerType.TABLET_SERVER);
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            if (api == ApiKeys.GET_METADATA) {
                                assertThat(node).isEqualTo(oldEndpoint);
                                MetadataResponse response = new MetadataResponse();
                                response.setCoordinatorServer()
                                        .setNodeId(0)
                                        .setHost("coordinator")
                                        .setPort(9123);
                                for (ServerNode server : Arrays.asList(newEndpoint, added)) {
                                    response.addTabletServer()
                                            .setNodeId(server.id())
                                            .setHost(server.host())
                                            .setPort(server.port());
                                }
                                return CompletableFuture.completedFuture(response);
                            }
                            assertThat(api).isEqualTo(ApiKeys.LIST_CONSUMER_GROUPS);
                            assertThat(node).isIn(newEndpoint, added);
                            ListConsumerGroupsResponse response = new ListConsumerGroupsResponse();
                            response.addGroup().setGroupId("shared");
                            response.addGroup().setGroupId(node.host());
                            return CompletableFuture.completedFuture(response);
                        });

        try (FlussAdmin admin = createAdmin(client, oldEndpoint)) {
            assertThat(admin.listConsumerGroups().get(10, TimeUnit.SECONDS))
                    .containsExactlyInAnyOrder("shared", "new-tablet", "added-tablet");
        }
    }

    @Test
    void testListConsumerGroupsDoesNotTreatEmptyMetadataAsNoGroups() {
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            assertThat(api).isEqualTo(ApiKeys.GET_METADATA);
                            return CompletableFuture.completedFuture(new MetadataResponse());
                        });
        try (FlussAdmin admin = createAdmin(client, TABLET_SERVER)) {
            assertThatThrownBy(() -> admin.listConsumerGroups().get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(StaleMetadataException.class);
        }
    }

    @Test
    void testDiscoveredGroupOwnerMissingFromMetadataCache() throws Exception {
        ServerNode owner = new ServerNode(2, "owner", 9125, ServerType.TABLET_SERVER);
        List<ServerNode> deleteTargets = new ArrayList<>();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            if (api == ApiKeys.FIND_CONSUMER_GROUP_OWNER) {
                                assertThat(node).isEqualTo(TABLET_SERVER);
                                return foundOwner(owner);
                            }
                            assertThat(api).isEqualTo(ApiKeys.DELETE_CONSUMER_GROUPS);
                            deleteTargets.add(node);
                            DeleteConsumerGroupsResponse response =
                                    new DeleteConsumerGroupsResponse();
                            response.addGroup().setGroupId("group-1");
                            return CompletableFuture.completedFuture(response);
                        });

        try (FlussAdmin admin = createAdmin(client, TABLET_SERVER)) {
            admin.deleteConsumerGroups(Collections.singleton("group-1"))
                    .all()
                    .get(10, TimeUnit.SECONDS);
            assertThat(deleteTargets).containsExactly(owner);
        }
    }

    @Test
    void testAlterConsumerGroupOffsetsFailsForRejectedBucket() throws Exception {
        TableBucket accepted = new TableBucket(1L, null, 0);
        TableBucket rejected = new TableBucket(1L, null, 1);
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            if (api == ApiKeys.FIND_CONSUMER_GROUP_OWNER) {
                                return foundOwner(TABLET_SERVER);
                            }
                            assertThat(api).isEqualTo(ApiKeys.COMMIT_CONSUMER_OFFSETS);
                            CommitConsumerOffsetsResponse response =
                                    new CommitConsumerOffsetsResponse();
                            response.addTable().setTableId(1L).addBucket().setBucketId(0);
                            response.addTable()
                                    .setTableId(1L)
                                    .addBucket()
                                    .setBucketId(1)
                                    .setErrorCode(Errors.CONSUMER_OFFSET_METADATA_TOO_LARGE.code())
                                    .setErrorMessage("metadata rejected");
                            return CompletableFuture.completedFuture(response);
                        });
        Map<TableBucket, OffsetMetadata> offsets = new HashMap<>();
        offsets.put(accepted, new OffsetMetadata(10L));
        offsets.put(rejected, new OffsetMetadata(20L));

        try (FlussAdmin admin = createAdmin(client, TABLET_SERVER)) {
            AlterConsumerGroupOffsetsResult result =
                    admin.alterConsumerGroupOffsets("group-1", offsets);

            assertThat(result.bucketResult(accepted).get(10, TimeUnit.SECONDS)).isNull();
            assertThatThrownBy(() -> result.bucketResult(rejected).get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(ConsumerOffsetMetadataTooLargeException.class)
                    .hasMessage("metadata rejected");
            assertThatThrownBy(() -> result.all().get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(ConsumerOffsetMetadataTooLargeException.class)
                    .hasMessage("metadata rejected");
        }
    }

    @Test
    void testListConsumerGroupOffsetsWithEmptySelectionSkipsOwnerDiscovery() {
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            throw new AssertionError("Empty selection must not send an RPC");
                        });
        MetadataUpdater updater = new MetadataUpdater(client, new Configuration(), Cluster.empty());
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            assertThat(admin.listConsumerGroupOffsets("group-1", Collections.emptySet()))
                    .isCompletedWithValue(Collections.emptyMap());
        }
    }

    @Test
    void testDeleteConsumerResultsPreserveServerErrorMessages() {
        TableBucket bucket = new TableBucket(1L, null, 0);
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            if (api == ApiKeys.FIND_CONSUMER_GROUP_OWNER) {
                                return foundOwner(TABLET_SERVER);
                            }
                            if (api == ApiKeys.DELETE_CONSUMER_GROUPS) {
                                DeleteConsumerGroupsResponse response =
                                        new DeleteConsumerGroupsResponse();
                                response.addGroup()
                                        .setGroupId("group-1")
                                        .setErrorCode(Errors.INVALID_REQUEST.code())
                                        .setErrorMessage("group deletion blocked by server");
                                return CompletableFuture.completedFuture(response);
                            }
                            assertThat(api).isEqualTo(ApiKeys.DELETE_CONSUMER_OFFSETS);
                            DeleteConsumerOffsetsResponse response =
                                    new DeleteConsumerOffsetsResponse();
                            response.addTable()
                                    .setTableId(1L)
                                    .addBucket()
                                    .setBucketId(0)
                                    .setErrorCode(Errors.INVALID_REQUEST.code())
                                    .setErrorMessage("bucket deletion blocked by server");
                            return CompletableFuture.completedFuture(response);
                        });

        try (FlussAdmin admin = createAdmin(client, TABLET_SERVER)) {
            DeleteConsumerGroupsResult groups =
                    admin.deleteConsumerGroups(Collections.singleton("group-1"));
            assertThatThrownBy(() -> groups.deletedGroup("group-1").get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage("group deletion blocked by server");

            DeleteConsumerGroupOffsetsResult offsets =
                    admin.deleteConsumerGroupOffsets("group-1", Collections.singleton(bucket));
            assertThatThrownBy(() -> offsets.bucketResult(bucket).get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage("bucket deletion blocked by server");
        }
    }

    @Test
    void testDeleteConsumerGroupsValidatesAndDeduplicatesBeforeDiscovery() {
        AtomicInteger discoveries = new AtomicInteger();
        AtomicInteger deletions = new AtomicInteger();
        CompletableFuture<ApiMessage> pendingDelete = new CompletableFuture<>();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            if (api == ApiKeys.FIND_CONSUMER_GROUP_OWNER) {
                                discoveries.incrementAndGet();
                                return foundOwner(TABLET_SERVER);
                            }
                            assertThat(api).isEqualTo(ApiKeys.DELETE_CONSUMER_GROUPS);
                            deletions.incrementAndGet();
                            return pendingDelete;
                        });

        try (FlussAdmin admin = createAdmin(client, TABLET_SERVER)) {
            for (String invalidId : Arrays.asList(null, "bad group")) {
                assertThatThrownBy(() -> admin.deleteConsumerGroups(Arrays.asList("g1", invalidId)))
                        .isInstanceOf(InvalidConsumerGroupIdException.class);
            }
            assertThat(discoveries).hasValue(0);
            assertThat(deletions).hasValue(0);

            DeleteConsumerGroupsResult result =
                    admin.deleteConsumerGroups(Arrays.asList("g1", "g1"));
            assertThat(result.perGroupFutures()).containsOnlyKeys("g1");
            assertThat(discoveries).hasValue(1);
            assertThat(deletions).hasValue(1);
            CompletableFuture<Void> all = result.all();
            assertThat(all).isNotDone();

            DeleteConsumerGroupsResponse response = new DeleteConsumerGroupsResponse();
            response.addGroup().setGroupId("g1");
            pendingDelete.complete(response);
            assertThat(all).isCompleted();
        }
    }

    private static FlussAdmin createAdmin(TestingRpcClient client, ServerNode cachedServer) {
        return new FlussAdmin(client, metadataUpdater(client, cachedServer));
    }

    private static MetadataUpdater metadataUpdater(
            TestingRpcClient client, ServerNode cachedServer) {
        Cluster cluster =
                new Cluster(
                        Collections.singletonMap(cachedServer.id(), cachedServer),
                        null,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        return new MetadataUpdater(client, new Configuration(), cluster);
    }

    private static CompletableFuture<ApiMessage> foundOwner(ServerNode owner) {
        FindConsumerGroupOwnerResponse response = new FindConsumerGroupOwnerResponse();
        response.setOwner().setNodeId(owner.id()).setHost(owner.host()).setPort(owner.port());
        return CompletableFuture.completedFuture(response);
    }

    private static CompletableFuture<ApiMessage> failed(Throwable error) {
        CompletableFuture<ApiMessage> result = new CompletableFuture<>();
        result.completeExceptionally(error);
        return result;
    }
}
