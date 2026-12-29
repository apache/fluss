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

import org.apache.fluss.client.metadata.DeletionVectors;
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
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StaleMetadataException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DescribeClusterResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.GetTableInfoResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.ListPartitionInfosRequest;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.MetadataResponse;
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
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for cluster discovery and inspection through {@link FlussAdmin}. */
class FlussAdminTest {

    private static final ServerNode OLD_COORDINATOR =
            new ServerNode(0, "old-coordinator", 9123, ServerType.COORDINATOR);
    private static final ServerNode TABLET_SERVER =
            new ServerNode(1, "tablet", 9124, ServerType.TABLET_SERVER);

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testListOffsetsByIdPreservesSharedRoutingDuringRetries(boolean retrySucceeds)
            throws Exception {
        TablePath path = TablePath.of("db", "table");
        byte[] tableJson = DATA1_PARTITIONED_TABLE_DESCRIPTOR.toJsonBytes();
        GetTableInfoResponse info =
                new GetTableInfoResponse()
                        .setTableId(1)
                        .setSchemaId(1)
                        .setTableJson(tableJson)
                        .setBucketCountEpoch(1)
                        .setCreatedTime(0)
                        .setModifiedTime(0);
        MetadataResponse metadata = new MetadataResponse();
        metadata.addTabletServer().setNodeId(1).setHost("tablet").setPort(9124);
        metadata.addTabletServer().setNodeId(2).setHost("other").setPort(9125);
        metadata.addTabletServer().setNodeId(3).setHost("third").setPort(9126);
        metadata.addTableMetadata()
                .setTableId(1)
                .setTableJson(tableJson)
                .setBucketCountEpoch(1)
                .setTablePath()
                .setDatabaseName(path.getDatabaseName())
                .setTableName(path.getTableName());
        metadata.addPartitionMetadata()
                .setTableId(1)
                .setPartitionId(2)
                .setPartitionName("2026")
                .setBucketCount(1)
                .addBucketMetadata()
                .setBucketId(0)
                .setLeaderId(1);

        TableOrPartition partition = TableOrPartition.ofPartition(2L);
        AtomicReference<MetadataUpdater> shared = new AtomicReference<>();
        List<ServerNode> refreshes = new ArrayList<>();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, api) -> {
                            if (api == ApiKeys.GET_TABLE_INFO) {
                                return CompletableFuture.completedFuture(info);
                            }
                            if (api == ApiKeys.GET_METADATA) {
                                if (shared.get() == null) {
                                    return CompletableFuture.completedFuture(metadata);
                                }
                                // A concurrent lookup must still see the old partition's layout.
                                assertThat(shared.get().getCluster().getBucketCount(partition))
                                        .contains(1);
                                refreshes.add(node);
                                if (refreshes.size() == 1 || !retrySucceeds) {
                                    return failed(
                                            new NetworkException("Tablet server unavailable"));
                                }
                                return CompletableFuture.completedFuture(metadata);
                            }
                            assertThat(api).isEqualTo(ApiKeys.LIST_OFFSETS);
                            assertThat(node.id()).isEqualTo(2);
                            ListOffsetsResponse response = new ListOffsetsResponse();
                            response.addBucketsResp().setBucketId(0).setOffset(42L);
                            return CompletableFuture.completedFuture(response);
                        });
        MetadataUpdater updater = createMetadataUpdater(client, TABLET_SERVER);
        updater.updateTableOrPartitionMetadata(path, 2L);
        shared.set(updater);
        metadata.getPartitionMetadataAt(0).getBucketMetadataAt(0).setLeaderId(2);
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            List<Integer> buckets = Collections.singletonList(0);
            OffsetSpec spec = new OffsetSpec.LatestSpec();
            if (retrySucceeds) {
                assertThat(
                                admin.listOffsets(path, 1L, 2L, buckets, spec)
                                        .all()
                                        .get(10, TimeUnit.SECONDS))
                        .containsEntry(0, 42L);
            } else {
                assertThatThrownBy(() -> admin.listOffsets(path, 1L, 2L, buckets, spec))
                        .isInstanceOf(LeaderNotAvailableException.class);
            }
            assertThat(refreshes).hasSize(retrySucceeds ? 2 : 3).doesNotHaveDuplicates();
            assertThat(updater.getCluster().getBucketCount(partition)).contains(1);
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

    @Test
    void testGetDeletionVectorsFromBucketLeader() throws Exception {
        TablePath tablePath = TablePath.of("db", "t");
        List<GetDeletionVectorsRequest> requests = new ArrayList<>();
        AtomicReference<CompletableFuture<ApiMessage>> response = new AtomicReference<>();
        TestingRpcClient client =
                new TestingRpcClient((node, api) -> response.get()) {
                    @Override
                    public CompletableFuture<ApiMessage> sendRequest(
                            ServerNode node, ApiKeys api, ApiMessage request) {
                        assertThat(node).isEqualTo(TABLET_SERVER);
                        requests.add((GetDeletionVectorsRequest) request);
                        return super.sendRequest(node, api, request);
                    }
                };
        List<TableBucket> invalidated = new ArrayList<>();
        MetadataUpdater updater =
                new MetadataUpdater(client, new Configuration(), Cluster.empty()) {
                    @Override
                    public TabletServerGateway newTabletServerClientForLeader(
                            TablePath path, TableBucket tableBucket) {
                        return newTabletServerClientForNode(TABLET_SERVER);
                    }

                    @Override
                    public void invalidBucketMeta(TablePath path, TableBucket tableBucket) {
                        invalidated.add(tableBucket);
                    }
                };
        try (FlussAdmin admin = new FlussAdmin(client, updater)) {
            response.set(
                    CompletableFuture.completedFuture(
                            new GetDeletionVectorsResponse()
                                    .setReadableSnapshotId(7L)
                                    .setLogStartOffset(0L)
                                    .setLogEndOffset(10L)));
            TableBucket bucket = new TableBucket(1L, 3);
            DeletionVectors deletionVectors =
                    admin.getDeletionVectors(tablePath, bucket, null).get(10, TimeUnit.SECONDS);
            assertThat(deletionVectors.getLakeSnapshotId()).isEqualTo(7L);
            assertThat(deletionVectors.getLogEndOffset()).isEqualTo(10L);
            GetDeletionVectorsRequest request = requests.get(0);
            assertThat(request.getTableId()).isEqualTo(1L);
            assertThat(request.getBucketId()).isEqualTo(3);
            assertThat(request.hasPartitionId()).isFalse();
            assertThat(request.hasRequestedSnapshotId()).isFalse();

            TableBucket partitionBucket = new TableBucket(1L, 2L, 3);
            admin.getDeletionVectors(tablePath, partitionBucket, 7L).get(10, TimeUnit.SECONDS);
            request = requests.get(1);
            assertThat(request.getPartitionId()).isEqualTo(2L);
            assertThat(request.getRequestedSnapshotId()).isEqualTo(7L);
            assertThat(invalidated).isEmpty();

            // a stale leader drops the cached bucket metadata
            response.set(failed(new NotLeaderOrFollowerException("moved")));
            assertThatThrownBy(
                            () ->
                                    admin.getDeletionVectors(tablePath, bucket, 7L)
                                            .get(10, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(NotLeaderOrFollowerException.class);
            assertThat(invalidated).containsExactly(bucket);
        }
    }

    private static FlussAdmin createAdmin(TestingRpcClient client, ServerNode cachedServer) {
        return new FlussAdmin(client, createMetadataUpdater(client, cachedServer));
    }

    private static MetadataUpdater createMetadataUpdater(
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
