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

package org.apache.fluss.client.metadata;

import org.apache.fluss.client.utils.MetadataUtils;
import org.apache.fluss.client.utils.TestingRpcClient;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.StaleMetadataException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.AdminReadOnlyGateway;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.PbIndexMetadata;
import org.apache.fluss.rpc.messages.PbPartitionMetadata;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.server.coordinator.TestCoordinatorGateway;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.buildMetadataResponse;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** UT Test for update metadata of {@link MetadataUpdater}. */
public class MetadataUpdaterTest {

    private static final ServerNode CS_NODE =
            new ServerNode(1, "localhost", 8080, ServerType.COORDINATOR);
    private static final ServerNode TS_NODE =
            new ServerNode(1, "localhost", 8080, ServerType.TABLET_SERVER);

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testLegacyTableCountDoesNotDependOnLocations(boolean partialUpdate) throws Exception {
        MetadataResponse response = new MetadataResponse();
        response.addTabletServer().setNodeId(1).setHost("localhost").setPort(8080);
        PbTableMetadata table =
                response.addTableMetadata()
                        .setTableId(1)
                        .setTableJson(DATA1_TABLE_DESCRIPTOR.withBucketCount(3).toJsonBytes());
        table.setTablePath().setDatabaseName("db").setTableName("table");
        table.addBucketMetadata().setBucketId(0);
        AdminReadOnlyGateway gateway =
                new TestCoordinatorGateway() {
                    @Override
                    public CompletableFuture<MetadataResponse> metadata(MetadataRequest request) {
                        return CompletableFuture.completedFuture(response);
                    }
                };
        Cluster cluster =
                MetadataUtils.sendMetadataRequestAndRebuildCluster(
                        gateway,
                        partialUpdate,
                        partialUpdate ? Cluster.empty() : null,
                        null,
                        null,
                        null);
        assertThat(cluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(3);
    }

    @Test
    void testInitializeClusterWithRetries() throws Exception {
        Configuration configuration = new Configuration();
        RpcClient rpcClient =
                RpcClient.create(configuration, TestingClientMetricGroup.newInstance());

        // retry lower than max retry count.
        AdminReadOnlyGateway gateway = new TestingAdminReadOnlyGateway(2);
        Cluster cluster =
                MetadataUpdater.tryToInitializeClusterWithRetries(rpcClient, CS_NODE, gateway, 3);
        assertThat(cluster).isNotNull();
        assertThat(cluster.getCoordinatorServer()).isEqualTo(CS_NODE);
        assertThat(cluster.getAliveTabletServerList()).containsExactly(TS_NODE);

        // retry higher than max retry count.
        AdminReadOnlyGateway gateway2 = new TestingAdminReadOnlyGateway(5);
        assertThatThrownBy(
                        () ->
                                MetadataUpdater.tryToInitializeClusterWithRetries(
                                        rpcClient, CS_NODE, gateway2, 3))
                .isInstanceOf(StaleMetadataException.class)
                .hasMessageContaining("The metadata is stale.");
    }

    @Test
    void testRetryDisconnectsOnlyFailedBootstrapEndpoint() throws Exception {
        ServerNode failedNode = new ServerNode(-1, "bootstrap-a", 9001, ServerType.UNKNOWN);
        ServerNode otherNode = new ServerNode(-1, "bootstrap-b", 9002, ServerType.UNKNOWN);

        // Bootstrap endpoints share a UID despite having different addresses.
        assertThat(failedNode.uid()).isEqualTo(otherNode.uid());

        TestingRpcClient rpcClient =
                new TestingRpcClient(
                        (node, apiKey) -> {
                            throw new AssertionError("Requests should go through the test gateway");
                        });
        AdminReadOnlyGateway gateway = new TestingAdminReadOnlyGateway(1);

        // The first attempt fails and the next attempt succeeds.
        Cluster cluster =
                MetadataUpdater.tryToInitializeClusterWithRetries(
                        rpcClient, failedNode, gateway, 1);

        assertThat(cluster).isNotNull();

        assertThat(rpcClient.getDisconnectedNodes()).containsExactly(failedNode);
        assertThat(rpcClient.getDisconnectedServerUids()).isEmpty();
    }

    @Test
    void testInitializeClusterDisconnectsOnlyFailedBootstrapEndpoint() {
        Configuration configuration = new Configuration();
        configuration.set(
                ConfigOptions.BOOTSTRAP_SERVERS,
                Arrays.asList("localhost:19001", "localhost:19002"));

        ServerNode failedNode = new ServerNode(-1, "localhost", 19001, ServerType.UNKNOWN);
        ServerNode healthyNode = new ServerNode(-1, "localhost", 19002, ServerType.UNKNOWN);

        assertThat(failedNode.uid()).isEqualTo(healthyNode.uid());

        TestingRpcClient rpcClient =
                new TestingRpcClient(
                        (node, apiKey) -> {
                            assertThat(apiKey).isEqualTo(ApiKeys.GET_METADATA);
                            if (node.equals(failedNode)) {
                                throw new StaleMetadataException("Bootstrap endpoint unavailable");
                            }
                            assertThat(node).isEqualTo(healthyNode);
                            return CompletableFuture.completedFuture(
                                    buildMetadataResponse(
                                            CS_NODE,
                                            Collections.singleton(TS_NODE),
                                            Collections.emptyList(),
                                            Collections.emptyList()));
                        });

        MetadataUpdater updater = new MetadataUpdater(configuration, rpcClient);

        assertThat(updater.getCluster().getCoordinatorServer()).isEqualTo(CS_NODE);
        assertThat(updater.getCluster().getAliveTabletServerList()).containsExactly(TS_NODE);

        assertThat(rpcClient.getDisconnectedNodes()).containsExactly(failedNode);
        assertThat(rpcClient.getDisconnectedServerUids()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"true, 0", "true, 3", "false, 0", "false, 3"})
    void testMetadataBucketCountCompatibility(boolean partialUpdate, int tableBucketCount)
            throws Exception {
        long tableId = 1L;
        long legacyPartitionId = 2L;
        long explicitPartitionId = 3L;
        long unassignedPartitionId = 4L;
        TablePath tablePath = TablePath.of("db", "table");

        MetadataResponse response = new MetadataResponse();
        response.addTabletServer()
                .setNodeId(TS_NODE.id())
                .setHost(TS_NODE.host())
                .setPort(TS_NODE.port());

        PbTableMetadata tableMetadata =
                response.addTableMetadata()
                        .setTableId(tableId)
                        .setTableJson(
                                DATA1_PARTITIONED_TABLE_DESCRIPTOR
                                        .withBucketCount(3)
                                        .toJsonBytes());
        tableMetadata
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        for (int bucketId = 0; bucketId < tableBucketCount; bucketId++) {
            tableMetadata.addBucketMetadata().setBucketId(bucketId);
        }

        PbPartitionMetadata explicitPartition =
                response.addPartitionMetadata()
                        .setTableId(tableId)
                        .setPartitionId(explicitPartitionId)
                        .setPartitionName("explicit")
                        .setBucketCount(4);
        explicitPartition.addBucketMetadata().setBucketId(0);
        explicitPartition.addBucketMetadata().setBucketId(1);

        PbPartitionMetadata legacyPartition =
                response.addPartitionMetadata()
                        .setTableId(tableId)
                        .setPartitionId(legacyPartitionId)
                        .setPartitionName("legacy");
        legacyPartition.addBucketMetadata().setBucketId(0);
        legacyPartition.addBucketMetadata().setBucketId(1);
        assertThat(legacyPartition.hasBucketCount()).isFalse();

        response.addPartitionMetadata()
                .setTableId(tableId)
                .setPartitionId(unassignedPartitionId)
                .setPartitionName("unassigned");

        Cluster originCluster =
                new Cluster(
                        Collections.singletonMap(TS_NODE.id(), TS_NODE),
                        CS_NODE,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        AdminReadOnlyGateway gateway =
                new TestCoordinatorGateway() {
                    @Override
                    public CompletableFuture<MetadataResponse> metadata(MetadataRequest request) {
                        return CompletableFuture.completedFuture(response);
                    }
                };

        Cluster updatedCluster =
                MetadataUtils.sendMetadataRequestAndRebuildCluster(
                        gateway,
                        partialUpdate,
                        partialUpdate ? originCluster : null,
                        null,
                        null,
                        null);

        assertThat(updatedCluster.getBucketCount(TableOrPartition.ofTable(tableId))).hasValue(3);
        assertThat(updatedCluster.getBucketCount(TableOrPartition.ofPartition(legacyPartitionId)))
                .hasValue(3);
        assertThat(updatedCluster.getBucketCount(TableOrPartition.ofPartition(explicitPartitionId)))
                .hasValue(4);
        assertThat(
                        updatedCluster.getBucketCount(
                                TableOrPartition.ofPartition(unassignedPartitionId)))
                .hasValue(3);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2, 4, 8})
    void testPartitionMetadataDoesNotChangeTableDefault(int initialTableBucketCount)
            throws Exception {
        long tableId = 1L;
        long partitionId = 2L;
        TablePath tablePath = TablePath.of("db", "table");
        TableOrPartition table = TableOrPartition.ofTable(tableId);
        Cluster cluster =
                new Cluster(
                        Collections.singletonMap(TS_NODE.id(), TS_NODE),
                        CS_NODE,
                        Collections.emptyMap(),
                        Collections.singletonMap(tablePath, tableId),
                        Collections.emptyMap(),
                        initialTableBucketCount == 0
                                ? Collections.emptyMap()
                                : Collections.singletonMap(table, initialTableBucketCount),
                        Collections.emptyMap());

        int expectedTableBucketCount = initialTableBucketCount;
        for (int partitionBucketCount : new int[] {4, 2, 6}) {
            MetadataResponse response = new MetadataResponse();
            response.addTabletServer()
                    .setNodeId(TS_NODE.id())
                    .setHost(TS_NODE.host())
                    .setPort(TS_NODE.port());
            // A partition-only refresh cannot establish the current table default.
            response.addPartitionMetadata()
                    .setTableId(tableId)
                    .setPartitionId(partitionId)
                    .setPartitionName("p")
                    .setBucketCount(partitionBucketCount);
            AdminReadOnlyGateway gateway =
                    new TestCoordinatorGateway() {
                        @Override
                        public CompletableFuture<MetadataResponse> metadata(
                                MetadataRequest request) {
                            return CompletableFuture.completedFuture(response);
                        }
                    };

            Cluster previousCluster = cluster;
            cluster =
                    MetadataUtils.sendMetadataRequestAndRebuildCluster(
                            gateway, true, cluster, null, null, Collections.singleton(partitionId));

            if (expectedTableBucketCount == 0) {
                assertThat(previousCluster.getBucketCount(table)).isEmpty();
            } else {
                assertThat(previousCluster.getBucketCount(table))
                        .hasValue(expectedTableBucketCount);
            }
            if (expectedTableBucketCount == 0) {
                assertThat(cluster.getBucketCount(table)).isEmpty();
            } else {
                assertThat(cluster.getBucketCount(table)).hasValue(expectedTableBucketCount);
            }
            // The partition keeps its actual count, even when smaller than the table count.
            assertThat(cluster.getBucketCount(TableOrPartition.ofPartition(partitionId)))
                    .hasValue(partitionBucketCount);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testExplicitCountDoesNotDependOnAvailableLocations(boolean partialUpdate)
            throws Exception {
        MetadataResponse response = routingResponse(3, 0, true);
        response.getTableMetadatasList().get(0).getBucketMetadatasList().get(0).setLeaderId(1);
        Cluster cluster =
                updateRouting(response, partialUpdate ? Cluster.empty() : null, partialUpdate);
        assertThat(cluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(3);
        assertThat(
                        cluster.getAvailableBucketsForPhysicalTablePath(
                                PhysicalTablePath.of(TablePath.of("db", "table"))))
                .hasSize(1);
    }

    @Test
    void testCurrentServerWithoutTableCountSupportsMixedPartitions() throws Exception {
        MetadataResponse response = routingPartitionResponse(6, 1, false);
        response.addPartitionMetadata()
                .setTableId(1)
                .setPartitionId(2)
                .setPartitionName("old")
                .setBucketCount(3);
        response.addPartitionMetadata()
                .setTableId(1)
                .setPartitionId(3)
                .setPartitionName("new")
                .setBucketCount(6);
        Cluster cluster = updateRouting(response, null, false);
        assertThat(cluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(6);
        assertThat(cluster.getBucketCount(TableOrPartition.ofPartition(2))).hasValue(3);
        assertThat(cluster.getBucketCount(TableOrPartition.ofPartition(3))).hasValue(6);
    }

    @Test
    void testEpochOrdersGrowthAndShrinkageWithoutDroppingPartitionUpdates() throws Exception {
        Cluster cluster = updateRouting(routingPartitionResponse(3, 0, true), null, false);
        cluster = updateRouting(routingPartitionResponse(6, 1, true), cluster, true);
        cluster = updateRouting(routingPartitionResponse(2, 2, true), cluster, true);
        assertThat(cluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(2);
        MetadataResponse delayed = routingPartitionResponse(6, 1, false);
        delayed.addPartitionMetadata()
                .setTableId(1)
                .setPartitionId(2)
                .setPartitionName("old")
                .setBucketCount(6);
        cluster = updateRouting(delayed, cluster, true);
        assertThat(cluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(2);
        assertThat(cluster.getBucketCountEpoch(1)).hasValue(2);
        assertThat(cluster.getBucketCount(TableOrPartition.ofPartition(2))).hasValue(6);
        Cluster stable = cluster;
        assertThatThrownBy(() -> updateRouting(routingResponse(6, 2, true), stable, true))
                .hasCauseInstanceOf(StaleMetadataException.class);
    }

    @ParameterizedTest
    @CsvSource({"false, 0", "true, 0", "true, -1"})
    void testUnresolvedPartitionCountIsRejected(boolean explicit, int count) throws Exception {
        Cluster cluster = updateRouting(routingPartitionResponse(6, 1, true), null, false);
        MetadataResponse response = routingPartitionResponse(6, 1, true);
        PbPartitionMetadata partition =
                response.addPartitionMetadata()
                        .setTableId(1)
                        .setPartitionId(2)
                        .setPartitionName("p");
        if (explicit) {
            partition.setBucketCount(count);
        }
        assertThatThrownBy(() -> updateRouting(response, cluster, true))
                .hasCauseInstanceOf(StaleMetadataException.class);
    }

    @ParameterizedTest
    @CsvSource({"0, 0", "-1, 0", "3, -1"})
    void testInvalidExplicitLayoutIsNotTreatedAsLegacy(int count, long epoch) {
        MetadataResponse response = routingResponse(3, 0, true);
        response.getTableMetadatasList().get(0).setBucketCount(count).setBucketCountEpoch(epoch);
        assertThatThrownBy(() -> updateRouting(response, null, false))
                .hasCauseInstanceOf(StaleMetadataException.class);
    }

    @Test
    void testInvalidationRetainsEpochAgainstStaleTableInfo() throws Exception {
        TablePath path = TablePath.of("db", "table");
        Cluster cluster =
                updateRouting(routingResponse(3, 1, true), null, false)
                        .invalidPhysicalTableBucketMeta(
                                Collections.singleton(PhysicalTablePath.of(path)));
        TableInfo stale =
                TableInfo.of(path, 1, 0, DATA1_TABLE_DESCRIPTOR, DEFAULT_REMOTE_DATA_DIR, 0, 0);
        assertThatThrownBy(() -> cluster.getBucketCountOrFallback(stale, null))
                .isInstanceOf(org.apache.fluss.exception.InvalidBucketRoutingException.class);
        assertThat(cluster.getBucketCountEpoch(1)).hasValue(1);
    }

    @ParameterizedTest
    @CsvSource({
        "-1, idx, 2, 0",
        "1, idx, 2, 0",
        "2, '', 2, 0",
        "2, idx, 0, 0",
        "2, idx, 2, -1",
        "2, idx, 2, 2",
        "3, other, 2, 0",
        "2, other, 2, 0"
    })
    void testRejectMalformedIndex(long id, String name, int count, int bucket) throws Exception {
        MetadataResponse response = routingResponse(3, 1, true);
        PbTableMetadata table = response.getTableMetadatasList().get(0);
        table.addIndexMetadata().setIndexTableId(3).setIndexName("other").setBucketCount(1);
        Cluster original = updateRouting(response, null, false);
        table.addIndexMetadata()
                .setIndexTableId(id)
                .setIndexName(name)
                .setBucketCount(count)
                .addBucketMetadata()
                .setBucketId(bucket);
        assertThatThrownBy(() -> updateRouting(response, original, true))
                .hasCauseInstanceOf(StaleMetadataException.class);
        assertThat(original.getIndexMetadataById()).containsOnlyKeys(3L);
    }

    @Test
    void testPartialRefreshRejectsIndexIdOfAnotherTable() throws Exception {
        MetadataResponse response = routingResponse(1, 1, true);
        PbTableMetadata table = response.getTableMetadataAt(0);
        table.addIndexMetadata()
                .setIndexTableId(3)
                .setIndexName("idx")
                .setBucketCount(1)
                .addBucketMetadata()
                .setBucketId(0)
                .setLeaderId(1);
        Cluster original = updateRouting(response, null, false);

        table.setTableId(2).getTablePath().setTableName("other");
        assertThatThrownBy(() -> updateRouting(response, original, true))
                .hasCauseInstanceOf(StaleMetadataException.class);
        assertThat(original.getIndexMetadata(1, "idx").get().getMainTablePath())
                .isEqualTo(TablePath.of("db", "table"));
        assertThat(original.leaderFor(new TableBucket(3, 0))).isEqualTo(1);
    }

    @Test
    void testIndexDiscoveryPropagatesStaleRegistrationFromServer() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.BOOTSTRAP_SERVERS, Collections.singletonList("localhost:8080"));
        AtomicBoolean stale = new AtomicBoolean(true);
        MetadataResponse other = routingResponse(3, 1, true);
        other.getTableMetadataAt(0).setTableId(2).getTablePath().setTableName("other");
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, key) -> {
                            if (node.id() >= 0 && stale.getAndSet(false)) {
                                throw new LeaderNotAvailableException("Stale index registration");
                            }
                            return CompletableFuture.completedFuture(
                                    node.id() < 0 ? routingResponse(3, 1, true) : other);
                        });
        MetadataUpdater updater = new MetadataUpdater(conf, client);
        assertThatThrownBy(
                        () -> updater.resolveIndexMetadata(TablePath.of("db", "table"), 1, "idx"))
                .isInstanceOf(LeaderNotAvailableException.class);
        TablePath path = TablePath.of("db", "other");
        updater.updateMetadata(Collections.singleton(path), null, null);
        assertThat(updater.getCluster().getTableId(path)).contains(2L);
    }

    @Test
    void testIndexRefreshBootstrapsWhenCachedServerIsUnavailable() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.BOOTSTRAP_SERVERS, Collections.singletonList("localhost:8080"));
        MetadataResponse response = routingResponse(1, 1, true);
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, key) -> {
                            if (node.id() == 1) {
                                throw new NetworkException("Server unavailable");
                            }
                            return CompletableFuture.completedFuture(response);
                        });
        MetadataUpdater updater = new MetadataUpdater(conf, client);
        TablePath path = TablePath.of("db", "table");
        IndexMetadata index = new IndexMetadata(2, 1, path, "idx", 1);
        assertThatThrownBy(() -> updater.getCachedIndexLeader(index, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> updater.resolveIndexMetadata(path, 1, "idx"))
                .isInstanceOf(NetworkException.class);
        response.getTabletServerAt(0).setNodeId(2);
        response.getTableMetadataAt(0)
                .addIndexMetadata()
                .setIndexTableId(2)
                .setIndexName("idx")
                .setBucketCount(1)
                .addBucketMetadata()
                .setBucketId(0)
                .setLeaderId(2);
        assertThat(updater.leaderForIndex(index, 0)).isEqualTo(2);
        assertThat(updater.getCachedIndexLeader(index, 0)).isEqualTo(2);
        assertThatThrownBy(() -> updater.getCachedIndexLeader(index, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testIndexLeaderCacheAndEviction() {
        MetadataResponse response = routingResponse(1, 1, true);
        PbTableMetadata table = response.getTableMetadataAt(0);
        for (long id = 2; id <= 3; id++) {
            table.addIndexMetadata()
                    .setIndexTableId(id)
                    .setIndexName("idx" + id)
                    .setBucketCount(1)
                    .addBucketMetadata()
                    .setBucketId(0)
                    .setLeaderId(1);
        }
        AtomicInteger requests = new AtomicInteger();
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.BOOTSTRAP_SERVERS, Collections.singletonList("localhost:8080"));
        MetadataUpdater updater =
                new MetadataUpdater(
                        conf,
                        new TestingRpcClient(
                                (node, key) -> {
                                    requests.incrementAndGet();
                                    return CompletableFuture.completedFuture(response);
                                }));
        TablePath path = TablePath.of("db", "table");
        IndexMetadata index = updater.resolveIndexMetadata(path, 1, "idx2");
        IndexMetadata sibling = updater.resolveIndexMetadata(path, 1, "idx3");
        requests.set(0);
        assertThat(updater.leaderForIndex(index, 0)).isEqualTo(1);
        assertThat(requests.get()).isZero();
        updater.evictIndexMetadata(index.getIndexTableId());
        assertThat(updater.getCluster().getIndexMetadata(2)).isEmpty();
        assertThat(updater.getCachedIndexLeader(sibling, 0)).isEqualTo(1);
        table.clearIndexMetadata();
        table.addIndexMetadata().setIndexTableId(3).setIndexName("idx3").setBucketCount(1);
        assertThatThrownBy(() -> updater.leaderForIndex(index, 0))
                .isInstanceOf(TableNotExistException.class);
        assertThat(requests.get()).isOne();
    }

    @Test
    void testEvictionDuringTopologyRefresh() throws Exception {
        MetadataResponse response = routingResponse(1, 1, true);
        response.getTableMetadataAt(0)
                .addIndexMetadata()
                .setIndexTableId(2)
                .setIndexName("idx")
                .setBucketCount(1);
        Cluster initial = updateRouting(response, null, false);
        response.clearTableMetadata();
        response.getTabletServerAt(0).setNodeId(3);
        CompletableFuture<MetadataUpdater> owner = new CompletableFuture<>();
        TestingRpcClient client =
                new TestingRpcClient(
                        (node, key) -> {
                            owner.join().evictIndexMetadata(2);
                            return CompletableFuture.completedFuture(response);
                        });
        MetadataUpdater updater = new MetadataUpdater(client, new Configuration(), initial);
        owner.complete(updater);
        updater.refreshClusterUntilAvailable();
        assertThat(updater.getCluster().getIndexMetadata(2)).isEmpty();
        assertThat(updater.getCluster().getTabletServer(3)).isNotNull();
    }

    @Test
    void testFailedTableRequestKeepsBootstrap() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.BOOTSTRAP_SERVERS, Collections.singletonList("localhost:8080"));
        MetadataResponse response = routingResponse(1, 1, true);
        response.clearTableMetadata();
        MetadataUpdater updater =
                new MetadataUpdater(
                        new TestingRpcClient(
                                (node, key) -> CompletableFuture.completedFuture(response)),
                        conf,
                        Cluster.empty());
        assertThatThrownBy(
                        () -> updater.resolveIndexMetadata(TablePath.of("db", "table"), 1, "idx"))
                .isInstanceOf(TableNotExistException.class);
        assertThat(updater.getCluster().getTabletServer(1)).isNotNull();
    }

    @Test
    void testBootstrapFailureIsRetriable() {
        Configuration conf = new Configuration();
        conf.set(
                ConfigOptions.BOOTSTRAP_SERVERS, Arrays.asList("localhost:8080", "localhost:8081"));
        MetadataUpdater updater =
                new MetadataUpdater(
                        new TestingRpcClient(
                                (node, key) -> {
                                    throw new NetworkException("offline");
                                }),
                        conf,
                        Cluster.empty());
        assertThatThrownBy(
                        () -> updater.resolveIndexMetadata(TablePath.of("db", "table"), 1, "idx"))
                .isInstanceOf(StaleMetadataException.class);
    }

    @Test
    void testLaggingIndexCache() throws Exception {
        MetadataResponse response = routingResponse(1, 1, true);
        response.getTableMetadataAt(0)
                .addIndexMetadata()
                .setIndexTableId(2)
                .setIndexName("idx")
                .setBucketCount(1);
        MetadataUpdater updater =
                new MetadataUpdater(
                        null, new Configuration(), updateRouting(response, null, false));
        TablePath path = TablePath.of("db", "table");
        assertThat(updater.getCachedIndexLeader(new IndexMetadata(3, 1, path, "idx", 1), 0))
                .isNull();
        assertThat(updater.getCachedIndexLeader(new IndexMetadata(5, 4, path, "idx", 1), 0))
                .isNull();
    }

    @Test
    void testRejectOlderTableAndIndexGeneration() throws Exception {
        MetadataResponse response = routingResponse(1, 1, true);
        PbTableMetadata table = response.getTableMetadataAt(0);
        table.setTableId(4);
        PbIndexMetadata index =
                table.addIndexMetadata().setIndexTableId(6).setIndexName("idx").setBucketCount(1);
        Cluster current = updateRouting(response, null, false);
        index.setIndexTableId(5);
        assertThatThrownBy(() -> updateRouting(response, current, true))
                .hasRootCauseInstanceOf(StaleMetadataException.class);
        assertThat(current.getIndexMetadata(4, "idx"))
                .map(IndexMetadata::getIndexTableId)
                .hasValue(6L);
        index.setIndexTableId(6);
        table.setTableId(1);
        assertThatThrownBy(() -> updateRouting(response, current, true))
                .hasRootCauseInstanceOf(StaleMetadataException.class);
    }

    @Test
    void testIndexLeaderRecoveryAndInvalidation() {
        MetadataResponse response = routingResponse(3, 2, true);
        PbTableMetadata table = response.getTableMetadatasList().get(0);
        table.getBucketMetadatasList().get(0).setLeaderId(1);
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.BOOTSTRAP_SERVERS, Collections.singletonList("localhost:8080"));
        MetadataUpdater updater =
                new MetadataUpdater(
                        conf,
                        new TestingRpcClient(
                                (node, key) -> CompletableFuture.completedFuture(response)));
        TablePath path = TablePath.of("db", "table");
        PbIndexMetadata index =
                table.addIndexMetadata().setIndexTableId(2).setIndexName("idx").setBucketCount(4);
        index.addBucketMetadata().setBucketId(0).setLeaderId(-1);
        IndexMetadata original = updater.resolveIndexMetadata(path, 1, "idx");
        assertThat(original.getBucketCount()).isEqualTo(4);
        Cluster offline = updater.getCluster();
        assertThat(offline.getIndexBucketLocationsById()).doesNotContainKey(2L);
        assertThat(offline.invalidateIndexRoutes(2)).isSameAs(offline);
        assertThat(updater.getCachedIndexLeader(original, 0)).isNull();
        assertThatThrownBy(() -> updater.leaderForIndex(original, 0))
                .isInstanceOf(LeaderNotAvailableException.class);
        IndexMetadata wrongOwner = new IndexMetadata(2, 4, path, "idx", 4);
        assertThatThrownBy(() -> updater.getCachedIndexLeader(wrongOwner, 0))
                .isInstanceOf(TableNotExistException.class);
        index.getBucketMetadatasList().get(0).setLeaderId(2);
        assertThat(updater.leaderForIndex(original, 0)).isEqualTo(2);
        assertThat(updater.getCachedIndexLeader(original, 0)).isEqualTo(2);
        index.setIndexTableId(-1);
        table.setBucketCountEpoch(1);
        assertThatThrownBy(() -> updater.leaderForIndex(original, 1))
                .isInstanceOf(LeaderNotAvailableException.class);
        assertThat(updater.getCachedIndexLeader(original, 0)).isEqualTo(2);
        updater.invalidateIndexRoutes(2);
        assertThat(updater.getCachedIndexLeader(original, 0)).isNull();
        assertThat(updater.getCluster().leaderFor(new TableBucket(1, 0))).isEqualTo(1);
        assertThat(updater.resolveIndexMetadata(path, 1, "idx").getBucketCount()).isEqualTo(4);
    }

    @Test
    void testIndexAndTableGenerationChanges() {
        MetadataResponse response = routingResponse(3, 2, true);
        PbTableMetadata table = response.getTableMetadataAt(0);
        PbIndexMetadata index =
                table.addIndexMetadata().setIndexTableId(2).setIndexName("idx").setBucketCount(4);
        MetadataUpdater updater = indexUpdater(response);
        TablePath path = TablePath.of("db", "table");
        IndexMetadata original = updater.resolveIndexMetadata(path, 1, "idx");
        index.setIndexTableId(3);
        table.setBucketCountEpoch(2);
        assertThatThrownBy(() -> updater.leaderForIndex(original, 0))
                .isInstanceOf(TableNotExistException.class)
                .hasMessageContaining("no longer has ID 2");
        assertThatThrownBy(() -> updater.getCachedIndexLeader(original, 0))
                .isInstanceOf(TableNotExistException.class)
                .hasMessageContaining("no longer has ID 2");
        assertThat(updater.getCluster().getIndexMetadata(2)).isEmpty();
        IndexMetadata recreated = updater.resolveIndexMetadata(path, 1, "idx");
        updater.invalidateIndexRoutes(3);
        table.setTableId(4);
        index.setIndexTableId(5);
        assertThatThrownBy(() -> updater.leaderForIndex(recreated, 0))
                .isInstanceOf(TableNotExistException.class);
        assertThatThrownBy(() -> updater.getCachedIndexLeader(recreated, 0))
                .isInstanceOf(TableNotExistException.class)
                .hasMessageContaining("no longer has ID 1");
        assertThat(updater.getCluster().getIndexMetadata(3)).isEmpty();
    }

    private static MetadataUpdater indexUpdater(MetadataResponse response) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.BOOTSTRAP_SERVERS, Collections.singletonList("localhost:8080"));
        return new MetadataUpdater(
                conf,
                new TestingRpcClient((node, key) -> CompletableFuture.completedFuture(response)));
    }

    @Test
    void testMalformedAndMissingIndexRefresh() {
        MetadataResponse response = routingResponse(3, 2, true);
        PbIndexMetadata index =
                response.getTableMetadataAt(0)
                        .setTableId(4)
                        .addIndexMetadata()
                        .setIndexTableId(5)
                        .setIndexName("idx")
                        .setBucketCount(4);
        MetadataUpdater updater = indexUpdater(response);
        TablePath path = TablePath.of("db", "table");
        IndexMetadata replacement = updater.resolveIndexMetadata(path, 4, "idx");
        updater.invalidateIndexRoutes(5);
        Cluster previous = updater.getCluster();
        index.setBucketCount(0);
        assertThatThrownBy(() -> updater.leaderForIndex(replacement, 0))
                .isInstanceOf(StaleMetadataException.class);
        assertThat(updater.getCluster()).isSameAs(previous);
        response.clearTableMetadata();
        assertThatThrownBy(() -> updater.leaderForIndex(replacement, 0))
                .isInstanceOf(TableNotExistException.class);
        assertThat(updater.getCachedIndexLeader(replacement, 0)).isNull();
        assertThat(updater.getCluster().leaderFor(new TableBucket(5, 0))).isNull();
        assertThatThrownBy(() -> updater.resolveIndexMetadata(path, 4, "idx"))
                .isInstanceOf(TableNotExistException.class);
    }

    private static MetadataResponse routingResponse(int count, long epoch, boolean explicit) {
        MetadataResponse response = new MetadataResponse();
        response.addTabletServer().setNodeId(1).setHost("localhost").setPort(8080);
        PbTableMetadata table =
                response.addTableMetadata()
                        .setTableId(1)
                        .setTableJson(DATA1_TABLE_DESCRIPTOR.withBucketCount(count).toJsonBytes())
                        .setBucketCountEpoch(epoch);
        table.setTablePath().setDatabaseName("db").setTableName("table");
        table.addBucketMetadata().setBucketId(0);
        if (explicit) {
            table.setBucketCount(count);
        }
        return response;
    }

    @Test
    void testPartitionOnlyLegacyResponseUsesCachedTableCount() throws Exception {
        MetadataResponse tableResponse = routingPartitionResponse(3, 0, false);
        tableResponse.getTableMetadatasList().get(0).clearBucketCountEpoch();
        Cluster cachedCluster = updateRouting(tableResponse, null, false);
        assertThat(cachedCluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(3);
        assertThat(cachedCluster.getBucketCountEpoch(1)).hasValue(0);

        MetadataResponse partitionResponse = new MetadataResponse();
        partitionResponse.addTabletServer().setNodeId(1).setHost("localhost").setPort(8080);
        partitionResponse
                .addPartitionMetadata()
                .setTableId(1)
                .setPartitionId(2)
                .setPartitionName("p")
                .addBucketMetadata()
                .setBucketId(0)
                .setLeaderId(1);

        Cluster updatedCluster = updateRouting(partitionResponse, cachedCluster, true);

        assertThat(updatedCluster.getBucketCount(TableOrPartition.ofTable(1))).hasValue(3);
        assertThat(updatedCluster.getBucketCountEpoch(1)).hasValue(0);
        assertThat(updatedCluster.getBucketCount(TableOrPartition.ofPartition(2))).hasValue(3);
        assertThat(
                        updatedCluster
                                .getBucketLocationsByPath()
                                .get(PhysicalTablePath.of("db", "table", "p")))
                .hasSize(1);
    }

    @Test
    void testExplicitCountWithoutEpochDoesNotEnableLegacyFallback() {
        MetadataResponse response = routingPartitionResponse(6, 1, true);
        response.getTableMetadatasList().get(0).clearBucketCountEpoch();
        response.addPartitionMetadata().setTableId(1).setPartitionId(2).setPartitionName("p");
        assertThatThrownBy(() -> updateRouting(response, null, false))
                .hasCauseInstanceOf(StaleMetadataException.class);
    }

    private static MetadataResponse routingPartitionResponse(
            int count, long epoch, boolean explicit) {
        MetadataResponse response = routingResponse(count, epoch, explicit);
        response.getTableMetadatasList()
                .get(0)
                .setTableJson(
                        DATA1_PARTITIONED_TABLE_DESCRIPTOR.withBucketCount(count).toJsonBytes());
        return response;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionWithoutParentMetadataIsNotPublished(boolean partialUpdate) {
        MetadataResponse response = new MetadataResponse();
        response.addTabletServer().setNodeId(1).setHost("localhost").setPort(8080);
        response.addPartitionMetadata()
                .setTableId(1)
                .setPartitionId(2)
                .setPartitionName("p")
                .setBucketCount(3);
        assertThatThrownBy(
                        () ->
                                updateRouting(
                                        response,
                                        partialUpdate ? Cluster.empty() : null,
                                        partialUpdate))
                .hasCauseInstanceOf(StaleMetadataException.class);
    }

    private static Cluster updateRouting(MetadataResponse response, Cluster origin, boolean partial)
            throws Exception {
        return MetadataUtils.sendMetadataRequestAndRebuildCluster(
                new TestCoordinatorGateway() {
                    @Override
                    public CompletableFuture<MetadataResponse> metadata(MetadataRequest request) {
                        return CompletableFuture.completedFuture(response);
                    }
                },
                partial,
                origin,
                null,
                null,
                null);
    }

    private static final class TestingAdminReadOnlyGateway extends TestCoordinatorGateway {

        private final int maxRetryCount;
        private int retryCount;

        public TestingAdminReadOnlyGateway(int maxRetryCount) {
            this.maxRetryCount = maxRetryCount;
        }

        @Override
        public CompletableFuture<MetadataResponse> metadata(MetadataRequest request) {
            retryCount++;
            if (retryCount <= maxRetryCount) {
                throw new StaleMetadataException("The metadata is stale.");
            } else {
                MetadataResponse metadataResponse =
                        buildMetadataResponse(
                                CS_NODE,
                                Collections.singleton(TS_NODE),
                                Collections.emptyList(),
                                Collections.emptyList());
                return CompletableFuture.completedFuture(metadataResponse);
            }
        }
    }
}
