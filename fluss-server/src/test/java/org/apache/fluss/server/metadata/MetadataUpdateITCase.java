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

package org.apache.fluss.server.metadata;

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestData;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.PbBucketMetadata;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.server.coordinator.CoordinatorTestUtils.indexedPartitionedTable;
import static org.apache.fluss.server.testutils.PartitionMetadataAssert.assertPartitionMetadata;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createPartition;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createTable;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropPartitionRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newMetadataRequest;
import static org.apache.fluss.server.testutils.TableMetadataAssert.assertTableMetadata;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** IT Case for metadata update. */
class MetadataUpdateITCase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder().setNumOfTabletServers(3).build();

    private final TestTableNames tableNames = new TestTableNames();
    private final TablePath data1TablePath = tableNames.tablePath(TestData.DATA1_TABLE_PATH);
    private final TablePath data2TablePath = tableNames.tablePath(TestData.DATA2_TABLE_PATH);

    private CoordinatorGateway coordinatorGateway;
    private ServerNode coordinatorServerNode;
    private ZooKeeperClient zkClient;
    private MetadataManager metadataManager;

    @BeforeEach
    void setup() {
        coordinatorGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        coordinatorServerNode = FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode();
        zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        metadataManager =
                new MetadataManager(
                        FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true));
    }

    @Test
    void testInternalPartitionTombstoneFoundationPropagation() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "partition_tombstone_foundation");
        long tableId = createIndexedTable(path);
        verifyTombstoneOnAllServers(tableId, PartitionTombstone.EMPTY);
        PartitionSpec spec = new PartitionSpec(Collections.singletonMap("p", "one"));
        long partitionId = createPartition(FLUSS_CLUSTER_EXTENSION, path, spec, false);
        coordinatorGateway.dropPartition(newDropPartitionRequest(path, spec, false)).get();
        PartitionTombstone baseline = PartitionTombstone.EMPTY.withDeletedPartition(partitionId);
        assertThat(zkClient.getPartitionTombstones(Collections.singletonMap(tableId, path)))
                .containsEntry(tableId, baseline);
        verifyTombstoneOnAllServers(tableId, baseline);

        int serverId = FLUSS_CLUSTER_EXTENSION.getTabletServers().iterator().next().getServerId();
        FLUSS_CLUSTER_EXTENSION.restartTabletServer(serverId, new Configuration());
        verifyTombstoneOnAllServers(tableId, baseline);

        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        try {
            FLUSS_CLUSTER_EXTENSION
                    .getTabletServers()
                    .forEach(server -> server.getMetadataCache().clearTableMetadata());
        } finally {
            FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
        }
        verifyTombstoneOnAllServers(tableId, baseline);

        coordinatorGateway
                .dropTable(newDropTableRequest(path.getDatabaseName(), path.getTableName(), false))
                .get();
        assertThat(
                        zkClient.getCuratorClient()
                                .checkExists()
                                .forPath(ZkData.PartitionTombstoneZNode.path(path, tableId)))
                .isNull();
        long replacementId = createIndexedTable(path);
        assertThat(replacementId).isGreaterThan(tableId);
        verifyTombstoneOnAllServers(replacementId, PartitionTombstone.EMPTY);
        verifyTombstoneOnAllServers(tableId, null);
    }

    @Test
    void testAutoPartitionExpiryPublishesTombstone() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "partition_tombstone_expiry");
        long tableId = createIndexedTable(path);
        String expired = "20000101";
        PartitionSpec spec = new PartitionSpec(Collections.singletonMap("p", expired));
        long partitionId = createPartition(FLUSS_CLUSTER_EXTENSION, path, spec, false);
        TableRegistration table = metadataManager.getTableRegistration(path);
        Map<String, String> properties = new HashMap<>(table.properties);
        properties.put(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "true");
        properties.put(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key(), "1");
        zkClient.updateTable(path, table.newProperties(properties, table.customProperties));

        PartitionTombstone baseline = PartitionTombstone.EMPTY.withDeletedPartition(partitionId);
        verifyTombstoneOnAllServers(tableId, baseline);
        assertThat(zkClient.getPartition(path, expired)).isEmpty();
    }

    private long createIndexedTable(TablePath path) {
        metadataManager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        TableAssignment indexAssignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        return metadataManager.createTableWithIndexes(
                path,
                zkClient.getDefaultRemoteDataDir(),
                indexedPartitionedTable("p"),
                null,
                Collections.singletonMap("by_id", indexAssignment),
                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                false);
    }

    private void verifyTombstoneOnAllServers(long tableId, @Nullable PartitionTombstone expected) {
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(FLUSS_CLUSTER_EXTENSION.getTabletServers())
                                .extracting(
                                        server ->
                                                server.getMetadataCache()
                                                        .getSnapshot()
                                                        .getPartitionTombstones()
                                                        .get(tableId))
                                .containsOnly(expected));
    }

    @Test
    void testMetadataRequestReloadsIncompleteTableCache() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "incomplete_table_metadata");
        long tableId = createTable(FLUSS_CLUSTER_EXTENSION, tablePath, DATA1_TABLE_DESCRIPTOR);
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();

        TabletServer tabletServer = FLUSS_CLUSTER_EXTENSION.getTabletServers().iterator().next();
        TabletServerMetadataCache cache = tabletServer.getMetadataCache();
        TableMetadata complete = getTableMetadataFromZk(tablePath, tableId);
        cache.updateTableMetadata(
                new TableMetadata(
                        complete.getTableInfo(),
                        Collections.singletonList(complete.getBucketMetadataList().get(0))));

        TabletServerGateway gateway =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(tabletServer.getServerId());
        MetadataResponse response =
                gateway.metadata(newMetadataRequest(Collections.singletonList(tablePath))).get();
        assertThat(response.getTableMetadatasList()).hasSize(1);
        assertThat(response.getTableMetadatasList().get(0).getBucketCount()).isEqualTo(3);
        assertThat(response.getTableMetadatasList().get(0).getBucketMetadatasList())
                .extracting(PbBucketMetadata::getBucketId)
                .containsExactlyInAnyOrder(0, 1, 2);
        assertThat(cache.getTableMetadata(tablePath).get().getBucketMetadataList())
                .extracting(BucketMetadata::getBucketId)
                .containsExactlyInAnyOrder(0, 1, 2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMetadataRequestReloadsIncompletePartitionCache(boolean explicitCount)
            throws Exception {
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "incomplete_partition_metadata_" + explicitCount);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(3)
                        .partitionedBy("b")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, false)
                        .build();
        long tableId = createTable(FLUSS_CLUSTER_EXTENSION, tablePath, descriptor);
        String partitionName = "p1";
        long partitionId =
                createPartition(
                        FLUSS_CLUSTER_EXTENSION,
                        tablePath,
                        new PartitionSpec(Collections.singletonMap("b", partitionName)),
                        false);
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();

        TabletServer tabletServer = FLUSS_CLUSTER_EXTENSION.getTabletServers().iterator().next();
        TabletServerMetadataCache cache = tabletServer.getMetadataCache();
        PartitionMetadata complete =
                getPartitionMetadataFromZk(tableId, partitionName, partitionId);
        cache.clearTableMetadata();
        cache.updateTableMetadata(
                new TableMetadata(metadataManager.getTable(tablePath), Collections.emptyList()));
        cache.updatePartitionMetadata(
                new PartitionMetadata(
                        tableId,
                        partitionName,
                        partitionId,
                        Collections.singletonList(complete.getBucketMetadataList().get(0)),
                        explicitCount ? 3 : null));

        TabletServerGateway gateway =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(tabletServer.getServerId());
        MetadataRequest request = newMetadataRequest(Collections.singletonList(tablePath));
        request.addPartitionsId(partitionId);
        MetadataResponse response = gateway.metadata(request).get();
        assertThat(response.getTableMetadatasList()).hasSize(1);
        assertThat(response.getTableMetadatasList().get(0).getBucketMetadatasList()).isEmpty();
        assertThat(response.getPartitionMetadatasList()).hasSize(1);
        assertThat(response.getPartitionMetadatasList().get(0).getBucketCount()).isEqualTo(3);
        assertThat(response.getPartitionMetadatasList().get(0).getBucketMetadatasList())
                .extracting(PbBucketMetadata::getBucketId)
                .containsExactlyInAnyOrder(0, 1, 2);
        PartitionMetadata restored =
                cache.getPartitionMetadata(PhysicalTablePath.of(tablePath, partitionName)).get();
        assertThat(restored.getBucketCount()).isEqualTo(3);
        assertThat(restored.getBucketMetadataList())
                .extracting(BucketMetadata::getBucketId)
                .containsExactlyInAnyOrder(0, 1, 2);
    }

    @Test
    void testMetadataUpdateForServerStartAndStop() throws Exception {
        // get metadata and check it
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();

        Map<Long, TableContext> expectedTablePathById = new HashMap<>();
        // create non-partitioned table
        long tableId1 =
                createTable(FLUSS_CLUSTER_EXTENSION, data1TablePath, DATA1_TABLE_DESCRIPTOR);
        expectedTablePathById.put(
                tableId1, new TableContext(false, false, data1TablePath, tableId1, null));
        // create partitioned table
        long tableId2 =
                createTable(
                        FLUSS_CLUSTER_EXTENSION,
                        data2TablePath,
                        DATA1_PARTITIONED_TABLE_DESCRIPTOR);
        expectedTablePathById.put(
                tableId2, new TableContext(false, true, data2TablePath, tableId2, null));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // now, start one tablet server and check it
        FLUSS_CLUSTER_EXTENSION.startTabletServer(3);
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                4,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // now, kill one tablet server and check it
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(1);
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // check when coordinator start, it should send update metadata request
        // to all tablet servers

        // let's stop the coordinator server
        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        // then kill one tablet server again
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(2);
        // let's start the coordinator server again;
        FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
        coordinatorServerNode = FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode();
        // check the metadata again
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                2,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // add back tablet server2
        FLUSS_CLUSTER_EXTENSION.startTabletServer(2);
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));
    }

    @Test
    void testMetadataUpdateForTableCreateAndDrop() throws Exception {
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
        Map<Long, TableContext> expectedTablePathById = new HashMap<>();
        assertUpdateMetadataEquals(
                coordinatorServerNode, 3, expectedTablePathById, Collections.emptyMap());

        long tableId = createTable(FLUSS_CLUSTER_EXTENSION, data1TablePath, DATA1_TABLE_DESCRIPTOR);
        expectedTablePathById.put(
                tableId, new TableContext(false, false, data1TablePath, tableId, null));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // create a partitioned table.
        TablePath partitionTablePath = tableNames.tablePath("test_db_1", "test_partition_table_1");
        TableDescriptor partitionTableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(3)
                        .partitionedBy("b")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, false)
                        .build();
        long partitionedTableId =
                createTable(FLUSS_CLUSTER_EXTENSION, partitionTablePath, partitionTableDescriptor);
        expectedTablePathById.put(
                partitionedTableId,
                new TableContext(false, true, partitionTablePath, partitionedTableId, null));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // test drop table.
        coordinatorGateway.dropTable(
                newDropTableRequest(
                        data1TablePath.getDatabaseName(), data1TablePath.getTableName(), false));
        expectedTablePathById.put(
                tableId, new TableContext(true, false, data1TablePath, tableId, null));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // test drop table.
        // TODO, this is a bug, which will cause CoordinatorServer cache contains residual
        // tablePath, trace by: https://github.com/apache/fluss/issues/898
        //        coordinatorGateway.dropTable(
        //                newDropTableRequest(
        //                        partitionTablePath.getDatabaseName(),
        //                        partitionTablePath.getTableName(),
        //                        false));
        //        expectedTablePathById.put(partitionedTableId, new TablePathTuple(true, true,
        // partitionTablePath,
        //        partitionedTableId, null));
        //        retry(
        //                Duration.ofMinutes(1),
        //                () ->
        //                        assertUpdateMetadataEquals(
        //                                coordinatorServerNode,
        //                                3,
        //                                expectedTablePathById,
        //                                Collections.emptyMap()));
    }

    @Test
    void testMetadataUpdateForPartitionCreateAndDrop() throws Exception {
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
        Map<Long, TableContext> expectedTablePathById = new HashMap<>();
        Map<Long, TableContext> expectedPartitionNameById = new HashMap<>();
        assertUpdateMetadataEquals(
                coordinatorServerNode, 3, expectedTablePathById, Collections.emptyMap());

        // create a partitioned table.
        TablePath partitionTablePath = tableNames.tablePath("test_db_1", "test_partition_table_1");
        TableDescriptor partitionTableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(3)
                        .partitionedBy("b")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, false)
                        .build();
        long partitionedTableId =
                createTable(FLUSS_CLUSTER_EXTENSION, partitionTablePath, partitionTableDescriptor);
        expectedTablePathById.put(
                partitionedTableId,
                new TableContext(false, true, partitionTablePath, partitionedTableId, null));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                Collections.emptyMap()));

        // create two new partitions.
        String partitionName1 = "b1";
        String partitionName2 = "b2";
        long partitionId1 =
                createPartition(
                        FLUSS_CLUSTER_EXTENSION,
                        partitionTablePath,
                        new PartitionSpec(Collections.singletonMap("b", partitionName1)),
                        false);
        long partitionId2 =
                createPartition(
                        FLUSS_CLUSTER_EXTENSION,
                        partitionTablePath,
                        new PartitionSpec(Collections.singletonMap("b", partitionName2)),
                        false);
        expectedPartitionNameById.put(
                partitionId1,
                new TableContext(
                        false, true, partitionTablePath, partitionedTableId, partitionName1));
        expectedPartitionNameById.put(
                partitionId2,
                new TableContext(
                        false, true, partitionTablePath, partitionedTableId, partitionName2));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                expectedPartitionNameById));

        // drop one partition.
        coordinatorGateway
                .dropPartition(
                        newDropPartitionRequest(
                                partitionTablePath,
                                new PartitionSpec(Collections.singletonMap("b", partitionName1)),
                                false))
                .get();
        expectedPartitionNameById.put(
                partitionId1,
                new TableContext(
                        true, true, partitionTablePath, partitionedTableId, partitionName1));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertUpdateMetadataEquals(
                                coordinatorServerNode,
                                3,
                                expectedTablePathById,
                                expectedPartitionNameById));
    }

    private void assertUpdateMetadataEquals(
            ServerNode expectedCoordinatorServer,
            int expectedTabletServerSize,
            Map<Long, TableContext> expectedTablePathById,
            Map<Long, TableContext> expectedPartitionNameById) {
        ServerMetadataCache csMetadataCache =
                FLUSS_CLUSTER_EXTENSION.getCoordinatorServer().getMetadataCache();
        assertThat(csMetadataCache.getCoordinatorServer("FLUSS"))
                .isEqualTo(expectedCoordinatorServer);
        assertThat(csMetadataCache.getAliveTabletServerInfos().size())
                .isEqualTo(expectedTabletServerSize);

        List<TabletServerMetadataCache> metadataCacheList =
                FLUSS_CLUSTER_EXTENSION.getTabletServers().stream()
                        .map(TabletServer::getMetadataCache)
                        .collect(Collectors.toList());
        metadataCacheList.forEach(
                serverMetadataCache -> {
                    assertThat(serverMetadataCache.getCoordinatorServer("FLUSS"))
                            .isEqualTo(expectedCoordinatorServer);

                    assertThat(serverMetadataCache.getAliveTabletServerInfos().size())
                            .isEqualTo(expectedTabletServerSize);

                    expectedTablePathById.forEach(
                            (tableId, tableContext) -> {
                                if (!tableContext.isDeleted) {
                                    TablePath tablePath = tableContext.tablePath;
                                    assertThat(serverMetadataCache.getTablePath(tableId))
                                            .hasValue(tablePath);

                                    // Check table info and bucket metadata only for a
                                    // non-partitioned table.
                                    if (!tableContext.isPartitionedTable) {
                                        TableMetadata tableMetadataFromZk =
                                                getTableMetadataFromZk(tablePath, tableId);
                                        assertTableMetadata(
                                                        serverMetadataCache
                                                                .getTableMetadata(tablePath)
                                                                .get())
                                                .isEqualTo(tableMetadataFromZk);
                                    }
                                } else {
                                    assertThat(serverMetadataCache.getTablePath(tableId))
                                            .isNotPresent();
                                    assertThat(
                                                    serverMetadataCache.getTableMetadata(
                                                            tableContext.tablePath))
                                            .isEmpty();
                                }
                            });
                    expectedPartitionNameById.forEach(
                            (partitionId, tableContext) -> {
                                PhysicalTablePath physicalTablePath =
                                        PhysicalTablePath.of(
                                                tableContext.tablePath, tableContext.partitionName);
                                if (!tableContext.isDeleted) {
                                    assertThat(
                                                    serverMetadataCache.getPhysicalTablePath(
                                                            partitionId))
                                            .hasValue(physicalTablePath);

                                    PartitionMetadata partitionMetadataFromZk =
                                            getPartitionMetadataFromZk(
                                                    tableContext.tableId,
                                                    tableContext.partitionName,
                                                    partitionId);
                                    assertPartitionMetadata(
                                                    serverMetadataCache
                                                            .getPartitionMetadata(physicalTablePath)
                                                            .get())
                                            .isEqualTo(partitionMetadataFromZk);
                                } else {
                                    assertThat(
                                                    serverMetadataCache.getPhysicalTablePath(
                                                            partitionId))
                                            .isNotPresent();
                                    assertThat(
                                                    serverMetadataCache.getPartitionMetadata(
                                                            physicalTablePath))
                                            .isEmpty();
                                }
                            });
                });
    }

    private TableMetadata getTableMetadataFromZk(TablePath tablePath, long tableId) {
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        List<BucketMetadata> bucketMetadataList = new ArrayList<>();
        try {
            TableAssignment tableAssignment = zkClient.getTableAssignment(tableId).get();
            tableAssignment
                    .getBucketAssignments()
                    .forEach(
                            (bucketId, assignment) -> {
                                List<Integer> replicas = assignment.getReplicas();
                                try {
                                    LeaderAndIsr leaderAndIsr =
                                            zkClient.getLeaderAndIsr(
                                                            new TableBucket(tableId, bucketId))
                                                    .get();
                                    bucketMetadataList.add(
                                            new BucketMetadata(
                                                    bucketId,
                                                    leaderAndIsr.leader(),
                                                    leaderAndIsr.leaderEpoch(),
                                                    replicas,
                                                    leaderAndIsr.isr(),
                                                    leaderAndIsr.bucketEpoch()));
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return new TableMetadata(tableInfo, bucketMetadataList);
    }

    private PartitionMetadata getPartitionMetadataFromZk(
            long tableId, String partitionName, long partitionId) {
        List<BucketMetadata> bucketMetadataList = new ArrayList<>();
        try {
            TableAssignment tableAssignment = zkClient.getPartitionAssignment(partitionId).get();
            tableAssignment
                    .getBucketAssignments()
                    .forEach(
                            (bucketId, assignment) -> {
                                List<Integer> replicas = assignment.getReplicas();
                                try {
                                    LeaderAndIsr leaderAndIsr =
                                            zkClient.getLeaderAndIsr(
                                                            new TableBucket(
                                                                    tableId, partitionId, bucketId))
                                                    .get();
                                    bucketMetadataList.add(
                                            new BucketMetadata(
                                                    bucketId,
                                                    leaderAndIsr.leader(),
                                                    leaderAndIsr.leaderEpoch(),
                                                    replicas,
                                                    leaderAndIsr.isr(),
                                                    leaderAndIsr.bucketEpoch()));
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            return new PartitionMetadata(
                    tableId, partitionName, partitionId, bucketMetadataList, null);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static class TableContext {
        final boolean isDeleted;
        final boolean isPartitionedTable;
        final TablePath tablePath;
        final long tableId;
        final @Nullable String partitionName;

        public TableContext(
                boolean isDeleted,
                boolean isPartitionedTable,
                TablePath tablePath,
                long tableId,
                @Nullable String partitionName) {
            this.isDeleted = isDeleted;
            this.isPartitionedTable = isPartitionedTable;
            this.tablePath = tablePath;
            this.tableId = tableId;
            this.partitionName = partitionName;
        }
    }
}
