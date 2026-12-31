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

package org.apache.fluss.server.zk;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.cluster.rebalance.RebalancePlanForBucket;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.CoordinatorEpochFencedException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.InvalidUpdateVersionException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseSummary;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestData;
import org.apache.fluss.rpc.messages.DescribeBucketsRequest;
import org.apache.fluss.rpc.messages.DescribeBucketsResponse;
import org.apache.fluss.rpc.messages.GetClusterHealthRequest;
import org.apache.fluss.rpc.messages.GetClusterHealthResponse;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.PbBucketInfo;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.server.RpcServiceBase;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.entity.RegisterTableBucketLeadAndIsrInfo;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.TabletServerResource;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetDataResponse;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.server.zk.data.CoordinatorAddress;
import org.apache.fluss.server.zk.data.DatabaseRegistration;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.RebalanceTask;
import org.apache.fluss.server.zk.data.RebalanceTaskZNodeData;
import org.apache.fluss.server.zk.data.RecoverySnapshot;
import org.apache.fluss.server.zk.data.ServerTags;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.TabletServerRegistration;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.ZkData.BucketIdZNode;
import org.apache.fluss.server.zk.data.ZkData.BucketSnapshotIdZNode;
import org.apache.fluss.server.zk.data.ZkData.LeaderAndIsrZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionIdZNode;
import org.apache.fluss.server.zk.data.ZkData.TableIdZNode;
import org.apache.fluss.server.zk.data.ZkData.TableZNode;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.server.zk.data.lease.KvSnapshotLeaseMetadata;
import org.apache.fluss.shaded.curator5.org.apache.curator.CuratorZookeeperClient;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFramework;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.fluss.shaded.curator5.org.apache.curator.retry.RetryOneTime;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.ZooKeeper;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.client.ZKClientConfig;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.function.RunnableWithException;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.cluster.rebalance.RebalanceStatus.COMPLETED;
import static org.apache.fluss.cluster.rebalance.RebalanceStatus.NOT_STARTED;
import static org.apache.fluss.server.testutils.KvTestUtils.registerRecoverySnapshot;
import static org.apache.fluss.server.utils.TableAssignmentUtils.generateAssignment;
import static org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.common.ZKConfig.JUTE_MAXBUFFER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Test for {@link ZooKeeperClient}. */
class ZooKeeperClientTest {

    @Test
    void testRegisterTableWithIndexesIsAtomicAndFenced() throws Exception {
        TablePath path = TablePath.of("db", "indexed");
        DatabaseRegistration database = DatabaseRegistration.of(DatabaseDescriptor.EMPTY);
        zookeeperClient.registerDatabase("db", database);
        int staleDbVersion = zookeeperClient.getDatabaseWithVersion("db").get().zkVersion();
        zookeeperClient.updateDatabase("db", database);
        int dbVersion = zookeeperClient.getDatabaseWithVersion("db").get().zkVersion();
        int staleEpoch = zkEpoch.getCoordinatorEpochZkVersion();
        int epoch =
                zookeeperClient.fenceBecomeCoordinatorLeader("next").getCoordinatorEpochZkVersion();
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("p", DataTypes.STRING())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id", "p")
                        .index("idx_value", "value")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("p")
                        .distributedBy(1, "id")
                        .build();
        TableRegistration main = TableRegistration.newTable(42, remoteDataDir, descriptor);
        IndexRegistration index =
                new IndexRegistration(42, 43, 1, Collections.emptyMap(), remoteDataDir);
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        Map<String, Tuple2<IndexRegistration, TableAssignment>> indexes =
                Collections.singletonMap("idx_value", Tuple2.of(index, assignment));
        RegisterIndexedTable register =
                (databaseVersion, coordinatorEpoch) ->
                        zookeeperClient.registerTableWithIndexes(
                                path,
                                databaseVersion,
                                coordinatorEpoch,
                                schema,
                                main,
                                null,
                                indexes);
        CuratorFramework curator = zookeeperClient.getCuratorClient();
        String tableZNode = TableZNode.path(path);

        assertThatThrownBy(() -> register.run(staleDbVersion, epoch))
                .isInstanceOf(InvalidUpdateVersionException.class);
        assertThatThrownBy(
                        () ->
                                zookeeperClient.registerTableWithIndexes(
                                        TablePath.of("missing_db", "indexed"),
                                        dbVersion,
                                        epoch,
                                        schema,
                                        main,
                                        null,
                                        indexes))
                .isInstanceOf(DatabaseNotExistException.class);
        assertThatThrownBy(() -> register.run(dbVersion, staleEpoch))
                .isInstanceOf(CoordinatorEpochFencedException.class);
        assertThat(curator.checkExists().forPath(tableZNode)).isNull();
        assertThat(zookeeperClient.getTableAssignment(43)).isEmpty();

        zookeeperClient.registerTableAssignment(43, assignment);
        assertThatThrownBy(() -> register.run(dbVersion, epoch))
                .isInstanceOf(KeeperException.NodeExistsException.class);
        assertThat(curator.checkExists().forPath(tableZNode)).isNull();
        curator.delete().forPath(TableIdZNode.path(43));

        register.run(dbVersion, epoch);
        assertThat(zookeeperClient.getSchemaById(path, 1)).isPresent();
        assertThat(zookeeperClient.getIndexRegistrations(path, schema))
                .containsEntry("idx_value", index);
        assertThat(zookeeperClient.getTableAssignment(43)).contains(assignment);
        assertThat(zookeeperClient.getPartitionTombstones(Collections.singletonMap(42L, path)))
                .containsEntry(42L, PartitionTombstone.EMPTY);
        assertThatThrownBy(() -> register.run(dbVersion, epoch))
                .isInstanceOf(TableAlreadyExistException.class);
    }

    @FunctionalInterface
    private interface RegisterIndexedTable {
        void run(int databaseVersion, int coordinatorEpoch) throws Exception;
    }

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zookeeperClient;
    private static String remoteDataDir;
    private static ZkEpoch zkEpoch;

    @BeforeAll
    static void beforeAll() {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        remoteDataDir = zookeeperClient.getDefaultRemoteDataDir();
    }

    @BeforeEach
    void beforeEach() throws Exception {
        // create epoch node in beforeEach(), because it will always be cleaned up in afterEach()
        zkEpoch = zookeeperClient.fenceBecomeCoordinatorLeader("tmp");
    }

    @AfterEach
    void afterEach() {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
    }

    @AfterAll
    static void afterAll() {
        zookeeperClient.close();
    }

    @Test
    void testPartitionTombstoneCasConflictAndMissingZnode() throws Exception {
        TablePath path = TablePath.of("db", "cas");
        registerTombstoneTable(path, 42);
        registerTombstonePartition(path, "p1", 11);
        registerTombstonePartition(path, "p2", 12);
        ZooKeeperClient delayed =
                interleavingClient(
                        true,
                        () -> zookeeperClient.deletePartitionWithTombstone(path, 42, "p2", 12));
        assertThat(delayed.deletePartitionWithTombstone(path, 42, "p1", 11)).isTrue();
        assertThat(zookeeperClient.getPartitions(path)).isEmpty();
        assertThat(tombstone(path, 42))
                .isEqualTo(
                        PartitionTombstone.EMPTY.withDeletedPartition(11).withDeletedPartition(12));

        registerTombstonePartition(path, "p3", 13);
        String zkPath = ZkData.PartitionTombstoneZNode.path(path, 42);
        ZooKeeperClient missing =
                interleavingClient(
                        true, () -> zookeeperClient.getCuratorClient().delete().forPath(zkPath));
        assertThatThrownBy(() -> missing.deletePartitionWithTombstone(path, 42, "p3", 13))
                .isInstanceOf(KeeperException.NoNodeException.class);
        assertThat(zookeeperClient.getPartition(path, "p3")).isPresent();
    }

    @Test
    void testCompletedPartitionDeletionPreservesSameNameReplacement() throws Exception {
        TablePath path = TablePath.of("db", "replacement");
        registerTombstoneTable(path, 42);
        registerTombstonePartition(path, "p1", 11);
        ZooKeeperClient delayed =
                interleavingClient(
                        false,
                        () -> {
                            zookeeperClient.deletePartitionWithTombstone(path, 42, "p1", 11);
                            registerTombstonePartition(path, "p1", 12);
                        });
        assertThat(delayed.deletePartitionWithTombstone(path, 42, "p1", 11)).isTrue();
        assertThatThrownBy(() -> zookeeperClient.deletePartitionWithTombstone(path, 42, "p1", 11))
                .isInstanceOf(IllegalStateException.class);
        VersionedData<PartitionRegistration> replacement =
                zookeeperClient.getPartitionWithVersion(path, "p1").get();
        assertThat(replacement.zkVersion()).isZero();
        assertThat(replacement.data().getPartitionId()).isEqualTo(12);
        assertThat(tombstone(path, 42))
                .isEqualTo(PartitionTombstone.EMPTY.withDeletedPartition(11));
    }

    private PartitionTombstone tombstone(TablePath path, long id) throws Exception {
        return zookeeperClient.getPartitionTombstones(Collections.singletonMap(id, path)).get(id);
    }

    private void registerTombstoneTable(TablePath path, long tableId) throws Exception {
        TableDescriptor descriptor = TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
        zookeeperClient.registerFirstSchema(path, descriptor.getSchema());
        zookeeperClient.registerTableWithPartitionTombstone(
                path, TableRegistration.newTable(tableId, remoteDataDir, descriptor));
    }

    private void registerTombstonePartition(TablePath path, String name, long id) throws Exception {
        PartitionAssignment assignment =
                new PartitionAssignment(42, Collections.singletonMap(0, BucketAssignment.of(0)));
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                id, name, assignment, remoteDataDir, path, 42, 1);
    }

    private ZooKeeperClient interleavingClient(
            boolean afterTombstone, RunnableWithException action) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        return new ZooKeeperClient(zookeeperClient.getCuratorFrameworkWrapper(), conf) {
            private boolean advanced;

            @Override
            VersionedData<PartitionTombstone> readTombstone(String path) throws Exception {
                VersionedData<PartitionTombstone> captured = super.readTombstone(path);
                return afterTombstone ? advance(captured) : captured;
            }

            @Override
            public Optional<VersionedData<PartitionRegistration>> getPartitionWithVersion(
                    TablePath path, String name) throws Exception {
                Optional<VersionedData<PartitionRegistration>> captured =
                        super.getPartitionWithVersion(path, name);
                return afterTombstone ? captured : advance(captured);
            }

            private <T> T advance(T captured) throws Exception {
                if (!advanced) {
                    advanced = true;
                    action.run();
                }
                return captured;
            }
        };
    }

    @Test
    void testCoordinatorLeader() throws Exception {
        // try to get leader address, should return empty since node leader address stored in
        // zk
        assertThat(zookeeperClient.getCoordinatorLeaderAddress()).isEmpty();
        CoordinatorAddress coordinatorAddress =
                new CoordinatorAddress(
                        "2", Endpoint.fromListenersString("CLIENT://localhost1:10012"));
        // register leader address
        zookeeperClient.registerCoordinatorLeader(coordinatorAddress);
        // check get leader address
        CoordinatorAddress gottenAddress = zookeeperClient.getCoordinatorLeaderAddress().get();
        assertThat(gottenAddress).isEqualTo(coordinatorAddress);
    }

    @Test
    void testTabletServer() throws Exception {
        // try to get tablet server, should return empty
        assertThat(zookeeperClient.getTabletServer(1)).isEmpty();
        assertThat(zookeeperClient.getSortedTabletServerList()).isEmpty();
        // register two table servers
        TabletServerRegistration registration1 =
                new TabletServerRegistration(
                        "rack1",
                        Endpoint.fromListenersString("CLIENT://host1:3456"),
                        System.currentTimeMillis(),
                        TabletServerResource.unknown(),
                        null);
        TabletServerRegistration registration2 =
                new TabletServerRegistration(
                        "rack2",
                        Endpoint.fromListenersString("CLIENT://host2:3454"),
                        System.currentTimeMillis(),
                        TabletServerResource.unknown(),
                        null);
        zookeeperClient.registerTabletServer(2, registration2);
        zookeeperClient.registerTabletServer(1, registration1);
        // now get the tablet servers
        assertThat(zookeeperClient.getSortedTabletServerList()).isEqualTo(new int[] {1, 2});
        // get tablet server1
        assertThat(zookeeperClient.getTabletServer(1)).contains(registration1);
        assertThat(zookeeperClient.getTabletServer(2)).contains(registration2);
        // fetch all tablet servers
        assertThat(zookeeperClient.getTabletServers(new int[] {1, 2}))
                .containsValues(registration1, registration2);
    }

    @Test
    void testTabletAssignments() throws Exception {
        long tableId1 = 1;
        long tableId2 = 2;
        // try to get tablet assignment, should return empty
        assertThat(zookeeperClient.getTableAssignment(tableId1)).isEmpty();
        assertThat(zookeeperClient.getTableAssignment(tableId2)).isEmpty();

        TableAssignment tableAssignment1 =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(1, 4, 5))
                        .add(1, BucketAssignment.of(2, 3))
                        .build();
        TableAssignment tableAssignment2 =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(1, 2))
                        .add(1, BucketAssignment.of(3, 4, 5))
                        .build();
        zookeeperClient.registerTableAssignment(tableId1, tableAssignment1);
        zookeeperClient.registerTableAssignment(tableId2, tableAssignment2);
        assertThat(zookeeperClient.getTableAssignment(tableId1)).contains(tableAssignment1);
        assertThat(zookeeperClient.getTableAssignment(tableId2)).contains(tableAssignment2);
        assertThat(zookeeperClient.getTablesAssignments(Arrays.asList(tableId1, tableId2)))
                .containsValues(tableAssignment1, tableAssignment2);

        // An existing table id node may have no assignment when it only contains child nodes.
        long tableIdWithoutAssignment = 3L;
        zookeeperClient
                .getCuratorClient()
                .create()
                .forPath(TableIdZNode.path(tableIdWithoutAssignment), new byte[0]);
        assertThat(
                        zookeeperClient.getTablesAssignments(
                                Arrays.asList(tableId1, tableId2, tableIdWithoutAssignment)))
                .containsOnlyKeys(tableId1, tableId2)
                .containsEntry(tableId1, tableAssignment1)
                .containsEntry(tableId2, tableAssignment2);

        // test update
        TableAssignment tableAssignment3 =
                TableAssignment.builder().add(3, BucketAssignment.of(1, 5)).build();
        zookeeperClient.updateTableAssignment(
                tableId1, tableAssignment3, zkEpoch.getCoordinatorEpochZkVersion());
        assertThat(zookeeperClient.getTableAssignment(tableId1)).contains(tableAssignment3);

        // test delete
        zookeeperClient.deleteTableAssignment(tableId1);
        assertThat(zookeeperClient.getTableAssignment(tableId1)).isEmpty();
        assertThat(
                        zookeeperClient.getTablesAssignments(
                                Arrays.asList(tableId1, tableId2, tableIdWithoutAssignment)))
                .containsOnlyKeys(tableId2)
                .containsEntry(tableId2, tableAssignment2);
    }

    @Test
    void testPartitionAssignmentsWithEmptyNode() throws Exception {
        PartitionAssignment assignment =
                new PartitionAssignment(
                        1L, Collections.singletonMap(0, BucketAssignment.of(1, 2, 3)));
        CuratorFramework curatorClient = zookeeperClient.getCuratorClient();
        curatorClient
                .create()
                .creatingParentsIfNeeded()
                .forPath(PartitionIdZNode.path(1L), PartitionIdZNode.encode(assignment));
        curatorClient
                .create()
                .creatingParentsIfNeeded()
                .forPath(PartitionIdZNode.path(2L) + "/buckets/0/snapshot_seqid", new byte[0]);

        assertThat(zookeeperClient.getPartitionsAssignments(Arrays.asList(1L, 2L, 3L)))
                .containsOnlyKeys(1L)
                .containsEntry(1L, assignment);
    }

    @Test
    void testPartitionAssignmentsWithMalformedNode() throws Exception {
        zookeeperClient
                .getCuratorClient()
                .create()
                .creatingParentsIfNeeded()
                .forPath(PartitionIdZNode.path(1L), new byte[] {'{'});

        assertThatThrownBy(
                        () -> zookeeperClient.getPartitionsAssignments(Collections.singleton(1L)))
                .isInstanceOf(UncheckedIOException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAssignmentsRetainSuccessfulNodesOnReadFailure(boolean partitioned) throws Exception {
        PartitionAssignment assignment =
                new PartitionAssignment(
                        1L, Collections.singletonMap(0, BucketAssignment.of(1, 2, 3)));
        String successfulPath = partitioned ? PartitionIdZNode.path(1L) : TableIdZNode.path(1L);
        String failedPath = partitioned ? PartitionIdZNode.path(2L) : TableIdZNode.path(2L);
        byte[] data =
                partitioned ? PartitionIdZNode.encode(assignment) : TableIdZNode.encode(assignment);
        for (String path : Arrays.asList(successfulPath, failedPath)) {
            zookeeperClient
                    .getCuratorClient()
                    .create()
                    .creatingParentsIfNeeded()
                    .forPath(path, data);
        }

        try (ZooKeeperClient failingClient = createClientWithReadFailure(failedPath)) {
            Map<Long, ? extends TableAssignment> result =
                    partitioned
                            ? failingClient.getPartitionsAssignments(Arrays.asList(1L, 2L, 3L))
                            : failingClient.getTablesAssignments(Arrays.asList(1L, 2L, 3L));
            assertThat(result).containsOnlyKeys(1L);
            assertThat(result.get(1L).getBucketAssignments())
                    .isEqualTo(assignment.getBucketAssignments());
        }
    }

    @Test
    void testLeaderAndIsrsRetainSuccessfulNodesOnReadFailure() throws Exception {
        TableBucket successfulBucket = new TableBucket(1L, 0);
        TableBucket failedBucket = new TableBucket(1L, 1);
        TableBucket missingBucket = new TableBucket(1L, 2);
        LeaderAndIsr leaderAndIsr =
                new LeaderAndIsr(1, 0, Collections.singletonList(1), Collections.emptyList(), 0, 0);
        zookeeperClient.registerLeaderAndIsr(
                successfulBucket, leaderAndIsr, zkEpoch.getCoordinatorEpochZkVersion());
        zookeeperClient.registerLeaderAndIsr(
                failedBucket, leaderAndIsr, zkEpoch.getCoordinatorEpochZkVersion());

        try (ZooKeeperClient failingClient =
                createClientWithReadFailure(LeaderAndIsrZNode.path(failedBucket))) {
            assertThat(
                            failingClient.getLeaderAndIsrs(
                                    Arrays.asList(successfulBucket, failedBucket, missingBucket)))
                    .containsOnlyKeys(successfulBucket)
                    .containsEntry(successfulBucket, leaderAndIsr);
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testDescribeBucketsPropagatesReadFailures(boolean partitioned, boolean assignmentFailure)
            throws Exception {
        Configuration configuration = new Configuration();
        MetadataManager metadataManager =
                new MetadataManager(
                        zookeeperClient,
                        configuration,
                        new LakeCatalogDynamicLoader(configuration, null, true));
        TablePath tablePath = TablePath.of("db", "table");
        TableAssignment assignment =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(1, 2, 3))
                        .add(1, BucketAssignment.of(1, 2, 3))
                        .add(2, BucketAssignment.of(1, 2, 3))
                        .build();
        metadataManager.createDatabase("db", DatabaseDescriptor.EMPTY, false);
        long tableId =
                metadataManager.createTable(
                        tablePath,
                        remoteDataDir,
                        partitioned
                                ? TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR
                                : TestData.DATA1_TABLE_DESCRIPTOR,
                        partitioned ? null : assignment,
                        false);
        if (partitioned) {
            zookeeperClient.registerPartitionAssignmentAndMetadata(
                    1L,
                    "b=2026",
                    new PartitionAssignment(tableId, assignment.getBucketAssignments()),
                    remoteDataDir,
                    tablePath,
                    tableId,
                    3);
        }
        TableBucket bucket = new TableBucket(tableId, partitioned ? 1L : null, 0);
        zookeeperClient.registerLeaderAndIsr(
                bucket,
                new LeaderAndIsr(1, 0, Collections.singletonList(1), Collections.emptyList(), 0, 0),
                zkEpoch.getCoordinatorEpochZkVersion());
        DescribeBucketsRequest request = new DescribeBucketsRequest();
        request.setTablePath().setDatabaseName("db").setTableName("table");
        DescribeBucketsResponse response =
                createDescribeBucketsService(zookeeperClient, metadataManager)
                        .describeBuckets(request)
                        .get();
        assertThat(response.getBucketInfosList())
                .extracting(PbBucketInfo::getBucketId)
                .containsExactly(0, 1, 2);
        assertThat(response.getBucketInfosList())
                .allSatisfy(info -> assertThat(info.getReplicaIds()).containsExactly(1, 2, 3));
        PbBucketInfo bucketWithLeader = response.getBucketInfosList().get(0);
        assertThat(bucketWithLeader.getLeaderId()).isEqualTo(1);
        assertThat(bucketWithLeader.getIsrs()).containsExactly(1);
        assertThat(bucketWithLeader.getBucketEpoch()).isZero();
        assertThat(response.getBucketInfosList().subList(1, 3))
                .allSatisfy(
                        info -> {
                            assertThat(info.hasLeaderId()).isFalse();
                            assertThat(info.getIsrs()).isEmpty();
                            assertThat(info.getBucketEpoch())
                                    .isEqualTo(BucketMetadata.NO_LEADER_ISR_STATE_EPOCH);
                        });

        String assignmentPath =
                partitioned ? PartitionIdZNode.path(1L) : TableIdZNode.path(tableId);
        String failedPath = assignmentFailure ? assignmentPath : LeaderAndIsrZNode.path(bucket);
        try (ZooKeeperClient failingClient = createClientWithReadFailure(failedPath)) {
            assertThatThrownBy(
                            () ->
                                    createDescribeBucketsService(failingClient, metadataManager)
                                            .describeBuckets(request)
                                            .get())
                    .hasRootCauseInstanceOf(KeeperException.ConnectionLossException.class);
        }
    }

    @Test
    void testLeaderAndIsr() throws Exception {
        // try to get bucket leadership, should return empty
        TableBucket tableBucket1 = new TableBucket(1, 1);
        TableBucket tableBucket2 = new TableBucket(1, 2);
        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket1)).isEmpty();
        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket2)).isEmpty();

        // try to register bucket leaderAndIsr
        LeaderAndIsr leaderAndIsr1 =
                new LeaderAndIsr(
                        1, 10, Arrays.asList(1, 2, 3), Collections.singletonList(2), 0, 1000);
        LeaderAndIsr leaderAndIsr2 =
                new LeaderAndIsr(2, 10, Arrays.asList(4, 5, 6), Collections.emptyList(), 0, 1000);

        zookeeperClient.registerLeaderAndIsr(
                tableBucket1, leaderAndIsr1, zkEpoch.getCoordinatorEpochZkVersion());
        zookeeperClient.registerLeaderAndIsr(
                tableBucket2, leaderAndIsr2, zkEpoch.getCoordinatorEpochZkVersion());
        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket1)).hasValue(leaderAndIsr1);
        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket2)).hasValue(leaderAndIsr2);
        Map<TableBucket, LeaderAndIsr> leaderAndIsrs =
                zookeeperClient.getLeaderAndIsrs(
                        Arrays.asList(tableBucket1, tableBucket2, new TableBucket(1, 3)));
        assertThat(leaderAndIsrs)
                .containsOnlyKeys(tableBucket1, tableBucket2)
                .containsEntry(tableBucket1, leaderAndIsr1)
                .containsEntry(tableBucket2, leaderAndIsr2);

        // test update
        leaderAndIsr1 =
                new LeaderAndIsr(
                        2, 20, Collections.emptyList(), Collections.singletonList(3), 0, 2000);
        zookeeperClient.updateLeaderAndIsr(
                tableBucket1, leaderAndIsr1, zkEpoch.getCoordinatorEpochZkVersion());
        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket1)).hasValue(leaderAndIsr1);

        // test delete
        zookeeperClient.deleteLeaderAndIsr(tableBucket1);
        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket1)).isEmpty();
    }

    @Test
    void testProcessGetDataResponsesOrThrow() throws Exception {
        String existingPath = "/existing";
        List<ZkGetDataResponse> responses =
                Arrays.asList(
                        new ZkGetDataResponse(
                                existingPath, KeeperException.Code.OK, new byte[] {1}, null),
                        new ZkGetDataResponse(
                                "/without-value", KeeperException.Code.OK, new byte[0], null),
                        new ZkGetDataResponse("/missing", KeeperException.Code.NONODE, null, null));

        Map<String, Integer> result =
                ZooKeeperClient.processGetDataResponsesOrThrow(
                        responses,
                        ZkGetDataResponse::getPath,
                        data -> data.length == 0 ? null : (int) data[0]);
        assertThat(result).containsOnlyKeys(existingPath).containsEntry(existingPath, 1);

        ZkGetDataResponse failedResponse =
                new ZkGetDataResponse("/failed", KeeperException.Code.CONNECTIONLOSS, null, null);
        assertThatThrownBy(
                        () ->
                                ZooKeeperClient.processGetDataResponsesOrThrow(
                                        Collections.singletonList(failedResponse),
                                        ZkGetDataResponse::getPath,
                                        data -> data))
                .isInstanceOf(KeeperException.ConnectionLossException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testBatchCreateAndUpdateLeaderAndIsr(boolean isPartitionTable) throws Exception {
        List<RegisterTableBucketLeadAndIsrInfo> tableBucketInfo = new ArrayList<>();
        List<LeaderAndIsr> leaderAndIsrList = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            TableBucket tableBucket =
                    isPartitionTable ? new TableBucket(1, 2L, i) : new TableBucket(1, i);
            LeaderAndIsr leaderAndIsr =
                    new LeaderAndIsr(
                            i,
                            10,
                            Arrays.asList(i + 1, i + 2, i + 3),
                            Collections.emptyList(),
                            0,
                            1000);
            leaderAndIsrList.add(leaderAndIsr);
            RegisterTableBucketLeadAndIsrInfo info =
                    isPartitionTable
                            ? new RegisterTableBucketLeadAndIsrInfo(
                                    tableBucket, leaderAndIsr, "partition" + i, null)
                            : new RegisterTableBucketLeadAndIsrInfo(
                                    tableBucket, leaderAndIsr, null, null);
            tableBucketInfo.add(info);
        }
        // batch create
        zookeeperClient.batchRegisterLeaderAndIsrForTablePartition(
                tableBucketInfo, zkEpoch.getCoordinatorEpochZkVersion());

        for (int i = 0; i < 100; i++) {
            // each should register successful
            Optional<LeaderAndIsr> optionalLeaderAndIsr =
                    zookeeperClient.getLeaderAndIsr(tableBucketInfo.get(i).getTableBucket());
            assertThat(optionalLeaderAndIsr.isPresent()).isTrue();
            assertThat(optionalLeaderAndIsr.get()).isIn(leaderAndIsrList);
        }

        Map<TableBucket, LeaderAndIsr> updateMap =
                tableBucketInfo.stream()
                        .collect(
                                Collectors.toMap(
                                        RegisterTableBucketLeadAndIsrInfo::getTableBucket,
                                        RegisterTableBucketLeadAndIsrInfo::getLeaderAndIsr));
        List<LeaderAndIsr> leaderAndIsrUpdateList = new ArrayList<>();
        updateMap
                .entrySet()
                .forEach(
                        entry -> {
                            LeaderAndIsr originalLeaderAndIsr = entry.getValue();
                            LeaderAndIsr adjustLeaderAndIsr =
                                    originalLeaderAndIsr.newLeaderAndIsr(
                                            LeaderAndIsr.NO_LEADER,
                                            originalLeaderAndIsr.isr().subList(0, 1),
                                            Collections.emptyList());
                            leaderAndIsrUpdateList.add(adjustLeaderAndIsr);
                            entry.setValue(adjustLeaderAndIsr);
                        });
        // batch update
        zookeeperClient.batchUpdateLeaderAndIsr(updateMap, zkEpoch.getCoordinatorEpochZkVersion());
        for (int i = 0; i < 100; i++) {
            // each should update successful
            Optional<LeaderAndIsr> optionalLeaderAndIsr =
                    zookeeperClient.getLeaderAndIsr(tableBucketInfo.get(i).getTableBucket());
            assertThat(optionalLeaderAndIsr.isPresent()).isTrue();
            assertThat(optionalLeaderAndIsr.get()).isIn(leaderAndIsrUpdateList);
        }
    }

    @Test
    void testBatchUpdateLeaderAndIsr() throws Exception {
        int totalCount = 100;

        // try to register bucket leaderAndIsr
        Map<TableBucket, LeaderAndIsr> leaderAndIsrList = new HashMap<>();
        for (int i = 0; i < totalCount; i++) {
            TableBucket tableBucket = new TableBucket(1, i);
            LeaderAndIsr leaderAndIsr =
                    new LeaderAndIsr(
                            i,
                            10,
                            Arrays.asList(i + 1, i + 2, i + 3),
                            Collections.emptyList(),
                            0,
                            1000);
            leaderAndIsrList.put(tableBucket, leaderAndIsr);
            zookeeperClient.registerLeaderAndIsr(
                    tableBucket, leaderAndIsr, zkEpoch.getCoordinatorEpochZkVersion());
        }

        // try to batch update
        Map<TableBucket, LeaderAndIsr> updateLeaderAndIsrList =
                leaderAndIsrList.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        entry -> {
                                            LeaderAndIsr old = entry.getValue();
                                            return new LeaderAndIsr(
                                                    old.leader() + 1,
                                                    old.leaderEpoch() + 1,
                                                    old.isr(),
                                                    Collections.emptyList(),
                                                    old.coordinatorEpoch(),
                                                    old.bucketEpoch() + 1);
                                        }));
        zookeeperClient.batchUpdateLeaderAndIsr(
                updateLeaderAndIsrList, zkEpoch.getCoordinatorEpochZkVersion());
        for (Map.Entry<TableBucket, LeaderAndIsr> entry : updateLeaderAndIsrList.entrySet()) {
            TableBucket tableBucket = entry.getKey();
            LeaderAndIsr leaderAndIsr = entry.getValue();
            assertThat(zookeeperClient.getLeaderAndIsr(tableBucket)).hasValue(leaderAndIsr);
            zookeeperClient.deleteLeaderAndIsr(tableBucket);
            assertThat(zookeeperClient.getLeaderAndIsr(tableBucket)).isEmpty();
        }
    }

    @Test
    void testTable() throws Exception {
        TablePath tablePath1 = TablePath.of("db", "tb1");
        TablePath tablePath2 = TablePath.of("db", "tb2");

        assertThat(zookeeperClient.getTable(tablePath1)).isEmpty();
        assertThat(zookeeperClient.getTable(tablePath2)).isEmpty();

        // register table.
        Map<String, String> options = new HashMap<>();
        options.put("option-1", "100");
        options.put("option-2", "200");
        long currentMillis = System.currentTimeMillis();
        TableRegistration tableReg1 =
                new TableRegistration(
                        11,
                        "first table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        options,
                        Collections.singletonMap("custom-1", "100"),
                        remoteDataDir,
                        currentMillis,
                        currentMillis);
        TableRegistration tableReg2 =
                new TableRegistration(
                        12,
                        "second table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        options,
                        Collections.singletonMap("custom-2", "200"),
                        remoteDataDir,
                        currentMillis,
                        currentMillis);
        zookeeperClient.registerTable(tablePath1, tableReg1);
        zookeeperClient.registerTable(tablePath2, tableReg2);

        Optional<TableRegistration> optionalTable1 = zookeeperClient.getTable(tablePath1);
        Optional<TableRegistration> optionalTable2 = zookeeperClient.getTable(tablePath2);

        assertThat(optionalTable1.isPresent()).isTrue();
        assertThat(optionalTable1.get()).isEqualTo(tableReg1);
        assertThat(optionalTable2.isPresent()).isTrue();
        assertThat(optionalTable2.get()).isEqualTo(tableReg2);
        assertThat(zookeeperClient.getTables(Arrays.asList(tablePath1, tablePath2)))
                .containsValues(tableReg1, tableReg2);

        // update table.
        currentMillis = System.currentTimeMillis();
        tableReg1 =
                new TableRegistration(
                        13,
                        "third table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        options,
                        Collections.singletonMap("custom-3", "300"),
                        remoteDataDir,
                        currentMillis,
                        currentMillis);
        zookeeperClient.updateTable(tablePath1, tableReg1);
        optionalTable1 = zookeeperClient.getTable(tablePath1);
        assertThat(optionalTable1.isPresent()).isTrue();
        assertThat(optionalTable1.get()).isEqualTo(tableReg1);

        // delete table.
        zookeeperClient.deleteTable(tablePath1);
        assertThat(zookeeperClient.getTable(tablePath1)).isEmpty();
    }

    @Test
    void testTableRegistrationNotYetInitialized() throws Exception {
        TablePath tablePath = TablePath.of("db", "uninitialized-table");
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();

        // Registering the first schema creates the table parent node,
        // but its registration data has not been written yet.
        zookeeperClient.registerFirstSchema(tablePath, schema);

        assertThat(zookeeperClient.tableExist(tablePath)).isFalse();
        assertThat(zookeeperClient.getTable(tablePath)).isEmpty();
        assertThat(zookeeperClient.getTableWithVersion(tablePath)).isEmpty();
        assertThat(zookeeperClient.getTables(Collections.singletonList(tablePath))).isEmpty();
    }

    @Test
    void testSchema() throws Exception {
        int schemaId = 1;
        TablePath tablePath = TablePath.of("db", "tb");
        assertThat(zookeeperClient.getSchemaById(tablePath, schemaId)).isEmpty();

        // register first version schema.
        Schema.Builder newBuilder = Schema.newBuilder();
        Schema schema =
                newBuilder
                        .column("a", DataTypes.INT())
                        .withComment("a is first column")
                        .column("b", DataTypes.STRING())
                        .withComment("b is second column")
                        .column("c", DataTypes.CHAR(10))
                        .withComment("c is third column")
                        .primaryKey("a")
                        .build();
        int registeredSchemaId = zookeeperClient.registerFirstSchema(tablePath, schema);
        assertThat(registeredSchemaId).isEqualTo(schemaId);
        assertThat(zookeeperClient.getCurrentSchemaId(tablePath)).isEqualTo(schemaId);

        Optional<SchemaInfo> schemaInfo = zookeeperClient.getSchemaById(tablePath, schemaId);
        assertThat(schemaInfo.isPresent()).isTrue();
        assertThat(schemaInfo.get().getSchema()).isEqualTo(schema);
        assertThat(schemaInfo.get().getSchemaId()).isEqualTo(schemaId);

        // register second version schema.
        newBuilder = Schema.newBuilder();
        Schema schema2 =
                newBuilder
                        .column("a", DataTypes.INT())
                        .withComment("a is first column")
                        .column("b", DataTypes.STRING())
                        .withComment("b is second column")
                        .primaryKey("a")
                        .build();
        registeredSchemaId = zookeeperClient.registerSchema(tablePath, schema2, 2);
        assertThat(registeredSchemaId).isEqualTo(2);
        assertThat(zookeeperClient.getCurrentSchemaId(tablePath)).isEqualTo(2);

        schemaInfo = zookeeperClient.getSchemaById(tablePath, 2);
        assertThat(schemaInfo.isPresent()).isTrue();
        assertThat(schemaInfo.get().getSchema()).isEqualTo(schema2);
        assertThat(schemaInfo.get().getSchemaId()).isEqualTo(2);

        // test register schema with existed schemaId
        assertThatThrownBy(() -> zookeeperClient.registerSchema(tablePath, schema2, 2))
                .isExactlyInstanceOf(KeeperException.NodeExistsException.class);
    }

    @Test
    void testGetTableIdAndIncrement() throws Exception {
        // init
        int firstN = 10;
        for (int i = 0; i < firstN; i++) {
            assertThat(zookeeperClient.getTableIdAndIncrement()).isEqualTo(i);
        }

        // restart to check we can still get the expected value
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().restart();
        for (int i = 0; i < 10; i++) {
            assertThat(zookeeperClient.getTableIdAndIncrement()).isEqualTo(i + firstN);
        }
    }

    @Test
    void testTableBucketSnapshot() throws Exception {
        TableBucket table1Bucket2 = new TableBucket(1, 2);
        // first register the assignment for table 1
        zookeeperClient.registerTableAssignment(
                table1Bucket2.getTableId(),
                TableAssignment.builder()
                        .add(table1Bucket2.getBucket(), BucketAssignment.of(0, 1, 2))
                        .build());
        BucketSnapshot snapshot1 = new BucketSnapshot(1L, 10L, "oss://test/cp1");
        BucketSnapshot snapshot2 = new BucketSnapshot(2L, 20L, "oss://test/cp2");
        zookeeperClient.registerTableBucketSnapshot(table1Bucket2, snapshot1);
        zookeeperClient.registerTableBucketSnapshot(table1Bucket2, snapshot2);
        assertThat(zookeeperClient.getTableBucketSnapshot(table1Bucket2, 1).get())
                .isEqualTo(snapshot1);
        assertThat(zookeeperClient.getTableBucketSnapshot(table1Bucket2, 2).get())
                .isEqualTo(snapshot2);
        TableBucket table2Bucket2 = new TableBucket(2, 2);
        BucketSnapshot snapshot21 = new BucketSnapshot(1L, 11L, "oss://test/cp21");
        zookeeperClient.registerTableBucketSnapshot(table2Bucket2, snapshot21);
        final List<Tuple2<BucketSnapshot, Long>> table1Bucket2AllSnapshotAndIds =
                zookeeperClient.getTableBucketAllSnapshotAndIds(table1Bucket2);
        assertThat(table1Bucket2AllSnapshotAndIds)
                .containsExactlyInAnyOrderElementsOf(
                        Arrays.asList(Tuple2.of(snapshot1, 1L), Tuple2.of(snapshot2, 2L)));

        // check snapshots for table2Bucket2
        final List<Tuple2<BucketSnapshot, Long>> table2Bucket2AllSnapshotAndIds =
                zookeeperClient.getTableBucketAllSnapshotAndIds(table2Bucket2);
        assertThat(table2Bucket2AllSnapshotAndIds)
                .containsExactlyInAnyOrderElementsOf(
                        Collections.singletonList(Tuple2.of(snapshot21, 1L)));

        registerRecoverySnapshot(zookeeperClient, table1Bucket2, snapshot2);
        zookeeperClient.registerTableBucketSnapshot(
                table1Bucket2, new BucketSnapshot(3L, 30L, "oss://test/cp3"));
        assertThat(zookeeperClient.getTableBucketLatestSnapshot(table1Bucket2)).contains(snapshot2);

        // check all table buckets' snapshots for table 1;
        Map<Integer, Optional<BucketSnapshot>> tableBucketsLatestSnapshot =
                zookeeperClient.getTableLatestBucketSnapshot(table1Bucket2.getTableId());
        Map<Integer, Optional<BucketSnapshot>> expectedTableBucketsLatestSnapshot =
                Collections.singletonMap(table1Bucket2.getBucket(), Optional.of(snapshot2));
        assertThat(tableBucketsLatestSnapshot).isEqualTo(expectedTableBucketsLatestSnapshot);

        // now, delete snapshot1/snapshot2 for tableBucket
        zookeeperClient.deleteTableBucketSnapshot(table1Bucket2, 1);
        zookeeperClient.deleteTableBucketSnapshot(table1Bucket2, 2);
        zookeeperClient.deleteTableBucketSnapshot(table1Bucket2, 3L);
        assertThat(zookeeperClient.getTableBucketAllSnapshotAndIds(table1Bucket2)).isEmpty();
        assertThat(zookeeperClient.getTableBucketSnapshot(table1Bucket2, 1)).isEmpty();
    }

    @Test
    void testGetLatestBucketSnapshotsInBatch() throws Exception {
        long tableId = 1L;
        TableBucket bucketWithSnapshots = new TableBucket(tableId, 0);
        TableBucket bucketWithoutPath = new TableBucket(tableId, 1);
        TableBucket bucketWithoutSnapshotsPath = new TableBucket(tableId, 2);
        TableBucket bucketWithEmptySnapshotsPath = new TableBucket(tableId, 3);
        TableBucket unassignedBucketWithoutSnapshotsPath = new TableBucket(tableId, 4);
        TableBucket bucketWithRecoverySnapshot = new TableBucket(tableId, 5);
        zookeeperClient.registerTableAssignment(
                tableId,
                TableAssignment.builder()
                        .add(bucketWithSnapshots.getBucket(), BucketAssignment.of(0))
                        .add(bucketWithoutPath.getBucket(), BucketAssignment.of(0))
                        .add(bucketWithoutSnapshotsPath.getBucket(), BucketAssignment.of(0))
                        .add(bucketWithEmptySnapshotsPath.getBucket(), BucketAssignment.of(0))
                        .add(bucketWithRecoverySnapshot.getBucket(), BucketAssignment.of(0))
                        .build());

        BucketSnapshot olderSnapshot = new BucketSnapshot(1L, 10L, "oss://test/cp1");
        BucketSnapshot latestSnapshot = new BucketSnapshot(3L, 30L, "oss://test/cp3");
        zookeeperClient.registerTableBucketSnapshot(bucketWithSnapshots, olderSnapshot);
        zookeeperClient.registerTableBucketSnapshot(bucketWithSnapshots, latestSnapshot);

        BucketSnapshot recoverySnapshot = new BucketSnapshot(1L, 10L, "oss://test/recovery-cp1");
        registerRecoverySnapshot(zookeeperClient, bucketWithRecoverySnapshot, recoverySnapshot);
        zookeeperClient.registerTableBucketSnapshot(
                bucketWithRecoverySnapshot, new BucketSnapshot(2L, 20L, "oss://test/recovery-cp2"));

        // Create a bucket path without its snapshots child path.
        zookeeperClient
                .getCuratorClient()
                .create()
                .creatingParentsIfNeeded()
                .forPath(BucketIdZNode.path(bucketWithoutSnapshotsPath));
        zookeeperClient
                .getCuratorClient()
                .create()
                .creatingParentsIfNeeded()
                .forPath(BucketIdZNode.path(unassignedBucketWithoutSnapshotsPath));

        // Deleting the only snapshot leaves an empty snapshots path.
        BucketSnapshot deletedSnapshot = new BucketSnapshot(2L, 20L, "oss://test/cp2");
        zookeeperClient.registerTableBucketSnapshot(bucketWithEmptySnapshotsPath, deletedSnapshot);
        zookeeperClient.deleteTableBucketSnapshot(
                bucketWithEmptySnapshotsPath, deletedSnapshot.getSnapshotId());

        Map<Integer, Optional<BucketSnapshot>> expectedSnapshots = new HashMap<>();
        expectedSnapshots.put(bucketWithSnapshots.getBucket(), Optional.of(latestSnapshot));
        expectedSnapshots.put(
                bucketWithRecoverySnapshot.getBucket(), Optional.of(recoverySnapshot));
        expectedSnapshots.put(bucketWithoutPath.getBucket(), Optional.empty());
        expectedSnapshots.put(bucketWithoutSnapshotsPath.getBucket(), Optional.empty());
        expectedSnapshots.put(bucketWithEmptySnapshotsPath.getBucket(), Optional.empty());

        assertThat(zookeeperClient.getTableLatestBucketSnapshot(tableId))
                .isEqualTo(expectedSnapshots);

        long partitionId = 2L;
        Map<Integer, BucketAssignment> partitionBucketAssignments =
                Collections.singletonMap(0, BucketAssignment.of(0));
        TablePath partitionedTablePath = TablePath.of("db", "partitioned_table");
        registerPartitionedTable(partitionedTablePath, tableId);
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                partitionId,
                "p1",
                new PartitionAssignment(tableId, partitionBucketAssignments),
                remoteDataDir,
                partitionedTablePath,
                tableId,
                partitionBucketAssignments.size());
        TableBucket partitionBucket = new TableBucket(tableId, partitionId, 0);
        BucketSnapshot partitionSnapshot = new BucketSnapshot(5L, 50L, "oss://test/partition-cp5");
        registerRecoverySnapshot(zookeeperClient, partitionBucket, partitionSnapshot);
        zookeeperClient.registerTableBucketSnapshot(
                partitionBucket, new BucketSnapshot(6L, 60L, "oss://test/partition-cp6"));

        assertThat(zookeeperClient.getPartitionLatestBucketSnapshot(partitionId))
                .containsEntry(partitionBucket.getBucket(), Optional.of(partitionSnapshot));
    }

    @Test
    void testGetLatestBucketSnapshotsBeyondMaxInflightRequests() throws Exception {
        long tableId = 1L;
        int bucketCount = ConfigOptions.ZOOKEEPER_MAX_INFLIGHT_REQUESTS.defaultValue() + 1;
        TableAssignment.Builder assignmentBuilder = TableAssignment.builder();
        Map<Integer, Optional<BucketSnapshot>> expectedSnapshots = new HashMap<>();
        for (int bucketId = 0; bucketId < bucketCount; bucketId++) {
            assignmentBuilder.add(bucketId, BucketAssignment.of(0));
            BucketSnapshot snapshot = new BucketSnapshot(1L, bucketId, "oss://test/cp-" + bucketId);
            expectedSnapshots.put(bucketId, Optional.of(snapshot));
        }
        zookeeperClient.registerTableAssignment(tableId, assignmentBuilder.build());

        for (Map.Entry<Integer, Optional<BucketSnapshot>> entry : expectedSnapshots.entrySet()) {
            TableBucket bucket = new TableBucket(tableId, entry.getKey());
            BucketSnapshot selected = entry.getValue().get();
            zookeeperClient.registerTableBucketSnapshot(bucket, selected);
            zookeeperClient
                    .getCuratorClient()
                    .create()
                    .forPath(
                            ZkData.RecoverySnapshotZNode.path(bucket),
                            ZkData.RecoverySnapshotZNode.encode(selected.getSnapshotId()));
            zookeeperClient.registerTableBucketSnapshot(
                    bucket,
                    new BucketSnapshot(2L, selected.getLogOffset() + 1, "oss://test/newer"));
        }

        assertThat(zookeeperClient.getTableLatestBucketSnapshot(tableId))
                .isEqualTo(expectedSnapshots);
    }

    @Test
    void testLatestBucketSnapshotDeletedBetweenBatchReads() throws Exception {
        long tableId = 1L;
        TableBucket tableBucket = new TableBucket(tableId, 0);
        zookeeperClient.registerTableAssignment(
                tableId,
                TableAssignment.builder()
                        .add(tableBucket.getBucket(), BucketAssignment.of(0))
                        .build());
        BucketSnapshot olderSnapshot = new BucketSnapshot(1L, 10L, "oss://test/cp1");
        BucketSnapshot latestSnapshot = new BucketSnapshot(2L, 20L, "oss://test/cp2");
        zookeeperClient.registerTableBucketSnapshot(tableBucket, olderSnapshot);
        zookeeperClient.registerTableBucketSnapshot(tableBucket, latestSnapshot);

        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        ZooKeeperClient raceTestingClient =
                new ZooKeeperClient(
                        new CuratorFrameworkWithUnhandledErrorListener(
                                zookeeperClient.getCuratorClient(), (message, error) -> {}),
                        configuration) {
                    @Override
                    List<ZkGetDataResponse> getDataInBackground(Collection<String> paths)
                            throws Exception {
                        if (paths.contains(
                                BucketSnapshotIdZNode.path(
                                        tableBucket, latestSnapshot.getSnapshotId()))) {
                            zookeeperClient.deleteTableBucketSnapshot(
                                    tableBucket, latestSnapshot.getSnapshotId());
                        }
                        return super.getDataInBackground(paths);
                    }
                };

        assertThat(raceTestingClient.getTableLatestBucketSnapshot(tableId))
                .containsEntry(tableBucket.getBucket(), Optional.empty());
    }

    private static void registerPartitionedTable(TablePath tablePath, long tableId)
            throws Exception {
        long currentMillis = System.currentTimeMillis();
        zookeeperClient.registerTable(
                tablePath,
                new TableRegistration(
                        tableId,
                        "partitioned table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        remoteDataDir,
                        currentMillis,
                        currentMillis));
    }

    @Test
    void testRegisterPartitionForDroppedTableDoesNotRecreateDatabase() throws Exception {
        TablePath tablePath = TablePath.of("db", "tb");
        long tableId = 12;
        registerPartitionedTable(tablePath, tableId);
        assertThat(zookeeperClient.databaseExists("db")).isTrue();

        // the database is dropped (cascade) before a pending partition creation is registered
        zookeeperClient.deleteDatabase("db");

        PartitionAssignment partitionAssignment =
                new PartitionAssignment(
                        tableId,
                        generateAssignment(
                                        3,
                                        3,
                                        new TabletServerInfo[] {
                                            new TabletServerInfo(0, "rack0"),
                                            new TabletServerInfo(1, "rack1"),
                                            new TabletServerInfo(2, "rack2")
                                        })
                                .getBucketAssignments());
        assertThatThrownBy(
                        () ->
                                zookeeperClient.registerPartitionAssignmentAndMetadata(
                                        1L,
                                        "p1",
                                        partitionAssignment,
                                        remoteDataDir,
                                        tablePath,
                                        tableId,
                                        partitionAssignment.getBucketAssignments().size()))
                .isInstanceOf(KeeperException.NoNodeException.class);

        // the dropped database and table must not be resurrected as empty znodes
        assertThat(zookeeperClient.databaseExists("db")).isFalse();
        assertThat(zookeeperClient.getTable(tablePath)).isNotPresent();
    }

    @Test
    void testMissingRecoverySnapshotDoesNotFallBack() throws Exception {
        TableBucket bucket = new TableBucket(1L, 0);
        zookeeperClient.registerTableAssignment(
                1L, TableAssignment.builder().add(0, BucketAssignment.of(0)).build());
        zookeeperClient.registerTableBucketSnapshot(
                bucket, new BucketSnapshot(1L, 10L, "file:/snapshot-1"));
        zookeeperClient
                .getCuratorClient()
                .create()
                .forPath(
                        ZkData.RecoverySnapshotZNode.path(bucket),
                        ZkData.RecoverySnapshotZNode.encode(2L));
        assertThatThrownBy(() -> zookeeperClient.getTableBucketLatestSnapshot(bucket))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> zookeeperClient.getTableLatestBucketSnapshot(1L))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testRecoverySnapshotCas() throws Exception {
        TableBucket bucket = new TableBucket(1L, 0);
        zookeeperClient.registerLeaderAndIsr(
                bucket, new LeaderAndIsr(0, 0), zkEpoch.getCoordinatorEpochZkVersion());
        BucketSnapshot initial = new BucketSnapshot(4L, 30L, "file:/snapshot-4");
        zookeeperClient.registerTableBucketSnapshot(bucket, initial);
        assertThat(zookeeperClient.updateRecoverySnapshot(bucket, 4L, null, -1L, 0)).isZero();
        BucketSnapshot next = new BucketSnapshot(5L, 30L, "file:/snapshot-5");
        zookeeperClient.registerTableBucketSnapshot(bucket, next);
        assertThat(zookeeperClient.updateRecoverySnapshot(bucket, 5L, null, 4L, 0)).isEqualTo(1);
        assertThat(zookeeperClient.getRecoveryBucketSnapshot(bucket)).contains(next);
        BucketSnapshot rejected = new BucketSnapshot(7L, 50L, "file:/snapshot-7");
        zookeeperClient.registerTableBucketSnapshot(bucket, rejected);
        assertThatThrownBy(() -> zookeeperClient.updateRecoverySnapshot(bucket, 7L, null, 4L, 0))
                .isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(zookeeperClient.getTableBucketSnapshot(bucket, 7L)).contains(rejected);
        BucketSnapshot winner = new BucketSnapshot(6L, 40L, "file:/snapshot-6");
        zookeeperClient.registerTableBucketSnapshot(bucket, winner);
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        ZooKeeperClient raced =
                new ZooKeeperClient(
                        new CuratorFrameworkWithUnhandledErrorListener(
                                zookeeperClient.getCuratorClient(), (message, error) -> {}),
                        configuration) {
                    @Override
                    public Optional<VersionedData<RecoverySnapshot>> getRecoverySnapshotSelection(
                            TableBucket requested) throws Exception {
                        Optional<VersionedData<RecoverySnapshot>> captured =
                                super.getRecoverySnapshotSelection(requested);
                        zookeeperClient.updateRecoverySnapshot(bucket, 6L, null, 5L, 0);
                        return captured;
                    }
                };
        assertThatThrownBy(() -> raced.updateRecoverySnapshot(bucket, 7L, null, 5L, 0))
                .isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(zookeeperClient.getRecoveryBucketSnapshot(bucket)).contains(winner);
        zookeeperClient.updateRecoverySnapshot(bucket, 7L, null, null, 0);
        assertThat(zookeeperClient.getRecoveryBucketSnapshot(bucket)).contains(rejected);
    }

    @Test
    void testOldLeaderCommitCannotInvalidateNewRecoveryContext() throws Exception {
        TableBucket bucket = new TableBucket(1L, 0);
        LeaderAndIsr initial =
                new LeaderAndIsr(1, 0, Collections.singletonList(1), Collections.emptyList(), 0, 0);
        zookeeperClient.registerLeaderAndIsr(
                bucket, initial, zkEpoch.getCoordinatorEpochZkVersion());
        registerRecoverySnapshot(
                zookeeperClient, bucket, new BucketSnapshot(4L, 30L, "file:/snapshot-4"));
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        ZooKeeperClient delayed =
                new ZooKeeperClient(
                        new CuratorFrameworkWithUnhandledErrorListener(
                                zookeeperClient.getCuratorClient(), (message, error) -> {}),
                        configuration) {
                    @Override
                    public Optional<VersionedData<RecoverySnapshot>> getRecoverySnapshotSelection(
                            TableBucket requested) throws Exception {
                        if (requested.equals(bucket)) {
                            zookeeperClient.updateLeaderAndIsr(
                                    bucket,
                                    initial.newLeaderAndIsr(
                                            2,
                                            Collections.singletonList(2),
                                            Collections.emptyList()),
                                    zkEpoch.getCoordinatorEpochZkVersion());
                        }
                        return super.getRecoverySnapshotSelection(requested);
                    }
                };
        zookeeperClient.registerTableBucketSnapshot(
                bucket, new BucketSnapshot(5L, 40L, "file:/snapshot-5"));
        Throwable failure =
                catchThrowable(() -> delayed.updateRecoverySnapshot(bucket, 5L, null, 4L, 0));
        BucketSnapshot next = new BucketSnapshot(6L, 50L, "file:/snapshot-6");
        zookeeperClient.registerTableBucketSnapshot(bucket, next);
        zookeeperClient.updateRecoverySnapshot(bucket, 6L, null, 4L, 1);
        assertThat(zookeeperClient.getRecoveryBucketSnapshot(bucket)).contains(next);
        assertThat(failure).isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(zookeeperClient.getTableBucketSnapshot(bucket, 5L)).isPresent();
    }

    @Test
    void testKvSnapshotLease() throws Exception {
        Map<Long, FsPath> tableIdToRemotePath = new HashMap<>();
        tableIdToRemotePath.put(150002L, new FsPath("/test/cp1"));
        KvSnapshotLeaseMetadata leaseMetadata =
                new KvSnapshotLeaseMetadata(1000L, tableIdToRemotePath);

        assertThat(zookeeperClient.getKvSnapshotLeasesList()).isEmpty();
        zookeeperClient.registerKvSnapshotLeaseMetadata("lease1", leaseMetadata);
        assertThat(zookeeperClient.getKvSnapshotLeasesList()).containsExactly("lease1");

        Optional<KvSnapshotLeaseMetadata> metadataOpt =
                zookeeperClient.getKvSnapshotLeaseMetadata("lease1");
        assertThat(metadataOpt.isPresent()).isTrue();
        assertThat(metadataOpt.get()).isEqualTo(leaseMetadata);

        tableIdToRemotePath = new HashMap<>();
        tableIdToRemotePath.put(150002L, new FsPath("/test/cp2"));
        leaseMetadata = new KvSnapshotLeaseMetadata(1000L, tableIdToRemotePath);
        zookeeperClient.updateKvSnapshotLeaseMetadata("lease1", leaseMetadata);

        metadataOpt = zookeeperClient.getKvSnapshotLeaseMetadata("lease1");
        assertThat(metadataOpt.isPresent()).isTrue();
        assertThat(metadataOpt.get()).isEqualTo(leaseMetadata);

        zookeeperClient.deleteKvSnapshotLease("lease1");
        metadataOpt = zookeeperClient.getKvSnapshotLeaseMetadata("lease1");
        assertThat(metadataOpt).isNotPresent();
    }

    @Test
    void testGetWriterIdAndIncrement() throws Exception {
        // init
        int firstN = 10;
        for (int i = 0; i < firstN; i++) {
            assertThat(zookeeperClient.getWriterIdAndIncrement()).isEqualTo(i);
        }

        // restart to check we can still get the expected value
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().restart();
        for (int i = 0; i < 10; i++) {
            assertThat(zookeeperClient.getWriterIdAndIncrement()).isEqualTo(i + firstN);
        }
    }

    @Test
    void testPartition() throws Exception {
        // first create a table
        TablePath tablePath = TablePath.of("db", "tb");
        long tableId = 12;
        long currentMillis = System.currentTimeMillis();
        TableRegistration tableReg =
                new TableRegistration(
                        tableId,
                        "partitioned table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        remoteDataDir,
                        currentMillis,
                        currentMillis);
        zookeeperClient.registerTable(tablePath, tableReg);

        Set<String> partitions = zookeeperClient.getPartitions(tablePath);
        assertThat(partitions).isEmpty();

        // test create new partitions
        PartitionAssignment partitionAssignment =
                new PartitionAssignment(
                        tableId,
                        generateAssignment(
                                        3,
                                        3,
                                        new TabletServerInfo[] {
                                            new TabletServerInfo(0, "rack0"),
                                            new TabletServerInfo(1, "rack1"),
                                            new TabletServerInfo(2, "rack2")
                                        })
                                .getBucketAssignments());
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                1L,
                "p1",
                partitionAssignment,
                remoteDataDir,
                tablePath,
                tableId,
                partitionAssignment.getBucketAssignments().size());
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                2L,
                "p2",
                partitionAssignment,
                remoteDataDir,
                tablePath,
                tableId,
                partitionAssignment.getBucketAssignments().size());

        assertThat(zookeeperClient.getPartitionsAssignments(Arrays.asList(1L, 2L, 3L)))
                .containsOnlyKeys(1L, 2L)
                .containsEntry(1L, partitionAssignment)
                .containsEntry(2L, partitionAssignment);

        // check created partitions
        partitions = zookeeperClient.getPartitions(tablePath);
        assertThat(partitions).containsExactly("p1", "p2");
        PartitionRegistration partition = zookeeperClient.getPartition(tablePath, "p1").get();
        assertThat(partition.getPartitionId()).isEqualTo(1L);
        partition = zookeeperClient.getPartition(tablePath, "p2").get();
        assertThat(partition.getPartitionId()).isEqualTo(2L);
        Map<String, PartitionRegistration> partitionRegistrations =
                zookeeperClient.getPartitionRegistrations(tablePath);
        assertThat(partitionRegistrations).containsOnlyKeys("p1", "p2");
        assertThat(partitionRegistrations.get("p1").getPartitionId()).isEqualTo(1L);
        assertThat(partitionRegistrations.get("p2").getPartitionId()).isEqualTo(2L);
        assertThat(zookeeperClient.getPartitionsForTables(Arrays.asList(tablePath)))
                .containsValues(new ArrayList<>(partitions));

        PhysicalTablePath partitionPath1 = PhysicalTablePath.of(tablePath, "p1");
        PhysicalTablePath partitionPath2 = PhysicalTablePath.of(tablePath, "p2");
        PhysicalTablePath missingPartitionPath = PhysicalTablePath.of(tablePath, "p3");
        Map<PhysicalTablePath, TablePartition> partitionIds =
                zookeeperClient.getPartitionIds(
                        Arrays.asList(partitionPath1, partitionPath2, missingPartitionPath));
        assertThat(partitionIds).containsOnlyKeys(partitionPath1, partitionPath2);
        assertThat(partitionIds.get(partitionPath1).getTableId()).isEqualTo(tableId);
        assertThat(partitionIds.get(partitionPath1).getPartitionId()).isEqualTo(1L);
        assertThat(partitionIds.get(partitionPath2).getTableId()).isEqualTo(tableId);
        assertThat(partitionIds.get(partitionPath2).getPartitionId()).isEqualTo(2L);

        // A batch read returns every registration and preserves the version needed by CAS updates.
        PartitionRegistration p1Registration = zookeeperClient.getPartition(tablePath, "p1").get();
        zookeeperClient.updatePartitionRegistration(tablePath, "p1", p1Registration);
        ZooKeeperClient batchReadClient = spy(zookeeperClient);
        Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> registrations =
                batchReadClient.getPartitionRegistrationsWithVersion(tablePath);
        verify(batchReadClient).getDataInBackground(anyCollection());
        assertThat(registrations).containsOnlyKeys("p1", "p2");
        assertThat(registrations.get("p1").data().getPartitionId()).isEqualTo(1L);
        assertThat(registrations.get("p1").zkVersion()).isEqualTo(1);
        assertThat(registrations.get("p2").data().getPartitionId()).isEqualTo(2L);
        assertThat(registrations.get("p2").zkVersion()).isZero();

        // A partition dropped after the children listing is omitted from the batch result.
        ZooKeeperClient raceTestingClient = spy(zookeeperClient);
        doAnswer(
                        invocation -> {
                            zookeeperClient.deletePartition(tablePath, "p1");
                            return invocation.callRealMethod();
                        })
                .when(raceTestingClient)
                .getDataInBackground(anyCollection());
        assertThat(raceTestingClient.getPartitionRegistrationsWithVersion(tablePath))
                .containsOnlyKeys("p2");
        partitions = zookeeperClient.getPartitions(tablePath);
        assertThat(partitions).containsExactly("p2");
    }

    @Test
    void testServerTag() throws Exception {
        Map<Integer, ServerTag> serverTags = new HashMap<>();
        serverTags.put(0, ServerTag.PERMANENT_OFFLINE);
        serverTags.put(1, ServerTag.TEMPORARY_OFFLINE);

        zookeeperClient.registerServerTags(new ServerTags(serverTags));
        assertThat(zookeeperClient.getServerTags()).hasValue(new ServerTags(serverTags));

        // update server tags.
        serverTags.put(0, ServerTag.TEMPORARY_OFFLINE);
        serverTags.remove(1);
        zookeeperClient.updateServerTags(new ServerTags(serverTags));
        assertThat(zookeeperClient.getServerTags()).hasValue(new ServerTags(serverTags));

        zookeeperClient.updateServerTags(new ServerTags(Collections.emptyMap()));
        assertThat(zookeeperClient.getServerTags())
                .hasValue(new ServerTags(Collections.emptyMap()));
    }

    @Test
    void testRebalanceCreateToleratesConcurrentParentCreation() throws Exception {
        String parent = "/cluster";
        assertThat(zookeeperClient.getOrEmpty(parent)).isEmpty();
        Configuration conf = new Configuration().set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        ZooKeeperClient racingClient =
                new ZooKeeperClient(zookeeperClient.getCuratorFrameworkWrapper(), conf) {
                    @Override
                    public void createRecursiveWithEpochCheck(
                            String path, byte[] data, int version, boolean throwIfPathExists)
                            throws Exception {
                        if (parent.equals(path)) {
                            // Another writer creates the parent after the leaf create sees NoNode.
                            zookeeperClient.getCuratorClient().create().forPath(parent);
                        }
                        super.createRecursiveWithEpochCheck(path, data, version, throwIfPathExists);
                    }
                };
        RebalanceTask task = new RebalanceTask("rebalance", NOT_STARTED, Collections.emptyMap());
        RebalanceTaskZNodeData data = RebalanceTaskZNodeData.inline(task);
        int missingVersion = ZkVersion.UNKNOWN_VERSION.getVersion();
        int epochVersion = zkEpoch.getCoordinatorEpochZkVersion();

        racingClient.upsertRebalanceTaskData(data, missingVersion, epochVersion);

        assertThat(zookeeperClient.getRebalanceTask()).hasValue(task);
        assertThatThrownBy(
                        () ->
                                racingClient.upsertRebalanceTaskData(
                                        data, missingVersion, epochVersion))
                .isInstanceOf(KeeperException.NodeExistsException.class);
    }

    @Test
    void testRebalancePlan() throws Exception {
        Map<TableBucket, RebalancePlanForBucket> bucketPlan = new HashMap<>();
        bucketPlan.put(
                new TableBucket(0L, 0),
                new RebalancePlanForBucket(
                        new TableBucket(0L, 0),
                        0,
                        3,
                        Arrays.asList(0, 1, 2),
                        Arrays.asList(3, 4, 5)));
        bucketPlan.put(
                new TableBucket(0L, 1),
                new RebalancePlanForBucket(
                        new TableBucket(0L, 1),
                        1,
                        1,
                        Arrays.asList(0, 1, 2),
                        Arrays.asList(1, 2, 3)));
        bucketPlan.put(
                new TableBucket(1L, 1L, 0),
                new RebalancePlanForBucket(
                        new TableBucket(1L, 1L, 0),
                        1,
                        1,
                        Arrays.asList(0, 1, 2),
                        Arrays.asList(1, 2, 3)));
        bucketPlan.put(
                new TableBucket(1L, 1L, 1),
                new RebalancePlanForBucket(
                        new TableBucket(1L, 1L, 1),
                        1,
                        1,
                        Arrays.asList(0, 1, 2),
                        Arrays.asList(1, 2, 3)));
        zookeeperClient.registerRebalanceTask(
                new RebalanceTask("rebalance-task-1", NOT_STARTED, bucketPlan));
        assertThat(zookeeperClient.getRebalanceTask())
                .hasValue(new RebalanceTask("rebalance-task-1", NOT_STARTED, bucketPlan));

        bucketPlan = new HashMap<>();
        bucketPlan.put(
                new TableBucket(0L, 0),
                new RebalancePlanForBucket(
                        new TableBucket(0L, 0),
                        0,
                        3,
                        Arrays.asList(0, 1, 2),
                        Arrays.asList(3, 4, 5)));
        zookeeperClient.registerRebalanceTask(
                new RebalanceTask("rebalance-task-2", NOT_STARTED, bucketPlan));
        assertThat(zookeeperClient.getRebalanceTask())
                .hasValue(new RebalanceTask("rebalance-task-2", NOT_STARTED, bucketPlan));

        zookeeperClient.registerRebalanceTask(
                new RebalanceTask("rebalance-task-2", COMPLETED, bucketPlan));
        assertThat(zookeeperClient.getRebalanceTask())
                .hasValue(new RebalanceTask("rebalance-task-2", COMPLETED, bucketPlan));

        RebalanceTask cancelRequestedTask =
                new RebalanceTask("rebalance-task-2", NOT_STARTED, bucketPlan, true);
        zookeeperClient.registerRebalanceTask(cancelRequestedTask);
        assertThat(zookeeperClient.getRebalanceTask()).hasValue(cancelRequestedTask);
    }

    @Test
    void testZookeeperConfigPath() throws Exception {
        final Configuration config = new Configuration();
        config.setString(
                ConfigOptions.ZOOKEEPER_ADDRESS,
                ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().getConnectString());
        config.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir.toString());
        config.setString(ConfigOptions.ZOOKEEPER_CONFIG_PATH, "./no-file.properties");
        assertThatThrownBy(
                        () -> ZooKeeperUtils.startZookeeperClient(config, NOPErrorHandler.INSTANCE))
                .isExactlyInstanceOf(RuntimeException.class)
                .hasMessageContaining("Fail to load zookeeper client config from path");

        config.setString(
                ConfigOptions.ZOOKEEPER_CONFIG_PATH,
                getClass().getClassLoader().getResource("zk.properties").getPath());
        try (ZooKeeperClient zookeeperClient =
                        ZooKeeperUtils.startZookeeperClient(config, NOPErrorHandler.INSTANCE);
                CuratorFramework curatorClient = zookeeperClient.getCuratorClient();
                CuratorZookeeperClient curatorZookeeperClient = curatorClient.getZookeeperClient();
                ZooKeeper zooKeeper = curatorZookeeperClient.getZooKeeper()) {
            ZKClientConfig clientConfig = zooKeeper.getClientConfig();
            assertThat(clientConfig.getProperty(ZKClientConfig.ENABLE_CLIENT_SASL_KEY))
                    .isEqualTo("true");
            assertThat(clientConfig.getProperty(ZKClientConfig.LOGIN_CONTEXT_NAME_KEY))
                    .isEqualTo("ZookeeperClient");
            assertThat(clientConfig.getProperty(ZKClientConfig.ZK_SASL_CLIENT_USERNAME))
                    .isEqualTo("zookeeper2");
        }
    }

    @Test
    void testZookeeperMaxBufferSizeWithoutConfigPath() throws Exception {
        final Configuration config = new Configuration();
        config.setString(
                ConfigOptions.ZOOKEEPER_ADDRESS,
                ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().getConnectString());
        config.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        config.set(ConfigOptions.ZOOKEEPER_MAX_BUFFER_SIZE, 2 * 1024 * 1024);

        try (ZooKeeperClient zookeeperClient =
                        ZooKeeperUtils.startZookeeperClient(config, NOPErrorHandler.INSTANCE);
                CuratorFramework curatorClient = zookeeperClient.getCuratorClient();
                CuratorZookeeperClient curatorZookeeperClient = curatorClient.getZookeeperClient();
                ZooKeeper zooKeeper = curatorZookeeperClient.getZooKeeper()) {
            ZKClientConfig clientConfig = zooKeeper.getClientConfig();
            assertThat(clientConfig.getProperty(JUTE_MAXBUFFER)).isEqualTo("2097152");
        }
    }

    @Test
    void testGetDatabaseSummary() throws Exception {
        TablePath tablePath1 = TablePath.of("db", "tb1");
        TablePath tablePath2 = TablePath.of("db", "tb2");
        TablePath tablePath3 = TablePath.of("db2", "tb1");

        assertThat(
                        zookeeperClient.listDatabaseSummaries(
                                Collections.singletonList(tablePath1.getDatabaseName())))
                .isEmpty();

        // register table.
        long beforeCreateTime = System.currentTimeMillis();
        TableRegistration tableReg1 =
                new TableRegistration(
                        11,
                        "first table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        remoteDataDir,
                        beforeCreateTime,
                        beforeCreateTime);
        zookeeperClient.registerTable(tablePath1, tableReg1);
        long afterCreateTime = System.currentTimeMillis();

        TableRegistration tableReg2 =
                new TableRegistration(
                        12,
                        "second table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        remoteDataDir,
                        beforeCreateTime,
                        beforeCreateTime);
        zookeeperClient.registerTable(tablePath2, tableReg2);

        TableRegistration tableReg3 =
                new TableRegistration(
                        13,
                        "third table",
                        Arrays.asList("a", "b"),
                        new TableDescriptor.TableDistribution(16, Collections.singletonList("a")),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        remoteDataDir,
                        beforeCreateTime,
                        beforeCreateTime);
        zookeeperClient.registerTable(tablePath3, tableReg3);

        List<DatabaseSummary> databaseSummaries =
                zookeeperClient.listDatabaseSummaries(
                        Arrays.asList(tablePath1.getDatabaseName(), tablePath3.getDatabaseName()));
        assertThat(databaseSummaries).hasSize(2);
        DatabaseSummary databaseSummary = databaseSummaries.get(0);
        assertThat(databaseSummary.getDatabaseName()).isEqualTo("db");
        assertThat(databaseSummary.getTableCount()).isEqualTo(2);
        assertThat(databaseSummary.getCreatedTime())
                .isGreaterThanOrEqualTo(beforeCreateTime)
                .isLessThanOrEqualTo(afterCreateTime);
        databaseSummary = databaseSummaries.get(1);
        assertThat(databaseSummary.getDatabaseName()).isEqualTo("db2");
        assertThat(databaseSummary.getTableCount()).isEqualTo(1);
        assertThat(databaseSummary.getCreatedTime()).isGreaterThan(afterCreateTime);
    }

    private static ZooKeeperClient createClientWithReadFailure(String failedPath)
            throws InterruptedException {
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        CuratorFrameworkWithUnhandledErrorListener curator =
                ZooKeeperUtils.startZookeeperClient(
                        CuratorFrameworkFactory.builder()
                                .connectString(
                                        ZOO_KEEPER_EXTENSION_WRAPPER
                                                .getCustomExtension()
                                                .getConnectString())
                                .namespace(zookeeperClient.getCuratorClient().getNamespace())
                                .retryPolicy(new RetryOneTime(0)),
                        NOPErrorHandler.INSTANCE);
        try {
            assertThat(curator.asCuratorFramework().blockUntilConnected(10, TimeUnit.SECONDS))
                    .isTrue();
            return new ZooKeeperClient(curator, configuration) {
                @Override
                List<ZkGetDataResponse> getDataInBackground(Collection<String> paths)
                        throws Exception {
                    return super.getDataInBackground(paths).stream()
                            .map(
                                    response ->
                                            response.getPath().equals(failedPath)
                                                    ? new ZkGetDataResponse(
                                                            failedPath,
                                                            KeeperException.Code.CONNECTIONLOSS,
                                                            null,
                                                            null)
                                                    : response)
                            .collect(Collectors.toList());
                }
            };
        } catch (InterruptedException | RuntimeException | Error failure) {
            curator.close();
            throw failure;
        }
    }

    private static RpcServiceBase createDescribeBucketsService(
            ZooKeeperClient client, MetadataManager metadataManager) {
        return new RpcServiceBase(
                null, ServerType.COORDINATOR, client, metadataManager, null, null, null) {
            @Override
            public String name() {
                return "describe-buckets-test";
            }

            @Override
            public void shutdown() {}

            @Override
            public CompletableFuture<MetadataResponse> metadata(MetadataRequest request) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CompletableFuture<GetClusterHealthResponse> getClusterHealth(
                    GetClusterHealthRequest request) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void authorizeTable(OperationType operationType, long tableId) {}

            @Override
            protected TableInfo getTableInfo(long tableId) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
