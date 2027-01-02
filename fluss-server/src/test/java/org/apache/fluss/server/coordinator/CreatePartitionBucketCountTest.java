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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.CoordinatorEpochFencedException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InsufficientKvLeaderReplicaCapacityException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidReplicationFactorException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TooManyPartitionsException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.coordinator.remote.RemoteDirDynamicLoader;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metadata.TabletServerResource;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.PartitionIdsZNode;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.function.RunnableWithException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newAlterTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newCreatePartitionRequest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests partition bucket count validation and the first override's ZooKeeper transaction. */
class CreatePartitionBucketCountTest extends CoordinatorEventProcessorTestBase {

    private static final int MAX_PARTITIONS = 4;

    private final TablePath path = new TestTableNames().tablePath(defaultDatabase, "layouts");
    private CoordinatorService service;
    private RemoteDirDynamicLoader remoteDirs;
    private int scans;
    private RunnableWithException afterScan;
    private RunnableWithException beforeRetry;

    @BeforeEach
    void setUpService() throws Exception {
        initCoordinatorChannel();
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        conf.set(ConfigOptions.MAX_PARTITION_NUM, MAX_PARTITIONS);
        ZooKeeperClient client =
                new ZooKeeperClient(zookeeperClient.getCuratorFrameworkWrapper(), conf) {
                    @Override
                    public Map<String, VersionedData<PartitionRegistration>>
                            getPartitionRegistrationsWithVersion(TablePath tablePath)
                                    throws Exception {
                        Map<String, VersionedData<PartitionRegistration>> result =
                                super.getPartitionRegistrationsWithVersion(tablePath);
                        scans++;
                        // Commit the competing write after the snapshot and before the multi.
                        if (afterScan != null) {
                            afterScan.run();
                        }
                        return result;
                    }

                    @Override
                    public Optional<VersionedData<TableRegistration>> getTableWithVersion(
                            TablePath tablePath) throws Exception {
                        if (beforeRetry != null) {
                            beforeRetry.run();
                            beforeRetry = null;
                        }
                        return super.getTableWithVersion(tablePath);
                    }
                };
        LakeCatalogDynamicLoader lake = new LakeCatalogDynamicLoader(conf, null, true);
        remoteDirs = new RemoteDirDynamicLoader(conf);
        service =
                new CoordinatorService(
                        conf,
                        null,
                        client,
                        () -> eventProcessor,
                        serverMetadataCache,
                        new MetadataManager(client, conf, lake),
                        null,
                        lake,
                        lakeTableTieringManager,
                        remoteDirs,
                        null,
                        null,
                        kvSnapshotLeaseManager,
                        null,
                        replicaCapacityController);
        setApiVersion((short) 1);
    }

    private void setApiVersion(short version) {
        service.setCurrentSession(
                new Session(
                        version,
                        "CLIENT",
                        false,
                        InetAddress.getLoopbackAddress(),
                        FlussPrincipal.ANONYMOUS));
    }

    @AfterEach
    void closeService() throws Exception {
        service.setCurrentSession(null);
        service.shutdown();
        remoteDirs.close();
    }

    @Test
    void testExplicitBucketCountRequiresCreatePartitionV1() throws Exception {
        createTable(logTable());
        setApiVersion((short) 0);
        service.createPartition(newCreatePartitionRequest(path, spec("old"), false)).get();
        assertThat(count("old")).isEqualTo(2);
        assertThatThrownBy(() -> create("new", 4)).isInstanceOf(UnsupportedVersionException.class);
    }

    @Test
    void testInvalidPartitionValueDoesNotPromoteBucketCountEpoch() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("region", DataTypes.INT())
                        .build();
        createTable(logTable().schema(schema));

        assertThatThrownBy(() -> create("001", 4, true))
                .isInstanceOf(InvalidPartitionException.class);
        assertThat(zookeeperClient.getPartition(path, "001")).isEmpty();
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
    }

    @Test
    void testExplicitBucketCountChecksCapacityAndPartitionLimits() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_LEADER_REPLICA_MEMORY_RESERVED, new MemorySize(1));
        replicaCapacityController.reconfigure(conf);
        ServerInfo server =
                new ServerInfo(
                        0,
                        null,
                        Endpoint.fromListenersString("CLIENT://localhost:1000"),
                        ServerType.TABLET_SERVER,
                        new TabletServerResource(null, 9L));
        serverMetadataCache.updateMetadata(
                null, Collections.singleton(server), Collections.emptyMap());
        createTable(pkTable());
        assertThatThrownBy(() -> create("large", 10))
                .isInstanceOf(InsufficientKvLeaderReplicaCapacityException.class)
                .hasMessageContaining("requestedKvLeaderReplicaCount=10");

        for (int i = 0; i < MAX_PARTITIONS; i++) {
            create("p" + i, 2);
        }
        retryVerifyContext(ctx -> assertThat(ctx.getKvBucketCount()).isEqualTo(8));
        // One more bucket fits in memory but exceeds the partition limit.
        assertThatThrownBy(() -> create("extra", 1)).isInstanceOf(TooManyPartitionsException.class);
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
        assertThat(zookeeperClient.getPartition(path, "extra")).isEmpty();
    }

    @Test
    void testExplicitBucketCountChecksReplicationFactor() throws Exception {
        createTable(pkTable().property(ConfigOptions.TABLE_REPLICATION_FACTOR, 4));
        assertThatThrownBy(() -> create("hot", 4))
                .isInstanceOf(InvalidReplicationFactorException.class);
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
    }

    @Test
    void testAggregationPartitionRequiresDefaultBucketCount() throws Exception {
        createTable(
                pkTable().property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.AGGREGATION));
        assertRequiresDefaultBucketCount("aggregation");
    }

    @Test
    void testHistoricalPartitionRequiresDefaultBucketCount() throws Exception {
        createTable(
                pkTable()
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY, "region")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true));
        assertRequiresDefaultBucketCount("historical partition");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testNonPaimonLakeAndExplicitBucketCount(boolean keyed) throws Exception {
        TableDescriptor.Builder table = logTable();
        if (!keyed) {
            table.distributedBy(2);
        }
        createTable(
                table.property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true));
        assertRequiresDefaultBucketCount("non-Paimon");

        setDataLakeEnabled(false);
        create("second", 4);
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isOne();
        assertThatThrownBy(() -> setDataLakeEnabled(true))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Only Paimon");
    }

    @Test
    void testOnlyFirstOverrideScansAndBackfillsLegacyPartitions() throws Exception {
        createTable(logTable());
        createLegacyPartition();
        create("current", 2);
        int currentVersion =
                zookeeperClient.getPartitionWithVersion(path, "current").get().zkVersion();
        assertThat(scans).isZero();

        create("hot", 4);
        assertThat(scans).isOne();
        assertThat(count("legacy")).isEqualTo(2);
        assertThat(zookeeperClient.getPartitionWithVersion(path, "current").get().zkVersion())
                .isEqualTo(currentVersion);
        assertThat(count("hot")).isEqualTo(4);
        VersionedData<TableRegistration> table = zookeeperClient.getTableWithVersion(path).get();
        assertThat(table.data().bucketCountEpoch).isOne();
        assertThat(table.data().bucketCount).isEqualTo(2);

        create("cold", 1);
        assertThat(count("cold")).isOne();
        assertThat(scans).isOne();
        assertThat(zookeeperClient.getTableWithVersion(path).get().zkVersion())
                .isEqualTo(table.zkVersion());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLastCreateConflictRollsBackBackfillEpochAndAssignment(boolean ignoreIfExists)
            throws Exception {
        createTable(logTable());
        createLegacyPartition();
        // A competing ordinary creation wins the partition name before the last op.
        afterScan = () -> create("hot", 2);
        if (ignoreIfExists) {
            create("hot", 4, true);
        } else {
            assertThatThrownBy(() -> create("hot", 4))
                    .isInstanceOf(PartitionAlreadyExistsException.class)
                    .hasMessage("Partition 'region=hot' already exists for table %s", path);
        }
        assertThat(count("legacy")).isNull();
        assertThat(count("hot")).isEqualTo(2);
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
        List<String> assignments =
                zookeeperClient.getCuratorClient().getChildren().forPath(PartitionIdsZNode.path());
        assertThat(assignments).hasSize(2);
    }

    @Test
    void testConcurrentAlterWinsAndCreationRetriesWithNewDefault() throws Exception {
        createTable(logTable());
        afterScan =
                () ->
                        metadataManager.alterBucketCount(
                                path,
                                3,
                                false,
                                FlussPrincipal.ANONYMOUS,
                                zkEpoch.getCoordinatorEpochZkVersion());
        create("hot", 4);
        assertThat(scans).isOne();
        assertThat(count("hot")).isEqualTo(4);
        TableRegistration table = zookeeperClient.getTable(path).get();
        assertThat(table.bucketCount).isEqualTo(3);
        assertThat(table.bucketCountEpoch).isOne();
    }

    @Test
    void testRetryCannotCreatePartitionOnReplacementTable() throws Exception {
        createTable(logTable());
        TableDescriptor descriptor = metadataManager.getTable(path).toTableDescriptor();
        afterScan =
                () -> {
                    metadataManager.alterBucketCount(
                            path,
                            3,
                            false,
                            FlussPrincipal.ANONYMOUS,
                            zkEpoch.getCoordinatorEpochZkVersion());
                    // The registration lock is released between the failed CAS and the retry.
                    beforeRetry =
                            () -> {
                                metadataManager.dropTable(path, false);
                                metadataManager.createTable(
                                        path, remoteDataDir, descriptor, null, false);
                            };
                };
        assertThatThrownBy(() -> create("hot", 4)).isInstanceOf(TableNotExistException.class);
        assertThat(scans).isOne();
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
        assertThat(zookeeperClient.getPartition(path, "hot")).isEmpty();
    }

    @Test
    void testConcurrentLakeEnablementRecheckedBeforeRetry() throws Exception {
        createTable(logTable());
        afterScan =
                () -> {
                    VersionedData<TableRegistration> table =
                            zookeeperClient.getTableWithVersion(path).get();
                    Map<String, String> props = new HashMap<>(table.data().properties);
                    props.put(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true");
                    props.put(
                            ConfigOptions.TABLE_DATALAKE_FORMAT.key(),
                            DataLakeFormat.ICEBERG.toString());
                    zookeeperClient.updateTableWithPartitionBucketCountBackfill(
                            path,
                            table.data().newProperties(props, table.data().customProperties),
                            table.zkVersion(),
                            Collections.emptyMap(),
                            zkEpoch.getCoordinatorEpochZkVersion());
                };
        assertThatThrownBy(() -> create("hot", 4))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("non-Paimon");
        assertThat(scans).isOne();
        assertThat(zookeeperClient.getPartition(path, "hot")).isEmpty();
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
    }

    @Test
    void testBackfillVersionConflictsAreBounded() throws Exception {
        createTable(logTable());
        createLegacyPartition();
        afterScan =
                () ->
                        zookeeperClient.updatePartitionRegistration(
                                path, "legacy", zookeeperClient.getPartition(path, "legacy").get());
        assertThatThrownBy(() -> create("hot", 4))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("concurrent metadata changes");
        assertThat(scans).isEqualTo(3);
        assertThat(count("legacy")).isNull();
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
        assertThat(zookeeperClient.getPartition(path, "hot")).isEmpty();
    }

    @Test
    void testFencedCoordinatorDoesNotRetry() throws Exception {
        createTable(logTable());
        afterScan = () -> zkEpoch = zookeeperClient.fenceBecomeCoordinatorLeader("2");
        assertThatThrownBy(() -> create("hot", 4))
                .isInstanceOf(CoordinatorEpochFencedException.class);
        assertThat(scans).isOne();
        assertThat(zookeeperClient.getTable(path).get().bucketCountEpoch).isZero();
        assertThat(zookeeperClient.getPartition(path, "hot")).isEmpty();
    }

    private static TableDescriptor.Builder logTable() {
        return TableDescriptor.builder()
                .schema(schema().build())
                .partitionedBy("region")
                .distributedBy(2, "id")
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1);
    }

    private static TableDescriptor.Builder pkTable() {
        return logTable().schema(schema().primaryKey("id", "region").build());
    }

    private static Schema.Builder schema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("region", DataTypes.STRING());
    }

    private void createTable(TableDescriptor.Builder table) {
        metadataManager.createTable(path, remoteDataDir, table.build(), null, false);
    }

    private void assertRequiresDefaultBucketCount(String restriction) throws Exception {
        create("20991230", 2);
        create("20991230", 4, true);
        assertThatThrownBy(() -> create("20991230", 4))
                .isInstanceOf(PartitionAlreadyExistsException.class);
        assertThatThrownBy(() -> create("20991231", 4))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining(restriction);
    }

    private void setDataLakeEnabled(boolean enabled) throws Exception {
        service.alterTable(
                        newAlterTableRequest(
                                path,
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_DATALAKE_ENABLED.key(),
                                        Boolean.toString(enabled)),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                false))
                .get();
    }

    private void createLegacyPartition() throws Exception {
        create("legacy", 2);
        PartitionRegistration reg = zookeeperClient.getPartition(path, "legacy").get();
        zookeeperClient.updatePartitionRegistration(
                path,
                "legacy",
                new PartitionRegistration(
                        reg.getTableId(), reg.getPartitionId(), remoteDataDir, null));
    }

    private void create(String name, int count) throws Exception {
        create(name, count, false);
    }

    private void create(String name, int count, boolean ignoreIfExists) throws Exception {
        service.createPartition(
                        newCreatePartitionRequest(path, spec(name), ignoreIfExists)
                                .setBucketCount(count))
                .get();
    }

    private static PartitionSpec spec(String name) {
        return new PartitionSpec(Collections.singletonMap("region", name));
    }

    private Integer count(String name) throws Exception {
        return zookeeperClient.getPartition(path, name).get().getBucketCount();
    }
}
