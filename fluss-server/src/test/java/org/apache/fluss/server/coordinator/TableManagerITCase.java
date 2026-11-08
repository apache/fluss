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
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.InsufficientKvLeaderReplicaCapacityException;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.exception.InvalidDatabaseException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.AdminGateway;
import org.apache.fluss.rpc.gateway.AdminReadOnlyGateway;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.CreateTableRequest;
import org.apache.fluss.rpc.messages.GetTableInfoResponse;
import org.apache.fluss.rpc.messages.GetTableSchemaRequest;
import org.apache.fluss.rpc.messages.ListDatabasesRequest;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.PbAddColumn;
import org.apache.fluss.rpc.messages.PbBucketMetadata;
import org.apache.fluss.rpc.messages.PbPartitionMetadata;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.server.coordinator.event.DeadTabletServerEvent;
import org.apache.fluss.server.coordinator.event.NewTabletServerEvent;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData.PartitionsZNode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.ZooDefs;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.IndexTableUtils;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.config.ConfigOptions.CURRENT_KV_FORMAT_VERSION;
import static org.apache.fluss.config.ConfigOptions.DEFAULT_LISTENER_NAME;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createPartition;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newAlterTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newCreateDatabaseRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newCreateTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDatabaseExistsRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropDatabaseRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropPartitionRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newGetTableInfoRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newListTablesRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newMetadataRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newTableExistsRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toServerNode;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toTablePath;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.PartitionUtils.generateAutoPartition;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ITCase for {@link TableManager}. */
class TableManagerITCase {
    public static final String CLIENT_LISTENER = "CLIENT";

    private ZooKeeperClient zkClient;
    private Configuration clientConf;

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setCoordinatorServerListeners(
                            String.format(
                                    "%s://localhost:0, %s://localhost:0",
                                    DEFAULT_LISTENER_NAME, CLIENT_LISTENER))
                    .setTabletServerListeners(
                            String.format(
                                    "%s://localhost:0, %s://localhost:0",
                                    DEFAULT_LISTENER_NAME, CLIENT_LISTENER))
                    .setClusterConf(initConf())
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    private static Configuration initConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.AUTO_PARTITION_CHECK_INTERVAL, Duration.ofSeconds(1));
        return conf;
    }

    @BeforeEach
    void setup() {
        zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        clientConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
    }

    @Test
    void testUnknownServerBlocksOnlyNewIndexedTables() throws Exception {
        CoordinatorGateway gateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        CoordinatorEventProcessor processor =
                FLUSS_CLUSTER_EXTENSION.getCoordinatorServer().getCoordinatorEventProcessor();
        gateway.createDatabase(newCreateDatabaseRequest("fluss", true)).get();
        TableDescriptor ordinary =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("val", DataTypes.STRING())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                        .build();
        TableDescriptor indexed =
                TableDescriptor.builder(ordinary)
                        .schema(
                                Schema.newBuilder()
                                        .fromSchema(ordinary.getSchema())
                                        .index("idx_val", "val")
                                        .build())
                        .build();
        TablePath existing = TablePath.of("fluss", "existing_indexed");
        retry(
                Duration.ofSeconds(10),
                () ->
                        assertThatCode(
                                        () ->
                                                gateway.createTable(
                                                                newCreateTableRequest(
                                                                        existing, indexed, false))
                                                        .get())
                                .doesNotThrowAnyException());

        ServerInfo unknown =
                new ServerInfo(
                        99,
                        null,
                        Collections.singletonList(new Endpoint("localhost", 1, "FLUSS")),
                        ServerType.TABLET_SERVER);
        int liveServers =
                FLUSS_CLUSTER_EXTENSION
                        .getCoordinatorServer()
                        .getMetadataCache()
                        .getLiveServers()
                        .length;
        processor.getCoordinatorEventManager().put(new NewTabletServerEvent(unknown));
        try {
            retry(
                    Duration.ofSeconds(10),
                    () ->
                            assertThat(
                                            FLUSS_CLUSTER_EXTENSION
                                                    .getCoordinatorServer()
                                                    .getMetadataCache()
                                                    .getLiveServers())
                                    .hasSize(liveServers + 1));
            TablePath rejected = TablePath.of("fluss", "rejected_indexed");
            assertThatThrownBy(
                            () ->
                                    gateway.createTable(
                                                    newCreateTableRequest(rejected, indexed, false))
                                            .get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage(
                            "Cannot create a table with secondary indexes: "
                                    + "TabletServers [99] have not confirmed support for PUT_INDEX v0.");
            assertThat(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient().getTable(rejected)).isEmpty();
            gateway.createTable(newCreateTableRequest(existing, indexed, true)).get();
            gateway.createTable(
                            newCreateTableRequest(
                                    TablePath.of("fluss", "ordinary_during_upgrade"),
                                    ordinary,
                                    false))
                    .get();
        } finally {
            processor.getCoordinatorEventManager().put(new DeadTabletServerEvent(99));
            retry(
                    Duration.ofSeconds(10),
                    () ->
                            assertThat(
                                            FLUSS_CLUSTER_EXTENSION
                                                    .getCoordinatorServer()
                                                    .getMetadataCache()
                                                    .getLiveServers())
                                    .extracting(server -> server.getId())
                                    .doesNotContain(99));
            gateway.dropTable(
                            newDropTableRequest(
                                    existing.getDatabaseName(), existing.getTableName(), true))
                    .get();
            gateway.dropTable(newDropTableRequest("fluss", "rejected_indexed", true)).get();
            gateway.dropTable(newDropTableRequest("fluss", "ordinary_during_upgrade", true)).get();
        }
    }

    @Test
    void testCreateInvalidDatabaseAndTable() {
        AdminGateway adminGateway = getAdminGateway();
        assertThatThrownBy(
                        () ->
                                adminGateway
                                        .createDatabase(
                                                newCreateDatabaseRequest("*invalid_db*", true))
                                        .get())
                .cause()
                .isInstanceOf(InvalidDatabaseException.class)
                .hasMessageContaining(
                        "Database name *invalid_db* is invalid: '*invalid_db*' contains one or more characters other than");
        assertThatThrownBy(
                        () ->
                                adminGateway
                                        .createTable(
                                                newCreateTableRequest(
                                                        new TablePath("db", "=invalid_table!"),
                                                        newPkTable(),
                                                        true))
                                        .get())
                .cause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(
                        "Table name =invalid_table! is invalid: '=invalid_table!' contains one or more characters other than");
        assertThatThrownBy(
                        () ->
                                adminGateway
                                        .createTable(
                                                newCreateTableRequest(
                                                        new TablePath("", "=invalid_table!"),
                                                        newPkTable(),
                                                        true))
                                        .get())
                .cause()
                .isInstanceOf(InvalidDatabaseException.class)
                .hasMessageContaining("Database name  is invalid: the empty string is not allowed");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDatabaseManagement(boolean isCoordinatorServer) throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(isCoordinatorServer);
        String db1 = "db1";
        assertThat(gateway.databaseExists(newDatabaseExistsRequest(db1)).get().isExists())
                .isFalse();

        AdminGateway adminGateway = getAdminGateway();
        // create the database, should success

        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();

        // check it again
        assertThat(gateway.databaseExists(newDatabaseExistsRequest(db1)).get().isExists()).isTrue();

        // now, should throw exception when create it again
        assertThatThrownBy(
                        () ->
                                adminGateway
                                        .createDatabase(newCreateDatabaseRequest(db1, false))
                                        .get())
                .cause()
                .isInstanceOf(DatabaseAlreadyExistException.class)
                .hasMessageContaining("Database db1 already exists.");

        // with ignore if exists, shouldn't throw exception again
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, true)).get();

        // create another database
        String db2 = "db2";
        adminGateway.createDatabase(newCreateDatabaseRequest(db2, false)).get();

        // list database
        assertThat(gateway.listDatabases(new ListDatabasesRequest()).get().getDatabaseNamesList())
                .containsExactlyInAnyOrderElementsOf(Arrays.asList(db1, db2, "fluss"));

        // list the table, should be empty
        assertThat(gateway.listTables(newListTablesRequest(db1)).get().getTableNamesList())
                .isEmpty();

        // list a not exist database, should throw exception
        assertThatThrownBy(() -> gateway.listTables(newListTablesRequest("not_exist")).get())
                .cause()
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessageContaining("Database not_exist does not exist.");

        // now drop one database, should success
        adminGateway.dropDatabase(newDropDatabaseRequest(db1, false, true)).get();

        assertThat(gateway.listDatabases(new ListDatabasesRequest()).get().getDatabaseNamesList())
                .isEqualTo(Arrays.asList(db2, "fluss"));

        // drop a not exist database without ignore if not exists, should throw exception
        assertThatThrownBy(
                        () ->
                                adminGateway
                                        .dropDatabase(newDropDatabaseRequest(db1, false, true))
                                        .get())
                .cause()
                .isInstanceOf(DatabaseNotExistException.class)
                .hasMessageContaining("Database db1 does not exist.");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testTableManagement(boolean isCoordinatorServer) throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(isCoordinatorServer);
        AdminGateway adminGateway = getAdminGateway();

        String db1 = "db1";
        String tb1 = tableNames.tableName("tb1");
        TablePath tablePath = TablePath.of(db1, tb1);
        // first create a database
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();

        // check no table exist
        assertThat(gateway.listTables(newListTablesRequest(db1)).get().getTableNamesList())
                .isEmpty();

        // check the table is not exist
        assertThat(gateway.tableExists(newTableExistsRequest(tablePath)).get().isExists())
                .isFalse();

        // drop a not exist table without ignore if not exists should throw exception
        assertThatThrownBy(() -> adminGateway.dropTable(newDropTableRequest(db1, tb1, false)).get())
                .cause()
                .isInstanceOf(TableNotExistException.class)
                .hasMessageContaining(tablePath.toString())
                .hasMessageContaining("does not exist");

        // drop a not exist table with ignore if not exists shouldn't throw exception
        adminGateway.dropTable(newDropTableRequest(db1, tb1, true)).get();

        // then create a table
        TableDescriptor tableDescriptor = newPkTable();
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();

        // the table should exist then
        assertThat(gateway.tableExists(newTableExistsRequest(tablePath)).get().isExists()).isTrue();

        // get the table and check it
        GetTableInfoResponse response =
                gateway.getTableInfo(newGetTableInfoRequest(tablePath)).get();
        TableDescriptor gottenTable = TableDescriptor.fromJsonBytes(response.getTableJson());
        Map<String, String> properties = new HashMap<>(gottenTable.getProperties());
        properties.put(
                ConfigOptions.TABLE_KV_FORMAT_VERSION.key(),
                String.valueOf(CURRENT_KV_FORMAT_VERSION));
        properties.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.PLAIN.version()));
        assertThat(gottenTable)
                .isEqualTo(tableDescriptor.withProperties(properties).withReplicationFactor(1));

        // alter table
        Map<String, String> setProperties = new HashMap<>();
        setProperties.put("client.connect-timeout", "240s");

        List<String> resetProperties = new ArrayList<>();

        adminGateway
                .alterTable(
                        newAlterTableRequest(
                                tablePath,
                                setProperties,
                                resetProperties,
                                Collections.emptyList(),
                                false))
                .get();
        // get the table and check it
        GetTableInfoResponse responseAfterAlter =
                gateway.getTableInfo(newGetTableInfoRequest(tablePath)).get();
        TableDescriptor gottenTableAfterAlter =
                TableDescriptor.fromJsonBytes(responseAfterAlter.getTableJson());

        String valueAfterAlter =
                gottenTableAfterAlter.getCustomProperties().get("client.connect-timeout");
        assertThat(valueAfterAlter).isEqualTo("240s");

        // check assignment, just check replica numbers, don't care about actual assignment
        checkAssignmentWithReplicaFactor(
                zkClient.getTableAssignment(response.getTableId()).get(),
                clientConf.getInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR));

        // then get the schema and check it
        GetTableSchemaRequest getSchemaRequest = new GetTableSchemaRequest();
        getSchemaRequest
                .setSchemaId(response.getSchemaId())
                .setTablePath()
                .setDatabaseName(db1)
                .setTableName(tb1);
        Schema gottenSchema =
                Schema.fromJsonBytes(
                        gateway.getTableSchema(getSchemaRequest).get().getSchemaJson());
        assertThat(gottenSchema).isEqualTo(tableDescriptor.getSchema());

        // then create the table with same name again, should throw exception
        CreateTableRequest createTableRequest =
                newCreateTableRequest(tablePath, tableDescriptor, false);
        assertThatThrownBy(() -> adminGateway.createTable(createTableRequest).get())
                .cause()
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining(String.format("Table %s already exists.", tablePath));

        // create the table with same name again with ignoreIfExists = true,
        // should success
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, true)).get();

        // create another table without setting distribution
        String tb2 = tableNames.tableName("tb2");
        TableDescriptor tableDescriptor1 = newTableWithoutSettingDistribution();
        adminGateway
                .createTable(
                        newCreateTableRequest(new TablePath(db1, tb2), tableDescriptor1, false))
                .get();

        // check assignment, just check bucket number, it should be equal to the default bucket
        // number
        // configured in cluster-level
        response = gateway.getTableInfo(newGetTableInfoRequest(new TablePath(db1, tb2))).get();
        TableAssignment tableAssignment = zkClient.getTableAssignment(response.getTableId()).get();
        assertThat(tableAssignment.getBucketAssignments().size())
                .isEqualTo(clientConf.getInt(ConfigOptions.DEFAULT_BUCKET_NUMBER));

        // check drop database with should fail
        assertThatThrownBy(
                        () ->
                                adminGateway
                                        .dropDatabase(newDropDatabaseRequest(db1, false, false))
                                        .get())
                .cause()
                .isInstanceOf(DatabaseNotEmptyException.class)
                .hasMessageContaining(String.format("Database %s is not empty.", db1));

        // then drop the table, should success
        adminGateway.dropTable(newDropTableRequest(db1, tb1, false)).get();

        // check the schema is deleted, should throw schema not existed exception
        assertThatThrownBy(() -> gateway.getTableSchema(getSchemaRequest).get())
                .cause()
                .isInstanceOf(SchemaNotExistException.class)
                .hasMessageContaining(
                        String.format(
                                "Schema for table %s with schema id %s does not exist.",
                                tablePath, response.getSchemaId()));
    }

    @ParameterizedTest
    @EnumSource(AutoPartitionTimeUnit.class)
    void testPartitionedTableManagement(AutoPartitionTimeUnit timeUnit) throws Exception {
        AdminGateway adminGateway = getAdminGateway();
        String db1 = "db1";
        String tb1 = "tb1_" + timeUnit.name();
        TablePath tablePath = TablePath.of(db1, tb1);
        // first create a database
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();

        Instant now = Instant.now();
        // then create a partitioned table
        Map<String, String> options = new HashMap<>();
        options.put(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "true");
        options.put(ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT.key(), timeUnit.name());
        options.put(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.key(), "1");
        TableDescriptor tableDescriptor = newPartitionedTable().withProperties(options);
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();

        // wait until partition is created
        Map<String, PartitionRegistration> partitions =
                waitValue(
                        () -> {
                            Map<String, PartitionRegistration> gotPartitions =
                                    zkClient.getPartitionRegistrations(tablePath);
                            if (!gotPartitions.isEmpty()) {
                                return Optional.of(gotPartitions);
                            } else {
                                return Optional.empty();
                            }
                        },
                        Duration.ofMinutes(1),
                        "partition is not created");
        // check the created partitions
        List<String> expectAddedPartitions =
                getExpectAddedPartitions(Collections.singletonList("dt"), now, timeUnit, 1);
        assertThat(partitions).containsOnlyKeys(expectAddedPartitions);

        // let's drop the table
        adminGateway.dropTable(newDropTableRequest(db1, tb1, false)).get();
        assertThat(zkClient.getPartitions(tablePath)).isEmpty();

        // create a non-auto-partitioned table
        adminGateway
                .createTable(
                        newCreateTableRequest(
                                tablePath,
                                newPartitionedTable().withProperties(new HashMap<>()),
                                false))
                .get();

        // verify the partition assignment is deleted
        for (PartitionRegistration partition : partitions.values()) {
            retry(
                    Duration.ofMinutes(1),
                    () ->
                            assertThat(zkClient.getPartitionAssignment(partition.getPartitionId()))
                                    .isEmpty());
        }

        // make sure the auto partition manager won't create partitions for the new table
        assertThat(zkClient.getPartitions(tablePath)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMetadata(boolean isCoordinatorServer) throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(isCoordinatorServer);
        AdminGateway adminGateway = getAdminGateway();

        String db1 = "db1";
        String tb1 = tableNames.tableName("tb1");
        TablePath tablePath = TablePath.of(db1, tb1);
        // first create a database
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();
        TableDescriptor tableDescriptor = newPkTable();
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();
        GetTableInfoResponse response =
                gateway.getTableInfo(newGetTableInfoRequest(tablePath)).get();
        long tableId = response.getTableId();

        // retry until all replica ready.
        int expectBucketCount = tableDescriptor.getTableDistribution().get().getBucketCount().get();
        for (int i = 0; i < expectBucketCount; i++) {
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(new TableBucket(tableId, i));
        }

        // retry to check metadata.
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
        MetadataResponse metadataResponse =
                gateway.metadata(newMetadataRequest(Collections.singletonList(tablePath))).get();
        // should be no tablet server as we only create tablet service.
        assertThat(metadataResponse.getTabletServersCount()).isEqualTo(3);

        assertThat(metadataResponse.getTableMetadatasCount()).isEqualTo(1);
        PbTableMetadata tableMetadata = metadataResponse.getTableMetadataAt(0);
        assertThat(toTablePath(tableMetadata.getTablePath())).isEqualTo(tablePath);

        Map<String, String> properties = new HashMap<>(tableDescriptor.getProperties());
        properties.put(
                ConfigOptions.TABLE_KV_FORMAT_VERSION.key(),
                String.valueOf(CURRENT_KV_FORMAT_VERSION));
        properties.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.PLAIN.version()));
        tableDescriptor = tableDescriptor.withProperties(properties);

        assertThat(TableDescriptor.fromJsonBytes(tableMetadata.getTableJson()))
                .isEqualTo(tableDescriptor.withReplicationFactor(1));

        // now, check the table buckets metadata
        assertThat(tableMetadata.getBucketMetadatasCount()).isEqualTo(expectBucketCount);

        List<ServerInfo> tabletServerInfos = FLUSS_CLUSTER_EXTENSION.getTabletServerInfos();
        ServerInfo coordinatorServerInfo = FLUSS_CLUSTER_EXTENSION.getCoordinatorServerInfo();

        checkBucketMetadata(expectBucketCount, tableMetadata.getBucketMetadatasList());

        // now, assuming we send update metadata request to the server,
        // we should get the same response
        if (!isCoordinatorServer) {
            ((TabletServerGateway) gateway)
                    .updateMetadata(
                            makeUpdateMetadataRequest(
                                    coordinatorServerInfo,
                                    null,
                                    new HashSet<>(tabletServerInfos),
                                    Collections.emptyList(),
                                    Collections.emptyList()))
                    .get();
        }

        // test lookup metadata from internal view

        metadataResponse =
                gateway.metadata(newMetadataRequest(Collections.singletonList(tablePath))).get();
        // check coordinator server
        assertThat(toServerNode(metadataResponse.getCoordinatorServer(), ServerType.COORDINATOR))
                .isEqualTo(coordinatorServerInfo.node(DEFAULT_LISTENER_NAME));
        assertThat(metadataResponse.getTabletServersCount()).isEqualTo(3);
        List<ServerNode> tsNodes =
                metadataResponse.getTabletServersList().stream()
                        .map(n -> toServerNode(n, ServerType.TABLET_SERVER))
                        .collect(Collectors.toList());
        assertThat(tsNodes)
                .containsExactlyInAnyOrderElementsOf(
                        FLUSS_CLUSTER_EXTENSION.getTabletServerNodes());

        // test lookup metadata from client view with another client(because same uid will reuse
        // same connection)
        Configuration configuration = new Configuration();
        try (RpcClient rpcClient =
                RpcClient.create(
                        configuration,
                        new ClientMetricGroup(
                                MetricRegistry.create(configuration, null),
                                "fluss-cluster-extension"))) {
            ServerNode serverNode =
                    FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode(CLIENT_LISTENER);
            AdminGateway adminGatewayForClient =
                    GatewayClientProxy.createGatewayProxy(
                            () -> serverNode, rpcClient, CoordinatorGateway.class);
            metadataResponse =
                    adminGatewayForClient
                            .metadata(newMetadataRequest(Collections.singletonList(tablePath)))
                            .get();
            // check coordinator server
            assertThat(
                            toServerNode(
                                    metadataResponse.getCoordinatorServer(),
                                    ServerType.COORDINATOR))
                    .isEqualTo(coordinatorServerInfo.node(CLIENT_LISTENER));
            assertThat(metadataResponse.getTabletServersCount()).isEqualTo(3);
            tsNodes =
                    metadataResponse.getTabletServersList().stream()
                            .map(n -> toServerNode(n, ServerType.TABLET_SERVER))
                            .collect(Collectors.toList());
            assertThat(tsNodes)
                    .containsExactlyInAnyOrderElementsOf(
                            FLUSS_CLUSTER_EXTENSION.getTabletServerNodes(CLIENT_LISTENER));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMetadataWithPartition(boolean isCoordinatorServer) throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(isCoordinatorServer);
        AdminGateway adminGateway = getAdminGateway();
        String db1 = "db1_" + (isCoordinatorServer ? "coordinator" : "tablet");
        String tb1 = tableNames.tableName("tb1");
        // create a partitioned table, and request a not exist partition, should throw partition not
        // exist exception
        TablePath tablePath = TablePath.of(db1, tb1);
        TableDescriptor tableDescriptor = newPartitionedTable();
        // first create a database
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();

        long tableId =
                adminGateway.getTableInfo(newGetTableInfoRequest(tablePath)).get().getTableId();
        int expectBucketCount = tableDescriptor.getTableDistribution().get().getBucketCount().get();

        Map<String, Long> partitionById =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(tablePath, 1);

        for (long partitionId : partitionById.values()) {
            for (int i = 0; i < expectBucketCount; i++) {
                FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(
                        new TableBucket(tableId, partitionId, i));
            }
        }

        MetadataRequest metadataRequest = new MetadataRequest();
        for (String partition : partitionById.keySet()) {
            metadataRequest
                    .addPartitionsPath()
                    .setDatabaseName(db1)
                    .setTableName(tb1)
                    .setPartitionName(partition);
        }
        MetadataResponse metadataResponse = gateway.metadata(metadataRequest).get();

        List<PbPartitionMetadata> partitionMetadata = metadataResponse.getPartitionMetadatasList();
        assertThat(partitionMetadata.size()).isEqualTo(partitionById.size());

        for (PbPartitionMetadata partition : partitionMetadata) {
            assertThat(partition.getPartitionName()).isIn(partitionById.keySet());
            assertThat(partition.getPartitionId())
                    .isEqualTo(partitionById.get(partition.getPartitionName()));
            assertThat(partition.getTableId()).isEqualTo(tableId);
            checkBucketMetadata(expectBucketCount, partition.getBucketMetadatasList());
        }

        assertThatThrownBy(
                        () -> {
                            MetadataRequest partitionMetadataRequest = new MetadataRequest();
                            partitionMetadataRequest
                                    .addPartitionsPath()
                                    .setDatabaseName(db1)
                                    .setTableName("partitioned_tb")
                                    .setPartitionName("not_exist_partition");
                            gateway.metadata(partitionMetadataRequest).get();
                        })
                .cause()
                .isInstanceOf(PartitionNotExistException.class)
                .hasMessage(
                        String.format(
                                "Table partition '%s.partitioned_tb(p=not_exist_partition)' does not exist.",
                                db1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMetadataCompatibility(boolean isCoordinatorServer) throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(isCoordinatorServer);

        List<ServerInfo> tabletServerInfos = FLUSS_CLUSTER_EXTENSION.getTabletServerInfos();
        ServerInfo coordinatorServerInfo = FLUSS_CLUSTER_EXTENSION.getCoordinatorServerInfo();

        // now, assuming we send update metadata request to the server,
        // we should get the same response
        if (!isCoordinatorServer) {
            ((TabletServerGateway) gateway)
                    .updateMetadata(
                            makeLegacyUpdateMetadataRequest(
                                    Optional.of(coordinatorServerInfo),
                                    FLUSS_CLUSTER_EXTENSION
                                            .getCoordinatorServer()
                                            .getCoordinatorEventProcessor()
                                            .getCoordinatorEpoch(),
                                    new HashSet<>(tabletServerInfos)))
                    .get();
        }

        // test lookup metadata
        AdminGateway adminGatewayForClient = getAdminGateway();
        MetadataResponse metadataResponse =
                adminGatewayForClient.metadata(newMetadataRequest(Collections.emptyList())).get();
        // check coordinator server
        assertThat(toServerNode(metadataResponse.getCoordinatorServer(), ServerType.COORDINATOR))
                .isEqualTo(coordinatorServerInfo.node(DEFAULT_LISTENER_NAME));
        assertThat(metadataResponse.getTabletServersCount()).isEqualTo(3);
        List<ServerNode> tsNodes =
                metadataResponse.getTabletServersList().stream()
                        .map(n -> toServerNode(n, ServerType.TABLET_SERVER))
                        .collect(Collectors.toList());
        assertThat(tsNodes)
                .containsExactlyInAnyOrderElementsOf(
                        FLUSS_CLUSTER_EXTENSION.getTabletServerNodes());
    }

    @Test
    void testCreatePersistsServerOwnedKvValueLayouts() throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(true);
        AdminGateway adminGateway = getAdminGateway();

        String databaseName = "db_value_layout";
        TablePath plainTablePath = tableNames.tablePath(databaseName, "plain_pk");
        TablePath ttlTablePath = tableNames.tablePath(databaseName, "ttl_pk");
        TablePath logTablePath = tableNames.tablePath(databaseName, "log_table");
        adminGateway.createDatabase(newCreateDatabaseRequest(databaseName, false)).get();

        adminGateway.createTable(newCreateTableRequest(plainTablePath, newPkTable(), false)).get();
        TableDescriptor ttlDescriptor =
                newPkTable()
                        .withProperties(
                                Collections.singletonMap(ConfigOptions.TABLE_KV_TTL.key(), "1 h"));
        adminGateway.createTable(newCreateTableRequest(ttlTablePath, ttlDescriptor, false)).get();
        adminGateway.createTable(newCreateTableRequest(logTablePath, newLogTable(), false)).get();

        TableDescriptor plainTable =
                TableDescriptor.fromJsonBytes(
                        gateway.getTableInfo(newGetTableInfoRequest(plainTablePath))
                                .get()
                                .getTableJson());
        TableDescriptor ttlTable =
                TableDescriptor.fromJsonBytes(
                        gateway.getTableInfo(newGetTableInfoRequest(ttlTablePath))
                                .get()
                                .getTableJson());
        TableDescriptor logTable =
                TableDescriptor.fromJsonBytes(
                        gateway.getTableInfo(newGetTableInfoRequest(logTablePath))
                                .get()
                                .getTableJson());

        assertThat(plainTable.getProperties())
                .containsEntry(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.PLAIN.version()));
        assertThat(ttlTable.getProperties())
                .containsEntry(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.TAGGED.version()));
        assertThat(logTable.getProperties())
                .doesNotContainKey(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key());
    }

    @Test
    void testCreateOverridesClientSuppliedValueLayoutVersion() throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(true);
        AdminGateway adminGateway = getAdminGateway();

        String db1 = "db_event_time_row_ttl";
        String tb1 = "tb_event_time_row_ttl";
        TablePath tablePath = TablePath.of(db1, tb1);
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();

        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("event_time", DataTypes.BIGINT())
                        .column("name", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        properties.put(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key(), "event_time");
        properties.put(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(), "1");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(3, "id")
                        .properties(properties)
                        .build();
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();

        GetTableInfoResponse response =
                gateway.getTableInfo(newGetTableInfoRequest(tablePath)).get();
        TableDescriptor gottenTable = TableDescriptor.fromJsonBytes(response.getTableJson());

        assertThat(gottenTable.getProperties())
                .containsEntry(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.TAGGED.version()));

        String layoutVersion =
                gottenTable.getProperties().get(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key());
        adminGateway
                .alterTable(
                        newAlterTableRequest(
                                tablePath,
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_KV_STANDBY_REPLICA_ENABLED.key(),
                                        "false"),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                false))
                .get();

        TableDescriptor alteredTable =
                TableDescriptor.fromJsonBytes(
                        gateway.getTableInfo(newGetTableInfoRequest(tablePath))
                                .get()
                                .getTableJson());
        assertThat(alteredTable.getProperties())
                .containsEntry(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(), layoutVersion);
    }

    @Test
    void testSchemaEvolution() throws Exception {
        AdminReadOnlyGateway gateway = getAdminOnlyGateway(true);
        AdminGateway adminGateway = getAdminGateway();

        // create database and table
        String db1 = "db1";
        String tb1 = tableNames.tableName("tb1");
        TablePath tablePath = TablePath.of(db1, tb1);
        adminGateway.createDatabase(newCreateDatabaseRequest(db1, false)).get();
        TableDescriptor tableDescriptor = newPkTable();
        adminGateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();

        // add column
        adminGateway
                .alterTable(
                        newAlterTableRequest(
                                tablePath,
                                Collections.emptyMap(),
                                Collections.emptyList(),
                                alterTableAddColumns(),
                                false))
                .get();

        // restart coordinatorServer
        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();

        // check metadata response
        MetadataResponse metadataResponse =
                gateway.metadata(newMetadataRequest(Collections.singletonList(tablePath))).get();
        assertThat(metadataResponse.getTableMetadatasCount()).isEqualTo(1);
        PbTableMetadata pbTableMetadata = metadataResponse.getTableMetadataAt(0);
        assertThat(pbTableMetadata.getSchemaId()).isEqualTo(2);
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        pbTableMetadata.getTableId(),
                        pbTableMetadata.getSchemaId(),
                        TableDescriptor.fromJsonBytes(pbTableMetadata.getTableJson()),
                        pbTableMetadata.getRemoteDataDir(),
                        pbTableMetadata.getCreatedTime(),
                        pbTableMetadata.getModifiedTime());
        List<Schema.Column> columns = tableInfo.getSchema().getColumns();
        assertThat(columns.size()).isEqualTo(4);
        assertThat(tableInfo.getSchema().getColumnIds()).containsExactly(0, 1, 2, 5);
        // check nested row's field_id.
        assertThat(columns.get(2).getName()).isEqualTo("new_nested_column");
        assertThat(
                        DataTypeChecks.equalsWithFieldId(
                                columns.get(2).getDataType(),
                                new RowType(
                                        true,
                                        Arrays.asList(
                                                DataTypes.FIELD("f0", DataTypes.STRING(), 3),
                                                DataTypes.FIELD("f1", DataTypes.INT(), 4)))))
                .isTrue();
    }

    private void checkBucketMetadata(int expectBucketCount, List<PbBucketMetadata> bucketMetadata) {
        Set<Integer> liveServers =
                FLUSS_CLUSTER_EXTENSION.getTabletServerNodes().stream()
                        .map(ServerNode::id)
                        .collect(Collectors.toSet());
        for (int i = 0; i < expectBucketCount; i++) {
            PbBucketMetadata tableBucketMetadata = bucketMetadata.get(i);
            assertThat(tableBucketMetadata.getBucketId()).isEqualTo(i);
            assertThat(tableBucketMetadata.hasLeaderId()).isTrue();

            // assert replicas
            Set<Integer> allReplicas = new HashSet<>();
            for (int replicaIdx = 0;
                    replicaIdx < tableBucketMetadata.getReplicaIdsCount();
                    replicaIdx++) {
                allReplicas.add(tableBucketMetadata.getReplicaIdAt(replicaIdx));
            }
            // assert replica count
            assertThat(allReplicas.size())
                    .isEqualTo(clientConf.getInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR));
            // assert replica is in the live servers
            for (int replica : allReplicas) {
                assertThat(liveServers.contains(replica)).isTrue();
            }
        }
    }

    private AdminReadOnlyGateway getAdminOnlyGateway(boolean isCoordinatorServer) {
        if (isCoordinatorServer) {
            return getAdminGateway();
        } else {
            return FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(0);
        }
    }

    private AdminGateway getAdminGateway() {
        return FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
    }

    public static List<String> getExpectAddedPartitions(
            List<String> partitionKeys,
            Instant addInstant,
            AutoPartitionTimeUnit timeUnit,
            int newPartitions) {
        ZonedDateTime addDateTime = ZonedDateTime.ofInstant(addInstant, ZoneId.systemDefault());
        List<String> partitions = new ArrayList<>();
        for (int i = 0; i < newPartitions; i++) {
            partitions.add(
                    generateAutoPartition(partitionKeys, addDateTime, i, timeUnit)
                            .getPartitionName());
        }
        return partitions;
    }

    private static void checkAssignmentWithReplicaFactor(
            TableAssignment tableAssignment, int expectedReplicaFactor) {
        for (BucketAssignment bucketAssignment : tableAssignment.getBucketAssignments().values()) {
            assertThat(bucketAssignment.getReplicas().size()).isEqualTo(expectedReplicaFactor);
        }
    }

    private static TableDescriptor newTableWithoutSettingDistribution() {
        return TableDescriptor.builder().schema(newPkSchema()).comment("first table").build();
    }

    private static TableDescriptor newPartitionedTable() {
        return newPartitionedTableBuilder(null).build();
    }

    private static FlussClusterExtension historicalPartitionCluster(int maxPartitionNum) {
        Configuration conf = initConf();
        conf.set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        conf.set(ConfigOptions.MAX_PARTITION_NUM, maxPartitionNum);
        return FlussClusterExtension.builder()
                .setNumOfTabletServers(1)
                .setClusterConf(conf)
                .build();
    }

    private static TableDescriptor historicalPartitionTable(boolean historicalPartitionEnabled) {
        return newPartitionedTableBuilder(null)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY, "dt")
                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                .property(
                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED,
                        historicalPartitionEnabled)
                .build();
    }

    private static void createHistoricalPartitionTable(
            AdminGateway gateway, TablePath tablePath, boolean enabled) throws Exception {
        gateway.createTable(
                        newCreateTableRequest(tablePath, historicalPartitionTable(enabled), false))
                .get();
    }

    private static void setHistoricalPartitionEnabled(
            AdminGateway gateway, TablePath tablePath, boolean enabled) throws Exception {
        gateway.alterTable(
                        newAlterTableRequest(
                                tablePath,
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED
                                                .key(),
                                        Boolean.toString(enabled)),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                false))
                .get();
    }

    private static boolean isHistoricalPartitionEnabled(AdminGateway gateway, TablePath tablePath)
            throws Exception {
        TableDescriptor tableDescriptor =
                TableDescriptor.fromJsonBytes(
                        gateway.getTableInfo(newGetTableInfoRequest(tablePath))
                                .get()
                                .getTableJson());
        return Configuration.fromMap(tableDescriptor.getProperties())
                .get(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED);
    }

    private static TableDescriptor.Builder newPartitionedTableBuilder(
            @Nullable Schema.Column extraColumn) {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .withComment("id comment")
                        .column("dt", DataTypes.STRING())
                        .column("a", DataTypes.BIGINT())
                        .column("ts", DataTypes.TIMESTAMP());
        if (extraColumn != null) {
            builder.column(extraColumn.getName(), extraColumn.getDataType());
            builder.primaryKey("id", "dt", extraColumn.getName());
        } else {
            builder.primaryKey("id", "dt");
        }
        return TableDescriptor.builder()
                .schema(builder.build())
                .comment("partitioned table")
                .distributedBy(3)
                .partitionedBy("dt")
                .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "true")
                .property(
                        ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT.key(),
                        AutoPartitionTimeUnit.DAY.name())
                .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE, 1);
    }

    private static TableDescriptor newPkTable() {
        return TableDescriptor.builder()
                .schema(newPkSchema())
                .comment("first table")
                .distributedBy(3, "a")
                .build();
    }

    private static PartitionSpec partitionSpec(String dt) {
        return new PartitionSpec(Collections.singletonMap("dt", dt));
    }

    private static List<PbAddColumn> alterTableAddColumns() {
        List<PbAddColumn> addColumns = new ArrayList<>();
        PbAddColumn newNestedColumn = new PbAddColumn();
        newNestedColumn
                .setColumnName("new_nested_column")
                .setDataTypeJson(
                        JsonSerdeUtils.writeValueAsBytes(
                                DataTypes.ROW(DataTypes.STRING(), DataTypes.INT()),
                                DataTypeJsonSerde.INSTANCE))
                .setComment("new_nested_column")
                .setColumnPositionType(0);
        addColumns.add(newNestedColumn);

        PbAddColumn newColumn = new PbAddColumn();
        newColumn
                .setColumnName("new_column")
                .setDataTypeJson(
                        JsonSerdeUtils.writeValueAsBytes(
                                DataTypes.STRING(), DataTypeJsonSerde.INSTANCE))
                .setComment("new_column")
                .setColumnPositionType(0);
        addColumns.add(newColumn);

        return addColumns;
    }

    private static Schema newPkSchema() {
        return Schema.newBuilder()
                .column("a", DataTypes.INT())
                .withComment("a comment")
                .column("b", DataTypes.STRING())
                .primaryKey("a")
                .build();
    }

    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private UpdateMetadataRequest makeLegacyUpdateMetadataRequest(
            Optional<ServerInfo> coordinatorServer,
            int coordinatorEpoch,
            Set<ServerInfo> aliveTableServers) {
        UpdateMetadataRequest updateMetadataRequest = new UpdateMetadataRequest();
        Set<PbServerNode> aliveTableServerNodes = new HashSet<>();
        for (ServerInfo serverInfo : aliveTableServers) {
            // Legacy only support one endpoint
            Endpoint endpoint = serverInfo.endpoints().get(0);
            PbServerNode pbServerNode =
                    new PbServerNode()
                            .setNodeId(serverInfo.id())
                            .setHost(endpoint.getHost())
                            .setPort(endpoint.getPort());
            if (serverInfo.rack() != null) {
                pbServerNode.setRack(serverInfo.rack());
            }
            aliveTableServerNodes.add(pbServerNode);
        }
        updateMetadataRequest.addAllTabletServers(aliveTableServerNodes);
        // Legacy only support one endpoint
        coordinatorServer.map(
                node -> {
                    Endpoint endpoint = node.endpoints().get(0);
                    updateMetadataRequest
                            .setCoordinatorEpoch(coordinatorEpoch)
                            .setCoordinatorServer()
                            .setNodeId(node.id())
                            .setHost(endpoint.getHost())
                            .setPort(endpoint.getPort());
                    return null;
                });
        return updateMetadataRequest;
    }

    // Test methods for table creation restrictions

    @Test
    void testKvLeaderReplicaCapacityRestriction() throws Exception {
        Configuration conf = initConf();
        conf.set(ConfigOptions.KV_LEADER_REPLICA_MEMORY_RESERVED, new MemorySize(1));
        conf.set(ConfigOptions.TABLET_SERVER_ADVERTISED_RESOURCE_MEMORY_SIZE, new MemorySize(3));
        FlussClusterExtension limitedCluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(1)
                        .setClusterConf(conf)
                        .build();

        try {
            limitedCluster.start();

            AdminGateway gateway = limitedCluster.newCoordinatorClient();
            TablePath firstTablePath = TablePath.of("fluss", "kv_capacity_first");
            TablePath secondTablePath = TablePath.of("fluss", "kv_capacity_second");
            gateway.createTable(newCreateTableRequest(firstTablePath, newPkTable(), false)).get();
            waitForKvLeaderReplicaCount(limitedCluster, 3);

            assertThatThrownBy(
                            () ->
                                    gateway.createTable(
                                                    newCreateTableRequest(
                                                            secondTablePath,
                                                            newPkTable().withBucketCount(1),
                                                            false))
                                            .get())
                    .cause()
                    .isInstanceOf(InsufficientKvLeaderReplicaCapacityException.class)
                    .hasMessageContaining("observedKvLeaderReplicaCount=3")
                    .hasMessageContaining("requestedKvLeaderReplicaCount=1")
                    .hasMessageContaining("kvLeaderReplicaCapacity=3");

            gateway.dropTable(newDropTableRequest("fluss", "kv_capacity_first", false)).get();
            waitForKvLeaderReplicaCount(limitedCluster, 0);
            gateway.createTable(
                            newCreateTableRequest(
                                    secondTablePath, newPkTable().withBucketCount(1), false))
                    .get();

            assertThat(gateway.tableExists(newTableExistsRequest(secondTablePath)).get().isExists())
                    .isTrue();
        } finally {
            limitedCluster.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"unset", "FULL", "WAL"})
    void testIndexedTableChangelogImage(String image) throws Exception {
        TablePath path = TablePath.of("fluss", "indexed_changelog_" + image);
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .index("idx_b", "b")
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder().schema(schema).distributedBy(1, "a");
        if (!"unset".equals(image)) {
            builder.property(ConfigOptions.TABLE_CHANGELOG_IMAGE.key(), image);
        }
        CreateTableRequest request = newCreateTableRequest(path, builder.build(), false);
        AdminGateway gateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        try {
            if ("WAL".equals(image)) {
                assertThatThrownBy(() -> gateway.createTable(request).get())
                        .cause()
                        .isInstanceOf(InvalidTableException.class)
                        .hasMessageContaining("Tables with secondary indexes require")
                        .hasMessageContaining(ConfigOptions.TABLE_CHANGELOG_IMAGE.key());
            } else {
                gateway.createTable(request).get();
                TableDescriptor descriptor =
                        TableDescriptor.fromJsonBytes(
                                gateway.getTableInfo(newGetTableInfoRequest(path))
                                        .get()
                                        .getTableJson());
                assertThat(
                                Configuration.fromMap(descriptor.getProperties())
                                        .get(ConfigOptions.TABLE_CHANGELOG_IMAGE))
                        .isEqualTo(ChangelogImage.FULL);
            }
        } finally {
            gateway.dropTable(newDropTableRequest("fluss", path.getTableName(), true)).get();
        }
    }

    @Test
    void testIndexBucketsIncludedInKvLeaderReplicaCapacity() throws Exception {
        Configuration conf = initConf();
        conf.set(ConfigOptions.KV_LEADER_REPLICA_MEMORY_RESERVED, new MemorySize(1));
        conf.set(ConfigOptions.TABLET_SERVER_ADVERTISED_RESOURCE_MEMORY_SIZE, new MemorySize(3));
        FlussClusterExtension limitedCluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(1)
                        .setClusterConf(conf)
                        .build();

        try {
            limitedCluster.start();

            AdminGateway gateway = limitedCluster.newCoordinatorClient();
            TablePath mainPath = TablePath.of("fluss", "index_capacity");
            TablePath indexPath =
                    TablePath.of(
                            "fluss",
                            IndexTableUtils.indexTableName(mainPath.getTableName(), "idx_b"));
            Schema schema =
                    Schema.newBuilder()
                            .column("a", DataTypes.INT())
                            .column("b", DataTypes.STRING())
                            .primaryKey("a")
                            .index("idx_b", "b")
                            .build();
            TableDescriptor descriptor =
                    TableDescriptor.builder().schema(schema).distributedBy(3, "a").build();

            assertThatThrownBy(
                            () ->
                                    gateway.createTable(
                                                    newCreateTableRequest(
                                                            mainPath, descriptor, false))
                                            .get())
                    .cause()
                    .isInstanceOf(InsufficientKvLeaderReplicaCapacityException.class)
                    .hasMessageContaining("requestedKvLeaderReplicaCount=6")
                    .hasMessageContaining("kvLeaderReplicaCapacity=3");

            assertThat(gateway.tableExists(newTableExistsRequest(mainPath)).get().isExists())
                    .isFalse();
            assertThat(gateway.tableExists(newTableExistsRequest(indexPath)).get().isExists())
                    .isFalse();
        } finally {
            limitedCluster.close();
        }
    }

    @Test
    void testKvLeaderReplicaCapacityRestrictionForPartitionedTable() throws Exception {
        Configuration conf = initConf();
        conf.set(ConfigOptions.KV_LEADER_REPLICA_MEMORY_RESERVED, new MemorySize(1));
        conf.set(ConfigOptions.TABLET_SERVER_ADVERTISED_RESOURCE_MEMORY_SIZE, new MemorySize(3));
        FlussClusterExtension limitedCluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(1)
                        .setClusterConf(conf)
                        .build();

        try {
            limitedCluster.start();

            AdminGateway gateway = limitedCluster.newCoordinatorClient();
            TablePath tablePath = TablePath.of("fluss", "partitioned_kv_capacity");
            TableDescriptor tableDescriptor =
                    newPartitionedTableBuilder(null)
                            .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "false")
                            .build();
            gateway.createTable(newCreateTableRequest(tablePath, tableDescriptor, false)).get();

            PartitionSpec firstPartition = partitionSpec("20260707");
            PartitionSpec secondPartition = partitionSpec("20260708");
            createPartition(limitedCluster, tablePath, firstPartition, false);
            waitForKvLeaderReplicaCount(limitedCluster, 3);

            assertThatThrownBy(
                            () ->
                                    createPartition(
                                            limitedCluster, tablePath, secondPartition, false))
                    .cause()
                    .isInstanceOf(InsufficientKvLeaderReplicaCapacityException.class)
                    .hasMessageContaining("observedKvLeaderReplicaCount=3")
                    .hasMessageContaining("requestedKvLeaderReplicaCount=3")
                    .hasMessageContaining("kvLeaderReplicaCapacity=3");

            gateway.dropPartition(newDropPartitionRequest(tablePath, firstPartition, false)).get();
            waitForKvLeaderReplicaCount(limitedCluster, 0);
            createPartition(limitedCluster, tablePath, secondPartition, false);

            assertThat(limitedCluster.getZooKeeperClient().getPartition(tablePath, "20260708"))
                    .isPresent();
        } finally {
            limitedCluster.close();
        }
    }

    @Test
    void testHistoricalPartitionRejectsSecondaryIndexes() throws Exception {
        FlussClusterExtension cluster =
                historicalPartitionCluster(ConfigOptions.MAX_PARTITION_NUM.defaultValue());
        try {
            cluster.start();
            AdminGateway gateway = cluster.newCoordinatorClient();
            TablePath tablePath = TablePath.of("fluss", "historical_secondary_indexes");
            TableDescriptor baseDescriptor = historicalPartitionTable(false);
            TableDescriptor indexedDescriptor =
                    TableDescriptor.builder(baseDescriptor)
                            .schema(
                                    Schema.newBuilder()
                                            .fromSchema(baseDescriptor.getSchema())
                                            .index("idx_a", "a")
                                            .build())
                            .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                            .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.FULL)
                            .build();
            TableDescriptor historicalIndexedDescriptor =
                    TableDescriptor.builder(indexedDescriptor)
                            .property(
                                    ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                            .build();

            assertThatThrownBy(
                            () ->
                                    gateway.createTable(
                                                    newCreateTableRequest(
                                                            tablePath,
                                                            historicalIndexedDescriptor,
                                                            false))
                                            .get())
                    .cause()
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining(
                            "Secondary indexes with historical partition access are not supported yet");

            gateway.createTable(newCreateTableRequest(tablePath, indexedDescriptor, false)).get();
            assertThatThrownBy(() -> setHistoricalPartitionEnabled(gateway, tablePath, true))
                    .cause()
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining(
                            "Secondary indexes with historical partition access are not supported yet");
            assertThat(isHistoricalPartitionEnabled(gateway, tablePath)).isFalse();
        } finally {
            cluster.close();
        }
    }

    @Test
    void testHistoricalPartitionLifecycleFailures() throws Exception {
        FlussClusterExtension creationFailureCluster = historicalPartitionCluster(0);

        try {
            creationFailureCluster.start();
            AdminGateway gateway = creationFailureCluster.newCoordinatorClient();

            // Case 1: CREATE reports that table metadata remains after partition creation fails.
            TablePath createTablePath = TablePath.of("fluss", "historical_partition_partial_state");
            assertThatThrownBy(() -> createHistoricalPartitionTable(gateway, createTablePath, true))
                    .cause()
                    .hasMessageContaining(
                            "failed after the table metadata was persisted: the required "
                                    + "historical system partition '__historical__' could not be "
                                    + "created");
            assertThat(gateway.tableExists(newTableExistsRequest(createTablePath)).get().isExists())
                    .isTrue();

            // Case 2: ALTER enable keeps the option disabled when partition creation fails.
            TablePath alterTablePath = TablePath.of("fluss", "historical_partition_enable_retry");
            createHistoricalPartitionTable(gateway, alterTablePath, false);
            assertThatThrownBy(() -> setHistoricalPartitionEnabled(gateway, alterTablePath, true))
                    .cause()
                    .hasMessageContaining(
                            "option was not changed and "
                                    + "'table.datalake.historical-partition.enabled' remains "
                                    + "'false'");
            assertThat(isHistoricalPartitionEnabled(gateway, alterTablePath)).isFalse();
        } finally {
            creationFailureCluster.close();
        }

        FlussClusterExtension deletionFailureCluster =
                historicalPartitionCluster(ConfigOptions.MAX_PARTITION_NUM.defaultValue());

        try {
            deletionFailureCluster.start();
            AdminGateway gateway = deletionFailureCluster.newCoordinatorClient();
            TablePath tablePath = TablePath.of("fluss", "historical_partition_drop_failure");
            createHistoricalPartitionTable(gateway, tablePath, true);

            ZooKeeperClient zooKeeperClient = deletionFailureCluster.getZooKeeperClient();
            // Case 3: ALTER disable reports the orphan after partition deletion fails.
            zooKeeperClient
                    .getCuratorClient()
                    .setACL()
                    .withACL(ZooDefs.Ids.READ_ACL_UNSAFE)
                    .forPath(PartitionsZNode.path(tablePath));
            assertThatThrownBy(() -> setHistoricalPartitionEnabled(gateway, tablePath, false))
                    .cause()
                    .hasMessageContaining(
                            "failed to delete the system partition '__historical__'. "
                                    + "The orphan partition still consumes KV capacity");
            assertThat(isHistoricalPartitionEnabled(gateway, tablePath)).isFalse();
            assertThat(zooKeeperClient.getPartition(tablePath, HISTORICAL_PARTITION_VALUE))
                    .isPresent();
        } finally {
            deletionFailureCluster.close();
        }
    }

    @Test
    void testKvLeaderReplicaCapacityRecomputedOnTabletServerReRegistration() throws Exception {
        Configuration conf = initConf();
        conf.set(ConfigOptions.KV_LEADER_REPLICA_MEMORY_RESERVED, new MemorySize(1));
        conf.set(ConfigOptions.TABLET_SERVER_ADVERTISED_RESOURCE_MEMORY_SIZE, new MemorySize(3));
        FlussClusterExtension cluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(3)
                        .setClusterConf(conf)
                        .build();

        try {
            cluster.start();

            AdminGateway gateway = cluster.newCoordinatorClient();
            // 3 live tablet servers, each advertising 3 bytes with 1 byte reserved -> capacity 9.
            waitForKvLeaderReplicaCapacity(cluster, 9);

            TablePath tablePath = TablePath.of("fluss", "kv_capacity_reregister");
            gateway.createTable(newCreateTableRequest(tablePath, newPkTable(), false)).get();
            // newPkTable() has 3 buckets -> 3 observed KV leader replicas.
            waitForKvLeaderReplicaCount(cluster, 3);

            // Bring one tablet server down: capacity shrinks to reflect the live servers, while the
            // observed KV leader count is unaffected by tablet server churn (leaders may migrate,
            // but the number of KV buckets tracked by the coordinator stays the same).
            cluster.stopTabletServer(1);
            waitForKvLeaderReplicaCapacity(cluster, 6);
            waitForKvLeaderReplicaCount(cluster, 3);

            // Re-register the tablet server: capacity is recomputed from the live servers again and
            // the observed KV leader count remains stable.
            cluster.startTabletServer(1);
            waitForKvLeaderReplicaCapacity(cluster, 9);
            waitForKvLeaderReplicaCount(cluster, 3);
        } finally {
            cluster.close();
        }
    }

    private static void waitForKvLeaderReplicaCount(
            FlussClusterExtension cluster, long expectedCount) {
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThat(
                                        cluster.getCoordinatorServer()
                                                .getReplicaCapacityController()
                                                .getKvLeaderReplicaCount())
                                .isEqualTo(expectedCount));
    }

    private static void waitForKvLeaderReplicaCapacity(
            FlussClusterExtension cluster, long expectedCapacity) {
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThat(
                                        cluster.getCoordinatorServer()
                                                .getReplicaCapacityController()
                                                .getKvLeaderReplicaCapacity())
                                .isEqualTo(expectedCapacity));
    }

    @Test
    void testLogTableCreationRestriction() throws Exception {
        // Test with cluster that disallows log table creation
        FlussClusterExtension kvCluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(3)
                        .setCoordinatorServerListeners(
                                String.format(
                                        "%s://localhost:0, %s://localhost:0",
                                        DEFAULT_LISTENER_NAME, CLIENT_LISTENER))
                        .setTabletServerListeners(
                                String.format(
                                        "%s://localhost:0, %s://localhost:0",
                                        DEFAULT_LISTENER_NAME, CLIENT_LISTENER))
                        .setClusterConf(initLogRestrictedConf())
                        .build();

        try {
            kvCluster.start();

            AdminGateway kvClusterGateway = kvCluster.newCoordinatorClient();

            String tb1 = "log_table";
            TablePath tablePath = TablePath.of("fluss", tb1);

            // Try to create a log table (table without primary key), should fail
            TableDescriptor logTableDescriptor = newLogTable();
            assertThatThrownBy(
                            () ->
                                    kvClusterGateway
                                            .createTable(
                                                    newCreateTableRequest(
                                                            tablePath, logTableDescriptor, false))
                                            .get())
                    .cause()
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("Creation of Log Tables is disallowed in the cluster.");

            // Try to create a kv table (table with primary key), should succeed
            String tb2 = "kv_table";
            TablePath kvTablePath = TablePath.of("fluss", tb2);
            TableDescriptor kvTableDescriptor = newPkTable();
            kvClusterGateway
                    .createTable(newCreateTableRequest(kvTablePath, kvTableDescriptor, false))
                    .get();

            // Verify the kv table was created successfully
            assertThat(
                            kvClusterGateway
                                    .tableExists(newTableExistsRequest(kvTablePath))
                                    .get()
                                    .isExists())
                    .isTrue();
        } finally {
            kvCluster.close();
        }
    }

    @Test
    void testKvTableCreationRestriction() throws Exception {
        // Test with cluster that disallows kv table creation
        FlussClusterExtension logCluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(3)
                        .setCoordinatorServerListeners(
                                String.format(
                                        "%s://localhost:0, %s://localhost:0",
                                        DEFAULT_LISTENER_NAME, CLIENT_LISTENER))
                        .setTabletServerListeners(
                                String.format(
                                        "%s://localhost:0, %s://localhost:0",
                                        DEFAULT_LISTENER_NAME, CLIENT_LISTENER))
                        .setClusterConf(initKvRestrictedConf())
                        .build();

        try {
            logCluster.start();
            AdminGateway logClusterGateway = logCluster.newCoordinatorClient();

            String tb1 = "kv_table";
            TablePath tablePath = TablePath.of("fluss", tb1);

            // Try to create a kv table (table with primary key), should fail
            TableDescriptor kvTableDescriptor = newPkTable();
            assertThatThrownBy(
                            () ->
                                    logClusterGateway
                                            .createTable(
                                                    newCreateTableRequest(
                                                            tablePath, kvTableDescriptor, false))
                                            .get())
                    .cause()
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining(
                            "Creation of Primary Key Tables is disallowed in the cluster.");

            // Try to create a log table (table without primary key), should succeed
            String tb2 = "log_table";
            TablePath logTablePath = TablePath.of("fluss", tb2);
            TableDescriptor logTableDescriptor = newLogTable();
            logClusterGateway
                    .createTable(newCreateTableRequest(logTablePath, logTableDescriptor, false))
                    .get();

            // Verify the log table was created successfully
            assertThat(
                            logClusterGateway
                                    .tableExists(newTableExistsRequest(logTablePath))
                                    .get()
                                    .isExists())
                    .isTrue();
        } finally {
            logCluster.close();
        }
    }

    private static Configuration initLogRestrictedConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.AUTO_PARTITION_CHECK_INTERVAL, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_TABLE_ALLOW_CREATION, false);
        return conf;
    }

    private static Configuration initKvRestrictedConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.AUTO_PARTITION_CHECK_INTERVAL, Duration.ofSeconds(1));
        conf.set(ConfigOptions.KV_TABLE_ALLOW_CREATION, false);
        return conf;
    }

    // Helper methods for creating different table types
    private static TableDescriptor newLogTable() {
        return TableDescriptor.builder()
                .schema(newLogSchema())
                .comment("log table without primary key")
                .distributedBy(3, "a")
                .build();
    }

    private static Schema newLogSchema() {
        return Schema.newBuilder()
                .column("a", DataTypes.INT())
                .withComment("a comment")
                .column("b", DataTypes.STRING())
                .build();
    }
}
