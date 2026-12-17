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

package org.apache.fluss.flink.procedure;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidConsumerGroupIdException;
import org.apache.fluss.exception.NoRebalanceInProgressException;
import org.apache.fluss.exception.SecurityDisabledException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.security.acl.ResourceFilter;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.ServerTags;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.apache.fluss.cluster.rebalance.ServerTag.PERMANENT_OFFLINE;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.flink.utils.FlinkTestBase.writeRows;
import static org.apache.fluss.server.testutils.FlussClusterExtension.BUILTIN_DATABASE;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/** ITCase for Flink Procedure. */
public abstract class FlinkProcedureITCase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(4)
                    .setCoordinatorServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                    .setTabletServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                    .setClusterConf(initConfig())
                    .setRacks(new String[] {"rack-0", "rack-1", "rack-2", "rack-0"})
                    .build();

    static final String CATALOG_NAME = "testcatalog";
    static final String DEFAULT_DB = "defaultdb";
    static Configuration clientConf;
    static String bootstrapServers;
    static Connection conn;
    static Admin admin;

    private final TestTableNames tableNames = new TestTableNames();

    TableEnvironment tEnv;

    @BeforeAll
    protected static void beforeAll() {
        clientConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        bootstrapServers = FLUSS_CLUSTER_EXTENSION.getBootstrapServers();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();
    }

    @BeforeEach
    void before() throws ExecutionException, InterruptedException {
        String bootstrapServers =
                String.join(
                        ",",
                        FLUSS_CLUSTER_EXTENSION
                                .getClientConfig("CLIENT")
                                .get(ConfigOptions.BOOTSTRAP_SERVERS));
        // create table environment
        tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        String catalogDDL =
                String.format(
                        "create catalog %s with ( \n"
                                + "'type' = 'fluss', \n"
                                + "'bootstrap.servers' = '%s', \n"
                                + "'client.security.protocol' = 'sasl', \n"
                                + "'client.security.sasl.mechanism' = 'PLAIN', \n"
                                + "'client.security.sasl.username' = 'root', \n"
                                + "'client.security.sasl.password' = 'password' \n"
                                + ")",
                        CATALOG_NAME, bootstrapServers);
        tEnv.executeSql(catalogDDL).await();
        tEnv.executeSql("use catalog " + CATALOG_NAME);
        tEnv.executeSql("create database " + DEFAULT_DB);
        tEnv.useDatabase(DEFAULT_DB);
    }

    @AfterEach
    void after() {
        tEnv.useDatabase(BUILTIN_DATABASE);
        tEnv.executeSql(String.format("drop database %s cascade", DEFAULT_DB));
    }

    @ParameterizedTest
    @ValueSource(strings = {"'missing'", "'missing', ''", "`table` => 'missing'"})
    @MultiVersionTest
    void testEnableFlussOnLakeTableCallSignatures(String arguments) {
        assumeThat(
                        arguments.contains("=>")
                                && EnvironmentInformation.getVersion().startsWith("1.18"))
                .as("Named procedure arguments require Flink 1.19 or later")
                .isFalse();
        // Resolve the SQL signature before rejecting the missing source table.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "CALL "
                                                + CATALOG_NAME
                                                + ".sys.enable_fluss_on_lake_table("
                                                + arguments
                                                + ")"))
                .hasStackTraceContaining("EnableFlussOnLakeTableProcedure.call");
    }

    /** Registers a single-bucket table with one secondary index per supplied column. */
    public static Schema createIndexedTable(
            FlussClusterExtension cluster, TablePath path, String... columns) throws Exception {
        Schema.Builder builder = Schema.newBuilder().column("id", DataTypes.INT()).primaryKey("id");
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        Map<String, TableAssignment> indexes = new HashMap<>();
        for (String column : columns) {
            String name = "idx_" + column;
            builder.column(column, DataTypes.INT()).index(name, column);
            indexes.put(name, assignment);
        }
        Schema schema = builder.build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .build()
                        .withReplicationFactor(1);
        cluster.getMetadataManager()
                .createTableWithIndexes(
                        path,
                        cluster.getRemoteDataDir(),
                        descriptor,
                        assignment,
                        indexes,
                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                        false);
        cluster.waitUntilTableReady(path);
        return schema;
    }

    @Test
    @MultiVersionTest
    void testDropIndexProcedure() throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "drop_index_table");
        Schema original = createIndexedTable(FLUSS_CLUSTER_EXTENSION, path, "a", "b");
        String call = "CALL testcatalog.sys.drop_index(";
        String positional = call + "'" + path + "', 'idx_a')";
        assertThat(tEnv.executeSql(positional).collect())
                .toIterable()
                .containsExactly(Row.of("success"));
        Schema remaining = admin.getTableInfo(path).get().getSchema();
        assertThat(remaining.getIndexes())
                .extracting(Schema.Index::getIndexName)
                .containsExactly("idx_b");
        assertThat(remaining.getColumns()).isEqualTo(original.getColumns());
        if (!EnvironmentInformation.getVersion().startsWith("1.18")) {
            String named = call + "`table` => '" + path + "', index_name => 'idx_b')";
            assertThat(tEnv.executeSql(named).collect())
                    .toIterable()
                    .containsExactly(Row.of("success"));
            assertThat(admin.getTableInfo(path).get().getSchema().getIndexes()).isEmpty();
        }
        assertThatThrownBy(() -> tEnv.executeSql(positional))
                .hasRootCauseInstanceOf(InvalidAlterTableException.class);
        String missing = call + "'" + path + "_missing', 'idx_a')";
        assertThatThrownBy(() -> tEnv.executeSql(missing))
                .hasRootCauseInstanceOf(TableNotExistException.class);
    }

    @Test
    @MultiVersionTest
    void testShowProcedures() throws Exception {
        try (CloseableIterator<Row> showProceduresIterator =
                tEnv.executeSql("show procedures").collect()) {
            List<String> expectedShowProceduresResult =
                    Arrays.asList(
                            "+I[sys.add_acl]",
                            "+I[sys.drop_acl]",
                            "+I[sys.drop_index]",
                            "+I[sys.get_cluster_configs]",
                            "+I[sys.list_acl]",
                            "+I[sys.set_cluster_configs]",
                            "+I[sys.reset_cluster_configs]",
                            "+I[sys.append_cluster_configs]",
                            "+I[sys.subtract_cluster_configs]",
                            "+I[sys.add_server_tag]",
                            "+I[sys.remove_server_tag]",
                            "+I[sys.add_server_tag_by_rack]",
                            "+I[sys.remove_server_tag_by_rack]",
                            "+I[sys.list_server_tag]",
                            "+I[sys.rebalance]",
                            "+I[sys.cancel_rebalance]",
                            "+I[sys.list_rebalance]",
                            "+I[sys.list_partition_infos]",
                            "+I[sys.drop_kv_snapshot_lease]",
                            "+I[sys.enable_fluss_on_lake_table]");
            // make sure no more results is unread.
            assertResultsIgnoreOrder(showProceduresIterator, expectedShowProceduresResult, true);
        }

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "show procedures from  %s.non_db",
                                                        CATALOG_NAME))
                                        .await())
                .hasMessage(
                        String.format(
                                "Fail to show procedures because the Database `non_db` to show from/in does not exist in Catalog `%s`.",
                                CATALOG_NAME));
    }

    @Test
    void testCallNonExistProcedure() {
        assertThatThrownBy(() -> tEnv.executeSql("CALL `system`.generate_n(4)").collect())
                .rootCause()
                .hasMessageContaining("No match found for function signature generate_n");
    }

    @Test
    void testListPartitionInfos() throws Exception {
        String tableName = tableNames.tableName("partition_infos_table");
        tEnv.executeSql(
                String.format(
                        "create table %s (a int, b varchar) partitioned by (b) "
                                + "with ('connector' = 'fluss', 'bucket.num' = '2')",
                        tableName));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);

        // partitions created before the rescale keep the old bucket count
        writeRows(conn, tablePath, Arrays.asList(row(1, "p1"), row(2, "p2")), true);

        // rescale the table-level bucket count, only affecting newly created partitions
        tEnv.executeSql(String.format("alter table %s set ('bucket.num' = '4')", tableName));

        // partitions created after the rescale use the new bucket count
        writeRows(conn, tablePath, Collections.singletonList(row(3, "p3")), true);

        // fetch the partition ids assigned by the cluster to build the expected rows
        Map<String, Long> partitionIds = new HashMap<>();
        for (PartitionInfo partitionInfo : admin.listPartitionInfos(tablePath).get()) {
            partitionIds.put(partitionInfo.getPartitionName(), partitionInfo.getPartitionId());
        }

        try (CloseableIterator<Row> rows =
                tEnv.executeSql(
                                String.format(
                                        "call %s.sys.list_partition_infos('%s', '%s')",
                                        CATALOG_NAME, DEFAULT_DB, tableName))
                        .collect()) {
            assertCallResult(
                    rows,
                    new String[] {
                        String.format("+I[%d, p1, 2]", partitionIds.get("p1")),
                        String.format("+I[%d, p2, 2]", partitionIds.get("p2")),
                        String.format("+I[%d, p3, 4]", partitionIds.get("p3"))
                    });
        }
    }

    @MultiVersionTest
    @Test
    void testIndexArgument() throws Exception {
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.add_acl( resource => 'CLUSTER', permission => 'ALLOW', principal =>  'User:Alice', operation  =>  'READ', host => '*' )",
                                CATALOG_NAME))
                .await();
        // index argument supports part of index argument(if it is optional)
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.list_acl( resource => 'ANY')", CATALOG_NAME))
                        .collect()) {
            assertCallResult(
                    listProceduresIterator,
                    new String[] {
                        "+I[resource=\"cluster\";permission=\"ALLOW\";principal=\"User:Alice\";operation=\"READ\";host=\"*\"]"
                    });
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testAclProcedureIgnoreCase(boolean upperCase) throws Exception {
        // Only type operation and permission is case-ignored , while principal and resource name
        // must be case-insensitive
        String addAcl =
                String.format(
                        upperCase
                                ? "Call %s.sys.add_acl('CLUSTER', 'ALLOW', 'User:Alice', 'READ', '127.0.0.1' )"
                                : "Call %s.sys.add_acl('cluster', 'allow', 'User:Alice', 'read', '127.0.0.1' )",
                        CATALOG_NAME);
        String listAcl =
                String.format(
                        upperCase
                                ? "Call %s.sys.list_acl('ANY', 'ANY', 'ANY', 'ANY', 'ANY' )"
                                : "Call %s.sys.list_acl('any', 'any', 'any', 'any', 'any' )",
                        CATALOG_NAME);
        String dropAcl =
                String.format(
                        upperCase
                                ? "Call %s.sys.drop_acl('CLUSTER', 'ALLOW', 'User:Alice', 'READ', '127.0.0.1' )"
                                : "Call %s.sys.drop_acl('cluster', 'allow', 'User:Alice', 'read', '127.0.0.1' )",
                        CATALOG_NAME);
        tEnv.executeSql(addAcl).await();
        try (CloseableIterator<Row> listProceduresIterator = tEnv.executeSql(listAcl).collect()) {
            assertCallResult(
                    listProceduresIterator,
                    new String[] {
                        "+I[resource=\"cluster\";permission=\"ALLOW\";principal=\"User:Alice\";operation=\"READ\";host=\"127.0.0.1\"]"
                    });
        }
        tEnv.executeSql(dropAcl).await();
        try (CloseableIterator<Row> listProceduresIterator = tEnv.executeSql(listAcl).collect()) {
            assertCallResult(listProceduresIterator, new String[0]);
        }
    }

    @Test
    void testAclProcedureWithColonsInPrincipalName() throws Exception {
        String principal = "User:spiffe://example.org/fluss";
        String listAcl =
                String.format(
                        "Call %s.sys.list_acl( resource => 'ANY', principal => '%s' )",
                        CATALOG_NAME, principal);
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.add_acl('CLUSTER', 'ALLOW', '%s', 'READ', '*' )",
                                CATALOG_NAME, principal))
                .await();
        try (CloseableIterator<Row> listProceduresIterator = tEnv.executeSql(listAcl).collect()) {
            assertCallResult(
                    listProceduresIterator,
                    new String[] {
                        "+I[resource=\"cluster\";permission=\"ALLOW\";principal=\"User:spiffe://example.org/fluss\";operation=\"READ\";host=\"*\"]"
                    });
        }
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.drop_acl('CLUSTER', 'ALLOW', '%s', 'READ', '*' )",
                                CATALOG_NAME, principal))
                .await();
        try (CloseableIterator<Row> listProceduresIterator = tEnv.executeSql(listAcl).collect()) {
            assertCallResult(listProceduresIterator, new String[0]);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"User:", ":Alice"})
    void testAclProcedureRejectsEmptyPrincipalTypeOrName(String principal) {
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.add_acl('CLUSTER', 'ALLOW', '%s', 'READ', '*' )",
                                                        CATALOG_NAME, principal))
                                        .await())
                .hasMessageContaining("principal must be in format PrincipalType:PrincipalName");
    }

    @Test
    void testNotAllowFilterWhenAddAcl() {
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.add_acl('CLUSTER', 'ALLOW', 'User:Alice', 'READ', 'ANY' )",
                                                        CATALOG_NAME))
                                        .wait())
                .hasMessageContaining(
                        "Wildcard 'ANY' can only be used for filtering, not for adding ACL entries.");
    }

    @ParameterizedTest
    @ValueSource(strings = {"default-consumer", "Default_consumer-1", "group1", "fluss-cluster"})
    void testConsumerGroupAcls(String groupId) throws Exception {
        String sqlResource = "group:" + groupId;
        tEnv.executeSql(
                        String.format(
                                "CALL %s.sys.add_acl('group:%s', 'ALLOW', 'User:group-consumer', 'DESCRIBE', '*')",
                                CATALOG_NAME, groupId))
                .await();
        AclBindingFilter filter =
                new AclBindingFilter(
                        new ResourceFilter(ResourceType.GROUP, groupId),
                        AccessControlEntryFilter.ANY);
        assertThat(admin.listAcls(filter).get())
                .singleElement()
                .satisfies(
                        binding ->
                                assertThat(binding.getResource())
                                        .isEqualTo(Resource.group(groupId)));

        String listAcl = String.format("CALL %s.sys.list_acl('%s')", CATALOG_NAME, sqlResource);
        try (CloseableIterator<Row> rows = tEnv.executeSql(listAcl).collect()) {
            assertCallResult(
                    rows,
                    new String[] {
                        String.format(
                                "+I[resource=\"%s\";permission=\"ALLOW\";principal=\"User:group-consumer\";operation=\"DESCRIBE\";host=\"*\"]",
                                sqlResource)
                    });
        }

        tEnv.executeSql(
                        String.format(
                                "CALL %s.sys.drop_acl('%s', 'ALLOW', 'User:group-consumer', 'DESCRIBE', '*')",
                                CATALOG_NAME, sqlResource))
                .await();
        assertThat(admin.listAcls(filter).get()).isEmpty();
        try (CloseableIterator<Row> rows = tEnv.executeSql(listAcl).collect()) {
            assertCallResult(rows, new String[0]);
        }
    }

    @Test
    void testGroupWildcardAclRevocationLeavesNamedGroupAcls() throws Exception {
        String wildcardResource = "group:*";
        String namedResource = "group:named-group";
        String principal = "User:group-consumer";

        tEnv.executeSql(
                        String.format(
                                "CALL %s.sys.add_acl('%s', 'ALLOW', '%s', 'DESCRIBE', '*')",
                                CATALOG_NAME, wildcardResource, principal))
                .await();
        tEnv.executeSql(
                        String.format(
                                "CALL %s.sys.add_acl('%s', 'ALLOW', '%s', 'DESCRIBE', '*')",
                                CATALOG_NAME, namedResource, principal))
                .await();

        AclBindingFilter wildcardFilter =
                new AclBindingFilter(
                        new ResourceFilter(ResourceType.GROUP, Resource.WILDCARD_RESOURCE),
                        AccessControlEntryFilter.ANY);
        AclBindingFilter namedFilter =
                new AclBindingFilter(
                        new ResourceFilter(ResourceType.GROUP, "named-group"),
                        AccessControlEntryFilter.ANY);
        assertThat(admin.listAcls(wildcardFilter).get()).hasSize(1);
        assertThat(admin.listAcls(namedFilter).get()).hasSize(1);

        tEnv.executeSql(
                        String.format(
                                "CALL %s.sys.drop_acl('%s', 'ALLOW', '%s', 'DESCRIBE', '*')",
                                CATALOG_NAME, wildcardResource, principal))
                .await();

        assertThat(admin.listAcls(wildcardFilter).get()).isEmpty();
        assertThat(admin.listAcls(namedFilter).get()).hasSize(1);

        tEnv.executeSql(
                        String.format(
                                "CALL %s.sys.drop_acl('%s', 'ALLOW', '%s', 'DESCRIBE', '*')",
                                CATALOG_NAME, namedResource, principal))
                .await();
        assertThat(admin.listAcls(namedFilter).get()).isEmpty();
    }

    @Test
    void testInvalidConsumerGroupAclNames() {
        for (String groupId :
                Arrays.asList(
                        "",
                        "__internal",
                        "default-*",
                        "a*b",
                        "default.consumer",
                        "default/consumer",
                        "default:consumer",
                        "消费组")) {
            for (String procedure : Arrays.asList("add_acl", "drop_acl", "list_acl")) {
                String sql =
                        String.format(
                                "CALL %s.sys.%s('group:%s', 'ALLOW', 'User:group-consumer', 'DESCRIBE', '*')",
                                CATALOG_NAME, procedure, groupId);
                assertThatThrownBy(() -> tEnv.executeSql(sql).await())
                        .rootCause()
                        .isInstanceOf(InvalidConsumerGroupIdException.class);
            }
        }
    }

    @Test
    void testUnsupportedOperation() {
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.list_acl('CLUSTER', 'ALLOW', 'User:Alice', 'UNKNOWN', 'ANY' )",
                                                        CATALOG_NAME))
                                        .wait())
                .hasMessageContaining(
                        "No enum constant org.apache.fluss.security.acl.OperationType.UNKNOWN");
    }

    @Test
    void testUnsupportedPermissionType() {
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.add_acl('CLUSTER', 'UNKNOWN', 'User:Alice', 'ANY', 'ANY' )",
                                                        CATALOG_NAME))
                                        .wait())
                .hasMessageContaining(
                        "No enum constant org.apache.fluss.security.acl.PermissionType.UNKNOWN");
    }

    @Test
    void testDisableAuthorization() throws Exception {
        String catalogName = "disable_acl_catalog";
        FlussClusterExtension flussClusterExtension = FlussClusterExtension.builder().build();
        try {
            flussClusterExtension.start();
            // prepare table
            Configuration clientConfig = flussClusterExtension.getClientConfig();
            clientConfig.set(ConfigOptions.CLIENT_WRITER_RETRIES, 0);
            clientConfig.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
            String catalogDDL =
                    String.format(
                            "create catalog %s with ( \n"
                                    + "'type' = 'fluss', \n"
                                    + "'bootstrap.servers' = '%s' \n"
                                    + ")",
                            catalogName,
                            String.join(
                                    ",",
                                    flussClusterExtension
                                            .getClientConfig()
                                            .get(ConfigOptions.BOOTSTRAP_SERVERS)));
            tEnv.executeSql(catalogDDL).await();
            assertThatThrownBy(
                            () ->
                                    tEnv.executeSql(
                                                    String.format(
                                                            "Call %s.sys.add_acl('CLUSTER', 'ALLOW', 'User:Alice', 'READ', '*' )",
                                                            catalogName))
                                            .await())
                    .rootCause()
                    .isExactlyInstanceOf(SecurityDisabledException.class)
                    .hasMessageContaining("No Authorizer is configured");
        } finally {
            flussClusterExtension.close();
        }
    }

    @Test
    void testGetClusterConfigs() throws Exception {
        // Get specific config
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s')",
                                        CATALOG_NAME,
                                        ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(1);
            Row row = results.get(0);
            assertThat(row.getField(0))
                    .isEqualTo(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key());
            assertThat(row.getField(1)).isEqualTo("100 mb");
            assertThat(row.getField(2)).isNotNull(); // config_source
        }

        // Get multiple config
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s', '%s')",
                                        CATALOG_NAME,
                                        ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key(),
                                        ConfigOptions.DATALAKE_FORMAT.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(2);
            // the first row
            Row row0 = results.get(0);
            assertThat(row0.getField(0))
                    .isEqualTo(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key());
            assertThat(row0.getField(1)).isEqualTo("100 mb");
            assertThat(row0.getField(2)).isNotNull(); // config_source

            // the second row
            Row row1 = results.get(1);
            assertThat(row1.getField(0)).isEqualTo(ConfigOptions.DATALAKE_FORMAT.key());
            assertThat(row1.getField(1)).isEqualTo("paimon");
            assertThat(row1.getField(2)).isNotNull(); // config_source
        }

        // Get all configs
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(String.format("Call %s.sys.get_cluster_configs()", CATALOG_NAME))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).isNotEmpty();
        }

        // Get non-existent config
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('non.existent.config')",
                                        CATALOG_NAME))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(0);
        }

        // reset cluster configs.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.reset_cluster_configs('%s')",
                                CATALOG_NAME,
                                ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()))
                .await();
    }

    @Test
    void testSetClusterConfigs() throws Exception {
        // Test setting a valid config
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.set_cluster_configs('%s', '200MB')",
                                        CATALOG_NAME,
                                        ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(1);
            assertThat(results.get(0).getField(0))
                    .asString()
                    .contains("Successfully set to '200MB'")
                    .contains(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key());
        }

        // Test setting multiple config
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.set_cluster_configs('%s', '300MB', '%s', 'paimon', '%s', '0.12')",
                                        CATALOG_NAME,
                                        ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key(),
                                        ConfigOptions.DATALAKE_FORMAT.key(),
                                        ConfigOptions
                                                .SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO
                                                .key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(3);
            assertThat(results.get(0).getField(0))
                    .asString()
                    .contains("Successfully set to '300MB'")
                    .contains(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key());

            assertThat(results.get(1).getField(0))
                    .asString()
                    .contains("Successfully set to 'paimon'")
                    .contains(ConfigOptions.DATALAKE_FORMAT.key());

            assertThat(results.get(2).getField(0))
                    .asString()
                    .contains("Successfully set to '0.12'")
                    .contains(
                            ConfigOptions.SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO
                                    .key());
        }

        // Verify the config was actually set
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s')",
                                        CATALOG_NAME,
                                        ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(1);
            assertThat(results.get(0).getField(1)).isEqualTo("300MB");
        }

        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s')",
                                        CATALOG_NAME,
                                        ConfigOptions
                                                .SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO
                                                .key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(1);
            assertThat(results.get(0).getField(1)).isEqualTo("0.12");
        }

        // reset cluster configs.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.reset_cluster_configs('%s', '%s', '%s')",
                                CATALOG_NAME,
                                ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key(),
                                ConfigOptions.DATALAKE_FORMAT.key(),
                                ConfigOptions
                                        .SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO
                                        .key()))
                .await();
    }

    @Test
    void testResetClusterConfigs() throws Exception {
        // First set a config
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.set_cluster_configs('%s', 'paimon', '%s', '200MB')",
                                CATALOG_NAME,
                                ConfigOptions.DATALAKE_FORMAT.key(),
                                ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()))
                .await();

        // Delete the config (reset to default)
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.reset_cluster_configs('%s', '%s')",
                                        CATALOG_NAME,
                                        ConfigOptions.DATALAKE_FORMAT.key(),
                                        ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(2);
            assertThat(results.get(0).getField(0))
                    .asString()
                    .contains("Successfully deleted")
                    .contains(ConfigOptions.DATALAKE_FORMAT.key());

            assertThat(results.get(1).getField(0))
                    .asString()
                    .contains("Successfully deleted")
                    .contains(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key());
        }
    }

    @Test
    void testSetClusterConfigsValidation() throws Exception {
        // Try to set an invalid config (not allowed for dynamic change)
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.set_cluster_configs('invalid.config.key', 'value')",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                // TODO: Fix misleading error: non-existent key reported as not allowed.
                .hasMessageContaining(
                        "The config key invalid.config.key is not allowed to be changed dynamically");

        // validation to ensure an even number of arguments are passed
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.set_cluster_configs('%s')",
                                                        CATALOG_NAME,
                                                        ConfigOptions
                                                                .KV_SHARED_RATE_LIMITER_BYTES_PER_SEC
                                                                .key()))
                                        .await())
                .rootCause()
                .hasMessageContaining(
                        "config_pairs must be set in pairs. Please specify a valid configuration pairs");

        // Try to no parameters passed
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.set_cluster_configs()",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                .hasMessageContaining(
                        "config_pairs cannot be null or empty. Please specify a valid configuration pairs");

        // Try to mismatched key-value pairs in the input parameters.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.set_cluster_configs('%s', 'paimon')",
                                                        CATALOG_NAME,
                                                        ConfigOptions
                                                                .KV_SHARED_RATE_LIMITER_BYTES_PER_SEC
                                                                .key()))
                                        .await())
                .rootCause()
                .hasMessageContaining(
                        "Could not parse value 'paimon' for key 'kv.rocksdb.shared-rate-limiter.bytes-per-sec'");
    }

    @Test
    void testResetClusterConfigsValidation() throws Exception {
        // Try to reset an invalid config
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.reset_cluster_configs('invalid.config.key')",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                // TODO: Fix misleading error: non-existent key reported as not allowed.
                .hasMessageContaining(
                        "The config key invalid.config.key is not allowed to be changed dynamically");

        // Try to no parameters passed
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.reset_cluster_configs()",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                .hasMessageContaining(
                        "config_keys cannot be null or empty. Please specify valid configuration keys");
    }

    @Test
    void testListServerTag() throws Exception {
        // 1. Initially, no server tags should exist.
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(String.format("Call %s.sys.list_server_tag()", CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[0]);
        }

        // 2. Add server tags for server 0 and 1.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.add_server_tag('0,1', 'PERMANENT_OFFLINE')",
                                CATALOG_NAME))
                .await();

        // 3. List server tags and verify.
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(String.format("Call %s.sys.list_server_tag()", CATALOG_NAME))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(2);
            List<String> resultStrings =
                    results.stream().map(Row::toString).collect(Collectors.toList());
            assertThat(resultStrings)
                    .containsExactlyInAnyOrder(
                            "+I[0, rack-0, PERMANENT_OFFLINE]", "+I[1, rack-1, PERMANENT_OFFLINE]");
        }

        // 4. Remove server tags and verify empty again.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.remove_server_tag('0,1', 'PERMANENT_OFFLINE')",
                                CATALOG_NAME))
                .await();

        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(String.format("Call %s.sys.list_server_tag()", CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[0]);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testAddAndRemoveServerTag(boolean upperCase) throws Exception {
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        assertThat(zkClient.getServerTags()).isNotPresent();

        String addServerTag =
                String.format(
                        upperCase
                                ? "Call %s.sys.add_server_tag('0', 'PERMANENT_OFFLINE')"
                                : "Call %s.sys.add_server_tag('0', 'permanent_offline')",
                        CATALOG_NAME);
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(addServerTag).collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }
        Optional<ServerTags> serverTags = zkClient.getServerTags();
        assertThat(serverTags).isPresent();
        Map<Integer, ServerTag> tags = serverTags.get().getServerTags();
        assertThat(tags.size()).isEqualTo(1);
        assertThat(tags.get(0)).isEqualTo(PERMANENT_OFFLINE);

        // test add duplicated server tag. no error will be thrown.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(addServerTag).collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }
        serverTags = zkClient.getServerTags();
        assertThat(serverTags).isPresent();
        tags = serverTags.get().getServerTags();
        assertThat(tags.size()).isEqualTo(1);
        assertThat(tags.get(0)).isEqualTo(PERMANENT_OFFLINE);

        // test add multi.
        String addMultiServerTag =
                String.format(
                        upperCase
                                ? "Call %s.sys.add_server_tag('1,2', 'PERMANENT_OFFLINE')"
                                : "Call %s.sys.add_server_tag('1,2', 'permanent_offline')",
                        CATALOG_NAME);
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(addMultiServerTag).collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }
        serverTags = zkClient.getServerTags();
        assertThat(serverTags).isPresent();
        tags = serverTags.get().getServerTags();
        assertThat(tags.keySet()).containsExactlyInAnyOrder(0, 1, 2);

        String removeServerTag =
                String.format(
                        upperCase
                                ? "Call %s.sys.remove_server_tag('0,1,2', 'PERMANENT_OFFLINE')"
                                : "Call %s.sys.remove_server_tag('0,1,2', 'permanent_offline')",
                        CATALOG_NAME);
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(removeServerTag).collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }
        serverTags = zkClient.getServerTags();
        assertThat(serverTags).isNotPresent();

        // test remove non-exist server tag, no error will be thrown.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(removeServerTag).collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }
    }

    @Test
    void testAddAndRemoveServerTagByRack() throws Exception {
        // Cluster racks: server-0 -> rack-0, server-1 -> rack-1,
        //                server-2 -> rack-2, server-3 -> rack-0
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();

        // 1. Add a server tag by a single rack (rack-0: server-0 and server-3).
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.add_server_tag_by_rack('rack-0', 'TEMPORARY_OFFLINE')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }
        assertThat(zkClient.getServerTags()).isPresent();
        assertThat(zkClient.getServerTags().get().getServerTags())
                .containsEntry(0, ServerTag.TEMPORARY_OFFLINE)
                .containsEntry(3, ServerTag.TEMPORARY_OFFLINE)
                .doesNotContainKey(1)
                .doesNotContainKey(2);

        // 2. Remove a server tag by a single rack.
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.remove_server_tag_by_rack('rack-0', 'TEMPORARY_OFFLINE')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }
        assertThat(zkClient.getServerTags()).isNotPresent();

        // 3. Add a server tag by multiple racks (rack-0, rack-1: server-0, server-1,
        // server-3).
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.add_server_tag_by_rack('rack-0,rack-1', 'PERMANENT_OFFLINE')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }
        assertThat(zkClient.getServerTags().get().getServerTags())
                .containsEntry(0, ServerTag.PERMANENT_OFFLINE)
                .containsEntry(1, ServerTag.PERMANENT_OFFLINE)
                .containsEntry(3, ServerTag.PERMANENT_OFFLINE)
                .doesNotContainKey(2);

        // cleanup
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.remove_server_tag_by_rack('rack-0,rack-1', 'PERMANENT_OFFLINE')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }
        assertThat(zkClient.getServerTags()).isNotPresent();

        // 4. A rack with no currently registered TabletServer is a no-op.
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.add_server_tag_by_rack('rack-999', 'PERMANENT_OFFLINE')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }
        assertThat(zkClient.getServerTags()).isNotPresent();

        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.remove_server_tag_by_rack('rack-999', 'PERMANENT_OFFLINE')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }

        // 5. empty racks — IllegalArgumentException with clear message.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.add_server_tag_by_rack('', 'PERMANENT_OFFLINE')",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("racks cannot be null or empty");

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.add_server_tag_by_rack(',', 'PERMANENT_OFFLINE')",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("racks cannot be empty");

        // 6. The serverTag remains case-insensitive even when no rack matches.
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.add_server_tag_by_rack('rack-999', 'permanent_offline')",
                                        CATALOG_NAME))
                        .collect()) {
            assertCallResult(resultIterator, new String[] {"+I[success]"});
        }
        assertThat(zkClient.getServerTags()).isNotPresent();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRebalance(boolean upperCase) throws Exception {
        // add server tag PERMANENT_OFFLINE for server 3, this will avoid to generate bucket
        // assignment on server 3 when create table.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(
                                "Call "
                                        + CATALOG_NAME
                                        + ".sys.add_server_tag('3', 'PERMANENT_OFFLINE')")
                        .collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }

        // first create some unbalance assignment table.
        for (int i = 0; i < 2; i++) {
            String tableName = tableNames.tableName("reblance_test_tab_" + i);
            tEnv.executeSql(
                    String.format(
                            "create table %s (a int, b varchar, c bigint, d int ) "
                                    + "with ('connector' = 'fluss')",
                            tableName));
            long tableId =
                    admin.getTableInfo(TablePath.of(DEFAULT_DB, tableName)).get().getTableId();
            FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        }

        // remove tag after crated table.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(
                                "Call "
                                        + CATALOG_NAME
                                        + ".sys.remove_server_tag('3', 'PERMANENT_OFFLINE')")
                        .collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }

        String rebalance =
                String.format(
                        upperCase
                                ? "Call %s.sys.rebalance('REPLICA_DISTRIBUTION,LEADER_DISTRIBUTION')"
                                : "Call %s.sys.rebalance('replica_distribution,leader_distribution')",
                        CATALOG_NAME);
        try (CloseableIterator<Row> rows = tEnv.executeSql(rebalance).collect()) {
            List<String> actual =
                    CollectionUtil.iteratorToList(rows).stream()
                            .map(Row::toString)
                            .collect(Collectors.toList());
            assertThat(actual.size()).isEqualTo(1);
        }

        // test cancel an un-existed rebalance.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.cancel_rebalance('not-exist-id')",
                                                        CATALOG_NAME))
                                        .await())
                .rootCause()
                .isInstanceOf(NoRebalanceInProgressException.class)
                .hasMessageContaining(
                        "Rebalance task id not-exist-id to cancel is not the current rebalance task id");

        // To compatibility with old version, that the call procedure input cannot be null.
        Optional<RebalanceProgress> progressOpt = admin.listRebalanceProgress(null).get();
        assertThat(progressOpt).isPresent();
        RebalanceProgress progress = progressOpt.get();
        // test cancel rebalance.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.cancel_rebalance('%s')",
                                        CATALOG_NAME, progress.rebalanceId()))
                        .collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }

        // The task may complete before the cancel request is processed. Wait for either valid
        // terminal status before cleaning up the persisted task.
        retry(
                Duration.ofMinutes(2),
                () -> {
                    Optional<RebalanceProgress> finalProgressOpt =
                            admin.listRebalanceProgress(progress.rebalanceId()).get();
                    assertThat(finalProgressOpt).isPresent();
                    assertThat(finalProgressOpt.get().status())
                            .isIn(RebalanceStatus.CANCELED, RebalanceStatus.COMPLETED);
                });

        // delete rebalance plan to avoid conflict with other tests.
        FLUSS_CLUSTER_EXTENSION.getZooKeeperClient().deleteRebalanceTask();
    }

    @Test
    void testListRebalanceProgress() throws Exception {
        // add server tag PERMANENT_OFFLINE for server 3, this will avoid to generate bucket
        // assignment on server 3 when create table.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(
                                "Call "
                                        + CATALOG_NAME
                                        + ".sys.add_server_tag('3', 'PERMANENT_OFFLINE')")
                        .collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }

        // first create some unbalance assignment table.
        for (int i = 0; i < 10; i++) {
            String tableName = tableNames.tableName("reblance_test_tab_" + i);
            tEnv.executeSql(
                    String.format(
                            "create table %s (a int, b varchar, c bigint, d int ) "
                                    + "with ('connector' = 'fluss')",
                            tableName));
            long tableId =
                    admin.getTableInfo(TablePath.of(DEFAULT_DB, tableName)).get().getTableId();
            FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        }

        // remove tag after crated table.
        try (CloseableIterator<Row> listProceduresIterator =
                tEnv.executeSql(
                                "Call "
                                        + CATALOG_NAME
                                        + ".sys.remove_server_tag('3', 'PERMANENT_OFFLINE')")
                        .collect()) {
            assertCallResult(listProceduresIterator, new String[] {"+I[success]"});
        }

        String rebalance =
                String.format(
                        "Call %s.sys.rebalance('REPLICA_DISTRIBUTION,LEADER_DISTRIBUTION')",
                        CATALOG_NAME);
        List<String> plan;
        try (CloseableIterator<Row> rows = tEnv.executeSql(rebalance).collect()) {
            plan =
                    CollectionUtil.iteratorToList(rows).stream()
                            .map(Row::toString)
                            .collect(Collectors.toList());
            assertThat(plan.size()).isEqualTo(1);
        }

        // To compatibility with old version, that the call procedure input cannot be null.
        Optional<RebalanceProgress> progressOpt = admin.listRebalanceProgress(null).get();
        assertThat(progressOpt).isPresent();
        RebalanceProgress progress = progressOpt.get();
        retry(
                Duration.ofMinutes(2),
                () -> {
                    try (CloseableIterator<Row> rows =
                            tEnv.executeSql(
                                            String.format(
                                                    "Call %s.sys.list_rebalance('%s')",
                                                    CATALOG_NAME, progress.rebalanceId()))
                                    .collect()) {
                        List<Row> listProgressResult = CollectionUtil.iteratorToList(rows);
                        Row row = listProgressResult.get(0);
                        assertThat(row.getArity()).isEqualTo(6);
                        assertThat(row.getField(0)).isEqualTo(progress.rebalanceId());
                        assertThat(row.getField(1)).isEqualTo(RebalanceStatus.COMPLETED.toString());
                        assertThat((String) row.getField(2)).endsWith("%");
                        assertThat((String) row.getField(3)).startsWith("{\"rebalance_id\":");
                        assertThat(row.getField(4)).isInstanceOf(Instant.class);
                        assertThat((Instant) row.getField(5))
                                .isAfterOrEqualTo((Instant) row.getField(4));
                    }
                });
    }

    @Test
    void testAddAndDeleteUser() throws Exception {
        String bobBootstrapServers =
                String.join(
                        ",",
                        FLUSS_CLUSTER_EXTENSION
                                .getClientConfig("CLIENT")
                                .get(ConfigOptions.BOOTSTRAP_SERVERS));
        String bobCatalog = "bob_catalog";
        String createCatalogDDL =
                String.format(
                        "create catalog %s with ("
                                + "'type' = 'fluss', "
                                + "'bootstrap.servers' = '%s', "
                                + "'client.security.protocol' = 'sasl', "
                                + "'client.security.sasl.mechanism' = 'PLAIN', "
                                + "'client.security.sasl.username' = 'bob', "
                                + "'client.security.sasl.password' = 'bob_pass'"
                                + ")",
                        bobCatalog, bobBootstrapServers);

        assertThatThrownBy(() -> tEnv.executeSql(createCatalogDDL).await())
                .hasMessageContaining("Invalid username or password");

        // Step 1: Add user "bob" via append_cluster_configs
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.append_cluster_configs('%s', 'bob:bob_pass')",
                                        CATALOG_NAME, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(1);
            assertThat(results.get(0).getField(0))
                    .asString()
                    .contains("Successfully appended")
                    .contains(ConfigOptions.SERVER_SASL_CREDENTIALS.key());
        }

        // Verify user "bob" was added
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s')",
                                        CATALOG_NAME, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results).hasSize(1);
            assertThat(results.stream().map(Row::toString).collect(Collectors.toList()))
                    .containsExactly(
                            "+I[security.sasl.plain.credentials, root:******,super:******,bob:******, DYNAMIC_SERVER_CONFIG]");
        }

        // Verify "bob" can authenticate by creating a catalog with bob's credentials.
        // Use retry to wait for ZK config notification to propagate to all TabletServers.
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThatNoException()
                                .isThrownBy(() -> tEnv.executeSql(createCatalogDDL).await()));

        // Grant bob DESCRIBE permission on cluster so bob can query configs
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.add_acl('CLUSTER', 'ALLOW', 'User:bob', 'DESCRIBE', '*')",
                                CATALOG_NAME))
                .await();

        // Bob should be able to get cluster configs
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s')",
                                        bobCatalog, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            assertThat(results.stream().map(Row::toString).collect(Collectors.toList()))
                    .containsExactly(
                            "+I[security.sasl.plain.credentials, root:******,super:******,bob:******, DYNAMIC_SERVER_CONFIG]");
        }

        String credentialsKey = ConfigOptions.SERVER_SASL_CREDENTIALS.key();
        String credentialsWithAlice = "root:password,super:passwords,bob:bob_pass,alice:alice_pass";
        String credentialsWithChangedSuperUser =
                "root:password,super:new-password,bob:bob_pass,alice:alice_pass";

        // Security-related cluster configs require ALL rather than ALTER.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.add_acl('CLUSTER', 'ALLOW', 'User:bob', 'ALTER', '*')",
                                CATALOG_NAME))
                .await();
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.set_cluster_configs('%s', '5min', '%s', '%s')",
                                                        bobCatalog,
                                                        ConfigOptions.KV_SNAPSHOT_INTERVAL.key(),
                                                        credentialsKey,
                                                        credentialsWithAlice))
                                        .await())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining("operate ALL");

        // ALL allows Bob to alter ordinary credentials, but not super-user credentials.
        // The super users of this cluster are "root" and "super" (see initConfig()), so even
        // though Bob is granted CLUSTER ALL, he may only add/remove/change ordinary users like
        // "alice"; changing or removing the "super" account is rejected.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.add_acl('CLUSTER', 'ALLOW', 'User:bob', 'ALL', '*')",
                                CATALOG_NAME))
                .await();
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.append_cluster_configs('%s', 'alice:alice_pass')",
                                bobCatalog, credentialsKey))
                .await();
        // Bob (CLUSTER ALL, but not a super user) cannot change the super user's password.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.set_cluster_configs('%s', '%s')",
                                                        bobCatalog,
                                                        credentialsKey,
                                                        credentialsWithChangedSuperUser))
                                        .await())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        "cannot modify credentials belonging to users in 'super.users'");
        // Nor can he remove the super user account.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.subtract_cluster_configs('%s', 'super:passwords')",
                                                        bobCatalog, credentialsKey))
                                        .await())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        "cannot modify credentials belonging to users in 'super.users'");

        // A super user may alter another configured super user's credentials: "root" is a super
        // user, so it can change the password of the "super" account and restore it afterwards.
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.set_cluster_configs('%s', '%s')",
                                CATALOG_NAME, credentialsKey, credentialsWithChangedSuperUser))
                .await();
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.set_cluster_configs('%s', '%s')",
                                CATALOG_NAME, credentialsKey, credentialsWithAlice))
                .await();
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.subtract_cluster_configs('%s', 'alice:alice_pass')",
                                bobCatalog, credentialsKey))
                .await();

        tEnv.executeSql("drop catalog " + bobCatalog);

        // Step 2: Delete user "bob" via subtract_cluster_configs
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.subtract_cluster_configs('%s', 'bob:bob_pass')",
                                CATALOG_NAME, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                .await();

        // Verify "bob" was deleted from config
        try (CloseableIterator<Row> resultIterator =
                tEnv.executeSql(
                                String.format(
                                        "Call %s.sys.get_cluster_configs('%s')",
                                        CATALOG_NAME, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                        .collect()) {
            List<Row> results = CollectionUtil.iteratorToList(resultIterator);
            // After subtracting the only dynamically-added entry, the config may be empty
            assertThat(results.stream().map(Row::toString).collect(Collectors.toList()))
                    .containsExactly(
                            "+I[security.sasl.plain.credentials, root:******,super:******, DYNAMIC_SERVER_CONFIG]");
        }

        // Verify "bob" can no longer authenticate.
        // Use retry to wait for ZK config notification to propagate to all TabletServers.
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertThatThrownBy(() -> tEnv.executeSql(createCatalogDDL).await())
                                .hasMessageContaining("Invalid username or password"));
        // Cleanup: remove bob's ACL
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.drop_acl('CLUSTER', 'ALLOW', 'User:bob', 'DESCRIBE', '*')",
                                CATALOG_NAME))
                .await();
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.drop_acl('CLUSTER', 'ALLOW', 'User:bob', 'ALTER', '*')",
                                CATALOG_NAME))
                .await();
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.drop_acl('CLUSTER', 'ALLOW', 'User:bob', 'ALL', '*')",
                                CATALOG_NAME))
                .await();
        // Try to append a map entry with the same key as the existing "root" entry
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.append_cluster_configs('%s', 'root:another-pass')",
                                                        CATALOG_NAME,
                                                        ConfigOptions.SERVER_SASL_CREDENTIALS
                                                                .key()))
                                        .await())
                .hasMessageContaining("duplicate map entry keys")
                .hasMessageContaining("root");

        // Try to append a user with no colon (invalid format)
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.append_cluster_configs('%s', 'usernameonly')",
                                                        CATALOG_NAME,
                                                        ConfigOptions.SERVER_SASL_CREDENTIALS
                                                                .key()))
                                        .await())
                .hasMessageContaining("Invalid map entry");

        // Try to append a user with invalid username characters (@)
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.append_cluster_configs('%s', 'user@domain:pass')",
                                                        CATALOG_NAME,
                                                        ConfigOptions.SERVER_SASL_CREDENTIALS
                                                                .key()))
                                        .await())
                .hasMessageContaining("contains invalid characters");

        // Try to append a user with invalid username characters (-)
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.append_cluster_configs('%s', 'user-name:pass')",
                                                        CATALOG_NAME,
                                                        ConfigOptions.SERVER_SASL_CREDENTIALS
                                                                .key()))
                                        .await())
                .hasMessageContaining("contains invalid characters");

        // Try to append a user with double-quote in password (breaks JAAS value)
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.append_cluster_configs('%s', 'eve:pass\"word')",
                                                        CATALOG_NAME,
                                                        ConfigOptions.SERVER_SASL_CREDENTIALS
                                                                .key()))
                                        .await())
                .hasMessageContaining("contains invalid characters");

        // Try to append a user with semicolon in password (breaks JAAS statement)
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "Call %s.sys.append_cluster_configs('%s', 'eve:pass;word')",
                                                        CATALOG_NAME,
                                                        ConfigOptions.SERVER_SASL_CREDENTIALS
                                                                .key()))
                                        .await())
                .hasMessageContaining("contains invalid characters");

        // Subtract a non-existent user - should be a no-op (no error)
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.subtract_cluster_configs('%s', 'nonexistent:whatever')",
                                CATALOG_NAME, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                .await();

        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.subtract_cluster_configs('%s', 'special_user:P@ss!w0rd#$&*()')",
                                CATALOG_NAME, ConfigOptions.SERVER_SASL_CREDENTIALS.key()))
                .await();
    }

    @Test
    void testDropKvSnapshotLeaseProcedure() throws Exception {
        tEnv.executeSql(
                "create table testcatalog.fluss.pk_table_test_kv_snapshot_lease ("
                        + "a int not null primary key not enforced, b varchar)");
        TablePath tablePath = TablePath.of("fluss", "pk_table_test_kv_snapshot_lease");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, false);

        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");

        String leaseId = "test-lease-kjhdds23";
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                "select * from testcatalog.fluss.pk_table_test_kv_snapshot_lease "
                                        + "/*+ OPTIONS('scan.kv.snapshot.lease.id' = '"
                                        + leaseId
                                        + "') */")
                        .collect();
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // Lease will not be dropped automatically as the checkpoint not trigger.
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        assertThat(zkClient.getKvSnapshotLeaseMetadata(leaseId)).isPresent();
        tEnv.executeSql(
                        String.format(
                                "Call %s.sys.drop_kv_snapshot_lease('" + leaseId + "' )",
                                CATALOG_NAME))
                .await();
        assertThat(zkClient.getKvSnapshotLeaseMetadata(leaseId)).isNotPresent();
    }

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
        // set a shorter max lag time to make tests in FlussFailServerTableITCase faster
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(10));
        // set default datalake format for the cluster and enable datalake tables
        conf.set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.PAIMON);

        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("1mb"));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, MemorySize.parse("1kb"));

        // Enable shared RocksDB rate limiter for testing
        conf.set(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC, MemorySize.parse("100mb"));

        // set security information.
        conf.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), "CLIENT:sasl");
        conf.setString("security.sasl.enabled.mechanisms", "plain");
        // Two users are configured statically, and both of them are super users:
        // "root" is the user the tests' default catalog connects with, and "super" is a second
        // super user which is only used to verify that even a CLUSTER ALL grant does not allow
        // altering the credentials of a super user account.
        conf.setString(
                ConfigOptions.SERVER_SASL_CREDENTIALS.key(), "root:password,super:passwords");
        conf.set(ConfigOptions.SUPER_USERS, "User:root;User:super");
        conf.set(ConfigOptions.AUTHORIZER_ENABLED, true);
        return conf;
    }

    private static void assertCallResult(CloseableIterator<Row> rows, String[] expected) {
        List<String> actual =
                CollectionUtil.iteratorToList(rows).stream()
                        .map(Row::toString)
                        .collect(Collectors.toList());
        if (expected.length == 0) {
            assertThat(actual).isEmpty();
        } else {
            assertThat(actual).containsExactlyInAnyOrder(expected);
        }
    }
}
