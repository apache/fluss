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

package org.apache.fluss.flink.catalog;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.MultiVersionTest;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.fluss.config.ConfigOptions.CURRENT_KV_FORMAT_VERSION;
import static org.apache.fluss.config.ConfigOptions.DEFAULT_LISTENER_NAME;
import static org.apache.fluss.flink.FlinkConnectorOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_KEY;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_NUMBER;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** IT case for {@link org.apache.fluss.flink.catalog.FlinkCatalog}. */
abstract class FlinkCatalogITCase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setClusterConf(initClusterConf())
                    .build();

    protected static String paimonWarehousePath;

    static Configuration initClusterConf() {
        Configuration clusterConf = new Configuration();
        // use a small check interval to cleanup partitions quickly
        clusterConf.set(ConfigOptions.AUTO_PARTITION_CHECK_INTERVAL, Duration.ofSeconds(3));
        clusterConf.set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        try {
            paimonWarehousePath =
                    Files.createTempDirectory("fluss-catalog-itcase")
                            .resolve("warehouse")
                            .toString();
        } catch (Exception e) {
            throw new FlussRuntimeException("Failed to create warehouse path");
        }
        clusterConf.setString("datalake.paimon.warehouse", paimonWarehousePath);

        return clusterConf;
    }

    static final String CATALOG_NAME = "testcatalog";
    static final String DEFAULT_DB = FlinkCatalogOptions.DEFAULT_DATABASE.defaultValue();
    static FlinkCatalog catalog;

    private final TestTableNames tableNames = new TestTableNames();

    private final String scopedAppendOnlyTable = tableNames.tableName("append_only_table");

    protected TableEnvironment tEnv;

    @BeforeAll
    static void beforeAll() {
        // open a catalog so that we can get table from the catalog
        Configuration flussConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        String bootstrapServers = String.join(",", flussConf.get(ConfigOptions.BOOTSTRAP_SERVERS));
        catalog =
                new FlinkCatalog(
                        CATALOG_NAME,
                        DEFAULT_DB,
                        bootstrapServers,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyMap(),
                        Collections::emptyMap);
        catalog.open();
    }

    @AfterAll
    static void afterAll() {
        if (catalog != null) {
            catalog.close();
        }
    }

    @BeforeEach
    void before() {
        // create table environment
        tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        // crate catalog using sql
        tEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME,
                        BOOTSTRAP_SERVERS.key(),
                        FLUSS_CLUSTER_EXTENSION.getBootstrapServers()));
        tEnv.executeSql("use catalog " + CATALOG_NAME);
        // we don't need to "USE fluss" explicitly as it is the default database
    }

    @AfterEach
    void after() {
        tEnv.executeSql("use catalog " + TableConfigOptions.TABLE_CATALOG_NAME.defaultValue());
        tEnv.executeSql("DROP CATALOG IF EXISTS " + CATALOG_NAME);
    }

    @ParameterizedTest
    @ValueSource(strings = {"$stream", "$lake", "$changelog", "$binlog", "$buckets"})
    @MultiVersionTest
    void testCreateTableWithReadSuffixIsRejected(String suffix) throws Exception {
        String tableName = "test_create_table" + suffix;
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        String.format("CREATE TABLE `%s` (id INT)", tableName)))
                .rootCause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessage(
                        "Table name %s is invalid: '%s' contains one or more characters other than "
                                + "ASCII alphanumerics, '_' and '-'",
                        tableName, tableName);
        assertThat(catalog.listTables(DEFAULT_DB)).doesNotContain(tableName);
    }

    @Test
    void testCreateTableWithSecondaryIndex() throws Exception {
        String name = tableNames.tableName("indexed_orders");
        String ddl =
                "CREATE TABLE %s (id INT PRIMARY KEY NOT ENFORCED, customer_id INT) "
                        + "WITH ('secondary-index.idx.columns' = 'customer_id'%s)";
        tEnv.executeSql(String.format(ddl, name, ""));
        assertThat(catalog.getTable(new ObjectPath(DEFAULT_DB, name)).getOptions())
                .containsEntry("secondary-index.idx.columns", "customer_id");
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        String.format(
                                                ddl,
                                                name + "_wal",
                                                ", 'table.changelog.image' = 'WAL'")))
                .hasRootCauseInstanceOf(InvalidConfigException.class);
    }

    @Test
    @MultiVersionTest
    void testCreateTable() throws Exception {
        // create a table will all supported data types
        tEnv.executeSql(
                "create table test_table "
                        + "(a int not null primary key not enforced,"
                        + " b CHAR(3),"
                        + " c STRING not null COMMENT 'STRING COMMENT',"
                        + " d STRING,"
                        + " e BOOLEAN,"
                        + " f BINARY(2),"
                        + " g BYTES COMMENT 'BYTES',"
                        + " h BYTES,"
                        + " i DECIMAL(12, 2),"
                        + " j TINYINT,"
                        + " k SMALLINT,"
                        + " l BIGINT,"
                        + " m FLOAT,"
                        + " n DOUBLE,"
                        + " o DATE,"
                        + " p TIME,"
                        + " q TIMESTAMP,"
                        + " r TIMESTAMP_LTZ,"
                        + " s ROW<a INT>) COMMENT 'a test table'");
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder
                .column("a", DataTypes.INT().notNull())
                .column("b", DataTypes.CHAR(3))
                .column("c", DataTypes.STRING().notNull())
                .withComment("STRING COMMENT")
                .column("d", DataTypes.STRING())
                .column("e", DataTypes.BOOLEAN())
                .column("f", DataTypes.BINARY(2))
                .column("g", DataTypes.BYTES())
                .withComment("BYTES")
                .column("h", DataTypes.BYTES())
                .column("i", DataTypes.DECIMAL(12, 2))
                .column("j", DataTypes.TINYINT())
                .column("k", DataTypes.SMALLINT())
                .column("l", DataTypes.BIGINT())
                .column("m", DataTypes.FLOAT())
                .column("n", DataTypes.DOUBLE())
                .column("o", DataTypes.DATE())
                .column("p", DataTypes.TIME())
                .column("q", DataTypes.TIMESTAMP())
                .column("r", DataTypes.TIMESTAMP_LTZ())
                .column("s", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT())))
                .primaryKey("a");
        addDefaultIndexKey(schemaBuilder);
        Schema expectedSchema = schemaBuilder.build();
        CatalogTable table =
                (CatalogTable) catalog.getTable(new ObjectPath(DEFAULT_DB, "test_table"));
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
    }

    @Test
    void testAlterTableConfig() throws Exception {
        String ddl =
                "create table test_alter_table_append_only ("
                        + "a string, "
                        + "b int) "
                        + "with ('bucket.num' = '5', 'table.datalake.enabled' = 'true')";
        tEnv.executeSql(ddl);
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("a", DataTypes.STRING()).column("b", DataTypes.INT());
        Schema expectedSchema = schemaBuilder.build();
        CatalogTable table =
                (CatalogTable)
                        catalog.getTable(
                                new ObjectPath(DEFAULT_DB, "test_alter_table_append_only"));
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
        Map<String, String> expectedOptions = new HashMap<>();
        expectedOptions.put("bucket.num", "5");
        expectedOptions.put("table.datalake.enabled", "true");
        expectedOptions.put("table.datalake.format", "paimon");
        expectedOptions.put("table.datalake.paimon.warehouse", paimonWarehousePath);
        assertOptionsEqual(table.getOptions(), expectedOptions);

        // alter table
        String dml =
                "alter table test_alter_table_append_only set ('client.connect-timeout' = '240s')";
        tEnv.executeSql(dml);
        table =
                (CatalogTable)
                        catalog.getTable(
                                new ObjectPath(DEFAULT_DB, "test_alter_table_append_only"));
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);

        // bucket.num is unchanged, but timeout should change
        expectedOptions.put("client.connect-timeout", "240s"); // updated
        assertOptionsEqual(table.getOptions(), expectedOptions);

        // alter table set an unsupported modification option should throw exception
        String unSupportedDml1 =
                "alter table test_alter_table_append_only set ('table.kv.format' = 'indexed')";

        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml1))
                .rootCause()
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("The following options are not supported to alter yet:")
                .hasMessageContaining("table.kv.format");

        // alter table to enable auto partition for a non-partitioned table should fail validation
        String invalidAutoPartitionDml =
                "alter table test_alter_table_append_only set ('table.auto-partition.enabled' = 'true')";
        assertThatThrownBy(() -> tEnv.executeSql(invalidAutoPartitionDml))
                .rootCause()
                .isInstanceOf(InvalidConfigException.class)
                .hasMessage(
                        "Currently, auto partition is only supported for partitioned table, please set table property 'table.auto-partition.enabled' to false.");

        // altering bucket.num is no longer blocked at the catalog layer; it is rejected by the
        // server. This table is non-partitioned, so it fails with the non-partitioned rescale
        // message (partitioned-table rescale is supported; non-partitioned is not yet).
        String unSupportedDml2 =
                "alter table test_alter_table_append_only set ('bucket.num' = '1000')";
        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml2))
                .rootCause()
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Cannot alter 'bucket.num' on non-partitioned table")
                .hasMessageContaining("not yet supported");

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "alter table test_alter_table_append_only reset ('bucket.num')"))
                .rootCause()
                .isInstanceOf(CatalogException.class)
                .hasMessage("The option 'bucket.num' is not supported to alter yet.");

        String unSupportedDml3 =
                "alter table test_alter_table_append_only set ('bucket.key' = 'a')";
        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml3))
                .rootCause()
                .isInstanceOf(CatalogException.class)
                .hasMessage("The option 'bucket.key' is not supported to alter yet.");

        String unSupportedDml4 =
                "alter table test_alter_table_append_only reset ('bootstrap.servers')";
        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml4))
                .rootCause()
                .isInstanceOf(CatalogException.class)
                .hasMessage("The option 'bootstrap.servers' is not supported to alter yet.");

        String unSupportedDml5 =
                "alter table test_alter_table_append_only set ('auto-increment.fields' = 'b')";
        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml5))
                .rootCause()
                .isInstanceOf(CatalogException.class)
                .hasMessage("The option 'auto-increment.fields' is not supported to alter yet.");

        String unSupportedDml6 =
                "alter table test_alter_table_append_only set ('fields.b.ignore-retract' = 'true')";
        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml6))
                .rootCause()
                .isInstanceOf(CatalogException.class)
                .hasMessage("The option 'fields.b.ignore-retract' is not supported to alter yet.");

        String unSupportedDml7 =
                "alter table test_alter_table_append_only reset ('fields.b.ignore-retract')";
        assertThatThrownBy(() -> tEnv.executeSql(unSupportedDml7))
                .rootCause()
                .isInstanceOf(CatalogException.class)
                .hasMessage("The option 'fields.b.ignore-retract' is not supported to alter yet.");

        for (String change :
                Arrays.asList(
                        "set ('secondary-index.idx.columns' = 'a')",
                        "reset ('secondary-index.idx.columns')",
                        "set ('secondary-index.idx.visibility' = 'async')")) {
            String sql = "alter table test_alter_table_append_only " + change;
            assertThatThrownBy(() -> tEnv.executeSql(sql))
                    .rootCause()
                    .isInstanceOf(CatalogException.class)
                    .hasMessageContaining("secondary-index.idx.");
        }

        String name = tableNames.tableName("delete_policy");
        String key = "sequence-group.g.remove-record-on-delete";
        String columns = " (id INT NOT NULL PRIMARY KEY NOT ENFORCED, ts BIGINT, b INT)";
        String options =
                " WITH ('sequence-group.g.sequence-by' = 'ts', 'sequence-group.g.columns' = 'b', '"
                        + key
                        + "' = 'true')";
        tEnv.executeSql("CREATE TABLE " + name + columns + options);
        try (CloseableIterator<Row> rows = tEnv.executeSql("SHOW CREATE TABLE " + name).collect()) {
            assertThat(rows.next().getField(0).toString())
                    .contains(
                            "'sequence-group.g.sequence-by' = 'ts'",
                            "'sequence-group.g.columns' = 'b'",
                            "'" + key + "' = 'true'");
        }
        for (String change :
                Arrays.asList(
                        "set ('sequence-group.g.sequence-by' = 'ts')",
                        "reset ('sequence-group.g.sequence-by')",
                        "set ('sequence-group.g.columns' = 'b')",
                        "reset ('sequence-group.g.columns')",
                        "set ('" + key + "' = 'false')",
                        "reset ('" + key + "')")) {
            String target = change.contains(key) ? name : "test_alter_table_append_only";
            assertThatThrownBy(() -> tEnv.executeSql("alter table " + target + " " + change))
                    .rootCause()
                    .isInstanceOf(CatalogException.class)
                    .hasMessageContaining("sequence-group.g.");
        }
    }

    @Test
    @MultiVersionTest
    void testCreatePartitionWithBucketCount() throws Exception {
        String tableName = tableNames.tableName("orders");
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        tEnv.executeSql(
                "CREATE TABLE "
                        + tableName
                        + " (region STRING, order_id BIGINT, amount INT)"
                        + " PARTITIONED BY (region) WITH ('bucket.num' = '8')");
        String addPartition = "ALTER TABLE " + tableName + " ADD ";
        tEnv.executeSql(
                addPartition
                        + "PARTITION (region = 'r1') WITH ('bucket.num' = '32') "
                        + "PARTITION (region = 'r2') WITH ('bucket.num' = '16') "
                        + "PARTITION (region = 'r3') WITH ('bucket.num' = '4') "
                        + "PARTITION (region = 'r4')");

        assertThat(collectRows("SHOW CREATE TABLE " + tableName).get(0).getField(0).toString())
                .contains("'bucket.num' = '8'");
        String listPartitions =
                String.format("CALL sys.list_partition_infos('%s', '%s')", DEFAULT_DB, tableName);
        assertThat(collectRows(listPartitions))
                .extracting(row -> row.getField(1), row -> row.getField(2))
                .containsExactlyInAnyOrder(
                        tuple("r1", 32), tuple("r2", 16), tuple("r3", 4), tuple("r4", 8));

        // Flink creates partitions individually. A later invalid property leaves earlier ones
        // intact.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        addPartition
                                                + "PARTITION (region = 'r5') WITH ('bucket.num' = '8') "
                                                + "PARTITION (region = 'r6') WITH ('bucket.num' = 'bad')"))
                .hasRootCauseInstanceOf(NumberFormatException.class);
        assertThat(catalog.admin.listPartitionInfos(tablePath).get())
                .hasSize(5)
                .extracting(PartitionInfo::getPartitionName, PartitionInfo::getBucketCount)
                .contains(tuple("r5", 8));
        assertThat(catalog.admin.getTableInfo(tablePath).get().getBucketCountEpoch()).isOne();
    }

    @Test
    void testAlterPartitionedTableBucketCount() throws Exception {
        String tableName = tableNames.tableName("test_alter_partitioned_table_bucket_count");
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, tableName);
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        tEnv.executeSql(
                "create table "
                        + tableName
                        + " (a int, pt string) partitioned by (pt) with ('bucket.num' = '2')");
        tEnv.executeSql("alter table " + tableName + " add partition (pt = 'old')");

        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getOptions()).containsEntry(BUCKET_NUMBER.key(), "2");

        try (Connection conn =
                ConnectionFactory.createConnection(FLUSS_CLUSTER_EXTENSION.getClientConfig())) {
            Admin admin = conn.getAdmin();
            assertThat(admin.listPartitionInfos(tablePath).get())
                    .singleElement()
                    .satisfies(partition -> assertThat(partition.getBucketCount()).isEqualTo(2));

            tEnv.executeSql("alter table " + tableName + " set ('bucket.num' = '4')");

            table = (CatalogTable) catalog.getTable(objectPath);
            assertThat(table.getOptions()).containsEntry(BUCKET_NUMBER.key(), "4");

            tEnv.executeSql("alter table " + tableName + " add partition (pt = 'new')");

            Map<String, Integer> bucketCountByPartition =
                    admin.listPartitionInfos(tablePath).get().stream()
                            .collect(
                                    Collectors.toMap(
                                            PartitionInfo::getPartitionName,
                                            PartitionInfo::getBucketCount));
            assertThat(bucketCountByPartition)
                    .hasSize(2)
                    .containsEntry("old", 2)
                    .containsEntry("new", 4);
        }
    }

    @Test
    void testAlterTableSchema() throws Exception {
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, scopedAppendOnlyTable);
        tEnv.executeSql(
                        ("create table "
                                + scopedAppendOnlyTable
                                + "(a int, b STRING) with ('bucket.num' = '10')"))
                .await();
        tEnv.executeSql(("alter table " + scopedAppendOnlyTable + " add c int")).await();
        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);

        Schema.Builder schemaBuilder = Schema.newBuilder();
        Schema expectedSchema =
                schemaBuilder
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.INT())
                        .build();
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
    }

    @Test
    void testCreateUnSupportedTable() {
        // test invalid property
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_arrow_compression"
                                                + " (a int, b int) with ("
                                                + " 'table.log.format' = 'arrow',"
                                                + " 'table.log.arrow.compression.type' = 'zstd',"
                                                + " 'table.log.arrow.compression.zstd.level' = '0')"))
                .cause()
                .hasRootCauseMessage(
                        "Invalid ZSTD compression level: 0. Expected a value between 1 and 22.");
    }

    @Test
    void testCreateNoPkTable() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedAppendOnlyTable
                        + "(a int, b int) with ('bucket.num' = '10')"));
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("a", DataTypes.INT()).column("b", DataTypes.INT());
        addDefaultIndexKey(schemaBuilder);
        Schema expectedSchema = schemaBuilder.build();
        CatalogTable table =
                (CatalogTable) catalog.getTable(new ObjectPath(DEFAULT_DB, scopedAppendOnlyTable));
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
        Map<String, String> expectedOptions = new HashMap<>();
        expectedOptions.put("bucket.num", "10");
        expectedOptions.put("table.datalake.format", "paimon");
        assertOptionsEqual(table.getOptions(), expectedOptions);
    }

    @Test
    void testCreateTableWithDistributedBy() throws Exception {
        tEnv.executeSql(
                "create table distributed_pk_table (a int, b string, c int,"
                        + " primary key (a, b) not enforced) distributed by hash(a) into 3 buckets");
        tEnv.executeSql(
                "create table distributed_log_table (a int, b string) distributed into 2 buckets");

        try (Connection conn =
                ConnectionFactory.createConnection(FLUSS_CLUSTER_EXTENSION.getClientConfig())) {
            Admin admin = conn.getAdmin();
            TableInfo pkTable =
                    admin.getTableInfo(TablePath.of(DEFAULT_DB, "distributed_pk_table")).get();
            assertThat(pkTable.getNumBuckets()).isEqualTo(3);
            assertThat(pkTable.getBucketKeys()).containsExactly("a");

            TableInfo logTable =
                    admin.getTableInfo(TablePath.of(DEFAULT_DB, "distributed_log_table")).get();
            assertThat(logTable.getNumBuckets()).isEqualTo(2);
            assertThat(logTable.getBucketKeys()).isEmpty();
        }

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table distributed_by_range_table (a int, b string)"
                                                + " distributed by range(a) into 2 buckets"))
                .hasRootCauseMessage(
                        "Fluss only supports hash distribution, but got DISTRIBUTED BY RANGE.");
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table distributed_with_option_table (a int, b string)"
                                                + " distributed by hash(a) into 2 buckets"
                                                + " with ('bucket.num' = '4')"))
                .hasRootCauseMessage(
                        "Cannot use DISTRIBUTED BY together with the 'bucket.key' or 'bucket.num' option.");
    }

    @Test
    void testPartitionedTable() throws Exception {
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, "test_partitioned_table");

        // 1. first create.
        tEnv.executeSql(
                "create table test_partitioned_table (a int, b string, dt string) partitioned by (b,dt)");
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder
                .column("a", DataTypes.INT())
                .column("b", DataTypes.STRING())
                .column("dt", DataTypes.STRING());
        addDefaultIndexKey(schemaBuilder);
        Schema expectedSchema = schemaBuilder.build();
        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
        List<String> partitionKeys = table.getPartitionKeys();
        assertThat(partitionKeys).isEqualTo(Arrays.asList("b", "dt"));

        // 2. add partitions.
        tEnv.executeSql("alter table test_partitioned_table add partition (b = 1,dt = 1)");
        tEnv.executeSql("alter table test_partitioned_table add partition (b = 2,dt = 1)");
        tEnv.executeSql("alter table test_partitioned_table add partition (b = 3,dt = 1)");
        List<String> expectedShowPartitionsResult =
                Arrays.asList("+I[b=1/dt=1]", "+I[b=2/dt=1]", "+I[b=3/dt=1]");
        CloseableIterator<Row> showPartitionIterator =
                tEnv.executeSql("show partitions test_partitioned_table").collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        // 3. drop partitions.
        tEnv.executeSql("alter table test_partitioned_table drop partition (b = 1,dt = 1)");
        expectedShowPartitionsResult = Arrays.asList("+I[b=2/dt=1]", "+I[b=3/dt=1]");
        showPartitionIterator = tEnv.executeSql("show partitions test_partitioned_table").collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        // 4. show partitions with spec.
        showPartitionIterator =
                tEnv.executeSql("show partitions test_partitioned_table partition (dt = 1)")
                        .collect();
        expectedShowPartitionsResult = Arrays.asList("+I[b=2/dt=1]", "+I[b=3/dt=1]");
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        showPartitionIterator =
                tEnv.executeSql("show partitions test_partitioned_table partition (b = 3)")
                        .collect();
        expectedShowPartitionsResult = Arrays.asList("+I[b=3/dt=1]");
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        showPartitionIterator =
                tEnv.executeSql("show partitions test_partitioned_table partition (dt = 1,b = 3)")
                        .collect();
        expectedShowPartitionsResult = Arrays.asList("+I[b=3/dt=1]");
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);
    }

    @Test
    void testAutoPartitionedTable() throws Exception {
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, "test_auto_partitioned_table");

        // 1. test add table.
        tEnv.executeSql(
                "create table test_auto_partitioned_table (a int, b string) partitioned by (b) "
                        + "with ('table.auto-partition.enabled' = 'true',"
                        + " 'table.auto-partition.time-unit' = 'year')");
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("a", DataTypes.INT()).column("b", DataTypes.STRING());
        addDefaultIndexKey(schemaBuilder);
        Schema expectedSchema = schemaBuilder.build();
        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
        List<String> partitionKeys = table.getPartitionKeys();
        assertThat(partitionKeys).isEqualTo(Collections.singletonList("b"));

        TablePath tablePath = new TablePath(DEFAULT_DB, "test_auto_partitioned_table");
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath);
        int currentYear = LocalDate.now().getYear();
        List<String> expectedShowPartitionsResult =
                Arrays.asList("+I[b=" + currentYear + "]", "+I[b=" + (currentYear + 1) + "]");
        CloseableIterator<Row> showPartitionIterator =
                tEnv.executeSql("show partitions test_auto_partitioned_table").collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        // 2. test add partitions.
        tEnv.executeSql(
                String.format(
                        "alter table test_auto_partitioned_table add partition (b = '%s')",
                        currentYear + 10));
        expectedShowPartitionsResult =
                Arrays.asList(
                        "+I[b=" + currentYear + "]",
                        "+I[b=" + (currentYear + 1) + "]",
                        "+I[b=" + (currentYear + 10) + "]");
        showPartitionIterator =
                tEnv.executeSql("show partitions test_auto_partitioned_table").collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        // 3. test drop partitions.
        tEnv.executeSql(
                String.format(
                        "alter table test_auto_partitioned_table drop partition (b = '%s')",
                        currentYear + 1));
        tEnv.executeSql(
                String.format(
                        "alter table test_auto_partitioned_table drop partition (b = '%s')",
                        currentYear + 10));
        expectedShowPartitionsResult = Collections.singletonList("+I[b=" + currentYear + "]");
        showPartitionIterator =
                tEnv.executeSql("show partitions test_auto_partitioned_table").collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);
    }

    @Test
    void testInvalidAutoPartitionedTableWithMultiPartitionKeys() {
        // 1. test invalid auto partition table.
        // not specify auto partition key
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_invalid_auto_partitioned_table_with_multi_partition_keys (a int, b string, c string, dt string) partitioned by (b,c,dt) "
                                                + "with ('table.auto-partition.enabled' = 'true',"
                                                + " 'table.auto-partition.time-unit' = 'day'"
                                                + ")"))
                .cause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessage(
                        "Currently, auto partitioned table must set one auto partition key when it has multiple partition keys. Please set table property 'table.auto-partition.key'.");

        // specified auto partition key not in partition keys
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_invalid_auto_partitioned_table_with_multi_partition_keys (a int, b string, c string, dt string) partitioned by (b,c,dt) "
                                                + "with ('table.auto-partition.enabled' = 'true',"
                                                + " 'table.auto-partition.time-unit' = 'day',"
                                                + " 'table.auto-partition.key' = 'a'"
                                                + ")"))
                .cause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessage(
                        "The specified key for auto partitioned table is not a partition key. Your key 'a' is not in key list [b, c, dt]");

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_invalid_auto_partitioned_table_with_multi_partition_keys (a int, b string, c string, dt string) partitioned by (b,c,dt) "
                                                + "with ('table.auto-partition.enabled' = 'true',"
                                                + " 'table.auto-partition.time-unit' = 'day',"
                                                + " 'table.auto-partition.key' = 'dt',"
                                                + " 'table.auto-partition.num-precreate' = '2'"
                                                + ")"))
                .cause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessage(
                        "For a partitioned table with multiple partition keys, auto pre-create is unsupported and this value must be set to 0, but is 2");
    }

    @Test
    void testAutoPartitionedTableWithMultiPartitionKeys() throws Exception {
        String tblName = "test_auto_partitioned_table_with_multi_partition_keys";
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, tblName);

        // 1. test add table.
        tEnv.executeSql(
                "create table "
                        + tblName
                        + " (a int, b string, c string, hh string) partitioned by (b,c,hh) "
                        + "with ('table.auto-partition.enabled' = 'true',"
                        + " 'table.auto-partition.key' = 'hh',"
                        + " 'table.auto-partition.num-retention' = '2',"
                        + " 'table.auto-partition.time-unit' = 'hour')");
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder
                .column("a", DataTypes.INT())
                .column("b", DataTypes.STRING())
                .column("c", DataTypes.STRING())
                .column("hh", DataTypes.STRING());
        addDefaultIndexKey(schemaBuilder);
        Schema expectedSchema = schemaBuilder.build();
        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
        List<String> partitionKeys = table.getPartitionKeys();
        assertThat(partitionKeys).isEqualTo(Arrays.asList("b", "c", "hh"));
        assertThat(table.getOptions().get(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.key()))
                .isEqualTo("0");
        TablePath tablePath = new TablePath(DEFAULT_DB, tblName);
        String datetimePattern = "yyyyMMddHH";
        String minus3hour =
                LocalDateTime.now()
                        .minusHours(3)
                        .format(DateTimeFormatter.ofPattern(datetimePattern));
        String minus2hour =
                LocalDateTime.now()
                        .minusHours(2)
                        .format(DateTimeFormatter.ofPattern(datetimePattern));
        String minus1hour =
                LocalDateTime.now()
                        .minusHours(1)
                        .format(DateTimeFormatter.ofPattern(datetimePattern));

        // 2. test add partitions.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        String.format(
                                                "alter table %s add partition (b = 1,c = 1,hh = %s)",
                                                tblName, minus3hour)))
                .rootCause()
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining(
                        String.format("Partition value '%s' is out-of-date.", minus3hour));
        tEnv.executeSql(
                String.format(
                        "alter table %s add partition (b = 1,c = 1,hh = %s)", tblName, minus2hour));
        tEnv.executeSql(
                String.format(
                        "alter table %s add partition (b = 1,c = 2,hh = %s)", tblName, minus2hour));
        tEnv.executeSql(
                String.format(
                        "alter table %s add partition (b = 1,c = 1,hh = %s)", tblName, minus1hour));
        tEnv.executeSql(
                String.format(
                        "alter table %s add partition (b = 1,c = 2,hh = %s)", tblName, minus1hour));
        List<String> expectDroppedPartitions =
                Arrays.asList(
                        String.format("1$1$%s", minus3hour), String.format("1$2$%s", minus3hour));
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsDropped(tablePath, expectDroppedPartitions);

        List<String> expectedShowPartitionsResult =
                Arrays.asList(
                        "+I[b=1/c=1/hh=" + minus1hour + "]",
                        "+I[b=1/c=2/hh=" + minus1hour + "]",
                        "+I[b=1/c=1/hh=" + minus2hour + "]",
                        "+I[b=1/c=2/hh=" + minus2hour + "]");

        CloseableIterator<Row> showPartitionIterator =
                tEnv.executeSql("show partitions " + tblName).collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);
    }

    @Test
    void testAlterAutoPartitionRetention() throws Exception {
        String tblName = "test_alter_auto_partition_retention";
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, tblName);

        // Create an auto-partitioned table with HOUR time unit and retention=3
        tEnv.executeSql(
                "create table "
                        + tblName
                        + " (a int, b string) partitioned by (b) "
                        + "with ('table.auto-partition.enabled' = 'true',"
                        + " 'table.auto-partition.time-unit' = 'hour',"
                        + " 'table.auto-partition.num-retention' = '3')");

        TablePath tablePath = new TablePath(DEFAULT_DB, tblName);
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath);

        String datetimePattern = "yyyyMMddHH";
        String oldPartition =
                LocalDateTime.now()
                        .minusHours(3)
                        .format(DateTimeFormatter.ofPattern(datetimePattern));

        tEnv.executeSql(
                String.format("alter table %s add partition (b = '%s')", tblName, oldPartition));
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath, 3);
        CloseableIterator<Row> showPartitionIterator =
                tEnv.executeSql("show partitions " + tblName).collect();
        List<String> partitions =
                CollectionUtil.iteratorToList(showPartitionIterator).stream()
                        .map(Row::toString)
                        .collect(Collectors.toList());
        assertThat(partitions).contains(String.format("+I[b=%s]", oldPartition));

        // Alter retention from 3 to 1
        tEnv.executeSql(
                "alter table " + tblName + " set ('table.auto-partition.num-retention' = '1')");

        // The old partition should be dropped after the periodic check fires
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsDropped(
                tablePath, Collections.singletonList(oldPartition));

        // Verify the old partition is no longer listed
        showPartitionIterator = tEnv.executeSql("show partitions " + tblName).collect();
        partitions =
                CollectionUtil.iteratorToList(showPartitionIterator).stream()
                        .map(Row::toString)
                        .collect(Collectors.toList());
        assertThat(partitions).doesNotContain(String.format("+I[b=%s]", oldPartition));

        // Verify the altered property is persisted
        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getOptions().get(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key()))
                .isEqualTo("1");
    }

    @Test
    void testAlterAutoPartitionNumPrecreate() throws Exception {
        String tblName = "test_alter_auto_partition_num_precreate";
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, tblName);
        TablePath tablePath = new TablePath(DEFAULT_DB, tblName);

        tEnv.executeSql(
                "create table "
                        + tblName
                        + " (a int, dt string) partitioned by (dt) "
                        + "with ('table.auto-partition.enabled' = 'true',"
                        + " 'table.auto-partition.key' = 'dt',"
                        + " 'table.auto-partition.time-unit' = 'hour',"
                        + " 'table.auto-partition.num-retention' = '-1',"
                        + " 'table.auto-partition.num-precreate' = '1')");
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath, 1);

        tEnv.executeSql(
                "alter table " + tblName + " set ('table.auto-partition.num-precreate' = '3')");
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath, 3);

        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getOptions().get(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.key()))
                .isEqualTo("3");

        tEnv.executeSql("alter table " + tblName + " reset ('table.auto-partition.num-precreate')");
        table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getOptions())
                .doesNotContainKey(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.key());
    }

    @Test
    void testAlterAutoPartitionEnabled() throws Exception {
        String tblName = "test_alter_auto_partition_enabled";
        ObjectPath objectPath = new ObjectPath(DEFAULT_DB, tblName);
        TablePath tablePath = new TablePath(DEFAULT_DB, tblName);

        tEnv.executeSql(
                "create table "
                        + tblName
                        + " (a int, dt string) partitioned by (dt) "
                        + "with ('table.auto-partition.enabled' = 'false',"
                        + " 'table.auto-partition.key' = 'dt',"
                        + " 'table.auto-partition.time-unit' = 'hour',"
                        + " 'table.auto-partition.num-precreate' = '2')");

        tEnv.executeSql(
                "alter table " + tblName + " set ('table.auto-partition.enabled' = 'true')");
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath, 2);

        CatalogTable table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getOptions().get(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key()))
                .isEqualTo("true");

        tEnv.executeSql(
                "alter table " + tblName + " set ('table.auto-partition.enabled' = 'false')");
        table = (CatalogTable) catalog.getTable(objectPath);
        assertThat(table.getOptions().get(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key()))
                .isEqualTo("false");
    }

    @Test
    void testTableWithExpression() throws Exception {
        // create a table with watermark and computed column
        tEnv.executeSql(
                "CREATE TABLE expression_test (\n"
                        + "    `user` BIGINT not null primary key not enforced,\n"
                        + "    product STRING COMMENT 'comment1',\n"
                        + "    price DOUBLE,\n"
                        + "    quantity DOUBLE,\n"
                        + "    cost AS price * quantity,\n"
                        + "    order_time TIMESTAMP(3),\n"
                        + "    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND\n"
                        + ") with ('k1' = 'v1', 'bucket.num' = '2', "
                        + "'table.datalake.format' = 'paimon', "
                        + "'client.connect-timeout' = '120s')");
        CatalogTable table =
                (CatalogTable) catalog.getTable(new ObjectPath(DEFAULT_DB, "expression_test"));
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder
                .column("user", DataTypes.BIGINT().notNull())
                .column("product", DataTypes.STRING())
                .withComment("comment1")
                .column("price", DataTypes.DOUBLE())
                .column("quantity", DataTypes.DOUBLE())
                .columnByExpression("cost", "`price` * `quantity`")
                .column("order_time", DataTypes.TIMESTAMP(3))
                .watermark("order_time", "`order_time` - INTERVAL '5' SECOND")
                .primaryKey("user");
        addDefaultIndexKey(schemaBuilder);
        Schema expectedSchema = schemaBuilder.build();
        assertThat(table.getUnresolvedSchema()).isEqualTo(expectedSchema);
        Map<String, String> expectedOptions = new HashMap<>();
        expectedOptions.put("k1", "v1");
        expectedOptions.put(BUCKET_KEY.key(), "user");
        expectedOptions.put(BUCKET_NUMBER.key(), "2");
        expectedOptions.put("table.datalake.format", "paimon");
        expectedOptions.put("client.connect-timeout", "120s");
        assertOptionsEqual(table.getOptions(), expectedOptions);

        // assert the stored table/custom configs
        Configuration clientConfig = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        try (Connection conn = ConnectionFactory.createConnection(clientConfig)) {
            Admin admin = conn.getAdmin();
            TableInfo tableInfo =
                    admin.getTableInfo(TablePath.of(DEFAULT_DB, "expression_test")).get();

            Map<String, String> expectedTableProperties = new HashMap<>();
            expectedTableProperties.put("table.datalake.format", "paimon");
            expectedTableProperties.put("table.replication.factor", "1");
            expectedTableProperties.put(
                    "table.kv.format-version", String.valueOf(CURRENT_KV_FORMAT_VERSION));
            expectedTableProperties.put(
                    ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                    String.valueOf(KvValueLayout.PLAIN.version()));
            assertThat(tableInfo.getProperties().toMap()).isEqualTo(expectedTableProperties);

            Map<String, String> expectedCustomProperties = new HashMap<>();
            expectedCustomProperties.put("k1", "v1");
            expectedCustomProperties.put("client.connect-timeout", "120s");
            expectedCustomProperties.put(
                    "schema.watermark.0.strategy.expr", "`order_time` - INTERVAL '5' SECOND");
            expectedCustomProperties.put("schema.watermark.0.rowtime", "order_time");
            expectedCustomProperties.put("schema.watermark.0.strategy.data-type", "TIMESTAMP(3)");
            expectedCustomProperties.put("schema.4.name", "cost");
            expectedCustomProperties.put("schema.4.expr", "`price` * `quantity`");
            expectedCustomProperties.put("schema.4.data-type", "DOUBLE");
            assertThat(tableInfo.getCustomProperties().toMap()).isEqualTo(expectedCustomProperties);
            assertThat(tableInfo.getNumBuckets()).isEqualTo(2);
        }
    }

    @Test
    void testAlterTableWatermark() throws Exception {
        String tableName = tableNames.tableName("test_watermark_table");
        ObjectPath tablePath = new ObjectPath(DEFAULT_DB, tableName);

        // 1. create table without watermark
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE %s ("
                                + "  id BIGINT,"
                                + "  ts TIMESTAMP(3),"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ")",
                        tableName));

        CatalogTable table = (CatalogTable) catalog.getTable(tablePath);
        assertThat(table.getUnresolvedSchema().getWatermarkSpecs()).isEmpty();

        // 2. add watermark
        tEnv.executeSql(
                String.format(
                        "ALTER TABLE %s ADD WATERMARK FOR ts AS ts - INTERVAL '10' SECOND",
                        tableName));

        table = (CatalogTable) catalog.getTable(tablePath);
        List<Schema.UnresolvedWatermarkSpec> watermarks =
                table.getUnresolvedSchema().getWatermarkSpecs();
        assertThat(watermarks).hasSize(1);
        assertThat(watermarks.get(0).getColumnName()).isEqualTo("ts");
        assertThat(watermarks.get(0).getWatermarkExpression().asSummaryString())
                .contains("INTERVAL '10' SECOND");

        // 3. modify watermark
        tEnv.executeSql(
                String.format(
                        "ALTER TABLE %s MODIFY WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
                        tableName));

        table = (CatalogTable) catalog.getTable(tablePath);
        watermarks = table.getUnresolvedSchema().getWatermarkSpecs();
        assertThat(watermarks).hasSize(1);
        assertThat(watermarks.get(0).getColumnName()).isEqualTo("ts");
        String modifySummary = watermarks.get(0).getWatermarkExpression().asSummaryString();
        assertThat(modifySummary)
                .contains("INTERVAL '5' SECOND")
                .doesNotContain("INTERVAL '10' SECOND");

        // 4. drop watermark
        tEnv.executeSql(String.format("ALTER TABLE %s DROP WATERMARK", tableName));

        table = (CatalogTable) catalog.getTable(tablePath);
        assertThat(table.getUnresolvedSchema().getWatermarkSpecs()).isEmpty();

        // 5. add watermark again and verify persistence
        tEnv.executeSql(
                String.format(
                        "ALTER TABLE %s ADD WATERMARK FOR ts AS ts - INTERVAL '15' SECOND",
                        tableName));

        CatalogTable reloadedTable = (CatalogTable) catalog.getTable(tablePath);
        List<Schema.UnresolvedWatermarkSpec> reloadedWatermarks =
                reloadedTable.getUnresolvedSchema().getWatermarkSpecs();

        assertThat(reloadedWatermarks).hasSize(1);
        assertThat(reloadedWatermarks.get(0).getColumnName()).isEqualTo("ts");
        assertThat(reloadedWatermarks.get(0).getWatermarkExpression().asSummaryString())
                .contains("INTERVAL '15' SECOND");
    }

    @Test
    void testCreateWithUnSupportDataType() {
        // create a table with varchar datatype
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_table_unsupported (a varchar(10))"))
                .cause()
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unsupported data type: VARCHAR(10)");

        // create a table with varbinary datatype
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_table_unsupported (a varbinary(10))"))
                .cause()
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unsupported data type: VARBINARY(10)");

        // create a table with multiset datatype
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "create table test_table_unsupported (a multiset<int>)"))
                .cause()
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unsupported data type: MULTISET<INT>");
    }

    @Test
    void testCreateDatabase() {
        tEnv.executeSql("create database test_db");
        List<Row> databases =
                CollectionUtil.iteratorToList(tEnv.executeSql("show databases").collect());

        assertThat(databases.stream().map(Row::toString).collect(Collectors.toList()))
                .containsExactlyInAnyOrderElementsOf(
                        Arrays.asList(String.format("+I[%s]", DEFAULT_DB), "+I[test_db]"));
        tEnv.executeSql("drop database test_db");
        databases = CollectionUtil.iteratorToList(tEnv.executeSql("show databases").collect());
        assertThat(databases.toString()).isEqualTo(String.format("[+I[%s]]", DEFAULT_DB));
    }

    @Test
    void testAlterDatabase() throws Exception {
        String dbName = "test_alter_db";
        // Create database with initial properties
        tEnv.executeSql(
                String.format(
                        "create database %s comment 'initial comment' with ('key1' = 'value1', 'key2' = 'value2')",
                        dbName));

        // Verify initial state
        CatalogDatabase currentDb = catalog.getDatabase(dbName);
        assertThat(currentDb.getProperties()).containsEntry("key1", "value1");
        assertThat(currentDb.getProperties()).containsEntry("key2", "value2");
        assertThat(currentDb.getComment()).isEqualTo("initial comment");

        // Alter database: add new property and update existing property
        String alterSql1 =
                "alter database " + dbName + " set ('key3' = 'value3', 'key1' = 'updated_value1')";
        tEnv.executeSql(alterSql1);

        // Verify first alteration
        CatalogDatabase alteredDb1 = catalog.getDatabase(dbName);
        assertThat(alteredDb1.getProperties()).containsEntry("key1", "updated_value1");
        assertThat(alteredDb1.getProperties()).containsEntry("key2", "value2");
        assertThat(alteredDb1.getProperties()).containsEntry("key3", "value3");
        assertThat(alteredDb1.getComment()).isEqualTo("initial comment");

        // Drop database for cleanup
        tEnv.executeSql("drop database " + dbName);
    }

    @Test
    void testFactoryCannotFindForCreateTemporaryTable() {
        // create fluss temporary table is not supported
        tEnv.executeSql(
                "create temporary table test_temp_table (a int, b int)"
                        + " with ('connector' = 'fluss', 'bootstrap.servers' = 'localhost:9092')");
        assertThatThrownBy(() -> tEnv.executeSql("insert into test_temp_table values (1, 2)"))
                .cause()
                .isInstanceOf(ValidationException.class)
                .hasMessage("Cannot discover a connector using option: 'connector'='fluss'");
    }

    @Test
    void testFactoryCannotFindForCreateCatalogTable() {
        // create fluss table under non-fluss catalog is not supported
        tEnv.executeSql("use catalog " + TableConfigOptions.TABLE_CATALOG_NAME.defaultValue());
        tEnv.executeSql(
                "create table test_catalog_table (a int, b int)"
                        + " with ('connector' = 'fluss', 'bootstrap.servers' = 'localhost:9092')");
        assertThatThrownBy(() -> tEnv.executeSql("insert into test_catalog_table values (1, 2)"))
                .cause()
                .isInstanceOf(ValidationException.class)
                .hasMessage("Cannot discover a connector using option: 'connector'='fluss'");
    }

    @Test
    void testCreateTableWithUnknownOptions() {
        // create fluss table with unknown table.* options is invalid
        assertThatThrownBy(
                        () -> {
                            tEnv.executeSql(
                                    "create table test_table_unknown_options (a int, b int)"
                                            + " with ('connector' = 'fluss', 'bootstrap.servers' = 'localhost:9092', "
                                            + "'table.unknown.option' = 'table-unknown-val')");
                        })
                .hasRootCauseInstanceOf(InvalidConfigException.class)
                .hasRootCauseMessage(
                        "'table.unknown.option' is not a recognized Fluss table property in the current cluster version. "
                                + "You may be using an older Fluss cluster that does not support this property.");

        // create fluss table with unknown client.* options is ok
        tEnv.executeSql(
                "create table test_table_unknown_options (a int, b int)"
                        + " with ('connector' = 'fluss', 'bootstrap.servers' = 'localhost:9092', 'client.unknown.option' = 'client-unknown-val')");

        // test table as source
        String sourcePlan = tEnv.explainSql("select * from test_table_unknown_options");
        assertThat(sourcePlan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, fluss, test_table_unknown_options]], fields=[a, b])");

        // test table as sink
        String sinkPlan = tEnv.explainSql("insert into test_table_unknown_options values (1, 2)");
        assertThat(sinkPlan)
                .contains(
                        "Sink(table=[testcatalog.fluss.test_table_unknown_options], fields=[EXPR$0, EXPR$1])");

        // create fluss table with other invalid unknown option
        tEnv.executeSql(
                "create table test_table_other_unknown_options (a int, b int)"
                        + " with ('connector' = 'fluss', 'bootstrap.servers' = 'localhost:9092', 'other.unknown.option' = 'other-unknown-val')");

        // test table with unknown option as source
        tEnv.explainSql("select * from test_table_other_unknown_options");

        // test table with unknown option as sink
        tEnv.explainSql("insert into test_table_other_unknown_options values (1, 2)");
    }

    @Test
    void testAuthentication() throws Exception {
        String clientListenerName = "CLIENT";
        Configuration serverConfig = new Configuration();
        serverConfig.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), "CLIENT:sasl");
        serverConfig.setString("security.sasl.enabled.mechanisms", "plain");
        serverConfig.setString(
                "security.sasl.plain.jaas.config",
                "org.apache.fluss.security.auth.sasl.plain.PlainLoginModule required "
                        + "    user_root=\"password\" "
                        + "    user_guest=\"password2\";");
        serverConfig.setString(ConfigOptions.SUPER_USERS.key(), "USER:root");
        FlussClusterExtension flussClusterExtension =
                FlussClusterExtension.builder()
                        .setCoordinatorServerListeners(
                                String.format(
                                        "%s://localhost:0, %s://localhost:0",
                                        DEFAULT_LISTENER_NAME, clientListenerName))
                        .setTabletServerListeners(
                                String.format(
                                        "%s://localhost:0, %s://localhost:0",
                                        DEFAULT_LISTENER_NAME, clientListenerName))
                        .setClusterConf(serverConfig)
                        .build();
        Catalog authenticateCatalog = null;
        try {
            flussClusterExtension.start();
            ServerNode coordinatorServerNode =
                    flussClusterExtension.getCoordinatorServerNode(clientListenerName);
            String bootstrapServers =
                    String.format(
                            "%s:%d", coordinatorServerNode.host(), coordinatorServerNode.port());
            authenticateCatalog =
                    new FlinkCatalog(
                            CATALOG_NAME,
                            DEFAULT_DB,
                            bootstrapServers,
                            Thread.currentThread().getContextClassLoader(),
                            Collections.emptyMap(),
                            Collections::emptyMap);
            Catalog finalAuthenticateCatalog = authenticateCatalog;
            assertThatThrownBy(finalAuthenticateCatalog::open)
                    .cause()
                    .hasMessageContaining(
                            "The connection has not completed authentication yet. This may be caused by a missing or incorrect configuration of 'client.security.protocol' on the client side.");

            Map<String, String> clientConfig = new HashMap<>();
            clientConfig.put(ConfigOptions.CLIENT_SECURITY_PROTOCOL.key(), "sasl");
            clientConfig.put(ConfigOptions.CLIENT_SASL_MECHANISM.key(), "plain");
            clientConfig.put("client.security.sasl.username", "root");
            clientConfig.put("client.security.sasl.password", "password");
            authenticateCatalog =
                    new FlinkCatalog(
                            CATALOG_NAME,
                            DEFAULT_DB,
                            bootstrapServers,
                            Thread.currentThread().getContextClassLoader(),
                            clientConfig,
                            Collections::emptyMap);
            authenticateCatalog.open();
            assertThat(authenticateCatalog.listDatabases())
                    .containsExactlyInAnyOrderElementsOf(Collections.singletonList(DEFAULT_DB));

        } finally {
            if (authenticateCatalog != null) {
                authenticateCatalog.close();
            }
            flussClusterExtension.close();
        }
    }

    @Test
    void testCreateCatalogWithUnexistedDatabase() {
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        String.format(
                                                "create catalog test_non_exist_database_catalog with ('type' = 'fluss', '%s' = '%s', 'default-database' = 'non-exist')",
                                                BOOTSTRAP_SERVERS.key(),
                                                FLUSS_CLUSTER_EXTENSION.getBootstrapServers())))
                .rootCause()
                .isExactlyInstanceOf(CatalogException.class)
                .hasMessage(
                        "The configured default-database 'non-exist' does not exist in the Fluss cluster.");
    }

    @Test
    void testBitmapFunctionFailsForFullyQualifiedNonexistentDatabase() {
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "SELECT "
                                                + CATALOG_NAME
                                                + ".nonexistent_db.rb_build(ARRAY[1,2])"))
                .hasMessageContaining("No match found for function signature");
    }

    @Test
    void testCreateCatalogWithLakeProperties() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("paimon.jdbc.password", "pass");
        tEnv.executeSql(
                String.format(
                        "create catalog test_catalog_with_lake_properties with ('type' = 'fluss', '%s' = '%s', 'paimon.jdbc.password' = 'pass')",
                        BOOTSTRAP_SERVERS.key(), FLUSS_CLUSTER_EXTENSION.getBootstrapServers()));
        FlinkCatalog catalog =
                (FlinkCatalog) tEnv.getCatalog("test_catalog_with_lake_properties").get();

        assertOptionsEqual(catalog.getLakeCatalogProperties(), properties);

        String ddl =
                "create table test_get_lake_table ("
                        + "a string, "
                        + "b int) "
                        + "with ('bucket.num' = '5', 'table.datalake.enabled' = 'true')";
        tEnv.executeSql(ddl);

        CatalogBaseTable catalogTable =
                catalog.getTable(new ObjectPath(DEFAULT_DB, "test_get_lake_table"));
        assertThat(catalogTable.getOptions())
                .containsEntry("table.datalake.paimon.jdbc.password", "pass");
    }

    @Test
    void testGetChangelogVirtualTable() throws Exception {
        // Create a primary key table
        tEnv.executeSql(
                "CREATE TABLE pk_table_for_changelog ("
                        + "  id INT NOT NULL,"
                        + "  name STRING,"
                        + "  amount BIGINT,"
                        + "  PRIMARY KEY (id, name) NOT ENFORCED"
                        + ") PARTITIONED BY (name) "
                        + "WITH ('bucket.num' = '1')");

        // Get the $changelog virtual table via catalog API
        CatalogTable changelogTable =
                (CatalogTable)
                        catalog.getTable(
                                new ObjectPath(DEFAULT_DB, "pk_table_for_changelog$changelog"));

        // Build expected schema: metadata columns + original columns
        Schema expectedSchema =
                Schema.newBuilder()
                        .column("_change_type", DataTypes.STRING().notNull())
                        .column("_log_offset", DataTypes.BIGINT().notNull())
                        .column("_commit_timestamp", DataTypes.TIMESTAMP_LTZ(3).notNull())
                        .column("id", DataTypes.INT().notNull())
                        .column("name", DataTypes.STRING().notNull())
                        .column("amount", DataTypes.BIGINT())
                        .build();

        assertThat(changelogTable.getUnresolvedSchema()).isEqualTo(expectedSchema);
        assertThat(changelogTable.getPartitionKeys()).isEqualTo(Collections.singletonList("name"));

        // Verify options are inherited from base table
        assertThat(changelogTable.getOptions()).containsEntry("bucket.num", "1");

        // Verify $changelog log tables (append-only with insert change type)
        tEnv.executeSql("CREATE TABLE log_table_for_changelog (id INT, name STRING)");

        CatalogTable logChangelogTable =
                (CatalogTable)
                        catalog.getTable(
                                new ObjectPath(DEFAULT_DB, "log_table_for_changelog$changelog"));

        // Log table changelog should have same metadata columns
        Schema expectedLogSchema =
                Schema.newBuilder()
                        .column("_change_type", DataTypes.STRING().notNull())
                        .column("_log_offset", DataTypes.BIGINT().notNull())
                        .column("_commit_timestamp", DataTypes.TIMESTAMP_LTZ(3).notNull())
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();

        assertThat(logChangelogTable.getUnresolvedSchema()).isEqualTo(expectedLogSchema);
    }

    @Test
    void testListPartitionsOnChangelogVirtualTableForPlannerStats() throws Exception {
        // Flink's planner asks Catalog#listPartitions(ObjectPath) when recomputing statistics for
        // partitioned tables. For a $changelog virtual table, the catalog should transparently list
        // the base table's partitions instead of looking up a physical table named
        // '<base>$changelog'.
        tEnv.executeSql(
                "CREATE TABLE partitioned_changelog_for_stats ("
                        + "  id INT NOT NULL,"
                        + "  name STRING,"
                        + "  region STRING NOT NULL,"
                        + "  PRIMARY KEY (id, region) NOT ENFORCED"
                        + ") PARTITIONED BY (region) "
                        + "WITH ('bucket.num' = '1')");

        ObjectPath basePath = new ObjectPath(DEFAULT_DB, "partitioned_changelog_for_stats");
        CatalogPartitionSpec partitionSpec =
                new CatalogPartitionSpec(Collections.singletonMap("region", "us"));
        catalog.createPartition(basePath, partitionSpec, null, false);

        ObjectPath changelogPath =
                new ObjectPath(DEFAULT_DB, "partitioned_changelog_for_stats$changelog");
        assertThat(catalog.listPartitions(changelogPath)).containsExactly(partitionSpec);
    }

    @Test
    void testGetBinlogVirtualTable() throws Exception {
        // Create a primary key table with partition
        tEnv.executeSql(
                "CREATE TABLE pk_table_for_binlog ("
                        + "  id INT NOT NULL,"
                        + "  name STRING NOT NULL,"
                        + "  amount BIGINT,"
                        + "  PRIMARY KEY (id, name) NOT ENFORCED"
                        + ") PARTITIONED BY (name) "
                        + "WITH ('bucket.num' = '1')");

        // Get the $binlog virtual table via catalog API
        CatalogTable binlogTable =
                (CatalogTable)
                        catalog.getTable(new ObjectPath(DEFAULT_DB, "pk_table_for_binlog$binlog"));

        // use string representation for assertion to simplify the unresolved schema comparison
        assertThat(binlogTable.getUnresolvedSchema().toString())
                .isEqualTo(
                        "(\n"
                                + "  `_change_type` STRING NOT NULL,\n"
                                + "  `_log_offset` BIGINT NOT NULL,\n"
                                + "  `_commit_timestamp` TIMESTAMP_LTZ(3) NOT NULL,\n"
                                + "  `before` [ROW<id INT NOT NULL, name STRING NOT NULL, amount BIGINT>],\n"
                                + "  `after` [ROW<id INT NOT NULL, name STRING NOT NULL, amount BIGINT>]\n"
                                + ")");

        // Binlog virtual tables have empty partition keys (columns are nested)
        assertThat(binlogTable.getPartitionKeys()).isEmpty();

        // Partition info is stored as an internal boolean flag
        assertThat(binlogTable.getOptions())
                .containsEntry(FlinkConnectorOptions.INTERNAL_BINLOG_IS_PARTITIONED.key(), "true");

        // Verify options are inherited from base table
        assertThat(binlogTable.getOptions()).containsEntry("bucket.num", "1");

        // Verify $binlog is NOT supported for log tables (no primary key)
        tEnv.executeSql("CREATE TABLE log_table_for_binlog (id INT, name STRING)");

        assertThatThrownBy(
                        () ->
                                catalog.getTable(
                                        new ObjectPath(DEFAULT_DB, "log_table_for_binlog$binlog")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("only supported for primary key tables");
    }

    @Test
    @MultiVersionTest
    void testBucketsVirtualTable() throws Exception {
        String tableName = tableNames.tableName("table_for_buckets");
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        ObjectPath bucketsPath =
                new ObjectPath(DEFAULT_DB, tableName + FlinkCatalog.BUCKETS_TABLE_SUFFIX);
        tEnv.executeSql(
                "CREATE TABLE " + tableName + " (id INT, name STRING) WITH ('bucket.num' = '2')");
        long tableId = catalog.admin.getTableInfo(tablePath).get().getTableId();

        CatalogTable bucketsTable = (CatalogTable) catalog.getTable(bucketsPath);
        Schema expectedSchema =
                Schema.newBuilder()
                        .column("table_path", DataTypes.STRING().notNull())
                        .column("table_id", DataTypes.BIGINT().notNull())
                        .column("partition_id", DataTypes.BIGINT())
                        .column("partition_name", DataTypes.STRING())
                        .column("bucket_id", DataTypes.INT().notNull())
                        .column("leader_id", DataTypes.INT())
                        .column("leader_epoch", DataTypes.INT())
                        .column("bucket_epoch", DataTypes.INT())
                        .column("replicas", DataTypes.ARRAY(DataTypes.INT().notNull()).notNull())
                        .column("isr", DataTypes.ARRAY(DataTypes.INT().notNull()).notNull())
                        .build();
        assertThat(bucketsTable.getUnresolvedSchema()).isEqualTo(expectedSchema);
        assertThat(bucketsTable.getPartitionKeys()).isEmpty();
        assertThat(catalog.tableExists(bucketsPath)).isTrue();
        assertThat(collectRows("DESCRIBE " + tableName + FlinkCatalog.BUCKETS_TABLE_SUFFIX))
                .extracting(row -> row.getField(0))
                .containsExactly(
                        "table_path",
                        "table_id",
                        "partition_id",
                        "partition_name",
                        "bucket_id",
                        "leader_id",
                        "leader_epoch",
                        "bucket_epoch",
                        "replicas",
                        "isr");

        retry(
                Duration.ofMinutes(1),
                () -> {
                    List<Row> rows =
                            collectRows(
                                    "SELECT table_path, table_id, partition_id, partition_name, "
                                            + "bucket_id, leader_id, leader_epoch, bucket_epoch, "
                                            + "replicas, isr FROM "
                                            + tableName
                                            + FlinkCatalog.BUCKETS_TABLE_SUFFIX);
                    assertThat(rows).hasSize(2);
                    assertThat(rows)
                            .extracting(row -> row.getField(0))
                            .containsOnly(tablePath.toString());
                    assertThat(rows).extracting(row -> row.getField(1)).containsOnly(tableId);
                    assertThat(rows).extracting(row -> row.getField(2)).containsOnlyNulls();
                    assertThat(rows).extracting(row -> row.getField(3)).containsOnlyNulls();
                    assertThat(rows)
                            .extracting(row -> row.getField(4))
                            .containsExactlyInAnyOrder(0, 1);
                    assertThat(rows)
                            .allSatisfy(
                                    row -> {
                                        assertThat(row.getField(8)).isNotNull();
                                        assertThat(row.getField(9)).isNotNull();
                                    });
                });

        String partitionedTableName = tableNames.tableName("partitioned_table_for_buckets");
        tEnv.executeSql(
                "CREATE TABLE "
                        + partitionedTableName
                        + " (id INT, region STRING, dt STRING) "
                        + "PARTITIONED BY (region, dt) WITH ('bucket.num' = '2')");
        tEnv.executeSql(
                "ALTER TABLE "
                        + partitionedTableName
                        + " ADD PARTITION (region = 'cn', dt = '2026-09-15')");
        tEnv.executeSql(
                "ALTER TABLE "
                        + partitionedTableName
                        + " ADD PARTITION (region = 'cn', dt = '2026-09-16')");

        retry(
                Duration.ofMinutes(1),
                () -> {
                    List<Row> rows =
                            collectRows(
                                    "SELECT partition_name, bucket_id FROM "
                                            + partitionedTableName
                                            + FlinkCatalog.BUCKETS_TABLE_SUFFIX
                                            + " WHERE partition_name = 'cn$2026-09-16'");
                    assertThat(rows).hasSize(2);
                    assertThat(rows)
                            .extracting(row -> row.getField(0))
                            .containsOnly("cn$2026-09-16");
                    assertThat(rows)
                            .extracting(row -> row.getField(1))
                            .containsExactlyInAnyOrder(0, 1);
                });

        assertThatThrownBy(
                        () -> catalog.getTable(new ObjectPath(DEFAULT_DB, "missing_table$buckets")))
                .isInstanceOf(TableNotExistException.class);
        assertThatThrownBy(() -> catalog.dropTable(bucketsPath, false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only virtual table");
    }

    private List<Row> collectRows(String sql) throws Exception {
        try (CloseableIterator<Row> rows = tEnv.executeSql(sql).collect()) {
            return CollectionUtil.iteratorToList(rows);
        }
    }

    /**
     * Before Flink 2.1, the {@link Schema} did not include an index field. Starting from Flink 2.1,
     * Flink introduced the concept of an index, and in Fluss, the primary key is considered as an
     * index.
     */
    protected void addDefaultIndexKey(Schema.Builder schemaBuilder) {}

    protected static void assertOptionsEqual(
            Map<String, String> actualOptions, Map<String, String> expectedOptions) {
        actualOptions.remove(ConfigOptions.BOOTSTRAP_SERVERS.key());
        actualOptions.remove(ConfigOptions.TABLE_REPLICATION_FACTOR.key());
        actualOptions.remove(ConfigOptions.TABLE_KV_FORMAT_VERSION.key());
        actualOptions.remove(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key());
        assertThat(actualOptions).isEqualTo(expectedOptions);
    }
}
