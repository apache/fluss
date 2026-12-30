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

package org.apache.fluss.flink.source;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.flink.source.lookup.FlussLookupInputPartitioner;
import org.apache.fluss.flink.source.lookup.LookupNormalizer;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.utils.clock.ManualClock;

import org.apache.commons.lang3.RandomUtils;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.util.AbstractTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertQueryResultExactOrder;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectBatchRows;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsUntilEndWithTimeout;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsWithTimeout;
import static org.apache.fluss.flink.utils.FlinkTestBase.createTableWithIndexes;
import static org.apache.fluss.flink.utils.FlinkTestBase.waitUntilPartitions;
import static org.apache.fluss.flink.utils.FlinkTestBase.writeRows;
import static org.apache.fluss.flink.utils.FlinkTestBase.writeRowsToPartition;
import static org.apache.fluss.server.testutils.FlussClusterExtension.BUILTIN_DATABASE;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.Assumptions.assumeThat;

/** IT case for using flink sql to read fluss table. */
abstract class FlinkTableSourceITCase extends AbstractTestBase {
    protected static final ManualClock CLOCK = new ManualClock();

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(
                            new Configuration()
                                    // not to clean snapshots for test purpose
                                    .set(
                                            ConfigOptions.KV_MAX_RETAINED_SNAPSHOTS,
                                            Integer.MAX_VALUE))
                    .setNumOfTabletServers(3)
                    .setClock(CLOCK)
                    .build();

    static final String CATALOG_NAME = "testcatalog";
    static final String DEFAULT_DB = "defaultdb";
    private final TestTableNames tableNames = new TestTableNames();

    private final String scopedCombinedFiltersTable =
            tableNames.tableName("combined_filters_table");
    private final String scopedWatermarkUpdates = tableNames.tableName("watermark_updates");

    protected StreamExecutionEnvironment execEnv;
    protected StreamTableEnvironment tEnv;
    protected static Connection conn;
    protected static Admin admin;

    protected static Configuration clientConf;
    protected static String bootstrapServers;

    @BeforeAll
    protected static void beforeAll() {
        clientConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        bootstrapServers = FLUSS_CLUSTER_EXTENSION.getBootstrapServers();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();
    }

    @BeforeEach
    void before() {
        // initialize env and table env
        execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        tEnv = StreamTableEnvironment.create(execEnv, EnvironmentSettings.inStreamingMode());

        // initialize catalog and database
        String bootstrapServers = String.join(",", clientConf.get(ConfigOptions.BOOTSTRAP_SERVERS));
        tEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME, ConfigOptions.BOOTSTRAP_SERVERS.key(), bootstrapServers));
        tEnv.executeSql("use catalog " + CATALOG_NAME);
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 4);
        tEnv.executeSql("create database " + DEFAULT_DB);
        tEnv.useDatabase(DEFAULT_DB);
    }

    @AfterEach
    void after() {
        tEnv.useDatabase(BUILTIN_DATABASE);
        tEnv.executeSql(String.format("drop database %s cascade", DEFAULT_DB));
    }

    @Test
    @MultiVersionTest
    public void testCreateTableLike() throws Exception {
        tEnv.executeSql(
                        "CREATE TEMPORARY TABLE Orders (\n"
                                + "a int not null primary key not enforced, "
                                + "b varchar"
                                + ") WITH ( \n"
                                + "    'connector' = 'datagen',\n"
                                + "    'rows-per-second' = '10'"
                                + ");")
                .await();
        tEnv.executeSql("create table like_test LIKE Orders (EXCLUDING OPTIONS)").await();
        TablePath tablePath = TablePath.of(DEFAULT_DB, "like_test");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");

        assertResultsIgnoreOrder(
                tEnv.executeSql("select * from like_test").collect(), expectedRows, true);
    }

    @Test
    void testPkTableReadOnlySnapshot() throws Exception {
        tEnv.executeSql(
                "create table read_snapshot_test (a int not null primary key not enforced, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "read_snapshot_test");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, false);

        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");

        assertResultsIgnoreOrder(
                tEnv.executeSql(
                                // the options is just used to check option with prefix 'client.fs'
                                // should
                                // pass Flink validation
                                "select * from read_snapshot_test /*+ OPTIONS('client.fs.oss.endpoint' = 'test') */")
                        .collect(),
                expectedRows,
                true);
    }

    @Test
    void testNonPkTableRead() throws Exception {
        tEnv.executeSql("create table non_pk_table_test (a int, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "non_pk_table_test");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, true);

        List<String> expected = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");
        assertQueryResultExactOrder(tEnv, "select * from non_pk_table_test", expected);
    }

    @Test
    @MultiVersionTest
    void testCommitOffsetsOnCheckpoint() throws Exception {
        String tableName = tableNames.tableName("commit_offsets_on_checkpoint");
        String groupId = tableName;
        tEnv.executeSql(
                String.format(
                        "create table %s (id int, name varchar) with ("
                                + "'bucket.num' = '1', "
                                + "'client.consumer.group.id' = '%s', "
                                + "'client.consumer.auto-commit.interval' = '0ms')",
                        tableName, groupId));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        TableBucket bucket = new TableBucket(admin.getTableInfo(tablePath).get().getTableId(), 0);
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(admin.listConsumerGroupOffsets(groupId))
                                .succeedsWithin(Duration.ofSeconds(10))
                                .isEqualTo(Collections.emptyMap()));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(
                                        admin.alterConsumerGroupOffsets(
                                                        groupId,
                                                        Collections.singletonMap(
                                                                bucket, new OffsetMetadata(0L)))
                                                .all())
                                .succeedsWithin(Duration.ofSeconds(10)));
        writeRows(conn, tablePath, Arrays.asList(row(1, "one"), row(2, "two")), true);

        execEnv.enableCheckpointing(100);
        try (CloseableIterator<Row> results =
                tEnv.executeSql("select * from " + tableName).collect()) {
            assertThat(collectRowsWithTimeout(results, 2, false))
                    .containsExactly("+I[1, one]", "+I[2, two]");
            retry(
                    Duration.ofMinutes(1),
                    () ->
                            assertThat(
                                            admin.listConsumerGroupOffsets(
                                                    groupId, Collections.singleton(bucket)))
                                    .succeedsWithin(Duration.ofSeconds(10))
                                    .isEqualTo(
                                            Collections.singletonMap(
                                                    bucket, new OffsetMetadata(2L))));
        }

        // Start a fresh job from the committed group offset, without restoring Flink state.
        writeRows(conn, tablePath, Collections.singletonList(row(3, "three")), true);
        try (CloseableIterator<Row> resumedResults =
                tEnv.executeSql(
                                "select * from "
                                        + tableName
                                        + " /*+ OPTIONS('scan.startup.mode' = 'group-offsets') */")
                        .collect()) {
            assertThat(collectRowsWithTimeout(resumedResults, 1, false))
                    .containsExactly("+I[3, three]");
        }
    }

    @Test
    @MultiVersionTest
    void testBatchQueryDoesNotUpdateConsumerGroupOffsets() throws Exception {
        String tableName = tableNames.tableName("batch_query_group_offsets");
        String groupId = tableName;
        tEnv.executeSql(
                String.format(
                        "create table %s (id int, name varchar) with ("
                                + "'bucket.num' = '1', "
                                + "'client.consumer.group.id' = '%s', "
                                + "'client.consumer.auto-commit.enabled' = 'true', "
                                + "'client.consumer.auto-commit.interval' = '1ms')",
                        tableName, groupId));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        TableBucket bucket = new TableBucket(admin.getTableInfo(tablePath).get().getTableId(), 0);
        // The consumer group coordinator leadership may still be installing when the test
        // starts, so wait for readiness before altering and reading group offsets.
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(admin.listConsumerGroupOffsets(groupId))
                                .succeedsWithin(Duration.ofSeconds(10))
                                .isEqualTo(Collections.emptyMap()));
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(
                                        admin.alterConsumerGroupOffsets(
                                                        groupId,
                                                        Collections.singletonMap(
                                                                bucket, new OffsetMetadata(0L)))
                                                .all())
                                .succeedsWithin(Duration.ofSeconds(10)));
        writeRows(conn, tablePath, Arrays.asList(row(1, "one"), row(2, "two")), true);

        // The runtime mode cannot be changed after a TableEnvironment is created, so use a
        // separate batch environment that points at the same Fluss catalog.
        TableEnvironment batchEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        batchEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME, ConfigOptions.BOOTSTRAP_SERVERS.key(), bootstrapServers));
        batchEnv.executeSql("use catalog " + CATALOG_NAME);
        batchEnv.useDatabase(DEFAULT_DB);
        try (CloseableIterator<Row> results =
                batchEnv.executeSql(
                                "select * from "
                                        + tableName
                                        + " /*+ OPTIONS('scan.startup.mode' = 'group-offsets') */")
                        .collect()) {
            // Drain the bounded result so the job finishes and any wrongly enabled auto-commit
            // gets a chance to run before we assert that the committed offset is unchanged.
            assertThat(collectBatchRows(results)).containsExactly("+I[1, one]", "+I[2, two]");
        }

        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(
                                        admin.listConsumerGroupOffsets(
                                                groupId, Collections.singleton(bucket)))
                                .succeedsWithin(Duration.ofSeconds(10))
                                .isEqualTo(
                                        Collections.singletonMap(bucket, new OffsetMetadata(0L))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"ARROW", "INDEXED"})
    void testAppendTableProjectPushDown(String logFormat) throws Exception {
        String tableName = tableNames.tableName("append_table_project_push_down_" + logFormat);
        tEnv.executeSql(
                String.format(
                        "create table %s (a int, b varchar, c bigint, d int, e int, f bigint) with"
                                + " ('connector' = 'fluss', 'table.log.format' = '%s')",
                        tableName, logFormat));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        List<InternalRow> rows =
                Arrays.asList(
                        row(1, "v1", 100L, 1000, 100, 1000L),
                        row(2, "v2", 200L, 2000, 200, 2000L),
                        row(3, "v3", 300L, 3000, 300, 3000L),
                        row(4, "v4", 400L, 4000, 400, 4000L),
                        row(5, "v5", 500L, 5000, 500, 5000L),
                        row(6, "v6", 600L, 6000, 600, 6000L),
                        row(7, "v7", 700L, 7000, 700, 7000L),
                        row(8, "v8", 800L, 8000, 800, 8000L),
                        row(9, "v9", 900L, 9000, 900, 9000L),
                        row(10, "v10", 1000L, 10000, 1000, 10000L));
        writeRows(conn, tablePath, rows, true);

        // projection + reorder.
        String query = "select b, d, c from " + tableName;
        // make sure the plan has pushed down the projection into source
        assertThat(tEnv.explainSql(query))
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, "
                                + tableName
                                + ", project=[b, d, c]]], fields=[b, d, c])");

        List<String> expected =
                Arrays.asList(
                        "+I[v1, 1000, 100]",
                        "+I[v2, 2000, 200]",
                        "+I[v3, 3000, 300]",
                        "+I[v4, 4000, 400]",
                        "+I[v5, 5000, 500]",
                        "+I[v6, 6000, 600]",
                        "+I[v7, 7000, 700]",
                        "+I[v8, 8000, 800]",
                        "+I[v9, 9000, 900]",
                        "+I[v10, 10000, 1000]");
        assertQueryResultExactOrder(tEnv, query, expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"PK_SNAPSHOT", "PK_LOG", "LOG"})
    void testTableProjectPushDown(String mode) throws Exception {
        boolean isPkTable = mode.startsWith("PK");
        boolean testPkLog = mode.equals("PK_LOG");
        String tableName = tableNames.tableName("table_" + mode);
        String pkDDL = isPkTable ? ", primary key (a) not enforced" : "";
        tEnv.executeSql(
                String.format(
                        "create table %s (a int, b varchar, c bigint, d int %s) with ('connector' = 'fluss')",
                        tableName, pkDDL));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        List<InternalRow> rows =
                Arrays.asList(
                        row(1, "v1", 100L, 1000),
                        row(2, "v2", 200L, 2000),
                        row(3, "v3", 300L, 3000),
                        row(4, "v4", 400L, 4000),
                        row(5, "v5", 500L, 5000),
                        row(6, "v6", 600L, 6000),
                        row(7, "v7", 700L, 7000),
                        row(8, "v8", 800L, 8000),
                        row(9, "v9", 900L, 9000),
                        row(10, "v10", 1000L, 10000));

        if (isPkTable) {
            if (!testPkLog) {
                // write records and wait snapshot before collect job start,
                // to make sure reading from kv snapshot
                writeRows(conn, tablePath, rows, false);
                FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(TablePath.of(DEFAULT_DB, tableName));
            }
        } else {
            writeRows(conn, tablePath, rows, true);
        }

        String query = "select b, a, c from " + tableName;
        // make sure the plan has pushed down the projection into source
        assertThat(tEnv.explainSql(query))
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, "
                                + tableName
                                + ", project=[b, a, c]]], fields=[b, a, c])");

        List<String> expected =
                Arrays.asList(
                        "+I[v1, 1, 100]",
                        "+I[v2, 2, 200]",
                        "+I[v3, 3, 300]",
                        "+I[v4, 4, 400]",
                        "+I[v5, 5, 500]",
                        "+I[v6, 6, 600]",
                        "+I[v7, 7, 700]",
                        "+I[v8, 8, 800]",
                        "+I[v9, 9, 900]",
                        "+I[v10, 10, 1000]");
        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query).collect();
        if (testPkLog) {
            // delay the write after collect job start,
            // to make sure reading from log instead of snapshot
            writeRows(conn, tablePath, rows, false);
        }
        int expectRecords = expected.size();
        List<String> actual = collectRowsWithTimeout(rowIter, expectRecords);
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ARROW", "COMPACTED"})
    void testFilterUnchangedUpdatesWithAndWithoutProjection(String logFormat) throws Exception {
        String tableName = tableNames.tableName("projected_updates");
        tEnv.executeSql(
                "CREATE TABLE "
                        + tableName
                        + " (a INT PRIMARY KEY NOT ENFORCED, b MAP<BYTES, INT>, c INT) WITH ("
                        + "'bucket.num' = '1', 'table.log.format' = '"
                        + logFormat
                        + "')");
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        GenericMap oneEntry = GenericMap.of(new byte[] {1}, 10);
        GenericMap twoEntries = GenericMap.of(new byte[] {1}, 10, new byte[] {2}, 20);
        writeRows(
                conn,
                tablePath,
                Arrays.asList(
                        row(1, oneEntry, 10),
                        row(1, oneEntry, 10),
                        row(1, oneEntry, 20),
                        row(1, null, 30),
                        row(1, null, 40),
                        row(1, twoEntries, 50),
                        row(1, twoEntries, 60)),
                false);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.delete(row(1, twoEntries, 60));
            writer.flush();
        }
        String source =
                tableName
                        + " /*+ OPTIONS('scan.startup.mode' = 'earliest', "
                        + "'scan.bounded.mode' = 'latest-offset', "
                        + "'scan.filter-unchanged-row.enabled' = 'true', "
                        + "'client.scanner.log.max-poll-records' = '1') */";
        try (CloseableIterator<Row> rows =
                tEnv.executeSql("SELECT CARDINALITY(b), a FROM " + source).collect()) {
            assertThat(collectBatchRows(rows))
                    .containsExactly(
                            "+I[1, 1]",
                            "-U[1, 1]",
                            "+U[null, 1]",
                            "-U[null, 1]",
                            "+U[2, 1]",
                            "-D[2, 1]");
        }

        // Reading all columns must retain changes to c but skip the identical update.
        try (CloseableIterator<Row> rows = tEnv.executeSql("SELECT * FROM " + source).collect()) {
            assertThat(rows)
                    .toIterable()
                    .extracting(Row::getKind, row -> row.getField(2))
                    .containsExactly(
                            tuple(RowKind.INSERT, 10),
                            tuple(RowKind.UPDATE_BEFORE, 10),
                            tuple(RowKind.UPDATE_AFTER, 20),
                            tuple(RowKind.UPDATE_BEFORE, 20),
                            tuple(RowKind.UPDATE_AFTER, 30),
                            tuple(RowKind.UPDATE_BEFORE, 30),
                            tuple(RowKind.UPDATE_AFTER, 40),
                            tuple(RowKind.UPDATE_BEFORE, 40),
                            tuple(RowKind.UPDATE_AFTER, 50),
                            tuple(RowKind.UPDATE_BEFORE, 50),
                            tuple(RowKind.UPDATE_AFTER, 60),
                            tuple(RowKind.DELETE, 60));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ARROW", "COMPACTED"})
    void testFilterUnchangedUpdatesWhenColumnAddedAfterPlanning(String logFormat) throws Exception {
        String tableName = tableNames.tableName("evolved_updates");
        tEnv.executeSql(
                "CREATE TABLE "
                        + tableName
                        + " (id INT PRIMARY KEY NOT ENFORCED, name STRING) WITH ("
                        + "'bucket.num' = '1', 'table.log.format' = '"
                        + logFormat
                        + "')");
        String query =
                "SELECT * FROM "
                        + tableName
                        + " /*+ OPTIONS('scan.startup.mode' = 'earliest', "
                        + "'scan.bounded.mode' = 'latest-offset', "
                        + "'scan.filter-unchanged-row.enabled' = 'true') */";

        // Plan SELECT * with two columns, but open the reader after the third column is added.
        DataStream<Row> stream = tEnv.toChangelogStream(tEnv.sqlQuery(query));
        tEnv.executeSql("ALTER TABLE " + tableName + " ADD age INT").await();
        writeRows(
                conn,
                TablePath.of(DEFAULT_DB, tableName),
                Arrays.asList(row(1, "v1", 10), row(1, "v1", 20), row(1, "v2", 20)),
                false);

        assertThat(collectRowsUntilEndWithTimeout(stream.executeAndCollect()))
                .containsExactly("+I[1, v1]", "-U[1, v1]", "+U[1, v2]");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectedUpdatesWithPushedDownWatermark(boolean skipUnchangedUpdates)
            throws Exception {
        tEnv.executeSql(
                ("CREATE TABLE "
                        + scopedWatermarkUpdates
                        + " (id INT PRIMARY KEY NOT ENFORCED, ts TIMESTAMP(3), "
                        + "v INT, WATERMARK FOR ts AS ts) WITH ('bucket.num' = '1')"));
        LocalDateTime ts = LocalDateTime.of(2025, 1, 1, 12, 0);
        TimestampNtz timestamp = TimestampNtz.fromLocalDateTime(ts);
        writeRows(
                conn,
                TablePath.of(DEFAULT_DB, scopedWatermarkUpdates),
                Arrays.asList(
                        row(1, timestamp, 10),
                        row(1, timestamp, 20),
                        row(1, TimestampNtz.fromLocalDateTime(ts.plusMinutes(1)), 20)),
                false);
        String query =
                ("SELECT id, ts FROM "
                                + scopedWatermarkUpdates
                                + " /*+ OPTIONS('scan.startup.mode' = 'earliest', "
                                + "'scan.bounded.mode' = 'latest-offset'")
                        + (skipUnchangedUpdates
                                ? ", 'scan.filter-unchanged-row.enabled' = 'true'"
                                : "")
                        + ") */";
        assertThat(tEnv.explainSql(query)).contains("watermark=[");
        List<String> expected = new ArrayList<>();
        expected.add("+I[1, " + ts + "]");
        if (!skipUnchangedUpdates) {
            expected.add("-U[1, " + ts + "]");
            expected.add("+U[1, " + ts + "]");
        }
        expected.add("-U[1, " + ts + "]");
        expected.add("+U[1, " + ts.plusMinutes(1) + "]");
        try (CloseableIterator<Row> rows = tEnv.executeSql(query).collect()) {
            assertThat(collectBatchRows(rows)).containsExactlyElementsOf(expected);
        }
    }

    @Test
    void testPkTableReadMixSnapshotAndLog() throws Exception {
        tEnv.executeSql(
                "create table mix_snapshot_log_test (a int not null primary key not enforced, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "mix_snapshot_log_test");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, false);

        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");

        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from mix_snapshot_log_test").collect();
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // now, we put rows to the table again, should read the log
        expectedRows =
                Arrays.asList(
                        "-U[1, v1]",
                        "+U[1, v1]",
                        "-U[2, v2]",
                        "+U[2, v2]",
                        "-U[3, v3]",
                        "+U[3, v3]");
        writeRows(conn, tablePath, rows, false);
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testPkTableReadWithKvSnapshotLease() throws Exception {
        tEnv.executeSql(
                "create table pk_table_with_kv_snapshot_lease (a int not null primary key not enforced, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pk_table_with_kv_snapshot_lease");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, false);

        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        // enable checkpoint to make sure the kv snapshot lease will be cleared.
        execEnv.enableCheckpointing(100);

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from pk_table_with_kv_snapshot_lease").collect();
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // now, we put rows to the table again, should read the log
        expectedRows =
                Arrays.asList(
                        "-U[1, v1]",
                        "+U[1, v1]",
                        "-U[2, v2]",
                        "+U[2, v2]",
                        "-U[3, v3]",
                        "+U[3, v3]");
        writeRows(conn, tablePath, rows, false);
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        // check lease will be dropped after job finished.
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(zkClient.getKvSnapshotLeasesList().isEmpty()).isTrue());
    }

    @Test
    void testReadWithKvSnapshotLeaseNoCheckpoint() throws Exception {
        tEnv.executeSql(
                "create table pk_table_with_kv_snapshot_lease2 (a int not null primary key not enforced, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "pk_table_with_kv_snapshot_lease2");

        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        // write records
        writeRows(conn, tablePath, rows, false);

        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from pk_table_with_kv_snapshot_lease2").collect();
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        // check lease will be dropped after job finished.
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(zkClient.getKvSnapshotLeasesList().isEmpty()).isTrue());
    }

    // -------------------------------------------------------------------------------------
    // Fluss scan start mode tests
    // -------------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReadLogTableWithDifferentScanStartupMode(boolean isPartitioned) throws Exception {
        String tableName =
                tableNames.tableName("tab1_" + (isPartitioned ? "partitioned" : "non_partitioned"));
        String partitionName = null;
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        if (!isPartitioned) {
            tEnv.executeSql(
                    String.format(
                            "create table %s (a int, b varchar, c bigint, d int ) "
                                    + "with ('connector' = 'fluss')",
                            tableName));
        } else {
            tEnv.executeSql(
                    String.format(
                            "create table %s ("
                                    + "a int, b varchar, c bigint, d int, p varchar"
                                    + ") partitioned by (p) "
                                    + "with ("
                                    + "'connector' = 'fluss',"
                                    + "'table.auto-partition.enabled' = 'true',"
                                    + "'table.auto-partition.time-unit' = 'year',"
                                    + "'table.auto-partition.num-precreate' = '1')",
                            tableName));
            Map<Long, String> partitionNameById =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath, 1);
            // just pick one partition
            partitionName = partitionNameById.values().iterator().next();
        }
        List<InternalRow> rows1 =
                Arrays.asList(
                        rowWithPartition(new Object[] {1, "v1", 100L, 1000}, partitionName),
                        rowWithPartition(new Object[] {2, "v2", 200L, 2000}, partitionName),
                        rowWithPartition(new Object[] {3, "v3", 300L, 3000}, partitionName),
                        rowWithPartition(new Object[] {4, "v4", 400L, 4000}, partitionName),
                        rowWithPartition(new Object[] {5, "v5", 500L, 5000}, partitionName));

        writeRows(conn, tablePath, rows1, true);
        CLOCK.advanceTime(Duration.ofMillis(100L));
        long timestamp = CLOCK.milliseconds();

        List<InternalRow> rows2 =
                Arrays.asList(
                        rowWithPartition(new Object[] {6, "v6", 600L, 6000}, partitionName),
                        rowWithPartition(new Object[] {7, "v7", 700L, 7000}, partitionName),
                        rowWithPartition(new Object[] {8, "v8", 800L, 8000}, partitionName),
                        rowWithPartition(new Object[] {9, "v9", 900L, 9000}, partitionName),
                        rowWithPartition(new Object[] {10, "v10", 1000L, 10000}, partitionName));
        // for second batch, we don't wait snapshot finish.
        writeRows(conn, tablePath, rows2, true);

        // 1. read log table with scan.startup.mode='full'
        String options = " /*+ OPTIONS('scan.startup.mode' = 'full') */";
        String query = "select a, b, c, d from " + tableName + options;
        List<String> expected =
                Arrays.asList(
                        "+I[1, v1, 100, 1000]",
                        "+I[2, v2, 200, 2000]",
                        "+I[3, v3, 300, 3000]",
                        "+I[4, v4, 400, 4000]",
                        "+I[5, v5, 500, 5000]",
                        "+I[6, v6, 600, 6000]",
                        "+I[7, v7, 700, 7000]",
                        "+I[8, v8, 800, 8000]",
                        "+I[9, v9, 900, 9000]",
                        "+I[10, v10, 1000, 10000]");
        assertQueryResultExactOrder(tEnv, query, expected);

        // 2. read kv table with scan.startup.mode='earliest'
        options = " /*+ OPTIONS('scan.startup.mode' = 'earliest') */";
        query = "select a, b, c, d from " + tableName + options;
        assertQueryResultExactOrder(tEnv, query, expected);

        // 3. read log table with scan.startup.mode='timestamp'
        expected =
                Arrays.asList(
                        "+I[6, v6, 600, 6000]",
                        "+I[7, v7, 700, 7000]",
                        "+I[8, v8, 800, 8000]",
                        "+I[9, v9, 900, 9000]",
                        "+I[10, v10, 1000, 10000]");
        options =
                String.format(
                        " /*+ OPTIONS('scan.startup.mode' = 'timestamp', 'scan.startup.timestamp' ='%d') */",
                        timestamp);
        query = "select a, b, c, d from " + tableName + options;
        assertQueryResultExactOrder(tEnv, query, expected);
    }

    @Test
    void testReadKvTableWithScanStartupModeEqualsFull() throws Exception {
        tEnv.executeSql(
                "create table read_full_test (a int not null primary key not enforced, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "read_full_test");

        List<InternalRow> rows1 =
                Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"), row(3, "v33"));

        // write records and wait generate snapshot.
        writeRows(conn, tablePath, rows1, false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        List<InternalRow> rows2 = Arrays.asList(row(1, "v11"), row(2, "v22"), row(4, "v4"));

        String options = " /*+ OPTIONS('scan.startup.mode' = 'full') */";
        String query = "select a, b from read_full_test " + options;
        List<String> expected =
                Arrays.asList(
                        "+I[1, v1]",
                        "+I[2, v2]",
                        "+I[3, v33]",
                        "-U[1, v1]",
                        "+U[1, v11]",
                        "-U[2, v2]",
                        "+U[2, v22]",
                        "+I[4, v4]");
        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query).collect();
        int expectRecords = 8;
        // delay to write after collect job start, to make sure reading from log instead of
        // snapshot
        writeRows(conn, tablePath, rows2, false);
        List<String> actual = collectRowsWithTimeout(rowIter, expectRecords);
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    private static Stream<Arguments> readKvTableScanStartupModeArgs() {
        return Stream.of(
                Arguments.of("earliest", true),
                Arguments.of("earliest", false),
                Arguments.of("timestamp", true),
                Arguments.of("timestamp", false));
    }

    @ParameterizedTest
    @MethodSource("readKvTableScanStartupModeArgs")
    void testReadKvTableWithEarliestAndTimestampScanStartupMode(String mode, boolean isPartitioned)
            throws Exception {
        long timestamp = CLOCK.milliseconds();
        String tableName =
                tableNames.tableName(
                        mode + "_test_" + (isPartitioned ? "partitioned" : "non_partitioned"));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        String partitionName = null;
        if (!isPartitioned) {
            tEnv.executeSql(
                    String.format(
                            "create table %s (a int not null primary key not enforced, b varchar)",
                            tableName));
        } else {
            tEnv.executeSql(
                    String.format(
                            "create table %s (a int not null, b varchar, c varchar, primary key (a, c) NOT ENFORCED) partitioned by (c) "
                                    + "with ("
                                    + " 'table.auto-partition.enabled' = 'true',"
                                    + " 'table.auto-partition.time-unit' = 'year',"
                                    + " 'table.auto-partition.num-precreate' = '1')",
                            tableName));
            Map<Long, String> partitionNameById =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath, 1);
            // just pick one partition
            partitionName = partitionNameById.values().iterator().next();
        }

        List<InternalRow> rows1 =
                Arrays.asList(
                        rowWithPartition(new Object[] {1, "v1"}, partitionName),
                        rowWithPartition(new Object[] {2, "v2"}, partitionName),
                        rowWithPartition(new Object[] {3, "v3"}, partitionName),
                        rowWithPartition(new Object[] {3, "v33"}, partitionName));

        // write records and wait generate snapshot.
        writeRows(conn, tablePath, rows1, false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        CLOCK.advanceTime(Duration.ofMillis(100));

        List<InternalRow> rows2 =
                Arrays.asList(
                        rowWithPartition(new Object[] {1, "v11"}, partitionName),
                        rowWithPartition(new Object[] {2, "v22"}, partitionName),
                        rowWithPartition(new Object[] {4, "v4"}, partitionName));
        writeRows(conn, tablePath, rows2, false);
        CLOCK.advanceTime(Duration.ofMillis(100));

        String options =
                String.format(
                        " /*+ OPTIONS('scan.startup.mode' = '%s', 'scan.startup.timestamp' = '%s') */",
                        mode, timestamp);
        String query = "select a, b from " + tableName + options;
        List<String> expected =
                Arrays.asList(
                        "+I[1, v1]",
                        "+I[2, v2]",
                        "+I[3, v3]",
                        "-U[3, v3]",
                        "+U[3, v33]",
                        "-U[1, v1]",
                        "+U[1, v11]",
                        "-U[2, v2]",
                        "+U[2, v22]",
                        "+I[4, v4]");
        assertQueryResultExactOrder(tEnv, query, expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReadPrimaryKeyPartitionedTable(boolean isAutoPartition) throws Exception {
        String tableName =
                tableNames.tableName(
                        "read_primary_key_partitioned_table" + (isAutoPartition ? "_auto" : ""));
        String createTableDdl;
        if (isAutoPartition) {
            createTableDdl =
                    String.format(
                            "create table %s"
                                    + " (a int not null, b varchar, c string, primary key (a, c) NOT ENFORCED) partitioned by (c) "
                                    + "with ('table.auto-partition.enabled' = 'true', 'table.auto-partition.time-unit' = 'year')",
                            tableName);
        } else {
            createTableDdl =
                    String.format(
                            "create table %s"
                                    + " (a int not null, b varchar, c string, primary key (a, c) NOT ENFORCED) partitioned by (c) ",
                            tableName);
        }
        tEnv.executeSql(createTableDdl);
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);

        // write data into partitions and wait snapshot is done
        Map<Long, String> partitionNameById;
        if (isAutoPartition) {
            partitionNameById =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath);
        } else {
            int currentYear = LocalDate.now().getYear();
            tEnv.executeSql(
                    String.format(
                            "alter table %s add partition (c = '%s')", tableName, currentYear));
            partitionNameById =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath, 1);
        }

        List<String> expectedRowValues =
                writeRowsToPartition(conn, tablePath, partitionNameById.values());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        // This test requires dynamically discovering newly created partitions, so
        // 'scan.partition.discovery.interval' needs to be set to 2s (default is 1 minute),
        // otherwise the test may hang for 1 minute.
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                String.format(
                                        "select * from %s /*+ OPTIONS('scan.partition.discovery.interval' = '2s') */",
                                        tableName))
                        .collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, false);
        String partition1 =
                LocalDateTime.now().minusYears(1).format(DateTimeFormatter.ofPattern("yyyy"));
        String partition2 =
                LocalDateTime.now().minusYears(2).format(DateTimeFormatter.ofPattern("yyyy"));

        // then create some new partitions, and write rows to the new partitions
        tEnv.executeSql(
                String.format("alter table %s add partition (c = '%s')", tableName, partition1));
        tEnv.executeSql(
                String.format("alter table %s add partition (c = '%s')", tableName, partition2));
        // write data to the new partitions
        expectedRowValues =
                writeRowsToPartition(conn, tablePath, Arrays.asList(partition1, partition2));
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testLogTableBoundedReadLatestOffset() throws Exception {
        tEnv.executeSql("create table bounded_latest_log_table (a int, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "bounded_latest_log_table");
        writeRows(conn, tablePath, Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3")), true);

        // in streaming execution mode, the bounded source stops at the latest offsets captured
        // at startup and then the job finishes
        try (CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                "select * from bounded_latest_log_table "
                                        + "/*+ OPTIONS('scan.bounded.mode' = 'latest-offset') */")
                        .collect()) {
            assertThat(collectBatchRows(rowIter))
                    .containsExactlyInAnyOrder("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");
        }
    }

    @Test
    void testLogTableBoundedReadTimestampRange() throws Exception {
        tEnv.executeSql("create table bounded_ts_range_log_table (a int, b varchar)");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "bounded_ts_range_log_table");

        writeRows(conn, tablePath, Arrays.asList(row(1, "v1"), row(2, "v2")), true);
        CLOCK.advanceTime(Duration.ofMillis(100));
        long startTimestamp = CLOCK.milliseconds();
        writeRows(conn, tablePath, Arrays.asList(row(3, "v3"), row(4, "v4")), true);
        CLOCK.advanceTime(Duration.ofMillis(100));
        long stopTimestamp = CLOCK.milliseconds();
        writeRows(conn, tablePath, Arrays.asList(row(5, "v5"), row(6, "v6")), true);

        // replay only the records committed in the time range [startTimestamp, stopTimestamp)
        String options =
                String.format(
                        " /*+ OPTIONS('scan.startup.mode' = 'timestamp', "
                                + "'scan.startup.timestamp' = '%d', "
                                + "'scan.bounded.mode' = 'timestamp', "
                                + "'scan.bounded.timestamp' = '%d') */",
                        startTimestamp, stopTimestamp);
        try (CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from bounded_ts_range_log_table" + options).collect()) {
            assertThat(collectBatchRows(rowIter))
                    .containsExactlyInAnyOrder("+I[3, v3]", "+I[4, v4]");
        }
    }

    @Test
    void testPrimaryKeyTableChangelogBoundedRead() throws Exception {
        tEnv.executeSql(
                "create table bounded_pk_changelog_table (a int not null primary key not enforced,"
                        + " b varchar) with ('bucket.num' = '1')");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "bounded_pk_changelog_table");
        writeRows(conn, tablePath, Arrays.asList(row(1, "v1"), row(2, "v2")), false);
        writeRows(conn, tablePath, Arrays.asList(row(1, "v11")), false);

        // read the changelog of the primary key table from the earliest offset up to the latest
        // offsets captured at startup, then the job finishes
        try (CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                "select * from bounded_pk_changelog_table "
                                        + "/*+ OPTIONS('scan.startup.mode' = 'earliest', "
                                        + "'scan.bounded.mode' = 'latest-offset') */")
                        .collect()) {
            assertThat(collectBatchRows(rowIter))
                    .containsExactly("+I[1, v1]", "+I[2, v2]", "-U[1, v1]", "+U[1, v11]");
        }
    }

    @Test
    void testPrimaryKeyTableFullStartupBoundedReadThrows() {
        tEnv.executeSql(
                "create table bounded_pk_full_table "
                        + "(a int not null primary key not enforced, b varchar)");
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "select * from bounded_pk_full_table "
                                                + "/*+ OPTIONS('scan.bounded.mode' = 'latest-offset') */"))
                .hasStackTraceContaining(
                        "'scan.bounded.mode' is not supported for primary key tables in 'full' startup mode");
    }

    @Test
    void testReadTimestampGreaterThanMaxTimestamp() throws Exception {
        tEnv.executeSql("create table timestamp_table (a int, b varchar) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "timestamp_table");

        // write first bath records
        List<InternalRow> rows = Arrays.asList(row(1, "v1"), row(2, "v2"), row(3, "v3"));

        writeRows(conn, tablePath, rows, true);
        CLOCK.advanceTime(Duration.ofMillis(100L));
        // startup time between write first and second batch records.
        long currentTimeMillis = CLOCK.milliseconds();

        // startup timestamp is larger than current time.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "select * from timestamp_table /*+ OPTIONS('scan.startup.mode' = 'timestamp', 'scan.startup.timestamp' = '%s') */ ",
                                                        currentTimeMillis
                                                                + Duration.ofMinutes(5).toMillis()))
                                        .await())
                .hasStackTraceContaining(
                        String.format(
                                "the fetch timestamp %s is larger than the current timestamp",
                                currentTimeMillis + Duration.ofMinutes(5).toMillis()));

        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                String.format(
                                        "select * from timestamp_table /*+ OPTIONS('scan.startup.mode' = 'timestamp', 'scan.startup.timestamp' = '%s') */ ",
                                        currentTimeMillis))
                        .collect();
        CLOCK.advanceTime(Duration.ofMillis(100L));
        // write second batch record.
        rows = Arrays.asList(row(4, "v4"), row(5, "v5"), row(6, "v6"));
        writeRows(conn, tablePath, rows, true);
        List<String> expected = Arrays.asList("+I[4, v4]", "+I[5, v5]", "+I[6, v6]");
        int expectRecords = expected.size();
        List<String> actual = collectRowsWithTimeout(rowIter, expectRecords);
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    // -------------------------------------------------------------------------------------
    // Fluss look source tests
    // -------------------------------------------------------------------------------------

    private static Stream<Arguments> lookupArgs() {
        return Stream.of(
                Arguments.of(Caching.ENABLE_CACHE, false),
                Arguments.of(Caching.DISABLE_CACHE, false),
                Arguments.of(Caching.ENABLE_CACHE, true),
                Arguments.of(Caching.DISABLE_CACHE, true));
    }

    private static Stream<Arguments> secondaryIndexLookupArgs() {
        return Stream.of(
                Arguments.of(Caching.DISABLE_CACHE, false, IndexVisibility.SYNC),
                Arguments.of(Caching.DISABLE_CACHE, true, IndexVisibility.SYNC),
                Arguments.of(Caching.ENABLE_CACHE, false, IndexVisibility.SYNC),
                Arguments.of(Caching.ENABLE_CACHE, true, IndexVisibility.SYNC),
                Arguments.of(Caching.DISABLE_CACHE, false, IndexVisibility.ASYNC));
    }

    @ParameterizedTest
    @MultiVersionTest
    @MethodSource("secondaryIndexLookupArgs")
    void testSecondaryIndexJoin(Caching caching, boolean async, IndexVisibility visibility)
            throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "indexed_orders");
        org.apache.fluss.metadata.Schema schema =
                org.apache.fluss.metadata.Schema.newBuilder()
                        .column("id", org.apache.fluss.types.DataTypes.INT())
                        .column("region", org.apache.fluss.types.DataTypes.INT())
                        .column("user_id", org.apache.fluss.types.DataTypes.INT())
                        .column("status_id", org.apache.fluss.types.DataTypes.INT())
                        .primaryKey("id")
                        .index(
                                "by_user",
                                IndexType.SECONDARY,
                                Arrays.asList("user_id", "region"),
                                visibility,
                                null)
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "id")
                        .customProperty("lookup.async", Boolean.toString(async));
        if (visibility == IndexVisibility.ASYNC) {
            builder.customProperty("lookup.allow-async-index", "true");
        }
        if (caching == Caching.ENABLE_CACHE) {
            builder.customProperty("lookup.cache", "PARTIAL")
                    .customProperty("lookup.partial-cache.max-rows", "1000")
                    .customProperty("lookup.partial-cache.expire-after-write", "10min");
        }
        createTableWithIndexes(FLUSS_CLUSTER_EXTENSION, path, builder.build());
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (int id = 1; id <= 3; id++) {
                writer.upsert(row(id, 7, 8, id == 3 ? 0 : 1)).get();
            }
        }
        if (visibility == IndexVisibility.ASYNC) {
            long mainId = admin.getTableInfo(path).get().getTableId();
            Replica mainReplica =
                    FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(mainId, 0));
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(mainReplica.getAllIndexAckedOffset())
                                    .isEqualTo(mainReplica.getLogHighWatermark()));
        }

        tEnv.executeSql(
                "CREATE TEMPORARY VIEW probes AS SELECT *, PROCTIME() AS proc "
                        + "FROM (VALUES (7, 8, 1), (7, 9, 1)) AS t(r, u, s)");
        String query =
                "SELECT p.u, d.id FROM probes p LEFT JOIN `"
                        + path.getTableName()
                        + "` FOR SYSTEM_TIME AS OF p.proc AS d "
                        + "ON d.region = p.r AND d.user_id = p.u AND d.status_id = p.s";
        try (CloseableIterator<Row> rows = tEnv.executeSql(query).collect()) {
            assertThat(rows)
                    .toIterable()
                    .containsExactlyInAnyOrder(Row.of(8, 1), Row.of(8, 2), Row.of(9, null));
        }
    }

    /** lookup table with one pk, one join condition. */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup1PkTable(Caching caching, boolean async) throws Exception {
        String dim = prepareDimTableAndSourceTable(caching, async, new String[] {"id"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, c, h.name FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.a = h.id",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected =
                Arrays.asList("+I[1, 11, name1]", "+I[2, 2, name2]", "+I[3, 33, name3]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest(name = "bucket.num={0}")
    @MultiVersionTest
    @ValueSource(ints = {1, 3, 8, 10})
    void testLookupCustomShuffle(int numBuckets) throws Exception {
        assumeThat(supportsLookupCustomShuffle()).isTrue();

        int parallelism = 4;
        int numLookupKeys = 100;
        String dim = "lookup_shuffle_" + numBuckets + "_" + RandomUtils.nextInt();
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE %s ("
                                + " id INT NOT NULL,"
                                + " name STRING,"
                                + " PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + " 'bucket.num' = '%d',"
                                + " 'bucket.key' = 'id',"
                                + " 'lookup.async' = 'false')",
                        dim, numBuckets));
        try (Table dimTable = conn.getTable(TablePath.of(DEFAULT_DB, dim))) {
            UpsertWriter writer = dimTable.newUpsert().createWriter();
            for (int id = 0; id < numLookupKeys; id++) {
                writer.upsert(row(id, "name" + id));
            }
            writer.flush();
        }

        int numProbeRows = numLookupKeys * 2;
        RowTypeInfo probeType =
                new RowTypeInfo(
                        new TypeInformation[] {Types.INT, Types.INT},
                        new String[] {"id", "occurrence"});
        DataStream<Row> probeStream =
                execEnv.fromSequence(0, numProbeRows - 1)
                        .setParallelism(parallelism)
                        .map(value -> Row.of((int) (value / 2), (int) (value % 2)))
                        .returns(probeType)
                        .setParallelism(parallelism);
        Schema probeSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("occurrence", DataTypes.INT())
                        .columnByExpression("proc", "PROCTIME()")
                        .build();
        tEnv.createTemporaryView(
                "lookup_shuffle_src", tEnv.fromDataStream(probeStream, probeSchema));

        String query =
                String.format(
                        "SELECT /*+ LOOKUP('table' = 'h', 'shuffle' = 'true') */ "
                                + "src.id, src.occurrence, h.name "
                                + "FROM lookup_shuffle_src AS src JOIN %s "
                                + "FOR SYSTEM_TIME AS OF src.proc AS h ON src.id = h.id",
                        dim);

        assertThat(tEnv.explainSql(query)).contains("shuffle=[true]");
        RowTypeInfo taggedType =
                new RowTypeInfo(
                        new TypeInformation[] {Types.INT, Types.INT, Types.STRING, Types.INT},
                        new String[] {"id", "occurrence", "name", "subtask"});
        DataStream<Row> taggedResults =
                tEnv.toChangelogStream(tEnv.sqlQuery(query))
                        .forward()
                        .map(new LookupSubtaskTagger())
                        .returns(taggedType)
                        .setParallelism(parallelism);

        FlussLookupInputPartitioner expectedPartitioner = createLookupInputPartitioner(numBuckets);
        Map<Integer, Integer> subtaskByLookupKey = new HashMap<>();
        Map<Integer, Integer> subtaskByBucket = new HashMap<>();
        Set<Integer> usedSubtasks = new HashSet<>();
        int resultCount = 0;
        try (CloseableIterator<Row> collected = taggedResults.executeAndCollect()) {
            while (collected.hasNext()) {
                Row result = collected.next();
                int id = (Integer) result.getField(0);
                int actualSubtask = (Integer) result.getField(3);
                int expectedSubtask =
                        expectedPartitioner.partition(GenericRowData.of(id), parallelism);

                assertThat(result.getField(2)).isEqualTo("name" + id);
                assertThat(actualSubtask)
                        .as("id=%d, bucket.num=%d", id, numBuckets)
                        .isEqualTo(expectedSubtask);
                Integer previousSubtask = subtaskByLookupKey.putIfAbsent(id, actualSubtask);
                if (previousSubtask != null) {
                    assertThat(actualSubtask)
                            .as("the same lookup key must remain on one subtask")
                            .isEqualTo(previousSubtask);
                }

                if (numBuckets >= parallelism && numBuckets % parallelism == 0) {
                    int bucketId = expectedPartitioner.partition(GenericRowData.of(id), numBuckets);
                    Integer previousBucketSubtask =
                            subtaskByBucket.putIfAbsent(bucketId, actualSubtask);
                    if (previousBucketSubtask != null) {
                        assertThat(actualSubtask)
                                .as("all lookup keys in bucket %d must share a subtask", bucketId)
                                .isEqualTo(previousBucketSubtask);
                    }
                    assertThat(actualSubtask).isEqualTo(bucketId % parallelism);
                }

                usedSubtasks.add(actualSubtask);
                resultCount++;
            }
        }

        assertThat(resultCount).isEqualTo(numProbeRows);
        assertThat(usedSubtasks)
                .as("bucket.num=%d should make all lookup subtasks usable", numBuckets)
                .containsExactlyInAnyOrder(0, 1, 2, 3);
    }

    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookupWithProjection(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(caching, async, new String[] {"name"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, c, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected =
                Arrays.asList("+I[1, 11, address5]", "+I[2, 2, address2]", "+I[10, 44, address4]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    /**
     * lookup table with one pk, two join condition and one of the join condition is constant value.
     */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup1PkTableWith2Conditions(Caching caching, boolean async) throws Exception {
        String dim = prepareDimTableAndSourceTable(caching, async, new String[] {"id"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.name FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.a = h.id AND h.name = 'name3'",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Collections.singletonList("+I[3, name33, name3]");
        assertResultsIgnoreOrder(collected, expected, true);

        // project all columns from dim table
        String dimJoinQuery2 =
                String.format(
                        "SELECT a, b FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.a = h.id AND h.name = 'name3'",
                        dim);

        CloseableIterator<Row> collected2 = tEnv.executeSql(dimJoinQuery2).collect();
        List<String> expected2 = Collections.singletonList("+I[3, name33]");
        assertResultsIgnoreOrder(collected2, expected2, true);
    }

    /**
     * lookup table with one pk, two join condition and one of the join condition is constant value.
     */
    @Test
    void testLookupWithFilterPushDown() throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        Caching.DISABLE_CACHE, false, new String[] {"id"}, null, "p_date");

        Map<Long, String> partitionNameById =
                waitUntilPartitions(
                        FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                        TablePath.of(DEFAULT_DB, dim));

        // pick the first partition to do filter
        String filteredPartition = partitionNameById.values().stream().sorted().iterator().next();

        String dimJoinQuery =
                String.format(
                        "SELECT a, h.id, h.name, h.address FROM src "
                                + " LEFT JOIN %s FOR SYSTEM_TIME AS OF src.proc as h "
                                + " ON src.a = h.id and src.p_date = h.p_date and h.p_date <> '%s'",
                        dim, filteredPartition);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, null, null, null]",
                        "+I[2, null, null, null]",
                        "+I[3, null, null, null]",
                        "+I[10, null, null, null]",
                        "+I[1, null, null, null]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    /**
     * lookup table with one pk, 3 join condition on dim fields, 1st for variable non-pk, 2nd for
     * pk, 3rd for constant value.
     */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup1PkTableWith3Conditions(Caching caching, boolean async) throws Exception {
        String dim = prepareDimTableAndSourceTable(caching, async, new String[] {"id"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, c, h.address FROM src LEFT JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name AND src.a = h.id AND h.address= 'address2'",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, name1, 11, null]",
                        "+I[2, name2, 2, address2]",
                        "+I[3, name33, 33, null]",
                        "+I[10, name0, 44, null]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    /** lookup table with two pk, join condition contains all the pks. */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup2PkTable(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching, async, new String[] {"id", "name"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name AND src.a = h.id",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Arrays.asList("+I[1, name1, address1]", "+I[2, name2, address2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    /**
     * lookup table with two pk, but the defined key are in reserved order. The result should
     * exactly the same with {@link #testLookup2PkTable(Caching, boolean)}.
     */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup2PkTableWithUnorderedKey(Caching caching, boolean async) throws Exception {
        // the primary key is (name, id) but the schema order is (id, name)
        String dim =
                prepareDimTableAndSourceTable(
                        caching, async, new String[] {"name", "id"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name AND src.a = h.id",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Arrays.asList("+I[1, name1, address1]", "+I[2, name2, address2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    /**
     * lookup table with two pk, only one key is in the join condition. The result should throw
     * exception.
     */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup2PkTableWith1KeyInCondition(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching, async, new String[] {"id", "name"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.a = h.id",
                        dim);
        assertThatThrownBy(() -> tEnv.executeSql(dimJoinQuery))
                .hasStackTraceContaining(
                        "The Fluss lookup function supports lookup tables where"
                                + " the lookup keys include all primary keys or all bucket keys."
                                + " Can't find expected key 'name' in lookup keys [id]");
    }

    /**
     * lookup table with two pk, 3 join condition on dim fields, 1st for variable non-pk, 2nd for
     * pk, 3rd for constant value.
     */
    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookup2PkTableWith3Conditions(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching, async, new String[] {"id", "name"}, null, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, h.name, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON 'name2' = h.name AND src.a = h.id AND h.address= 'address' || CAST(src.c AS STRING)",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Collections.singletonList("+I[2, name2, address2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testLookupPartitionedTable(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(caching, async, new String[] {"id"}, null, "p_date");

        String dimJoinQuery =
                String.format(
                        "SELECT a, h.name, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.a = h.id AND src.p_date = h.p_date",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Arrays.asList("+I[1, name1, address1]", "+I[2, name2, address2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testPrefixLookup(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching, async, new String[] {"name", "id"}, new String[] {"name"}, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, name1, address1]",
                        "+I[1, name1, address5]",
                        "+I[2, name2, address2]",
                        "+I[10, name0, address4]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testPrefixLookupPartitionedTable(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching,
                        async,
                        new String[] {"name", "id"},
                        new String[] {"name"},
                        "p_date");
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name AND src.p_date = h.p_date",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Arrays.asList("+I[1, name1, address1]", "+I[1, name1, address5]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testPrefixLookupWithCondition(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching, async, new String[] {"name", "id"}, new String[] {"name"}, null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name AND h.address = 'address5'",
                        dim);
        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Collections.singletonList("+I[1, name1, address5]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @MethodSource("lookupArgs")
    void testPrefixLookupWithMultipleKeys(Caching caching, boolean async) throws Exception {
        String dim =
                prepareDimTableAndSourceTable(
                        caching,
                        async,
                        new String[] {"name", "address", "id"},
                        new String[] {"name"},
                        null);
        String dimJoinQuery =
                String.format(
                        "SELECT a, b, h.address FROM src JOIN %s FOR SYSTEM_TIME AS OF src.proc as h"
                                + " ON src.b = h.name AND h.address = CONCAT('address', CAST(src.a AS STRING))",
                        dim);

        CloseableIterator<Row> collected = tEnv.executeSql(dimJoinQuery).collect();
        List<String> expected = Arrays.asList("+I[1, name1, address1]", "+I[2, name2, address2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    @MultiVersionTest
    void testLookupFullCacheWithoutCustomShuffleFailsPlanning() {
        assumeThat(supportsLookupCustomShuffle()).isTrue();
        tEnv.executeSql(
                "CREATE TABLE lookup_full_without_shuffle ("
                        + " id INT NOT NULL, name STRING, PRIMARY KEY (id) NOT ENFORCED"
                        + ") WITH ('bucket.num' = '4', 'bucket.key' = 'id',"
                        + " 'lookup.cache' = 'FULL')");
        RowTypeInfo probeType =
                new RowTypeInfo(new TypeInformation[] {Types.INT}, new String[] {"id"});
        DataStream<Row> probeStream =
                execEnv.fromElements(Row.of(1)).returns(probeType).setParallelism(1);
        Schema probeSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .columnByExpression("proc", "PROCTIME()")
                        .build();
        tEnv.createTemporaryView(
                "lookup_full_probe", tEnv.fromDataStream(probeStream, probeSchema));

        assertThatThrownBy(
                        () ->
                                tEnv.explainSql(
                                        "SELECT src.id, dim.name FROM lookup_full_probe AS src "
                                                + "JOIN lookup_full_without_shuffle "
                                                + "FOR SYSTEM_TIME AS OF src.proc AS dim "
                                                + "ON src.id = dim.id"))
                .hasStackTraceContaining("preferCustomShuffle=true");
    }

    @Test
    @MultiVersionTest
    void testLookupFullCacheWithBucketShuffle() throws Exception {
        assumeThat(supportsLookupCustomShuffle()).isTrue();
        int bucketCount = 3;
        int parallelism = 4;
        int numRows = 40;
        String dim = "lookup_full_dim";
        // Prune the middle column to exercise projection before converting lookup results.
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE %s ("
                                + " id INT NOT NULL, unused_payload STRING, name STRING,"
                                + " PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ('bucket.num' = '%d', 'bucket.key' = 'id',"
                                + " 'lookup.cache' = 'FULL', 'lookup.async' = 'false')",
                        dim, bucketCount));
        try (Table dimTable = conn.getTable(TablePath.of(DEFAULT_DB, dim))) {
            UpsertWriter writer = dimTable.newUpsert().createWriter();
            for (int id = 0; id < numRows; id++) {
                writer.upsert(row(id, "unused-" + id, "name" + id));
            }
            writer.flush();
        }

        RowTypeInfo probeType =
                new RowTypeInfo(new TypeInformation[] {Types.INT}, new String[] {"id"});
        DataStream<Row> probeStream =
                execEnv.fromSequence(0, numRows - 1)
                        .setParallelism(parallelism)
                        .map(id -> Row.of(id.intValue()))
                        .returns(probeType)
                        .setParallelism(parallelism);
        Schema probeSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .columnByExpression("proc", "PROCTIME()")
                        .build();
        tEnv.createTemporaryView(
                "lookup_full_probe", tEnv.fromDataStream(probeStream, probeSchema));

        String query =
                String.format(
                        "SELECT /*+ LOOKUP('table' = 'dim', 'shuffle' = 'true') */ "
                                + "src.id, dim.name FROM lookup_full_probe AS src "
                                + "JOIN %s FOR SYSTEM_TIME AS OF src.proc AS dim "
                                + "ON src.id = dim.id",
                        dim);
        assertThat(tEnv.explainSql(query)).contains("shuffle=[true]");

        List<String> expected = new ArrayList<>();
        for (int id = 0; id < numRows; id++) {
            expected.add("+I[" + id + ", name" + id + "]");
        }
        assertResultsIgnoreOrder(tEnv.executeSql(query).collect(), expected, true);
    }

    /** Full cache with a prefix lookup: join only on the bucket key of a composite primary key. */
    @Test
    @MultiVersionTest
    void testLookupFullCachePrefixLookupWithBucketShuffle() throws Exception {
        assumeThat(supportsLookupCustomShuffle()).isTrue();
        int bucketCount = 3;
        int parallelism = 4;
        int numRows = 20;
        String dim = "lookup_full_prefix_dim";
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE %s ("
                                + " id INT NOT NULL, name STRING, PRIMARY KEY (id, name) NOT ENFORCED"
                                + ") WITH ('bucket.num' = '%d', 'bucket.key' = 'id',"
                                + " 'lookup.cache' = 'FULL', 'lookup.async' = 'false')",
                        dim, bucketCount));
        // two rows share the same bucket-key prefix (id) within the primary key (id, name)
        try (Table dimTable = conn.getTable(TablePath.of(DEFAULT_DB, dim))) {
            UpsertWriter writer = dimTable.newUpsert().createWriter();
            for (int id = 0; id < numRows; id++) {
                writer.upsert(row(id, "name" + id + "_a"));
                writer.upsert(row(id, "name" + id + "_b"));
            }
            writer.flush();
        }

        RowTypeInfo probeType =
                new RowTypeInfo(new TypeInformation[] {Types.INT}, new String[] {"id"});
        DataStream<Row> probeStream =
                execEnv.fromSequence(0, numRows - 1)
                        .setParallelism(parallelism)
                        .map(id -> Row.of(id.intValue()))
                        .returns(probeType)
                        .setParallelism(parallelism);
        Schema probeSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .columnByExpression("proc", "PROCTIME()")
                        .build();
        tEnv.createTemporaryView(
                "lookup_full_prefix_probe", tEnv.fromDataStream(probeStream, probeSchema));

        // join only on the bucket-key prefix (id): every probe row matches two dim rows
        String query =
                String.format(
                        "SELECT /*+ LOOKUP('table' = 'dim', 'shuffle' = 'true') */ "
                                + "src.id, dim.name FROM lookup_full_prefix_probe AS src "
                                + "JOIN %s FOR SYSTEM_TIME AS OF src.proc AS dim "
                                + "ON src.id = dim.id",
                        dim);
        assertThat(tEnv.explainSql(query)).contains("shuffle=[true]");

        List<String> expected = new ArrayList<>();
        for (int id = 0; id < numRows; id++) {
            expected.add("+I[" + id + ", name" + id + "_a]");
            expected.add("+I[" + id + ", name" + id + "_b]");
        }
        assertResultsIgnoreOrder(tEnv.executeSql(query).collect(), expected, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testLookupInsertIfNotExists(boolean async) throws Exception {
        // use single parallelism to make result ordering stable
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);

        String uidMappingTable = String.format("uid_mapping_%s", async ? "async" : "sync");
        // Create uid_mapping table: uid (STRING, PK), uid_int32 (INT, auto-increment)
        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " uid varchar not null,"
                                + " uid_int32 int,"
                                + " primary key (uid) NOT ENFORCED"
                                + ") with ('auto-increment.fields' = 'uid_int32', 'bucket.num' = '1')",
                        uidMappingTable));

        // Create ods_table as a Flink temporary source table
        List<Row> odsData =
                Arrays.asList(
                        Row.of("CN", "Beijing", "Haidian", "2025-01-01", "user_a"),
                        Row.of("CN", "Shanghai", "Pudong", "2025-01-02", "user_b"),
                        Row.of("US", "California", "LA", "2025-01-03", "user_a"),
                        Row.of("JP", "Tokyo", "Shibuya", "2025-01-04", "user_c"));

        Schema odsSchema =
                Schema.newBuilder()
                        .column("country", DataTypes.STRING())
                        .column("prov", DataTypes.STRING())
                        .column("city", DataTypes.STRING())
                        .column("ymd", DataTypes.STRING())
                        .column("uid", DataTypes.STRING())
                        .columnByExpression("proctime", "PROCTIME()")
                        .build();
        RowTypeInfo odsTypeInfo =
                new RowTypeInfo(
                        new TypeInformation[] {
                            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING
                        },
                        new String[] {"country", "prov", "city", "ymd", "uid"});
        DataStream<Row> odsDs = execEnv.fromCollection(odsData).returns(odsTypeInfo);
        tEnv.dropTemporaryView("ods_src");
        tEnv.createTemporaryView("ods_src", tEnv.fromDataStream(odsDs, odsSchema));

        // Perform lookup join with insertIfNotExists hint
        String lookupAsyncOption = async ? "'lookup.async' = 'true'" : "'lookup.async' = 'false'";
        String joinQuery =
                String.format(
                        "SELECT ods.country, ods.prov, ods.city, ods.ymd, ods.uid, dim.uid_int32 "
                                + "FROM ods_src AS ods "
                                + "JOIN %s /*+ OPTIONS('lookup.insert-if-not-exists' = 'true', %s) */ "
                                + "FOR SYSTEM_TIME AS OF ods.proctime AS dim "
                                + "ON dim.uid = ods.uid",
                        uidMappingTable, lookupAsyncOption);

        CloseableIterator<Row> joinResult = tEnv.executeSql(joinQuery).collect();

        // user_a appears twice, user_b and user_c appear once each
        // With insertIfNotExists, uid_mapping should auto-create entries:
        // user_a -> uid_int32=1, user_b -> uid_int32=2, user_a (2nd) reuses uid_int32=1,
        // user_c -> uid_int32=3
        List<String> expectedJoinResults =
                Arrays.asList(
                        "+I[CN, Beijing, Haidian, 2025-01-01, user_a, 1]",
                        "+I[CN, Shanghai, Pudong, 2025-01-02, user_b, 2]",
                        "+I[US, California, LA, 2025-01-03, user_a, 1]",
                        "+I[JP, Tokyo, Shibuya, 2025-01-04, user_c, 3]");
        assertResultsIgnoreOrder(joinResult, expectedJoinResults, true);

        // Verify uid_mapping table has the correct data
        List<String> expectedUidMappingResults =
                Arrays.asList("+I[user_a, 1]", "+I[user_b, 2]", "+I[user_c, 3]");
        assertQueryResultExactOrder(
                tEnv,
                String.format(
                        "SELECT uid, uid_int32 FROM %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                        uidMappingTable),
                expectedUidMappingResults);
    }

    @Test
    void testStreamingReadSinglePartitionPushDown() throws Exception {
        tEnv.executeSql(
                "create table partitioned_table"
                        + " (a int not null, b varchar, c string, primary key (a, c) NOT ENFORCED) partitioned by (c) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "partitioned_table");
        tEnv.executeSql("alter table partitioned_table add partition (c=2025)");
        tEnv.executeSql("alter table partitioned_table add partition (c=2026)");

        List<String> expectedRowValues =
                writeRowsToPartition(conn, tablePath, Arrays.asList("2025", "2026")).stream()
                        .filter(s -> s.contains("2025"))
                        .collect(Collectors.toList());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String plan = tEnv.explainSql("select * from partitioned_table where c ='2025'");
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table, "
                                + "filter=[=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\")]]], "
                                + "fields=[a, b, c])");

        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from partitioned_table where c ='2025'").collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadPartitionPushDownWithWatermark() throws Exception {
        tEnv.executeSql(
                "create table watermark_partitioned_table"
                        + " (a int not null, b varchar, ts timestamp(3),"
                        + " c string,"
                        + " primary key (a, c) NOT ENFORCED,"
                        + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND)"
                        + " partitioned by (c) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "watermark_partitioned_table");
        tEnv.executeSql("alter table watermark_partitioned_table add partition (c=2025)");
        tEnv.executeSql("alter table watermark_partitioned_table add partition (c=2026)");

        // write data with 4 columns (a, b, ts, c), ts is nullable
        List<InternalRow> rows = new ArrayList<>();
        List<String> expectedRowValues = new ArrayList<>();
        for (String partition : Arrays.asList("2025", "2026")) {
            for (int i = 0; i < 10; i++) {
                rows.add(row(i, "v1", null, partition));
                if (partition.equals("2025")) {
                    expectedRowValues.add(String.format("+I[%d, v1, %s]", i, partition));
                }
            }
        }
        writeRows(conn, tablePath, rows, false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        // verify partition filter is pushed down in the execution plan
        String plan =
                tEnv.explainSql("select a, b, c from watermark_partitioned_table where c ='2025'");
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, watermark_partitioned_table, "
                                + "watermark=[-(ts, 5000:INTERVAL SECOND)], "
                                + "watermarkEmitStrategy=[on-periodic], "
                                + "filter=[=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\")]]], "
                                + "fields=[a, b, ts, c])");

        // verify query results only contain data from the matching partition
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql("select a, b, c from watermark_partitioned_table where c ='2025'")
                        .collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadAllPartitionTypePushDown() throws Exception {
        tEnv.executeSql(
                "CREATE TABLE all_type_partitioned_table"
                        + " (id INT, "
                        + "  p_bool BOOLEAN, p_int INT, p_bigint BIGINT, "
                        + "  p_bytes BYTES, p_string STRING, "
                        + "  p_float FLOAT, p_double DOUBLE, "
                        + "  p_date DATE, p_time TIME, p_ts_ntz TIMESTAMP, "
                        + "  p_ts_ltz TIMESTAMP WITH LOCAL TIME ZONE) "
                        + "PARTITIONED BY (p_bool, p_int, p_bigint, p_bytes, p_string, "
                        + "  p_float, p_double, p_date, p_time, p_ts_ntz, p_ts_ltz) ");
        tEnv.executeSql(
                        "INSERT INTO all_type_partitioned_table VALUES "
                                + "(1, false, 10, 99999, CAST('Hi' AS VARBINARY), 'hello', 12.5,  7.88,   DATE '2025-10-12', TIME '12:55:00', TIMESTAMP '2025-10-12 12:55:00.001', TO_TIMESTAMP_LTZ(4001, 3)), "
                                + "(2, true,  12, 99998, CAST('Hi' AS VARBINARY), 'world', 13.6,  8.99,   DATE '2025-10-11', TIME '12:55:12', TIMESTAMP '2025-10-12 12:55:01.001', TO_TIMESTAMP_LTZ(5001, 3)), "
                                + "(3, false, 13, 99997, CAST('Hi' AS VARBINARY), 'Hi',    17.44, 4.444,  DATE '2025-10-10', TIME '12:55:32', TIMESTAMP '2025-10-12 12:55:02.001', TO_TIMESTAMP_LTZ(6001, 3)), "
                                + "(4, true,  14, 99996, CAST('Hi' AS VARBINARY), 'Ciao',  11.0,  9.4211, DATE '2025-10-09', TIME '12:00:44', TIMESTAMP '2025-10-12 12:55:03.001', TO_TIMESTAMP_LTZ(7001, 3)); ")
                .await();

        List<String> expectedShowPartitionsResult =
                Arrays.asList(
                        "+I[p_bool=false/p_int=10/p_bigint=99999/p_bytes=4869/p_string=hello/p_float=12_5/p_double=7_88/p_date=2025-10-12/p_time=12-55-00_000/p_ts_ntz=2025-10-12-12-55-00_001/p_ts_ltz=1970-01-01-00-00-04_001]",
                        "+I[p_bool=true/p_int=12/p_bigint=99998/p_bytes=4869/p_string=world/p_float=13_6/p_double=8_99/p_date=2025-10-11/p_time=12-55-12_000/p_ts_ntz=2025-10-12-12-55-01_001/p_ts_ltz=1970-01-01-00-00-05_001]",
                        "+I[p_bool=false/p_int=13/p_bigint=99997/p_bytes=4869/p_string=Hi/p_float=17_44/p_double=4_444/p_date=2025-10-10/p_time=12-55-32_000/p_ts_ntz=2025-10-12-12-55-02_001/p_ts_ltz=1970-01-01-00-00-06_001]",
                        "+I[p_bool=true/p_int=14/p_bigint=99996/p_bytes=4869/p_string=Ciao/p_float=11_0/p_double=9_4211/p_date=2025-10-09/p_time=12-00-44_000/p_ts_ntz=2025-10-12-12-55-03_001/p_ts_ltz=1970-01-01-00-00-07_001]");
        CloseableIterator<Row> showPartitionIterator =
                tEnv.executeSql("show partitions all_type_partitioned_table").collect();
        assertResultsIgnoreOrder(showPartitionIterator, expectedShowPartitionsResult, true);

        String query =
                "select * from all_type_partitioned_table where "
                        + "p_bool is false and p_int < 11 and p_bigint in (99999) and p_bytes=CAST('Hi' AS VARBINARY) "
                        + "and p_string='hello' and p_float=CAST(12.5 AS FLOAT) and p_double=7.88 and p_date=DATE '2025-10-12' "
                        + "and p_time=TIME '12:55:00' and p_ts_ntz=TIMESTAMP '2025-10-12 12:55:00.001' "
                        + "and p_ts_ltz=TO_TIMESTAMP_LTZ(4001, 3)";
        String plan = tEnv.explainSql(query);
        assertThat(withLowerCaseAnd(plan))
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, all_type_partitioned_table, "
                                + "filter=[and(and(and(and(and(and(and(and(and(and(<(p_int, 11), "
                                + "=(p_bigint, 99999:BIGINT)), =(p_bytes, X'4869':VARBINARY(2147483647))), "
                                + "=(p_string, _UTF-16LE'hello':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\")), "
                                + "=(p_float, ")
                // the FLOAT literal is printed as 1.25E1 before Flink 2.4 and as 12.5E0 since.
                // TODO: assert the literal again when no longer support Flink versions before 2.4.
                .contains(
                        ":FLOAT)), =(p_double, 7.88E0:DOUBLE)), =(p_date, 2025-10-12)), "
                                + "=(p_time, 12:55:00)), =(p_ts_ntz, 2025-10-12 12:55:00.001:TIMESTAMP(6))), "
                                + "=(p_ts_ltz, 1970-01-01 00:00:04.001:TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))), NOT(p_bool))]]], "
                                + "fields=[id, p_bool, p_int, p_bigint, p_bytes, p_string, p_float, p_double, p_date, p_time, p_ts_ntz, p_ts_ltz])")
                // although all filter conditions are pushed down into source, they are still
                // retained in the plan
                .contains("where=");

        List<String> expectedRowValues =
                Collections.singletonList(
                        "+I[1, false, 10, 99999, [72, 105], hello, 12.5, 7.88, 2025-10-12, 12:55, 2025-10-12T12:55:00.001, 1970-01-01T00:00:04.001Z]");
        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query).collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadMultiPartitionPushDown() throws Exception {
        tEnv.executeSql(
                "create table multi_partitioned_table"
                        + " (a int not null, b varchar, c string,d string, primary key (a, c, d) NOT ENFORCED) partitioned by (c,d) "
                        + "with ('table.auto-partition.enabled' = 'true', 'table.auto-partition.time-unit' = 'year','table.auto-partition.key'= 'c','table.auto-partition.num-precreate' = '0')");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "multi_partitioned_table");
        tEnv.executeSql("alter table multi_partitioned_table add partition (c=2025,d=1)");
        tEnv.executeSql("alter table multi_partitioned_table add partition (c=2025,d=2)");
        tEnv.executeSql("alter table multi_partitioned_table add partition (c=2026,d=1)");

        List<String> expectedRowValues =
                writeRowsToTwoPartition(
                                tablePath, Arrays.asList("c=2025,d=1", "c=2025,d=2", "c=2026,d=1"))
                        .stream()
                        .filter(s -> s.contains("2025"))
                        .collect(Collectors.toList());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String plan = tEnv.explainSql("select * from multi_partitioned_table where c ='2025'");
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, multi_partitioned_table, "
                                + "filter=[=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\")]]], "
                                + "fields=[a, b, c, d])");

        // test partition key prefix match
        // This test requires dynamically discovering newly created partitions, so
        // 'scan.partition.discovery.interval' needs to be set to 2s (default is 1 minute),
        // otherwise the test may hang for 1 minute.
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                "select * from multi_partitioned_table /*+ OPTIONS('scan.partition.discovery.interval' = '2s') */ where c ='2025'")
                        .collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, false);

        tEnv.executeSql("alter table multi_partitioned_table add partition (c=2025,d=3)");
        tEnv.executeSql("alter table multi_partitioned_table add partition (c=2026,d=2)");
        expectedRowValues =
                writeRowsToTwoPartition(tablePath, Arrays.asList("c=2025,d=3", "c=2026,d=2"))
                        .stream()
                        .filter(s -> s.contains("2025"))
                        .collect(Collectors.toList());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);

        String plan2 =
                tEnv.explainSql("select * from multi_partitioned_table where c ='2025' and d ='3'");
        assertThat(withLowerCaseAnd(plan2))
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, multi_partitioned_table, "
                                + "filter=[and(=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"), "
                                + "=(d, _UTF-16LE'3':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"))]]], "
                                + "fields=[a, b, c, d])");

        // test all partition key match
        rowIter =
                tEnv.executeSql("select * from multi_partitioned_table where c ='2025' and d ='3'")
                        .collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadWithCombinedFilters1() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedCombinedFiltersTable
                        + ""
                        + " (a int not null, b varchar, c string, d int, primary key (a, c) NOT ENFORCED) partitioned by (c) "));
        TablePath tablePath = TablePath.of(DEFAULT_DB, scopedCombinedFiltersTable);
        tEnv.executeSql(("alter table " + scopedCombinedFiltersTable + " add partition (c=2025)"));
        tEnv.executeSql(("alter table " + scopedCombinedFiltersTable + " add partition (c=2026)"));

        List<InternalRow> rows = new ArrayList<>();
        List<String> expectedRowValues1 = new ArrayList<>();
        List<String> expectedRowValues2 = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i, "2025", i * 100));
            if (i % 2 == 0) {
                expectedRowValues1.add(String.format("+I[%d, 2025, %d]", i, i * 100));
            }
            if (i == 2) {
                expectedRowValues2.add(String.format("+I[%d, 2025, %d]", i, i * 100));
            }
        }
        writeRows(conn, tablePath, rows, false);

        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i, "2026", i * 100));
        }

        writeRows(conn, tablePath, rows, false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String plan =
                tEnv.explainSql(
                        ("select a,c,d from "
                                + scopedCombinedFiltersTable
                                + " where c ='2025' and d % 200 = 0"));
        assertThat(plan)
                .contains(
                        ("TableSourceScan(table=[[testcatalog, defaultdb, "
                                + scopedCombinedFiltersTable
                                + ", "
                                + "filter=[=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\")], "
                                + "project=[a, c, d]]], fields=[a, c, d])"));

        // test column filter, partition filter and flink runtime filter
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                ("select a,c,d from "
                                        + scopedCombinedFiltersTable
                                        + " where c ='2025' and d % 200 = 0"))
                        .collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues1, true);

        plan =
                tEnv.explainSql(
                        ("select a,c,d from "
                                + scopedCombinedFiltersTable
                                + " where c ='2025' and d = 200"));
        assertThat(plan)
                .contains(
                        ("TableSourceScan(table=[[testcatalog, defaultdb, "
                                + scopedCombinedFiltersTable
                                + ", "
                                + "filter=[=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\")], "
                                + "project=[a, c, d]]], fields=[a, c, d])"));

        // test column filter, partition filter and flink runtime filter
        rowIter =
                tEnv.executeSql(
                                ("select a,c,d from "
                                        + scopedCombinedFiltersTable
                                        + " where c ='2025' and d = 200"))
                        .collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues2, true);
    }

    @Test
    void testNonPartitionPushDown() throws Exception {
        tEnv.executeSql(
                "create table partitioned_table_no_filter"
                        + " (a int not null, b varchar, c string, primary key (a, c) NOT ENFORCED) partitioned by (c) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "partitioned_table_no_filter");
        tEnv.executeSql("alter table partitioned_table_no_filter add partition (c=2025)");
        tEnv.executeSql("alter table partitioned_table_no_filter add partition (c=2026)");

        List<String> expectedRowValues =
                writeRowsToPartition(conn, tablePath, Arrays.asList("2025", "2026"));
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from partitioned_table_no_filter").collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadNonPKTableWithCombinedFilters() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedCombinedFiltersTable
                        + ""
                        + " (a int not null, b varchar, c string, d int) partitioned by (c)"
                        + " with ('table.statistics.columns' = 'd')"));
        TablePath tablePath = TablePath.of(DEFAULT_DB, scopedCombinedFiltersTable);
        tEnv.executeSql(("alter table " + scopedCombinedFiltersTable + " add partition (c=2025)"));
        tEnv.executeSql(("alter table " + scopedCombinedFiltersTable + " add partition (c=2026)"));

        List<InternalRow> rows = new ArrayList<>();
        List<String> expectedRowValues = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i, "2025", i * 100));
            if (i > 2) {
                expectedRowValues.add(String.format("+I[%d, 2025, %d]", i, i * 100));
            }
        }
        writeRows(conn, tablePath, rows, true);

        List<InternalRow> rows2 = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            rows2.add(row(i, "v" + i, "2026", i * 100));
        }

        writeRows(conn, tablePath, rows2, true);

        String plan =
                tEnv.explainSql(
                        ("select a,c,d from "
                                + scopedCombinedFiltersTable
                                + " where c ='2025' and d > 200"));

        // assert both partition filter and record batch filter are pushed down
        assertThat(withLowerCaseAnd(plan))
                .contains(
                        ("TableSourceScan(table=[[testcatalog, defaultdb, "
                                + scopedCombinedFiltersTable
                                + ", "
                                + "filter=[and(=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"), >(d, 200))], "
                                + "project=[a, c, d]]], fields=[a, c, d])"));
        // assert predicates are still retained in the Calc operator (FLINK-38635 safety net)
        assertThat(plan).contains("where=");

        // test column filter, partition filter and flink runtime filter
        org.apache.flink.util.CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                ("select a,c,d from "
                                        + scopedCombinedFiltersTable
                                        + " where c ='2025' and d > 200;"))
                        .collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    /**
     * Test RecordBatchFilter push down with large dataset and multiple range filters to verify
     * correctness when log segments have gaps due to filtering.
     */
    @Test
    void testRecordBatchFilterPushDownWithLogGaps() throws Exception {
        // Create a log table for testing record batch filter push down with specific batch size
        // configurations
        // to ensure predictable RecordBatch sizes during writing and reading
        tEnv.executeSql(
                "create table record_batch_filter_test "
                        + "(id int, sequence_num int, name varchar, score double) "
                        + "with ("
                        + "'table.log.format' = 'ARROW', "
                        + "'table.statistics.columns' = 'sequence_num', "
                        // Writer configuration: aim for ~500 records per RecordBatch
                        // Each record has: int(4) + int(4) + varchar(~12) + double(8) ≈ 28 bytes
                        // So 500 records ≈ 14KB, set batch size to 32KB to account for overhead
                        + "'client.writer.batch-size' = '32kb', "
                        // Shorter timeout for predictable batching
                        + "'client.writer.batch-timeout' = '10ms', "
                        // limit read batch size to 500 records max
                        + "'client.scanner.log.max-poll-records' = '500', "
                        + "'client.scanner.log.fetch.max-bytes-for-bucket' = '32kb' "
                        + ")");

        TablePath tablePath = TablePath.of(DEFAULT_DB, "record_batch_filter_test");

        // Write 10,000 ordered rows with sequential sequence_num in controlled batches
        // to ensure predictable RecordBatch sizes
        int totalRecords = 10000;
        int batchSize = 500;

        for (int batchStart = 0; batchStart < totalRecords; batchStart += batchSize) {
            List<InternalRow> batchRows = new ArrayList<>();
            int batchEnd = Math.min(batchStart + batchSize, totalRecords);

            for (int i = batchStart; i < batchEnd; i++) {
                batchRows.add(row(i, i, "value_" + i, i * 0.1));
            }

            // Write each batch separately to ensure proper RecordBatch formation
            writeRows(conn, tablePath, batchRows, true);
        }

        // Define three ranges to filter: 5500-5999, 8350-8400, 9400-9999
        String query =
                "select id, sequence_num, name from record_batch_filter_test "
                        + "where (sequence_num >= 5500 and sequence_num < 6000) "
                        + "or (sequence_num >= 8350 and sequence_num <= 8400) "
                        + "or (sequence_num >= 9400 and sequence_num < 10000)";

        // Verify that record batch filters are pushed down
        String plan = tEnv.explainSql(query);
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, record_batch_filter_test, "
                                + "filter=[OR(OR(AND(>=(sequence_num, 5500), <(sequence_num, 6000)), "
                                + "AND(>=(sequence_num, 8350), <=(sequence_num, 8400))), "
                                + "AND(>=(sequence_num, 9400), <(sequence_num, 10000)))]");

        // Collect results and verify correctness
        List<String> expectedResults = new ArrayList<>();

        // Range 1: 5500-5999 (500 records)
        for (int i = 5500; i < 6000; i++) {
            expectedResults.add(String.format("+I[%d, %d, value_%d]", i, i, i));
        }

        // Range 2: 8350-8400 (51 records)
        for (int i = 8350; i <= 8400; i++) {
            expectedResults.add(String.format("+I[%d, %d, value_%d]", i, i, i));
        }

        // Range 3: 9400-9999 (600 records)
        for (int i = 9400; i < 10000; i++) {
            expectedResults.add(String.format("+I[%d, %d, value_%d]", i, i, i));
        }

        try (CloseableIterator<Row> rowIter = tEnv.executeSql(query).collect()) {
            assertResultsIgnoreOrder(rowIter, expectedResults, true);
        }
    }

    /**
     * Tests that ALTER TABLE can dynamically change statistics columns configuration, and filter
     * pushdown works correctly across different statistics modes: disabled → subset → wildcard.
     *
     * <p>Each phase writes data, then verifies filter pushdown behavior. Since {@code writeRows}
     * re-creates the Table instance each time, the writer picks up the latest TableInfo after ALTER
     * TABLE, so new batches are written with the updated statistics configuration.
     */
    @Test
    void testAlterTableStatisticsColumnsWithFilterPushDown() throws Exception {
        // Create table WITHOUT statistics columns (disabled mode)
        tEnv.executeSql(
                "create table alter_stats_test "
                        + "(id int, amount bigint, region varchar, score double) "
                        + "with ("
                        + "'table.log.format' = 'ARROW', "
                        + "'client.writer.batch-size' = '16kb', "
                        + "'client.writer.batch-timeout' = '10ms'"
                        + ")");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "alter_stats_test");

        // ========== Phase 1: Statistics DISABLED ==========
        // Write data with amount range [0, 900], step=100
        List<InternalRow> phase1Rows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            phase1Rows.add(row(i, (long) (i * 100), "HangZhou", i * 1.5));
        }
        writeRows(conn, tablePath, phase1Rows, true);

        // Without statistics columns configured, filter is NOT pushed to source for record
        // batch filtering — it only appears in the Calc operator
        String query1 = "select id, amount from alter_stats_test where amount > 500";
        String plan1 = tEnv.explainSql(query1);
        assertThat(plan1).contains("filter=[]");
        assertThat(plan1).contains("where=");

        // Verify correctness: amount > 500 means amount in {600, 700, 800, 900}
        List<String> expected1 = new ArrayList<>();
        for (int i = 6; i < 10; i++) {
            expected1.add(String.format("+I[%d, %d]", i, i * 100));
        }
        try (CloseableIterator<Row> iter = tEnv.executeSql(query1).collect()) {
            assertResultsIgnoreOrder(iter, expected1, true);
        }

        // ========== Phase 2: ALTER TABLE to enable statistics on subset ('amount') ==========
        tEnv.executeSql("alter table alter_stats_test set ('table.statistics.columns' = 'amount')");

        // Write new data with amount range [1000, 1900], step=100
        List<InternalRow> phase2Rows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            phase2Rows.add(row(10 + i, (long) (1000 + i * 100), "Shanghai", (10 + i) * 1.5));
        }
        writeRows(conn, tablePath, phase2Rows, true);

        // Filter on 'amount' column — statistics should be collected for new batches
        String query2 = "select id, amount from alter_stats_test where amount > 1500";
        String plan2 = tEnv.explainSql(query2);
        assertThat(plan2).contains("filter=[>(amount, 1500)]");

        // Verify correctness: amount > 1500 means amount in {1600, 1700, 1800, 1900}
        List<String> expected2 = new ArrayList<>();
        for (int i = 6; i < 10; i++) {
            expected2.add(String.format("+I[%d, %d]", 10 + i, 1000 + i * 100));
        }
        try (CloseableIterator<Row> iter = tEnv.executeSql(query2).collect()) {
            assertResultsIgnoreOrder(iter, expected2, true);
        }

        // Filter on 'score' column — no statistics for 'score' in subset mode,
        // filter is NOT pushed to source for record batch filtering, only in Calc operator.
        // Select integer columns to avoid fragile double formatting in assertions.
        String query2b = "select id, amount from alter_stats_test where score > 20.0";
        String plan2b = tEnv.explainSql(query2b);
        assertThat(plan2b).contains("filter=[]");
        assertThat(plan2b).contains("where=");

        List<String> expected2b = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            double score = (10 + i) * 1.5;
            if (score > 20.0) {
                expected2b.add(String.format("+I[%d, %d]", 10 + i, 1000 + i * 100));
            }
        }
        try (CloseableIterator<Row> iter = tEnv.executeSql(query2b).collect()) {
            assertResultsIgnoreOrder(iter, expected2b, true);
        }

        // ========== Phase 3: ALTER TABLE to wildcard '*' (all supported columns) ==========
        tEnv.executeSql("alter table alter_stats_test set ('table.statistics.columns' = '*')");

        // Write new data with amount range [2000, 2900], step=100
        List<InternalRow> phase3Rows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            phase3Rows.add(row(20 + i, (long) (2000 + i * 100), "Beijing", (20 + i) * 1.5));
        }
        writeRows(conn, tablePath, phase3Rows, true);

        // Filter on 'amount' — statistics available
        String query3 = "select id, amount, region from alter_stats_test where amount >= 2500";
        String plan3 = tEnv.explainSql(query3);
        assertThat(plan3).contains("filter=[>=(amount, 2500)]");

        // Verify correctness: amount >= 2500 means amount in {2500, 2600, 2700, 2800, 2900}
        List<String> expected3 = new ArrayList<>();
        for (int i = 5; i < 10; i++) {
            expected3.add(String.format("+I[%d, %d, Beijing]", 20 + i, 2000 + i * 100));
        }
        try (CloseableIterator<Row> iter = tEnv.executeSql(query3).collect()) {
            assertResultsIgnoreOrder(iter, expected3, true);
        }

        // Combined filter on 'amount' and 'region' — both have statistics in wildcard mode,
        // so the filter should be pushed to source (not empty)
        String query3b =
                "select id, amount, region from alter_stats_test "
                        + "where amount >= 1000 and region = 'Beijing'";
        String plan3b = tEnv.explainSql(query3b);
        assertThat(withLowerCaseAnd(plan3b))
                .contains(
                        "filter=[and(>=(amount, 1000), "
                                + "=(region, _UTF-16LE'Beijing':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"))]");

        // Verify: amount >= 1000 AND region = 'Beijing' → only phase3 rows
        // (phase2 rows have region='Shanghai', so they are excluded by the region filter)
        List<String> expected3b = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            expected3b.add(String.format("+I[%d, %d, Beijing]", 20 + i, 2000 + i * 100));
        }
        try (CloseableIterator<Row> iter = tEnv.executeSql(query3b).collect()) {
            assertResultsIgnoreOrder(iter, expected3b, true);
        }

        // ========== Phase 4: Cross-phase query — all data, mixed statistics coverage ==========
        // Query across all phases: phase1 batches have no stats, phase2 has partial (amount only),
        // phase3 has full stats. The filter should still be pushed down because the latest
        // table config has statistics enabled, and batches without stats are conservatively
        // included.
        String query4 =
                "select id, amount from alter_stats_test "
                        + "where amount >= 500 and amount < 1500";
        String plan4 = tEnv.explainSql(query4);
        assertThat(withLowerCaseAnd(plan4))
                .contains("filter=[and(>=(amount, 500), <(amount, 1500))]");

        List<String> expected4 = new ArrayList<>();
        // Phase 1 rows: amount in {500, 600, 700, 800, 900}
        for (int i = 5; i < 10; i++) {
            expected4.add(String.format("+I[%d, %d]", i, i * 100));
        }
        // Phase 2 rows: amount in {1000, 1100, 1200, 1300, 1400}
        for (int i = 0; i < 5; i++) {
            expected4.add(String.format("+I[%d, %d]", 10 + i, 1000 + i * 100));
        }
        try (CloseableIterator<Row> iter = tEnv.executeSql(query4).collect()) {
            assertResultsIgnoreOrder(iter, expected4, true);
        }
    }

    /** Tests that ALTER TABLE rejects statistics columns on primary key tables. */
    @Test
    void testAlterTableStatisticsColumnsOnPkTableShouldFail() {
        // Create a PK table without statistics columns
        tEnv.executeSql(
                "create table pk_stats_reject_test "
                        + "(id int not null, amount bigint, primary key (id) not enforced)");

        // ALTER TABLE to add statistics columns should fail for PK tables
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "alter table pk_stats_reject_test "
                                                + "set ('table.statistics.columns' = 'amount')"))
                .rootCause()
                .hasMessageContaining(
                        "Statistics columns are not supported for primary key tables");
    }

    /** Tests that ALTER TABLE rejects invalid statistics columns on log tables. */
    @Test
    void testAlterTableInvalidStatisticsColumnsOnLogTableShouldFail() {
        // Create a PK table without statistics columns
        tEnv.executeSql(
                "create table log_stats_reject_test "
                        + "(id int not null, amount bigint, content bytes)");

        // ALTER TABLE to add statistics columns should fail for PK tables
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "alter table log_stats_reject_test "
                                                + "set ('table.statistics.columns' = 'content')"))
                .rootCause()
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(
                        "Column 'content' of type 'BYTES' is not supported for statistics collection.");
    }

    private List<String> writeRowsToTwoPartition(TablePath tablePath, Collection<String> partitions)
            throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        List<String> expectedRowValues = new ArrayList<>();

        for (String partition : partitions) {
            String[] keyValuePairs = partition.split(",");
            String[] values = new String[2];
            values[0] = keyValuePairs[0].split("=")[1];
            values[1] = keyValuePairs[1].split("=")[1];

            for (int i = 0; i < 10; i++) {
                rows.add(row(i, "v" + i, values[0], values[1]));
                expectedRowValues.add(
                        String.format("+I[%d, v%d, %s, %s]", i, i, values[0], values[1]));
            }
        }

        writeRows(conn, tablePath, rows, false);

        return expectedRowValues;
    }

    @Test
    void testStreamingReadPartitionPushDownWithInExpr() throws Exception {

        tEnv.executeSql(
                "create table partitioned_table_in"
                        + " (a int not null, b varchar, c string, primary key (a, c) NOT ENFORCED) partitioned by (c) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "partitioned_table_in");
        tEnv.executeSql("alter table partitioned_table_in add partition (c=2025)");
        tEnv.executeSql("alter table partitioned_table_in add partition (c=2026)");
        tEnv.executeSql("alter table partitioned_table_in add partition (c=2027)");

        List<String> expectedRowValues =
                writeRowsToPartition(conn, tablePath, Arrays.asList("2025", "2026", "2027"))
                        .stream()
                        .filter(s -> s.contains("2025") || s.contains("2026"))
                        .collect(Collectors.toList());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String query1 = "select * from partitioned_table_in where c in ('2025','2026')";
        String plan = tEnv.explainSql(query1);
        assertThat(withoutStringLiteralTypes(plan))
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table_in, filter=[OR(=(c, _UTF-16LE'2025'), =(c, _UTF-16LE'2026'))]]], fields=[a, b, c])");

        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query1).collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);

        String query2 = "select * from partitioned_table_in where c ='2025' or  c ='2026'";
        plan = tEnv.explainSql(query2);
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table_in, filter=[OR(=(c, _UTF-16LE'2025':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"), =(c, _UTF-16LE'2026':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"))]]], fields=[a, b, c])");
        rowIter = tEnv.executeSql(query2).collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadWithCombinedFiltersAndInExpr() throws Exception {
        tEnv.executeSql(
                "create table combined_filters_table_in"
                        + " (a int not null, b varchar, c string, d int, primary key (a, c) NOT ENFORCED) partitioned by (c) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "combined_filters_table_in");
        tEnv.executeSql("alter table combined_filters_table_in add partition (c=2025)");
        tEnv.executeSql("alter table combined_filters_table_in add partition (c=2026)");
        tEnv.executeSql("alter table combined_filters_table_in add partition (c=2027)");

        List<InternalRow> rows = new ArrayList<>();
        List<String> expectedRowValues = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i, "2025", i * 100));
            if (i % 2 == 0) {
                expectedRowValues.add(String.format("+I[%d, 2025, %d]", i, i * 100));
            }
        }
        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i, "2026", i * 100));
            if (i % 2 == 0) {
                expectedRowValues.add(String.format("+I[%d, 2026, %d]", i, i * 100));
            }
        }

        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i, "2027", i * 100));
        }

        writeRows(conn, tablePath, rows, false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String query1 =
                "select a,c,d from combined_filters_table_in where c in ('2025','2026') and d % 200 = 0";
        String plan = tEnv.explainSql(query1);
        assertThat(withoutStringLiteralTypes(plan))
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, combined_filters_table_in, filter=[OR(=(c, _UTF-16LE'2025'), =(c, _UTF-16LE'2026'))], project=[a, c, d]]], fields=[a, c, d])");

        // test column filter, partition filter and flink runtime filter
        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query1).collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);

        rowIter =
                tEnv.executeSql(
                                "select a,c,d from combined_filters_table_in where (c ='2025' or  c ='2026') "
                                        + "and d % 200 = 0")
                        .collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadPartitionPushDownWithLikeExpr() throws Exception {

        tEnv.executeSql(
                "create table partitioned_table_like"
                        + " (a int not null, b varchar, c string, primary key (a, c) NOT ENFORCED) partitioned by (c) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "partitioned_table_like");
        tEnv.executeSql("alter table partitioned_table_like add partition (c=2025)");
        tEnv.executeSql("alter table partitioned_table_like add partition (c=2026)");
        tEnv.executeSql("alter table partitioned_table_like add partition (c=3026)");

        List<String> allData =
                writeRowsToPartition(conn, tablePath, Arrays.asList("2025", "2026", "3026"));
        List<String> expectedRowValues =
                allData.stream()
                        .filter(s -> s.contains("2025") || s.contains("2026"))
                        .collect(Collectors.toList());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String query1 = "select * from partitioned_table_like where c like '202%'";
        String plan = tEnv.explainSql(query1);
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table_like, filter=[LIKE(c, _UTF-16LE'202%')]]], fields=[a, b, c])");

        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query1).collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
        expectedRowValues =
                allData.stream()
                        .filter(s -> s.contains("2026") || s.contains("3026"))
                        .collect(Collectors.toList());
        String query2 = "select * from partitioned_table_like where c like '%026'";
        plan = tEnv.explainSql(query2);
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table_like, filter=[LIKE(c, _UTF-16LE'%026')]]], fields=[a, b, c])");
        rowIter = tEnv.executeSql(query2).collect();
        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);

        expectedRowValues =
                allData.stream().filter(s -> s.contains("3026")).collect(Collectors.toList());
        String query3 = "select * from partitioned_table_like where c like '%3026%'";
        plan = tEnv.explainSql(query3);
        assertThat(plan)
                .contains(
                        "TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table_like, filter=[LIKE(c, _UTF-16LE'%3026%')]]], fields=[a, b, c])");
        rowIter = tEnv.executeSql(query3).collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    @Test
    void testStreamingReadPartitionComplexPushDown() throws Exception {

        tEnv.executeSql(
                "create table partitioned_table_complex"
                        + " (a int not null, b varchar, c string,d string, primary key (a, c, d) NOT ENFORCED) partitioned by (c,d) ");
        TablePath tablePath = TablePath.of(DEFAULT_DB, "partitioned_table_complex");
        tEnv.executeSql("alter table partitioned_table_complex add partition (c=2025,d=1)");
        tEnv.executeSql("alter table partitioned_table_complex add partition (c=2025,d=2)");
        tEnv.executeSql("alter table partitioned_table_complex add partition (c=2026,d=1)");

        List<String> allData =
                writeRowsToTwoPartition(
                        tablePath, Arrays.asList("c=2025,d=1", "c=2025,d=2", "c=2026,d=1"));
        List<String> expectedRowValues =
                allData.stream()
                        .filter(s -> s.contains("v3") && !s.contains("2025, 2"))
                        .collect(Collectors.toList());
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

        String query =
                "select * from partitioned_table_complex where  a = 3\n"
                        + "    and (c in ('2026')  or d like '%1%') "
                        + "    and     b like '%v3%'";
        String plan = tEnv.explainSql(query);
        assertThat(withoutStringLiteralTypes(plan))
                .contains(
                        "Calc(select=[3 AS a, b, c, d], where=[((a = 3) AND ((c = '2026') OR LIKE(d, '%1%')) AND LIKE(b, '%v3%'))])\n"
                                + "+- TableSourceScan(table=[[testcatalog, defaultdb, partitioned_table_complex, filter=[OR(=(c, _UTF-16LE'2026'), LIKE(d, _UTF-16LE'%1%'))]]], fields=[a, b, c, d])");

        org.apache.flink.util.CloseableIterator<Row> rowIter = tEnv.executeSql(query).collect();

        assertResultsIgnoreOrder(rowIter, expectedRowValues, true);
    }

    private enum Caching {
        ENABLE_CACHE,
        DISABLE_CACHE
    }

    protected boolean supportsLookupCustomShuffle() {
        return false;
    }

    private static FlussLookupInputPartitioner createLookupInputPartitioner(int numBuckets) {
        RowType lookupKeyType =
                RowType.of(new LogicalType[] {new IntType(false)}, new String[] {"id"});
        LookupNormalizer normalizer =
                LookupNormalizer.createPrimaryKeyLookupNormalizer(new int[] {0}, lookupKeyType);
        return new FlussLookupInputPartitioner(
                normalizer, lookupKeyType, Collections.singletonList("id"), null, numBuckets);
    }

    private static class LookupSubtaskTagger extends RichMapFunction<Row, Row> {

        private static final long serialVersionUID = 1L;

        @Override
        public Row map(Row value) {
            return Row.of(
                    value.getField(0),
                    value.getField(1),
                    value.getField(2),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        }
    }

    /**
     * Creates dim table in Fluss and source table in Flink, and generates data for them.
     *
     * @return the table name of the dim table
     */
    private String prepareDimTableAndSourceTable(
            Caching caching,
            boolean async,
            String[] primaryKeys,
            @Nullable String[] bucketKeys,
            @Nullable String partitionedKey)
            throws Exception {
        String options = async ? "'lookup.async' = 'true'" : "'lookup.async' = 'false'";
        if (caching == Caching.ENABLE_CACHE) {
            options +=
                    ",'lookup.cache' = 'PARTIAL'"
                            + ",'lookup.partial-cache.max-rows' = '1000'"
                            + ",'lookup.partial-cache.expire-after-write' = '10min'";
        }
        String bucketOptions =
                bucketKeys == null
                        ? ""
                        : ", 'bucket.num' = '1', 'bucket.key' = '"
                                + String.join(",", bucketKeys)
                                + "'";

        // create dim table
        String tableName =
                String.format(
                        "lookup_test_%s_%s_pk_%s_%s",
                        caching.name().toLowerCase(),
                        async ? "async" : "sync",
                        String.join("_", primaryKeys),
                        RandomUtils.nextInt());
        if (partitionedKey == null) {
            tEnv.executeSql(
                    String.format(
                            "create table %s ("
                                    + "  id int not null,"
                                    + "  address varchar,"
                                    + "  name varchar,"
                                    + "  primary key (%s) NOT ENFORCED) with (%s %s)",
                            tableName, String.join(",", primaryKeys), options, bucketOptions));
        } else {
            tEnv.executeSql(
                    String.format(
                            "create table %s ("
                                    + "  id int not null,"
                                    + "  address varchar,"
                                    + "  name varchar,"
                                    + "  %s varchar , "
                                    + "  primary key (%s, %s) NOT ENFORCED) partitioned by (%s) with (%s , "
                                    + " 'table.auto-partition.enabled' = 'true', 'table.auto-partition.time-unit' = 'year'"
                                    + " %s)",
                            tableName,
                            partitionedKey,
                            String.join(",", primaryKeys),
                            partitionedKey,
                            partitionedKey,
                            options,
                            bucketOptions));
        }

        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        String partition1 = null;
        String partition2 = null;
        if (partitionedKey != null) {
            Map<Long, String> partitionNameById =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath);
            // just pick one partition to insert data
            Iterator<String> partitionIterator = partitionNameById.values().iterator();
            partition1 = partitionIterator.next();
            partition2 = partitionIterator.next();
        }

        // prepare dim table data
        try (Table dimTable = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = dimTable.newUpsert().createWriter();
            for (int i = 1; i <= 5; i++) {
                Object[] values =
                        partition1 == null
                                ? new Object[] {i, "address" + i, "name" + i % 4}
                                : new Object[] {i, "address" + i, "name" + i % 4, partition1};
                upsertWriter.upsert(row(values));
            }
            upsertWriter.flush();
        }

        // prepare a source table
        List<Row> testData =
                partition1 == null
                        ? Arrays.asList(
                                Row.of(1, "name1", 11),
                                Row.of(2, "name2", 2),
                                Row.of(3, "name33", 33),
                                Row.of(10, "name0", 44))
                        : Arrays.asList(
                                Row.of(1, "name1", 11, partition1),
                                Row.of(2, "name2", 2, partition1),
                                Row.of(3, "name33", 33, partition2),
                                Row.of(10, "name0", 44, partition2),
                                Row.of(1, "name1", 11, "empty-partition"));
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.INT())
                        .columnByExpression("proc", "PROCTIME()");
        if (partitionedKey != null) {
            builder.column(partitionedKey, DataTypes.STRING());
        }
        Schema srcSchema = builder.build();
        RowTypeInfo srcTestTypeInfo =
                partitionedKey == null
                        ? new RowTypeInfo(
                                new TypeInformation[] {Types.INT, Types.STRING, Types.INT},
                                new String[] {"a", "b", "c"})
                        : new RowTypeInfo(
                                new TypeInformation[] {
                                    Types.INT, Types.STRING, Types.INT, Types.STRING
                                },
                                new String[] {"a", "b", "c", partitionedKey});
        DataStream<Row> srcDs = execEnv.fromCollection(testData).returns(srcTestTypeInfo);
        tEnv.dropTemporaryView("src");
        tEnv.createTemporaryView("src", tEnv.fromDataStream(srcDs, srcSchema));

        return tableName;
    }

    /** Verifies that idle source splits do not block watermark progression. */
    @Test
    void testPerBucketWatermarkWithIdleSource() throws Exception {
        // 1. Set idle source timeout
        tEnv.getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_SOURCE_IDLE_TIMEOUT, Duration.ofMillis(100));

        // 2. Create Fluss source table with 4 buckets and WATERMARK.
        tEnv.executeSql(
                "CREATE TABLE wm_idle_test ("
                        + "  `bucket_id` INT,"
                        + "  `value` INT,"
                        + "  `ts` TIMESTAMP(3),"
                        + "  WATERMARK FOR `ts` AS `ts`"
                        + ") WITH ("
                        + "  'bucket.num' = '4',"
                        + "  'bucket.key' = 'bucket_id'"
                        + ")");

        // 3. Only 2 bucket keys, so at most two buckets have data, and the others are empty.
        tEnv.executeSql(
                        "INSERT INTO wm_idle_test VALUES "
                                + "(0, 0, TIMESTAMP '2020-03-08 13:12:11.123'),"
                                + "(0, 1, TIMESTAMP '2020-03-08 13:15:12.223'),"
                                + "(0, 2, TIMESTAMP '2020-03-08 16:12:13.323'),"
                                + "(1, 3, TIMESTAMP '2020-03-08 13:13:11.123'),"
                                + "(1, 4, TIMESTAMP '2020-03-08 13:19:11.133'),"
                                + "(1, 5, TIMESTAMP '2020-03-08 16:13:11.143')")
                .await();

        // 4. Execute TUMBLE window aggregation and verify results.
        //    Each bucket_id has 2 records in the first hour window (13:xx): [0, 2] and [1, 2].
        //    The second window (16:xx) never fires since no data advances the watermark past 17:00.
        //    If idle buckets blocked the watermark, the TUMBLE windows would never fire.
        execEnv.setParallelism(1);
        final List<String> expected = Arrays.asList("+I[0, 2]", "+I[1, 2]");
        CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                "SELECT `bucket_id`, COUNT(`value`) FROM wm_idle_test"
                                        + " GROUP BY `bucket_id`,"
                                        + " TUMBLE(`ts`, INTERVAL '1' HOUR)")
                        .collect();
        assertResultsIgnoreOrder(rowIter, expected, true);
    }

    private GenericRow rowWithPartition(Object[] values, @Nullable String partition) {
        if (partition == null) {
            return row(values);
        } else {
            Object[] newValues = new Object[values.length + 1];
            System.arraycopy(values, 0, newValues, 0, values.length);
            newValues[values.length] = partition;
            return row(newValues);
        }
    }

    /**
     * Since Flink 2.4 (FLINK-40021), the conjunction of pushed-down filters is upper case.
     *
     * <p>TODO: remove this method when no longer support Flink versions before 2.4.
     */
    static String withLowerCaseAnd(String plan) {
        return plan.replace("AND(", "and(");
    }

    /**
     * Since Flink 2.4 (FLINK-36602), string literals of an IN list are printed with their type in
     * the pushed-down filter; earlier versions print them without.
     *
     * <p>TODO: remove this method when no longer support Flink versions before 2.4.
     */
    private static String withoutStringLiteralTypes(String plan) {
        return plan.replace(":VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"", "");
    }
}
