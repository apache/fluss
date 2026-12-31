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

package org.apache.fluss.flink.sink;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.metadata.Schema.SequenceGroup;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.types.Tuple2;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.test.util.AbstractTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.flink.FlinkConnectorOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertQueryResultExactOrder;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsWithTimeout;
import static org.apache.fluss.flink.utils.FlinkTestBase.waitUntilPartitions;
import static org.apache.fluss.server.testutils.FlussClusterExtension.BUILTIN_DATABASE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FlinkTableSink} inherit AbstractTestBase for resource cleanup. */
abstract class FlinkTableSinkITCase extends AbstractTestBase {
    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder().setNumOfTabletServers(3).build();

    static final String CATALOG_NAME = "testcatalog";
    static final String DEFAULT_DB = "defaultdb";

    private final TestTableNames tableNames = new TestTableNames();

    private final String scopedMergeEngineWithVersion =
            tableNames.tableName("merge_engine_with_version");
    private final String scopedSinkTest = tableNames.tableName("sink_test");

    protected StreamExecutionEnvironment env;
    protected StreamTableEnvironment tEnv;
    protected TableEnvironment tBatchEnv;

    static Stream<Arguments> writePartitionedTableParams() {
        return Stream.of(
                Arguments.of(false, false),
                Arguments.of(true, false),
                Arguments.of(false, true),
                Arguments.of(true, true));
    }

    @BeforeEach
    void before() throws Exception {
        // open a catalog so that we can get table from the catalog
        String bootstrapServers = FLUSS_CLUSTER_EXTENSION.getBootstrapServers();
        // create table environment
        env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

        tEnv = StreamTableEnvironment.create(env);
        // crate catalog using sql
        tEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME, BOOTSTRAP_SERVERS.key(), bootstrapServers));
        tEnv.executeSql("use catalog " + CATALOG_NAME);
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 2);

        // create batch table environment
        tBatchEnv =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        tBatchEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME, BOOTSTRAP_SERVERS.key(), bootstrapServers));
        tBatchEnv.executeSql("use catalog " + CATALOG_NAME);
        tBatchEnv
                .getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 2);
        // create database
        tEnv.executeSql("create database " + DEFAULT_DB);
        tEnv.useDatabase(DEFAULT_DB);
        tBatchEnv.useDatabase(DEFAULT_DB);
    }

    @AfterEach
    void after() throws Exception {
        tEnv.useDatabase(BUILTIN_DATABASE);
        tEnv.executeSql(String.format("drop database %s cascade", DEFAULT_DB));
    }

    @ParameterizedTest
    @MultiVersionTest
    @ValueSource(booleans = {true, false})
    void testAppendLog(boolean compressed) throws Exception {
        String compressedProperties =
                compressed
                        ? ",'table.log.format' = 'arrow', 'table.log.arrow.compression.type' = 'zstd'"
                        : "";
        tEnv.executeSql(
                ("create table "
                                + scopedSinkTest
                                + " (a int not null, b bigint, c string) with "
                                + "('bucket.num' = '3'")
                        + compressedProperties
                        + ")");
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + "(a, b, c) "
                                + "VALUES (1, 3501, 'Tim'), "
                                + "(2, 3502, 'Fabian'), "
                                + "(3, 3503, 'coco'), "
                                + "(4, 3504, 'jerry'), "
                                + "(5, 3505, 'piggy'), "
                                + "(6, 3506, 'stave')"))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Tim]", "+I[2, 3502, Fabian]",
                        "+I[3, 3503, coco]", "+I[4, 3504, jerry]",
                        "+I[5, 3505, piggy]", "+I[6, 3506, stave]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testAppendLogDuringAddColumn(boolean compressed) throws Exception {
        String compressedProperties =
                compressed
                        ? ",'table.log.format' = 'arrow', 'table.log.arrow.compression.type' = 'zstd'"
                        : "";
        tEnv.executeSql(
                ("create table "
                                + scopedSinkTest
                                + " (a int not null, b bigint, c string) with "
                                + "('bucket.num' = '3'")
                        + compressedProperties
                        + ")");
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + " "
                                + "VALUES (1, 3501, 'Tim'), "
                                + "(2, 3502, 'Fabian'), "
                                + "(3, 3503, 'coco') "))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        // add new column
        tEnv.executeSql(("alter table " + scopedSinkTest + " add add_column int")).await();
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + " "
                                + "VALUES (4, 3504, 'jerry', 4), "
                                + "(5, 3505, 'piggy', 5), "
                                + "(6, 3506, 'stave', 6)"))
                .await();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Tim]", "+I[2, 3502, Fabian]",
                        "+I[3, 3503, coco]", "+I[4, 3504, jerry]",
                        "+I[5, 3505, piggy]", "+I[6, 3506, stave]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        // read with new schema.
        rowIter = tEnv.executeSql("select * from " + scopedSinkTest).collect();
        expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Tim, null]", "+I[2, 3502, Fabian, null]",
                        "+I[3, 3503, coco, null]", "+I[4, 3504, jerry, 4]",
                        "+I[5, 3505, piggy, 5]", "+I[6, 3506, stave, 6]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @ParameterizedTest
    @EnumSource(value = DistributionMode.class)
    void testAppendLogWithBucketKey(DistributionMode distributionMode) throws Exception {
        tEnv.executeSql(
                String.format(
                        ("create table "
                                + scopedSinkTest
                                + " (a int not null, b bigint, c string) "
                                + "with ('bucket.num' = '3', 'bucket.key' = 'c', 'sink.distribution-mode'= '%s')"),
                        distributionMode));
        String insertSql =
                ("INSERT INTO "
                        + scopedSinkTest
                        + "(a, b, c) "
                        + "VALUES (1, 3501, 'Tim'), "
                        + "(2, 3502, 'Fabian'), "
                        + "(3, 3503, 'Tim'), "
                        + "(4, 3504, 'jerry'), "
                        + "(5, 3505, 'piggy'), "
                        + "(7, 3507, 'Fabian'), "
                        + "(8, 3508, 'stave'), "
                        + "(9, 3509, 'Tim'), "
                        + "(10, 3510, 'coco'), "
                        + "(11, 3511, 'stave'), "
                        + "(12, 3512, 'Tim')");

        if (distributionMode == DistributionMode.PARTITION_DYNAMIC) {
            assertThatThrownBy(() -> tEnv.executeSql(insertSql))
                    .hasMessageContaining(
                            "PARTITION_DYNAMIC is only supported for partitioned tables");
            return;
        }
        if (distributionMode == DistributionMode.ADAPTIVE_RANGE) {
            assertThatThrownBy(() -> tEnv.executeSql(insertSql))
                    .hasStackTraceContaining("ADAPTIVE_RANGE requires");
            return;
        }
        String insertPlan = tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN);
        if (distributionMode == DistributionMode.BUCKET) {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"BUCKET\"");
        } else if (distributionMode == DistributionMode.BUCKET_BALANCE) {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"BUCKET_BALANCE\"");
        } else {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"FORWARD\"");
        }
        // there shouldn't have REBALANCE shuffle strategy, this asserts operator parallelism
        assertThat(insertPlan).doesNotContain("\"ship_strategy\" : \"REBALANCE\"");
        tEnv.executeSql(insertSql).await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        //noinspection ArraysAsListWithZeroOrOneArgument
        List<List<String>> expectedGroups =
                Arrays.asList(
                        Arrays.asList(
                                "+I[1, 3501, Tim]",
                                "+I[3, 3503, Tim]",
                                "+I[9, 3509, Tim]",
                                "+I[12, 3512, Tim]"),
                        Arrays.asList("+I[2, 3502, Fabian]", "+I[7, 3507, Fabian]"),
                        Arrays.asList("+I[4, 3504, jerry]"),
                        Arrays.asList("+I[5, 3505, piggy]"),
                        Arrays.asList("+I[8, 3508, stave]", "+I[11, 3511, stave]"),
                        Arrays.asList("+I[10, 3510, coco]"));

        List<String> expectedRows =
                expectedGroups.stream().flatMap(List::stream).collect(Collectors.toList());

        List<String> actual = collectRowsWithTimeout(rowIter, expectedRows.size());
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expectedRows);

        // check data with the same bucket key should be read in sequence.
        if (distributionMode == DistributionMode.BUCKET) {
            for (List<String> expected : expectedGroups) {
                if (expected.size() <= 1) {
                    continue;
                }
                int prevIndex = actual.indexOf(expected.get(0));
                for (int i = 1; i < expected.size(); i++) {
                    int index = actual.indexOf(expected.get(i));
                    assertThat(index).isGreaterThan(prevIndex);
                    prevIndex = index;
                }
            }
        }
    }

    @ParameterizedTest
    @MultiVersionTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testAdaptiveRangeAppend(boolean partitioned, boolean explicitColumns) throws Exception {
        tEnv.getConfig().getConfiguration().setString("execution.checkpointing.interval", "1 s");
        String tableOptions =
                explicitColumns
                        ? "'table.statistics.columns' = '*'"
                        : "'table.statistics.columns' = 'region,device_id', "
                                + "'sink.distribution-mode' = 'ADAPTIVE_RANGE'";
        tEnv.executeSql(
                "CREATE TABLE "
                        + scopedSinkTest
                        + " (dt STRING, region STRING, device_id INT) "
                        + (partitioned ? "PARTITIONED BY (dt) " : "")
                        + "WITH ('bucket.num' = '3', "
                        + tableOptions
                        + ")");
        String hint =
                explicitColumns
                        ? " /*+ OPTIONS('sink.distribution-mode' = 'ADAPTIVE_RANGE', "
                                + "'sink.range-distribution.columns' = 'device_id') */"
                        : "";
        String insertSql =
                "INSERT INTO "
                        + scopedSinkTest
                        + hint
                        + " VALUES "
                        + "('p1','us',10), ('p1','us',2), ('p1','eu',CAST(NULL AS INT)), ('p2','us',10)";
        assertThat(tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN))
                .contains("Collect Statistics", "\"ship_strategy\" : \"ADAPTIVE_RANGE\"");
        tEnv.executeSql(insertSql).await();
        try (CloseableIterator<Row> rows =
                tEnv.executeSql("SELECT * FROM " + scopedSinkTest).collect()) {
            assertResultsIgnoreOrder(
                    rows,
                    Arrays.asList(
                            "+I[p1, us, 10]",
                            "+I[p1, us, 2]",
                            "+I[p1, eu, null]",
                            "+I[p2, us, 10]"),
                    true);
        }
    }

    @Test
    void testAppendLogWithRoundRobin() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedSinkTest
                        + " (a int not null, b bigint, c string) with "
                        + "('bucket.num' = '3', 'client.writer.bucket.no-key-assigner' = 'round_robin')"));
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + "(a, b, c) "
                                + "VALUES (1, 3501, 'Tim'), "
                                + "(2, 3502, 'Fabian'), "
                                + "(3, 3503, 'coco'), "
                                + "(4, 3504, 'jerry'), "
                                + "(5, 3505, 'piggy'), "
                                + "(6, 3506, 'stave')"))
                .await();

        Map<Integer, List<String>> rows = new HashMap<>();
        Configuration clientConf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        try (Connection conn = ConnectionFactory.createConnection(clientConf);
                Table table = conn.getTable(TablePath.of(DEFAULT_DB, scopedSinkTest));
                LogScanner logScanner = table.newScan().createLogScanner()) {
            logScanner.subscribeFromBeginning(0);
            logScanner.subscribeFromBeginning(1);
            logScanner.subscribeFromBeginning(2);
            long scanned = 0;
            while (scanned < 6) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (TableBucket bucket : scanRecords.buckets()) {
                    List<String> rowsBucket =
                            rows.computeIfAbsent(bucket.getBucket(), k -> new ArrayList<>());
                    for (ScanRecord record : scanRecords.records(bucket)) {
                        InternalRow row = record.getRow();
                        rowsBucket.add(
                                Row.of(row.getInt(0), row.getLong(1), row.getString(2).toString())
                                        .toString());
                    }
                }
                scanned += scanRecords.count();
            }
        }
        List<String> expectedRows0 = Arrays.asList("+I[1, 3501, Tim]", "+I[4, 3504, jerry]");
        List<String> expectedRows1 = Arrays.asList("+I[2, 3502, Fabian]", "+I[5, 3505, piggy]");
        List<String> expectedRows2 = Arrays.asList("+I[3, 3503, coco]", "+I[6, 3506, stave]");
        assertThat(rows.values())
                .containsExactlyInAnyOrder(expectedRows0, expectedRows1, expectedRows2);
    }

    @Test
    void testAppendLogWithMultiBatch() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedSinkTest
                        + " (a int not null, b bigint, c string) with "
                        + "('bucket.num' = '3')"));
        int batchSize = 3;
        for (int i = 0; i < batchSize; i++) {
            tEnv.executeSql(
                            ("INSERT INTO "
                                    + scopedSinkTest
                                    + "(a, b, c) "
                                    + "VALUES (1, 3501, 'Tim'), "
                                    + "(2, 3502, 'Fabian'), "
                                    + "(3, 3503, 'coco'), "
                                    + "(4, 3504, 'jerry'), "
                                    + "(5, 3505, 'piggy'), "
                                    + "(6, 3506, 'stave')"))
                    .await();
        }

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        List<String> expectedRows = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            expectedRows.addAll(
                    Arrays.asList(
                            "+I[1, 3501, Tim]", "+I[2, 3502, Fabian]",
                            "+I[3, 3503, coco]", "+I[4, 3504, jerry]",
                            "+I[5, 3505, piggy]", "+I[6, 3506, stave]"));
        }
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @ParameterizedTest
    @EnumSource(value = DistributionMode.class)
    void testAppendLogPartitionTable(DistributionMode distributionMode) throws Exception {
        tEnv.executeSql(
                String.format(
                        ("create table "
                                + scopedSinkTest
                                + " (a int not null, b bigint, c string) "
                                + " partitioned by (c) "
                                + "with ('bucket.num' = '3', 'sink.distribution-mode'= '%s')"),
                        distributionMode));
        String insertSql =
                ("INSERT INTO "
                        + scopedSinkTest
                        + "(a, b, c) "
                        + "VALUES (1, 3501, 'Tim'), "
                        + "(2, 3502, 'Fabian'), "
                        + "(3, 3503, 'Tim'), "
                        + "(4, 3504, 'jerry'), "
                        + "(5, 3505, 'piggy'), "
                        + "(7, 3507, 'Fabian'), "
                        + "(8, 3508, 'stave'), "
                        + "(9, 3509, 'Tim'), "
                        + "(10, 3510, 'coco'), "
                        + "(11, 3511, 'stave'), "
                        + "(12, 3512, 'Tim')");

        if (distributionMode == DistributionMode.BUCKET
                || distributionMode == DistributionMode.BUCKET_BALANCE) {
            assertThatThrownBy(() -> tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN))
                    .hasMessageContaining("mode is only supported for log tables with bucket keys");
            return;
        }

        String insertPlan = tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN);
        if (distributionMode == DistributionMode.PARTITION_DYNAMIC
                || distributionMode == DistributionMode.ADAPTIVE_RANGE) {
            assertThat(insertPlan)
                    .contains(String.format("\"ship_strategy\" : \"%s\"", distributionMode.name()));
        } else {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"FORWARD\"");
        }
        assertThat(insertPlan).doesNotContain("\"ship_strategy\" : \"REBALANCE\"");

        tEnv.executeSql(insertSql).await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        //noinspection ArraysAsListWithZeroOrOneArgument
        List<List<String>> expectedGroups =
                Arrays.asList(
                        Arrays.asList(
                                "+I[1, 3501, Tim]",
                                "+I[3, 3503, Tim]",
                                "+I[9, 3509, Tim]",
                                "+I[12, 3512, Tim]"),
                        Arrays.asList("+I[2, 3502, Fabian]", "+I[7, 3507, Fabian]"),
                        Arrays.asList("+I[4, 3504, jerry]"),
                        Arrays.asList("+I[5, 3505, piggy]"),
                        Arrays.asList("+I[8, 3508, stave]", "+I[11, 3511, stave]"),
                        Arrays.asList("+I[10, 3510, coco]"));

        List<String> expectedRows =
                expectedGroups.stream().flatMap(List::stream).collect(Collectors.toList());

        List<String> actual = collectRowsWithTimeout(rowIter, expectedRows.size());
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expectedRows);
    }

    @ParameterizedTest
    @EnumSource(value = DistributionMode.class)
    void testPut(DistributionMode distributionMode) throws Exception {
        tEnv.executeSql(
                String.format(
                        ("create table "
                                + scopedSinkTest
                                + " (a int not null primary key not enforced, b bigint, c string)"
                                + " with('bucket.num' = '3', 'sink.distribution-mode'= '%s')"),
                        distributionMode));

        String insertSql =
                ("INSERT INTO "
                        + scopedSinkTest
                        + "(a, b, c) "
                        + "VALUES (1, 3501, 'Tim'), "
                        + "(2, 3502, 'Fabian'), "
                        + "(3, 3503, 'coco'), "
                        + "(4, 3504, 'jerry'), "
                        + "(5, 3505, 'piggy'), "
                        + "(6, 3506, 'stave')");
        if (distributionMode == DistributionMode.PARTITION_DYNAMIC) {
            assertThatThrownBy(() -> tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN))
                    .hasMessageContaining(
                            "Unsupported distribution mode: PARTITION_DYNAMIC for primary key table");
            return;
        }
        if (distributionMode == DistributionMode.ADAPTIVE_RANGE) {
            assertThatThrownBy(() -> tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN))
                    .hasStackTraceContaining("ADAPTIVE_RANGE is only supported for log tables");
            return;
        }

        String insertPlan = tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN);
        if (distributionMode == DistributionMode.BUCKET) {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"BUCKET\"");
        } else if (distributionMode == DistributionMode.BUCKET_BALANCE) {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"BUCKET_BALANCE\"");
        } else if (distributionMode == DistributionMode.AUTO
                || distributionMode == DistributionMode.NONE) {
            assertThat(insertPlan).contains("\"ship_strategy\" : \"FORWARD\"");
        }
        assertThat(insertPlan).doesNotContain("\"ship_strategy\" : \"REBALANCE\"");

        tEnv.executeSql(insertSql).await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Tim]", "+I[2, 3502, Fabian]",
                        "+I[3, 3503, coco]", "+I[4, 3504, jerry]",
                        "+I[5, 3505, piggy]", "+I[6, 3506, stave]");
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + "(c, b, a) "
                                + "VALUES "
                                + "('Timmy', 501, 11), "
                                + "('Fab', 502, 12), "
                                + "('cony', 503, 13), "
                                + "('jemmy', 504, 14), "
                                + "('pig', 505, 15), "
                                + "('stephen', 506, 16)"))
                .await();
        expectedRows =
                Arrays.asList(
                        "+I[11, 501, Timmy]", "+I[12, 502, Fab]",
                        "+I[13, 503, cony]", "+I[14, 504, jemmy]",
                        "+I[15, 505, pig]", "+I[16, 506, stephen]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    @MultiVersionTest
    void testAggregationMergeEngineRejectsBucketBalance() {
        // Undo Recovery for aggregation tables assumes one writer per bucket, while
        // bucket_balance may fan one bucket out to several subtasks, so the combination
        // must be rejected when the sink is planned.
        tEnv.executeSql(
                "create table agg_bucket_balance_sink (a int not null primary key not enforced, "
                        + "b int) "
                        + "with('table.merge-engine' = 'aggregation', "
                        + "'fields.b.agg' = 'sum', "
                        + "'sink.distribution-mode' = 'bucket_balance')");

        String insertSql = "INSERT INTO agg_bucket_balance_sink VALUES (1, 1)";
        assertThatThrownBy(() -> tEnv.explainSql(insertSql, ExplainDetail.JSON_EXECUTION_PLAN))
                .hasStackTraceContaining("is not supported when Undo Recovery is enabled")
                .hasStackTraceContaining("Please use 'bucket' or 'auto'");
    }

    @Test
    void testPutDuringAddColumn() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedSinkTest
                        + " (a int not null primary key not enforced, b bigint, c string)"));
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + " "
                                + "VALUES (1, 3501, 'Tim'), "
                                + "(2, 3502, 'Fabian'), "
                                + "(3, 3503, 'coco') "))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        // add new column
        tEnv.executeSql(("alter table " + scopedSinkTest + " add add_column int")).await();
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + " "
                                + "VALUES (4, 3504, 'jerry', 4), "
                                + "(5, 3505, 'piggy', 5), "
                                + "(6, 3506, 'stave', 6)"))
                .await();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Tim]", "+I[2, 3502, Fabian]",
                        "+I[3, 3503, coco]", "+I[4, 3504, jerry]",
                        "+I[5, 3505, piggy]", "+I[6, 3506, stave]");
        // read with old schema
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        // read with new schema.
        rowIter = tEnv.executeSql("select * from " + scopedSinkTest).collect();
        expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Tim, null]", "+I[2, 3502, Fabian, null]",
                        "+I[3, 3503, coco, null]", "+I[4, 3504, jerry, 4]",
                        "+I[5, 3505, piggy, 5]", "+I[6, 3506, stave, 6]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    @MultiVersionTest
    void testPartialUpsert() throws Exception {
        disableSinkRequireOnConflict();
        tEnv.executeSql(
                ("create table "
                        + scopedSinkTest
                        + " (a int not null primary key not enforced, b bigint, c string) with('bucket.num' = '3')"));

        // partial insert
        tEnv.executeSql(("INSERT INTO " + scopedSinkTest + "(a, b) VALUES (1, 111), (2, 222)"))
                .await();
        tEnv.executeSql(("INSERT INTO " + scopedSinkTest + "(c, a) VALUES ('c1', 1), ('c2', 2)"))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();

        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 111, null]",
                        "+I[2, 222, null]",
                        "-U[1, 111, null]",
                        "+U[1, 111, c1]",
                        "-U[2, 222, null]",
                        "+U[2, 222, c2]");
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // partial delete
        org.apache.flink.table.api.Table changeLogTable =
                tEnv.fromChangelogStream(
                        env.fromElements(
                                        Row.ofKind(
                                                org.apache.flink.types.RowKind.INSERT,
                                                1,
                                                333L,
                                                "c11"),
                                        Row.ofKind(
                                                org.apache.flink.types.RowKind.DELETE,
                                                1,
                                                333L,
                                                "c11"))
                                .returns(Types.ROW(Types.INT, Types.LONG, Types.STRING)));
        tEnv.createTemporaryView("changeLog", changeLogTable);

        // check the target fields in row 1 is set to null
        tEnv.executeSql(("INSERT INTO " + scopedSinkTest + "(a, b) SELECT f0, f1 FROM changeLog"))
                .await();
        expectedRows =
                Arrays.asList(
                        "-U[1, 111, c1]", "+U[1, 333, c1]", "-U[1, 333, c1]", "+U[1, null, c1]");
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // check the row 1 will be deleted finally since all the fields in the row are set to null
        tEnv.executeSql(("INSERT INTO " + scopedSinkTest + "(a, c) SELECT f0, f2 FROM changeLog"))
                .await();
        expectedRows = Arrays.asList("-U[1, null, c1]", "+U[1, null, c11]", "-D[1, null, c11]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testPartialUpsertDuringAddColumn() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedSinkTest
                        + " (a int not null primary key not enforced, b bigint, c string) with('bucket.num' = '3')"));

        // partial insert
        tEnv.executeSql(("INSERT INTO " + scopedSinkTest + "(a, b) VALUES (1, 111), (2, 222)"))
                .await();
        tEnv.executeSql(("INSERT INTO " + scopedSinkTest + "(c, a) VALUES ('c1', 1), ('c2', 2)"))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedSinkTest).collect();
        // add new column
        tEnv.executeSql(("alter table " + scopedSinkTest + " add add_column string")).await();
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedSinkTest
                                + "(add_column, a ) VALUES ('new_value', 1), ('new_value', 2)"))
                .await();

        // read with old schema
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 111, null]",
                        "+I[2, 222, null]",
                        "-U[1, 111, null]",
                        "+U[1, 111, c1]",
                        "-U[2, 222, null]",
                        "+U[2, 222, c2]",
                        "-U[1, 111, c1]",
                        "+U[1, 111, c1]",
                        "-U[2, 222, c2]",
                        "+U[2, 222, c2]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        // read with new schema
        CloseableIterator<Row> newSchemaRowIter =
                tEnv.executeSql(
                                ("select * from "
                                        + scopedSinkTest
                                        + " /*+ OPTIONS('scan.startup.mode' = 'earliest') */ "))
                        .collect();
        expectedRows =
                Arrays.asList(
                        "+I[1, 111, null, null]",
                        "+I[2, 222, null, null]",
                        "-U[1, 111, null, null]",
                        "+U[1, 111, c1, null]",
                        "-U[2, 222, null, null]",
                        "+U[2, 222, c2, null]",
                        "-U[1, 111, c1, null]",
                        "+U[1, 111, c1, new_value]",
                        "-U[2, 222, c2, null]",
                        "+U[2, 222, c2, new_value]");
        assertResultsIgnoreOrder(newSchemaRowIter, expectedRows, true);
    }

    @Test
    void testFirstRowMergeEngine() throws Exception {
        tEnv.executeSql(
                "create table first_row_source (a int not null primary key not enforced,"
                        + " b string) with('table.merge-engine' = 'first_row')");
        tEnv.executeSql("create table log_sink (a int, b string)");

        // insert the primary table with first_row merge engine into the log table to verify that
        // the first_row merge engine only generates append-only stream
        JobClient insertJobClient =
                tEnv.executeSql("insert into log_sink select * from first_row_source")
                        .getJobClient()
                        .get();

        // insert once
        tEnv.executeSql(
                        "insert into first_row_source(a, b) VALUES (1, 'v1'), (2, 'v2'), (1, 'v11'), (3, 'v3')")
                .await();

        CloseableIterator<Row> rowIter = tEnv.executeSql("select * from log_sink").collect();

        List<String> expectedRows = Arrays.asList("+I[1, v1]", "+I[2, v2]", "+I[3, v3]");

        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // insert again
        tEnv.executeSql("insert into first_row_source(a, b) VALUES (3, 'v33'), (4, 'v44')").await();
        expectedRows = Collections.singletonList("+I[4, v44]");
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // insert with all keys already exists.
        tEnv.executeSql("insert into first_row_source(a, b) VALUES (3, 'v333'), (4, 'v444')")
                .await();

        tEnv.executeSql("insert into first_row_source(a, b) VALUES (5, 'v5')").await();
        expectedRows = Collections.singletonList("+I[5, v5]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        insertJobClient.cancel().get();
    }

    @Test
    void testInsertWithoutSpecifiedCols() {
        tEnv.executeSql("create table sink_insert_all (a int, b bigint, c string)");
        tEnv.executeSql("create table source_insert_all (a int, b bigint, c string)");
        // we just use explain to reduce test time
        String expectPlan =
                "== Abstract Syntax Tree ==\n"
                        + "LogicalSink(table=[testcatalog.defaultdb.sink_insert_all], fields=[a, b, c])\n"
                        + "+- LogicalProject(a=[$0], b=[$1], c=[$2])\n"
                        + "   +- LogicalTableScan(table=[[testcatalog, defaultdb, source_insert_all]])\n"
                        + "\n"
                        + "== Optimized Physical Plan ==\n"
                        + "Sink(table=[testcatalog.defaultdb.sink_insert_all], fields=[a, b, c])\n"
                        + "+- TableSourceScan(table=[[testcatalog, defaultdb, source_insert_all]], fields=[a, b, c])\n"
                        + "\n"
                        + "== Optimized Execution Plan ==\n"
                        + "Sink(table=[testcatalog.defaultdb.sink_insert_all], fields=[a, b, c])\n"
                        + "+- TableSourceScan(table=[[testcatalog, defaultdb, source_insert_all]], fields=[a, b, c])\n";
        assertThat(tEnv.explainSql("insert into sink_insert_all select * from source_insert_all"))
                .isEqualTo(expectPlan);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @MultiVersionTest
    void testIgnoreDelete(boolean isPrimaryKeyTable) throws Exception {
        if (isPrimaryKeyTable) {
            disableSinkRequireOnConflict();
        }
        String sinkName =
                isPrimaryKeyTable
                        ? "ignore_delete_primary_key_table_sink"
                        : "ignore_delete_log_table_sink";
        String sourceName = isPrimaryKeyTable ? "source_primary_key_table" : "source_log_table";
        org.apache.flink.table.api.Table cdcSourceData =
                tEnv.fromChangelogStream(
                        env.fromCollection(
                                Arrays.asList(
                                        Row.ofKind(RowKind.INSERT, 1, 3501L, "Tim"),
                                        Row.ofKind(RowKind.DELETE, 1, 3501L, "Tim"),
                                        Row.ofKind(RowKind.INSERT, 2, 3502L, "Fabian"),
                                        Row.ofKind(RowKind.UPDATE_BEFORE, 2, 3502L, "Fabian"),
                                        Row.ofKind(RowKind.UPDATE_AFTER, 3, 3503L, "coco"))));
        tEnv.createTemporaryView(String.format("%s", sourceName), cdcSourceData);

        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + "a int not null, "
                                + "b bigint, "
                                + "c string "
                                + (isPrimaryKeyTable ? ", primary key (a) NOT ENFORCED" : "")
                                + ") with('bucket.num' = '3',"
                                + " 'sink.ignore-delete'='true')",
                        sinkName));
        tEnv.executeSql(String.format("INSERT INTO %s SELECT * FROM %s", sinkName, sourceName))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql(String.format("select * from %s", sinkName)).collect();
        List<String> expectedRows =
                Arrays.asList("+I[1, 3501, Tim]", "+I[2, 3502, Fabian]", "+I[3, 3503, coco]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @ParameterizedTest
    @MethodSource("writePartitionedTableParams")
    void testWritePartitionedTable(boolean isPrimaryKeyTable, boolean isAutoPartition)
            throws Exception {
        String tableName =
                tableNames.tableName(
                        String.format(
                                "%s_partitioned_%s_table_sink",
                                isPrimaryKeyTable ? "primary_key" : "log",
                                isAutoPartition ? "auto" : ""));
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);

        Collection<String> partitions;
        if (isAutoPartition) {
            tEnv.executeSql(
                    String.format(
                            "create table %s ("
                                    + "a int not null,"
                                    + " b bigint, "
                                    + "c string"
                                    + (isPrimaryKeyTable ? ", primary key (a,c) NOT ENFORCED" : "")
                                    + ")"
                                    + " partitioned by (c) "
                                    + "with ('table.auto-partition.enabled' = 'true',"
                                    + " 'table.auto-partition.time-unit' = 'year')",
                            tableName));
            partitions =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath)
                            .values();
        } else {
            tEnv.executeSql(
                    String.format(
                            "create table %s ("
                                    + "a int not null,"
                                    + " b bigint, "
                                    + "c string"
                                    + (isPrimaryKeyTable ? ", primary key (a,c) NOT ENFORCED" : "")
                                    + ")"
                                    + " partitioned by (c) ",
                            tableName));
            int currentYear = LocalDate.now().getYear();
            tEnv.executeSql(
                    String.format(
                            "alter table %s add partition (c = '%s')", tableName, currentYear));
            partitions =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath, 1)
                            .values();
        }

        InsertAndExpectValues insertAndExpectValues = rowsToInsertInto(partitions);

        List<String> insertValues = insertAndExpectValues.insertValues;
        List<String> expectedRows = insertAndExpectValues.expectedRows;

        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s(a, b, c) " + "VALUES %s",
                                tableName, String.join(", ", insertValues)))
                .await();

        // This test requires dynamically discovering newly created partitions, so
        // 'scan.partition.discovery.interval' needs to be set to 2s (default is 1 minute),
        // otherwise the test may hang for 1 minute.
        CloseableIterator<Row> rowIter =
                tEnv.executeSql(
                                String.format(
                                        "select * from %s /*+ OPTIONS('scan.partition.discovery.interval' = '2s') */",
                                        tableName))
                        .collect();
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // create two partitions, write data to the new partitions
        List<String> newPartitions = Arrays.asList("2030", "2031");
        tEnv.executeSql(
                String.format("alter table %s add partition (c = '%s')", tableName, "2030"));
        tEnv.executeSql(
                String.format("alter table %s add partition (c = '%s')", tableName, "2031"));

        // insert into the new partition again, check we can read the data
        // in new partitions
        insertAndExpectValues = rowsToInsertInto(newPartitions);
        insertValues = insertAndExpectValues.insertValues;
        expectedRows = insertAndExpectValues.expectedRows;
        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s(a, b, c) " + "VALUES %s",
                                tableName, String.join(", ", insertValues)))
                .await();
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // test insert new added partitions
        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s PARTITION (c = 2030) values (22, 2222), (33, 3333)",
                                tableName))
                .await();
        assertResultsIgnoreOrder(
                rowIter, Arrays.asList("+I[22, 2222, 2030]", "+I[33, 3333, 2030]"), true);
    }

    @Test
    void testUpdateOnSequenceGroupTable() throws Exception {
        String table = tableNames.tableName("orders");
        tBatchEnv.executeSql(
                "CREATE TABLE "
                        + table
                        + " (order_id INT NOT NULL PRIMARY KEY NOT ENFORCED, pay_status STRING,"
                        + " pay_time BIGINT, remark STRING) WITH ("
                        + "'sequence-group.payment.sequence-by' = 'pay_time',"
                        + "'sequence-group.payment.columns' = 'pay_status')");
        String select = "SELECT * FROM " + table + " WHERE order_id = 1";
        String update = "UPDATE " + table + " SET ";
        String where = " WHERE order_id = 1";
        String insert = "INSERT INTO " + table + " (order_id, pay_status, pay_time) VALUES ";

        // The ungrouped column keeps the row present even when the sequence is null.
        tBatchEnv
                .executeSql("INSERT INTO " + table + " (order_id, remark) VALUES (1, 'new')")
                .await();
        assertQueryResultExactOrder(
                tBatchEnv, select, Collections.singletonList("+I[1, null, null, new]"));
        assertThatThrownBy(() -> tBatchEnv.executeSql(update + "pay_status = 'manual'" + where))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("pay_status")
                .hasMessageContaining("INSERT INTO");

        tBatchEnv.executeSql(insert + "(1, 'paid', 200)").await();
        for (String assignment :
                Arrays.asList(
                        "pay_time = 50",
                        "pay_status = 'manual'",
                        "remark = 'changed', pay_status = 'manual', pay_time = 50")) {
            assertThatThrownBy(() -> tBatchEnv.executeSql(update + assignment + where))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("sequence group");
        }

        tBatchEnv.executeSql(update + "remark = 'checked' WHERE pay_time = 200").await();
        assertQueryResultExactOrder(
                tBatchEnv, select, Collections.singletonList("+I[1, paid, 200, checked]"));
        tBatchEnv.executeSql(insert + "(1, 'manual', 200)").await();
        assertQueryResultExactOrder(
                tBatchEnv, select, Collections.singletonList("+I[1, manual, 200, checked]"));
        tBatchEnv.executeSql("DELETE FROM " + table + where).await();
        assertQueryResultExactOrder(
                tBatchEnv, select, Collections.singletonList("+I[1, null, 200, checked]"));
    }

    @Test
    void testDeleteAndUpdateStmtOnPkTable() throws Exception {
        String tableName = tableNames.tableName("pk_table_delete_test");
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint, "
                                + " c string,"
                                + " primary key (a) not enforced"
                                + ")",
                        tableName));
        // test delete data with non-exists key.
        tBatchEnv.executeSql("DELETE FROM " + tableName + " WHERE a = 5").await();

        List<String> insertValues =
                Arrays.asList(
                        "(1, 3501, 'Beijing')",
                        "(2, 3502, 'Shanghai')",
                        "(3, 3503, 'Berlin')",
                        "(4, 3504, 'Seattle')",
                        "(5, 3505, 'Boston')",
                        "(6, 3506, 'London')");
        tBatchEnv
                .executeSql(
                        String.format(
                                "INSERT INTO %s(a,b,c) VALUES %s",
                                tableName, String.join(", ", insertValues)))
                .await();

        // test delete row5
        tBatchEnv.executeSql("DELETE FROM " + tableName + " WHERE a = 5").await();
        CloseableIterator<Row> rowIter =
                tBatchEnv
                        .executeSql(String.format("select * from %s WHERE a = 5", tableName))
                        .collect();
        assertThat(rowIter.hasNext()).isFalse();

        // test delete data with non-exists key.
        tBatchEnv.executeSql("DELETE FROM " + tableName + " WHERE a = 15").await();

        // test update row4
        tBatchEnv.executeSql("UPDATE " + tableName + " SET c = 'New York' WHERE a = 4").await();
        CloseableIterator<Row> row4 =
                tBatchEnv
                        .executeSql(String.format("select * from %s WHERE a = 4", tableName))
                        .collect();
        List<String> expected = Collections.singletonList("+I[4, 3504, New York]");
        assertResultsIgnoreOrder(row4, expected, true);

        // use stream env to assert changelogs
        CloseableIterator<Row> changelogIter =
                tEnv.executeSql(
                                String.format(
                                        "select * from %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                                        tableName))
                        .collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Beijing]",
                        "+I[2, 3502, Shanghai]",
                        "+I[3, 3503, Berlin]",
                        "+I[4, 3504, Seattle]",
                        "+I[5, 3505, Boston]",
                        "+I[6, 3506, London]",
                        "-D[5, 3505, Boston]",
                        "-U[4, 3504, Seattle]",
                        "+U[4, 3504, New York]");
        assertResultsIgnoreOrder(changelogIter, expectedRows, true);

        // test schema evolution.
        tBatchEnv
                .executeSql(String.format("alter table %s add new_added_column int", tableName))
                .await();
        tBatchEnv
                .executeSql("UPDATE " + tableName + " SET new_added_column = 2 WHERE a = 4")
                .await();
        CloseableIterator<Row> row5 =
                tBatchEnv
                        .executeSql(String.format("select * from %s WHERE a = 4", tableName))
                        .collect();
        expected = Collections.singletonList("+I[4, 3504, New York, 2]");
        assertResultsIgnoreOrder(row5, expected, true);
    }

    @Test
    void testBatchDeleteAndUpdateStmtOnPkTable() throws Exception {
        String tableName = tableNames.tableName("pk_table_batch_delete_update_test");
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint, "
                                + " c string,"
                                + " primary key (a) not enforced"
                                + ")",
                        tableName));
        List<String> insertValues =
                Arrays.asList(
                        "(1, 3501, 'Beijing')",
                        "(2, 3502, 'Shanghai')",
                        "(3, 3503, 'Berlin')",
                        "(4, 3504, 'Seattle')",
                        "(5, 3505, 'Boston')",
                        "(6, 3506, 'London')");
        tBatchEnv
                .executeSql(
                        String.format(
                                "INSERT INTO %s(a,b,c) VALUES %s",
                                tableName, String.join(", ", insertValues)))
                .await();

        tBatchEnv.executeSql("UPDATE " + tableName + " SET c = 'China' WHERE b <= 3503").await();

        CloseableIterator<Row> rowIter =
                tBatchEnv.executeSql(String.format("select * from %s", tableName)).collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, China]",
                        "+I[2, 3502, China]",
                        "+I[3, 3503, China]",
                        "+I[4, 3504, Seattle]",
                        "+I[5, 3505, Boston]",
                        "+I[6, 3506, London]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        tBatchEnv.executeSql("DELETE FROM " + tableName + " WHERE b >= 3504").await();

        rowIter = tBatchEnv.executeSql(String.format("select * from %s", tableName)).collect();
        expectedRows =
                Arrays.asList("+I[1, 3501, China]", "+I[2, 3502, China]", "+I[3, 3503, China]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);

        CloseableIterator<Row> changelogIter =
                tEnv.executeSql(
                                String.format(
                                        "select * from %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                                        tableName))
                        .collect();
        expectedRows =
                Arrays.asList(
                        "+I[1, 3501, Beijing]",
                        "+I[2, 3502, Shanghai]",
                        "+I[3, 3503, Berlin]",
                        "+I[4, 3504, Seattle]",
                        "+I[5, 3505, Boston]",
                        "+I[6, 3506, London]",
                        "-U[1, 3501, Beijing]",
                        "+U[1, 3501, China]",
                        "-U[2, 3502, Shanghai]",
                        "+U[2, 3502, China]",
                        "-U[3, 3503, Berlin]",
                        "+U[3, 3503, China]",
                        "-D[4, 3504, Seattle]",
                        "-D[5, 3505, Boston]",
                        "-D[6, 3506, London]");
        assertResultsIgnoreOrder(changelogIter, expectedRows, true);
    }

    @Test
    void testDeleteAndUpdateStmtOnPartitionedPkTable() throws Exception {
        String tableName = tableNames.tableName("partitioned_pk_table_delete_test");
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint, "
                                + " c string,"
                                + " primary key (a, c) not enforced"
                                + ") partitioned by (c)"
                                + " with ('table.auto-partition.enabled' = 'true',"
                                + " 'table.auto-partition.time-unit' = 'year')",
                        tableName));
        Collection<String> partitions =
                waitUntilPartitions(
                                FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                                TablePath.of(DEFAULT_DB, tableName))
                        .values();
        String partition = partitions.iterator().next();
        List<String> insertValues =
                Arrays.asList(
                        "(1, 3501, '" + partition + "')",
                        "(2, 3502, '" + partition + "')",
                        "(3, 3503, '" + partition + "')",
                        "(4, 3504, '" + partition + "')",
                        "(5, 3505, '" + partition + "')",
                        "(6, 3506, '" + partition + "')");
        tBatchEnv
                .executeSql(
                        String.format(
                                "INSERT INTO %s(a,b,c) VALUES %s",
                                tableName, String.join(", ", insertValues)))
                .await();

        // test delete row5
        tBatchEnv
                .executeSql("DELETE FROM " + tableName + " WHERE a = 5 AND c = '" + partition + "'")
                .await();
        CloseableIterator<Row> rowIter =
                tBatchEnv
                        .executeSql(
                                String.format(
                                        "select * from %s WHERE a = 5 AND c = '%s'",
                                        tableName, partition))
                        .collect();
        assertThat(rowIter.hasNext()).isFalse();

        // test update row4
        tBatchEnv
                .executeSql(
                        "UPDATE "
                                + tableName
                                + " SET b = 4004 WHERE a = 4 AND c = '"
                                + partition
                                + "'")
                .await();
        CloseableIterator<Row> row4 =
                tBatchEnv
                        .executeSql(
                                String.format(
                                        "select * from %s WHERE a = 4 AND c = '%s'",
                                        tableName, partition))
                        .collect();
        List<String> expected = Collections.singletonList("+I[4, 4004, " + partition + "]");
        assertResultsIgnoreOrder(row4, expected, true);

        // use stream env to assert changelogs
        CloseableIterator<Row> changelogIter =
                tEnv.executeSql(
                                String.format(
                                        "select * from %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                                        tableName))
                        .collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, 3501, " + partition + "]",
                        "+I[2, 3502, " + partition + "]",
                        "+I[3, 3503, " + partition + "]",
                        "+I[4, 3504, " + partition + "]",
                        "+I[5, 3505, " + partition + "]",
                        "+I[6, 3506, " + partition + "]",
                        "-D[5, 3505, " + partition + "]",
                        "-U[4, 3504, " + partition + "]",
                        "+U[4, 4004, " + partition + "]");
        assertResultsIgnoreOrder(changelogIter, expectedRows, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testUnsupportedDeleteAndUpdateStmtOnLogTable(boolean isPartitionedTable) {
        String tableName =
                tableNames.tableName(
                        isPartitionedTable
                                ? "partitioned_log_table_delete_test"
                                : "log_table_delete_test");
        String partitionedTableStmt =
                " partitioned by (c) with ('table.auto-partition.enabled' = 'true','table.auto-partition.time-unit' = 'year')";
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint, "
                                + " c string"
                                + ")"
                                + (isPartitionedTable ? partitionedTableStmt : ""),
                        tableName));
        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("DELETE FROM " + tableName + " WHERE a = 1")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Log Table doesn't support DELETE and UPDATE statements.");

        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql(
                                                "UPDATE "
                                                        + tableName
                                                        + " SET c = 'New York' WHERE a = 4")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Log Table doesn't support DELETE and UPDATE statements.");
    }

    @Test
    void testBatchDeleteAndUpdateStmtOnPartialPK() throws Exception {
        // test primary-key table
        String t1 = "t1";
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint not null, "
                                + " c string,"
                                + " primary key (a, b) not enforced"
                                + ")",
                        t1));
        tBatchEnv
                .executeSql(
                        "INSERT INTO "
                                + t1
                                + "(a, b, c) VALUES"
                                + "(1, 1001, 'Beijing'),"
                                + "(1, 1002, 'Shanghai'),"
                                + "(2, 2001, 'Berlin')")
                .await();
        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("UPDATE " + t1 + " SET b = 4004 WHERE a = 1")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(
                        "Updates to primary keys are not supported, primaryKeys ([a, b]), updatedColumns ([b])");

        tBatchEnv.executeSql("UPDATE " + t1 + " SET c = 'China' WHERE a = 1").await();
        CloseableIterator<Row> rowIter =
                tBatchEnv.executeSql(String.format("select * from %s", t1)).collect();
        assertResultsIgnoreOrder(
                rowIter,
                Arrays.asList("+I[1, 1001, China]", "+I[1, 1002, China]", "+I[2, 2001, Berlin]"),
                true);

        tBatchEnv.executeSql("DELETE FROM " + t1 + " WHERE a = 1").await();
        rowIter = tBatchEnv.executeSql(String.format("select * from %s", t1)).collect();
        assertResultsIgnoreOrder(rowIter, Collections.singletonList("+I[2, 2001, Berlin]"), true);

        // test partitioned primary-key table
        String t2 = "t2";
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint not null, "
                                + " c string,"
                                + " primary key (a, c) not enforced"
                                + ") partitioned by (c)"
                                + " with ('table.auto-partition.enabled' = 'true',"
                                + " 'table.auto-partition.time-unit' = 'year')",
                        t2));
        Collection<String> partitions =
                waitUntilPartitions(
                                FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                                TablePath.of(DEFAULT_DB, t2))
                        .values();
        String partition1 = partitions.iterator().next();
        String partition2 = partition1.equals("2030") ? "2031" : "2030";
        tBatchEnv.executeSql(
                String.format("alter table %s add partition (c = '%s')", t2, partition2));
        tBatchEnv
                .executeSql(
                        "INSERT INTO "
                                + t2
                                + "(a, b, c) VALUES"
                                + "(1, 1001, '"
                                + partition1
                                + "'),"
                                + "(1, 1002, '"
                                + partition2
                                + "'),"
                                + "(2, 2001, '"
                                + partition2
                                + "')")
                .await();
        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("UPDATE " + t2 + " SET c = '2028' WHERE a = 1")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(
                        "Updates to primary keys are not supported, primaryKeys ([a, c]), updatedColumns ([c])");

        tBatchEnv.executeSql("UPDATE " + t2 + " SET b = 4004 WHERE a = 1").await();
        rowIter = tBatchEnv.executeSql(String.format("select * from %s", t2)).collect();
        assertResultsIgnoreOrder(
                rowIter,
                Arrays.asList(
                        "+I[1, 4004, " + partition1 + "]",
                        "+I[1, 4004, " + partition2 + "]",
                        "+I[2, 2001, " + partition2 + "]"),
                true);

        tBatchEnv.executeSql("DELETE FROM " + t2 + " WHERE a = 1").await();
        rowIter = tBatchEnv.executeSql(String.format("select * from %s", t2)).collect();
        assertResultsIgnoreOrder(
                rowIter, Collections.singletonList("+I[2, 2001, " + partition2 + "]"), true);

        tBatchEnv
                .executeSql(
                        "INSERT INTO " + t2 + "(a, b, c) VALUES (3, 3001, '" + partition1 + "')")
                .await();

        // test delete rows by partition-only filter.
        tBatchEnv.executeSql("DELETE FROM " + t2 + " WHERE c = '" + partition2 + "'").await();
        rowIter = tBatchEnv.executeSql(String.format("select * from %s", t2)).collect();
        assertResultsIgnoreOrder(
                rowIter, Collections.singletonList("+I[3, 3001, " + partition1 + "]"), true);
    }

    @Test
    void testUnsupportedStmtOnFirstRowMergeEngine() {
        String t1 = "firstRowMergeEngineTable";
        TablePath tablePath = TablePath.of(DEFAULT_DB, t1);
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint null, "
                                + " c string null, "
                                + " primary key (a) not enforced"
                                + ") with ('table.merge-engine' = 'first_row')",
                        t1));
        assertThatThrownBy(() -> tBatchEnv.executeSql("DELETE FROM " + t1 + " WHERE a = 1").await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Table %s uses the 'FIRST_ROW' merge engine which does not support DELETE or UPDATE statements.",
                        tablePath);

        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("UPDATE " + t1 + " SET b = 4004 WHERE a = 1")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Table %s uses the 'FIRST_ROW' merge engine which does not support DELETE or UPDATE statements.",
                        tablePath);

        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("INSERT INTO " + t1 + "(a, c) VALUES(1, 'c1')")
                                        .await())
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Table %s uses the 'FIRST_ROW' merge engine which does not support partial updates."
                                + " Please make sure the number of specified columns in INSERT INTO matches columns of the Fluss table.",
                        tablePath);
    }

    @Test
    void testUnsupportedStmtOnVersionMergeEngine() {
        String t1 = "versionMergeEngineTable";
        TablePath tablePath = TablePath.of(DEFAULT_DB, t1);
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint null, "
                                + " c string null, "
                                + " primary key (a) not enforced"
                                + ") with ('table.merge-engine' = 'versioned', "
                                + "'table.merge-engine.versioned.ver-column' = 'b')",
                        t1));
        assertThatThrownBy(() -> tBatchEnv.executeSql("DELETE FROM " + t1 + " WHERE a = 1").await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Table %s uses the 'VERSIONED' merge engine which does not support DELETE or UPDATE statements.",
                        tablePath);

        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("UPDATE " + t1 + " SET b = 4004 WHERE a = 1")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Table %s uses the 'VERSIONED' merge engine which does not support DELETE or UPDATE statements.",
                        tablePath);

        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("INSERT INTO " + t1 + "(a, c) VALUES(1, 'c1')")
                                        .await())
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Table %s uses the 'VERSIONED' merge engine which does not support partial updates."
                                + " Please make sure the number of specified columns in INSERT INTO matches columns of the Fluss table.",
                        tablePath);
    }

    @Test
    @MultiVersionTest
    void testSkipUnchangedUpsertsSupportsMutations() throws Exception {
        String tableName = tableNames.tableName("skipUnchangedUpsertsTable");
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint null, "
                                + " c string null, "
                                + " primary key (a) not enforced"
                                + ") with ('table.upsert.skip-unchanged' = 'true')",
                        tableName));

        tBatchEnv
                .executeSql(
                        String.format(
                                "INSERT INTO %s VALUES (1, 10, 'initial'), (2, 20, 'delete')",
                                tableName))
                .await();

        // Verify that the Flink sink accepts partial updates with unchanged writes skipped.
        tBatchEnv
                .executeSql(String.format("INSERT INTO %s (a, c) VALUES (1, 'partial')", tableName))
                .await();

        // Verify that row-level UPDATE and DELETE statements are accepted as well.
        tBatchEnv.executeSql(String.format("UPDATE %s SET b = 11 WHERE a = 1", tableName)).await();
        tBatchEnv.executeSql(String.format("DELETE FROM %s WHERE a = 2", tableName)).await();

        CloseableIterator<Row> rowIter =
                tBatchEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        assertResultsIgnoreOrder(rowIter, Collections.singletonList("+I[1, 11, partial]"), true);
    }

    @Test
    @MultiVersionTest
    void testSkipUnchangedUpsertsRejectsWalImage() {
        assertThatThrownBy(
                        () ->
                                tBatchEnv.executeSql(
                                        "create table skip_unchanged_wal ("
                                                + "a int not null, b string, primary key (a) not enforced"
                                                + ") with ('table.upsert.skip-unchanged' = 'true', "
                                                + "'table.changelog.image' = 'wal')"))
                .rootCause()
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("table.upsert.skip-unchanged")
                .hasMessageContaining("table.changelog.image");
    }

    @Test
    @MultiVersionTest
    void testSkipUnchangedUpsertsRejectsKvTtl() {
        assertThatThrownBy(
                        () ->
                                tBatchEnv.executeSql(
                                        "create table skip_unchanged_ttl ("
                                                + "a int not null, b string, primary key (a) not enforced"
                                                + ") with ('table.upsert.skip-unchanged' = 'true', "
                                                + "'table.kv.ttl' = '1 h')"))
                .rootCause()
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("table.upsert.skip-unchanged")
                .hasMessageContaining("table.kv.ttl");
    }

    @Test
    void testVersionMergeEngineWithTypeBigint() throws Exception {
        tEnv.executeSql(
                ("create table "
                        + scopedMergeEngineWithVersion
                        + " (a int not null primary key not enforced,"
                        + " b string, ts bigint) with('table.merge-engine' = 'versioned',"
                        + "'table.merge-engine.versioned.ver-column' = 'ts')"));

        // insert once
        tEnv.executeSql(
                        ("insert into "
                                + scopedMergeEngineWithVersion
                                + " (a, b, ts) VALUES "
                                + "(1, 'v1', 1000), (2, 'v2', 1000), (1, 'v11', 999), (3, 'v3', 1000)"))
                .await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedMergeEngineWithVersion).collect();

        // id=1 not update
        List<String> expectedRows =
                Arrays.asList("+I[1, v1, 1000]", "+I[2, v2, 1000]", "+I[3, v3, 1000]");

        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // insert again, update id=3 and id=2 (>= old version), insert id=4, ignore id=1
        tEnv.executeSql(
                        ("insert into "
                                + scopedMergeEngineWithVersion
                                + " (a, b, ts) VALUES "
                                + "(3, 'v33', 1001), (4, 'v44', 1000), (1, 'v11', 999), (2, 'v22', 1000)"))
                .await();
        expectedRows =
                Arrays.asList(
                        "-U[3, v3, 1000]",
                        "+U[3, v33, 1001]",
                        "+I[4, v44, 1000]",
                        "-U[2, v2, 1000]",
                        "+U[2, v22, 1000]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testVersionMergeEngineWithTypeTimestamp() throws Exception {
        tEnv.executeSql(
                        ("create table "
                                + scopedMergeEngineWithVersion
                                + " (a int not null primary key not enforced,"
                                + " b string, ts TIMESTAMP(3)) with('table.merge-engine' = 'versioned',"
                                + "'table.merge-engine.versioned.ver-column' = 'ts')"))
                .await();
        // insert once
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedMergeEngineWithVersion
                                + " (a, b, ts) VALUES "
                                + "(1, 'v1', TIMESTAMP '2024-12-27 12:00:00.123'), "
                                + "(2, 'v2', TIMESTAMP '2024-12-27 12:00:00.123'), "
                                + "(3, 'v3', TIMESTAMP '2024-12-27 12:00:00.123');"))
                .await();
        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedMergeEngineWithVersion).collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, v1, 2024-12-27T12:00:00.123]",
                        "+I[2, v2, 2024-12-27T12:00:00.123]",
                        "+I[3, v3, 2024-12-27T12:00:00.123]");
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // insert again. id=1 not update, but id=3 updated
        tEnv.executeSql(
                ("INSERT INTO "
                        + scopedMergeEngineWithVersion
                        + " (a, b, ts) VALUES "
                        + "(1, 'v11', TIMESTAMP '2024-12-27 11:59:59.123'), "
                        + "(3, 'v33', TIMESTAMP '2024-12-27 12:00:00.123');"));
        expectedRows =
                Arrays.asList(
                        "-U[3, v3, 2024-12-27T12:00:00.123]",
                        "+U[3, v33, 2024-12-27T12:00:00.123]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testVersionMergeEngineWithTypeTimestampLTZ9() throws Exception {

        tEnv.getConfig().set("table.local-time-zone", "UTC");
        tEnv.executeSql(
                        ("create table "
                                + scopedMergeEngineWithVersion
                                + " (a int not null primary key not enforced,"
                                + " b string, ts TIMESTAMP(9) WITH LOCAL TIME ZONE ) with("
                                + "'table.merge-engine' = 'versioned',"
                                + "'table.merge-engine.versioned.ver-column' = 'ts')"))
                .await();

        // insert once
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedMergeEngineWithVersion
                                + " (a, b, ts) VALUES "
                                + "(1, 'v1', CAST(TIMESTAMP '2024-12-27 12:00:00.123456789' AS TIMESTAMP(9) WITH LOCAL TIME ZONE)), "
                                + "(2, 'v2', CAST(TIMESTAMP '2024-12-27 12:00:00.123456789' AS TIMESTAMP(9) WITH LOCAL TIME ZONE)), "
                                + "(3, 'v3', CAST(TIMESTAMP '2024-12-27 12:00:00.123456789' AS TIMESTAMP(9) WITH LOCAL TIME ZONE));"))
                .await();
        CloseableIterator<Row> rowIter =
                tEnv.executeSql("select * from " + scopedMergeEngineWithVersion).collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, v1, 2024-12-27T12:00:00.123456789Z]",
                        "+I[2, v2, 2024-12-27T12:00:00.123456789Z]",
                        "+I[3, v3, 2024-12-27T12:00:00.123456789Z]");
        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // insert again. id=1 not update, but id=3 updated
        tEnv.executeSql(
                        ("INSERT INTO "
                                + scopedMergeEngineWithVersion
                                + " (a, b, ts) VALUES "
                                + "(1, 'v11', CAST(TIMESTAMP '2024-12-27 12:00:00.123456788' AS TIMESTAMP(9) WITH LOCAL TIME ZONE)), "
                                + "(3, 'v33', CAST(TIMESTAMP '2024-12-27 12:00:00.123456789' AS TIMESTAMP(9) WITH LOCAL TIME ZONE));"))
                .await();
        expectedRows =
                Arrays.asList(
                        "-U[3, v3, 2024-12-27T12:00:00.123456789Z]",
                        "+U[3, v33, 2024-12-27T12:00:00.123456789Z]");

        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testComprehensiveAggregationFunctions() throws Exception {
        // Test all 11 aggregate functions (each function tested once with representative data type)
        tEnv.executeSql(
                "create table comprehensive_agg ("
                        + "id int not null primary key not enforced, "
                        // Numeric aggregations
                        + "sum_int int, "
                        + "sum_double double, "
                        + "product_int int, "
                        // Max/Min aggregations (representative types: int, double, string,
                        // timestamp)
                        + "max_int int, "
                        + "max_timestamp timestamp(3), "
                        + "min_double double, "
                        + "min_string string, "
                        // Value selection aggregations (test with/without nulls)
                        + "first_val int, "
                        + "first_val_non_null int, "
                        + "last_val int, "
                        + "last_val_non_null int, "
                        // Boolean aggregations
                        + "bool_and_val boolean, "
                        + "bool_or_val boolean, "
                        // String aggregation with custom delimiter
                        + "listagg_val string"
                        + ") with ("
                        + "'table.merge-engine' = 'aggregation', "
                        + "'fields.sum_int.agg' = 'sum', "
                        + "'fields.sum_double.agg' = 'sum', "
                        + "'fields.product_int.agg' = 'product', "
                        + "'fields.max_int.agg' = 'max', "
                        + "'fields.max_timestamp.agg' = 'max', "
                        + "'fields.min_double.agg' = 'min', "
                        + "'fields.min_string.agg' = 'min', "
                        + "'fields.first_val.agg' = 'first_value', "
                        + "'fields.first_val_non_null.agg' = 'first_value_ignore_nulls', "
                        + "'fields.last_val.agg' = 'last_value', "
                        + "'fields.last_val_non_null.agg' = 'last_value_ignore_nulls', "
                        + "'fields.bool_and_val.agg' = 'bool_and', "
                        + "'fields.bool_or_val.agg' = 'bool_or', "
                        + "'fields.listagg_val.agg' = 'listagg', "
                        + "'fields.listagg_val.listagg.delimiter' = '|')");

        // Insert first batch - initial values
        tEnv.executeSql(
                        "INSERT INTO comprehensive_agg VALUES ("
                                + "1, " // id
                                + "1000, 10.5, " // sum_int, sum_double
                                + "2, " // product_int
                                + "100, TIMESTAMP '2024-01-15 15:00:00', " // max_int, max_timestamp
                                + "100.0, 'beta', " // min_double, min_string
                                + "100, 100, 100, 100, " // first_value, first_value_ignore_nulls,
                                // last_value, last_value_ignore_nulls
                                + "true, false, " // bool_and_val, bool_or_val
                                + "'alpha'" // listagg_val
                                + ")")
                .await();

        // Insert second batch - trigger aggregation
        tEnv.executeSql(
                        "INSERT INTO comprehensive_agg VALUES ("
                                + "1, " // id
                                + "2000, 20.5, " // sum: 1000+2000=3000, 10.5+20.5=31.0
                                + "3, " // product: 2*3=6
                                + "200, TIMESTAMP '2024-02-01 18:00:00', " // max: 200, 2024-02-01
                                // 18:00
                                + "50.0, 'alpha', " // min: 50.0, alpha
                                + "200, 200, 200, 200, " // first: keep 100, first_ignore_nulls:
                                // 200, last: 200, last_ignore_nulls: 200
                                + "true, true, " // bool_and: true AND true=true, bool_or: false OR
                                // true=true
                                + "'beta'" // listagg: alpha|beta
                                + ")")
                .await();

        // Insert third batch - further aggregation with null handling test
        tEnv.executeSql(
                        "INSERT INTO comprehensive_agg VALUES ("
                                + "1, " // id
                                + "3000, 30.5, " // sum: 3000+3000=6000, 31.0+30.5=61.5
                                + "5, " // product: 6*5=30
                                + "150, TIMESTAMP '2024-01-20 14:00:00', " // max: keep 200, keep
                                // 2024-02-01 18:00
                                + "80.0, 'charlie', " // min: keep 50.0, keep alpha
                                + "300, CAST(NULL AS INT), 300, 300, " // first: keep 100, ignore
                                // null keep 200, last: 300,
                                // last_ignore_nulls: 300
                                + "false, true, " // bool_and: true AND false=false, bool_or: true
                                // OR true=true
                                + "'gamma'" // listagg: alpha|beta|gamma
                                + ")")
                .await();

        // Query and verify aggregated results
        CloseableIterator<Row> rowIter =
                tEnv.executeSql("SELECT * FROM comprehensive_agg").collect();

        // Expected results: changelog with 5 records (+I, -U, +U, -U, +U)
        List<String> expectedRows =
                Arrays.asList(
                        // First insert: initial values
                        "+I[1, 1000, 10.5, 2, 100, 2024-01-15T15:00, 100.0, beta, 100, 100, 100, 100, true, false, alpha]",
                        // Second insert: retraction
                        "-U[1, 1000, 10.5, 2, 100, 2024-01-15T15:00, 100.0, beta, 100, 100, 100, 100, true, false, alpha]",
                        // Second insert: aggregated result
                        // sum: 1000+2000=3000, 10.5+20.5=31.0
                        // product: 2*3=6
                        // max: 200, 2024-02-01T18:00
                        // min: 50.0, alpha
                        // first: 100, first_non_null: 200, last: 200, last_non_null: 200
                        // bool_and: true, bool_or: true
                        // listagg: alpha|beta
                        "+U[1, 3000, 31.0, 6, 200, 2024-02-01T18:00, 50.0, alpha, 100, 100, 200, 200, true, true, alpha|beta]",
                        // Third insert: retraction
                        "-U[1, 3000, 31.0, 6, 200, 2024-02-01T18:00, 50.0, alpha, 100, 100, 200, 200, true, true, alpha|beta]",
                        // Third insert: final aggregated result
                        // sum: 3000+3000=6000, 31.0+30.5=61.5
                        // product: 6*5=30
                        // max: 200 (unchanged), 2024-02-01T18:00 (unchanged)
                        // min: 50.0 (unchanged), alpha (unchanged)
                        // first: 100, first_ignore_nulls: 200 (null ignored), last: 300,
                        // last_ignore_nulls: 300
                        // bool_and: false, bool_or: true
                        // listagg: alpha|beta|gamma
                        "+U[1, 6000, 61.5, 30, 200, 2024-02-01T18:00, 50.0, alpha, 100, 100, 300, 300, false, true, alpha|beta|gamma]");

        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testDistinctLastNAggregation() throws Exception {
        tEnv.executeSql(
                "CREATE TABLE distinct_last_n (id INT PRIMARY KEY NOT ENFORCED, events ARRAY<STRING>) WITH ("
                        + "'table.merge-engine' = 'aggregation', "
                        + "'fields.events.agg' = 'last_n', "
                        + "'fields.events.last_n.size' = '3', "
                        + "'fields.events.last_n.distinct' = 'true')");
        tEnv.executeSql("INSERT INTO distinct_last_n VALUES (1, ARRAY['a', 'b', 'c', 'c'])")
                .await();
        tEnv.executeSql("INSERT INTO distinct_last_n VALUES (1, ARRAY['b'])").await();
        tEnv.executeSql("INSERT INTO distinct_last_n VALUES (1, ARRAY['d', 'd'])").await();
        CloseableIterator<Row> rows = tEnv.executeSql("SELECT * FROM distinct_last_n").collect();
        assertResultsIgnoreOrder(
                rows,
                Arrays.asList(
                        "+I[1, [a, b, c]]",
                        "-U[1, [a, b, c]]",
                        "+U[1, [a, c, b]]",
                        "-U[1, [a, c, b]]",
                        "+U[1, [c, b, d]]"),
                true);
    }

    @Test
    void testLastNAggregation() throws Exception {
        tEnv.executeSql(
                "create table last_n_agg ("
                        + "id int not null primary key not enforced, "
                        + "events array<string>, "
                        + "scores array<bigint>"
                        + ") with ("
                        + "'table.merge-engine' = 'aggregation', "
                        + "'fields.events.agg' = 'last_n', "
                        + "'fields.events.last_n.size' = '2', "
                        + "'fields.scores.agg' = 'last_n', "
                        + "'fields.scores.last_n.size' = '3')");

        tEnv.executeSql("INSERT INTO last_n_agg VALUES (1, ARRAY['a'], ARRAY[CAST(1 AS BIGINT)])")
                .await();
        tEnv.executeSql("INSERT INTO last_n_agg VALUES (1, ARRAY['b'], ARRAY[CAST(2 AS BIGINT)])")
                .await();
        tEnv.executeSql(
                        "INSERT INTO last_n_agg VALUES "
                                + "(1, ARRAY['c', 'd'], CAST(NULL AS ARRAY<BIGINT>))")
                .await();
        tEnv.executeSql(
                        "INSERT INTO last_n_agg VALUES "
                                + "(2, ARRAY['x', 'y', 'z'], ARRAY[CAST(1 AS BIGINT)])")
                .await();

        CloseableIterator<Row> rowIter = tEnv.executeSql("SELECT * FROM last_n_agg").collect();
        List<String> expectedRows =
                Arrays.asList(
                        "+I[1, [a], [1]]",
                        "-U[1, [a], [1]]",
                        "+U[1, [a, b], [1, 2]]",
                        "-U[1, [a, b], [1, 2]]",
                        "+U[1, [c, d], [1, 2]]",
                        "+I[2, [y, z], [1]]");
        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testCollectionAggregation() throws Exception {
        tEnv.executeSql(
                "create table collection_agg ("
                        + "id int not null primary key not enforced, "
                        + "tags array<string>, "
                        + "events array<string>, "
                        + "attributes map<string, int>"
                        + ") with ("
                        + "'table.merge-engine' = 'aggregation', "
                        + "'fields.tags.agg' = 'collect', "
                        + "'fields.tags.collect.distinct' = 'true', "
                        + "'fields.events.agg' = 'collect', "
                        + "'fields.attributes.agg' = 'merge_map')");

        tEnv.executeSql(
                        "INSERT INTO collection_agg VALUES "
                                + "(1, ARRAY['b', 'a', 'b'], ARRAY['x', 'x'], MAP['a', 1])")
                .await();
        tEnv.executeSql(
                        "INSERT INTO collection_agg VALUES "
                                + "(1, ARRAY['a', 'c'], ARRAY['y'], MAP['a', 2])")
                .await();

        CloseableIterator<Row> rowIter = tEnv.executeSql("SELECT * FROM collection_agg").collect();
        assertResultsIgnoreOrder(
                rowIter,
                Arrays.asList(
                        "+I[1, [b, a], [x, x], {a=1}]",
                        "-U[1, [b, a], [x, x], {a=1}]",
                        "+U[1, [b, a, c], [x, x, y], {a=2}]"),
                true);
    }

    @Test
    void testPartialUpdateOnAggregationMergeEngine() throws Exception {
        tEnv.executeSql(
                "create table agg_partial_update ("
                        + "id int not null primary key not enforced, "
                        + "sum_a int, "
                        + "sum_b int"
                        + ") with ("
                        + "'table.merge-engine' = 'aggregation', "
                        + "'fields.sum_a.agg' = 'sum', "
                        + "'fields.sum_b.agg' = 'sum')");

        // Full insert: all fields
        tEnv.executeSql("INSERT INTO agg_partial_update VALUES (1, 100, 200)").await();

        // Partial insert: only update sum_a
        tEnv.executeSql("INSERT INTO agg_partial_update(id, sum_a) VALUES (1, 50)").await();

        CloseableIterator<Row> rowIter =
                tEnv.executeSql("SELECT * FROM agg_partial_update").collect();

        List<String> expectedRows =
                Arrays.asList("+I[1, 100, 200]", "-U[1, 100, 200]", "+U[1, 150, 200]");

        assertResultsIgnoreOrder(rowIter, expectedRows, false);

        // Partial insert on a new key (no prior full insert) — unspecified columns should be null
        tEnv.executeSql("INSERT INTO agg_partial_update(id, sum_a) VALUES (2, 77)").await();

        expectedRows = Arrays.asList("+I[2, 77, null]");

        assertResultsIgnoreOrder(rowIter, expectedRows, true);
    }

    @Test
    void testInsertOnlyWithRetractEnabledOnMax() throws Exception {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
        String target = tableNames.tableName("retract_insert_max");
        tEnv.getConfig().set("table.exec.sink.upsert-materialize", "NONE");
        tEnv.executeSql(
                "CREATE TABLE "
                        + target
                        + " (id INT NOT NULL, amount BIGINT, PRIMARY KEY (id) NOT ENFORCED)"
                        + " WITH ('table.merge-engine' = 'aggregation', 'fields.amount.agg' = 'max')");
        // Retract-enabled sinks fail fast during planning when idempotence is disabled.
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                "INSERT INTO "
                                                        + target
                                                        + " /*+ OPTIONS('sink.enable-retract' = 'true', "
                                                        + "'client.writer.enable-idempotence' = 'false') */ "
                                                        + "VALUES (1, CAST(10 AS BIGINT))")
                                        .await(30, TimeUnit.SECONDS))
                .rootCause()
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("client.writer.enable-idempotence");

        // Field retract support is validated when a retract is applied, so insert-only writes on a
        // MAX column succeed with retract enabled.
        tEnv.executeSql(
                        "INSERT INTO "
                                + target
                                + " /*+ OPTIONS('sink.enable-retract' = 'true') */ "
                                + "VALUES (1, CAST(10 AS BIGINT)), (1, CAST(5 AS BIGINT))")
                .await(30, TimeUnit.SECONDS);
        try (Connection connection =
                        ConnectionFactory.createConnection(
                                FLUSS_CLUSTER_EXTENSION.getClientConfig());
                Table table = connection.getTable(TablePath.of(DEFAULT_DB, target))) {
            assertThat(
                            table.newLookup()
                                    .createLookuper()
                                    .lookup(GenericRow.of(1))
                                    .get()
                                    .getSingletonRow()
                                    .getLong(1))
                    .isEqualTo(10L);
        }
    }

    @Test
    @MultiVersionTest
    void testBatchDeleteStatementRejectedOnRetractEnabledAggregationTable() throws Exception {
        String target = tableNames.tableName("retract_batch_delete_agg");
        TablePath tablePath = TablePath.of(DEFAULT_DB, target);
        tBatchEnv.executeSql(
                "CREATE TABLE "
                        + target
                        + " (id INT NOT NULL, total BIGINT, PRIMARY KEY (id) NOT ENFORCED)"
                        + " WITH ('table.merge-engine' = 'aggregation', "
                        + "'fields.total.agg' = 'sum', "
                        + "'table.delete.behavior' = 'allow', "
                        + "'sink.enable-retract' = 'true')");
        tBatchEnv.executeSql("INSERT INTO " + target + " VALUES (1, CAST(10 AS BIGINT))").await();

        assertThatThrownBy(() -> tBatchEnv.executeSql("DELETE FROM " + target + " WHERE id = 1"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Table %s uses the 'AGGREGATION' merge engine which does not support DELETE or UPDATE statements.",
                        tablePath);
        assertThatThrownBy(() -> tBatchEnv.executeSql("DELETE FROM " + target + " WHERE total > 0"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Table %s uses the 'AGGREGATION' merge engine which does not support DELETE or UPDATE statements.",
                        tablePath);

        try (Connection connection =
                        ConnectionFactory.createConnection(
                                FLUSS_CLUSTER_EXTENSION.getClientConfig());
                Table table = connection.getTable(tablePath)) {
            assertThat(
                            table.newLookup()
                                    .createLookuper()
                                    .lookup(GenericRow.of(1))
                                    .get()
                                    .getSingletonRow()
                                    .getLong(1))
                    .isEqualTo(10L);
        }
    }

    @Test
    @MultiVersionTest
    void testPartialSinkRetractsContributionsFromDistinctRows() throws Exception {
        String input = tableNames.tableName("contribution_input");
        String target = tableNames.tableName("contribution_agg");
        disableSinkRequireOnConflict();
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
        tEnv.executeSql(
                "CREATE TABLE "
                        + input
                        + " ("
                        + "id INT NOT NULL, k INT NOT NULL, amount BIGINT, "
                        + "PRIMARY KEY (id) NOT ENFORCED)");
        tEnv.executeSql(
                "CREATE TABLE "
                        + target
                        + " ("
                        + "k INT NOT NULL, total BIGINT, untouched INT, PRIMARY KEY (k) NOT ENFORCED) WITH ("
                        + "'table.merge-engine' = 'aggregation', 'sink.enable-retract' = 'true', "
                        + "'fields.total.agg' = 'sum', 'fields.untouched.agg' = 'last_value')");
        String insert = "INSERT INTO " + target + " (k, total) SELECT k, amount FROM " + input;
        assertThatThrownBy(() -> tEnv.explainSql(insert))
                .rootCause()
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("SET 'table.exec.sink.upsert-materialize' = 'NONE'");
        String insertWithoutRetract =
                "INSERT INTO "
                        + target
                        + " /*+ OPTIONS('sink.enable-retract'='false') */ "
                        + "VALUES (1, 0, 7), (2, 0, 7)";
        assertThat(tEnv.explainSql(insertWithoutRetract)).contains(target);
        tEnv.executeSql(insertWithoutRetract).await();
        tEnv.getConfig().set("table.exec.sink.upsert-materialize", "NONE");
        JobClient pipelineJob = tEnv.executeSql(insert).getJobClient().get();
        try (AutoCloseable pipelineCleanup = () -> cancelAndWait(pipelineJob)) {
            TableResult queryResult = tEnv.executeSql("SELECT k, total, untouched FROM " + target);
            try (CloseableIterator<Row> rows = queryResult.collect()) {
                assertResultsIgnoreOrder(rows, Arrays.asList("+I[1, 0, 7]", "+I[2, 0, 7]"), false);
                tEnv.executeSql("INSERT INTO " + input + " VALUES (101, 1, 10)").await();
                assertResultsIgnoreOrder(rows, Arrays.asList("-U[1, 0, 7]", "+U[1, 10, 7]"), false);
                tEnv.executeSql("INSERT INTO " + input + " VALUES (102, 1, 20)").await();
                assertResultsIgnoreOrder(
                        rows, Arrays.asList("-U[1, 10, 7]", "+U[1, 30, 7]"), false);

                tBatchEnv.executeSql("DELETE FROM " + input + " WHERE id = 102").await();
                assertResultsIgnoreOrder(
                        rows, Arrays.asList("-U[1, 30, 7]", "+U[1, 10, 7]"), false);
                tEnv.executeSql("INSERT INTO " + input + " VALUES (101, 1, 15)").await();
                assertResultsIgnoreOrder(
                        rows,
                        Arrays.asList("-U[1, 10, 7]", "+U[1, 0, 7]", "-U[1, 0, 7]", "+U[1, 15, 7]"),
                        false);

                tEnv.executeSql("INSERT INTO " + input + " VALUES (101, 2, 15)").await();
                assertResultsIgnoreOrder(
                        rows,
                        Arrays.asList("-U[1, 15, 7]", "+U[1, 0, 7]", "-U[2, 0, 7]", "+U[2, 15, 7]"),
                        false);
                tEnv.executeSql("INSERT INTO " + input + " VALUES (101, 2, CAST(NULL AS BIGINT))")
                        .await();
                assertResultsIgnoreOrder(
                        rows,
                        Arrays.asList("-U[2, 15, 7]", "+U[2, 0, 7]", "-U[2, 0, 7]", "+U[2, 0, 7]"),
                        false);
                tEnv.executeSql("INSERT INTO " + input + " VALUES (101, 2, 7)").await();
                assertResultsIgnoreOrder(rows, Arrays.asList("-U[2, 0, 7]", "+U[2, 7, 7]"), false);
            } finally {
                waitForJobTermination(queryResult.getJobClient().get());
            }
        }
    }

    @Test
    void testSqlRetractPreservesCollectionPayloads() throws Exception {
        String input = tableNames.tableName("collection_input");
        String target = tableNames.tableName("collection_target");
        disableSinkRequireOnConflict();
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
        tEnv.getConfig().set("table.exec.sink.upsert-materialize", "NONE");
        String columns = "k INT NOT NULL, items ARRAY<INT>, attrs MAP<INT, STRING>";
        tEnv.executeSql(
                "CREATE TABLE "
                        + input
                        + " (id INT NOT NULL, "
                        + columns
                        + ", PRIMARY KEY (id) NOT ENFORCED)");
        tEnv.executeSql(
                "CREATE TABLE "
                        + target
                        + " ("
                        + columns
                        + ", PRIMARY KEY (k) NOT ENFORCED)"
                        + " WITH ('table.merge-engine' = 'aggregation', 'sink.enable-retract' = 'true', "
                        + "'fields.items.agg' = 'collect', 'fields.attrs.agg' = 'merge_map')");
        JobClient pipelineJob =
                tEnv.executeSql("INSERT INTO " + target + " SELECT k, items, attrs FROM " + input)
                        .getJobClient()
                        .get();
        try (AutoCloseable pipelineCleanup = () -> cancelAndWait(pipelineJob)) {
            TableResult query =
                    tEnv.executeSql(
                            "SELECT k, CARDINALITY(items), items[1], items[2], "
                                    + "CARDINALITY(attrs), attrs[1], attrs[2], attrs[3] FROM "
                                    + target);
            try (CloseableIterator<Row> rows = query.collect()) {
                tEnv.executeSql(
                                "INSERT INTO "
                                        + input
                                        + " VALUES (101, 1, ARRAY[1, 2], MAP[1, 'a', 2, 'shared'])")
                        .await();
                assertResultsIgnoreOrder(
                        rows,
                        Collections.singletonList("+I[1, 2, 1, 2, 2, a, shared, null]"),
                        false);
                tEnv.executeSql(
                                "INSERT INTO "
                                        + input
                                        + " VALUES (102, 1, ARRAY[2, 3], MAP[2, 'shared', 3, 'b'])")
                        .await();
                assertResultsIgnoreOrder(
                        rows,
                        Arrays.asList(
                                "-U[1, 2, 1, 2, 2, a, shared, null]",
                                "+U[1, 4, 1, 2, 3, a, shared, b]"),
                        false);
                tBatchEnv.executeSql("DELETE FROM " + input + " WHERE id = 101").await();
                assertResultsIgnoreOrder(
                        rows,
                        Arrays.asList(
                                "-U[1, 4, 1, 2, 3, a, shared, b]",
                                "+U[1, 2, 2, 3, 1, null, null, b]"),
                        false);
            } finally {
                waitForJobTermination(query.getJobClient().get());
            }
        }
    }

    private static void cancelAndWait(JobClient jobClient) throws Exception {
        try {
            jobClient.cancel().get(30, TimeUnit.SECONDS);
        } finally {
            waitForJobTermination(jobClient);
        }
    }

    private static void waitForJobTermination(JobClient jobClient) throws Exception {
        // Cancellation completes exceptionally. The result future also works after a local
        // job has shut down its mini-cluster, when status queries are no longer available.
        jobClient.getJobExecutionResult().handle((result, error) -> null).get(30, TimeUnit.SECONDS);
    }

    private InsertAndExpectValues rowsToInsertInto(Collection<String> partitions) {
        List<String> insertValues = new ArrayList<>();
        List<String> expectedValues = new ArrayList<>();
        for (String partition : partitions) {
            insertValues.addAll(
                    Arrays.asList(
                            "(1, 3501, '" + partition + "')",
                            "(2, 3502, '" + partition + "')",
                            "(3, 3503, '" + partition + "')",
                            "(4, 3504, '" + partition + "')",
                            "(5, 3505, '" + partition + "')",
                            "(6, 3506, '" + partition + "')"));
            expectedValues.addAll(
                    Arrays.asList(
                            "+I[1, 3501, " + partition + "]",
                            "+I[2, 3502, " + partition + "]",
                            "+I[3, 3503, " + partition + "]",
                            "+I[4, 3504, " + partition + "]",
                            "+I[5, 3505, " + partition + "]",
                            "+I[6, 3506, " + partition + "]"));
        }
        return new InsertAndExpectValues(insertValues, expectedValues);
    }

    private static class InsertAndExpectValues {
        private final List<String> insertValues;
        private final List<String> expectedRows;

        public InsertAndExpectValues(List<String> insertValues, List<String> expectedRows) {
            this.insertValues = insertValues;
            this.expectedRows = expectedRows;
        }
    }

    @Test
    void testDeleteBehaviorDisabledForDeleteStmt() throws Exception {
        String tableName = tableNames.tableName("delete_behavior_disable_table");
        tBatchEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null,"
                                + " b bigint null, "
                                + " c string null, "
                                + " primary key (a) not enforced"
                                + ") with ('table.delete.behavior' = 'disable')",
                        tableName));

        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);
        assertThatThrownBy(
                        () ->
                                tBatchEnv
                                        .executeSql("DELETE FROM " + tableName + " WHERE a = 1")
                                        .await())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        String.format(
                                "Table %s has delete behavior set to 'disable' which does not support DELETE statements.",
                                tablePath));

        tBatchEnv
                .executeSql(String.format("INSERT INTO %s VALUES (1, 1001, 'Beijing')", tableName))
                .await();
        tBatchEnv.executeSql("UPDATE " + tableName + " SET c = 'China' WHERE a = 1").await();

        CloseableIterator<Row> rowIter =
                tBatchEnv.executeSql(String.format("select * from %s", tableName)).collect();
        assertResultsIgnoreOrder(rowIter, Collections.singletonList("+I[1, 1001, China]"), true);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ignore", "disable", "allow"})
    void testDeleteBehaviorForInsertStmt(String deleteBehavior) throws Exception {
        String tableName = tableNames.tableName("delete_behavior_ignore_table");
        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " a int not null primary key not enforced,"
                                + " b string"
                                + ") with ('table.delete.behavior' = '%s')",
                        tableName, deleteBehavior));

        // 1. Verify the changelog mode of the table
        String changelogModePlan =
                tEnv.explainSql("SELECT * FROM " + tableName, ExplainDetail.CHANGELOG_MODE);
        if (deleteBehavior.equals("allow")) {
            assertThat(changelogModePlan)
                    .contains(
                            "TableSourceScan(table=[[testcatalog, defaultdb, "
                                    + tableName
                                    + "]], fields=[a, b], "
                                    + "changelogMode=[I,UB,UA,D])");
        } else {
            // For 'ignore' and 'disable', delete operations are not emitted in the changelog
            assertThat(changelogModePlan)
                    .contains(
                            "TableSourceScan(table=[[testcatalog, defaultdb, "
                                    + tableName
                                    + "]], fields=[a, b], "
                                    + "changelogMode=[I,UB,UA])");
        }

        // 2. Write data including delete operations and verify the final table state

        // Insert some data
        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s VALUES (1, 'test1'), (2, 'test2'), (3, 'test3')",
                                tableName))
                .await();

        // Create a changelog stream with deletes that should be ignored
        org.apache.flink.table.api.Table changelogData =
                tEnv.fromChangelogStream(
                        env.fromCollection(
                                Arrays.asList(
                                        Row.ofKind(RowKind.INSERT, 4, "test4"),
                                        Row.ofKind(RowKind.DELETE, 1, "test1"), // Should be ignored
                                        Row.ofKind(RowKind.UPDATE_AFTER, 2, "updated_test2"))));
        tEnv.createTemporaryView("changelog_source", changelogData);

        // Disable upsert materialization to avoid generate SinkMaterializer operator,
        // because we want to see the original delete messages in sink
        tEnv.getConfig().set("table.exec.sink.upsert-materialize", "NONE");
        String plan =
                tEnv.explainSql(
                        String.format("INSERT INTO %s SELECT * FROM changelog_source", tableName));
        assertThat(plan).doesNotContain("upsertMaterialize=[true]");

        // Insert changelog data
        TableResult tableResult =
                tEnv.executeSql(
                        String.format("INSERT INTO %s SELECT * FROM changelog_source", tableName));

        // 3. Verify the final table state based on delete behavior
        if (deleteBehavior.equals("disable")) {
            // For 'disable', the delete operation is not supported, so we expect an exception
            assertThatThrownBy(tableResult::await)
                    .hasStackTraceContaining(
                            "DeletionDisabledException: Delete operations are disabled for this table."
                                    + " The table.delete.behavior is set to 'disable'.");
        } else {
            // For 'ignore', the delete operation is ignored, so we just wait for the insert and
            // update to be applied
            tableResult.await();
            CloseableIterator<Row> rowIter =
                    tEnv.executeSql(String.format("select * from %s", tableName)).collect();

            final List<String> expectedRows;
            if (deleteBehavior.equals("ignore")) {
                // Row with a=1 should still exist (delete was ignored)
                expectedRows =
                        Arrays.asList(
                                "+I[1, test1]", // Delete was ignored
                                "+I[2, test2]",
                                "-U[2, test2]",
                                "+U[2, updated_test2]",
                                "+I[3, test3]",
                                "+I[4, test4]");
            } else {
                // For 'allow', the delete operation should be reflected in the final state
                expectedRows =
                        Arrays.asList(
                                "+I[1, test1]",
                                "-D[1, test1]", // a=1 was deleted
                                "+I[2, test2]",
                                "-U[2, test2]",
                                "+U[2, updated_test2]",
                                "+I[3, test3]",
                                "+I[4, test4]");
            }
            assertResultsIgnoreOrder(rowIter, expectedRows, true);
        }
    }

    @Test
    void testWalModeWithDefaultMergeEngineAndAggregation() throws Exception {
        // use single parallelism to make result ordering stable
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);

        String tableName = tableNames.tableName("wal_mode_pk_table");
        // Create a table with WAL mode and default merge engine
        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " id int not null,"
                                + " category string,"
                                + " amount bigint,"
                                + " primary key (id) not enforced"
                                + ") with ('table.changelog.image' = 'wal')",
                        tableName));

        // Insert initial data
        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s VALUES "
                                        + "(1, 'A', 100), "
                                        + "(2, 'B', 200), "
                                        + "(3, 'A', 150), "
                                        + "(4, 'B', 250)",
                                tableName))
                .await();

        // Use batch mode to update and delete records
        tBatchEnv.executeSql("UPDATE " + tableName + " SET amount = 120 WHERE id = 1").await();
        tBatchEnv.executeSql("UPDATE " + tableName + " SET amount = 180 WHERE id = 3").await();
        tBatchEnv.executeSql("DELETE FROM " + tableName + " WHERE id = 4").await();

        // Do aggregation on the table and verify ChangelogNormalize node is generated
        String aggQuery =
                String.format(
                        "SELECT category, SUM(amount) as total_amount FROM %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */ GROUP BY category",
                        tableName);

        // Explain the aggregation query to check for ChangelogNormalize
        String aggPlan = tEnv.explainSql(aggQuery);
        // ChangelogNormalize should be present to normalize the changelog for aggregation
        // In Flink, when the source produces changelog with primary key semantics (I, UA, D),
        // a ChangelogNormalize operator is inserted before aggregation
        assertThat(aggPlan).contains("ChangelogNormalize");

        // Expected aggregation results:
        // Category A: 120 (id=1) + 180 (id=3) = 300
        // Category B: 200 (id=2) = 200 (id=4 was deleted)
        List<String> expectedAggResults =
                Arrays.asList(
                        "+I[A, 100]",
                        "+I[B, 200]",
                        "-U[A, 100]",
                        "+U[A, 250]",
                        "-U[B, 200]",
                        "+U[B, 450]",
                        "-U[A, 250]",
                        "+U[A, 150]",
                        "-U[A, 150]",
                        "+U[A, 270]",
                        "-U[A, 270]",
                        "+U[A, 120]",
                        "-U[A, 120]",
                        "+U[A, 300]",
                        "-U[B, 450]",
                        "+U[B, 200]");

        // Collect results with timeout
        assertQueryResultExactOrder(tEnv, aggQuery, expectedAggResults);
    }

    @Test
    void testAutoIncrementWithTargetColumns() throws Exception {
        // use single parallelism to make result ordering stable
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);

        String tableName = tableNames.tableName("auto_increment_pk_table");
        // Create a table with auto increment column
        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " id int not null,"
                                + " auto_increment_id bigint,"
                                + " amount bigint,"
                                + " primary key (id) not enforced"
                                + ") with ('auto-increment.fields'='auto_increment_id')",
                        tableName));

        // Insert rows one by one to preserve auto-increment ID ordering.
        // Partial-column INSERT ... VALUES is rewritten into a UNION ALL of Value Sources
        // by Flink, whose runtime does not guarantee UNION ALL input ordering.
        List<Tuple2<Integer, Integer>> inserts =
                Arrays.asList(
                        Tuple2.of(1, 100), Tuple2.of(2, 200), Tuple2.of(3, 150), Tuple2.of(4, 250));
        for (Tuple2<Integer, Integer> record : inserts) {
            tEnv.executeSql(
                            String.format(
                                    "INSERT INTO %s (id, amount) VALUES (%d, %d)",
                                    tableName, record.f0, record.f1))
                    .await();
        }

        // Update and insert more records
        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s (id, amount) VALUES (3, 350), (5, 500)", tableName))
                .await();

        List<String> expectedResults =
                Arrays.asList(
                        "+I[1, 1, 100]",
                        "+I[2, 2, 200]",
                        "+I[3, 3, 150]",
                        "+I[4, 4, 250]",
                        "-U[3, 3, 150]",
                        "+U[3, 3, 350]",
                        "+I[5, 5, 500]");

        // Collect results with timeout
        assertQueryResultExactOrder(
                tEnv,
                String.format(
                        "SELECT id, auto_increment_id, amount FROM %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                        tableName),
                expectedResults);

        // verify invalid target columns that include auto-increment column
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "INSERT INTO %s (id, auto_increment_id) VALUES "
                                                                + "(6, 10)",
                                                        tableName))
                                        .await())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage(
                        "Explicitly specifying values for the auto increment column auto_increment_id is not allowed.");

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "INSERT INTO %s VALUES " + "(6, 10, 600)",
                                                        tableName))
                                        .await())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage(
                        "This table has auto increment column [auto_increment_id]. "
                                + "Explicitly specifying values for an auto increment column is not allowed. "
                                + "Please specify non-auto-increment columns as target columns using partialUpdate first.");

        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                                String.format(
                                                        "INSERT INTO %s (id, amount, auto_increment_id) VALUES "
                                                                + "(6, 600, 10)",
                                                        tableName))
                                        .await())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage(
                        "This table has auto increment column [auto_increment_id]. "
                                + "Explicitly specifying values for an auto increment column is not allowed. "
                                + "Please specify non-auto-increment columns as target columns using partialUpdate first.");
    }

    @Test
    void testWalModeWithAutoIncrement() throws Exception {
        // use single parallelism to make result ordering stable
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);

        String tableName = tableNames.tableName("wal_mode_pk_table");
        // Create a table with WAL mode and auto increment column
        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " id int not null,"
                                + " auto_increment_id bigint,"
                                + " amount bigint,"
                                + " primary key (id) not enforced"
                                + ") with ('table.changelog.image' = 'wal', 'auto-increment.fields'='auto_increment_id')",
                        tableName));

        // Insert rows one by one to preserve auto-increment ID ordering.
        // Partial-column INSERT ... VALUES is rewritten into a UNION ALL of Value Sources
        // by Flink, whose runtime does not guarantee UNION ALL input ordering.
        List<Tuple2<Integer, Integer>> inserts =
                Arrays.asList(
                        Tuple2.of(1, 100), Tuple2.of(2, 200), Tuple2.of(3, 150), Tuple2.of(4, 250));
        for (Tuple2<Integer, Integer> record : inserts) {
            tEnv.executeSql(
                            String.format(
                                    "INSERT INTO %s (id, amount) VALUES (%d, %d)",
                                    tableName, record.f0, record.f1))
                    .await();
        }

        // Upsert data - these don't need sequential execution since auto increment IDs
        // are already assigned from initial inserts above. Updates reuse existing IDs.
        // TODO: Support Batch Update
        tEnv.executeSql(
                        String.format(
                                "INSERT INTO %s (id, amount) VALUES (1, 120), (3, 180)", tableName))
                .await();

        List<String> expectedResults =
                Arrays.asList(
                        "+I[insert, 1, 1, 100]",
                        "+I[insert, 2, 2, 200]",
                        "+I[insert, 3, 3, 150]",
                        "+I[insert, 4, 4, 250]",
                        "+I[update_after, 1, 1, 120]",
                        "+I[update_after, 3, 3, 180]");

        // Flink will generate ChangelogNormalize node to auto-complete the -U message,
        // so we should read $changelog table to force read the raw underlying changelog
        assertQueryResultExactOrder(
                tEnv,
                String.format(
                        "SELECT _change_type, id, auto_increment_id, amount "
                                + "FROM %s$changelog /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                        tableName),
                expectedResults);
    }

    /**
     * Hook for tests that need the Flink option {@code table.exec.sink.require-on-conflict} (Flink
     * 2.3+; lives on {@code org.apache.flink.table.api.config.ExecutionConfigOptions} in that
     * version) disabled. Flink 2.3 enables it by default.
     *
     * <p>This base implementation is a no-op so the same test code runs unchanged on every Flink
     * version. The Flink 2.3-specific subclass overrides it to actually flip the option off.
     */
    protected void disableSinkRequireOnConflict() {}

    @Test
    void testSequenceGroupCdcDeletes() throws Exception {
        disableSinkRequireOnConflict();
        String table = tableNames.tableName("group_deletes");
        tEnv.executeSql(
                "CREATE TABLE "
                        + table
                        + " (id INT NOT NULL PRIMARY KEY NOT ENFORCED, pay INT, pay_ts INT, ship INT, ship_ts INT) WITH ("
                        + "'sequence-group.payment.sequence-by' = 'pay_ts',"
                        + "'sequence-group.payment.columns' = 'pay',"
                        + "'sequence-group.shipping.sequence-by' = 'ship_ts',"
                        + "'sequence-group.shipping.columns' = 'ship',"
                        + "'sequence-group.shipping.remove-record-on-delete' = 'true')");
        List<Row> changes =
                Arrays.asList(
                        Row.of(1, 11, 10, 12, 20),
                        Row.ofKind(RowKind.DELETE, 1, 11, 9, 12, 19),
                        Row.of(2, 21, 10, 22, 20),
                        Row.ofKind(RowKind.DELETE, 2, 21, 15, 22, 19),
                        Row.of(2, 23, 14, 24, 19),
                        Row.of(3, 31, 10, 32, 20),
                        Row.ofKind(RowKind.DELETE, 3, 31, 9, 32, 20),
                        Row.of(4, 41, 10, 42, 20),
                        Row.ofKind(RowKind.UPDATE_BEFORE, 4, 41, 10, 42, 20),
                        Row.ofKind(RowKind.UPDATE_AFTER, 4, 43, 11, 44, 19));
        Schema schema = Schema.newBuilder().primaryKey("f0").build();
        tEnv.fromChangelogStream(env.fromCollection(changes), schema).executeInsert(table).await();
        try (CloseableIterator<Row> rows =
                tBatchEnv.executeSql("SELECT * FROM " + table).collect()) {
            assertThat(rows)
                    .toIterable()
                    .containsExactlyInAnyOrder(
                            Row.of(1, 11, 10, 12, 20),
                            Row.of(2, null, 15, 22, 20),
                            Row.of(4, 43, 11, 42, 20));
        }
        tBatchEnv.executeSql("DELETE FROM " + table + " WHERE id = 1").await();
        try (CloseableIterator<Row> rows =
                tBatchEnv.executeSql("SELECT * FROM " + table + " WHERE id = 1").collect()) {
            assertThat(rows).toIterable().isEmpty();
        }
    }

    @Test
    void testWholeRowAutoIncrement() throws Exception {
        disableSinkRequireOnConflict();
        String table = tableNames.tableName("whole_row_generated");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                org.apache.fluss.metadata.Schema.newBuilder()
                                        .column("k", DataTypes.INT())
                                        .column("ts", DataTypes.BIGINT())
                                        .column("v", DataTypes.INT())
                                        .column("uid", DataTypes.BIGINT())
                                        .primaryKey("k")
                                        .enableAutoIncrement("uid")
                                        .sequenceGroup(
                                                SequenceGroup.builder("events")
                                                        .sequenceBy("ts")
                                                        .allColumns()
                                                        .build())
                                        .build())
                        .distributedBy(1, "k")
                        .build();
        try (Connection connection =
                        ConnectionFactory.createConnection(
                                FLUSS_CLUSTER_EXTENSION.getClientConfig());
                Admin admin = connection.getAdmin()) {
            admin.createTable(TablePath.of(DEFAULT_DB, table), descriptor, false).get();
        }
        try (CloseableIterator<Row> ddl =
                tBatchEnv.executeSql("SHOW CREATE TABLE " + table).collect()) {
            assertThat(ddl.next().getField(0).toString())
                    .contains(
                            "'auto-increment.fields' = 'uid'",
                            "'sequence-group.events.columns' = '*'");
        }
        String insert = "INSERT INTO " + table + " (k, ts, v) VALUES ";
        tBatchEnv.executeSql(insert + "(1, 10, 20)").await();
        tBatchEnv.executeSql(insert + "(1, 9, 30)").await();
        assertQueryResultExactOrder(
                tBatchEnv,
                "SELECT k, ts, v, uid IS NOT NULL FROM " + table,
                Collections.singletonList("+I[1, 10, 20, true]"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"clear", "ignore", "remove"})
    void testWholeRowSequenceGroup(String mode) throws Exception {
        disableSinkRequireOnConflict();
        String table = tableNames.tableName("whole_row_" + mode);
        String options = "";
        if (mode.equals("ignore")) {
            options = ", 'table.delete.behavior' = 'ignore'";
        } else if (mode.equals("remove")) {
            options = ", 'sequence-group.events.remove-record-on-delete' = 'true'";
        }
        tBatchEnv.executeSql(
                "CREATE TABLE "
                        + table
                        + " (k INT NOT NULL PRIMARY KEY NOT ENFORCED, ts BIGINT, v INT) WITH ('sequence-group.events.sequence-by' = 'ts', 'sequence-group.events.columns' = '*'"
                        + options
                        + ")");
        tBatchEnv.executeSql("ALTER TABLE " + table + " ADD added INT");
        try (CloseableIterator<Row> ddl =
                tBatchEnv.executeSql("SHOW CREATE TABLE " + table).collect()) {
            assertThat(ddl.next().getField(0).toString())
                    .contains("'sequence-group.events.columns' = '*'", "added");
        }
        assertThatThrownBy(
                        () ->
                                tBatchEnv.executeSql(
                                        "UPDATE " + table + " SET added = 1 WHERE k = 1"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("sequence group");
        tBatchEnv.executeSql("INSERT INTO " + table + " VALUES (1, 10, 20, 30)").await();
        tBatchEnv.executeSql("DELETE FROM " + table + " WHERE k = 1").await();
        String select = "SELECT * FROM " + table;
        if (mode.equals("remove")) {
            try (CloseableIterator<Row> rows = tBatchEnv.executeSql(select).collect()) {
                assertThat(rows.hasNext()).isFalse();
            }
        } else {
            assertQueryResultExactOrder(
                    tBatchEnv,
                    select,
                    Collections.singletonList(
                            mode.equals("ignore") ? "+I[1, 10, 20, 30]" : "+I[1, 10, null, null]"));
        }
    }

    @Test
    void testSequenceGroupFullAndPartialWrites() throws Exception {
        disableSinkRequireOnConflict();
        String table = tableNames.tableName("sequence_groups");
        tEnv.executeSql(
                "CREATE TABLE "
                        + table
                        + " (k INT NOT NULL PRIMARY KEY NOT ENFORCED, pay_status STRING, pay_time BIGINT,"
                        + " ship_status STRING, ship_time BIGINT) WITH ("
                        + "'sequence-group.payment.sequence-by' = 'pay_time',"
                        + "'sequence-group.payment.columns' = 'pay_status',"
                        + "'sequence-group.shipping.sequence-by' = 'ship_time',"
                        + "'sequence-group.shipping.columns' = 'ship_status')");
        try (CloseableIterator<Row> ddl = tEnv.executeSql("SHOW CREATE TABLE " + table).collect()) {
            assertThat(ddl.next().getField(0).toString())
                    .contains(
                            "'sequence-group.payment.sequence-by' = 'pay_time'",
                            "'sequence-group.payment.columns' = 'pay_status'",
                            "'sequence-group.shipping.sequence-by' = 'ship_time'",
                            "'sequence-group.shipping.columns' = 'ship_status'");
        }
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "INSERT INTO "
                                                + table
                                                + " (k, pay_status) VALUES (1, 'paid')"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sequence group");
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        "INSERT INTO " + table + " (k, pay_time) VALUES (1, 100)"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sequence group");

        String insert = "INSERT INTO " + table;
        String select = "SELECT * FROM " + table;
        tEnv.executeSql(
                        insert
                                + " VALUES (1, 'ignored', CAST(NULL AS BIGINT), 'ignored', CAST(NULL AS BIGINT))")
                .await();
        try (CloseableIterator<Row> rows = tBatchEnv.executeSql(select).collect()) {
            assertThat(rows.hasNext()).isFalse();
        }

        tEnv.executeSql(insert + " VALUES (1, 'pending', 100, 'packed', 100)").await();
        try (CloseableIterator<Row> changes =
                tEnv.executeSql(select + " /*+ OPTIONS('scan.startup.mode' = 'earliest') */")
                        .collect()) {
            assertResultsIgnoreOrder(
                    changes, Collections.singletonList("+I[1, pending, 100, packed, 100]"), false);

            tEnv.executeSql(insert + " VALUES (1, 'paid', 200, 'stale', 99)").await();
            assertResultsIgnoreOrder(
                    changes,
                    Arrays.asList(
                            "-U[1, pending, 100, packed, 100]", "+U[1, paid, 200, packed, 100]"),
                    false);
            tEnv.executeSql(insert + " VALUES (1, 'stale', 199, 'shipped', 300)").await();
            assertResultsIgnoreOrder(
                    changes,
                    Arrays.asList(
                            "-U[1, paid, 200, packed, 100]", "+U[1, paid, 200, shipped, 300]"),
                    false);

            String pay = insert + " (k, pay_status, pay_time) VALUES ";
            tEnv.executeSql(pay + "(1, 'refunded', 201)").await();
            assertResultsIgnoreOrder(
                    changes,
                    Arrays.asList(
                            "-U[1, paid, 200, shipped, 300]", "+U[1, refunded, 201, shipped, 300]"),
                    false);
            tEnv.executeSql(pay + "(1, 'stale', 200)").await();
            tEnv.executeSql(insert + " (k, ship_status, ship_time) VALUES (1, 'delivered', 301)")
                    .await();
            assertResultsIgnoreOrder(
                    changes,
                    Arrays.asList(
                            "-U[1, refunded, 201, shipped, 300]",
                            "+U[1, refunded, 201, delivered, 301]"),
                    false);
        }

        // Groups keep arbitrating across ADD COLUMN: stale sequences are rejected while the newly
        // added ungrouped column accepts its incoming value.
        tEnv.executeSql("ALTER TABLE " + table + " ADD (extra STRING)");
        assertResultsIgnoreOrder(
                tBatchEnv.executeSql(select).collect(),
                Collections.singletonList("+I[1, refunded, 201, delivered, 301, null]"),
                true);
        tEnv.executeSql(insert + " VALUES (1, 'stale', 200, 'stale', 300, 'x')").await();
        assertResultsIgnoreOrder(
                tBatchEnv.executeSql(select).collect(),
                Collections.singletonList("+I[1, refunded, 201, delivered, 301, x]"),
                true);
    }
}
