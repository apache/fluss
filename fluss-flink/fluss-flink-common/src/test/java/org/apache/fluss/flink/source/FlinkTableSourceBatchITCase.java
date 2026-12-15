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

import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.testutils.common.MultiVersionTest;

import org.apache.commons.lang3.RandomUtils;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.fluss.flink.FlinkConnectorOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectBatchRows;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsUntilEndWithTimeout;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsWithTimeout;
import static org.apache.fluss.server.testutils.FlussClusterExtension.BUILTIN_DATABASE;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT case for using flink sql to read fluss table. */
abstract class FlinkTableSourceBatchITCase extends FlinkTestBase {

    static final String CATALOG_NAME = "testcatalog";
    protected StreamTableEnvironment tEnv;
    private String databaseName;
    private boolean databaseCreated;

    @BeforeEach
    void before() {
        databaseName = null;
        databaseCreated = false;
        StreamExecutionEnvironment execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        // create table environment
        tEnv = StreamTableEnvironment.create(execEnv, EnvironmentSettings.inBatchMode());
        // crate catalog using sql
        tEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME, BOOTSTRAP_SERVERS.key(), bootstrapServers));
        tEnv.executeSql("use catalog " + CATALOG_NAME);

        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 4);
        databaseName = "defaultdb_" + RandomUtils.nextInt();
        tEnv.executeSql("create database " + databaseName);
        databaseCreated = true;
        tEnv.useDatabase(databaseName);
    }

    @AfterEach
    void after() {
        if (tEnv == null || !databaseCreated) {
            return;
        }
        tEnv.useDatabase(BUILTIN_DATABASE);
        tEnv.executeSql(String.format("drop database %s cascade", databaseName));
        databaseCreated = false;
    }

    @Test
    @MultiVersionTest
    void testScanSingleRowFilter() throws Exception {
        String tableName = prepareSourceTable(new String[] {"name", "id"}, null);
        String query = String.format("SELECT * FROM %s WHERE id = 1 AND name = 'name1'", tableName);

        assertThat(FlinkTableSourceITCase.withLowerCaseAnd(tEnv.explainSql(query)))
                .contains(
                        String.format(
                                "TableSourceScan(table=[[testcatalog, %s, %s, "
                                        + "filter=[and(=(id, 1), =(name, _UTF-16LE'name1':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"))]]], "
                                        + "fields=[id, address, name])",
                                databaseName, tableName));
        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected = Collections.singletonList("+I[1, address1, name1]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testScanSingleRowFilter2() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id", "name"}, null);
        String query = String.format("SELECT * FROM %s WHERE id = 1 AND name = 'name1'", tableName);

        assertThat(FlinkTableSourceITCase.withLowerCaseAnd(tEnv.explainSql(query)))
                .contains(
                        String.format(
                                "TableSourceScan(table=[[testcatalog, %s, %s, "
                                        + "filter=[and(=(id, 1), =(name, _UTF-16LE'name1':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"))]]], "
                                        + "fields=[id, address, name])",
                                databaseName, tableName));
        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected = Collections.singletonList("+I[1, address1, name1]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testScanSingleRowFilter3() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id"}, null);
        String query = String.format("SELECT id,name FROM %s WHERE id = 1", tableName);

        assertThat(tEnv.explainSql(query))
                .contains(
                        String.format(
                                "TableSourceScan(table=[[testcatalog, %s, %s, "
                                        + "filter=[=(id, 1)], "
                                        + "project=[id, name]]], fields=[id, name])",
                                databaseName, tableName));
        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected = Collections.singletonList("+I[1, name1]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testScanSingleRowFilterOnPartitionedTable() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id", "dt"}, "dt");
        TablePath tablePath = TablePath.of(databaseName, tableName);
        Map<Long, String> partitionNameById =
                waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath);
        Iterator<String> partitionIterator =
                partitionNameById.values().stream().sorted().iterator();
        String partition1 = partitionIterator.next();
        String query =
                String.format("SELECT * FROM %s WHERE id = 1 AND dt='%s'", tableName, partition1);

        assertThat(FlinkTableSourceITCase.withLowerCaseAnd(tEnv.explainSql(query)))
                .contains(
                        String.format(
                                "TableSourceScan(table=[[testcatalog, %s, %s, "
                                        + "filter=[and(=(id, 1), =(dt, _UTF-16LE'%s':VARCHAR(2147483647) CHARACTER SET \"UTF-16LE\"))]]], "
                                        + "fields=[id, address, name, dt])\n",
                                databaseName, tableName, partition1));

        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected =
                Collections.singletonList(String.format("+I[1, address1, name1, %s]", partition1));
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testFilterOnLookupSource() throws Exception {
        String srcTableName = String.format("test_src_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                srcTableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  name varchar,"
                                + "  dt varchar,"
                                + "  dim_dt varchar,"
                                + "  primary key (id, dt) NOT ENFORCED) partitioned by (dt)"
                                + " with ("
                                + "  'bucket.num' = '4', "
                                + "  'table.auto-partition.enabled' = 'true',"
                                + "  'table.auto-partition.time-unit' = 'year')",
                        srcTableName));

        String dimTableName = String.format("test_dim_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                dimTableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  dt varchar,"
                                + "  primary key (id, dt) NOT ENFORCED) partitioned by (dt)"
                                + " with ("
                                + "  'bucket.num' = '4', "
                                + "  'table.auto-partition.enabled' = 'true',"
                                + "  'table.auto-partition.time-unit' = 'year')",
                        dimTableName));

        TablePath srcTablePath = TablePath.of(databaseName, srcTableName);
        Map<Long, String> partitionNameById =
                waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), srcTablePath);
        // just pick first partition to insert data
        Iterator<String> partitionIterator =
                partitionNameById.values().stream().sorted().iterator();
        String partition1 = partitionIterator.next();

        // prepare src table data
        try (Table srcTable = conn.getTable(srcTablePath)) {
            UpsertWriter upsertWriter = srcTable.newUpsert().createWriter();
            for (int i = 1; i <= 2; i++) {
                Object[] values = new Object[] {i, "name" + i, partition1, partition1};
                upsertWriter.upsert(row(values));
            }
            upsertWriter.flush();
        }

        TablePath dimTablePath = TablePath.of(databaseName, dimTableName);
        // prepare dim table data
        try (Table dimTable = conn.getTable(dimTablePath)) {
            UpsertWriter upsertWriter = dimTable.newUpsert().createWriter();
            for (int i = 1; i <= 2; i++) {
                Object[] values = new Object[] {i, "address" + i, partition1};
                upsertWriter.upsert(row(values));
            }
            upsertWriter.flush();
        }

        tEnv.executeSql(
                String.format(
                        "CREATE TEMPORARY VIEW my_view AS "
                                + "SELECT *, proctime() as proc from %s WHERE id = 1 AND dt = '%s'",
                        srcTableName, partition1));

        CloseableIterator<Row> collected =
                tEnv.executeSql(
                                String.format(
                                        "SELECT src.id, src.name, h.id, h.address FROM my_view src "
                                                + " LEFT JOIN %s FOR SYSTEM_TIME AS OF src.proc as h "
                                                + " ON src.id = h.id and src.dim_dt = h.dt and h.dt <> '%s'",
                                        dimTableName, partition1))
                        .collect();
        List<String> expected = Collections.singletonList("+I[1, name1, null, null]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testScanWithIncompletePrimaryKeyFilter() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id", "name"}, null);
        String query = String.format("SELECT * FROM %s WHERE id = 1", tableName);

        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected = Collections.singletonList("+I[1, address1, name1]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testScanFullPrimaryKeyTable(boolean partitionTable) throws Exception {
        String tableName =
                partitionTable
                        ? prepareSourceTable(new String[] {"id", "dt"}, "dt")
                        : prepareSourceTable(new String[] {"id", "name"}, null);
        String query = String.format("SELECT * FROM %s", tableName);

        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected;
        if (partitionTable) {
            String partition =
                    waitUntilPartitions(
                                    FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                                    TablePath.of(databaseName, tableName))
                            .values()
                            .stream()
                            .sorted()
                            .findFirst()
                            .get();
            expected =
                    Arrays.asList(
                            String.format("+I[1, address1, name1, %s]", partition),
                            String.format("+I[2, address2, name2, %s]", partition),
                            String.format("+I[3, address3, name3, %s]", partition),
                            String.format("+I[4, address4, name4, %s]", partition),
                            String.format("+I[5, address5, name5, %s]", partition));
        } else {
            expected =
                    Arrays.asList(
                            "+I[1, address1, name1]",
                            "+I[2, address2, name2]",
                            "+I[3, address3, name3]",
                            "+I[4, address4, name4]",
                            "+I[5, address5, name5]");
        }
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testScanFullLogTable(boolean partitionTable) throws Exception {
        String tableName = partitionTable ? preparePartitionedLogTable() : prepareLogTable();
        String query = String.format("SELECT * FROM %s", tableName);

        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        List<String> expected;
        if (partitionTable) {
            Collection<String> partitions =
                    waitUntilPartitions(
                                    FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                                    TablePath.of(databaseName, tableName))
                            .values();
            expected =
                    partitions.stream()
                            .flatMap(
                                    partition ->
                                            Arrays.stream(
                                                    new String[] {
                                                        String.format(
                                                                "+I[1, address1, name1, %s]",
                                                                partition),
                                                        String.format(
                                                                "+I[2, null, name2, %s]",
                                                                partition),
                                                        String.format(
                                                                "+I[3, address3, name3, %s]",
                                                                partition),
                                                        String.format(
                                                                "+I[4, null, name4, %s]",
                                                                partition),
                                                        String.format(
                                                                "+I[5, address5, name5, %s]",
                                                                partition)
                                                    }))
                            .collect(Collectors.toList());
        } else {
            expected =
                    Arrays.asList(
                            "+I[1, address1, name1]",
                            "+I[2, null, name2]",
                            "+I[3, address3, name3]",
                            "+I[4, null, name4]",
                            "+I[5, address5, name5]");
        }
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testFilteredLogTableBatchScanCompletesWhenNoRecordsMatch() throws Exception {
        String tableName = String.format("test_filtered_log_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s (id int, name varchar) with ("
                                + "'bucket.num' = '1', "
                                + "'table.statistics.columns' = 'id')",
                        tableName));

        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 1; i <= 5; i++) {
                appendWriter.append(row(i, "name" + i));
            }
            appendWriter.flush();
        }

        String query = String.format("SELECT * FROM %s WHERE id > 100", tableName);
        assertThat(tEnv.explainSql(query)).contains("filter=[>(id, 100)]");

        CloseableIterator<Row> collected = tEnv.executeSql(query).collect();
        assertThat(collectRowsUntilEndWithTimeout(collected)).isEmpty();
    }

    @Test
    void testBatchLogTableScanWithEmptyBucket() throws Exception {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
        String tableName = String.format("test_empty_bucket_log_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s (id int, name varchar) with ('bucket.num' = '2')",
                        tableName));

        try (Table table = conn.getTable(TablePath.of(databaseName, tableName))) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            appendWriter.append(row(1, "alpha"));
            appendWriter.flush();
        }

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        assertThat(collectRowsUntilEndWithTimeout(collected)).containsExactly("+I[1, alpha]");
    }

    @Test
    void testLakeTableQueryOnLakeDisabledTable() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id", "name"}, null);
        assertThatThrownBy(() -> tEnv.executeSql(String.format("SELECT * FROM %s$lake", tableName)))
                .cause()
                .cause()
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        String.format(
                                "Table %s.%s is not datalake enabled.", databaseName, tableName));
    }

    @Test
    void testLimitPrimaryTableScan() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id"}, null);
        // normal scan
        String query = String.format("SELECT * FROM %s limit 2", tableName);
        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        List<String> collected = collectRowsWithTimeout(iterRows, 2);
        List<String> expected =
                Arrays.asList(
                        "+I[1, address1, name1]",
                        "+I[2, address2, name2]",
                        "+I[3, address3, name3]",
                        "+I[4, address4, name4]",
                        "+I[5, address5, name5]");
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(2);

        // limit which is larger than all the data.
        query = String.format("SELECT * FROM %s limit 10", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 5);
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(5);

        // projection scan
        query = String.format("SELECT id, name FROM %s limit 3", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 3);
        expected =
                Arrays.asList(
                        "+I[1, name1]",
                        "+I[2, name2]",
                        "+I[3, name3]",
                        "+I[4, name4]",
                        "+I[5, name5]");
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(3);

        // limit out of bounds
        assertThatThrownBy(
                        () ->
                                tEnv.executeSql(
                                        String.format(
                                                "SELECT id, name FROM %s limit 10000", tableName)))
                .hasMessageContaining("LIMIT statement doesn't support greater than 2048");
    }

    @Test
    void testPrimaryKeyTableBatchScanMergesSnapshotAndLog() throws Exception {
        String tableName = String.format("test_pk_batch_snapshot_log_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ('bucket.num' = '4')",
                        tableName));

        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            upsertWriter.upsert(row(1, "address1", "name1"));
            upsertWriter.upsert(row(2, "address2", "name2"));
            upsertWriter.upsert(row(3, "address3", "name3"));
            upsertWriter.flush();

            FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

            upsertWriter.upsert(row(1, "address11", "name11"));
            upsertWriter.delete(row(2, null, null));
            upsertWriter.upsert(row(4, "address4", "name4"));
            upsertWriter.flush();
        }

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, address11, name11]",
                        "+I[3, address3, name3]",
                        "+I[4, address4, name4]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testPrimaryKeyTableBatchScanRejectsNonFullStartupMode() throws Exception {
        String tableName = prepareSourceTable(new String[] {"id"}, null);
        String query =
                String.format(
                        "SELECT * FROM %s /*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                        tableName);

        assertThatThrownBy(() -> tEnv.explainSql(query))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Currently, Fluss batch scan on primary-key tables only supports "
                                + "full startup mode.");
    }

    @Test
    void testLimitLogTableScan() throws Exception {
        String tableName = prepareLogTable();

        // normal scan
        String query = String.format("SELECT * FROM %s limit 2", tableName);
        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        List<String> collected = collectRowsWithTimeout(iterRows, 2);
        List<String> expected =
                Arrays.asList(
                        "+I[1, address1, name1]",
                        "+I[2, null, name2]",
                        "+I[3, address3, name3]",
                        "+I[4, null, name4]",
                        "+I[5, address5, name5]");
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(2);

        // projection scan
        query = String.format("SELECT id, name FROM %s limit 3", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 3);
        expected =
                Arrays.asList(
                        "+I[1, name1]",
                        "+I[2, name2]",
                        "+I[3, name3]",
                        "+I[4, name4]",
                        "+I[5, name5]");
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(3);

        // test partition table.
        String partitionTable = preparePartitionedLogTable();
        query = String.format("SELECT id, name FROM %s limit 3", partitionTable);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 3);
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(3);
    }

    @Test
    void testLogTableBatchScanSupportsNonFullStartupMode() throws Exception {
        String tableName = prepareLogTable();
        String query =
                String.format(
                        "SELECT COUNT(address) FROM %s "
                                + "/*+ OPTIONS('scan.startup.mode' = 'earliest') */",
                        tableName);

        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        List<String> collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected).isEqualTo(Collections.singletonList("+I[3]"));
    }

    @Test
    void testCountRespectsLogScanTimestamps() throws Exception {
        String tableName = prepareLogTable();
        String count = "SELECT COUNT(*) FROM " + tableName;
        // All five records were committed after this timestamp.
        String before =
                count
                        + " /*+ OPTIONS('scan.bounded.mode' = 'timestamp', 'scan.bounded.timestamp' = '1000') */";
        String after =
                count
                        + " /*+ OPTIONS('scan.startup.mode' = 'timestamp', 'scan.startup.timestamp' = '1000') */";

        assertThat(collectRowsUntilEndWithTimeout(tEnv.executeSql(before).collect()))
                .containsExactly("+I[0]");
        assertThat(collectRowsUntilEndWithTimeout(tEnv.executeSql(after).collect()))
                .containsExactly("+I[5]");
    }

    @Test
    void testLimitRespectsLatestLogScanStart() throws Exception {
        String tableName = prepareLogTable();
        String query =
                "SELECT * FROM "
                        + tableName
                        + " /*+ OPTIONS('scan.startup.mode' = 'latest') */ LIMIT 1";

        assertThat(collectRowsUntilEndWithTimeout(tEnv.executeSql(query).collect())).isEmpty();
    }

    @Test
    void testLimitLogTableScanWithComplexTypes() throws Exception {
        String tableName = prepareLogTableWithComplexTypes();

        // normal scan with complex types (array, map)
        String query = String.format("SELECT * FROM %s limit 3", tableName);
        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        List<String> collected = collectRowsWithTimeout(iterRows, 3);
        List<String> expected =
                Arrays.asList(
                        "+I[1, [1, 10, 100], {key1=10}]",
                        "+I[2, [2, 20, 200], {key2=20}]",
                        "+I[3, [3, 30, 300], {key3=30}]",
                        "+I[4, [4, 40, 400], {key4=40}]",
                        "+I[5, [5, 50, 500], {key5=50}]");
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(3);

        // projection scan - select id and array column
        query = String.format("SELECT id, arr FROM %s limit 3", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 3);
        expected =
                Arrays.asList(
                        "+I[1, [1, 10, 100]]",
                        "+I[2, [2, 20, 200]]",
                        "+I[3, [3, 30, 300]]",
                        "+I[4, [4, 40, 400]]",
                        "+I[5, [5, 50, 500]]");
        assertThat(collected).isSubsetOf(expected);
        assertThat(collected).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCountPushDownForPkTable(boolean partitionTable) throws Exception {
        String tableName =
                partitionTable
                        ? prepareSourceTable(new String[] {"id", "dt"}, "dt")
                        : prepareSourceTable(new String[] {"id"}, null);
        // normal scan
        String query = String.format("SELECT COUNT(*) FROM %s", tableName);
        assertThat(tEnv.explainSql(query))
                .contains(
                        "aggregates=[grouping=[], aggFunctions=[Count1AggFunction()]]]], fields=[count1$0]");
        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        List<String> collected = collectRowsWithTimeout(iterRows, 1);
        List<String> expected = Collections.singletonList("+I[5]");
        assertThat(collected).isEqualTo(expected);

        // test COUNT(column) pushdown on non-nullable column
        query = String.format("SELECT COUNT(id) FROM %s", tableName);
        assertThat(tEnv.explainSql(query))
                .contains(
                        "aggregates=[grouping=[], aggFunctions=[Count1AggFunction()]]]], fields=[count1$0]");
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected).isEqualTo(expected);

        // test COUNT(column) on nullable column - should NOT push down
        query = String.format("SELECT COUNT(address) FROM %s", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected).isEqualTo(expected);

        query = String.format("SELECT COUNT(DISTINCT address) FROM %s", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected).isEqualTo(expected);

        // test not push down grouping count.
        query = String.format("SELECT COUNT(*) FROM %s group by id", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 5);
        assertThat(collected).containsOnly("+I[1]");
    }

    @Test
    void testCountPushDownWithWALMode() throws Exception {
        String tableName = tableNames.tableName("test_count_table_with_wal");
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ('bucket.num' = '4', 'table.changelog.image' = 'wal')",
                        tableName));

        String query = String.format("SELECT COUNT(*) FROM %s", tableName);
        assertThatThrownBy(() -> tEnv.explainSql(query))
                .hasMessageContaining(
                        String.format(
                                "Row count is disabled for this table '%s.%s'.",
                                databaseName, tableName));
    }

    @Test
    void testCountIsNotPushedDownForRowTtlTable() throws Exception {
        String tableName = tableNames.tableName("test_count_table_with_row_ttl");
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ('bucket.num' = '4',"
                                + " 'table.kv.ttl' = '1 h')",
                        tableName));

        String query = String.format("SELECT COUNT(*) FROM %s", tableName);
        assertThat(tEnv.explainSql(query))
                .contains("HashAggregate", "TableSourceScan")
                .doesNotContain("aggregates=[grouping=[]");
        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        assertThat(collectRowsWithTimeout(iterRows, 1))
                .isEqualTo(Collections.singletonList("+I[0]"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCountPushDownForLogTable(boolean partitionTable) throws Exception {
        String tableName = partitionTable ? preparePartitionedLogTable() : prepareLogTable();
        int expectedRows = partitionTable ? 10 : 5;
        // normal scan
        String query = String.format("SELECT COUNT(*) FROM %s", tableName);
        assertThat(tEnv.explainSql(query))
                .contains(
                        "aggregates=[grouping=[], aggFunctions=[Count1AggFunction()]]]], fields=[count1$0]");
        CloseableIterator<Row> iterRows = tEnv.executeSql(query).collect();
        List<String> collected = collectRowsWithTimeout(iterRows, 1);
        List<String> expected = Collections.singletonList(String.format("+I[%s]", expectedRows));
        assertThat(collected).isEqualTo(expected);

        // test COUNT(column) pushdown
        query = String.format("SELECT COUNT(id) FROM %s", tableName);
        assertThat(tEnv.explainSql(query))
                .contains(
                        "aggregates=[grouping=[], aggFunctions=[Count1AggFunction()]]]], fields=[count1$0]");
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected).isEqualTo(expected);

        // test COUNT(column) with NULL values - should NOT push down for nullable columns
        query = String.format("SELECT COUNT(address) FROM %s", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected)
                .isEqualTo(
                        Collections.singletonList(String.format("+I[%s]", partitionTable ? 6 : 3)));

        query = String.format("SELECT COUNT(DISTINCT address) FROM %s", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 1);
        assertThat(collected).isEqualTo(Collections.singletonList("+I[3]"));

        // test not push down grouping count.
        query = String.format("SELECT COUNT(*) FROM %s group by id", tableName);
        iterRows = tEnv.executeSql(query).collect();
        collected = collectRowsWithTimeout(iterRows, 5);
        assertThat(collected).containsOnly(String.format("+I[%s]", partitionTable ? 2 : 1));
    }

    @Test
    void testKvBatchScanOnPkTable() throws Exception {
        String tableName = String.format("test_kv_batch_pk_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ("
                                + "  'bucket.num' = '4',"
                                + "  'client.scanner.kv.batch-strategy' = 'server-scan')",
                        tableName));
        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 1; i <= 5; i++) {
                upsertWriter.upsert(row(i, "address" + i, "name" + i));
            }
            upsertWriter.flush();
        }

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, address1, name1]",
                        "+I[2, address2, name2]",
                        "+I[3, address3, name3]",
                        "+I[4, address4, name4]",
                        "+I[5, address5, name5]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testKvBatchScanReflectsUpdatesAndDeletes() throws Exception {
        String tableName = String.format("test_kv_batch_upd_del_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ("
                                + "  'bucket.num' = '4',"
                                + "  'client.scanner.kv.batch-strategy' = 'server-scan')",
                        tableName));
        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 1; i <= 5; i++) {
                upsertWriter.upsert(row(i, "address" + i, "name" + i));
            }

            upsertWriter.upsert(row(1, "address1-updated", "name1-updated"));
            upsertWriter.delete(row(2, "address2", "name2"));
            upsertWriter.flush();
        }

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, address1-updated, name1-updated]",
                        "+I[3, address3, name3]",
                        "+I[4, address4, name4]",
                        "+I[5, address5, name5]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testKvBatchStrategiesReturnSameState() throws Exception {
        String tableName = String.format("test_kv_batch_strategies_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ('bucket.num' = '3')",
                        tableName));
        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 1; i <= 5; i++) {
                upsertWriter.upsert(row(i, "name" + i));
            }
            upsertWriter.upsert(row(1, "name1-updated"));
            upsertWriter.delete(row(2, "name2"));
            upsertWriter.flush();
        }

        List<String> snapshotMerge =
                collectBatchRows(
                        tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect());
        List<String> serverScan =
                collectBatchRows(
                        tEnv.executeSql(
                                        String.format(
                                                "SELECT * FROM %s /*+ OPTIONS("
                                                        + "'client.scanner.kv.batch-strategy' = 'server-scan') */",
                                                tableName))
                                .collect());

        assertThat(snapshotMerge)
                .containsExactlyInAnyOrder(
                        "+I[1, name1-updated]", "+I[3, name3]", "+I[4, name4]", "+I[5, name5]");
        assertThat(serverScan).containsExactlyInAnyOrderElementsOf(snapshotMerge);
    }

    @Test
    void testKvBatchScanReturnsAllRecords() throws Exception {
        String tableName = String.format("test_kv_batch_100_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ("
                                + "  'bucket.num' = '3',"
                                + "  'client.scanner.kv.batch-strategy' = 'server-scan')",
                        tableName));
        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 1; i <= 100; i++) {
                upsertWriter.upsert(row(i, "name" + i));
            }
            upsertWriter.flush();
        }

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        List<String> actual = collectRowsWithTimeout(collected, 100);

        List<String> expected = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            expected.add(String.format("+I[%d, name%d]", i, i));
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    void testKvBatchScanWithProjection() throws Exception {
        String tableName = String.format("test_kv_batch_proj_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  name varchar,"
                                + "  region varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ("
                                + "  'bucket.num' = '3',"
                                + "  'client.scanner.kv.batch-strategy' = 'server-scan')",
                        tableName));
        TablePath tablePath = TablePath.of(databaseName, tableName);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            upsertWriter.upsert(row(1, "Alice", "us-east"));
            upsertWriter.upsert(row(2, "Bob", "eu-west"));
            upsertWriter.upsert(row(3, "Carol", "ap-south"));
            upsertWriter.flush();
        }

        // Only project two of the three columns.
        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT id, name FROM %s", tableName)).collect();
        List<String> expected = Arrays.asList("+I[1, Alice]", "+I[2, Bob]", "+I[3, Carol]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testKvBatchScanOnEmptyTable() throws Exception {
        String tableName = String.format("test_kv_batch_empty_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  name varchar,"
                                + "  primary key (id) NOT ENFORCED)"
                                + " with ("
                                + "  'bucket.num' = '3',"
                                + "  'client.scanner.kv.batch-strategy' = 'server-scan')",
                        tableName));
        // No rows written — scan must complete naturally with an empty result set.
        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect();
        List<String> actual = collectBatchRows(collected);
        assertThat(actual).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testBatchScanOnEmptyPartitions(boolean hasPrimaryKey) throws Exception {
        String tableName = String.format("test_empty_partitions_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  dt varchar%s) partitioned by (dt)"
                                + " with ("
                                + "  'bucket.num' = '4',"
                                + "  'table.auto-partition.enabled' = 'true',"
                                + "  'table.auto-partition.time-unit' = 'year')",
                        tableName, hasPrimaryKey ? ", primary key (id, dt) NOT ENFORCED" : ""));

        // No writer has waited for any bucket, including those in precreated empty partitions.
        List<String> actual =
                collectBatchRows(
                        tEnv.executeSql(String.format("SELECT * FROM %s", tableName)).collect());
        assertThat(actual).isEmpty();
    }

    private void createTableAndWaitUntilReady(String tableName, String ddl) throws Exception {
        tEnv.executeSql(ddl).await();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(TablePath.of(databaseName, tableName));
    }

    private String prepareSourceTable(String[] keys, String partitionedKey) throws Exception {
        String tableName =
                String.format("test_%s_%s", String.join("_", keys), RandomUtils.nextInt());
        if (partitionedKey == null) {
            createTableAndWaitUntilReady(
                    tableName,
                    String.format(
                            "create table %s ("
                                    + "  id int not null,"
                                    + "  address varchar,"
                                    + "  name varchar,"
                                    + "  primary key (%s) NOT ENFORCED)"
                                    + " with ('bucket.num' = '4')",
                            tableName, String.join(",", keys)));
        } else {
            createTableAndWaitUntilReady(
                    tableName,
                    String.format(
                            "create table %s ("
                                    + "  id int not null,"
                                    + "  address varchar,"
                                    + "  name varchar,"
                                    + "  dt varchar,"
                                    + "  primary key (%s) NOT ENFORCED) partitioned by (%s)"
                                    + " with ("
                                    + "  'bucket.num' = '4', "
                                    + "  'table.auto-partition.enabled' = 'true',"
                                    + "  'table.auto-partition.time-unit' = 'year')",
                            tableName, String.join(",", keys), partitionedKey));
        }

        TablePath tablePath = TablePath.of(databaseName, tableName);
        String partition1 = null;
        if (partitionedKey != null) {
            Map<Long, String> partitionNameById =
                    waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath);
            // just pick first partition to insert data
            Iterator<String> partitionIterator =
                    partitionNameById.values().stream().sorted().iterator();
            partition1 = partitionIterator.next();
        }

        // prepare table data
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 1; i <= 5; i++) {
                Object[] values =
                        partition1 == null
                                ? new Object[] {i, "address" + i, "name" + i}
                                : new Object[] {i, "address" + i, "name" + i, partition1};
                upsertWriter.upsert(row(values));
            }
            upsertWriter.flush();
        }

        return tableName;
    }

    private String prepareLogTable() throws Exception {
        String tableName = String.format("test_log_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar)"
                                + " with ("
                                + "  'bucket.num' = '4', "
                                + "  'table.auto-partition.enabled' = 'false' "
                                + ")",
                        tableName));

        TablePath tablePath = TablePath.of(databaseName, tableName);

        // prepare table data with NULL values in address column
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 1; i <= 5; i++) {
                Object[] values = new Object[] {i, i % 2 == 0 ? null : "address" + i, "name" + i};
                appendWriter.append(row(values));
                // make sure every bucket has records
                appendWriter.flush();
            }
        }

        return tableName;
    }

    protected String preparePartitionedLogTable() throws Exception {
        String tableName = String.format("test_partitioned_log_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  address varchar,"
                                + "  name varchar,"
                                + "  dt varchar)"
                                + "  partitioned by (dt)"
                                + " with ("
                                + "  'bucket.num' = '4', "
                                + "  'table.auto-partition.enabled' = 'true',"
                                + "  'table.auto-partition.time-unit' = 'year')",
                        tableName));

        TablePath tablePath = TablePath.of(databaseName, tableName);
        Map<Long, String> partitionNameById =
                waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), tablePath);
        Collection<String> partitions = partitionNameById.values();

        // prepare table data with NULL values in address column
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 1; i <= 5; i++) {
                for (String partition : partitions) {
                    Object[] values =
                            new Object[] {
                                i, i % 2 == 0 ? null : "address" + i, "name" + i, partition
                            };
                    appendWriter.append(row(values));
                    // make sure every bucket has records
                    appendWriter.flush();
                }
            }
        }

        return tableName;
    }

    private String prepareLogTableWithComplexTypes() throws Exception {
        String tableName = String.format("test_complex_log_table_%s", RandomUtils.nextInt());
        createTableAndWaitUntilReady(
                tableName,
                String.format(
                        "create table %s ("
                                + "  id int not null,"
                                + "  arr array<int>,"
                                + "  mp map<varchar, int>)"
                                + " with ("
                                + "  'bucket.num' = '4', "
                                + "  'table.auto-partition.enabled' = 'false' "
                                + ")",
                        tableName));

        TablePath tablePath = TablePath.of(databaseName, tableName);

        // prepare table data with complex types
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 1; i <= 5; i++) {
                Object[] values =
                        new Object[] {
                            i,
                            new GenericArray(new int[] {i, i * 10, i * 100}),
                            GenericMap.of(BinaryString.fromString("key" + i), i * 10)
                        };
                appendWriter.append(row(values));
                // make sure every bucket has records
                appendWriter.flush();
            }
        }

        return tableName;
    }
}
