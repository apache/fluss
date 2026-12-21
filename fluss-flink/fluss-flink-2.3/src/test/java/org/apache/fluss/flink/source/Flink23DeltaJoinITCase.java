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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.flink.source.testutils.IndexedDeltaJoinTestHelper;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.fluss.flink.FlinkConnectorOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.assertResultsIgnoreOrder;
import static org.apache.fluss.server.testutils.FlussClusterExtension.BUILTIN_DATABASE;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT case for Delta Join optimization in Flink 2.3. */
@MultiVersionTest
public class Flink23DeltaJoinITCase extends FlinkTestBase {

    private static final String CATALOG_NAME = "test_catalog";

    private StreamTableEnvironment tEnv;

    @BeforeEach
    public void beforeEach() {
        bootstrapServers = conn.getConfiguration().get(ConfigOptions.BOOTSTRAP_SERVERS).get(0);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        tEnv = StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode());

        tEnv.executeSql(
                String.format(
                        "create catalog %s with ('type' = 'fluss', '%s' = '%s')",
                        CATALOG_NAME, BOOTSTRAP_SERVERS.key(), bootstrapServers));
        tEnv.useCatalog(CATALOG_NAME);
        tEnv.executeSql(String.format("create database if not exists `%s`", DEFAULT_DB));
        tEnv.useDatabase(DEFAULT_DB);

        // start two jobs for this test: one for DML involving the delta join, and the other for DQL
        // to query the results of the sink table
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 2);
        // Set FORCE strategy for delta join
        tEnv.getConfig()
                .set(
                        OptimizerConfigOptions.TABLE_OPTIMIZER_DELTA_JOIN_STRATEGY,
                        OptimizerConfigOptions.DeltaJoinStrategy.FORCE);
    }

    /**
     * Disables {@link ExecutionConfigOptions#TABLE_EXEC_SINK_REQUIRE_ON_CONFLICT} so the {@code
     * FlinkChangelogModeInferenceProgram} does not reject plans whose inferred upsert key differs
     * from the sink PK before the {@code StreamPhysicalDeltaJoinForceValidator} has a chance to
     * run.
     */
    private void disableSinkRequireOnConflict() {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_SINK_REQUIRE_ON_CONFLICT, false);
    }

    @AfterEach
    void after() {
        tEnv.useDatabase(BUILTIN_DATABASE);
        tEnv.executeSql(String.format("drop database `%s` cascade", DEFAULT_DB));
    }

    /**
     * Creates a source table with specified schema and options.
     *
     * @param tableName the name of the table
     * @param columns column definitions (e.g., "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint")
     * @param primaryKey primary key columns (e.g., "c1, d1")
     * @param bucketKey bucket key column (e.g., "c1")
     * @param extraOptions additional WITH options (e.g., "lookup.cache" = "partial"), or null
     */
    private void createSource(
            String tableName,
            String columns,
            String primaryKey,
            String bucketKey,
            @Nullable String partitionKey,
            @Nullable Map<String, String> extraOptions) {
        Map<String, String> withOptions = new HashMap<>();
        if (extraOptions != null) {
            withOptions.putAll(extraOptions);
        }
        withOptions.put("connector", "fluss");
        withOptions.put("bucket.key", bucketKey);
        StringBuilder ddlBuilder = new StringBuilder();
        ddlBuilder.append(
                String.format(
                        "create table %s ( %s, primary key (%s) NOT ENFORCED )",
                        tableName, columns, primaryKey));
        if (partitionKey != null) {
            ddlBuilder.append(String.format(" partitioned by (%s)", partitionKey));
            withOptions.put("table.auto-partition.enabled", "true");
            withOptions.put("table.auto-partition.time-unit", "year");
        }
        ddlBuilder.append(
                String.format(
                        " with (%s)",
                        withOptions.entrySet().stream()
                                .map(e -> String.format("'%s' = '%s'", e.getKey(), e.getValue()))
                                .collect(Collectors.joining(", "))));

        tEnv.executeSql(ddlBuilder.toString());
    }

    /**
     * Creates a sink table with specified columns.
     *
     * @param tableName the name of the table
     * @param columns the column definitions (e.g., "a1 int, c1 bigint, a2 int")
     * @param primaryKey the primary key columns (e.g., "c1, d1, c2, d2")
     */
    private void createSink(String tableName, String columns, String primaryKey) {
        tEnv.executeSql(
                String.format(
                        "create table %s ("
                                + " %s, "
                                + " primary key (%s) NOT ENFORCED"
                                + ") with ("
                                + " 'connector' = 'fluss'"
                                + ")",
                        tableName, columns, primaryKey));
    }

    @Test
    void testDeltaJoinWithSyncIndexAndConcurrentInterleaving() throws Throwable {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        new IndexedDeltaJoinTestHelper(tEnv, FLUSS_CLUSTER_EXTENSION, conn, false).interleave();
    }

    @Test
    void testDeltaJoinCheckpointRecoveryWithSyncIndexWatermark(@TempDir File directory)
            throws Throwable {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        tEnv.getConfig().getConfiguration().setString("execution.checkpointing.interval", "5 s");
        new IndexedDeltaJoinTestHelper(tEnv, FLUSS_CLUSTER_EXTENSION, conn, false)
                .recover(directory);
    }

    @Test
    void testCompetingSyncAndAsyncIndexesWithOptInLookup() throws Exception {
        new IndexedDeltaJoinTestHelper(tEnv, FLUSS_CLUSTER_EXTENSION, conn, true)
                .competingIndexes();
    }

    @Test
    void testDeltaJoinWithSecondaryIndex() throws Exception {
        assertSecondaryIndexDeltaJoin(tEnv, tableNames);
    }

    @Test
    void testDeltaJoin() throws Exception {
        // disable cache to get stable results with updating
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        String leftTableName = tableNames.tableName("left_table");
        String rightTableName = tableNames.tableName("right_table");
        String sinkTableName = tableNames.tableName("sink_table");

        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint, a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c1, d1, c2, d2");

        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 100L, 2, 20000L),
                        row(3, "v3", 300L, 3, 30000L),
                        row(4, "v4", 400L, 4, 40000L),
                        // update
                        row(5, "v5", 100L, 1, 50000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);
        // wait for the first snapshot to finish to get the stable result
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(leftTablePath);

        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v3", 330L, 4, 30000L),
                        row(4, "v4", 500L, 4, 50000L),
                        // update
                        row(6, "v6", 100L, 1, 60000L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);
        // wait for the first snapshot to finish to get the stable result
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(rightTablePath);

        String sql =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON c1 = c2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[(c1 = c2)]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[5, v5, 100, 1, 50000, 6, v6, 100, 1, 60000]",
                        "-U[5, v5, 100, 1, 50000, 6, v6, 100, 1, 60000]",
                        "+U[5, v5, 100, 1, 50000, 6, v6, 100, 1, 60000]",
                        "+I[2, v2, 100, 2, 20000, 6, v6, 100, 1, 60000]",
                        "-U[2, v2, 100, 2, 20000, 6, v6, 100, 1, 60000]",
                        "+U[2, v2, 100, 2, 20000, 6, v6, 100, 1, 60000]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinOnPrimaryKey() throws Exception {
        // disable cache to get stable results with updating
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        String leftTableName = tableNames.tableName("left_table");
        String rightTableName = tableNames.tableName("right_table");
        String sinkTableName = tableNames.tableName("sink_table");

        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint, a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c1, d1, c2, d2");

        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v3", 300L, 3, 30000L),
                        row(4, "v4", 400L, 4, 40000L),
                        // update
                        row(5, "v5", 100L, 1, 50000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);
        // wait for the first snapshot to finish to get the stable result
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(leftTablePath);

        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v3", 300L, 4, 30000L),
                        row(4, "v4", 500L, 4, 50000L),
                        // update
                        row(6, "v6", 100L, 1, 60000L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);
        // wait for the first snapshot to finish to get the stable result
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(rightTablePath);

        String sql =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[((c1 = c2) AND (d1 = d2))]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[5, v5, 100, 1, 50000, 6, v6, 100, 1, 60000]",
                        "-U[5, v5, 100, 1, 50000, 6, v6, 100, 1, 60000]",
                        "+U[5, v5, 100, 1, 50000, 6, v6, 100, 1, 60000]",
                        "+I[2, v2, 200, 2, 20000, 2, v2, 200, 2, 20000]",
                        "-U[2, v2, 200, 2, 20000, 2, v2, 200, 2, 20000]",
                        "+U[2, v2, 200, 2, 20000, 2, v2, 200, 2, 20000]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinWithMultiKeyPrefixLookup() throws Exception {
        // disable cache to get stable results with updating
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        createSource(
                "left_table",
                "a1 bigint, b1 bigint, c1 varchar",
                "a1, b1",
                "a1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        // looked up by the keys (a2, b2), with the bucket key a2
        createSource(
                "right_table",
                "a2 bigint, b2 bigint, c2 bigint, d2 varchar",
                "a2, b2, c2",
                "a2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSink(
                "sink_table",
                "a1 bigint, b1 bigint, c1 varchar, a2 bigint, b2 bigint, c2 bigint, d2 varchar",
                "a1, b1, a2, b2, c2");

        TablePath leftTablePath = TablePath.of(DEFAULT_DB, "left_table");
        writeRows(conn, leftTablePath, Arrays.asList(row(1L, 1L, "l1"), row(2L, 1L, "l2")), false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(leftTablePath);
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, "right_table");
        writeRows(
                conn,
                rightTablePath,
                Arrays.asList(row(1L, 1L, 1L, "r1"), row(1L, 2L, 1L, "r2"), row(2L, 1L, 1L, "r3")),
                false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(rightTablePath);

        String sql =
                "INSERT INTO sink_table SELECT * FROM left_table INNER JOIN right_table"
                        + " ON a1 = a2 AND b1 = b2";
        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[((a1 = a2) AND (b1 = b2))]");
        tEnv.executeSql(sql);

        CloseableIterator<Row> collected = tEnv.executeSql("select * from sink_table").collect();
        List<String> expected =
                Arrays.asList(
                        "+I[1, 1, l1, 1, 1, 1, r1]",
                        "-U[1, 1, l1, 1, 1, 1, r1]",
                        "+U[1, 1, l1, 1, 1, 1, r1]",
                        "+I[2, 1, l2, 2, 1, 1, r3]",
                        "-U[2, 1, l2, 2, 1, 1, r3]",
                        "+U[2, 1, l2, 2, 1, 1, r3]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinWithCalc() throws Exception {
        String leftTableName = tableNames.tableName("left_table_proj");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v1", 300L, 3, 30000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);

        String rightTableName = tableNames.tableName("right_table_proj");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v3", 300L, 4, 30000L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);

        String sinkTableName = tableNames.tableName("sink_table_proj");
        createSink(sinkTableName, "a1 int, c1 bigint, d1 int, a2 int", "c1, d1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, d1, a2 FROM ("
                                + " SELECT * FROM %s WHERE d1 > 1"
                                + ") INNER JOIN ("
                                + " SELECT * FROM %s WHERE c2 < 300"
                                + ") ON c1 = c2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[(c1 = c2)]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected =
                Arrays.asList("+I[2, 200, 2, 2]", "-U[2, 200, 2, 2]", "+U[2, 200, 2, 2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinWithAppendOnlySourceAndCalc() throws Exception {
        String leftTableName = tableNames.tableName("left_table_proj");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.merge-engine", "first_row"));

        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v1", 300L, 3, 30000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);

        String rightTableName = tableNames.tableName("right_table_proj");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.merge-engine", "first_row"));

        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v3", 200L, 2, 20000L),
                        row(3, "v4", 400L, 4, 30000L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);

        String sinkTableName = tableNames.tableName("sink_table_proj");
        createSink(sinkTableName, "a1 int, c1 bigint, a2 int", "c1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, a2 FROM %s INNER JOIN %s ON c1 = c2 WHERE a1 > 1",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[(c1 = c2)]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected = Arrays.asList("+I[2, 200, 2]", "-U[2, 200, 2]", "+U[2, 200, 2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinFailsWhenFilterOnNonUpsertKeys() {
        String leftTableName = tableNames.tableName("left_table_force_fail");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String rightTableName = tableNames.tableName("right_table_force_fail");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String sinkTableName = tableNames.tableName("sink_table_force_fail");
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint, a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c1, d1, c2, d2");

        // Filter on e1 > e2, where e1 and e2 are NOT part of the upsert key
        // TODO we can add a UpsertFilterOperator that can convert the un-match-filter UPSERT record
        //  into DELETE record.
        String sql =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2 WHERE e1 > e2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(sql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");

        // Non-equiv-cond on e1 > e2, where e1 and e2 are NOT part of the upsert key
        String sql2 =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2 AND e1 > e2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(sql2))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    @Test
    void testDeltaJoinWithNonEquiConditionOnUpsertKeys() throws Exception {
        String leftTableName = tableNames.tableName("left_table_nonequi_upsert");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1, e1",
                "c1, d1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20001L),
                        row(3, "v3", 300L, 3, 30000L),
                        // Add row with same PK (100, 1) to generate UPDATE in CDC mode
                        // This row is filtered out by (e2 / 100) <> c2, so doesn't affect join
                        // result
                        row(4, "v1_updated", 100L, 1, 10000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);

        String rightTableName = tableNames.tableName("right_table_nonequi_upsert");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v4", 200L, 2, 20000L),
                        row(3, "v5", 300L, 4, 40000L),
                        // Add row with same PK (100, 1) to generate UPDATE in CDC mode
                        // This row is filtered out by (e2 / 100) <> c2, so doesn't affect join
                        // result
                        row(5, "v1_updated", 100L, 1, 10000L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);

        String sinkTableName = tableNames.tableName("sink_table_nonequi_upsert");
        createSink(sinkTableName, "a1 int, c1 bigint, d1 int, e1 bigint, a2 int", "c1, d1, e1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, d1, e1, a2 FROM %s INNER JOIN %s "
                                + "ON c1 = c2 AND d1 = d2 AND e1 <> (c2 * 100)",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains(
                        "DeltaJoin(joinType=[InnerJoin], where=[((c1 = c2) AND (d1 = d2) AND (e1 <> (c2 * 100)))]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected =
                Arrays.asList(
                        "+I[2, 200, 2, 20001, 2]",
                        "-U[2, 200, 2, 20001, 2]",
                        "+U[2, 200, 2, 20001, 2]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinWithAppendOnlySourceAndNonEquiCondition() throws Exception {
        String leftTableName = tableNames.tableName("left_table_nonequi_insert");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.merge-engine", "first_row"));

        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 10000L),
                        row(2, "v2", 200L, 2, 20000L),
                        row(3, "v3", 300L, 3, 5000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);

        String rightTableName = tableNames.tableName("right_table_nonequi_insert");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.merge-engine", "first_row"));

        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1, 8000L),
                        row(2, "v4", 200L, 2, 15000L),
                        row(3, "v5", 300L, 3, 3000L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);

        String sinkTableName = tableNames.tableName("sink_table_nonequi_insert");
        createSink(
                sinkTableName, "a1 int, c1 bigint, d1 int, e1 bigint, a2 int, e2 bigint", "c1, d1");

        // INSERT_ONLY sources with non-equi condition on non-upsert key fields (e1, e2)
        // This should succeed because INSERT_ONLY mode allows any non-equi conditions
        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, d1, e1, a2, e2 FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2 AND e1 > e2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains(
                        "DeltaJoin(joinType=[InnerJoin], where=[((c1 = c2) AND (d1 = d2) AND (e1 > e2))]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        // Rows where e1 > e2:
        // Row 1: e1=10000 > e2=8000 ✓
        // Row 2: e1=20000 > e2=15000 ✓
        // Row 3: e1=5000 > e2=3000 ✓
        List<String> expected =
                Arrays.asList(
                        "+I[1, 100, 1, 10000, 1, 8000]",
                        "-U[1, 100, 1, 10000, 1, 8000]",
                        "+U[1, 100, 1, 10000, 1, 8000]",
                        "+I[2, 200, 2, 20000, 2, 15000]",
                        "-U[2, 200, 2, 20000, 2, 15000]",
                        "+U[2, 200, 2, 20000, 2, 15000]",
                        "+I[3, 300, 3, 5000, 3, 3000]",
                        "-U[3, 300, 3, 5000, 3, 3000]",
                        "+U[3, 300, 3, 5000, 3, 3000]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinWithLookupCache() throws Exception {
        String leftTableName = tableNames.tableName("left_table_cache");
        createSource(
                leftTableName,
                "a1 int, c1 bigint, d1 int",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        List<InternalRow> rows1 = Collections.singletonList(row(1, 100L, 1));
        writeRows(conn, TablePath.of(DEFAULT_DB, leftTableName), rows1, false);

        String rightTableName = tableNames.tableName("right_table_cache");
        createSource(
                rightTableName,
                "a2 int, c2 bigint, d2 int",
                "c2",
                "c2",
                null,
                ImmutableMap.of(
                        "table.delete.behavior",
                        "IGNORE",
                        "lookup.cache",
                        "partial",
                        "lookup.partial-cache.max-rows",
                        "100"));
        List<InternalRow> rows2 = Collections.singletonList(row(1, 100L, 1));
        writeRows(conn, TablePath.of(DEFAULT_DB, rightTableName), rows2, false);

        String sinkTableName = tableNames.tableName("sink_table_cache");
        createSink(sinkTableName, "a1 int, c1 bigint, d1 int, a2 int", "c1, d1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, d1, a2 FROM %s AS T1 INNER JOIN %s AS T2 ON T1.c1 = T2.c2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[(c1 = c2)]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected =
                Arrays.asList("+I[1, 100, 1, 1]", "-U[1, 100, 1, 1]", "+U[1, 100, 1, 1]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinWithPartitionedTable() throws Exception {
        String leftTableName = tableNames.tableName("left_table_partitioned");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, pt1 varchar",
                "c1, d1, pt1",
                "c1",
                "pt1",
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        Iterator<String> leftPartitionIterator =
                waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), leftTablePath)
                        .values()
                        .iterator();
        // pick two partition to insert data
        String leftPartition1 = leftPartitionIterator.next();
        String leftPartition2 = leftPartitionIterator.next();
        List<InternalRow> rows1 =
                Arrays.asList(
                        row(1, "v1", 100L, 1000, leftPartition1),
                        row(2, "v2", 200L, 2000, leftPartition1),
                        row(3, "v3", 100L, 3000, leftPartition2),
                        row(4, "v4", 400L, 4000, leftPartition2));
        writeRows(conn, leftTablePath, rows1, false);

        String rightTableName = tableNames.tableName("right_table_partitioned");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, pt2 varchar",
                "c2, pt2",
                "c2",
                "pt2",
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        Iterator<String> rightPartitionIterator =
                waitUntilPartitions(FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(), rightTablePath)
                        .values()
                        .iterator();
        // pick two partition to insert data
        String rightPartition1 = rightPartitionIterator.next();
        String rightPartition2 = rightPartitionIterator.next();
        List<InternalRow> rows2 =
                Arrays.asList(
                        row(1, "v1", 100L, 1000, rightPartition1),
                        row(4, "v4", 400L, 3000, rightPartition2));
        writeRows(conn, rightTablePath, rows2, false);

        String sinkTableName = tableNames.tableName("sink_table");
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, pt1 varchar, b2 varchar",
                "c1, d1, pt1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, b1, c1, d1, pt1, b2 FROM %s AS T1 INNER JOIN %s AS T2 "
                                + "ON T1.c1 = T2.c2 AND T1.pt1 = T2.pt2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains("DeltaJoin(joinType=[InnerJoin], where=[((c1 = c2) AND (pt1 = pt2))]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        List<String> expected =
                Arrays.asList(
                        String.format("+I[1, v1, 100, 1000, %s, v1]", leftPartition1),
                        String.format("-U[1, v1, 100, 1000, %s, v1]", leftPartition1),
                        String.format("+U[1, v1, 100, 1000, %s, v1]", leftPartition1),
                        String.format("+I[4, v4, 400, 4000, %s, v4]", leftPartition2),
                        String.format("-U[4, v4, 400, 4000, %s, v4]", leftPartition2),
                        String.format("+U[4, v4, 400, 4000, %s, v4]", leftPartition2));
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinFailsWhenSourceHasDelete() {
        String leftTableName = tableNames.tableName("left_table_delete_force");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                null);

        String rightTableName = tableNames.tableName("right_table_delete_force");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                null);

        String sinkTableName = tableNames.tableName("sink_table_delete_force");
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint, a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c1, d1, c2, d2");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(sql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    @Test
    void testDeltaJoinWithJoinKeyExceedsPrimaryKey() {
        disableSinkRequireOnConflict();
        String leftTableName = tableNames.tableName("left_table_exceed_pk");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String rightTableName = tableNames.tableName("right_table_exceed_pk");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String sinkTableName = tableNames.tableName("sink_table_exceed_pk");
        createSink(
                sinkTableName, "a1 int, c1 bigint, d1 int, e1 bigint, a2 int, e2 bigint", "c1, d1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, d1, e1, a2, e2 FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2 AND e1 = e2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(sql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    @Test
    void testDeltaJoinWithAppendOnlySourceAndJoinKeyExceedsPrimaryKey() throws Exception {
        String leftTableName = tableNames.tableName("left_table_exceed_pk");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.merge-engine", "first_row"));

        List<InternalRow> rows1 =
                Arrays.asList(row(1, "v1", 100L, 1, 10000L), row(2, "v2", 200L, 2, 20000L));
        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, rows1, false);

        String rightTableName = tableNames.tableName("right_table_exceed_pk");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.merge-engine", "first_row"));

        List<InternalRow> rows2 =
                Arrays.asList(row(1, "v1", 100L, 1, 10000L), row(2, "v3", 200L, 2, 99999L));
        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, rows2, false);

        String sinkTableName = tableNames.tableName("sink_table_exceed_pk");
        createSink(
                sinkTableName, "a1 int, c1 bigint, d1 int, e1 bigint, a2 int, e2 bigint", "c1, d1");

        // Join on PK (c1, d1) + additional non-PK field (e1)
        // This should succeed because join keys {c1, d1, e1} contain complete PK {c1, d1}
        // The e1 = e2 condition is applied as a post-lookup equi-condition filter
        String sql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, d1, e1, a2, e2 FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2 AND e1 = e2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql))
                .contains(
                        "DeltaJoin(joinType=[InnerJoin], where=[((c1 = c2) AND (d1 = d2) AND (e1 = e2))]");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        // Only first row should match (e1 = e2 = 10000)
        // Second row filtered out (e1 = 20000 AND != e2 = 99999)
        List<String> expected =
                Arrays.asList(
                        "+I[1, 100, 1, 10000, 1, 10000]",
                        "-U[1, 100, 1, 10000, 1, 10000]",
                        "+U[1, 100, 1, 10000, 1, 10000]");
        assertResultsIgnoreOrder(collected, expected, true);
    }

    @Test
    void testDeltaJoinFailsWhenJoinKeyNotContainIndex() {
        disableSinkRequireOnConflict();
        String leftTableName = tableNames.tableName("left_table_no_idx_force");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String rightTableName = tableNames.tableName("right_table_no_idx_force");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String sinkTableName = tableNames.tableName("sink_table_no_idx_force");
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint, a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "a1, a2");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON a1 = a2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(sql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    @Test
    void testDeltaJoinFailsWithOuterJoin() {
        disableSinkRequireOnConflict();
        String leftTableName = tableNames.tableName("left_table_outer_fail");
        createSource(
                leftTableName,
                "a1 int, c1 bigint, d1 int",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String rightTableName = tableNames.tableName("right_table_outer_fail");
        createSource(
                rightTableName,
                "a2 int, c2 bigint, d2 int",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String sinkTableName = tableNames.tableName("sink_table_outer_fail");
        createSink(sinkTableName, "a1 int, c1 bigint, a2 int", "c1");

        // Test LEFT JOIN
        String leftJoinSql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, a2 FROM %s LEFT JOIN %s ON c1 = c2 AND d1 = d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(leftJoinSql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");

        // Test RIGHT JOIN
        String rightJoinSql =
                String.format(
                        "INSERT INTO %s SELECT a1, c2, a2 FROM %s RIGHT JOIN %s ON c1 = c2 AND d1 = d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(rightJoinSql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");

        // Test FULL OUTER JOIN
        String fullOuterJoinSql =
                String.format(
                        "INSERT INTO %s SELECT a1, c1, a2 FROM %s FULL OUTER JOIN %s ON c1 = c2 AND d1 = d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(fullOuterJoinSql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    @Test
    void testDeltaJoinFailsWithSinkMaterializer() {
        disableSinkRequireOnConflict();
        // With CDC sources, when sink PK doesn't match upstream update key,
        // Flink would insert SinkUpsertMaterializer which prevents delta join
        String leftTableName = tableNames.tableName("left_table_materializer");
        createSource(
                leftTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        String rightTableName = tableNames.tableName("right_table_materializer");
        createSource(
                rightTableName,
                "a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));

        // Sink PK (a1, a2) doesn't match upstream update key (c1, d1, c2, d2)
        // TODO: this depends on Fluss supports MVCC/point-in-time lookup to support change upsert
        //  keys
        String sinkTableName = tableNames.tableName("sink_table_materializer");
        createSink(
                sinkTableName,
                "a1 int, b1 varchar, c1 bigint, d1 int, e1 bigint, a2 int, b2 varchar, c2 bigint, d2 int, e2 bigint",
                "a1, a2");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT * FROM %s INNER JOIN %s ON c1 = c2 AND d1 = d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThatThrownBy(() -> tEnv.explainSql(sql))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("doesn't support to do delta join optimization");
    }

    @Test
    void testCascadedDeltaJoinWithSecondaryIndex() throws Exception {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        // Cascaded Delta Join in Flink 2.3 propagates DuplicateChanges.ALLOW only for
        // ONLY_UPDATE_AFTER joins (table.delete.behavior=IGNORE). Using non-prefix PK columns
        // (orders.user_id, users.region_id) ensures reverse lookups must use SYNC secondary
        // indexes.
        Schema orderSchema =
                Schema.newBuilder()
                        .column("order_id", DataTypes.INT())
                        .column("user_id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .primaryKey("order_id", "user_id", "pt")
                        .index(
                                "by_user",
                                IndexType.SECONDARY,
                                Collections.singletonList("user_id"),
                                IndexVisibility.SYNC,
                                2)
                        .build();
        String orders = tableNames.tableName("orders");
        TablePath ordersPath = TablePath.of(DEFAULT_DB, orders);
        createTableWithIndexes(
                ordersPath,
                TableDescriptor.builder()
                        .schema(orderSchema)
                        .partitionedBy("pt")
                        .distributedBy(3, "order_id")
                        .customProperty("scan.partition.discovery.interval", "1s")
                        .property("table.delete.behavior", "IGNORE")
                        .build());
        Schema userSchema =
                Schema.newBuilder()
                        .column("user_id", DataTypes.INT())
                        .column("region_id", DataTypes.INT())
                        .column("tier", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .primaryKey("user_id", "region_id", "pt")
                        .index(
                                "by_user",
                                IndexType.SECONDARY,
                                Collections.singletonList("user_id"),
                                IndexVisibility.SYNC,
                                2)
                        .index(
                                "by_region",
                                IndexType.SECONDARY,
                                Collections.singletonList("region_id"),
                                IndexVisibility.SYNC,
                                2)
                        .build();
        String users = tableNames.tableName("users");
        TablePath usersPath = TablePath.of(DEFAULT_DB, users);
        createTableWithIndexes(
                usersPath,
                TableDescriptor.builder()
                        .schema(userSchema)
                        .partitionedBy("pt")
                        .distributedBy(3, "user_id")
                        .customProperty("scan.partition.discovery.interval", "1s")
                        .property("table.delete.behavior", "IGNORE")
                        .build());
        String regions = tableNames.tableName("regions");
        createSource(
                regions,
                "region_id int, region_code int",
                "region_id",
                "region_id",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE", "bucket.num", "2"));
        String sink = tableNames.tableName("sink");
        tEnv.executeSql(
                "CREATE TABLE "
                        + sink
                        + " (order_id INT, o_user_id INT, u_user_id INT, u_region_id INT, r_region_id INT, "
                        + "amount INT, tier INT, region_code INT, o_pt STRING, u_pt STRING, "
                        + "PRIMARY KEY (order_id, o_user_id, o_pt, u_user_id, u_region_id, u_pt, r_region_id) NOT ENFORCED) "
                        + "WITH ('connector' = 'fluss', 'bucket.num' = '3')");
        String sql =
                String.format(
                        "INSERT INTO %s SELECT o.order_id, o.user_id, u.user_id, u.region_id, r.region_id, o.amount, u.tier, r.region_code, o.pt, u.pt "
                                + "FROM %s o INNER JOIN %s u ON o.user_id = u.user_id "
                                + "INNER JOIN %s r ON u.region_id = r.region_id",
                        sink, orders, users, regions);
        assertThat(tEnv.explainSql(sql)).contains("DeltaJoin", "round=[1]", "round=[2]");

        TablePath regionsPath = TablePath.of(DEFAULT_DB, regions);
        TablePath sinkPath = TablePath.of(DEFAULT_DB, sink);
        for (String pt : Arrays.asList("p1", "p2")) {
            createPartitionAndWait(ordersPath, "pt", pt);
            createPartitionAndWait(usersPath, "pt", pt);
        }
        writeRows(
                conn,
                ordersPath,
                Arrays.asList(row(1, 10, 100, "p1"), row(2, 20, 200, "p2")),
                false);
        writeRows(
                conn,
                usersPath,
                Arrays.asList(row(10, 1000, 1, "p1"), row(20, 2000, 2, "p2")),
                false);
        writeRows(conn, regionsPath, Arrays.asList(row(1000, 99), row(2000, 77)), false);

        JobClient job = tEnv.executeSql(sql).getJobClient().get();
        try {
            Row first = Row.of(1, 10, 10, 1000, 1000, 100, 1, 99, "p1", "p1");
            Row second = Row.of(2, 20, 20, 2000, 2000, 200, 2, 77, "p2", "p2");
            awaitIntRows(sinkPath, first, second);

            createPartitionAndWait(ordersPath, "pt", "p3");
            writeRows(conn, ordersPath, Collections.singletonList(row(3, 10, 300, "p3")), false);
            awaitIntRows(
                    sinkPath, first, second, Row.of(3, 10, 10, 1000, 1000, 300, 1, 99, "p3", "p1"));

            writeRows(conn, usersPath, Collections.singletonList(row(10, 1000, 5, "p1")), false);
            awaitIntRows(
                    sinkPath,
                    Row.of(1, 10, 10, 1000, 1000, 100, 5, 99, "p1", "p1"),
                    Row.of(3, 10, 10, 1000, 1000, 300, 5, 99, "p3", "p1"),
                    second);

            writeRows(conn, regionsPath, Arrays.asList(row(1000, 88), row(2000, 66)), false);
            awaitIntRows(
                    sinkPath,
                    Row.of(1, 10, 10, 1000, 1000, 100, 5, 88, "p1", "p1"),
                    Row.of(3, 10, 10, 1000, 1000, 300, 5, 88, "p3", "p1"),
                    Row.of(2, 20, 20, 2000, 2000, 200, 2, 66, "p2", "p2"));
        } finally {
            cancelAndWait(job);
        }
    }

    @Test
    void testCascadedDeltaJoin() {
        String table1 = tableNames.tableName("cascade_t1");
        String table2 = tableNames.tableName("cascade_t2");
        String table3 = tableNames.tableName("cascade_t3");
        String sinkTableName = tableNames.tableName("cascade_sink");

        createSource(
                table1,
                "a1 int, c1 bigint, d1 int",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSource(
                table2,
                "a2 int, c2 bigint, d2 int",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSource(
                table3,
                "a3 int, c3 bigint, d3 int",
                "c3, d3",
                "c3",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSink(sinkTableName, "c1 bigint, d1 int, a1 int, a2 int, a3 int", "c1, d1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT t1.c1, t1.d1, t1.a1, t2.a2, t3.a3 FROM %s t1"
                                + " INNER JOIN %s t2 ON t1.c1 = t2.c2 AND t1.d1 = t2.d2"
                                + " INNER JOIN %s t3 ON t1.c1 = t3.c3 AND t1.d1 = t3.d3",
                        sinkTableName, table1, table2, table3);

        // the outer delta join looks up through a multi-round chain over the inner one
        assertThat(tEnv.explainSql(sql)).contains("round=[1]", "round=[2]");
    }

    @Test
    void testDeltaJoinWithNonDeterministicFunctionBeforeSink() {
        String leftTableName = tableNames.tableName("left_table_nondeterministic");
        String rightTableName = tableNames.tableName("right_table_nondeterministic");
        String sinkTableName = tableNames.tableName("sink_table_nondeterministic");

        createSource(
                leftTableName,
                "a1 int, c1 bigint, d1 int",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSource(
                rightTableName,
                "a2 int, c2 bigint, d2 int",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSink(sinkTableName, "c1 bigint, d1 int, rand_val double", "c1, d1");

        String sql =
                String.format(
                        "INSERT INTO %s SELECT l.c1, l.d1, RAND() FROM %s l INNER JOIN %s r"
                                + " ON l.c1 = r.c2 AND l.d1 = r.d2",
                        sinkTableName, leftTableName, rightTableName);

        assertThat(tEnv.explainSql(sql)).contains("DeltaJoin(joinType=[InnerJoin]");
    }

    @Test
    void testLookupJoinAfterDeltaJoin() throws Exception {
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_DELTA_JOIN_CACHE_ENABLED, false);
        String leftTableName = tableNames.tableName("left_table_lookup_after_delta");
        String rightTableName = tableNames.tableName("right_table_lookup_after_delta");
        String dimTableName = tableNames.tableName("dim_table_lookup_after_delta");
        String sinkTableName = tableNames.tableName("sink_table_lookup_after_delta");

        createSource(
                leftTableName,
                "a1 int, c1 bigint, d1 int, ptime AS PROCTIME()",
                "c1, d1",
                "c1",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSource(
                rightTableName,
                "a2 int, c2 bigint, d2 int",
                "c2, d2",
                "c2",
                null,
                ImmutableMap.of("table.delete.behavior", "IGNORE"));
        createSink(dimTableName, "id bigint, name varchar", "id");
        createSink(
                sinkTableName,
                "c1 bigint, d1 int, c2 bigint, d2 int, a2 int, name varchar",
                "c1, d1, c2, d2");

        TablePath leftTablePath = TablePath.of(DEFAULT_DB, leftTableName);
        writeRows(conn, leftTablePath, Arrays.asList(row(1, 100L, 1), row(2, 200L, 2)), false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(leftTablePath);

        TablePath rightTablePath = TablePath.of(DEFAULT_DB, rightTableName);
        writeRows(conn, rightTablePath, Arrays.asList(row(10, 100L, 1), row(20, 200L, 2)), false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(rightTablePath);

        TablePath dimTablePath = TablePath.of(DEFAULT_DB, dimTableName);
        writeRows(
                conn, dimTablePath, Arrays.asList(row(100L, "dim100"), row(200L, "dim200")), false);

        // prefix join, so the sink is keyed by both sides' primary keys
        String sql =
                String.format(
                        "INSERT INTO %s SELECT l.c1, l.d1, r.c2, r.d2, r.a2, dim.name FROM %s l"
                                + " INNER JOIN %s r ON l.c1 = r.c2"
                                + " JOIN %s FOR SYSTEM_TIME AS OF l.ptime AS dim ON dim.id = l.c1",
                        sinkTableName, leftTableName, rightTableName, dimTableName);

        String plan = tEnv.explainSql(sql);
        assertThat(plan).contains("DeltaJoin(joinType=[InnerJoin]", "LookupJoin(");

        tEnv.executeSql(sql);

        CloseableIterator<Row> collected =
                tEnv.executeSql(String.format("select * from %s", sinkTableName)).collect();
        assertResultsIgnoreOrder(
                collected,
                Arrays.asList(
                        "+I[100, 1, 100, 1, 10, dim100]",
                        "-U[100, 1, 100, 1, 10, dim100]",
                        "+U[100, 1, 100, 1, 10, dim100]",
                        "+I[200, 2, 200, 2, 20, dim200]",
                        "-U[200, 2, 200, 2, 20, dim200]",
                        "+U[200, 2, 200, 2, 20, dim200]"),
                true);
    }
}
