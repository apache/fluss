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

package org.apache.fluss.lake.paimon.lookup;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.paimon.testutils.FlinkPaimonTieringTestBase;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.paimon.utils.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsUntilEndWithTimeout;
import static org.apache.fluss.flink.source.testutils.FlinkRowAssertionsUtils.collectRowsWithTimeout;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end IT case for historical partition writes, tiering, recovery, and lookup. */
class HistoricalPartitionITCase extends FlinkPaimonTieringTestBase {

    private static final String EXPIRED_PARTITION_NAME = "20240101";
    private static final String SECOND_EXPIRED_PARTITION_NAME = "20240102";
    private static final int INITIAL_PARTITION_RETENTION = 100000;
    private static final int EXPIRED_PARTITION_RETENTION = 1;

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setClusterConf(initConfig())
                    .setNumOfTabletServers(3)
                    .build();

    @BeforeAll
    protected static void beforeAll() {
        FlinkPaimonTieringTestBase.beforeAll(FLUSS_CLUSTER_EXTENSION.getClientConfig());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWriteAndTierHistoricalKvToPaimon(boolean withBranch) throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "historical_write_tiering_" + withBranch);
        Schema schema = partitionedPkSchema(true);
        TableDescriptor.Builder descriptor =
                TableDescriptor.builder(
                        partitionedDescriptor(schema, true, EXPIRED_PARTITION_RETENTION));
        if (withBranch) {
            descriptor.property(ConfigOptions.TABLE_DATALAKE_BRANCH, "rt");
        }
        long tableId = createTable(tablePath, descriptor.build());
        TablePath lakeTablePath =
                withBranch
                        ? TablePath.of(
                                tablePath.getDatabaseName(),
                                tablePath.getTableName() + "$branch_rt")
                        : tablePath;

        try {
            long historicalPartitionId = waitUntilHistoricalPartitionReady(tablePath, tableId);

            InternalRow tieredRow = dataRow(true, 1, "unused", "Alice");
            assertThat(admin.listPartitionInfos(tablePath).get())
                    .noneMatch(p -> EXPIRED_PARTITION_NAME.equals(p.getPartitionName()));
            writeRows(tablePath, Collections.singletonList(tieredRow), false);
            // Historical writes must not recreate the expired original partition.
            assertThat(admin.listPartitionInfos(tablePath).get())
                    .noneMatch(p -> EXPIRED_PARTITION_NAME.equals(p.getPartitionName()));

            TableBucket historicalBucket = new TableBucket(tableId, historicalPartitionId, 0);
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isEqualTo(1);
            tierAndVerifyPaimonRows(
                    lakeTablePath, historicalBucket, 1L, "1|" + EXPIRED_PARTITION_NAME + "|Alice");

            // Leave an untiered update after the Paimon snapshot. Restart recovery must apply this
            // changelog over the tiered row.
            InternalRow updatedRow = dataRow(true, 1, "unused", "Alice-updated");
            writeRows(tablePath, Collections.singletonList(updatedRow), false);
            // FULL changelog emits UPDATE_BEFORE and UPDATE_AFTER for the update.
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isEqualTo(3);
            assertThat(getLeaderReplica(historicalBucket).getLakeLogEndOffset()).isEqualTo(1);

            restartLeaderAndVerifyLookup(tablePath, historicalBucket, schema, updatedRow);

            // Verify that the recovered local state can resolve the previous value for another
            // update, and that a newly started tiering job can synchronize the resulting changelog.
            InternalRow postRecoveryRow = dataRow(true, 1, "unused", "Alice-after-recovery");
            writeRows(tablePath, Collections.singletonList(postRecoveryRow), false);
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isEqualTo(5);
            assertThat(getLeaderReplica(historicalBucket).getLakeLogEndOffset()).isEqualTo(1);
            tierAndVerifyPaimonRows(
                    lakeTablePath,
                    historicalBucket,
                    5L,
                    "1|" + EXPIRED_PARTITION_NAME + "|Alice-after-recovery");
            if (withBranch) {
                assertThat(readPaimonRows(tablePath)).isEmpty();
            }
        } finally {
            dropTable(tablePath);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWriteAndTierHistoricalLogToPaimon(boolean withBranch) throws Exception {
        TablePath tablePath =
                TablePath.of(DEFAULT_DB, "historical_log_write_tiering_" + withBranch);
        TableDescriptor.Builder descriptor =
                TableDescriptor.builder(
                        partitionedDescriptor(
                                partitionedLogSchema(), true, EXPIRED_PARTITION_RETENTION));
        if (withBranch) {
            descriptor.property(ConfigOptions.TABLE_DATALAKE_BRANCH, "rt");
        }
        long tableId = createTable(tablePath, descriptor.build());
        TablePath lakeTablePath =
                withBranch
                        ? TablePath.of(
                                tablePath.getDatabaseName(),
                                tablePath.getTableName() + "$branch_rt")
                        : tablePath;

        try {
            long historicalPartitionId = waitUntilHistoricalPartitionReady(tablePath, tableId);
            List<InternalRow> rows =
                    Arrays.asList(
                            row(1, EXPIRED_PARTITION_NAME, "Alice"),
                            row(2, EXPIRED_PARTITION_NAME, "Bob"));

            writeRows(tablePath, rows, true);
            // Historical writes must not recreate the expired original partition.
            assertThat(admin.listPartitionInfos(tablePath).get())
                    .noneMatch(p -> EXPIRED_PARTITION_NAME.equals(p.getPartitionName()));

            TableBucket historicalBucket = new TableBucket(tableId, historicalPartitionId, 0);
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isEqualTo(2);
            tierAndVerifyPaimonRows(
                    lakeTablePath,
                    historicalBucket,
                    2L,
                    "1|" + EXPIRED_PARTITION_NAME + "|Alice",
                    "2|" + EXPIRED_PARTITION_NAME + "|Bob");
            if (withBranch) {
                assertThat(readPaimonRows(tablePath)).isEmpty();
            }
        } finally {
            dropTable(tablePath);
        }
    }

    @ParameterizedTest
    @CsvSource({"full, true", "earliest, true", "full, false", "earliest, false"})
    void testFlinkConsumesHistoricalChangelog(String startupMode, boolean primaryKey)
            throws Exception {
        TablePath tablePath =
                TablePath.of(DEFAULT_DB, "historical_flink_" + startupMode + "_" + primaryKey);
        long tableId =
                createTable(
                        tablePath,
                        partitionedDescriptor(
                                primaryKey ? partitionedPkSchema(true) : partitionedLogSchema(),
                                true,
                                EXPIRED_PARTITION_RETENTION));
        try {
            long historicalPartitionId = waitUntilHistoricalPartitionReady(tablePath, tableId);
            writeRows(
                    tablePath,
                    Arrays.asList(
                            row(1, EXPIRED_PARTITION_NAME, "Alice"),
                            row(1, SECOND_EXPIRED_PARTITION_NAME, "Filtered")),
                    !primaryKey);
            tierAndVerifyPaimonRows(
                    tablePath,
                    new TableBucket(tableId, historicalPartitionId, 0),
                    2L,
                    "1|" + EXPIRED_PARTITION_NAME + "|Alice",
                    "1|" + SECOND_EXPIRED_PARTITION_NAME + "|Filtered");

            List<PartitionInfo> activePartitions = admin.listPartitionInfos(tablePath).get();
            assertThat(activePartitions)
                    .noneMatch(p -> HISTORICAL_PARTITION_VALUE.equals(p.getPartitionName()));
            String activePartition = activePartitions.get(0).getPartitionName();
            // Leave changes after the lake snapshot to exercise the full-mode handoff.
            writeRows(
                    tablePath,
                    Arrays.asList(
                            row(1, EXPIRED_PARTITION_NAME, "Alice-updated"),
                            row(1, activePartition, "Active")),
                    !primaryKey);

            StreamExecutionEnvironment readEnv =
                    StreamExecutionEnvironment.getExecutionEnvironment();
            readEnv.setParallelism(2);
            StreamTableEnvironment tableEnv = StreamTableEnvironment.create(readEnv);
            tableEnv.executeSql(
                    String.format(
                            "CREATE CATALOG %s WITH ('type' = 'fluss', 'bootstrap.servers' = '%s')",
                            CATALOG_NAME,
                            String.join(",", clientConf.get(ConfigOptions.BOOTSTRAP_SERVERS))));
            tableEnv.useCatalog(CATALOG_NAME);
            tableEnv.useDatabase(DEFAULT_DB);
            // Select business dates while projecting dt out. The internal historical partition
            // name does not match this predicate, but its log must still supply the selected rows.
            try (org.apache.flink.util.CloseableIterator<Row> results =
                    tableEnv.executeSql(
                                    String.format(
                                            "SELECT id, name FROM %s /*+ OPTIONS('scan.startup.mode' = '%s') */ "
                                                    + "WHERE (dt = '%s' OR dt = '%s') AND id = 1",
                                            tablePath.getTableName(),
                                            startupMode,
                                            EXPIRED_PARTITION_NAME,
                                            activePartition))
                            .collect()) {
                List<String> initial = collectRowsWithTimeout(results, primaryKey ? 4 : 3, false);
                if (primaryKey) {
                    assertThat(initial)
                            .containsExactlyInAnyOrder(
                                    "+I[1, Alice]",
                                    "-U[1, Alice]",
                                    "+U[1, Alice-updated]",
                                    "+I[1, Active]");
                    assertThat(initial)
                            .filteredOn(value -> !value.contains("Active"))
                            .containsExactly(
                                    "+I[1, Alice]", "-U[1, Alice]", "+U[1, Alice-updated]");

                    try (Table table = conn.getTable(tablePath)) {
                        UpsertWriter writer = table.newUpsert().createWriter();
                        writer.upsert(row(1, EXPIRED_PARTITION_NAME, "Alice-latest")).get();
                        writer.delete(row(1, EXPIRED_PARTITION_NAME, "Alice-latest")).get();
                        writer.upsert(row(1, SECOND_EXPIRED_PARTITION_NAME, "Still-filtered"))
                                .get();
                        writer.upsert(row(1, activePartition, "Active-updated")).get();
                    }
                    List<String> changes = collectRowsWithTimeout(results, 5, false);
                    assertThat(changes)
                            .containsExactlyInAnyOrder(
                                    "-U[1, Alice-updated]",
                                    "+U[1, Alice-latest]",
                                    "-D[1, Alice-latest]",
                                    "-U[1, Active]",
                                    "+U[1, Active-updated]");
                    assertThat(changes)
                            .filteredOn(value -> !value.contains("Active"))
                            .containsExactly(
                                    "-U[1, Alice-updated]",
                                    "+U[1, Alice-latest]",
                                    "-D[1, Alice-latest]");
                } else {
                    // Full startup reads lake and log splits independently for append-only rows.
                    assertThat(initial)
                            .containsExactlyInAnyOrder(
                                    "+I[1, Alice]", "+I[1, Alice-updated]", "+I[1, Active]");
                    writeRows(
                            tablePath,
                            Arrays.asList(
                                    row(1, EXPIRED_PARTITION_NAME, "Alice-latest"),
                                    row(1, SECOND_EXPIRED_PARTITION_NAME, "Still-filtered"),
                                    row(1, activePartition, "Active-latest")),
                            true);
                    assertThat(collectRowsWithTimeout(results, 2, false))
                            .containsExactlyInAnyOrder(
                                    "+I[1, Alice-latest]", "+I[1, Active-latest]");
                }
            }
            assertQueryResults(
                    tableEnv,
                    String.format(
                            "SELECT id, name FROM `%s$stream` "
                                    + "/*+ OPTIONS('scan.startup.mode' = 'earliest', "
                                    + "'scan.bounded.mode' = 'latest-offset') */",
                            tablePath.getTableName()),
                    primaryKey
                            ? new String[] {
                                "+I[1, Active]", "-U[1, Active]", "+U[1, Active-updated]"
                            }
                            : new String[] {"+I[1, Active]", "+I[1, Active-latest]"});
        } finally {
            dropTable(tablePath);
        }
    }

    @ParameterizedTest(name = "defaultBucketKey={0}")
    @ValueSource(booleans = {true, false})
    void testLookupExpiredPartitionFromPaimon(boolean defaultBucketKey) throws Exception {
        TablePath tablePath =
                TablePath.of(
                        DEFAULT_DB,
                        defaultBucketKey
                                ? "historical_lookup_default_bucket"
                                : "historical_lookup_bucket_subset");
        Schema oldSchema = partitionedPkSchema(defaultBucketKey);
        long tableId = createTable(tablePath, partitionedDescriptor(oldSchema, false));

        // Enable historical lookup through ALTER TABLE to cover dynamic creation of the
        // coordinator-owned historical system partition.
        admin.alterTable(
                        tablePath,
                        Collections.singletonList(
                                TableChange.set(
                                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED
                                                .key(),
                                        "true")),
                        false)
                .get();
        // The ALTER RPC must not complete until the required system partition is persisted.
        Optional<PartitionRegistration> historicalPartition =
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getPartition(tablePath, HISTORICAL_PARTITION_VALUE);
        assertThat(historicalPartition).isPresent();
        long historicalPartitionId = historicalPartition.get().getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, historicalPartitionId);

        // Keep the initial retention wide enough so this old partition can be created and written
        // through the normal Fluss path before it is treated as historical.
        PartitionSpec expiredPartitionSpec = partitionSpec(EXPIRED_PARTITION_NAME);
        admin.createPartition(tablePath, expiredPartitionSpec, false).get();
        long partitionId = getPartitionId(tablePath, EXPIRED_PARTITION_NAME);
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);

        PartitionSpec secondExpiredPartitionSpec = partitionSpec(SECOND_EXPIRED_PARTITION_NAME);
        admin.createPartition(tablePath, secondExpiredPartitionSpec, false).get();
        long secondPartitionId = getPartitionId(tablePath, SECOND_EXPIRED_PARTITION_NAME);
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, secondPartitionId);

        InternalRow expectedOldRow = dataRow(defaultBucketKey, 1, "sub-1", "Alice");
        InternalRow expectedSecondPartitionRow =
                dataRow(defaultBucketKey, 3, "sub-3", "Carol", SECOND_EXPIRED_PARTITION_NAME);
        writeRows(tablePath, Arrays.asList(expectedOldRow, expectedSecondPartitionRow), false);

        TableBucket tableBucket = new TableBucket(tableId, partitionId, 0);
        TableBucket secondTableBucket = new TableBucket(tableId, secondPartitionId, 0);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(
                Arrays.asList(tableBucket, secondTableBucket));

        JobClient jobClient = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(tableBucket, 1);
            assertReplicaStatus(secondTableBucket, 1);
        } finally {
            jobClient.cancel().get();
        }

        admin.alterTable(
                        tablePath,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "extra",
                                        DataTypes.STRING(),
                                        "extra column",
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        Schema evolvedSchema = evolvedPartitionedPkSchema(defaultBucketKey);

        InternalRow expectedNewRow =
                evolvedDataRow(defaultBucketKey, 2, "sub-2", "Bob", "new-value");
        writeRows(tablePath, Collections.singletonList(expectedNewRow), false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(Collections.singleton(tableBucket));

        jobClient = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(tableBucket, 2);
        } finally {
            jobClient.cancel().get();
        }

        // Cache the normal partition route before retention cleanup. The table-level historical
        // partition option is captured when the lookuper is created and enables fallback after the
        // original partitions are deleted.
        try (Connection lookupConn = ConnectionFactory.createConnection(clientConf);
                Table table = lookupConn.getTable(tablePath)) {
            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow lookupRow =
                    lookuper.lookup(lookupKey(defaultBucketKey, 2, "sub-2"))
                            .get()
                            .getSingletonRow();
            assertThatRow(lookupRow)
                    .withSchema(evolvedSchema.getRowType())
                    .isEqualTo(expectedNewRow);

            admin.alterTable(
                            tablePath,
                            Collections.singletonList(
                                    TableChange.set(
                                            ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key(),
                                            String.valueOf(EXPIRED_PARTITION_RETENTION))),
                            false)
                    .get();

            // Lowering retention triggers immediate auto-partition cleanup. Wait until both expired
            // partitions are removed before verifying historical lookup fallback.
            waitUntilPartitionDropped(tablePath, EXPIRED_PARTITION_NAME);
            waitUntilPartitionDropped(tablePath, SECOND_EXPIRED_PARTITION_NAME);

            // Submit both lookups before waiting so different original partitions that map to the
            // same historical TableBucket can be batched into one RPC and matched from its
            // original_partition_name responses.
            CompletableFuture<LookupResult> firstPartitionLookup =
                    lookuper.lookup(lookupKey(defaultBucketKey, 1, "sub-1"));
            CompletableFuture<LookupResult> secondPartitionLookup =
                    lookuper.lookup(
                            lookupKey(defaultBucketKey, 3, "sub-3", SECOND_EXPIRED_PARTITION_NAME));

            lookupRow = firstPartitionLookup.get().getSingletonRow();
            assertThatRow(lookupRow)
                    .withSchema(evolvedSchema.getRowType())
                    .isEqualTo(evolvedDataRow(defaultBucketKey, 1, "sub-1", "Alice", null));

            lookupRow = secondPartitionLookup.get().getSingletonRow();
            assertThatRow(lookupRow)
                    .withSchema(evolvedSchema.getRowType())
                    .isEqualTo(
                            evolvedDataRow(
                                    defaultBucketKey,
                                    3,
                                    "sub-3",
                                    "Carol",
                                    null,
                                    SECOND_EXPIRED_PARTITION_NAME));

            lookupRow =
                    lookuper.lookup(lookupKey(defaultBucketKey, 2, "sub-2"))
                            .get()
                            .getSingletonRow();
            assertThatRow(lookupRow)
                    .withSchema(evolvedSchema.getRowType())
                    .isEqualTo(expectedNewRow);
        }
        assertStreamReadsExcludeExpiredPartitions(tablePath, tableId, defaultBucketKey);
        dropTable(tablePath);
    }

    @Override
    protected FlussClusterExtension getFlussClusterExtension() {
        return FLUSS_CLUSTER_EXTENSION;
    }

    private void assertStreamReadsExcludeExpiredPartitions(
            TablePath tablePath, long tableId, boolean defaultBucketKey) throws Exception {
        // Keep an untiered row in a regular partition to distinguish Fluss-only reads from an
        // incorrectly empty result. Pick the newest partition to avoid the retention boundary.
        PartitionInfo activePartition =
                admin.listPartitionInfos(tablePath).get().stream()
                        .max(Comparator.comparing(PartitionInfo::getPartitionName))
                        .orElseThrow(() -> new AssertionError("No active Fluss partition"));
        writeRows(
                tablePath,
                Collections.singletonList(
                        evolvedDataRow(
                                defaultBucketKey,
                                4,
                                "sub-4",
                                "Dave",
                                null,
                                activePartition.getPartitionName())),
                false);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(
                Collections.singletonList(
                        new TableBucket(tableId, activePartition.getPartitionId(), 0)));

        TableEnvironment tEnv = createTableEnvironment(EnvironmentSettings.inBatchMode());
        String tableName = tablePath.getTableName();
        try {
            assertQueryResults(
                    tEnv,
                    "SELECT id, name FROM " + tableName,
                    "+I[1, Alice]",
                    "+I[2, Bob]",
                    "+I[3, Carol]",
                    "+I[4, Dave]");
            for (String strategy : Arrays.asList("snapshot-merge", "server-scan")) {
                assertQueryResults(
                        tEnv,
                        String.format(
                                "SELECT id, name FROM `%s$stream` "
                                        + "/*+ OPTIONS('client.scanner.kv.batch-strategy' = '%s') */",
                                tableName, strategy),
                        "+I[4, Dave]");
            }

            tEnv.getCatalog(CATALOG_NAME).get().close();
            tEnv = createTableEnvironment(EnvironmentSettings.inStreamingMode());
            assertQueryResults(
                    tEnv,
                    String.format(
                            "SELECT id, name FROM `%s$stream` "
                                    + "/*+ OPTIONS('scan.startup.mode' = 'earliest', "
                                    + "'scan.bounded.mode' = 'latest-offset') */",
                            tableName),
                    "+I[4, Dave]");
            tEnv.executeSql(
                    String.format(
                            "CREATE TEMPORARY VIEW lookup_keys AS "
                                    + "SELECT *, PROCTIME() AS proc FROM (VALUES "
                                    + "(1, 'sub-1', '%s'), (3, 'sub-3', '%s'), (4, 'sub-4', '%s')) "
                                    + "AS keys(id, sub_id, dt)",
                            EXPIRED_PARTITION_NAME,
                            SECOND_EXPIRED_PARTITION_NAME,
                            activePartition.getPartitionName()));
            String lookupQuery =
                    "SELECT src.id, dim.name FROM lookup_keys AS src "
                            + "LEFT JOIN `%s` /*+ OPTIONS('lookup.async' = '%s') */ "
                            + "FOR SYSTEM_TIME AS OF src.proc AS dim "
                            + "ON src.id = dim.id AND src.dt = dim.dt"
                            + (defaultBucketKey ? "" : " AND src.sub_id = dim.sub_id");
            for (boolean async : Arrays.asList(false, true)) {
                assertQueryResults(
                        tEnv,
                        String.format(lookupQuery, tableName, async),
                        "+I[1, Alice]",
                        "+I[3, Carol]",
                        "+I[4, Dave]");
                assertQueryResults(
                        tEnv,
                        String.format(lookupQuery, tableName + "$stream", async),
                        "+I[1, null]",
                        "+I[3, null]",
                        "+I[4, Dave]");
            }
        } finally {
            tEnv.getCatalog(CATALOG_NAME).get().close();
        }
    }

    private static void assertQueryResults(
            TableEnvironment tEnv, String query, String... expectedRows) {
        assertThat(collectRowsUntilEndWithTimeout(tEnv.executeSql(query).collect()))
                .as(query)
                .containsExactlyInAnyOrder(expectedRows);
    }

    private static TableEnvironment createTableEnvironment(EnvironmentSettings settings) {
        TableEnvironment tEnv = TableEnvironment.create(settings);
        tEnv.getConfig().set("parallelism.default", "1");
        tEnv.executeSql(
                String.format(
                        "CREATE CATALOG %s WITH ('type' = 'fluss', 'bootstrap.servers' = '%s')",
                        CATALOG_NAME, FLUSS_CLUSTER_EXTENSION.getBootstrapServers()));
        tEnv.useCatalog(CATALOG_NAME);
        tEnv.useDatabase(DEFAULT_DB);
        return tEnv;
    }

    private static long waitUntilHistoricalPartitionReady(TablePath tablePath, long tableId)
            throws Exception {
        Optional<PartitionRegistration> historicalPartition =
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getPartition(tablePath, HISTORICAL_PARTITION_VALUE);
        assertThat(historicalPartition).isPresent();
        long partitionId = historicalPartition.get().getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);
        return partitionId;
    }

    private List<String> readPaimonRows(TablePath tablePath) throws Exception {
        List<String> actualRows = new ArrayList<>();
        try (CloseableIterator<org.apache.paimon.data.InternalRow> rows =
                getPaimonRowCloseableIterator(tablePath)) {
            while (rows.hasNext()) {
                org.apache.paimon.data.InternalRow row = rows.next();
                actualRows.add(row.getInt(0) + "|" + row.getString(1) + "|" + row.getString(2));
            }
        }
        return actualRows;
    }

    private void tierAndVerifyPaimonRows(
            TablePath lakeTablePath,
            TableBucket historicalBucket,
            long expectedLogEndOffset,
            String... expectedRows)
            throws Exception {
        JobClient jobClient = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(historicalBucket, expectedLogEndOffset);
            checkFlussOffsetsInSnapshot(
                    lakeTablePath,
                    Collections.singletonMap(historicalBucket, expectedLogEndOffset));
            assertThat(readPaimonRows(lakeTablePath)).containsExactlyInAnyOrder(expectedRows);
        } finally {
            jobClient.cancel().get();
        }
    }

    private void restartLeaderAndVerifyLookup(
            TablePath tablePath,
            TableBucket historicalBucket,
            Schema schema,
            InternalRow expectedRow)
            throws Exception {
        int tabletServerId = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(historicalBucket);
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(tabletServerId);
        try {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(tabletServerId);
            FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(historicalBucket);

            try (Connection connection = ConnectionFactory.createConnection(clientConf);
                    Table table = connection.getTable(tablePath)) {
                InternalRow actualRow =
                        table.newLookup()
                                .createLookuper()
                                .lookup(lookupKey(true, 1, "unused"))
                                .get()
                                .getSingletonRow();
                assertThatRow(actualRow).withSchema(schema.getRowType()).isEqualTo(expectedRow);
            }
        } finally {
            if (FLUSS_CLUSTER_EXTENSION.getTabletServerById(tabletServerId) == null) {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(tabletServerId);
            }
        }
    }

    private static Schema partitionedPkSchema(boolean defaultBucketKey) {
        if (defaultBucketKey) {
            return Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("dt", DataTypes.STRING())
                    .column("name", DataTypes.STRING())
                    .primaryKey("id", "dt")
                    .build();
        }
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("sub_id", DataTypes.STRING())
                .column("dt", DataTypes.STRING())
                .column("name", DataTypes.STRING())
                .primaryKey("id", "sub_id", "dt")
                .build();
    }

    private static Schema partitionedLogSchema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("dt", DataTypes.STRING())
                .column("name", DataTypes.STRING())
                .build();
    }

    private static Schema evolvedPartitionedPkSchema(boolean defaultBucketKey) {
        if (defaultBucketKey) {
            return Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("dt", DataTypes.STRING())
                    .column("name", DataTypes.STRING())
                    .column("extra", DataTypes.STRING())
                    .primaryKey("id", "dt")
                    .build();
        }
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("sub_id", DataTypes.STRING())
                .column("dt", DataTypes.STRING())
                .column("name", DataTypes.STRING())
                .column("extra", DataTypes.STRING())
                .primaryKey("id", "sub_id", "dt")
                .build();
    }

    private static TableDescriptor partitionedDescriptor(
            Schema schema, boolean historicalPartitionEnabled) {
        return partitionedDescriptor(
                schema, historicalPartitionEnabled, INITIAL_PARTITION_RETENTION);
    }

    private static TableDescriptor partitionedDescriptor(
            Schema schema, boolean historicalPartitionEnabled, int partitionRetention) {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        // For primary-key tables, id is the default bucket key for (id, dt) and a
                        // strict subset of the physical primary key for (id, sub_id, dt).
                        .distributedBy(1, "id")
                        .partitionedBy("dt")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY, "dt")
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                AutoPartitionTimeUnit.DAY)
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION,
                                partitionRetention)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, "UTC")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500));
        if (historicalPartitionEnabled) {
            builder.property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true);
        }
        return builder.build();
    }

    private static InternalRow dataRow(
            boolean defaultBucketKey, int id, String subId, String name) {
        return dataRow(defaultBucketKey, id, subId, name, EXPIRED_PARTITION_NAME);
    }

    private static InternalRow dataRow(
            boolean defaultBucketKey, int id, String subId, String name, String partitionName) {
        return defaultBucketKey
                ? row(id, partitionName, name)
                : row(id, subId, partitionName, name);
    }

    private static InternalRow evolvedDataRow(
            boolean defaultBucketKey, int id, String subId, String name, String extra) {
        return evolvedDataRow(defaultBucketKey, id, subId, name, extra, EXPIRED_PARTITION_NAME);
    }

    private static InternalRow evolvedDataRow(
            boolean defaultBucketKey,
            int id,
            String subId,
            String name,
            String extra,
            String partitionName) {
        return defaultBucketKey
                ? row(id, partitionName, name, extra)
                : row(id, subId, partitionName, name, extra);
    }

    private static InternalRow lookupKey(boolean defaultBucketKey, int id, String subId) {
        return lookupKey(defaultBucketKey, id, subId, EXPIRED_PARTITION_NAME);
    }

    private static InternalRow lookupKey(
            boolean defaultBucketKey, int id, String subId, String partitionName) {
        return defaultBucketKey ? row(id, partitionName) : row(id, subId, partitionName);
    }

    private static PartitionSpec partitionSpec(String partitionName) {
        return new PartitionSpec(Collections.singletonMap("dt", partitionName));
    }

    private static long getPartitionId(TablePath tablePath, String partitionName) throws Exception {
        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(tablePath).get();
        for (PartitionInfo partitionInfo : partitionInfos) {
            if (partitionName.equals(partitionInfo.getPartitionName())) {
                return partitionInfo.getPartitionId();
            }
        }
        throw new IllegalStateException("Partition " + partitionName + " does not exist.");
    }

    private static void waitUntilPartitionDropped(TablePath tablePath, String partitionName) {
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(admin.listPartitionInfos(tablePath).get())
                                .noneMatch(p -> partitionName.equals(p.getPartitionName())));
    }
}
