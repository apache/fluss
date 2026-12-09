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

package org.apache.fluss.lake.paimon.tiering;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.log.ArrowScanRecords;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.adapter.VariantAdapter;
import org.apache.fluss.lake.paimon.testutils.FlinkPaimonTieringTestBase;
import org.apache.fluss.lake.paimon.utils.PaimonRowAsFlussRow;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.utils.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.lake.paimon.testutils.PaimonTestUtils.adjustToLegacyV1Table;
import static org.assertj.core.api.Assertions.assertThat;

/** Tiering real Variant logs, recovery, and lake/hot-data reads. */
class PaimonVariantTieringITCase extends FlinkPaimonTieringTestBase {
    @RegisterExtension
    public static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setClusterConf(initConfig())
                    .setNumOfTabletServers(1)
                    .build();

    private final TestTableNames tableNames = new TestTableNames();
    @TempDir private Path savepoints;

    @BeforeAll
    static void initialize() {
        FlinkPaimonTieringTestBase.beforeAll(CLUSTER.getClientConfig());
    }

    @Override
    protected FlussClusterExtension getFlussClusterExtension() {
        return CLUSTER;
    }

    @ParameterizedTest
    @CsvSource({
        "ARROW,false,false",
        "ARROW,false,true",
        "COMPACTED,false,false",
        "COMPACTED,true,false"
    })
    void testTieringAndCheckpointRecovery(LogFormat format, boolean primaryKey, boolean legacy)
            throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "variant_recovery");
        long tableId = createVariantTable(path, format, primaryKey);
        if (legacy) {
            adjustToLegacyV1Table(path, paimonCatalog);
        }
        List<InternalRow> expected = rows(0);
        writeVariantRows(path, expected, primaryKey);
        if (format == LogFormat.ARROW) {
            assertPhysicalLayouts(path, expected.size());
        }
        if (primaryKey) {
            triggerAndWaitSnapshot(tableId, 1);
        }
        execEnv.enableCheckpointing(500);
        JobClient job = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(new TableBucket(tableId, 0), expected.size());
            assertLakeRows(path, expected);
            String savepoint =
                    job.stopWithSavepoint(
                                    false,
                                    savepoints.toUri().toString(),
                                    SavepointFormatType.CANONICAL)
                            .get(60, TimeUnit.SECONDS);
            job = null;
            List<InternalRow> more = rows(expected.size());
            writeVariantRows(path, more, primaryKey);
            expected.addAll(more);
            execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
            org.apache.flink.configuration.Configuration restore =
                    new org.apache.flink.configuration.Configuration();
            restore.setString("execution.savepoint.path", savepoint);
            execEnv.configure(restore);
            execEnv.setParallelism(2);
            execEnv.enableCheckpointing(500);
            job = buildTieringJob(execEnv);
            assertReplicaStatus(new TableBucket(tableId, 0), expected.size());
            assertLakeRows(path, expected);
        } finally {
            if (job != null) {
                job.cancel().get(60, TimeUnit.SECONDS);
            }
            dropTable(path);
        }
    }

    @Test
    @EnabledIf("nativeVariantAvailable")
    void testUnionReadLakeAndRecentFlussRows() throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "variant_union");
        long tableId = createVariantTable(path, LogFormat.ARROW, false);
        List<InternalRow> expected = rows(0);
        writeVariantRows(path, expected, false);
        execEnv.enableCheckpointing(500);
        JobClient job = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(new TableBucket(tableId, 0), expected.size());
            assertLakeRows(path, expected);
        } finally {
            job.cancel().get(60, TimeUnit.SECONDS);
        }
        List<InternalRow> hot = rows(expected.size());
        writeVariantRows(path, hot, false);
        expected.addAll(hot);
        try {
            TableEnvironment sql = TableEnvironment.create(EnvironmentSettings.inBatchMode());
            sql.executeSql(
                    "CREATE CATALOG fluss WITH ('type'='fluss', 'bootstrap.servers'='"
                            + String.join(",", clientConf.get(ConfigOptions.BOOTSTRAP_SERVERS))
                            + "')");
            sql.useCatalog("fluss");
            sql.useDatabase(DEFAULT_DB);
            List<InternalRow> actual = new ArrayList<>();
            try (org.apache.flink.util.CloseableIterator<Row> result =
                    sql.executeSql("SELECT id, payload FROM " + path.getTableName()).collect()) {
                result.forEachRemaining(
                        row ->
                                actual.add(
                                        GenericRow.of(
                                                row.getField(0),
                                                VariantAdapter.toFluss(row.getField(1)))));
            }
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        } finally {
            dropTable(path);
        }
    }

    private static boolean nativeVariantAvailable() {
        return Arrays.stream(org.apache.flink.table.types.logical.LogicalTypeRoot.values())
                .anyMatch(type -> type.name().equals("VARIANT"));
    }

    private long createVariantTable(TablePath path, LogFormat format, boolean primaryKey)
            throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.VARIANT());
        if (primaryKey) {
            schema.primaryKey("id");
        }
        return createTable(
                path,
                TableDescriptor.builder()
                        .schema(schema.build())
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_LOG_FORMAT, format)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500))
                        .build());
    }

    private static List<InternalRow> rows(int base) {
        GenericVariant independent = GenericVariant.fromJson("{\"x\":9,\"a\":1}");
        List<Variant> values =
                Arrays.asList(
                        null,
                        Variant.ofNull(),
                        Variant.fromJson("{}"),
                        Variant.fromJson("[1,null,{\"x\":true}]"),
                        Variant.ofLong(Long.MIN_VALUE),
                        Variant.ofLong(Long.MAX_VALUE),
                        Variant.fromJson("0.0000000001"),
                        Variant.ofString("text"),
                        new Variant(independent.metadata(), independent.value()));
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            rows.add(GenericRow.of(base + i, values.get(i)));
        }
        for (String json : Arrays.asList("{\"x\":7}", "{\"x\":\"text\"}")) {
            for (int i = 0; i < 16; i++) {
                rows.add(GenericRow.of(base + rows.size(), Variant.fromJson(json)));
            }
        }
        return rows;
    }

    private void writeVariantRows(TablePath path, List<InternalRow> rows, boolean primaryKey)
            throws Exception {
        if (primaryKey) {
            writeRows(path, rows, false);
            return;
        }
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 4);
        try (Connection writerConnection = ConnectionFactory.createConnection(conf);
                Table table = writerConnection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < rows.size(); i++) {
                writer.append(rows.get(i));
                if ((i + 1) % 4 == 0) {
                    writer.flush();
                }
            }
            writer.flush();
        }
    }

    private void assertPhysicalLayouts(TablePath path, int expectedCount) throws Exception {
        Set<String> layouts = new HashSet<>();
        int count = 0;
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        try (Table table = conn.getTable(path);
                LogScannerImpl scanner = (LogScannerImpl) table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            while (count < expectedCount && System.nanoTime() < deadline) {
                try (ArrowScanRecords batches = scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                    for (ArrowBatchData batch : batches) {
                        layouts.add(batch.getVectorSchemaRoot().getSchema().toString());
                        count += batch.getRecordCount();
                    }
                }
            }
        }
        assertThat(count).isEqualTo(expectedCount);
        // Binary-only, integer shredding, and string shredding must all reach the tiering reader.
        assertThat(layouts).hasSizeGreaterThanOrEqualTo(3);
    }

    private void assertLakeRows(TablePath path, List<InternalRow> expected) throws Exception {
        List<InternalRow> actual = new ArrayList<>();
        try (CloseableIterator<org.apache.paimon.data.InternalRow> rows =
                getPaimonRowCloseableIterator(path)) {
            while (rows.hasNext()) {
                PaimonRowAsFlussRow row = new PaimonRowAsFlussRow(rows.next());
                actual.add(
                        GenericRow.of(row.getInt(0), row.isNullAt(1) ? null : row.getVariant(1)));
            }
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }
}
