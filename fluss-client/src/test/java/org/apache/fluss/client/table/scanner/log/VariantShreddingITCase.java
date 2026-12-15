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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.compression.ArrowCompressionType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.fluss.row.BinaryString.fromString;
import static org.assertj.core.api.Assertions.assertThat;

/** Verifies independently inferred layouts through produce, fetch, and server projection. */
class VariantShreddingITCase extends ClientToServerITCaseBase {
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("left", DataTypes.VARIANT())
                    .column("right", DataTypes.VARIANT())
                    .column("label", DataTypes.STRING())
                    .build();
    private static final Variant TEXT =
            Variant.fromJson("{\"action\":\"click\",\"extra\":[1,null]}");
    private static final Variant NUMBER = Variant.fromJson("{\"count\":9000000000}");
    private static final Variant BOOLEAN = Variant.fromJson("{\"valid\":true}");
    private static final Variant LABEL = Variant.fromJson("{\"label\":\"other\"}");
    private final TestTableNames tableNames = new TestTableNames();
    private final List<GenericRow> expectedRows = new ArrayList<>();
    private final List<String[]> expectedLayouts = new ArrayList<>();

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testIndependentWritersAndRestart(ArrowCompressionType compression) throws Exception {
        TablePath path = tableNames.tablePath("variant_db", "inferred_layouts");
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(SCHEMA)
                        .distributedBy(1)
                        .logFormat(LogFormat.ARROW)
                        .property(
                                ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE.key(),
                                compression.name())
                        .build(),
                false);
        int schemaId = admin.getTableInfo(path).get().getSchemaId();
        Configuration conf = writerConfig();
        try (Connection first = ConnectionFactory.createConnection(conf);
                Connection second = ConnectionFactory.createConnection(conf);
                Table firstTable = first.getTable(path);
                Table secondTable = second.getTable(path)) {
            AppendWriter firstWriter = firstTable.newAppend().createWriter();
            AppendWriter secondWriter = secondTable.newAppend().createWriter();
            for (int window = 0; window < 2; window++) {
                for (int i = 0; i < 2; i++) {
                    append(firstWriter, TEXT, BOOLEAN, null, null);
                }
                firstWriter.flush();
                for (int i = 0; i < 2; i++) {
                    append(secondWriter, NUMBER, LABEL, null, null);
                }
                secondWriter.flush();
            }
            append(firstWriter, TEXT, BOOLEAN, "action", "valid");
            append(
                    firstWriter,
                    Variant.fromJson("{\"action\":[null,{}]}"),
                    null,
                    "action",
                    "valid");
            firstWriter.flush();
            append(secondWriter, NUMBER, LABEL, "count", "label");
            append(
                    secondWriter,
                    Variant.fromJson("null"),
                    Variant.fromJson("{\"label\":55}"),
                    "count",
                    "label");
            secondWriter.flush();
        }
        try (Connection restarted = ConnectionFactory.createConnection(conf);
                Table table = restarted.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            append(writer, TEXT, BOOLEAN, null, null);
            writer.flush();
        }
        assertThat(admin.getTableInfo(path).get().getSchemaId()).isEqualTo(schemaId);
        assertThat(admin.getTableInfo(path).get().getSchema()).isEqualTo(SCHEMA);
        try (Table table = conn.getTable(path)) {
            assertRows(table, new int[] {0, 1, 2, 3});
            assertRows(table, new int[] {2, 0, 1});
            assertRows(table, new int[] {3, 0});
            assertPhysicalLayouts(table);
            assertFieldProjections(table);
        }
    }

    @Test
    void testCompactedWritesRemainUnshredded() throws Exception {
        TablePath path = tableNames.tablePath("variant_db", "compacted");
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(SCHEMA)
                        .distributedBy(1)
                        .logFormat(LogFormat.COMPACTED)
                        .build(),
                false);
        Configuration conf = writerConfig();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 1);
        try (Connection writerConnection = ConnectionFactory.createConnection(conf);
                Table table = writerConnection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < 3; i++) {
                append(writer, TEXT, BOOLEAN, null, null);
                writer.flush();
            }
            assertRows(table, new int[] {0, 1, 2, 3});
            assertFieldProjections(table);
        }
    }

    private Configuration writerConfig() {
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 4);
        return conf;
    }

    private void append(
            AppendWriter writer, Variant left, Variant right, String leftField, String rightField) {
        int id = expectedRows.size();
        GenericRow row = GenericRow.of(id, left, right, fromString("row-" + id));
        writer.append(row);
        expectedRows.add(row);
        expectedLayouts.add(new String[] {leftField, rightField});
    }

    private void assertRows(Table table, int[] fields) throws Exception {
        InternalRow.FieldGetter[] getters =
                InternalRow.createFieldGetters(SCHEMA.getRowType().project(fields));
        try (LogScanner scanner = table.newScan().project(fields).createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            int count = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (count < expectedRows.size()) {
                assertThat(System.nanoTime()).as("Timed out reading rows").isLessThan(deadline);
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    assertThat(count).isLessThan(expectedRows.size());
                    GenericRow expected = expectedRows.get(count++);
                    for (int i = 0; i < fields.length; i++) {
                        assertThat(getters[i].getFieldOrNull(record.getRow()))
                                .isEqualTo(expected.getField(fields[i]));
                    }
                }
            }
        }
    }

    private void assertFieldProjections(Table table) throws Exception {
        for (boolean includeWholeColumn : new boolean[] {false, true}) {
            List<String> fields =
                    new ArrayList<>(
                            Arrays.asList(
                                    "right:valid::BOOLEAN",
                                    "label",
                                    "left:action",
                                    "id",
                                    "left:count::BIGINT",
                                    "left:extra",
                                    "left:missing",
                                    "left:action::STRING"));
            if (includeWholeColumn) {
                fields.add("left");
            }
            List<ScanRecord> retained = new ArrayList<>();
            Scan scan =
                    includeWholeColumn
                            ? table.newScan()
                                    .projectFields(
                                            ScanProjection.variantField(
                                                    "right", "valid", DataTypes.BOOLEAN()),
                                            ScanProjection.column("label"),
                                            ScanProjection.variantField("left", "action"),
                                            ScanProjection.column("id"),
                                            ScanProjection.variantField(
                                                    "left", "count", DataTypes.BIGINT()),
                                            ScanProjection.variantField("left", "extra"),
                                            ScanProjection.variantField("left", "missing"),
                                            ScanProjection.variantField(
                                                    "left", "action", DataTypes.STRING()),
                                            ScanProjection.column("left"))
                            : table.newScan().project(fields);
            try (LogScanner scanner = scan.createLogScanner()) {
                scanner.subscribeFromBeginning(0);
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (retained.size() < expectedRows.size()) {
                    assertThat(System.nanoTime())
                            .as("Timed out reading Variant fields")
                            .isLessThan(deadline);
                    scanner.poll(Duration.ofSeconds(1)).forEach(retained::add);
                }
            }
            // Values must survive both subsequent polls and closing the scanner/Arrow buffers.
            assertThat(retained).hasSize(expectedRows.size());
            for (int i = 0; i < retained.size(); i++) {
                InternalRow actual = retained.get(i).getRow();
                GenericRow expected = expectedRows.get(i);
                Variant left = expected.getVariant(1);
                Variant right = expected.getVariant(2);
                assertThat(actual.isNullAt(0)).isEqualTo(!BOOLEAN.equals(right));
                if (BOOLEAN.equals(right)) {
                    assertThat(actual.getBoolean(0)).isTrue();
                }
                assertThat(actual.getString(1)).isEqualTo(expected.getString(3));
                assertThat(actual.getVariant(2)).isEqualTo(field(left, "action"));
                assertThat(actual.getInt(3)).isEqualTo(i);
                assertThat(actual.isNullAt(4)).isEqualTo(!NUMBER.equals(left));
                if (NUMBER.equals(left)) {
                    assertThat(actual.getLong(4)).isEqualTo(9000000000L);
                }
                assertThat(actual.getVariant(5)).isEqualTo(field(left, "extra"));
                assertThat(actual.isNullAt(6)).isTrue();
                assertThat(actual.isNullAt(7)).isEqualTo(!TEXT.equals(left));
                if (TEXT.equals(left)) {
                    assertThat(actual.getString(7).toString()).isEqualTo("click");
                }
                if (includeWholeColumn) {
                    assertThat(actual.getVariant(8)).isEqualTo(left);
                }
            }
        }
    }

    private static Variant field(Variant parent, String name) {
        return parent != null && parent.isObject() ? parent.getFieldByName(name) : null;
    }

    private void assertPhysicalLayouts(Table table) throws Exception {
        try (LogScannerImpl scanner = (LogScannerImpl) table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            int count = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (count < expectedRows.size()) {
                assertThat(System.nanoTime())
                        .as("Timed out reading physical batches")
                        .isLessThan(deadline);
                try (ArrowScanRecords records = scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                    for (ArrowBatchData batch : records) {
                        for (int i = 0; i < batch.getRecordCount(); i++) {
                            int id =
                                    (Integer)
                                            batch.getVectorSchemaRoot()
                                                    .getVector("id")
                                                    .getObject(i);
                            assertThat(id).isEqualTo(count++);
                            assertSelectedFields(batch, "left", expectedLayouts.get(id)[0]);
                            assertSelectedFields(batch, "right", expectedLayouts.get(id)[1]);
                        }
                    }
                }
            }
        }
    }

    private static void assertSelectedFields(ArrowBatchData batch, String column, String expected) {
        List<String> selected =
                batch.getVectorSchemaRoot().getVector(column).getField().getChildren().stream()
                        .filter(field -> field.getName().equals("typed_value"))
                        .flatMap(field -> field.getChildren().stream())
                        .map(org.apache.arrow.vector.types.pojo.Field::getName)
                        .collect(Collectors.toList());
        assertThat(selected)
                .containsExactlyElementsOf(
                        expected == null
                                ? Collections.emptyList()
                                : Collections.singletonList(expected));
    }
}
