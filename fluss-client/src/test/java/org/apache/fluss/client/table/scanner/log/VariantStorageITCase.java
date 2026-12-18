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
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.fluss.row.BinaryString.fromString;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests Variant storage and schema validation through the Java client and Fluss servers. */
class VariantStorageITCase extends ClientToServerITCaseBase {

    private final TestTableNames tableNames = new TestTableNames();

    @ParameterizedTest
    @MethodSource("supportedStorageFormats")
    void testWriteAndRead(LogFormat logFormat, boolean primaryKeyTable) throws Exception {
        TablePath path = tableNames.tablePath("variant_db", "stored_variants");
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.VARIANT())
                        .column("nested", DataTypes.ROW(DataTypes.VARIANT()))
                        .column("items", DataTypes.ARRAY(DataTypes.VARIANT()))
                        .column(
                                "attributes",
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT()));
        if (primaryKeyTable) {
            schema.primaryKey("id");
        }
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(schema.build())
                        .distributedBy(1)
                        .logFormat(logFormat)
                        .build(),
                false);
        List<Variant> values =
                Arrays.asList(
                        Variant.fromJson("{\"nested\":{\"items\":[1,true,null]}}"),
                        Variant.fromJson("[1,\"array\",{}]"),
                        Variant.ofInt(123),
                        Variant.ofString("scalar"),
                        null,
                        Variant.ofNull());
        try (Table table = conn.getTable(path)) {
            if (primaryKeyTable) {
                UpsertWriter writer = table.newUpsert().createWriter();
                for (int i = 0; i < values.size(); i++) {
                    writer.upsert(row(i, values.get(i))).get();
                }
                Lookuper lookuper = table.newLookup().createLookuper();
                for (int i = 0; i < values.size(); i++) {
                    InternalRow actual = lookuper.lookup(GenericRow.of(i)).get().getSingletonRow();
                    assertRow(actual, i, values.get(i), false);
                }
            } else {
                AppendWriter writer = table.newAppend().createWriter();
                for (int i = 0; i < values.size(); i++) {
                    writer.append(row(i, values.get(i))).get();
                }
            }
            assertScan(table, values, false);
            assertScan(table, values, true);
        }
    }

    @ParameterizedTest
    @EnumSource(LogFormat.class)
    void testNestedVariantSchemaValidation(LogFormat logFormat) throws Exception {
        TablePath path = tableNames.tablePath("variant_db", "variant_schema");
        Schema initial = Schema.newBuilder().column("id", DataTypes.INT()).build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(initial)
                        .distributedBy(1)
                        .logFormat(logFormat)
                        .build();
        createTable(path, descriptor, false);
        TableInfo before = admin.getTableInfo(path).get();
        DataType nested = DataTypes.ARRAY(DataTypes.ROW(DataTypes.VARIANT()));
        Schema newSchema =
                Schema.newBuilder().column("id", DataTypes.INT()).column("payload", nested).build();
        List<TableChange> changes =
                Collections.singletonList(
                        TableChange.addColumn(
                                "payload", nested, null, TableChange.ColumnPosition.last()));
        TablePath createPath = tableNames.tablePath("variant_db", "variant_create");
        TableDescriptor withVariant = TableDescriptor.builder(descriptor).schema(newSchema).build();
        if (logFormat == LogFormat.COMPACTED || logFormat == LogFormat.ARROW) {
            admin.createTable(createPath, withVariant, false).get();
            admin.alterTable(path, changes, false).get();
            assertThat(admin.getTableInfo(path).get().getRowType())
                    .isEqualTo(newSchema.getRowType());
        } else {
            assertThatThrownBy(() -> admin.createTable(createPath, withVariant, false).get())
                    .cause()
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("VARIANT");
            assertThat(admin.tableExists(createPath).get()).isFalse();
            assertThatThrownBy(() -> admin.alterTable(path, changes, false).get())
                    .cause()
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("VARIANT");
            TableInfo after = admin.getTableInfo(path).get();
            assertThat(after.getSchemaId()).isEqualTo(before.getSchemaId());
            assertThat(after.getSchema()).isEqualTo(before.getSchema());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"COMPACTED", "ARROW"})
    void testScanAcrossVariantColumnAddition(LogFormat logFormat) throws Exception {
        TablePath path = tableNames.tablePath("variant_db", "variant_evolution");
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                        .distributedBy(1)
                        .logFormat(logFormat)
                        .build(),
                false);
        try (Table table = conn.getTable(path)) {
            table.newAppend().createWriter().append(GenericRow.of(0)).get();
        }
        admin.alterTable(
                        path,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "payload",
                                        DataTypes.VARIANT(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        Variant value = Variant.fromJson("{\"items\":[1,null,true]}");
        List<Variant> expected = Arrays.asList(null, value, Variant.ofNull(), null);
        try (Connection connection = ConnectionFactory.createConnection(clientConf);
                Table table = connection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 1; i < expected.size(); i++) {
                writer.append(GenericRow.of(i, expected.get(i))).get();
            }
            for (boolean projected : new boolean[] {false, true}) {
                try (LogScanner scanner =
                        projected
                                ? table.newScan().project(new int[] {1, 0}).createLogScanner()
                                : table.newScan().createLogScanner()) {
                    scanner.subscribeFromBeginning(0);
                    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    int count = 0;
                    while (count < expected.size() && System.nanoTime() < deadline) {
                        for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                            InternalRow row = record.getRow();
                            assertThat(row.getFieldCount()).isEqualTo(2);
                            assertThat(row.getInt(projected ? 1 : 0)).isEqualTo(count);
                            int payload = projected ? 0 : 1;
                            Variant variant = expected.get(count++);
                            assertThat(row.isNullAt(payload)).isEqualTo(variant == null);
                            if (variant != null) {
                                assertThat(row.getVariant(payload)).isEqualTo(variant);
                            }
                        }
                    }
                    assertThat(count).isEqualTo(expected.size());
                }
            }
        }
    }

    private static Stream<Arguments> supportedStorageFormats() {
        return Stream.of(
                Arguments.of(LogFormat.COMPACTED, false),
                Arguments.of(LogFormat.COMPACTED, true),
                Arguments.of(LogFormat.ARROW, false),
                Arguments.of(LogFormat.ARROW, true));
    }

    private static GenericRow row(int id, Variant value) {
        return GenericRow.of(
                id,
                value,
                GenericRow.of(value),
                GenericArray.of(value, null, Variant.ofNull()),
                GenericMap.of(fromString("key"), value));
    }

    private static void assertScan(Table table, List<Variant> values, boolean projected)
            throws Exception {
        try (LogScanner scanner =
                projected
                        ? table.newScan().project(new int[] {1, 0, 2, 3, 4}).createLogScanner()
                        : table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            int count = 0;
            while (count < values.size() && System.nanoTime() < deadline) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    assertRow(record.getRow(), count, values.get(count), projected);
                    count++;
                }
            }
            assertThat(count).isEqualTo(values.size());
        }
    }

    private static void assertRow(InternalRow row, int id, Variant value, boolean projected) {
        assertThat(row).isNotNull();
        assertThat(row.getInt(projected ? 1 : 0)).isEqualTo(id);
        int payload = projected ? 0 : 1;
        assertThat(row.isNullAt(payload)).isEqualTo(value == null);
        assertThat(row.getRow(2, 1).isNullAt(0)).isEqualTo(value == null);
        assertThat(row.getArray(3).isNullAt(0)).isEqualTo(value == null);
        assertThat(row.getArray(3).isNullAt(1)).isTrue();
        assertThat(row.getArray(3).isNullAt(2)).isFalse();
        assertThat(row.getArray(3).getVariant(2)).isEqualTo(Variant.ofNull());
        assertThat(row.getMap(4).valueArray().isNullAt(0)).isEqualTo(value == null);
        if (value != null) {
            assertThat(row.getVariant(payload)).isEqualTo(value);
            assertThat(row.getRow(2, 1).getVariant(0)).isEqualTo(value);
            assertThat(row.getArray(3).getVariant(0)).isEqualTo(value);
            assertThat(row.getMap(4).valueArray().getVariant(0)).isEqualTo(value);
        }
    }
}
