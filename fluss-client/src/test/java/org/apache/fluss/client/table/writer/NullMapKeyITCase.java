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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Checks that the table writers reject null MAP keys and still write the rows around them. */
class NullMapKeyITCase extends ClientToServerITCaseBase {

    private static final String DB = "null_map_key_db";
    private static final String MESSAGE = "MAP keys cannot be null";

    // The array before the map shows whether a rejected row leaves elements in an open Arrow batch.
    private static final Schema LOG_SCHEMA = schema().build();
    private static final Schema PK_SCHEMA = schema().primaryKey("id").build();

    @ParameterizedTest
    @EnumSource(LogFormat.class)
    void testAppend(LogFormat format) throws Exception {
        TablePath path = createLogTable("append_" + format.name().toLowerCase(Locale.ROOT), format);
        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            writer.append(validRow(1));
            assertRejected(() -> writer.append(nullKeyRow(2)));
            writer.append(validRow(3));
            writer.flush();

            assertRows(scan(table, 2), validRow(1), validRow(3));
        }
    }

    @ParameterizedTest
    @EnumSource(LogFormat.class)
    void testMultiTableAppend(LogFormat format) throws Exception {
        TablePath path =
                createLogTable("multi_append_" + format.name().toLowerCase(Locale.ROOT), format);
        try (Table table = conn.getTable(path);
                MultiTableWriter writer =
                        conn.getMultiTable().newMultiTableWrite().createWriter()) {
            int schemaId = table.getTableInfo().getSchemaId();
            writer.write(MultiTableWriteRecord.forAppend(path, validRow(1), schemaId));
            assertRejected(
                    () ->
                            writer.write(
                                            MultiTableWriteRecord.forAppend(
                                                    path, nullKeyRow(2), schemaId))
                                    .get());
            writer.write(MultiTableWriteRecord.forAppend(path, validRow(3), schemaId));
            writer.flush();

            assertRows(scan(table, 2), validRow(1), validRow(3));
        }
    }

    @ParameterizedTest
    @EnumSource(KvFormat.class)
    void testUpsert(KvFormat format) throws Exception {
        TablePath path = TablePath.of(DB, "upsert_" + format.name().toLowerCase(Locale.ROOT));
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(PK_SCHEMA)
                        .distributedBy(1)
                        .kvFormat(format)
                        .build(),
                false);
        try (Table table = conn.getTable(path);
                MultiTableWriter multiTableWriter =
                        conn.getMultiTable().newMultiTableWrite().createWriter()) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(validRow(1)).get();
            assertRejected(() -> writer.upsert(nullKeyRow(1)));

            int schemaId = table.getTableInfo().getSchemaId();
            assertRejected(
                    () ->
                            multiTableWriter
                                    .write(
                                            MultiTableWriteRecord.forUpsert(
                                                    path, nullKeyRow(1), schemaId))
                                    .get());

            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow found = lookuper.lookup(GenericRow.of(1)).get().getSingletonRow();
            assertThatRow(found).withSchema(PK_SCHEMA.getRowType()).isEqualTo(validRow(1));
        }
    }

    @Test
    void testPartialUpdateChecksOnlyTargetColumns() throws Exception {
        TablePath path = TablePath.of(DB, "partial_update");
        createTable(
                path, TableDescriptor.builder().schema(PK_SCHEMA).distributedBy(1).build(), false);
        try (Table table = conn.getTable(path)) {
            UpsertWriter tagsWriter = table.newUpsert().partialUpdate("id", "tags").createWriter();
            tagsWriter.upsert(nullKeyRow(1)).get();
            UpsertWriter mapWriter =
                    table.newUpsert().partialUpdate("id", "attributes").createWriter();
            assertRejected(() -> mapWriter.upsert(nullKeyRow(1)));

            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow found = lookuper.lookup(GenericRow.of(1)).get().getSingletonRow();
            assertThatRow(found)
                    .withSchema(PK_SCHEMA.getRowType())
                    .isEqualTo(GenericRow.of(1, GenericArray.of(1, 1), null));
        }
    }

    @Test
    void testRetract() throws Exception {
        TablePath path = TablePath.of(DB, "retract");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "m",
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()),
                                AggFunctions.MERGE_MAP())
                        .primaryKey("id")
                        .build();
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.AGGREGATION)
                        .build(),
                false);
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            InternalRow invalid =
                    GenericRow.of(1, new GenericMap(Collections.singletonMap(null, 1)));
            assertRejected(() -> writer.retract(invalid));
        }
    }

    private TablePath createLogTable(String name, LogFormat format) throws Exception {
        TablePath path = TablePath.of(DB, name);
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(LOG_SCHEMA)
                        .distributedBy(1)
                        .logFormat(format)
                        .build(),
                false);
        return path;
    }

    private static void assertRejected(ThrowingCallable write) {
        assertThatThrownBy(write)
                .satisfiesAnyOf(
                        e -> assertThat(e).isInstanceOf(IllegalArgumentException.class),
                        e -> assertThat(e).hasCauseInstanceOf(IllegalArgumentException.class))
                .hasMessageContaining(MESSAGE);
    }

    private static List<InternalRow> scan(Table table, int expected) throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        try (LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (rows.size() < expected && System.nanoTime() < deadline) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    rows.add(record.getRow());
                }
            }
        }
        return rows;
    }

    private static void assertRows(List<InternalRow> actual, InternalRow... expected) {
        RowType rowType = LOG_SCHEMA.getRowType();
        assertThat(actual).hasSize(expected.length);
        for (int i = 0; i < expected.length; i++) {
            assertThatRow(actual.get(i)).withSchema(rowType).isEqualTo(expected[i]);
        }
    }

    private static Schema.Builder schema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("tags", DataTypes.ARRAY(DataTypes.INT()))
                .column("attributes", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));
    }

    private static InternalRow validRow(int id) {
        return row(id, BinaryString.fromString("k" + id));
    }

    private static InternalRow nullKeyRow(int id) {
        return row(id, null);
    }

    private static InternalRow row(int id, BinaryString key) {
        return GenericRow.of(
                id, GenericArray.of(id, id), new GenericMap(Collections.singletonMap(key, id)));
    }
}
