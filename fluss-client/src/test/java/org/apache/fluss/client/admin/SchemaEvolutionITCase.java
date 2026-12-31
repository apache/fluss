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

package org.apache.fluss.client.admin;

import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.SchemaChangeException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.metadata.ServerSchemaCache;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies metadata propagation and read/write behavior across schema versions. */
class SchemaEvolutionITCase extends ClientToServerITCaseBase {

    private static final Schema ORDERS =
            Schema.newBuilder().column("id", DataTypes.INT()).column("b", DataTypes.INT()).build();

    private final TablePath path = new TestTableNames().tablePath("schema_evolution", "orders");

    @Test
    void testColumnIdsAcrossSchemaVersions() throws Exception {
        createOrders(ORDERS);
        TableChange add =
                TableChange.addColumn(
                        "x", DataTypes.INT(), null, TableChange.ColumnPosition.after("id"));
        Schema added = alterAndWait(add);
        assertThat(added.getColumnNames()).containsExactly("id", "x", "b");
        assertThat(added.getColumnIds()).containsExactly(0, 2, 1);

        Schema widened =
                alterAndWait(
                        TableChange.dropColumn("x"),
                        TableChange.modifyColumn("b", DataTypes.BIGINT(), null, null));
        assertThat(widened.getColumnNames()).containsExactly("id", "b");
        assertThat(widened.getColumnIds()).containsExactly(0, 1);
        assertThat(widened.getColumn("b").getDataType()).isEqualTo(DataTypes.BIGINT());

        // Dropping the highest ID must not make it available for a new column of the same name.
        Schema recreated = alterAndWait(add);
        assertThat(recreated.getColumnIds()).containsExactly(0, 3, 1);
    }

    @Test
    void testNestedChangeIsPublishedAtomically() throws Exception {
        createOrders(
                Schema.newBuilder()
                        .column("p", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT())))
                        .build());
        TableChange add =
                TableChange.addColumn(
                        "p.b", DataTypes.INT(), null, TableChange.ColumnPosition.last());
        TableChange rename = TableChange.renameColumn("p.b", "amount");
        TableChange widen = TableChange.modifyColumn("p.amount", DataTypes.BIGINT(), null, null);
        SchemaInfo original = admin.getTableSchema(path).get();
        // The first addition succeeds on the private copy before the duplicate is rejected.
        assertThatThrownBy(() -> alterAndWait(add, add))
                .hasCauseInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("already exists");
        assertSchemaWithFieldIds(admin.getTableSchema(path).get(), original);

        TableChange insert =
                TableChange.addColumn(
                        "p.x", DataTypes.INT(), null, TableChange.ColumnPosition.after("a"));
        Schema added = alterAndWait(add, insert);
        RowType row = (RowType) added.getColumn("p").getDataType();
        assertThat(row.getFieldNames()).containsExactly("a", "x", "b");
        assertThat(row.getFields()).extracting(DataField::getFieldId).containsExactly(1, 3, 2);
        Schema evolved = alterAndWait(rename, widen);
        RowType updated = (RowType) evolved.getColumn("p").getDataType();
        assertThat(updated.getFieldNames()).containsExactly("a", "x", "amount");
        assertThat(updated.getFields()).extracting(DataField::getFieldId).containsExactly(1, 3, 2);
        assertThat(updated.getField("amount").getType()).isEqualTo(DataTypes.BIGINT());
    }

    @Test
    void testLogScanAcrossRename() throws Exception {
        createOrders(ORDERS);
        try (Table table = conn.getTable(path);
                LogScanner ids = table.newScan().project("id").createLogScanner()) {
            table.newAppend().createWriter().append(row(1, 100)).get();
            ids.subscribeFromBeginning(0);
            assertThat(readValues(ids, 1)).containsExactly(1);

            Schema renamed = alterAndWait(TableChange.renameColumn("b", "amount"));
            assertThat(renamed.getColumnNames()).containsExactly("id", "amount");
            assertThat(renamed.getColumnIds()).isEqualTo(ORDERS.getColumnIds());

            try (Table current = conn.getTable(path);
                    LogScanner amounts = current.newScan().project("amount").createLogScanner()) {
                current.newAppend().createWriter().append(row(2, 200)).get();
                assertThat(readValues(ids, 1)).containsExactly(2);
                amounts.subscribeFromBeginning(0);
                assertThat(readValues(amounts, 2)).containsExactly(100, 200);
            }
        }
    }

    @Test
    void testReadNestedFieldsAcrossOrderedChanges() throws Exception {
        createOrders(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "p",
                                DataTypes.ROW(
                                        DataTypes.FIELD("a", DataTypes.INT()),
                                        DataTypes.FIELD("b", DataTypes.INT())))
                        .build());
        try (Table table = conn.getTable(path)) {
            table.newAppend().createWriter().append(row(1, row(10, 100))).get();
        }
        alterAndWait(
                TableChange.addColumn(
                        "p.x", DataTypes.INT(), null, TableChange.ColumnPosition.after("a")));
        try (Table table = conn.getTable(path)) {
            table.newAppend().createWriter().append(row(2, row(20, 9, 200))).get();
        }
        alterAndWait(
                TableChange.modifyColumn("p.b", DataTypes.BIGINT(), null, null),
                TableChange.renameColumn("p.b", "amount"));
        Schema updated = alterAndWait(TableChange.dropColumn("p.a"));
        try (Table current = conn.getTable(path);
                LogScanner scanner = current.newScan().project("p").createLogScanner()) {
            current.newAppend().createWriter().append(row(3, row(8, 300L))).get();
            scanner.subscribeFromBeginning(0);
            List<ScanRecord> rows = readRecords(scanner, 3);
            RowType nested = (RowType) updated.getColumn("p").getDataType();
            assertThat(nested.getFieldNames()).containsExactly("x", "amount");
            assertThatRow(rows.get(0).getRow().getRow(0, 2))
                    .withSchema(nested)
                    .isEqualTo(row(nested, null, 100L));
            assertThatRow(rows.get(1).getRow().getRow(0, 2))
                    .withSchema(nested)
                    .isEqualTo(row(nested, 9, 200L));
            assertThatRow(rows.get(2).getRow().getRow(0, 2))
                    .withSchema(nested)
                    .isEqualTo(row(nested, 8, 300L));
        }
    }

    @Test
    void testMixedBatchesWithProjectionAndFilter() throws Exception {
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(ORDERS)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_STATISTICS_COLUMNS, "*")
                        .build(),
                false);
        try (Table first = conn.getTable(path);
                LogScanner existing = first.newScan().project("b").createLogScanner()) {
            first.newAppend().createWriter().append(row(1, 100)).get();
            Schema schema =
                    alterAndWait(
                            TableChange.addColumn(
                                    "x",
                                    DataTypes.INT(),
                                    null,
                                    TableChange.ColumnPosition.after("id")));
            try (Table current = conn.getTable(path)) {
                current.newAppend().createWriter().append(row(2, 9, 200)).get();
                current.newAppend().createWriter().append(row(3, null, 300)).get();
                existing.subscribeFromBeginning(0);
                assertThat(readValues(existing, 3)).containsExactly(100, 200, 300);

                try (LogScanner moved = current.newScan().project("b").createLogScanner()) {
                    moved.subscribeFromBeginning(0);
                    assertThat(readValues(moved, 3)).containsExactly(100, 200, 300);
                }
                for (boolean project : new boolean[] {false, true}) {
                    for (boolean filter : new boolean[] {false, true}) {
                        checkMixedBatches(current, schema, project, filter);
                    }
                }
                try (LogScanner empty = current.newScan().project(new int[0]).createLogScanner()) {
                    empty.subscribeFromBeginning(0);
                    List<ScanRecord> rows = readRecords(empty, 3);
                    assertThat(rows).extracting(ScanRecord::logOffset).containsExactly(0L, 1L, 2L);
                    assertThat(rows).extracting(ScanRecord::getSchemaId).containsExactly(1, 2, 2);
                    assertThat(rows)
                            .allSatisfy(
                                    record -> {
                                        assertThat(record.getChangeType())
                                                .isEqualTo(ChangeType.APPEND_ONLY);
                                        assertThat(record.getRow().getFieldCount()).isZero();
                                    });
                }
            }
        }
    }

    private static void checkMixedBatches(
            Table current, Schema schema, boolean project, boolean filter) throws Exception {
        Scan scan = current.newScan();
        if (project) {
            scan = scan.project("b", "x", "b");
        }
        if (filter) {
            scan = scan.filter(new PredicateBuilder(schema.getRowType()).isNull(1));
        }
        try (LogScanner scanner = scan.createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            List<Integer> matching = new ArrayList<>();
            List<Long> offsets = new ArrayList<>();
            waitUntil(
                    () -> {
                        for (ScanRecord record : scanner.poll(Duration.ofMillis(500))) {
                            InternalRow row = record.getRow();
                            assertThat(row.getFieldCount()).isEqualTo(3);
                            assertThat(row.getInt(0))
                                    .isEqualTo(
                                            project ? row.getInt(2) : (int) record.logOffset() + 1);
                            // Scan.filter prunes whole batches. Apply the residual to
                            // converted rows.
                            if (row.isNullAt(1)) {
                                matching.add(row.getInt(2));
                                offsets.add(record.logOffset());
                            }
                        }
                        return offsets.contains(2L);
                    },
                    Duration.ofSeconds(30),
                    "Reading the final batch");
            assertThat(matching).containsExactly(100, 300);
            assertThat(offsets).containsExactly(0L, 2L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"drop", "rename", "widen", "recreate"})
    void testIncompatibleReaderAndPredicateOnlyField(String operation) throws Exception {
        createOrders(ORDERS);
        try (Table first = conn.getTable(path);
                LogScanner projected = first.newScan().project("b").createLogScanner();
                LogScanner filtered =
                        first.newScan()
                                .project("id")
                                .filter(
                                        new PredicateBuilder(ORDERS.getRowType())
                                                .greaterThan(1, 500))
                                .createLogScanner()) {
            first.newAppend().createWriter().append(row(1, 100)).get();
            if (operation.equals("rename")) {
                alterAndWait(TableChange.renameColumn("b", "amount"));
            } else if (operation.equals("widen")) {
                alterAndWait(TableChange.modifyColumn("b", DataTypes.BIGINT(), null, null));
            } else {
                alterAndWait(TableChange.dropColumn("b"));
                if (operation.equals("recreate")) {
                    alterAndWait(
                            TableChange.addColumn(
                                    "b", DataTypes.INT(), null, TableChange.ColumnPosition.last()));
                }
            }
            for (LogScanner scanner : Arrays.asList(projected, filtered)) {
                scanner.subscribeFromBeginning(0);
                assertThatThrownBy(() -> scanner.poll(Duration.ofSeconds(10)))
                        .isInstanceOf(SchemaChangeException.class)
                        .hasMessageContaining("required field 'b'");
            }
            if (operation.equals("widen") || operation.equals("recreate")) {
                try (Table current = conn.getTable(path);
                        LogScanner scanner =
                                current.newScan().project(new int[] {1}).createLogScanner()) {
                    scanner.subscribeFromBeginning(0);
                    InternalRow historical = readRecords(scanner, 1).get(0).getRow();
                    if (operation.equals("widen")) {
                        assertThat(historical.getLong(0)).isEqualTo(100L);
                    } else {
                        assertThat(historical.isNullAt(0)).isTrue();
                    }
                }
            }
        }
    }

    @Test
    void testEmptyLogProjectionPreservesPrimaryKeyChangeType() throws Exception {
        createOrders(Schema.newBuilder().fromSchema(ORDERS).primaryKey("id").build());
        try (Table table = conn.getTable(path);
                LogScanner scanner = table.newScan().project(new int[0]).createLogScanner()) {
            table.newUpsert().createWriter().upsert(row(1, 100)).get();
            scanner.subscribeFromBeginning(0);
            ScanRecord record = readRecords(scanner, 1).get(0);
            assertThat(record.getRow().getFieldCount()).isZero();
            assertThat(record.getChangeType()).isEqualTo(ChangeType.INSERT);
            assertThat(record.logOffset()).isZero();
        }
    }

    @Test
    void testLookupAndUpdateAcrossRename() throws Exception {
        createOrders(
                Schema.newBuilder()
                        .fromSchema(ORDERS)
                        .column("c", DataTypes.INT())
                        .primaryKey("id")
                        .build());
        try (Table table = conn.getTable(path)) {
            verifyPutAndLookup(table, new Object[] {1, 100, 200});
            UpsertWriter writer = table.newUpsert().partialUpdate("id", "b").createWriter();

            Schema renamed = alterAndWait(TableChange.renameColumn("b", "amount"));
            assertThat(renamed.getPrimaryKeyColumnNames()).containsExactly("id");
            assertThat(renamed.getColumnNames()).containsExactly("id", "amount", "c");
            try (Table current = conn.getTable(path)) {
                Lookuper lookuper = current.newLookup().createLookuper();
                assertThatRow(lookupRow(lookuper, row(1)))
                        .withSchema(renamed.getRowType())
                        .isEqualTo(row(1, 100, 200));

                writer.upsert(row(1, 300, null)).get();
                assertThatRow(lookupRow(lookuper, row(1)))
                        .withSchema(renamed.getRowType())
                        .isEqualTo(row(1, 300, 200));
            }
        }
    }

    @Test
    void testAdminRejectsLiteralDotsInNewFieldNames() throws Exception {
        Schema invalid = Schema.newBuilder().column("user.age", DataTypes.INT()).build();
        assertThatThrownBy(() -> createOrders(invalid))
                .hasMessageContaining("must not contain '.'");
        assertThat(admin.tableExists(path).get()).isFalse();

        TableDescriptor table = TableDescriptor.builder().schema(ORDERS).distributedBy(1).build();
        admin.createTable(path, table, false).get();
        SchemaInfo original = admin.getTableSchema(path).get();
        TableChange add =
                TableChange.addColumn(
                        "info",
                        DataTypes.ARRAY(invalid.getRowType()),
                        null,
                        TableChange.ColumnPosition.last());
        assertThatThrownBy(
                        () -> admin.alterTable(path, Collections.singletonList(add), false).get())
                .hasMessageContaining("must not contain '.'");
        assertSchemaWithFieldIds(admin.getTableSchema(path).get(), original);
    }

    @Test
    void testAdminRejectsWholeRequestContainingUnsupportedChange() throws Exception {
        createOrders(ORDERS);
        SchemaInfo original = admin.getTableSchema(path).get();
        TableChange.ColumnPosition last = TableChange.ColumnPosition.last();
        TableChange addX = TableChange.addColumn("x", DataTypes.INT(), null, last);
        TableChange drop = TableChange.dropColumn("b");
        assertThatThrownBy(() -> admin.alterTable(path, Arrays.asList(addX, drop), false).get())
                .hasCauseInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("ADD COLUMN cannot be combined");
        assertSchemaWithFieldIds(admin.getTableSchema(path).get(), original);
    }

    @Test
    void testMissingTableStillHonorsIgnoreIfNotExists() throws Exception {
        admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, false).get();
        List<TableChange> changes = Collections.singletonList(TableChange.dropColumn("b"));
        admin.alterTable(path, changes, true).get();
        assertThatThrownBy(() -> admin.alterTable(path, changes, false).get())
                .hasCauseInstanceOf(TableNotExistException.class);
    }

    private void createOrders(Schema schema) throws Exception {
        createTable(path, TableDescriptor.builder().schema(schema).distributedBy(1).build(), false);
    }

    private Schema alterAndWait(TableChange... changes) throws Exception {
        TableInfo before = admin.getTableInfo(path).get();
        long tableId = before.getTableId();
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(new TableBucket(tableId, 0));
        ServerSchemaCache cache =
                FLUSS_CLUSTER_EXTENSION
                        .getTabletServerById(leader)
                        .getMetadataCache()
                        .getServerSchemaCache();

        if (before.hasPrimaryKey()) {
            // Public primary-key DDL is enabled in the next phase of FIP-60.
            FLUSS_CLUSTER_EXTENSION
                    .getMetadataManager()
                    .alterTableSchema(
                            path, Arrays.asList(changes), false, FlussPrincipal.ANONYMOUS);
        } else {
            admin.alterTable(path, Arrays.asList(changes), false).get();
        }

        TableInfo after = admin.getTableInfo(path).get();
        assertThat(after.getTableId()).isEqualTo(tableId);
        assertThat(after.getSchemaId()).isEqualTo(before.getSchemaId() + 1);
        assertSchemaWithFieldIds(
                admin.getTableSchema(path, before.getSchemaId()).get(), before.getSchemaInfo());
        retry(
                Duration.ofSeconds(30),
                () ->
                        assertSchemaWithFieldIds(
                                cache.getLatestSchemaByTableId().get(tableId),
                                after.getSchemaInfo()));
        return after.getSchema();
    }

    private static void assertSchemaWithFieldIds(SchemaInfo actual, SchemaInfo expected) {
        assertThat(actual).isEqualTo(expected);
        // DataField.equals ignores nested field IDs.
        assertThat(
                        DataTypeChecks.equalsWithFieldId(
                                actual.getSchema().getRowType(), expected.getSchema().getRowType()))
                .as("Field IDs in schema version %s", expected.getSchemaId())
                .isTrue();
    }

    private static List<Integer> readValues(LogScanner scanner, int count) {
        List<Integer> values = new ArrayList<>();
        for (ScanRecord record : readRecords(scanner, count)) {
            values.add(record.getRow().getInt(0));
        }
        return values;
    }

    private static List<ScanRecord> readRecords(LogScanner scanner, int count) {
        List<ScanRecord> values = new ArrayList<>();
        waitUntil(
                () -> {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(500))) {
                        values.add(record);
                    }
                    return values.size() >= count;
                },
                Duration.ofSeconds(30),
                "Expected " + count + " projected log records");
        return values;
    }
}
