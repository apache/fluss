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
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.utils.ClientRpcMessageUtils;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.metadata.ServerSchemaCache;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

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

/**
 * Verifies metadata propagation and read/write behavior across schema versions.
 *
 * <p>TODO: As the new DDL becomes available for each table type, replace the direct call to {@code
 * MetadataManager.alterTableSchema} in {@code alterAndWait} with {@link Admin#alterTable}.
 */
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
        assertThatThrownBy(
                        () -> admin.alterTable(path, Collections.singletonList(add), false).get())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nested columns");
        // Older clients can send a dotted name as a top-level ADD.
        AlterTableRequest request =
                ClientRpcMessageUtils.makeAlterTableRequest(
                        path,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "b",
                                        DataTypes.INT(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false);
        request.getAddColumnAt(0).setColumnName("p.b");
        assertThatThrownBy(
                        () ->
                                FLUSS_CLUSTER_EXTENSION
                                        .newCoordinatorClient()
                                        .alterTable(request)
                                        .get())
                .hasMessageContaining("Only top-level ADD COLUMN LAST");

        // The first addition succeeds on the private copy before the duplicate is rejected.
        assertThatThrownBy(() -> alterAndWait(add, add))
                .isInstanceOf(InvalidAlterTableException.class)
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
        List<TableChange> changes =
                Arrays.asList(
                        TableChange.addColumn(
                                "x", DataTypes.INT(), null, TableChange.ColumnPosition.last()),
                        TableChange.dropColumn("b"));
        assertThatThrownBy(() -> admin.alterTable(path, changes, false).get())
                .hasMessageContaining("Not support drop column now.");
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

        // Bypass only the public DDL restriction. The cluster must propagate the change itself.
        FLUSS_CLUSTER_EXTENSION
                .getMetadataManager()
                .alterTableSchema(path, Arrays.asList(changes), false, FlussPrincipal.ANONYMOUS);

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
        waitUntil(
                () -> {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(500))) {
                        values.add(record.getRow().getInt(0));
                    }
                    return values.size() >= count;
                },
                Duration.ofSeconds(30),
                "Expected " + count + " projected log records");
        return values;
    }
}
