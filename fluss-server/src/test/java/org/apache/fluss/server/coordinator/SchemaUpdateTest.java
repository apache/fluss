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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.metadata.TableChange.ColumnPosition.after;
import static org.apache.fluss.metadata.TableChange.ColumnPosition.last;
import static org.apache.fluss.metadata.TableChange.addColumn;
import static org.apache.fluss.metadata.TableChange.dropColumn;
import static org.apache.fluss.metadata.TableChange.modifyColumn;
import static org.apache.fluss.metadata.TableChange.renameColumn;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests ordered changes without requiring a running cluster or enabling DDL over RPC. */
class SchemaUpdateTest {

    @Test
    void testOrderedChangesPreserveIdentityAndComments() {
        Schema initial =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .withComment("price")
                        .column("c", DataTypes.INT())
                        .primaryKeyNamed("pk", Collections.singletonList("id"))
                        .index("idx", "c")
                        .build();
        Schema evolved =
                apply(
                        initial,
                        renameColumn("b", "amount"),
                        modifyColumn("amount", DataTypes.BIGINT(), null, null));
        assertThat(evolved.getColumnNames()).containsExactly("id", "amount", "c");
        assertThat(evolved.getColumnIds()).isEqualTo(initial.getColumnIds());
        assertThat(evolved.getColumn("amount").getComment()).contains("price");
        assertThat(evolved.getColumn("amount").getDataType()).isEqualTo(DataTypes.BIGINT());
        assertThat(evolved.getPrimaryKey()).isEqualTo(initial.getPrimaryKey());
        assertThat(evolved.getPrimaryKey().get().getConstraintName()).isEqualTo("pk");
        assertThat(evolved.getIndexes()).isEqualTo(initial.getIndexes());

        Schema added =
                apply(
                        evolved,
                        addColumn("x", DataTypes.INT(), null, after("id")),
                        addColumn("y", DataTypes.STRING(), "after x", after("x")));
        assertThat(added.getColumnNames()).containsExactly("id", "x", "y", "amount", "c");
        assertThat(added.getColumnIds()).containsExactly(0, 3, 4, 1, 2);
        assertThat(added.getColumn("y").getComment()).contains("after x");
        assertThat(initial.getColumnNames()).containsExactly("id", "b", "c");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testChangeCombinations(boolean lakeEnabled) {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column(
                                "p",
                                DataTypes.ROW(
                                        DataTypes.FIELD("x", DataTypes.INT()),
                                        DataTypes.FIELD("y", DataTypes.INT())))
                        .build();
        TableDescriptor table =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, lakeEnabled)
                        .build();
        List<String> parentPath = Collections.singletonList("p");
        TableChange add = addColumn("b", DataTypes.INT(), null, last());
        TableChange insert = addColumn("c", DataTypes.INT(), null, after("b"));
        TableChange drop = TableChange.DropColumn.nested(parentPath, "x");
        TableChange rename = renameColumn("a", "amount");
        TableChange widen =
                TableChange.ModifyColumn.nested(parentPath, "y", DataTypes.BIGINT(), null, null);

        assertThat(apply(table, add, insert).getColumnNames()).containsExactly("a", "p", "b", "c");
        assertThatThrownBy(() -> apply(table, insert, add))
                .isInstanceOf(InvalidAlterTableException.class);
        for (TableChange other : Arrays.asList(drop, rename, widen)) {
            assertInvalidCombination(table, add, other);
        }
        assertInvalidCombination(table, drop, rename);
        assertThatThrownBy(() -> apply(table, drop, widen, rename))
                .isInstanceOf(InvalidAlterTableException.class);

        Schema dropped = apply(table, drop, widen);
        RowType row = (RowType) dropped.getColumn("p").getDataType();
        assertThat(row.getFieldNames()).containsExactly("y");
        assertThat(row.getField("y").getType()).isEqualTo(DataTypes.BIGINT());
        assertThat(apply(table, widen, rename).getColumnNames()).containsExactly("amount", "p");
    }

    @Test
    void testDottedColumnNameIsLiteral() {
        Schema initial =
                Schema.newBuilder()
                        .column("p", DataTypes.ROW(DataTypes.FIELD("b", DataTypes.INT())))
                        .column("p.b", DataTypes.INT())
                        .build();
        Schema evolved =
                apply(
                        initial,
                        renameColumn("p.b", "p.c"),
                        modifyColumn("p.c", DataTypes.BIGINT(), null, null));
        assertThat(evolved.getColumn("p.c").getColumnId()).isEqualTo(2);
        assertThat(evolved.getColumn("p.c").getDataType()).isEqualTo(DataTypes.BIGINT());
        Schema dropped = apply(evolved, dropColumn("p.c"));
        assertThat(dropped.getColumnNames()).containsExactly("p");
        RowType row = (RowType) dropped.getColumn("p").getDataType();
        assertThat(row.getField("b").getFieldId()).isEqualTo(1);
        assertThat(row.getField("b").getType()).isEqualTo(DataTypes.INT());
    }

    @Test
    void testNestedChangesAndIdAllocationAcrossJsonRoundTrip() {
        Schema initial =
                Schema.newBuilder()
                        .column(
                                "p",
                                DataTypes.ROW(
                                                DataTypes.FIELD("a", DataTypes.INT(), "price"),
                                                DataTypes.FIELD("b", DataTypes.INT()))
                                        .copy(false))
                        .column("p.b", DataTypes.INT())
                        .build();
        List<String> parentPath = Collections.singletonList("p");
        Schema evolved =
                apply(
                        initial,
                        TableChange.RenameColumn.nested(parentPath, "a", "amount"),
                        TableChange.ModifyColumn.nested(
                                parentPath, "amount", DataTypes.BIGINT(), null, null));
        assertThat(evolved.getColumn("p").getColumnId()).isEqualTo(0);
        RowType row = (RowType) evolved.getColumn("p").getDataType();
        assertThat(row.isNullable()).isFalse();
        assertThat(row.getField("amount").getDescription()).contains("price");
        assertThat(row.getField("amount").getFieldId()).isEqualTo(1);
        assertThat(row.getField("amount").getType()).isEqualTo(DataTypes.BIGINT());
        assertThat(row.getField("b").getFieldId()).isEqualTo(2);

        Schema dropped = apply(evolved, dropColumn("p.b"));
        assertThat(dropped.getColumnNames()).containsExactly("p");
        assertThat(dropped.getHighestFieldId()).isEqualTo(3);
        Schema restored = Schema.fromJsonBytes(dropped.toJsonBytes());
        Schema nested =
                apply(
                        restored,
                        TableChange.AddColumn.nested(
                                parentPath,
                                "x",
                                DataTypes.ROW(DataTypes.FIELD("n", DataTypes.INT())),
                                null,
                                after("amount")));
        Schema renamed =
                apply(nested, TableChange.RenameColumn.nested(Arrays.asList("p", "x"), "n", "n.v"));
        RowType parent = (RowType) renamed.getColumn("p").getDataType();
        assertThat(parent.getFieldNames()).containsExactly("amount", "x", "b");
        assertThat(parent.getField("x").getFieldId()).isEqualTo(4);
        assertThat(((RowType) parent.getField("x").getType()).getField("n.v").getFieldId())
                .isEqualTo(5);
        Schema removed = apply(renamed, TableChange.DropColumn.nested(parentPath, "x"));
        Schema readded = apply(removed, addColumn("p.x", DataTypes.STRING(), null, last()));
        assertThat(readded.getColumn("p.x").getColumnId()).isEqualTo(6);
        assertThat(((RowType) readded.getColumn("p").getDataType()).getField("b").getFieldId())
                .isEqualTo(2);
    }

    @Test
    void testWidening() {
        Schema initial =
                Schema.newBuilder()
                        .column("i", DataTypes.TINYINT().copy(false))
                        .column("f", DataTypes.FLOAT())
                        .column("d", DataTypes.DECIMAL(12, 2))
                        .build();
        Schema evolved =
                apply(
                        initial,
                        modifyColumn("i", DataTypes.BIGINT().copy(false), null, null),
                        modifyColumn("f", DataTypes.DOUBLE(), null, null),
                        modifyColumn("d", DataTypes.DECIMAL(22, 2), null, null));
        assertThat(evolved.getRowType().getFieldTypes())
                .containsExactly(
                        DataTypes.BIGINT().copy(false),
                        DataTypes.DOUBLE(),
                        DataTypes.DECIMAL(22, 2));
        assertThat(evolved.getColumnIds()).isEqualTo(initial.getColumnIds());
        assertInvalid(evolved, modifyColumn("i", DataTypes.INT().copy(false), null, null));
        assertInvalid(evolved, modifyColumn("i", DataTypes.BIGINT(), null, null));
        assertInvalid(evolved, modifyColumn("f", DataTypes.INT(), null, null));
        assertInvalid(evolved, modifyColumn("d", DataTypes.DECIMAL(25, 3), null, null));
        assertInvalid(evolved, modifyColumn("d", DataTypes.DECIMAL(12, 2), null, null));
        assertInvalid(evolved, dropColumn("i"));
    }

    @Test
    void testRejectChangesToProtectedColumns() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("idx", DataTypes.INT())
                        .column("seq", DataTypes.BIGINT())
                        .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                        .column("version", DataTypes.INT())
                        .column("value", DataTypes.INT())
                        .primaryKey("id")
                        .enableAutoIncrement("seq")
                        .index("by_idx", "idx")
                        .sequenceGroup("version", "value")
                        .build();
        for (String name : schema.getColumnNames()) {
            assertInvalid(schema, dropColumn(name));
            assertInvalid(schema, renameColumn(name, "other"));
            assertInvalid(schema, modifyColumn(name, DataTypes.BIGINT(), null, null));
        }
        Schema added = apply(schema, addColumn("x", DataTypes.INT(), null, after("id")));
        assertThat(added.getAutoIncrementColumnIds()).containsExactly(2);
        assertThat(added.getSequenceGroups()).isEqualTo(schema.getSequenceGroups());
        assertThat(added.getIndexes()).isEqualTo(schema.getIndexes());
        assertThat(added.getPrimaryKey()).isEqualTo(schema.getPrimaryKey());
    }

    @Test
    void testTableDependencies() {
        Schema schema =
                Schema.newBuilder()
                        .column("bucket", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .build();
        TableDescriptor logTable =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "bucket")
                        .partitionedBy("pt")
                        .build();
        for (String name : schema.getColumnNames()) {
            assertThatThrownBy(() -> apply(logTable, renameColumn(name, "other")))
                    .isInstanceOf(InvalidAlterTableException.class)
                    .hasMessageContaining(name);
        }

        TableDescriptor ttlTable =
                primaryKeyTable()
                        .property(ConfigOptions.TABLE_KV_TTL, Duration.ofDays(1))
                        .property(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN, "v")
                        .build();
        assertThatThrownBy(() -> apply(ttlTable, dropColumn("v")))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("protected column 'v'");
    }

    @ParameterizedTest
    @EnumSource(MergeEngineType.class)
    void testNonDefaultMergeEnginesOnlyAllowTopLevelAppend(MergeEngineType engine) {
        TableDescriptor.Builder builder =
                primaryKeyTable().property(ConfigOptions.TABLE_MERGE_ENGINE, engine);
        if (engine == MergeEngineType.VERSIONED) {
            builder.property(ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN, "id");
        }
        TableDescriptor table = builder.build();
        TableChange append = addColumn("x", DataTypes.INT(), null, last());
        assertThat(apply(table, append).getColumnNames()).containsExactly("id", "v", "x");
        assertThatThrownBy(() -> apply(table, append, renameColumn("v", "amount")))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("merge engine");
    }

    @Test
    void testUnusedVersionColumnOptionDoesNotBlockAppend() {
        TableDescriptor table =
                primaryKeyTable()
                        .property(ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN, "future")
                        .build();
        Schema added = apply(table, addColumn("future", DataTypes.INT(), null, last()));
        assertThat(added.getColumnNames()).containsExactly("id", "v", "future");
    }

    @Test
    void testRejectInvalidChangesWithoutMutatingBase() {
        Schema initial =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column(
                                "array",
                                DataTypes.ARRAY(
                                        DataTypes.ROW(DataTypes.FIELD("b", DataTypes.INT()))))
                        .build();
        assertInvalid(initial, renameColumn("a", "array"));
        assertInvalid(initial, modifyColumn("a", DataTypes.INT(), "new comment", null));
        assertInvalid(initial, modifyColumn("a", DataTypes.BIGINT(), null, after("array")));
        assertInvalid(initial, addColumn("x", DataTypes.INT(), null, after("unknown")));
        assertInvalid(
                initial, addColumn("x", DataTypes.INT(), null, TableChange.ColumnPosition.first()));
        assertInvalid(
                initial, TableChange.DropColumn.nested(Collections.singletonList("array"), "b"));
        assertInvalid(
                initial, TableChange.DropColumn.nested(Collections.singletonList("missing"), "b"));
        assertInvalid(initial, renameColumn("a", "n"), dropColumn("a"));
        assertInvalid(
                initial,
                addColumn("total", DataTypes.BIGINT(), null, last(), AggFunctions.SUM()),
                dropColumn("total"));
        assertThat(initial.getColumnNames()).containsExactly("a", "array");
        Schema exhausted =
                Schema.newBuilder().fromSchema(initial).highestFieldId(Integer.MAX_VALUE).build();
        assertInvalid(exhausted, addColumn("new", DataTypes.INT(), null, last()));
    }

    private static TableDescriptor.Builder primaryKeyTable() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.BIGINT())
                        .primaryKey("id")
                        .build();
        return TableDescriptor.builder().schema(schema).distributedBy(1);
    }

    private static Schema apply(TableDescriptor descriptor, TableChange... changes) {
        TableInfo table =
                TableInfo.of(TablePath.of("db", "orders"), 1L, 1, descriptor, "/data", 0, 0);
        return SchemaUpdate.applySchemaChanges(table, Arrays.asList(changes));
    }

    private static void assertInvalidCombination(
            TableDescriptor table, TableChange first, TableChange second) {
        assertThatThrownBy(() -> apply(table, first, second))
                .isInstanceOf(InvalidAlterTableException.class);
        assertThatThrownBy(() -> apply(table, second, first))
                .isInstanceOf(InvalidAlterTableException.class);
    }

    private static Schema apply(Schema schema, TableChange... changes) {
        return SchemaUpdate.applySchemaChanges(schema, Arrays.asList(changes));
    }

    private static void assertInvalid(Schema schema, TableChange... changes) {
        assertThatThrownBy(() -> apply(schema, changes))
                .isInstanceOf(InvalidAlterTableException.class);
    }
}
