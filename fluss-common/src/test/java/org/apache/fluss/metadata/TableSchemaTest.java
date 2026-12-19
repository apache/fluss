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

package org.apache.fluss.metadata;

import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link org.apache.fluss.metadata.Schema}. */
class TableSchemaTest {

    @Test
    void testIgnoreRetractBelongsToAggregationFunction() {
        AggFunction function = AggFunctions.MAX().withIgnoreRetract(true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("maximum", DataTypes.INT(), function)
                        .primaryKey("id")
                        .build();
        assertThat(schema.getAggFunction("maximum").get().isIgnoreRetract()).isTrue();
        assertThat(function.withIgnoreRetract(false).getParameters()).isEmpty();
        AggFunction explicitFalse =
                AggFunctions.of(
                        AggFunctionType.SUM,
                        Collections.singletonMap(AggFunctions.PARAM_IGNORE_RETRACT, "FALSE"));
        assertThat(explicitFalse)
                .isEqualTo(AggFunctions.SUM())
                .hasSameHashCodeAs(AggFunctions.SUM());
        assertThat(explicitFalse.getParameters()).isEmpty();
        AggFunction explicitTrue =
                AggFunctions.of(
                        AggFunctionType.SUM,
                        Collections.singletonMap(AggFunctions.PARAM_IGNORE_RETRACT, "TRUE"));
        AggFunction ignoreRetractSum = AggFunctions.SUM().withIgnoreRetract(true);
        assertThat(explicitTrue.isIgnoreRetract()).isTrue();
        assertThat(explicitTrue.getParameters())
                .containsEntry(AggFunctions.PARAM_IGNORE_RETRACT, "true");
        assertThat(explicitTrue).isEqualTo(ignoreRetractSum).hasSameHashCodeAs(ignoreRetractSum);
        assertThat(
                        TableChange.addColumn(
                                        "another",
                                        DataTypes.INT(),
                                        null,
                                        TableChange.ColumnPosition.last(),
                                        function)
                                .getAggFunction())
                .contains(function);
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT(), function)
                                        .primaryKey("id")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                AggFunctions.of(
                                                AggFunctionType.MAX,
                                                Collections.singletonMap(
                                                        AggFunctions.PARAM_IGNORE_RETRACT, "yes"))
                                        .validateParameters())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ignore-retract");
    }

    @Test
    void testIndexDeclarationsAndCopy() {
        List<String> indexColumns = new ArrayList<>(Arrays.asList("b", "c"));
        Schema.Builder builder = indexSchemaBuilder().index("idx_bc", indexColumns);
        indexColumns.clear();
        Schema schema = builder.build();
        builder.index(
                "idx_c",
                IndexType.SECONDARY,
                Collections.singletonList("c"),
                IndexVisibility.ASYNC,
                8);
        Schema copy = Schema.newBuilder().fromSchema(schema).build();
        assertThat(copy).isEqualTo(schema).hasSameHashCodeAs(schema);
        assertThat(schema.getIndexes()).hasSize(1);
        Schema.Index index = schema.getIndexes().get(0);
        assertThat(index.getIndexName()).isEqualTo("idx_bc");
        assertThat(index.getIndexType()).isEqualTo(IndexType.SECONDARY);
        assertThat(index.getVisibility()).isEqualTo(IndexVisibility.SYNC);
        assertThat(index.getBucketCount()).isNull();
        assertThat(index.getColumnNames()).containsExactly("b", "c");
        assertThat(schema.getColumn("b").getDataType().isNullable()).isTrue();
        assertThatThrownBy(() -> schema.getIndexes().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> copy.getIndexes().get(0).getColumnNames().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> Schema.newBuilder().index("idx", "b").fromSchema(schema))
                .isInstanceOf(IllegalStateException.class);
        assertThat(builder.build()).isNotEqualTo(schema);
        assertThat(schema.toString()).contains("idx_bc", "bucketCount=null");
    }

    @Test
    void testIndexDeclarationOverloads() {
        Schema schema =
                indexSchemaBuilder()
                        .index("i1", "b")
                        .index("i2", Collections.singletonList("b"))
                        .index("i3", IndexType.SECONDARY, "b")
                        .index("i4", IndexType.SECONDARY, Collections.singletonList("b"))
                        .build();
        assertThat(schema.getIndexes())
                .extracting(Schema.Index::getIndexName)
                .containsExactly("i1", "i2", "i3", "i4");
        assertThat(schema.getIndexes())
                .allSatisfy(
                        index -> {
                            assertThat(index.getIndexType()).isEqualTo(IndexType.SECONDARY);
                            assertThat(index.getVisibility()).isEqualTo(IndexVisibility.SYNC);
                            assertThat(index.getBucketCount()).isNull();
                        });
    }

    @Test
    void testInvalidIndexDeclarations() {
        for (String name : Arrays.asList("", "_idx", "idx__b", "idx-b", "idx b")) {
            assertThatThrownBy(() -> indexSchemaBuilder().index(name, "b").build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Invalid index name");
        }
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", Collections.emptyList()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one column");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", "b", "b").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate columns");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", "missing").build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not present in the schema");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", "b").index("idx", "c").build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate index name");
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("b", DataTypes.INT())
                                        .index("idx", "b")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("primary-key table");
        for (int buckets : new int[] {0, -1}) {
            assertThatThrownBy(
                            () ->
                                    indexSchemaBuilder()
                                            .index(
                                                    "idx",
                                                    IndexType.SECONDARY,
                                                    Collections.singletonList("b"),
                                                    IndexVisibility.SYNC,
                                                    buckets)
                                            .build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("bucket count must be positive");
        }
    }

    @Test
    void testIndexRequiredArguments() {
        assertThatThrownBy(() -> indexSchemaBuilder().index(null, "b"))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Index name");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", (String[]) null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("column names");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", (List<String>) null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("column names");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", (IndexType) null, "b"))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Index type");
        assertThatThrownBy(() -> indexSchemaBuilder().index("idx", Arrays.asList("b", null)))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("column name");
        assertThatThrownBy(
                        () ->
                                indexSchemaBuilder()
                                        .index(
                                                "idx",
                                                IndexType.SECONDARY,
                                                Collections.singletonList("b"),
                                                null,
                                                null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("visibility");
    }

    private static Schema.Builder indexSchemaBuilder() {
        return Schema.newBuilder()
                .column("a", DataTypes.INT())
                .column("b", DataTypes.STRING())
                .column("c", DataTypes.BIGINT())
                .primaryKey("a");
    }

    @Test
    void testAutoIncrementColumnSchema() {
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("f0", DataTypes.STRING())
                                        .column("f1", DataTypes.BIGINT())
                                        .column("f3", DataTypes.STRING())
                                        .primaryKey("f0")
                                        .primaryKey("f0")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Multiple primary keys are not supported.");

        assertThat(
                        Schema.newBuilder()
                                .column("f0", DataTypes.STRING())
                                .column("f1", DataTypes.BIGINT())
                                .column("f3", DataTypes.STRING())
                                .enableAutoIncrement("f1")
                                .primaryKey("f0")
                                .build()
                                .getAutoIncrementColumnNames())
                .isEqualTo(Collections.singletonList("f1"));
        assertThat(
                        Schema.newBuilder()
                                .column("f0", DataTypes.STRING())
                                .column("f1", DataTypes.BIGINT())
                                .column("f3", DataTypes.STRING())
                                .primaryKey("f0")
                                .build()
                                .getAutoIncrementColumnNames())
                .isEmpty();

        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("f0", DataTypes.STRING())
                                        .column("f1", DataTypes.BIGINT())
                                        .column("f3", DataTypes.STRING())
                                        .enableAutoIncrement("f0")
                                        .primaryKey("f0")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Auto increment column can not be used as the primary key.");

        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("f0", DataTypes.STRING())
                                        .column("f1", DataTypes.BIGINT())
                                        .column("f3", DataTypes.STRING())
                                        .enableAutoIncrement("f1")
                                        .enableAutoIncrement("f1")
                                        .primaryKey("f0")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Multiple auto increment columns are not supported yet.");
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("f0", DataTypes.STRING())
                                        .column("f1", DataTypes.BIGINT())
                                        .column("f3", DataTypes.STRING())
                                        .enableAutoIncrement("f3")
                                        .primaryKey("f0")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("The data type of auto increment column must be INT or BIGINT.");
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("f0", DataTypes.STRING())
                                        .column("f1", DataTypes.BIGINT())
                                        .column("f3", DataTypes.STRING())
                                        .enableAutoIncrement("f4")
                                        .primaryKey("f0")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Auto increment column f4 does not exist in table columns [f0, f1, f3].");
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("f0", DataTypes.STRING())
                                        .column("f1", DataTypes.BIGINT())
                                        .column("f3", DataTypes.STRING())
                                        .enableAutoIncrement("f1")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Auto increment column can only be used in primary-key table.");
    }

    @Test
    void testReassignFieldId() {
        // Schema.Builder.column will reassign field id in flatten order.
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.STRING().copy(false))
                        .column(
                                "f1",
                                DataTypes.ROW(
                                        DataTypes.FIELD("n0", DataTypes.TINYINT(), 0),
                                        DataTypes.FIELD("n1", DataTypes.STRING(), 1),
                                        DataTypes.FIELD(
                                                "n2",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "m1", DataTypes.TINYINT(), 0)),
                                                2)))
                        .column(
                                "f2",
                                DataTypes.ROW(
                                        DataTypes.FIELD("n0", DataTypes.TINYINT(), 0),
                                        DataTypes.FIELD("n1", DataTypes.STRING(), 1)))
                        .column("f3", DataTypes.STRING())
                        .primaryKey("f0")
                        .build();
        assertThat(schema.getColumnIds()).containsExactly(0, 1, 6, 9);
        RowType expectedType =
                new RowType(
                        true,
                        Arrays.asList(
                                DataTypes.FIELD("f0", DataTypes.STRING().copy(false), 0),
                                DataTypes.FIELD(
                                        "f1",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("n0", DataTypes.TINYINT(), 2),
                                                DataTypes.FIELD("n1", DataTypes.STRING(), 3),
                                                DataTypes.FIELD(
                                                        "n2",
                                                        DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "m1",
                                                                        DataTypes.TINYINT(),
                                                                        5)),
                                                        4)),
                                        1),
                                DataTypes.FIELD(
                                        "f2",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("n0", DataTypes.TINYINT(), 7),
                                                DataTypes.FIELD("n1", DataTypes.STRING(), 8)),
                                        6),
                                DataTypes.FIELD("f3", DataTypes.STRING(), 9)));
        assertThat(schema.getRowType().equalsWithFieldId(expectedType)).isTrue();

        // Schema.Builder.fromColumns preserves field IDs when column IDs are set.
        List<Schema.Column> columns =
                Arrays.asList(
                        new Schema.Column("f0", DataTypes.STRING().copy(false), null, 0),
                        new Schema.Column(
                                "f1",
                                DataTypes.ROW(
                                        DataTypes.FIELD("n0", DataTypes.TINYINT(), 0),
                                        DataTypes.FIELD("n1", DataTypes.STRING(), 1),
                                        DataTypes.FIELD(
                                                "n2",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "m1", DataTypes.TINYINT(), 1)),
                                                2)),
                                null,
                                1),
                        new Schema.Column(
                                "f2",
                                DataTypes.ROW(
                                        DataTypes.FIELD("n0", DataTypes.TINYINT(), 0),
                                        DataTypes.FIELD("n1", DataTypes.STRING(), 1)),
                                null,
                                2));
        assertThatThrownBy(() -> Schema.newBuilder().fromColumns(columns).build())
                .hasMessageContaining(
                        "All field IDs (including nested fields) must be unique. Found 3 unique IDs but expected 9");
        List<Schema.Column> columns2 =
                Arrays.asList(
                        new Schema.Column("f0", DataTypes.STRING().copy(false), null, 0),
                        new Schema.Column(
                                "f1",
                                DataTypes.ROW(
                                        DataTypes.FIELD("n0", DataTypes.TINYINT(), 6),
                                        DataTypes.FIELD("n1", DataTypes.STRING(), 7),
                                        DataTypes.FIELD(
                                                "n2",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "m1", DataTypes.TINYINT(), 11)),
                                                8)),
                                null,
                                1),
                        new Schema.Column(
                                "f2",
                                DataTypes.ROW(
                                        DataTypes.FIELD("n0", DataTypes.TINYINT(), 9),
                                        DataTypes.FIELD("n1", DataTypes.STRING(), 10)),
                                null,
                                2));
        schema = Schema.newBuilder().fromColumns(columns2).build();
        assertThat(schema.getColumnIds()).containsExactly(0, 1, 2);
        expectedType =
                new RowType(
                        true,
                        Arrays.asList(
                                DataTypes.FIELD("f0", DataTypes.STRING().copy(false), 0),
                                DataTypes.FIELD(
                                        "f1",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("n0", DataTypes.TINYINT(), 6),
                                                DataTypes.FIELD("n1", DataTypes.STRING(), 7),
                                                DataTypes.FIELD(
                                                        "n2",
                                                        DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "m1",
                                                                        DataTypes.TINYINT(),
                                                                        11)),
                                                        8)),
                                        1),
                                DataTypes.FIELD(
                                        "f2",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("n0", DataTypes.TINYINT(), 9),
                                                DataTypes.FIELD("n1", DataTypes.STRING(), 10)),
                                        2)));
        assertThat(schema.getRowType().equalsWithFieldId(expectedType)).isTrue();
    }

    @Test
    void testFromColumnsWithUnknownColumnIds() {
        RowType nestedType =
                DataTypes.ROW(
                        DataTypes.FIELD("n0", DataTypes.INT().copy(false), "nested comment"),
                        DataTypes.FIELD(
                                "n1", DataTypes.ROW(DataTypes.FIELD("m0", DataTypes.STRING()))));
        List<Schema.Column> columns =
                Arrays.asList(
                        new Schema.Column("f0", DataTypes.STRING()),
                        new Schema.Column("f1", nestedType, "row comment"),
                        new Schema.Column("f2", DataTypes.BIGINT(), "aggregate comment")
                                .withAggFunction(AggFunctions.SUM()));

        Schema.Builder builder = Schema.newBuilder().fromColumns(columns);
        Schema schema = builder.build();

        assertThat(schema.getColumnIds()).containsExactly(0, 1, 5);
        assertThat(schema.getHighestFieldId()).isEqualTo(5);
        RowType expectedType =
                DataTypes.ROW(
                        DataTypes.FIELD("n0", DataTypes.INT().copy(false), "nested comment", 2),
                        DataTypes.FIELD(
                                "n1",
                                DataTypes.ROW(DataTypes.FIELD("m0", DataTypes.STRING(), 4)),
                                3));
        assertThat(((RowType) schema.getColumn("f1").getDataType()).equalsWithFieldId(expectedType))
                .isTrue();
        assertThat(schema.getColumn("f1").getComment()).contains("row comment");
        assertThat(schema.getColumn("f2").getComment()).contains("aggregate comment");
        assertThat(schema.getColumn("f2").getAggFunction()).contains(AggFunctions.SUM());
        assertThat(columns)
                .extracting(Schema.Column::getColumnId)
                .containsOnly(Schema.Column.UNKNOWN_COLUMN_ID);
        assertThat(nestedType.getFields())
                .extracting(field -> field.getFieldId())
                .containsExactly(-1, -1);

        Schema extendedSchema = builder.column("f3", DataTypes.STRING()).build();
        assertThat(extendedSchema.getColumnIds()).containsExactly(0, 1, 5, 6);
        assertThat(extendedSchema.getHighestFieldId()).isEqualTo(6);
    }

    @Test
    void testFromColumnsWithUnknownColumnIdAndAssignedNestedFieldId() {
        assertMixedFieldIdsRejected(
                Schema.Column.UNKNOWN_COLUMN_ID, Schema.Column.UNKNOWN_COLUMN_ID, 2);
    }

    @Test
    void testFromColumnsWithAssignedColumnIdAndUnknownNestedFieldId() {
        assertMixedFieldIdsRejected(0, 1, Schema.Column.UNKNOWN_COLUMN_ID);
    }

    @Test
    void testFromColumnsWithMixedColumnIds() {
        List<Schema.Column> columns =
                Arrays.asList(
                        new Schema.Column("f0", DataTypes.INT(), null, 0),
                        new Schema.Column("f1", DataTypes.STRING()));

        assertThatThrownBy(() -> Schema.newBuilder().fromColumns(columns))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testSchemaBuilderColumnWithAggFunction() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("sum_val", DataTypes.BIGINT(), AggFunctions.SUM())
                        .column("max_val", DataTypes.INT(), AggFunctions.MAX())
                        .column("min_val", DataTypes.INT(), AggFunctions.MIN())
                        .column("last_val", DataTypes.STRING(), AggFunctions.LAST_VALUE())
                        .column(
                                "last_non_null",
                                DataTypes.STRING(),
                                AggFunctions.LAST_VALUE_IGNORE_NULLS())
                        .column("first_val", DataTypes.STRING(), AggFunctions.FIRST_VALUE())
                        .column(
                                "first_non_null",
                                DataTypes.STRING(),
                                AggFunctions.FIRST_VALUE_IGNORE_NULLS())
                        .column("listagg_val", DataTypes.STRING(), AggFunctions.LISTAGG())
                        .column("string_agg_val", DataTypes.STRING(), AggFunctions.STRING_AGG())
                        .column("bool_and_val", DataTypes.BOOLEAN(), AggFunctions.BOOL_AND())
                        .column("bool_or_val", DataTypes.BOOLEAN(), AggFunctions.BOOL_OR())
                        .primaryKey("id")
                        .build();

        assertThat(schema.getAggFunction("sum_val").get()).isEqualTo(AggFunctions.SUM());
        assertThat(schema.getAggFunction("max_val").get()).isEqualTo(AggFunctions.MAX());
        assertThat(schema.getAggFunction("min_val").get()).isEqualTo(AggFunctions.MIN());
        assertThat(schema.getAggFunction("last_val").get()).isEqualTo(AggFunctions.LAST_VALUE());
        assertThat(schema.getAggFunction("last_non_null").get())
                .isEqualTo(AggFunctions.LAST_VALUE_IGNORE_NULLS());
        assertThat(schema.getAggFunction("first_val").get()).isEqualTo(AggFunctions.FIRST_VALUE());
        assertThat(schema.getAggFunction("first_non_null").get())
                .isEqualTo(AggFunctions.FIRST_VALUE_IGNORE_NULLS());
        assertThat(schema.getAggFunction("listagg_val").get()).isEqualTo(AggFunctions.LISTAGG());
        assertThat(schema.getAggFunction("string_agg_val").get())
                .isEqualTo(AggFunctions.STRING_AGG());
        assertThat(schema.getAggFunction("bool_and_val").get()).isEqualTo(AggFunctions.BOOL_AND());
        assertThat(schema.getAggFunction("bool_or_val").get()).isEqualTo(AggFunctions.BOOL_OR());
    }

    @Test
    void testSchemaBuilderColumnWithAggFunctionThrowsExceptionForPrimaryKey() {
        assertThatThrownBy(
                        () ->
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT(), AggFunctions.SUM())
                                        .column("value", DataTypes.BIGINT())
                                        .primaryKey("id")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot set aggregation function for primary key column");
    }

    @Test
    void testSchemaEqualityWithAggFunction() {
        Schema schema1 =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BIGINT(), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();

        Schema schema2 =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BIGINT(), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();

        Schema schema3 =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BIGINT(), AggFunctions.MAX())
                        .primaryKey("id")
                        .build();

        assertThat(schema1).isEqualTo(schema2);
        assertThat(schema1).isNotEqualTo(schema3);
    }

    @Test
    void testPrimaryKeySchemaSurvivesJsonRoundTripAsHashKey() {
        // A primary-key schema is serialized to JSON when it is persisted (e.g. to
        // ZooKeeper via SchemaZNode) and deserialized when it is read back. The reloaded
        // schema is equal() to the in-memory one, so per the Object.hashCode() contract
        // ("If two objects are equal according to the equals(Object) method, then calling
        // the hashCode method on each of the two objects must produce the same integer
        // result.") it must also hash equally and remain usable as a key in hash-based
        // collections. Before this fix, Schema.PrimaryKey.hashCode() folded in
        // super.hashCode() (the Object identity hash) while equals() compares only the
        // column names, so a reloaded schema could not be found in a HashSet/HashMap.
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BIGINT())
                        .primaryKey("id")
                        .build();

        Schema reloaded = Schema.fromJsonBytes(schema.toJsonBytes());

        // Root cause: the two equal primary keys must hash equally.
        Schema.PrimaryKey primaryKey = schema.getPrimaryKey().get();
        Schema.PrimaryKey reloadedPrimaryKey = reloaded.getPrimaryKey().get();
        assertThat(reloadedPrimaryKey).isEqualTo(primaryKey);
        assertThat(reloadedPrimaryKey.hashCode()).isEqualTo(primaryKey.hashCode());

        // The violation propagates to the enclosing Schema, which includes the primary key.
        assertThat(reloaded).isEqualTo(schema);
        assertThat(reloaded.hashCode()).isEqualTo(schema.hashCode());

        // A reloaded schema must be found in a hash-based collection of schemas.
        Set<Schema> schemas = new HashSet<>();
        schemas.add(schema);
        assertThat(schemas.contains(reloaded)).isTrue();

        // equals() intentionally ignores constraintName, so two primary keys with the same
        // columns but different constraint names are equal and therefore must hash equally.
        // This pins the fix to hashing columnNames only: a hashCode over constraintName would
        // pass the round-trip assertions above (the serde regenerates an identical name) but
        // would break this contract.
        Schema.PrimaryKey generatedName =
                new Schema.PrimaryKey("PK_id", Collections.singletonList("id"));
        Schema.PrimaryKey customName =
                new Schema.PrimaryKey("custom_pk", Collections.singletonList("id"));
        assertThat(customName).isEqualTo(generatedName);
        assertThat(customName.hashCode()).isEqualTo(generatedName.hashCode());
    }

    @Test
    void testSchemaFromSchemaPreservesAggFunction() {
        Schema original =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BIGINT(), AggFunctions.SUM())
                        .column("max_val", DataTypes.INT(), AggFunctions.MAX())
                        .primaryKey("id")
                        .build();

        Schema copied = Schema.newBuilder().fromSchema(original).build();

        assertThat(copied.getAggFunction("value")).isPresent();
        assertThat(copied.getAggFunction("value").get()).isEqualTo(AggFunctions.SUM());
        assertThat(copied.getAggFunction("max_val")).isPresent();
        assertThat(copied.getAggFunction("max_val").get()).isEqualTo(AggFunctions.MAX());
    }

    @Test
    void testSchemaFromSchemaPreservesAutoIncrement() {
        Schema original =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BIGINT())
                        .primaryKey("id")
                        .enableAutoIncrement("value")
                        .build();

        Schema copied = Schema.newBuilder().fromSchema(original).build();
        assertThat(copied).isEqualTo(original);
    }

    @Test
    void testListaggWithCustomDelimiter() {
        // Test LISTAGG with default delimiter (comma)
        Schema schemaDefault =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("tags", DataTypes.STRING(), AggFunctions.LISTAGG())
                        .primaryKey("id")
                        .build();

        assertThat(schemaDefault.getAggFunction("tags")).isPresent();
        assertThat(schemaDefault.getAggFunction("tags").get()).isEqualTo(AggFunctions.LISTAGG());
        assertThat(schemaDefault.getAggFunction("tags").get().hasParameters()).isFalse();

        // Test LISTAGG with custom delimiter
        Schema schemaCustom =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("tags", DataTypes.STRING(), AggFunctions.LISTAGG(";"))
                        .column("values", DataTypes.STRING(), AggFunctions.LISTAGG("|"))
                        .column("paths", DataTypes.STRING(), AggFunctions.LISTAGG("/"))
                        .primaryKey("id")
                        .build();

        assertThat(schemaCustom.getAggFunction("tags")).isPresent();
        assertThat(schemaCustom.getAggFunction("tags").get()).isEqualTo(AggFunctions.LISTAGG(";"));
        assertThat(schemaCustom.getAggFunction("tags").get().getParameter("delimiter"))
                .isEqualTo(";");

        assertThat(schemaCustom.getAggFunction("values")).isPresent();
        assertThat(schemaCustom.getAggFunction("values").get())
                .isEqualTo(AggFunctions.LISTAGG("|"));
        assertThat(schemaCustom.getAggFunction("values").get().getParameter("delimiter"))
                .isEqualTo("|");

        assertThat(schemaCustom.getAggFunction("paths")).isPresent();
        assertThat(schemaCustom.getAggFunction("paths").get()).isEqualTo(AggFunctions.LISTAGG("/"));
        assertThat(schemaCustom.getAggFunction("paths").get().getParameter("delimiter"))
                .isEqualTo("/");

        // Test STRING_AGG with custom delimiter
        Schema schemaStringAgg =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.STRING(), AggFunctions.STRING_AGG(", "))
                        .primaryKey("id")
                        .build();

        assertThat(schemaStringAgg.getAggFunction("items")).isPresent();
        assertThat(schemaStringAgg.getAggFunction("items").get())
                .isEqualTo(AggFunctions.STRING_AGG(", "));
        assertThat(schemaStringAgg.getAggFunction("items").get().getParameter("delimiter"))
                .isEqualTo(", ");
    }

    private static void assertMixedFieldIdsRejected(
            int columnId, int parentFieldId, int nestedFieldId) {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(
                                "parent",
                                DataTypes.ROW(
                                        DataTypes.FIELD("child", DataTypes.INT(), nestedFieldId)),
                                parentFieldId));
        for (DataType dataType :
                Arrays.asList(
                        rowType,
                        DataTypes.ARRAY(rowType),
                        DataTypes.MAP(rowType, DataTypes.STRING()),
                        DataTypes.MAP(DataTypes.STRING(), rowType))) {
            assertThatThrownBy(
                            () ->
                                    Schema.newBuilder()
                                            .fromColumns(
                                                    Collections.singletonList(
                                                            new Schema.Column(
                                                                    "f0", dataType, null,
                                                                    columnId))))
                    .as("Mixed field IDs in %s", dataType)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(
                            "All field IDs (including nested fields) must be set or none of them must be set.");
        }
    }
}
