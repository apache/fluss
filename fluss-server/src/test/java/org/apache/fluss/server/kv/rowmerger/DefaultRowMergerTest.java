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

package org.apache.fluss.server.kv.rowmerger;

import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.exception.InvalidTargetColumnException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.KvRecordReadContext;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.Arrays;

import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.indexedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DefaultRowMerger} delete behavior and sequence group arbitration. */
class DefaultRowMergerTest {

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .primaryKey("id")
                    .build();

    private static final Schema SCHEMA_2 =
            Schema.newBuilder()
                    .fromColumns(
                            Arrays.asList(
                                    new Schema.Column("id", DataTypes.INT(), null, (short) 0),
                                    new Schema.Column("name", DataTypes.STRING(), null, (short) 1),
                                    // add new column at end
                                    new Schema.Column("age", DataTypes.STRING(), null, (short) 2)))
                    .primaryKey("id")
                    .build();

    private BinaryValue createBinaryValue(int id, String name) {
        return new BinaryValue(
                (short) 1, compactedRow(SCHEMA.getRowType(), new Object[] {id, name}));
    }

    private BinaryValue createBinaryValue(int id, String name, String age) {
        return new BinaryValue(
                (short) 2, compactedRow(SCHEMA_2.getRowType(), new Object[] {id, name, age}));
    }

    @ParameterizedTest
    @EnumSource(DeleteBehavior.class)
    void testDefaultRowMerger(DeleteBehavior deleteBehavior) {
        DefaultRowMerger merger = new DefaultRowMerger(KvFormat.COMPACTED, deleteBehavior);
        merger.configureTargetColumns(null, (byte) 1, SCHEMA);

        BinaryValue oldValue = createBinaryValue(1, "old");
        BinaryValue newValue = createBinaryValue(1, "new");

        // Test merge operation - should return new row
        BinaryValue mergedValue = merger.merge(oldValue, newValue);
        assertThat(mergedValue).isSameAs(newValue);

        // Test delete operation - should return null (deleted)
        BinaryValue deletedValue = merger.delete(oldValue);
        assertThat(deletedValue).isNull();
        assertThatThrownBy(() -> merger.conditionalDelete(oldValue, oldValue))
                .isInstanceOf(InvalidKvMutationException.class);

        // Test supportsDelete - should return true
        assertThat(merger.deleteBehavior()).isEqualTo(deleteBehavior);

        // Test schema change.
        merger.configureTargetColumns(null, (byte) 2, SCHEMA_2);
        newValue = createBinaryValue(1, "new2", "20");
        assertThat(merger.merge(oldValue, newValue)).isSameAs(newValue);
        assertThat(merger.delete(newValue)).isNull();
    }

    @ParameterizedTest
    @EnumSource(DeleteBehavior.class)
    void testPartialUpdateRowMergerDeleteBehavior(DeleteBehavior deleteBehavior) {
        DefaultRowMerger merger = new DefaultRowMerger(KvFormat.COMPACTED, deleteBehavior);

        // Explicit full schema ({id, name}) matches plain merger behavior (same as null targets).
        RowMerger partialMerger =
                merger.configureTargetColumns(new int[] {0, 1}, (byte) 1, SCHEMA); // id + name
        assertThat(partialMerger).isSameAs(merger);

        BinaryValue oldValue = createBinaryValue(1, "old");

        BinaryValue ignoredValue = partialMerger.delete(oldValue);
        assertThat(ignoredValue).isNull();
        assertThat(partialMerger.deleteBehavior()).isEqualTo(deleteBehavior);

        assertThat(partialMerger.merge(null, oldValue)).isEqualTo(oldValue);

        // schema change then partial update (only id + age; omit name).
        partialMerger = merger.configureTargetColumns(new int[] {0, 2}, (byte) 2, SCHEMA_2);
        BinaryValue newValue = createBinaryValue(1, null, "20");
        BinaryValue mergeValue = createBinaryValue(1, "old", "20");
        assertThat(partialMerger.merge(oldValue, newValue)).isEqualTo(mergeValue);
        assertThat(partialMerger.delete(mergeValue)).isEqualTo(createBinaryValue(1, "old", null));
    }

    private static BinaryValue value(Schema schema, Object... fields) {
        return new BinaryValue((short) 1, compactedRow(schema.getRowType(), fields));
    }

    @ParameterizedTest
    @CsvSource({"COMPACTED,false", "COMPACTED,true", "INDEXED,false", "INDEXED,true"})
    void testConditionalDeleteRequiresCompleteSequence(KvFormat format, boolean remove)
            throws Exception {
        DataType integer = DataTypes.INT();
        Schema schema =
                Schema.newBuilder()
                        .column("id", integer.copy(false))
                        .column("epoch", integer)
                        .column("ts", integer.copy(false))
                        .column("v", integer)
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("epoch", "ts")
                                        .columns("v")
                                        .removeRecordOnDelete(remove)
                                        .build())
                        .build();
        RowMerger merger =
                new DefaultRowMerger(format, DeleteBehavior.ALLOW)
                        .configureTargetColumns(null, (short) 1, schema);
        RowType nullable = RowType.of(integer, integer, integer, integer);
        Object[] fields = {null, 20, null, null};
        BinaryRow sparse =
                format == KvFormat.COMPACTED
                        ? compactedRow(nullable, fields)
                        : indexedRow(nullable, fields);
        BinaryValue stored = sequenceRow(format, schema, 1, 10, 5, 42);
        byte[] original = stored.encodeValue();
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        1, Integer.MAX_VALUE, new UnmanagedPagedOutputView(100), format, true)) {
            builder.append(MutationType.DELETE, new byte[] {1}, sparse);
            builder.append(
                    MutationType.UPSERT,
                    new byte[] {2},
                    sequenceRow(format, schema, 2, 30, 6, 7).row);
            KvRecordBatch batch = DefaultKvRecordBatch.pointToBytesView(builder.build());
            KvRecordReadContext context =
                    KvRecordReadContext.createReadContext(
                            format, new TestingSchemaGetter(1, schema));
            BinaryValue delete =
                    new BinaryValue((short) 1, batch.records(context).iterator().next().getRow());
            assertThatThrownBy(() -> merger.conditionalDelete(stored, delete))
                    .isInstanceOf(InvalidKvMutationException.class)
                    .hasMessageContaining("Sequence column 'ts' must not be null");
            assertThat(stored.encodeValue()).containsExactly(original);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFullRowWithNonNullableSequence(boolean remove) {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT().copy(false))
                        .column("a", DataTypes.INT().copy(false))
                        .column("b", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts")
                                        .columns("a", "b")
                                        .removeRecordOnDelete(remove)
                                        .build())
                        .build();
        BinaryValue stored = value(schema, 1, 100, 2, 3);
        DefaultRowMerger merger = new DefaultRowMerger(KvFormat.COMPACTED, DeleteBehavior.ALLOW);
        for (int[] targets : new int[][] {null, {0, 1, 2, 3}}) {
            RowMerger full = merger.configureTargetColumns(targets, (short) 1, schema);
            assertThat(full.merge(stored, value(schema, 1, 99, 4, 5))).isSameAs(stored);
            assertThat(full.delete(stored)).isNull();
            if (remove) {
                assertThat(full.conditionalDelete(stored, stored)).isNull();
            } else {
                assertThatThrownBy(() -> full.conditionalDelete(stored, stored))
                        .isInstanceOf(InvalidKvMutationException.class)
                        .hasMessageContaining("NOT NULL column 'a'");
            }
        }
    }

    private static final Schema GROUPED =
            Schema.newBuilder()
                    .fromSchema(SCHEMA)
                    .column("ts", DataTypes.INT())
                    .column("note", DataTypes.STRING())
                    .sequenceGroup(
                            Schema.SequenceGroup.builder("g")
                                    .sequenceBy("ts")
                                    .columns("name")
                                    .build())
                    .build();

    @Test
    void testOverwriteIgnoresSequenceGroups() {
        DefaultRowMerger merger = DefaultRowMerger.forOverwrite(KvFormat.COMPACTED);
        BinaryValue stored = value(GROUPED, 1, "stored", 100, "keep");
        BinaryValue older = value(GROUPED, 1, "older", 99, "new");
        BinaryValue missing = value(GROUPED, 1, "missing", null, "new");
        for (int[] targets : new int[][] {null, {0, 1, 2, 3}}) {
            RowMerger full = merger.configureTargetColumns(targets, (short) 1, GROUPED);
            assertThat(full).isSameAs(merger);
            assertThat(full.merge(stored, older)).isEqualTo(older);
            assertThat(full.merge(stored, missing)).isEqualTo(missing);
            assertThat(full.merge(null, missing)).isEqualTo(missing);
            assertThat(full.delete(stored)).isNull();
        }

        RowMerger group = merger.configureTargetColumns(new int[] {0, 1, 2}, (short) 1, GROUPED);
        assertThat(group.merge(stored, older)).isEqualTo(value(GROUPED, 1, "older", 99, "keep"));
        assertThat(group.merge(stored, missing))
                .isEqualTo(value(GROUPED, 1, "missing", null, "keep"));
        assertThat(group.delete(stored)).isEqualTo(value(GROUPED, 1, null, null, "keep"));

        RowMerger name = merger.configureTargetColumns(new int[] {0, 1}, (short) 1, GROUPED);
        assertThat(name.merge(stored, older)).isEqualTo(value(GROUPED, 1, "older", 100, "keep"));
        assertThat(name.merge(stored, missing))
                .isEqualTo(value(GROUPED, 1, "missing", 100, "keep"));
        assertThat(name.delete(stored)).isEqualTo(value(GROUPED, 1, null, 100, "keep"));
    }

    @Test
    void testFirstWriteWithSkippedGroup() {
        Schema schema = GROUPED;
        DefaultRowMerger merger = new DefaultRowMerger(KvFormat.COMPACTED, DeleteBehavior.ALLOW);
        RowMerger full = merger.configureTargetColumns(null, (short) 1, schema);
        BinaryValue incoming = value(schema, 1, "ignored", null, "accepted");
        assertThat(full.merge(null, incoming)).isEqualTo(value(schema, 1, null, null, "accepted"));
        // A missing sequence in a short row compares like NULL.
        BinaryValue shortRow = createBinaryValue(1, "stored");
        assertThat(full.merge(shortRow, incoming))
                .isEqualTo(value(schema, 1, "stored", null, "accepted"));
        assertThat(full.merge(shortRow, value(schema, 1, "new", 1, "a")))
                .isEqualTo(value(schema, 1, "new", 1, "a"));

        RowMerger keys = merger.configureTargetColumns(new int[] {0}, (short) 1, schema);
        RowMerger note = merger.configureTargetColumns(new int[] {0, 3}, (short) 1, schema);
        assertThatThrownBy(() -> note.conditionalDelete(incoming, incoming))
                .isInstanceOf(InvalidKvMutationException.class);
        assertThat(keys.merge(null, incoming)).isEqualTo(value(schema, 1, null, null, null));
    }

    @Test
    void testWholeRowSequenceGroup() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts")
                                        .allColumns()
                                        .build())
                        .build();
        RowMerger full =
                new DefaultRowMerger(KvFormat.COMPACTED, DeleteBehavior.ALLOW)
                        .configureTargetColumns(null, (short) 1, schema);
        BinaryValue stored = value(schema, 1, 10, 20, 30);
        assertThat(full.merge(null, value(schema, 1, null, 2, 3))).isNull();
        assertThat(full.merge(stored, value(schema, 1, 9, 2, 3))).isEqualTo(stored);
        BinaryValue correction = value(schema, 1, 10, 2, null);
        assertThat(full.merge(stored, correction)).isEqualTo(correction);
    }

    @Test
    void testRejectSplitSequenceGroup() {
        DefaultRowMerger merger = new DefaultRowMerger(KvFormat.COMPACTED, DeleteBehavior.ALLOW);
        for (int target : new int[] {1, 2}) {
            assertThatThrownBy(
                            () ->
                                    merger.configureTargetColumns(
                                            new int[] {0, target}, (short) 1, GROUPED))
                    .isInstanceOf(InvalidTargetColumnException.class);
        }
    }

    @Test
    void testCompositeSequenceInDeclarationOrder() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("minor", DataTypes.INT())
                        .column("major", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("major", "minor")
                                        .columns("v")
                                        .build())
                        .build();
        RowMerger merger =
                new DefaultRowMerger(KvFormat.COMPACTED, DeleteBehavior.ALLOW)
                        .configureTargetColumns(null, (short) 1, schema);
        BinaryValue stored = value(schema, 1, 2, 100, 5);
        BinaryValue higher = value(schema, 1, 3, 1, 6);
        BinaryValue tie = value(schema, 1, 3, 100, 5);
        assertThat(merger.merge(stored, higher)).isEqualTo(higher);
        assertThat(merger.merge(higher, stored)).isEqualTo(higher);
        assertThat(merger.merge(stored, tie)).isEqualTo(tie);
        assertThat(merger.merge(stored, value(schema, 1, 3, 99, 5))).isSameAs(stored);

        BinaryValue missingMajor = value(schema, 1, 3, 999, null);
        BinaryValue lowerMinor = value(schema, 1, 2, 100, null);
        assertThat(merger.merge(stored, missingMajor)).isSameAs(stored);
        assertThat(merger.merge(missingMajor, stored)).isEqualTo(stored);
        assertThat(merger.merge(lowerMinor, missingMajor)).isEqualTo(missingMajor);
        assertThat(merger.merge(missingMajor, lowerMinor)).isEqualTo(missingMajor);
        assertThat(merger.merge(null, value(schema, 1, 4, null, null))).isNull();
    }

    @Test
    void testSupportedSequenceColumnTypesOrderTheirGroup() {
        Object[][] cases = {
            {DataTypes.BOOLEAN(), true, false},
            {DataTypes.TINYINT(), (byte) 1, (byte) -1},
            {DataTypes.SMALLINT(), (short) 256, (short) 255},
            {DataTypes.INT(), 101, 100},
            {DataTypes.BIGINT(), 101L, 100L},
            {DataTypes.FLOAT(), 0.0f, -0.0f},
            {DataTypes.DOUBLE(), Double.NaN, Double.POSITIVE_INFINITY},
            {
                DataTypes.DECIMAL(38, 10),
                Decimal.fromBigDecimal(new BigDecimal("12345678901234567890.0000000001"), 38, 10),
                Decimal.fromBigDecimal(new BigDecimal("12345678901234567890.0000000000"), 38, 10)
            },
            {DataTypes.CHAR(4), "abce", "abcd"},
            {DataTypes.STRING(), "abc", "ab"},
            {DataTypes.BINARY(1), new byte[] {(byte) 0x80}, new byte[] {0x7f}},
            {DataTypes.BYTES(), new byte[] {(byte) 0x80}, new byte[] {0x7f}},
            {DataTypes.DATE(), 1, -1},
            {DataTypes.TIME(), 101, 100},
            {DataTypes.TIMESTAMP(3), TimestampNtz.fromMillis(101), TimestampNtz.fromMillis(100)},
            {
                DataTypes.TIMESTAMP(9),
                TimestampNtz.fromMillis(100, 1),
                TimestampNtz.fromMillis(100, 0)
            },
            {
                DataTypes.TIMESTAMP_LTZ(9),
                TimestampLtz.fromEpochMillis(100, 1),
                TimestampLtz.fromEpochMillis(100, 0)
            }
        };
        for (Object[] values : cases) {
            for (KvFormat format : KvFormat.values()) {
                assertSequenceOrder(format, (DataType) values[0], values[1], values[2]);
            }
        }
    }

    private static void assertSequenceOrder(
            KvFormat format, DataType sequenceType, Object newer, Object older) {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("a", DataTypes.STRING())
                        .column("g", sequenceType)
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("first")
                                        .sequenceBy("g")
                                        .columns("a")
                                        .build())
                        .primaryKey("k")
                        .build();
        RowMerger merger =
                new DefaultRowMerger(format, DeleteBehavior.ALLOW)
                        .configureTargetColumns(null, (short) 1, schema);
        BinaryValue low = sequenceRow(format, schema, 1, "old", older);
        BinaryValue high = sequenceRow(format, schema, 1, "new", newer);
        assertThat(merger.merge(low, high)).as("%s %s", format, sequenceType).isEqualTo(high);
        assertThat(merger.merge(high, low)).as("%s %s", format, sequenceType).isEqualTo(high);
    }

    private static BinaryValue sequenceRow(KvFormat format, Schema schema, Object... fields) {
        return format == KvFormat.COMPACTED
                ? value(schema, fields)
                : new BinaryValue((short) 1, indexedRow(schema.getRowType(), fields));
    }
}
