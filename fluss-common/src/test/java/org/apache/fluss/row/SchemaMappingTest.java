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

package org.apache.fluss.row;

import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.SchemaChangeException;
import org.apache.fluss.row.serializer.RowSerializer;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.util.Arrays;

import static org.apache.fluss.types.DataTypes.BIGINT;
import static org.apache.fluss.types.DataTypes.INT;
import static org.apache.fluss.types.DataTypes.ROW;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SchemaMapping}. */
class SchemaMappingTest {
    private static final DataField A = new DataField("a", INT(), 0);
    private static final DataField B = new DataField("b", INT(), 1);
    private static final DataField X = new DataField("x", INT(), 2);

    @Test
    void testForwardCheckBindsOnlyRequiredFields() {
        RowType reader = ROW(A, B);
        SchemaMapping.validateReader(reader, ROW(A, X, B), null);
        for (RowType current :
                Arrays.asList(
                        ROW(A),
                        ROW(A, new DataField("amount", INT(), 1)),
                        ROW(A, new DataField("b", BIGINT(), 1)),
                        ROW(A, new DataField("b", INT(), 3)))) {
            SchemaMapping.validateReader(reader, current, new int[] {0});
            assertThatThrownBy(() -> SchemaMapping.validateReader(reader, current, new int[] {1}))
                    .isInstanceOf(SchemaChangeException.class)
                    .hasMessageContaining("required field 'b' (ID 1)");
        }
    }

    @Test
    void testNestedSelectionBindsThePathAndWholeRowBindsAllDescendants() {
        DataField parent = new DataField("p", ROW(A, B), 4);
        RowType reader = ROW(X, parent);
        DataField recreated = new DataField("b", INT(), 5);
        RowType current = ROW(X, new DataField("p", ROW(A, recreated), 4));
        assertThat(reader).isEqualTo(current);
        assertThat(SchemaMapping.resolveFieldIds(reader, new int[] {1, 2, 0, 4}))
                .containsExactly(1, 0, 1, 1);
        SchemaMapping.validateReaderById(reader, current, new int[] {0, 2, 0});
        assertThatThrownBy(() -> SchemaMapping.validateReaderById(reader, current, new int[] {1}))
                .isInstanceOf(SchemaChangeException.class);
        assertThatThrownBy(() -> SchemaMapping.validateReaderById(reader, current, new int[] {4}))
                .isInstanceOf(SchemaChangeException.class);
        assertThatThrownBy(() -> SchemaMapping.validateReaderById(reader, current, null))
                .isInstanceOf(SchemaChangeException.class);
        assertThatThrownBy(() -> SchemaMapping.resolveFieldIds(reader, new int[] {5}))
                .isInstanceOf(InvalidColumnProjectionException.class);
        RowType renamed = ROW(X, new DataField("q", ROW(A, B), 4));
        assertThatThrownBy(() -> SchemaMapping.validateReaderById(reader, renamed, new int[] {0}))
                .isInstanceOf(SchemaChangeException.class)
                .hasMessageContaining("required field 'p'");

        SchemaMapping mapping = SchemaMapping.create(reader, current, null);
        InternalRow row =
                mapping.createOutputRow().replaceRow(GenericRow.of(1, GenericRow.of(2, 3)));
        assertThat(row.getRow(1, 2).getInt(0)).isEqualTo(2);
        assertThat(row.getRow(1, 2).isNullAt(1)).isTrue();
    }

    @Test
    void testPhysicalProjectionAndReaderOrder() {
        RowType writer = ROW(A, B, new DataField("c", INT(), 3));
        RowType reader = ROW(A, X, new DataField("amount", INT(), 1), new DataField("b", INT(), 4));
        int[] fields = {2, 1, 0, 2, 3};
        int[] physical = SchemaMapping.physicalProjection(writer, reader, fields);
        assertThat(physical).containsExactly(0, 1);
        SchemaMapping mapping = SchemaMapping.create(writer.project(physical), reader, fields);
        assertThat(Arrays.stream(fields).map(mapping::sourceIndex).toArray())
                .containsExactly(1, -1, 0, 1, -1);
        assertThat(mapping.requiresConversion()).isFalse();
        InternalRow row = mapping.createOutputRow().replaceRow(GenericRow.of(10, 20));
        assertThat(row.getInt(0)).isEqualTo(10);
        assertThat(row.isNullAt(1)).isTrue();
        assertThat(row.getInt(2)).isEqualTo(20);
        assertThat(row.isNullAt(3)).isTrue();
    }

    @Test
    void testAllAndEmptySelections() {
        RowType writer = ROW(A, B);
        RowType reader = ROW(A, new DataField("amount", INT(), 1));
        SchemaMapping all = SchemaMapping.create(writer, reader, null);
        assertThat(SchemaMapping.resolveFieldIds(reader, null)).containsExactly(0, 1);
        assertThat(all.createOutputRow()).isNull();
        assertThat(SchemaMapping.physicalProjection(writer, reader, new int[0])).isEmpty();
        SchemaMapping empty = SchemaMapping.create(writer, reader, new int[0]);
        assertThat(empty.createOutputRow().getIndexMapping()).containsExactly(-1, -1);
        SchemaMapping.validateReader(reader, writer, new int[0]);
    }

    @Test
    void testSparseOutputViewsHaveIndependentNestedRows() {
        RowType writer = ROW(new DataField("p", ROW(A, B), 3));
        RowType reader =
                ROW(
                        new DataField("required", INT().copy(false), 4),
                        new DataField("p", ROW(A, X, new DataField("amount", BIGINT(), 1)), 3));
        int[] fields = {1};
        SchemaMapping mapping = SchemaMapping.create(writer, reader, fields);
        assertThat(mapping.requiresConversion()).isTrue();
        ProjectedRow first = mapping.createOutputRow();
        ProjectedRow second = mapping.createOutputRow();
        first.replaceRow(GenericRow.of(GenericRow.of(1, 2)));
        assertThat(first.isNullAt(0)).isTrue();
        InternalRow nested = first.getRow(1, 3);
        second.replaceRow(GenericRow.of(GenericRow.of(null, 3)));
        assertThat(second.getRow(1, 3).isNullAt(0)).isTrue();
        assertThat(second.getRow(1, 3).getLong(2)).isEqualTo(3L);
        assertThat(nested.getInt(0)).isEqualTo(1);
        assertThat(nested.isNullAt(1)).isTrue();
        assertThat(nested.getLong(2)).isEqualTo(2L);
        first.replaceRow(new GenericRow(1));
        assertThat(first.isNullAt(1)).isTrue();
    }

    @ParameterizedTest
    @EnumSource(
            value = BinaryRow.BinaryRowFormat.class,
            names = {"INDEXED", "COMPACTED"})
    void testDecodeBeforeWidening(BinaryRow.BinaryRowFormat format) {
        RowType writer =
                ROW(
                        new DataField("tiny", DataTypes.TINYINT(), 0),
                        new DataField("small", DataTypes.SMALLINT(), 1),
                        new DataField("n", INT(), 2),
                        new DataField("f", DataTypes.FLOAT(), 3),
                        new DataField("d", DataTypes.DECIMAL(18, 2), 4));
        RowType reader =
                ROW(
                        new DataField("tiny", DataTypes.SMALLINT(), 0),
                        new DataField("small", INT(), 1),
                        new DataField("n", BIGINT(), 2),
                        new DataField("f", DataTypes.DOUBLE(), 3),
                        new DataField("d", DataTypes.DECIMAL(38, 2), 4));
        RowSerializer serializer =
                new RowSerializer(writer.getFieldTypes().toArray(new DataType[0]), format);
        BigDecimal value = new BigDecimal("-1234567890123456.78");
        BinaryRow stored =
                serializer.toBinaryRow(
                        GenericRow.of(
                                Byte.MIN_VALUE,
                                Short.MIN_VALUE,
                                Integer.MIN_VALUE,
                                1.25f,
                                Decimal.fromBigDecimal(value, 18, 2)));
        InternalRow result =
                SchemaMapping.create(writer, reader, null).createOutputRow().replaceRow(stored);
        assertThat(result.getShort(0)).isEqualTo((short) Byte.MIN_VALUE);
        assertThat(result.getInt(1)).isEqualTo(Short.MIN_VALUE);
        assertThat(result.getLong(2)).isEqualTo(Integer.MIN_VALUE);
        assertThat(result.getDouble(3)).isEqualTo(1.25d);
        Decimal decimal = result.getDecimal(4, 38, 2);
        assertThat(decimal.precision()).isEqualTo(38);
        assertThat(decimal.toBigDecimal()).isEqualTo(value);

        RowType wide = ROW(new DataField("tiny", BIGINT(), 0), new DataField("small", BIGINT(), 1));
        InternalRow widened =
                SchemaMapping.create(writer, wide, null).createOutputRow().replaceRow(stored);
        assertThat(widened.getLong(0)).isEqualTo(Byte.MIN_VALUE);
        assertThat(widened.getLong(1)).isEqualTo(Short.MIN_VALUE);
    }

    @Test
    void testNullabilityDoesNotChangeHistoricalEncoding() {
        RowType nullable = ROW(A);
        RowType required = ROW(new DataField("a", INT().copy(false), 0));
        assertThat(SchemaMapping.create(nullable, required, null).createOutputRow()).isNull();
        assertThat(SchemaMapping.create(required, nullable, null).createOutputRow()).isNull();
        assertThatThrownBy(() -> SchemaMapping.validateReader(nullable, required, null))
                .isInstanceOf(SchemaChangeException.class);
    }

    @Test
    void testRejectUnsupportedHistoricalTypesAndMissingRequiredFields() {
        RowType writer = ROW(A, new DataField("d", DataTypes.DECIMAL(18, 2), 1));
        for (DataField invalid :
                Arrays.asList(
                        new DataField("n", DataTypes.SMALLINT(), 0),
                        new DataField("n", BIGINT().copy(false), 0),
                        new DataField("d", DataTypes.DECIMAL(19, 3), 1),
                        new DataField("d", DataTypes.DECIMAL(17, 2), 1),
                        new DataField("absent", INT().copy(false), 2))) {
            assertThatThrownBy(() -> SchemaMapping.create(writer, ROW(invalid), null))
                    .isInstanceOf(SchemaChangeException.class);
        }
    }
}
