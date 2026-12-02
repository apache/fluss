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

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.row.BinaryRow.BinaryRowFormat;
import org.apache.fluss.row.array.BinaryArraySplicer;
import org.apache.fluss.row.serializer.ArraySerializer;
import org.apache.fluss.row.serializer.RowSerializer;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;

import static org.apache.fluss.row.BinaryRow.BinaryRowFormat.COMPACTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests Variant access and serialization through the row and array APIs. */
class VariantRowTest {

    @Test
    void testRoundTripAndNullSemantics() {
        Variant value = Variant.fromJson("{\"name\":\"Fluss\",\"items\":[1,null,true]}");
        DataType[] types = {
            DataTypes.STRING(),
            DataTypes.VARIANT(),
            DataTypes.VARIANT(),
            DataTypes.VARIANT(),
            DataTypes.BYTES()
        };
        GenericRow input =
                GenericRow.of(
                        BinaryString.fromString("prefix"),
                        value,
                        Variant.ofNull(),
                        null,
                        new byte[] {1, 2, 3});
        RowSerializer serializer = new RowSerializer(types, COMPACTED);
        BinaryRow encoded = serializer.toBinaryRow(input);
        // Exercise a non-zero row offset with other variable-length fields on both sides.
        byte[] bytes = new byte[encoded.getSizeInBytes() + 13];
        encoded.copyTo(bytes, 13);
        BinaryRow restored = encoded.copy();
        restored.pointTo(MemorySegment.wrap(bytes), 13, encoded.getSizeInBytes());
        for (InternalRow row : new InternalRow[] {input, restored, restored.copy()}) {
            assertThat(row.getVariant(1)).isEqualTo(value);
            assertThat(row.isNullAt(2)).isFalse();
            assertThat(row.getVariant(2).isNull()).isTrue();
            assertThat(row.isNullAt(3)).isTrue();
            assertThat(InternalRow.createFieldGetter(DataTypes.VARIANT(), 3).getFieldOrNull(row))
                    .isNull();
            assertThat(row.getString(0).toString()).isEqualTo("prefix");
            assertThat(row.getBytes(4)).containsExactly(1, 2, 3);
        }
        assertThat(InternalRow.getDataClass(DataTypes.VARIANT())).isEqualTo(Variant.class);
    }

    @Test
    void testNestedValues() {
        Variant value = Variant.fromJson("{\"a\":[1,2]}");
        DataType nestedType = DataTypes.ROW(DataTypes.FIELD("value", DataTypes.VARIANT()));
        DataType[] types = {
            nestedType,
            DataTypes.ARRAY(DataTypes.VARIANT()),
            DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT()),
            DataTypes.ARRAY(nestedType)
        };
        InternalRow row =
                new RowSerializer(types, COMPACTED)
                        .toBinaryRow(
                                GenericRow.of(
                                        GenericRow.of(value),
                                        new GenericArray(
                                                new Object[] {value, null, Variant.ofNull()}),
                                        GenericMap.of(BinaryString.fromString("key"), value),
                                        new GenericArray(new Object[] {GenericRow.of(value)})));
        assertThat(row.getRow(0, 1).getVariant(0)).isEqualTo(value);
        InternalArray array = row.getArray(1);
        assertThat(array.getVariant(0)).isEqualTo(value);
        assertThat(array.isNullAt(1)).isTrue();
        assertThat(array.isNullAt(2)).isFalse();
        assertThat(array.getVariant(2).isNull()).isTrue();
        assertThat(
                        InternalArray.createElementGetter(DataTypes.VARIANT())
                                .getElementOrNull(array, 1))
                .isNull();
        assertThat(row.getMap(2).valueArray().getVariant(0)).isEqualTo(value);
        assertThat(row.getArray(3).getRow(0, 1).getVariant(0)).isEqualTo(value);
    }

    @Test
    void testProjectedAndPaddedRows() {
        Variant value = Variant.ofString("payload");
        InternalRow source = GenericRow.of(7, value, Variant.ofNull(), null);
        ProjectedRow projected = ProjectedRow.from(new int[] {1, 2, 3, -1}).replaceRow(source);
        PaddingRow padded = new PaddingRow(5).replaceRow(projected);
        DataType[] types = {
            DataTypes.VARIANT(),
            DataTypes.VARIANT(),
            DataTypes.VARIANT(),
            DataTypes.VARIANT(),
            DataTypes.VARIANT()
        };
        for (InternalRow row :
                new InternalRow[] {
                    padded, new RowSerializer(types, COMPACTED).toBinaryRow(padded)
                }) {
            assertThat(row.getVariant(0)).isEqualTo(value);
            assertThat(row.isNullAt(1)).isFalse();
            assertThat(row.getVariant(1).isNull()).isTrue();
            assertThat(row.isNullAt(2)).isTrue();
            assertThat(row.isNullAt(3)).isTrue();
            assertThat(row.isNullAt(4)).isTrue();
        }
    }

    @Test
    void testArraySplicing() {
        Variant value = Variant.ofString("long enough to require a variable-length slot");
        BinaryArray array =
                new ArraySerializer(DataTypes.VARIANT(), COMPACTED)
                        .toBinaryArray(
                                new GenericArray(
                                        new Object[] {
                                            value, null, Variant.ofNull(), Variant.ofInt(3)
                                        }));
        BinaryArray spliced =
                new BinaryArraySplicer(DataTypes.VARIANT())
                        .append(array, 2, 2)
                        .append(array, 0, 2)
                        .build();
        assertThat(spliced.size()).isEqualTo(4);
        assertThat(spliced.isNullAt(0)).isFalse();
        assertThat(spliced.getVariant(0).isNull()).isTrue();
        assertThat(spliced.getVariant(1).getInt()).isEqualTo(3);
        assertThat(spliced.getVariant(2)).isEqualTo(value);
        assertThat(spliced.isNullAt(3)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDeepGettersDetachVariantBuffers(boolean copyStrings) {
        Variant value = Variant.fromJson("{\"items\":[1,null,true]}");
        DataType[] types = {DataTypes.VARIANT(), DataTypes.VARIANT(), DataTypes.VARIANT()};
        BinaryRow row =
                new RowSerializer(types, COMPACTED)
                        .toBinaryRow(GenericRow.of(value, Variant.ofNull(), null));
        byte[] rowBytes = new byte[row.getSizeInBytes()];
        row.copyTo(rowBytes, 0);
        row.pointTo(MemorySegment.wrap(rowBytes), 0, rowBytes.length);
        BinaryArray array =
                new ArraySerializer(DataTypes.VARIANT(), COMPACTED)
                        .toBinaryArray(GenericArray.of(value, Variant.ofNull(), null));
        byte[] arrayBytes = array.toBytes();
        array.pointTo(MemorySegment.wrap(arrayBytes), 0, arrayBytes.length);
        Object[] rowValues = new Object[types.length];
        Object[] arrayValues = new Object[types.length];
        InternalArray.ElementGetter arrayGetter =
                InternalArray.createDeepElementGetter(DataTypes.VARIANT(), copyStrings);
        for (int i = 0; i < types.length; i++) {
            rowValues[i] =
                    InternalRow.createDeepFieldGetter(types[i], i, copyStrings).getFieldOrNull(row);
            arrayValues[i] = arrayGetter.getElementOrNull(array, i);
        }
        // Simulate reuse of the storage buffers after decoding the values.
        Arrays.fill(rowBytes, (byte) 0);
        Arrays.fill(arrayBytes, (byte) 0);
        assertThat(rowValues).containsExactly(value, Variant.ofNull(), null);
        assertThat(arrayValues).containsExactly(value, Variant.ofNull(), null);
    }

    @ParameterizedTest
    @EnumSource(
            value = BinaryRowFormat.class,
            names = {"ALIGNED", "INDEXED"})
    void testUnsupportedRowFormats(BinaryRowFormat format) {
        DataType[] types = {
            DataTypes.VARIANT(),
            DataTypes.ROW(DataTypes.VARIANT()),
            DataTypes.ARRAY(DataTypes.VARIANT()),
            DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT())
        };
        Variant value = Variant.ofInt(7);
        Object[] values = {
            value,
            GenericRow.of(value),
            GenericArray.of(value),
            GenericMap.of(BinaryString.fromString("key"), value)
        };
        for (int i = 0; i < types.length; i++) {
            RowSerializer serializer = new RowSerializer(new DataType[] {types[i]}, format);
            GenericRow row = GenericRow.of(values[i]);
            assertThatThrownBy(() -> serializer.toBinaryRow(row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("VARIANT");
        }
    }

    @Test
    void testVariantRendering() {
        Variant value = Variant.fromJson("{\"x\":1}");
        GenericRow row =
                GenericRow.of(
                        value, new GenericArray(new Object[] {value, Variant.ofNull(), null}));
        assertThat(
                        InternalRow.createFieldToString(DataTypes.VARIANT(), 0)
                                .getFieldAsStringOrNull(row))
                .isEqualTo("{\"x\":1}");
        assertThat(
                        InternalRow.createFieldToString(DataTypes.ARRAY(DataTypes.VARIANT()), 1)
                                .getFieldAsStringOrNull(row))
                .isEqualTo("[{\"x\":1},null,null]");
        assertThat(
                        InternalRow.createFieldToString(DataTypes.VARIANT(), 0)
                                .getFieldAsStringOrNull(GenericRow.of((Object) null)))
                .isNull();
        assertThat(
                        InternalRow.createFieldToString(DataTypes.VARIANT(), 0)
                                .getFieldAsStringOrNull(GenericRow.of(Variant.ofNull())))
                .isEqualTo("null");
    }

    @Test
    void testNestedVariantRenderingKeepsDecimalPrecision() {
        String decimal = "12345678901234567890.123456789012345678";
        GenericRow row = GenericRow.of(new GenericArray(new Object[] {Variant.fromJson(decimal)}));
        assertThat(
                        InternalRow.createFieldToString(DataTypes.ARRAY(DataTypes.VARIANT()), 0)
                                .getFieldAsStringOrNull(row))
                .isEqualTo("[" + decimal + "]");
    }

    @Test
    void testExistingRowImplementationRejectsUnsupportedVariant() {
        InternalRow row = new LegacyRow();
        assertThat(row.getInt(0)).isEqualTo(42);
        assertThatThrownBy(() -> row.getVariant(0))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("VARIANT is not supported by " + LegacyRow.class.getName());
    }

    /** Implements the row interface as it existed before the default Variant accessor. */
    private static class LegacyRow implements InternalRow {

        private final GenericRow delegate = GenericRow.of(42);

        @Override
        public int getFieldCount() {
            return delegate.getFieldCount();
        }

        @Override
        public boolean isNullAt(int pos) {
            return delegate.isNullAt(pos);
        }

        @Override
        public boolean getBoolean(int pos) {
            return delegate.getBoolean(pos);
        }

        @Override
        public byte getByte(int pos) {
            return delegate.getByte(pos);
        }

        @Override
        public short getShort(int pos) {
            return delegate.getShort(pos);
        }

        @Override
        public int getInt(int pos) {
            return delegate.getInt(pos);
        }

        @Override
        public long getLong(int pos) {
            return delegate.getLong(pos);
        }

        @Override
        public float getFloat(int pos) {
            return delegate.getFloat(pos);
        }

        @Override
        public double getDouble(int pos) {
            return delegate.getDouble(pos);
        }

        @Override
        public BinaryString getChar(int pos, int length) {
            return delegate.getChar(pos, length);
        }

        @Override
        public BinaryString getString(int pos) {
            return delegate.getString(pos);
        }

        @Override
        public Decimal getDecimal(int pos, int precision, int scale) {
            return delegate.getDecimal(pos, precision, scale);
        }

        @Override
        public TimestampNtz getTimestampNtz(int pos, int precision) {
            return delegate.getTimestampNtz(pos, precision);
        }

        @Override
        public TimestampLtz getTimestampLtz(int pos, int precision) {
            return delegate.getTimestampLtz(pos, precision);
        }

        @Override
        public byte[] getBinary(int pos, int length) {
            return delegate.getBinary(pos, length);
        }

        @Override
        public byte[] getBytes(int pos) {
            return delegate.getBytes(pos);
        }

        @Override
        public InternalArray getArray(int pos) {
            return delegate.getArray(pos);
        }

        @Override
        public InternalMap getMap(int pos) {
            return delegate.getMap(pos);
        }

        @Override
        public InternalRow getRow(int pos, int numFields) {
            return delegate.getRow(pos, numFields);
        }
    }
}
