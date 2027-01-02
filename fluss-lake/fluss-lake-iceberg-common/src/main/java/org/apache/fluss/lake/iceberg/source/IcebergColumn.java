/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.row.columnar.ArrayColumnVector;
import org.apache.fluss.row.columnar.BooleanColumnVector;
import org.apache.fluss.row.columnar.ByteColumnVector;
import org.apache.fluss.row.columnar.BytesColumnVector;
import org.apache.fluss.row.columnar.ColumnVector;
import org.apache.fluss.row.columnar.ColumnarArray;
import org.apache.fluss.row.columnar.ColumnarMap;
import org.apache.fluss.row.columnar.DecimalColumnVector;
import org.apache.fluss.row.columnar.DoubleColumnVector;
import org.apache.fluss.row.columnar.FloatColumnVector;
import org.apache.fluss.row.columnar.IntColumnVector;
import org.apache.fluss.row.columnar.LongColumnVector;
import org.apache.fluss.row.columnar.MapColumnVector;
import org.apache.fluss.row.columnar.RowColumnVector;
import org.apache.fluss.row.columnar.ShortColumnVector;
import org.apache.fluss.row.columnar.TimestampLtzColumnVector;
import org.apache.fluss.row.columnar.TimestampNtzColumnVector;
import org.apache.fluss.row.columnar.VectorizedColumnBatch;

import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

/** A column of a batch of rows, readable by Fluss and by Iceberg's expressions. */
abstract class IcebergColumn implements ColumnVector {

    /** Returns a value that is not null the way Iceberg's expressions expect it. */
    abstract Object icebergValue(int row);

    /** Creates a column with the same value in all rows, null if the type isn't supported. */
    static @Nullable IcebergColumn constant(Type type, @Nullable Object value, int size) {
        boolean[] nulls = new boolean[size];
        if (value == null) {
            Arrays.fill(nulls, true);
            return new Numbers(type, new long[0], nulls);
        }
        switch (type.typeId()) {
            case BOOLEAN:
                return constant(type, (Boolean) value ? 1 : 0, nulls);
            case INTEGER:
            case DATE:
            case LONG:
            case TIME:
            case TIMESTAMP:
                return constant(type, ((Number) value).longValue(), nulls);
            case FLOAT:
                return constant(type, Float.floatToRawIntBits((Float) value), nulls);
            case DOUBLE:
                double number = ((Number) value).doubleValue();
                return constant(type, Double.doubleToRawLongBits(number), nulls);
            case DECIMAL:
            case STRING:
            case BINARY:
                byte[][] data = new byte[size][];
                int[] lengths = new int[size];
                byte[] bytes = ByteBuffers.toByteArray(Conversions.toByteBuffer(type, value));
                Arrays.fill(data, bytes);
                Arrays.fill(lengths, bytes.length);
                return new Bytes(type, data, new int[size], lengths, nulls);
            default:
                return null;
        }
    }

    private static IcebergColumn constant(Type type, long value, boolean[] nulls) {
        long[] values = new long[nulls.length];
        Arrays.fill(values, value);
        return new Numbers(type, values, nulls);
    }

    /** All types of up to 8 bytes. Floating point numbers are stored as their bits. */
    static final class Numbers extends IcebergColumn
            implements BooleanColumnVector,
                    ByteColumnVector,
                    ShortColumnVector,
                    IntColumnVector,
                    LongColumnVector,
                    FloatColumnVector,
                    DoubleColumnVector,
                    DecimalColumnVector,
                    TimestampNtzColumnVector,
                    TimestampLtzColumnVector {
        private final Type type;
        private final long[] values;
        private final boolean[] nulls;

        Numbers(Type type, long[] values, boolean[] nulls) {
            this.type = type;
            this.values = values;
            this.nulls = nulls;
        }

        @Override
        public boolean isNullAt(int i) {
            return nulls[i];
        }

        @Override
        public boolean getBoolean(int i) {
            return values[i] != 0;
        }

        @Override
        public byte getByte(int i) {
            return (byte) values[i];
        }

        @Override
        public short getShort(int i) {
            return (short) values[i];
        }

        @Override
        public int getInt(int i) {
            // Iceberg keeps TIME in microseconds, Fluss in milliseconds
            return (int) (type.typeId() == Type.TypeID.TIME ? values[i] / 1000 : values[i]);
        }

        @Override
        public long getLong(int i) {
            return values[i];
        }

        @Override
        public float getFloat(int i) {
            return Float.intBitsToFloat((int) values[i]);
        }

        @Override
        public double getDouble(int i) {
            return Double.longBitsToDouble(values[i]);
        }

        @Override
        public Decimal getDecimal(int i, int precision, int scale) {
            return Decimal.isCompact(precision)
                    ? Decimal.fromUnscaledLong(values[i], precision, scale)
                    : Decimal.fromBigDecimal(
                            BigDecimal.valueOf(values[i], scale), precision, scale);
        }

        @Override
        public TimestampNtz getTimestampNtz(int i, int precision) {
            return TimestampNtz.fromMicros(values[i]);
        }

        @Override
        public TimestampLtz getTimestampLtz(int i, int precision) {
            return TimestampLtz.fromEpochMicros(values[i]);
        }

        @Override
        Object icebergValue(int i) {
            switch (type.typeId()) {
                case BOOLEAN:
                    return getBoolean(i);
                case INTEGER:
                case DATE:
                    return (int) values[i];
                case FLOAT:
                    return getFloat(i);
                case DOUBLE:
                    return getDouble(i);
                case DECIMAL:
                    return BigDecimal.valueOf(values[i], ((Types.DecimalType) type).scale());
                default:
                    return values[i];
            }
        }
    }

    /** Strings, binary values and decimals that do not fit into 8 bytes. */
    static final class Bytes extends IcebergColumn
            implements BytesColumnVector, DecimalColumnVector {
        private final Type type;
        // each value is a part of an array that other values use as well
        private final byte[][] data;
        private final int[] offsets;
        private final int[] lengths;
        private final boolean[] nulls;

        Bytes(Type type, byte[][] data, int[] offsets, int[] lengths, boolean[] nulls) {
            this.type = type;
            this.data = data;
            this.offsets = offsets;
            this.lengths = lengths;
            this.nulls = nulls;
        }

        @Override
        public boolean isNullAt(int i) {
            return nulls[i];
        }

        @Override
        public BytesColumnVector.Bytes getBytes(int i) {
            return new BytesColumnVector.Bytes(data[i], offsets[i], lengths[i]);
        }

        @Override
        public Decimal getDecimal(int i, int precision, int scale) {
            return Decimal.fromUnscaledBytes(getBytes(i).getBytes(), precision, scale);
        }

        @Override
        Object icebergValue(int i) {
            switch (type.typeId()) {
                case STRING:
                    return new String(data[i], offsets[i], lengths[i], StandardCharsets.UTF_8);
                case DECIMAL:
                    return new BigDecimal(
                            new BigInteger(getBytes(i).getBytes()),
                            ((Types.DecimalType) type).scale());
                default:
                    return ByteBuffer.wrap(data[i], offsets[i], lengths[i]);
            }
        }
    }

    /** Lists or maps. */
    static final class Repeated extends IcebergColumn
            implements ArrayColumnVector, MapColumnVector {
        // the elements of all lists, or the keys and the values of all maps
        private final IcebergColumn[] elements;
        private final int[] offsets;
        private final boolean[] nulls;

        Repeated(IcebergColumn[] elements, int[] offsets, boolean[] nulls) {
            this.elements = elements;
            this.offsets = offsets;
            this.nulls = nulls;
        }

        @Override
        public boolean isNullAt(int i) {
            return nulls[i];
        }

        @Override
        public InternalArray getArray(int i) {
            return new ColumnarArray(elements[0], offsets[i], offsets[i + 1] - offsets[i]);
        }

        @Override
        public InternalMap getMap(int i) {
            return new ColumnarMap(
                    elements[0], elements[1], offsets[i], offsets[i + 1] - offsets[i]);
        }

        @Override
        Object icebergValue(int i) {
            // filters and equality deletes only ask whether a list or map is null
            return elements.length == 1 ? Collections.emptyList() : Collections.emptyMap();
        }
    }

    /** Structs. */
    static final class Structs extends IcebergColumn implements RowColumnVector {
        private final VectorizedColumnBatch fields;
        private final boolean[] nulls;

        Structs(VectorizedColumnBatch fields, boolean[] nulls) {
            this.fields = fields;
            this.nulls = nulls;
        }

        @Override
        public boolean isNullAt(int i) {
            return nulls[i];
        }

        @Override
        public InternalRow getRow(int i) {
            return new IcebergRow.Columnar(fields, i);
        }

        @Override
        Object icebergValue(int i) {
            return new IcebergRow.Columnar(fields, i);
        }
    }
}
