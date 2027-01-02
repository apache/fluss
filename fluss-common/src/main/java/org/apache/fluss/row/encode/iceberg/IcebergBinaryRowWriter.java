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

package org.apache.fluss.row.encode.iceberg;

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.utils.DecimalUtils;
import org.apache.fluss.utils.UnsafeUtils;

import java.io.Serializable;
import java.util.Arrays;

import static org.apache.fluss.types.DataTypeChecks.getPrecision;
import static org.apache.fluss.types.DataTypeChecks.getScale;

/**
 * A writer to encode Fluss's {@link org.apache.fluss.row.InternalRow} using Iceberg's binary
 * encoding format.
 *
 * <p>The encoding logic is to encode different types of keys into bytes array, which will have the
 * same hash value with iceberg's bucketing hash function.
 *
 * <ul>
 *   <li>For int type, it is treated as a long value for encoding
 *   <li>All numeric types (long, float, double, timestamps) use LITTLE-ENDIAN byte order
 *   <li>Decimal types use BIG-ENDIAN byte order
 *   <li>Strings are encoded as UTF-8 bytes
 *   <li>Timestamps are stored as long values (microseconds since epoch)
 * </ul>
 *
 * <p>Note: This implementation uses Fluss's MemorySegment instead of ByteBuffer for performance,
 * but maintains byte-level compatibility.
 */
class IcebergBinaryRowWriter {

    private byte[] buffer;
    private MemorySegment segment;
    private int cursor;

    public IcebergBinaryRowWriter(int arity) {
        // Conservative initial size to avoid frequent resizing
        int initialSize = 8 + (arity * 8);
        setBuffer(new byte[initialSize]);
        reset();
    }

    public void reset() {
        // Clear only the used portion for efficiency
        if (cursor > 0) {
            Arrays.fill(buffer, 0, Math.min(cursor, buffer.length), (byte) 0);
        }
        this.cursor = 0;
    }

    public byte[] toBytes() {
        byte[] result = new byte[cursor];
        System.arraycopy(buffer, 0, result, 0, cursor);
        return result;
    }

    public void writeBoolean(boolean value) {
        ensureCapacity(1);
        UnsafeUtils.putBoolean(buffer, cursor, value);
        cursor += 1;
    }

    public void writeByte(byte value) {
        ensureCapacity(1);
        UnsafeUtils.putByte(buffer, cursor, value);
        cursor += 1;
    }

    public void writeShort(short value) {
        ensureCapacity(2);
        UnsafeUtils.putShort(buffer, cursor, value);
        cursor += 2;
    }

    public void writeInt(int value) {
        ensureCapacity(4);
        UnsafeUtils.putInt(buffer, cursor, value);
        cursor += 4;
    }

    public void writeIntAsLong(int value) {
        writeLong(value);
    }

    public void writeLong(long value) {
        ensureCapacity(8);
        UnsafeUtils.putLong(buffer, cursor, value);
        cursor += 8;
    }

    public void writeFloat(float value) {
        ensureCapacity(4);
        UnsafeUtils.putFloat(buffer, cursor, value);
        cursor += 4;
    }

    public void writeDouble(double value) {
        ensureCapacity(8);
        UnsafeUtils.putDouble(buffer, cursor, value);
        cursor += 8;
    }

    public void writeString(BinaryString value) {
        writeString(value, false);
    }

    public void writeString(BinaryString value, boolean skipEncodeLength) {
        // Convert to UTF-8 byte array
        byte[] bytes = BinaryString.encodeUTF8(value.toString());
        writeByteArray(bytes, skipEncodeLength);
    }

    public void writeBytes(byte[] bytes) {
        writeBytes(bytes, false);
    }

    public void writeBytes(byte[] bytes, boolean skipEncodeLength) {
        writeByteArray(bytes, skipEncodeLength);
    }

    private void writeByteArray(byte[] bytes, boolean skipEncodeLength) {
        if (!skipEncodeLength) {
            // Write length prefix followed by binary data
            writeInt(bytes.length); // 4-byte length prefix
        }
        ensureCapacity(bytes.length); // Ensure space for actual binary bytes
        segment.put(cursor, bytes, 0, bytes.length);
        cursor += bytes.length;
    }

    public void writeDecimal(Decimal value) {
        writeDecimal(value, false);
    }

    public void writeDecimal(Decimal value, boolean skipEncodeLength) {
        byte[] unscaled = value.toUnscaledBytes();
        writeBytes(unscaled, skipEncodeLength); // Adds 4-byte length prefix before the actual bytes
    }

    private void ensureCapacity(int neededSize) {
        if (buffer.length < cursor + neededSize) {
            grow(cursor + neededSize);
        }
    }

    private void grow(int minCapacity) {
        int oldCapacity = buffer.length;
        int newCapacity = oldCapacity + (oldCapacity >> 1); // 1.5x growth
        if (newCapacity < minCapacity) {
            newCapacity = minCapacity;
        }
        setBuffer(Arrays.copyOf(buffer, newCapacity));
    }

    private void setBuffer(byte[] buffer) {
        this.buffer = buffer;
        this.segment = MemorySegment.wrap(buffer);
    }

    /**
     * Creates an accessor for writing the elements of an iceberg binary row writer during runtime.
     *
     * @param fieldType the field type to write
     */
    public static FieldWriter createFieldWriter(DataType fieldType) {
        switch (fieldType.getTypeRoot()) {
            case INTEGER:
            case DATE:
                return (writer, value) -> writer.writeIntAsLong((int) value);

            case TIME_WITHOUT_TIME_ZONE:
                // Write time as microseconds long (milliseconds * 1000)
                return (writer, value) -> {
                    int millis = (int) value;
                    long micros = millis * 1000L;
                    writer.writeLong(micros);
                };

            case BIGINT:
                return (writer, value) -> writer.writeLong((long) value);

            case FLOAT:
                return (writer, value) -> writer.writeFloat((float) value);

            case DOUBLE:
                return (writer, value) -> writer.writeDouble((double) value);

                // support for nanoseconds come check again after #1195 merge
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return (writer, value) -> {
                    TimestampNtz ts = (TimestampNtz) value;
                    long micros = ts.getMillisecond() * 1000L + (ts.getNanoOfMillisecond() / 1000L);
                    writer.writeLong(micros);
                };

            case DECIMAL:
                final int decimalPrecision = getPrecision(fieldType);
                final int decimalScale = getScale(fieldType);
                return (writer, value) ->
                        writer.writeDecimal(
                                DecimalUtils.rescaleExact(
                                        (Decimal) value, decimalPrecision, decimalScale),
                                true);

            case STRING:
            case CHAR:
                return (writer, value) -> writer.writeString((BinaryString) value, true);

            case BINARY:
            case BYTES:
                return (writer, value) -> writer.writeBytes((byte[]) value, true);

            case ARRAY:
                throw new IllegalArgumentException(
                        "Array types cannot be used as bucket keys. Bucket keys must be scalar types.");

            case MAP:
                throw new IllegalArgumentException(
                        "Map types cannot be used as bucket keys. Bucket keys must be scalar types.");

            default:
                throw new IllegalArgumentException(
                        "Unsupported type for Iceberg binary row writer: " + fieldType);
        }
    }

    /** Accessor for writing the elements of an iceberg binary row writer during runtime. */
    interface FieldWriter extends Serializable {
        void writeField(IcebergBinaryRowWriter writer, Object value);
    }
}
