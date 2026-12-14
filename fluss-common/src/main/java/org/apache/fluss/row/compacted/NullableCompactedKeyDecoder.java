/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements.
 * See the NOTICE file distributed with this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License. You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software distributed under the License is
 * distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations under the License.
 */

package org.apache.fluss.row.compacted;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRowReader.FieldReader;
import org.apache.fluss.row.decode.KeyDecoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.concurrent.ThreadSafe;

import java.util.List;

import static org.apache.fluss.row.compacted.NullableCompactedKeyEncoder.NULL_MARKER;
import static org.apache.fluss.row.compacted.NullableCompactedKeyEncoder.VALUE_MARKER;
import static org.apache.fluss.row.compacted.NullableCompactedKeyEncoder.resolveKeyFieldPositions;

/** Decodes {@link NullableCompactedKeyEncoder} bytes under its isNullable() contract. */
@Internal
@ThreadSafe
public final class NullableCompactedKeyDecoder implements KeyDecoder {
    private final FieldReader[] fieldReaders;

    /** Binds key readers in the requested order. */
    public NullableCompactedKeyDecoder(RowType rowType, List<String> keys) {
        int[] positions = resolveKeyFieldPositions(rowType, keys);
        fieldReaders = new FieldReader[positions.length];
        for (int i = 0; i < positions.length; i++) {
            fieldReaders[i] = createFieldReader(rowType.getTypeAt(positions[i]));
        }
    }

    @Override
    public InternalRow decodeKey(byte[] keyBytes) {
        return decodeKey(MemorySegment.wrap(keyBytes), 0, keyBytes.length);
    }

    /** Decodes key fields directly from the given segment slice. */
    public InternalRow decodeKey(MemorySegment segment, int offset, int sizeInBytes) {
        CompactedRowReader reader = new CompactedRowReader(0);
        reader.pointTo(segment, offset, sizeInBytes);
        GenericRow key = new GenericRow(fieldReaders.length);
        for (int i = 0; i < fieldReaders.length; i++) {
            key.setField(i, fieldReaders[i].readField(reader, i));
        }
        return key;
    }

    private static FieldReader createFieldReader(DataType fieldType) {
        FieldReader valueReader = CompactedRowReader.createFieldReader(fieldType.copy(false));
        if (!fieldType.isNullable()) {
            return valueReader;
        }
        return (reader, pos) -> {
            byte marker = reader.readByte();
            switch (marker) {
                case NULL_MARKER:
                    return null;
                case VALUE_MARKER:
                    return valueReader.readField(reader, pos);
                default:
                    throw new IllegalArgumentException(
                            "Invalid null marker for compacted key field " + pos + ": " + marker);
            }
        };
    }
}
