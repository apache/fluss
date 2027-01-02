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
import org.apache.fluss.row.BinaryWriter;
import org.apache.fluss.row.BinaryWriter.ValueWriter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.List;

import static org.apache.fluss.row.BinaryRow.BinaryRowFormat.COMPACTED;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Nullable fields use 0x00 or 0x01 + value; required fields omit markers. Full/prefix encoders and
 * decoders must share isNullable(). Persisted key nullability is fixed.
 */
@Internal
@NotThreadSafe
public final class NullableCompactedKeyEncoder implements KeyEncoder {
    static final byte NULL_MARKER = 0x00;
    static final byte VALUE_MARKER = 0x01;
    private final CompactedKeyWriter writer = new CompactedKeyWriter();
    private final InternalRow.FieldGetter[] fieldGetters;
    private final ValueWriter[] fieldWriters;

    /** Binds key fields in the requested order. */
    public NullableCompactedKeyEncoder(RowType rowType, List<String> keys) {
        int[] positions = resolveKeyFieldPositions(rowType, keys);
        fieldGetters = new InternalRow.FieldGetter[positions.length];
        fieldWriters = new ValueWriter[positions.length];
        for (int i = 0; i < positions.length; i++) {
            DataType fieldType = rowType.getTypeAt(positions[i]);
            fieldGetters[i] = InternalRow.createFieldGetter(fieldType.copy(true), positions[i]);
            fieldWriters[i] = createFieldWriter(fieldType);
        }
    }

    @Override
    public byte[] encodeKey(InternalRow row) {
        writer.reset();
        for (int i = 0; i < fieldGetters.length; i++) {
            fieldWriters[i].writeValue(writer, i, fieldGetters[i].getFieldOrNull(row));
        }
        return writer.toBytes();
    }

    static int[] resolveKeyFieldPositions(RowType rowType, List<String> keys) {
        checkNotNull(rowType, "rowType must not be null.");
        checkNotNull(keys, "keys must not be null.");
        int[] positions = new int[keys.size()];
        for (int i = 0; i < keys.size(); i++) {
            String key = keys.get(i);
            int pos = rowType.getFieldIndex(key);
            checkArgument(pos >= 0, "Field %s not found in row type %s.", key, rowType);
            positions[i] = pos;
        }
        return positions;
    }

    private static ValueWriter createFieldWriter(DataType fieldType) {
        if (!fieldType.isNullable()) {
            return CompactedKeyWriter.createValueWriter(fieldType);
        }
        ValueWriter valueWriter = BinaryWriter.createNotNullValueWriter(fieldType, COMPACTED);
        return (writer, pos, value) -> {
            if (value == null) {
                writer.writeByte(pos, NULL_MARKER);
            } else {
                writer.writeByte(pos, VALUE_MARKER);
                valueWriter.writeValue(writer, pos, value);
            }
        };
    }
}
