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

package org.apache.fluss.row.encode;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.SchemaUtil;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.BitSet;

/** Encodes only the targeted sequence columns of a conditional delete. */
@Internal
@NotThreadSafe
public final class ConditionalDeleteRowEncoder {
    private final RowType rowType;
    private final RowEncoder rowEncoder;
    private final InternalRow.FieldGetter[] sequenceFieldGetters;
    private final boolean[] nonNullSequences;

    /** Creates an encoder, or returns null if no sequence group is targeted. */
    @Nullable
    public static ConditionalDeleteRowEncoder create(
            Schema schema, KvFormat kvFormat, @Nullable int[] targetColumns) {
        BitSet sequences = SchemaUtil.resolveTargetedSequenceColumns(schema, targetColumns);
        return sequences.isEmpty()
                ? null
                : new ConditionalDeleteRowEncoder(schema.getRowType(), kvFormat, sequences);
    }

    private ConditionalDeleteRowEncoder(RowType rowType, KvFormat kvFormat, BitSet sequences) {
        this.rowType = rowType;
        DataType[] deleteFieldTypes = new DataType[rowType.getFieldCount()];
        sequenceFieldGetters = new InternalRow.FieldGetter[deleteFieldTypes.length];
        nonNullSequences = new boolean[deleteFieldTypes.length];
        for (int i = 0; i < deleteFieldTypes.length; i++) {
            DataType type = rowType.getTypeAt(i);
            if (sequences.get(i)) {
                nonNullSequences[i] = !type.isNullable();
                sequenceFieldGetters[i] = InternalRow.createFieldGetter(type, i);
                deleteFieldTypes[i] = type;
            } else {
                deleteFieldTypes[i] = type.copy(true);
            }
        }
        rowEncoder = RowEncoder.create(kvFormat, deleteFieldTypes);
    }

    /** Encodes the delete payload with nulls outside the targeted sequence columns. */
    public BinaryRow encode(InternalRow row) {
        rowEncoder.startNewRow();
        for (int i = 0; i < sequenceFieldGetters.length; i++) {
            InternalRow.FieldGetter getter = sequenceFieldGetters[i];
            if (nonNullSequences[i] && row.isNullAt(i)) {
                throw new IllegalArgumentException(
                        "Sequence column '"
                                + rowType.getFields().get(i).getName()
                                + "' must not be null.");
            }
            rowEncoder.encodeField(i, getter == null ? null : getter.getFieldOrNull(row));
        }
        return rowEncoder.finishRow();
    }
}
