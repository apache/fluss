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
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Immutable mapping between a full row, its physical primary key and its stored value fields. */
@Internal
public final class KvValueProjection {
    private final DataType[] rowTypes;
    private final DataType[] valueTypes;
    private final int[] keyPositions;
    private final InternalRow.FieldGetter[] valueGetters;
    private final InternalRow.FieldGetter[] storedGetters;

    public KvValueProjection(RowType rowType, List<String> physicalPrimaryKeys) {
        rowTypes = rowType.getChildren().toArray(new DataType[0]);
        keyPositions = new int[rowTypes.length];
        Arrays.fill(keyPositions, -1);
        for (int i = 0; i < physicalPrimaryKeys.size(); i++) {
            int position = rowType.getFieldIndex(physicalPrimaryKeys.get(i));
            checkArgument(position >= 0, "Physical primary key field does not exist in the row.");
            checkArgument(keyPositions[position] == -1, "Duplicate physical primary key field.");
            keyPositions[position] = i;
        }
        valueTypes = new DataType[rowTypes.length - physicalPrimaryKeys.size()];
        valueGetters = new InternalRow.FieldGetter[valueTypes.length];
        storedGetters = new InternalRow.FieldGetter[rowTypes.length];
        int valuePosition = 0;
        for (int i = 0; i < rowTypes.length; i++) {
            if (keyPositions[i] >= 0) {
                storedGetters[i] = InternalRow.createFieldGetter(rowTypes[i], keyPositions[i]);
            } else {
                valueGetters[valuePosition] = InternalRow.createFieldGetter(rowTypes[i], i);
                storedGetters[i] = InternalRow.createFieldGetter(rowTypes[i], valuePosition);
                valueTypes[valuePosition++] = rowTypes[i];
            }
        }
    }

    public DataType[] rowTypes() {
        return rowTypes.clone();
    }

    public DataType[] valueTypes() {
        return valueTypes.clone();
    }

    /** Encodes only fields that cannot be reconstructed from the physical primary key. */
    void project(InternalRow row, RowEncoder encoder) {
        encoder.startNewRow();
        for (int i = 0; i < valueGetters.length; i++) {
            encoder.encodeField(i, valueGetters[i].getFieldOrNull(row));
        }
    }

    /** Restores fields in their original schema order, regardless of physical key order. */
    void reconstruct(InternalRow key, InternalRow value, RowEncoder encoder) {
        encoder.startNewRow();
        for (int i = 0; i < rowTypes.length; i++) {
            encoder.encodeField(
                    i, storedGetters[i].getFieldOrNull(keyPositions[i] >= 0 ? key : value));
        }
    }
}
