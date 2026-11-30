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

package org.apache.fluss.server.kv.rowmerger.aggregate.functions;

/* This file is based on source code of Apache Paimon Project (https://paimon.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.row.BinaryMap;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.ArrayType;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.MapType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArrayWrapper;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Logical equality of values read from aggregate fields. */
@Internal
public final class FieldValueEquality {
    private FieldValueEquality() {}

    /** Compares rows exposed through the same logical schema, including nested field values. */
    public static boolean rowsEqual(InternalRow left, InternalRow right, RowType rowType) {
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            DataType fieldType = rowType.getTypeAt(i);
            InternalRow.FieldGetter getter = InternalRow.createFieldGetter(fieldType, i);
            if (!elementsEqual(
                    getter.getFieldOrNull(left), getter.getFieldOrNull(right), fieldType)) {
                return false;
            }
        }
        return true;
    }

    static boolean elementsEqual(Object left, Object right, DataType type) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        // Compare logical contents across generic and binary representations, including binary
        // values nested in arrays, rows and maps. Object identity is not element equality.
        switch (type.getTypeRoot()) {
            case BINARY:
            case BYTES:
                return Arrays.equals((byte[]) left, (byte[]) right);
            case ARRAY:
                InternalArray a = (InternalArray) left;
                InternalArray b = (InternalArray) right;
                if (a.size() != b.size()) {
                    return false;
                }
                DataType nested = ((ArrayType) type).getElementType();
                InternalArray.ElementGetter getter = InternalArray.createElementGetter(nested);
                for (int i = 0; i < a.size(); i++) {
                    if (!elementsEqual(
                            getter.getElementOrNull(a, i), getter.getElementOrNull(b, i), nested)) {
                        return false;
                    }
                }
                return true;
            case ROW:
                return rowsEqual((InternalRow) left, (InternalRow) right, (RowType) type);
            case MAP:
                InternalMap aMap = (InternalMap) left;
                InternalMap bMap = (InternalMap) right;
                if (aMap.size() != bMap.size()) {
                    return false;
                }
                if (aMap instanceof BinaryMap && bMap instanceof BinaryMap && aMap.equals(bMap)) {
                    return true;
                }
                MapType mapType = (MapType) type;
                InternalArray.ElementGetter keyGetter =
                        InternalArray.createElementGetter(mapType.getKeyType());
                InternalArray.ElementGetter valueGetter =
                        InternalArray.createElementGetter(mapType.getValueType());
                if (!mapType.getKeyType()
                        .isAnyOf(DataTypeRoot.ARRAY, DataTypeRoot.MAP, DataTypeRoot.ROW)) {
                    return mapsEqualWithScalarKeys(aMap, bMap, keyGetter, valueGetter, mapType);
                }
                for (int i = 0; i < aMap.size(); i++) {
                    boolean matched = false;
                    for (int j = 0; j < bMap.size(); j++) {
                        if (elementsEqual(
                                keyGetter.getElementOrNull(aMap.keyArray(), i),
                                keyGetter.getElementOrNull(bMap.keyArray(), j),
                                mapType.getKeyType())) {
                            if (!elementsEqual(
                                    valueGetter.getElementOrNull(aMap.valueArray(), i),
                                    valueGetter.getElementOrNull(bMap.valueArray(), j),
                                    mapType.getValueType())) {
                                return false;
                            }
                            matched = true;
                            break;
                        }
                    }
                    if (!matched) {
                        return false;
                    }
                }
                return true;
            default:
                return Objects.equals(left, right);
        }
    }

    private static boolean mapsEqualWithScalarKeys(
            InternalMap left,
            InternalMap right,
            InternalArray.ElementGetter keyGetter,
            InternalArray.ElementGetter valueGetter,
            MapType mapType) {
        InternalArray rightKeys = right.keyArray();
        Map<Object, Integer> rightPositions = new HashMap<>();
        for (int i = 0; i < right.size(); i++) {
            // Match the first occurrence, as in the comparison for complex keys.
            rightPositions.putIfAbsent(scalarKey(keyGetter.getElementOrNull(rightKeys, i)), i);
        }
        InternalArray leftKeys = left.keyArray();
        InternalArray leftValues = left.valueArray();
        InternalArray rightValues = right.valueArray();
        for (int i = 0; i < left.size(); i++) {
            Integer position =
                    rightPositions.get(scalarKey(keyGetter.getElementOrNull(leftKeys, i)));
            if (position == null
                    || !elementsEqual(
                            valueGetter.getElementOrNull(leftValues, i),
                            valueGetter.getElementOrNull(rightValues, position),
                            mapType.getValueType())) {
                return false;
            }
        }
        return true;
    }

    static Object scalarKey(Object value) {
        if (value instanceof Decimal) {
            // Decimal equality ignores scale, but its hash code includes it.
            return ((Decimal) value).toBigDecimal().stripTrailingZeros();
        }
        return value instanceof byte[] ? new ByteArrayWrapper((byte[]) value) : value;
    }
}
