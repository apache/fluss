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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiPredicate;

/** Logical equality of values read from aggregate fields. */
@Internal
public final class FieldValueEquality {
    private FieldValueEquality() {}

    /** Binds nested comparisons to the same target schema as the row's field getters. */
    public static BiPredicate<InternalRow, InternalRow> rowEquality(
            RowType rowType, InternalRow.FieldGetter[] getters) {
        List<BiPredicate<Object, Object>> fields = new ArrayList<>(getters.length);
        for (int i = 0; i < getters.length; i++) {
            fields.add(forType(rowType.getTypeAt(i)));
        }
        return (left, right) -> {
            for (int i = 0; i < getters.length; i++) {
                if (!fields.get(i)
                        .test(getters[i].getFieldOrNull(left), getters[i].getFieldOrNull(right))) {
                    return false;
                }
            }
            return true;
        };
    }

    static BiPredicate<Object, Object> forType(DataType type) {
        BiPredicate<Object, Object> nonNull;
        switch (type.getTypeRoot()) {
            case BINARY:
            case BYTES:
                nonNull = (left, right) -> Arrays.equals((byte[]) left, (byte[]) right);
                break;
            case ARRAY:
                DataType elementType = ((ArrayType) type).getElementType();
                InternalArray.ElementGetter getter = InternalArray.createElementGetter(elementType);
                BiPredicate<Object, Object> elementsEqual = forType(elementType);
                nonNull =
                        (left, right) -> {
                            InternalArray a = (InternalArray) left;
                            InternalArray b = (InternalArray) right;
                            if (a.size() != b.size()) {
                                return false;
                            }
                            for (int i = 0; i < a.size(); i++) {
                                if (!elementsEqual.test(
                                        getter.getElementOrNull(a, i),
                                        getter.getElementOrNull(b, i))) {
                                    return false;
                                }
                            }
                            return true;
                        };
                break;
            case ROW:
                RowType rowType = (RowType) type;
                BiPredicate<InternalRow, InternalRow> rowsEqual =
                        rowEquality(rowType, InternalRow.createFieldGetters(rowType));
                nonNull = (left, right) -> rowsEqual.test((InternalRow) left, (InternalRow) right);
                break;
            case MAP:
                MapEquality mapEquality = new MapEquality((MapType) type);
                nonNull =
                        (left, right) -> mapEquality.test((InternalMap) left, (InternalMap) right);
                break;
            default:
                return Objects::equals;
        }
        return (left, right) ->
                left == right || (left != null && right != null && nonNull.test(left, right));
    }

    private static final class MapEquality {
        private final InternalArray.ElementGetter keyGetter;
        private final InternalArray.ElementGetter valueGetter;
        private final BiPredicate<Object, Object> keysEqual;
        private final BiPredicate<Object, Object> valuesEqual;
        private final boolean scalarKeys;

        private MapEquality(MapType type) {
            this.keyGetter = InternalArray.createElementGetter(type.getKeyType());
            this.valueGetter = InternalArray.createElementGetter(type.getValueType());
            this.keysEqual = forType(type.getKeyType());
            this.valuesEqual = forType(type.getValueType());
            this.scalarKeys =
                    !type.getKeyType()
                            .isAnyOf(DataTypeRoot.ARRAY, DataTypeRoot.MAP, DataTypeRoot.ROW);
        }

        private boolean test(InternalMap left, InternalMap right) {
            if (left.size() != right.size()) {
                return false;
            }
            if (left instanceof BinaryMap && right instanceof BinaryMap && left.equals(right)) {
                return true;
            }
            return scalarKeys ? mapsEqualWithScalarKeys(left, right) : equalMapEntries(left, right);
        }

        // Match each physical entry at most once. This also handles encoded inputs that contain
        // duplicate logical keys without interpreting them as a MERGE_MAP update.
        private boolean equalMapEntries(InternalMap left, InternalMap right) {
            boolean[] matched = new boolean[right.size()];
            InternalArray leftKeys = left.keyArray();
            InternalArray leftValues = left.valueArray();
            InternalArray rightKeys = right.keyArray();
            InternalArray rightValues = right.valueArray();
            for (int i = 0; i < left.size(); i++) {
                Object key = keyGetter.getElementOrNull(leftKeys, i);
                Object value = valueGetter.getElementOrNull(leftValues, i);
                int j = 0;
                while (j < right.size()) {
                    if (!matched[j]
                            && keysEqual.test(key, keyGetter.getElementOrNull(rightKeys, j))
                            && valuesEqual.test(
                                    value, valueGetter.getElementOrNull(rightValues, j))) {
                        matched[j] = true;
                        break;
                    }
                    j++;
                }
                if (j == right.size()) {
                    return false;
                }
            }
            return true;
        }

        private boolean mapsEqualWithScalarKeys(InternalMap left, InternalMap right) {
            InternalArray rightKeys = right.keyArray();
            Map<Object, Integer> rightPositions = new HashMap<>();
            for (int i = 0; i < right.size(); i++) {
                if (rightPositions.put(scalarKey(keyGetter.getElementOrNull(rightKeys, i)), i)
                        != null) {
                    return equalMapEntries(left, right);
                }
            }
            InternalArray leftKeys = left.keyArray();
            InternalArray leftValues = left.valueArray();
            InternalArray rightValues = right.valueArray();
            for (int i = 0; i < left.size(); i++) {
                Integer position =
                        rightPositions.remove(scalarKey(keyGetter.getElementOrNull(leftKeys, i)));
                if (position == null
                        || !valuesEqual.test(
                                valueGetter.getElementOrNull(leftValues, i),
                                valueGetter.getElementOrNull(rightValues, position))) {
                    return false;
                }
            }
            return true;
        }
    }

    static Object scalarKey(Object value) {
        if (value instanceof Decimal) {
            // Decimal equality ignores scale, but its hash code includes it.
            return ((Decimal) value).toBigDecimal().stripTrailingZeros();
        }
        return value instanceof byte[] ? new ByteArrayWrapper((byte[]) value) : value;
    }
}
