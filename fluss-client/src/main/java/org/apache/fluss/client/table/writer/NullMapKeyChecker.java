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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.row.DataGetters;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.ArrayType;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.MapType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.util.stream.IntStream;

/**
 * Rejects rows that contain a null MAP key at any nesting level. MAP keys are always NOT NULL, and
 * readers do not check them for null.
 *
 * <p>Call this before the row is encoded. If an Arrow batch fails in the middle of a row, it keeps
 * the array elements and map entries that were already written, and the next row is read with them.
 */
final class NullMapKeyChecker {

    private final RowType rowType;
    // The checked columns whose type contains a MAP.
    private final int[] columns;
    private final FieldChecker[] checkers;

    /**
     * @param rowType the type of the rows to check
     * @param targetColumns the columns to check, or null to check all columns
     */
    NullMapKeyChecker(RowType rowType, @Nullable int[] targetColumns) {
        this.rowType = rowType;
        IntStream candidates =
                targetColumns == null
                        ? IntStream.range(0, rowType.getFieldCount())
                        : IntStream.of(targetColumns);
        this.columns =
                candidates.filter(i -> createChecker(rowType.getTypeAt(i)) != null).toArray();
        this.checkers =
                IntStream.of(columns)
                        .mapToObj(i -> createChecker(rowType.getTypeAt(i)))
                        .toArray(FieldChecker[]::new);
    }

    /** Throws an {@link IllegalArgumentException} if the row contains a null MAP key. */
    void check(InternalRow row) {
        for (int i = 0; i < columns.length; i++) {
            if (hasNullKey(checkers[i], row, columns[i])) {
                throw new IllegalArgumentException(
                        String.format(
                                "MAP keys cannot be null, but the value of column '%s' contains a null key.",
                                rowType.getFieldNames().get(columns[i])));
            }
        }
    }

    private static boolean hasNullKey(@Nullable FieldChecker checker, DataGetters data, int pos) {
        return checker != null && !data.isNullAt(pos) && checker.hasNullKey(data, pos);
    }

    @Nullable
    private static FieldChecker createChecker(DataType type) {
        switch (type.getTypeRoot()) {
            case MAP:
                return createMapChecker((MapType) type);
            case ARRAY:
                return createArrayChecker((ArrayType) type);
            case ROW:
                return createRowChecker((RowType) type);
            default:
                return null;
        }
    }

    private static FieldChecker createMapChecker(MapType type) {
        FieldChecker keyChecker = createChecker(type.getKeyType());
        FieldChecker valueChecker = createChecker(type.getValueType());
        return (data, pos) -> {
            InternalMap map = data.getMap(pos);
            InternalArray keys = map.keyArray();
            for (int i = 0; i < keys.size(); i++) {
                if (keys.isNullAt(i) || hasNullKey(keyChecker, keys, i)) {
                    return true;
                }
            }
            return valueChecker != null && anyElementHasNullKey(valueChecker, map.valueArray());
        };
    }

    @Nullable
    private static FieldChecker createArrayChecker(ArrayType type) {
        FieldChecker elementChecker = createChecker(type.getElementType());
        return elementChecker == null
                ? null
                : (data, pos) -> anyElementHasNullKey(elementChecker, data.getArray(pos));
    }

    private static boolean anyElementHasNullKey(FieldChecker checker, InternalArray array) {
        for (int i = 0; i < array.size(); i++) {
            if (hasNullKey(checker, array, i)) {
                return true;
            }
        }
        return false;
    }

    @Nullable
    private static FieldChecker createRowChecker(RowType type) {
        int fieldCount = type.getFieldCount();
        FieldChecker[] fieldCheckers = new FieldChecker[fieldCount];
        boolean containsMap = false;
        for (int i = 0; i < fieldCount; i++) {
            fieldCheckers[i] = createChecker(type.getTypeAt(i));
            containsMap |= fieldCheckers[i] != null;
        }
        if (!containsMap) {
            return null;
        }
        return (data, pos) -> {
            InternalRow row = data.getRow(pos, fieldCount);
            for (int i = 0; i < fieldCount; i++) {
                if (hasNullKey(fieldCheckers[i], row, i)) {
                    return true;
                }
            }
            return false;
        };
    }

    /** Checks a value that is not null and whose type contains a MAP. */
    @FunctionalInterface
    private interface FieldChecker {
        boolean hasNullKey(DataGetters data, int pos);
    }
}
