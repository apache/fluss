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

import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.columnar.ColumnarMap;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.MapType;
import org.apache.fluss.utils.ByteArrayWrapper;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

/** Merge two maps. */
public class FieldMergeMapAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;
    private final boolean binaryKeys;
    private final boolean binaryValues;
    private transient BiPredicate<Object, Object> retractKeysEqual;
    private final InternalArray.ElementGetter keyGetter;
    private final InternalArray.ElementGetter valueGetter;

    /** Creates a map merger whose duplicate keys are resolved in favor of the input. */
    public FieldMergeMapAgg(MapType dataType) {
        super(dataType);
        this.binaryKeys = dataType.getKeyType().isAnyOf(DataTypeRoot.BINARY, DataTypeRoot.BYTES);
        this.binaryValues =
                dataType.getValueType().isAnyOf(DataTypeRoot.BINARY, DataTypeRoot.BYTES);
        this.keyGetter = InternalArray.createElementGetter(dataType.getKeyType());
        this.valueGetter = InternalArray.createElementGetter(dataType.getValueType());
    }

    @Override
    public Object agg(Object accumulator, Object inputField) {
        if (accumulator == null || inputField == null) {
            return accumulator == null ? inputField : accumulator;
        }

        InternalMap accumulatorMap = (InternalMap) accumulator;
        InternalMap inputMap = (InternalMap) inputField;
        if (accumulatorMap.size() == 0) {
            return inputField;
        }
        if (inputMap.size() == 0) {
            return accumulator;
        }

        int expectedSize = accumulatorMap.size() + inputMap.size();
        int capacity = (int) (expectedSize / 0.75f) + 1;
        Map<Object, Object> resultMap = new HashMap<>(capacity);
        if (binaryValues) {
            putToMap(resultMap, inputMap);
            putMissingToMap(resultMap, accumulatorMap);
        } else {
            putToMap(resultMap, accumulatorMap);
            putToMap(resultMap, inputMap);
        }
        return toInternalMap(resultMap);
    }

    @Override
    public boolean supportsRetract() {
        return true;
    }

    /**
     * Removes entries by the supplied keys regardless of their values. Overwritten values are not
     * restored, and a retract received before its contribution is not remembered.
     */
    @Override
    public Object retract(Object accumulator, Object retractField) {
        if (accumulator == null || retractField == null) {
            return accumulator;
        }
        InternalMap input = (InternalMap) retractField;
        if (input.size() == 0) {
            return accumulator;
        }
        Predicate<Object> matches = retractKeyMatcher(input);
        InternalMap accumulated = (InternalMap) accumulator;
        InternalArray keys = accumulated.keyArray();
        InternalArray values = accumulated.valueArray();
        Map<Object, Object> result = null;
        for (int i = 0; i < accumulated.size(); i++) {
            Object mapKey = readMapKey(keys, i);
            if (matches.test(mapKey)) {
                if (result == null) {
                    result = new HashMap<>();
                    for (int j = 0; j < i; j++) {
                        result.put(readMapKey(keys, j), valueGetter.getElementOrNull(values, j));
                    }
                }
            } else if (result != null) {
                result.put(mapKey, valueGetter.getElementOrNull(values, i));
            }
        }
        return result == null ? accumulator : toInternalMap(result);
    }

    private Predicate<Object> retractKeyMatcher(InternalMap input) {
        MapType mapType = (MapType) fieldType;
        if (mapType.getKeyType().isAnyOf(DataTypeRoot.ARRAY, DataTypeRoot.MAP, DataTypeRoot.ROW)) {
            if (retractKeysEqual == null) {
                retractKeysEqual = FieldValueEquality.forType(mapType.getKeyType());
            }
            InternalArray keys = input.keyArray();
            return key -> {
                for (int i = 0; i < keys.size(); i++) {
                    if (retractKeysEqual.test(key, keyGetter.getElementOrNull(keys, i))) {
                        return true;
                    }
                }
                return false;
            };
        }
        Set<Object> keys = new HashSet<>();
        InternalArray inputKeys = input.keyArray();
        for (int i = 0; i < input.size(); i++) {
            keys.add(readMapKey(inputKeys, i));
        }
        return keys::contains;
    }

    private Object readMapKey(InternalArray keys, int index) {
        Object key = keyGetter.getElementOrNull(keys, index);
        return binaryKeys ? new ByteArrayWrapper((byte[]) key) : key;
    }

    private InternalMap toInternalMap(Map<Object, Object> resultMap) {
        if (binaryKeys) {
            Object[] keys = new Object[resultMap.size()];
            Object[] values = new Object[resultMap.size()];
            int i = 0;
            for (Map.Entry<Object, Object> entry : resultMap.entrySet()) {
                keys[i] = ((ByteArrayWrapper) entry.getKey()).getData();
                values[i] = entry.getValue();
                i++;
            }
            return new ColumnarMap(new GenericArray(keys), new GenericArray(values));
        }
        return new GenericMap(resultMap);
    }

    private void putToMap(Map<Object, Object> map, InternalMap mapData) {
        InternalArray keyArray = mapData.keyArray();
        InternalArray valueArray = mapData.valueArray();
        for (int i = 0; i < keyArray.size(); i++) {
            Object key = keyGetter.getElementOrNull(keyArray, i);
            Object value = valueGetter.getElementOrNull(valueArray, i);
            map.put(binaryKeys ? new ByteArrayWrapper((byte[]) key) : key, value);
        }
    }

    private void putMissingToMap(Map<Object, Object> map, InternalMap mapData) {
        InternalArray keyArray = mapData.keyArray();
        InternalArray valueArray = mapData.valueArray();
        // Scan backwards so duplicate stored keys retain their last value.
        for (int i = keyArray.size() - 1; i >= 0; i--) {
            Object key = keyGetter.getElementOrNull(keyArray, i);
            Object mapKey = binaryKeys ? new ByteArrayWrapper((byte[]) key) : key;
            if (!map.containsKey(mapKey)) {
                map.put(mapKey, valueGetter.getElementOrNull(valueArray, i));
            }
        }
    }
}
