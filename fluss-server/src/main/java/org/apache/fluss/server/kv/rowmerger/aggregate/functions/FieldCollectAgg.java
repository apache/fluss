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

import org.apache.fluss.row.BinaryArray;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.array.BinaryArraySplicer;
import org.apache.fluss.server.kv.rowmerger.aggregate.functions.utils.ArrayDistinctCollector;
import org.apache.fluss.types.ArrayType;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

/** Collects array elements, retaining their first occurrence order when distinct is enabled. */
public class FieldCollectAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;

    private final boolean distinct;
    private final ArrayDistinctCollector distinctCollector;
    private final DataType elementType;
    private final boolean spliceable;
    private final InternalArray.ElementGetter elementGetter;
    private transient BiPredicate<Object, Object> retractElementsEqual;

    /** Creates a collector for the given array type and duplicate handling. */
    public FieldCollectAgg(ArrayType dataType, boolean distinct) {
        super(dataType);
        this.distinct = distinct;
        this.elementType = dataType.getElementType();
        this.spliceable = BinaryArraySplicer.supports(elementType);
        this.elementGetter = InternalArray.createElementGetter(elementType);
        this.distinctCollector = distinct ? new ArrayDistinctCollector(elementType) : null;
    }

    @Override
    public Object agg(Object accumulator, Object inputField) {
        if (inputField == null) {
            return accumulator;
        }
        if (accumulator == null && !distinct) {
            return inputField;
        }

        InternalArray accumulatorArray = (InternalArray) accumulator;
        InternalArray inputArray = (InternalArray) inputField;
        int expectedSize =
                (accumulatorArray == null ? 0 : accumulatorArray.size()) + inputArray.size();
        if (expectedSize == 0) {
            return inputField;
        }
        if (!distinct) {
            if (inputArray.size() == 0) {
                return accumulator;
            }
            if (accumulatorArray.size() == 0) {
                return inputField;
            }
            if (spliceable && BinaryArraySplicer.canSplice(accumulatorArray, inputArray)) {
                BinaryArray older = (BinaryArray) accumulatorArray;
                BinaryArray newer = (BinaryArray) inputArray;
                return new BinaryArraySplicer(elementType)
                        .append(older, 0, older.size())
                        .append(newer, 0, newer.size())
                        .build();
            }
            Object[] result = new Object[expectedSize];
            int accumulatorSize = accumulatorArray.size();
            for (int i = 0; i < accumulatorSize; i++) {
                result[i] = elementGetter.getElementOrNull(accumulatorArray, i);
            }
            for (int i = 0; i < inputArray.size(); i++) {
                result[accumulatorSize + i] = elementGetter.getElementOrNull(inputArray, i);
            }
            return new GenericArray(result);
        }

        ArrayDistinctCollector.Accumulator elements =
                distinctCollector.newAccumulator(expectedSize);
        collectDistinct(elements, accumulatorArray);
        int accumulatorDistinctSize = elements.size();
        collectDistinct(elements, inputArray);
        if (accumulatorArray != null
                && accumulatorDistinctSize == accumulatorArray.size()
                && elements.size() == accumulatorDistinctSize) {
            return accumulator;
        }
        return elements.toArray();
    }

    @Override
    public boolean requiresAggOnFirstWrite() {
        return distinct;
    }

    @Override
    public boolean supportsRetract() {
        return true;
    }

    /**
     * Removes one matching accumulated occurrence for each supplied element, including null.
     * Missing occurrences are ignored; no pending retract or distinct contribution count is kept.
     */
    @Override
    public Object retract(Object accumulator, Object retractField) {
        if (accumulator == null || retractField == null) {
            return accumulator;
        }
        InternalArray input = (InternalArray) retractField;
        if (input.size() == 0) {
            return accumulator;
        }
        Predicate<Object> retractOccurrence = retractMatcher(input);
        InternalArray accumulated = (InternalArray) accumulator;
        List<Object> result = null;
        for (int i = 0; i < accumulated.size(); i++) {
            Object element = elementGetter.getElementOrNull(accumulated, i);
            if (retractOccurrence.test(element)) {
                if (result == null) {
                    result = new ArrayList<>(accumulated.size() - 1);
                    for (int j = 0; j < i; j++) {
                        result.add(elementGetter.getElementOrNull(accumulated, j));
                    }
                }
            } else if (result != null) {
                result.add(element);
            }
        }
        return result == null ? accumulator : new GenericArray(result.toArray());
    }

    private Predicate<Object> retractMatcher(InternalArray input) {
        if (elementType.isAnyOf(DataTypeRoot.ARRAY, DataTypeRoot.MAP, DataTypeRoot.ROW)) {
            if (retractElementsEqual == null) {
                retractElementsEqual = FieldValueEquality.forType(elementType);
            }
            List<Object> pending = new ArrayList<>(input.size());
            for (int i = 0; i < input.size(); i++) {
                pending.add(elementGetter.getElementOrNull(input, i));
            }
            return element -> retractOne(pending, element);
        }

        Map<Object, Integer> counts = new HashMap<>();
        for (int i = 0; i < input.size(); i++) {
            counts.merge(
                    FieldValueEquality.scalarKey(elementGetter.getElementOrNull(input, i)),
                    1,
                    Integer::sum);
        }
        return element -> {
            Object key = FieldValueEquality.scalarKey(element);
            Integer count = counts.get(key);
            if (count == null) {
                return false;
            }
            if (count == 1) {
                counts.remove(key);
            } else {
                counts.put(key, count - 1);
            }
            return true;
        };
    }

    private boolean retractOne(List<Object> pending, Object element) {
        Iterator<Object> iterator = pending.iterator();
        while (iterator.hasNext()) {
            if (retractElementsEqual.test(iterator.next(), element)) {
                iterator.remove();
                return true;
            }
        }
        return false;
    }

    private void collectDistinct(ArrayDistinctCollector.Accumulator elements, InternalArray array) {
        if (array == null) {
            return;
        }
        for (int i = 0; i < array.size(); i++) {
            elements.add(array, i);
        }
    }
}
