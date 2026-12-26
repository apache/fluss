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

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.row.InternalRow;

import org.apache.flink.api.common.typeutils.TypeSerializer;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Comparator;

/** Extracts shuffle keys that remain valid after the input row is reused. */
@Internal
public interface ShuffleKeyExtractor<K> extends Serializable {

    /** Extracts an independently owned key. */
    K getKey(InternalRow row);

    /** Creates the serializer used for statistics exchange. */
    TypeSerializer<K> createSerializer();

    /** Returns the range comparator, or null for partition-only distribution. */
    @Nullable
    default Comparator<K> comparator() {
        return null;
    }

    /** Whether this extractor uses ordered range distribution. */
    default boolean isRange() {
        return comparator() != null;
    }

    /** Whether two range keys belong to the same physical partition. */
    default boolean samePartition(K left, K right) {
        return true;
    }
}
