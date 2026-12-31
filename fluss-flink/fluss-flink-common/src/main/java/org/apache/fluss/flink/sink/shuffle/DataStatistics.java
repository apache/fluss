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

import org.apache.flink.annotation.Internal;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Traffic weights collected for shuffle keys. */
@Internal
public class DataStatistics<K> {

    private final Map<K, Long> keyWeights;

    public DataStatistics() {
        this.keyWeights = new HashMap<>();
    }

    DataStatistics(Map<K, Long> keyWeights) {
        this.keyWeights = keyWeights;
    }

    public boolean isEmpty() {
        return keyWeights.isEmpty();
    }

    public void add(K key, long weight) {
        keyWeights.merge(key, weight, Long::sum);
    }

    public Map<K, Long> result() {
        return keyWeights;
    }

    @Override
    public String toString() {
        return "DataStatistics{keyCount=" + keyWeights.size() + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof DataStatistics)) {
            return false;
        }
        DataStatistics<?> that = (DataStatistics<?>) o;
        return Objects.equals(keyWeights, that.keyWeights);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(keyWeights);
    }
}
