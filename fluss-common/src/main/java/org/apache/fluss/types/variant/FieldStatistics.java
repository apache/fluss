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

package org.apache.fluss.types.variant;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.types.DataTypeRoot;

import javax.annotation.Nullable;

import java.util.EnumMap;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Counts presence and types for one literal top-level Variant field name. */
@Internal
public final class FieldStatistics {
    private final String fieldName;
    private final Map<DataTypeRoot, Long> typeCounts = new EnumMap<>(DataTypeRoot.class);
    private long presenceCount;
    private long nullCount;

    /** Creates empty statistics for a literal field name, including empty names. */
    public FieldStatistics(String fieldName) {
        this.fieldName = checkNotNull(fieldName);
    }

    FieldStatistics(FieldStatistics other) {
        this.fieldName = other.fieldName;
        this.presenceCount = other.presenceCount;
        this.nullCount = other.nullCount;
        this.typeCounts.putAll(other.typeCounts);
    }

    /** Returns the literal top-level name, without interpreting dots or brackets as paths. */
    public String getFieldName() {
        return fieldName;
    }

    /** Returns occurrences including JSON null; missing fields do not count. */
    public long getPresenceCount() {
        return presenceCount;
    }

    /** Returns occurrences of JSON null. */
    public long getNullCount() {
        return nullCount;
    }

    /** Records a present field; a null type denotes JSON null. */
    public void record(@Nullable DataTypeRoot typeRoot) {
        presenceCount++;
        if (typeRoot == null) {
            nullCount++;
        } else {
            typeCounts.merge(typeRoot, 1L, Long::sum);
        }
    }

    /** Returns presence divided by all sampled rows, including non-objects and SQL NULL. */
    public double presenceRatio(long totalRecords) {
        return totalRecords == 0 ? 0 : (double) presenceCount / totalRecords;
    }

    /** Returns the most frequent non-null type, breaking ties by the enum name. */
    @Nullable
    public DataTypeRoot dominantType() {
        DataTypeRoot dominant = null;
        long maxCount = 0;
        for (Map.Entry<DataTypeRoot, Long> entry : typeCounts.entrySet()) {
            long count = entry.getValue();
            if (count > maxCount
                    || (count == maxCount
                            && dominant != null
                            && entry.getKey().name().compareTo(dominant.name()) < 0)) {
                dominant = entry.getKey();
                maxCount = count;
            }
        }
        return dominant;
    }

    /** Returns the largest non-null type count, or zero for an empty or null-only sample. */
    public long dominantTypeCount() {
        long maxCount = 0;
        for (long count : typeCounts.values()) {
            maxCount = Math.max(maxCount, count);
        }
        return maxCount;
    }

    /**
     * Returns the dominant count divided by non-null occurrences. JSON null provides no type
     * evidence; unsupported non-null types, objects and arrays still count against consistency.
     */
    public double typeConsistency() {
        long nonNullCount = presenceCount - nullCount;
        return nonNullCount == 0 ? 0 : (double) dominantTypeCount() / nonNullCount;
    }

    long typeCount(DataTypeRoot type) {
        return typeCounts.getOrDefault(type, 0L);
    }

    void merge(FieldStatistics other) {
        presenceCount += other.presenceCount;
        nullCount += other.nullCount;
        other.typeCounts.forEach((type, count) -> typeCounts.merge(type, count, Long::sum));
    }
}
