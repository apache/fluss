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
import javax.annotation.concurrent.NotThreadSafe;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Collects exact presence and type counts for a bounded set of top-level Variant fields.
 *
 * <p>Every row, including SQL NULL, JSON null and non-objects, contributes to the sample size.
 * Missing fields contribute no presence. Present JSON null contributes presence but no type
 * evidence. Objects, arrays and unsupported primitives contribute non-null type evidence without
 * being selected for shredding. Integer encoding widths, FLOAT, DOUBLE and DECIMAL stay distinct so
 * selected types match values that can be shredded without changing their original encoding.
 *
 * <p>Retains at most {@code maxTrackedFields} names, choosing the lexicographically smallest with
 * {@link String#compareTo(String)} independently of row order. A retained name was tracked from its
 * first occurrence: the largest retained name can only decrease. This bounds memory while keeping
 * exact counts, at the cost of potentially excluding frequent fields with larger names. Names
 * longer than {@code maxFieldNameLength} UTF-16 code units are ignored. These limits only affect
 * optimization opportunities, not the values that a future writer must preserve.
 *
 * <p>Statistics accumulate until {@link #reset()}; callers decide when to start a new sample
 * window.
 */
@Internal
@NotThreadSafe
public final class VariantStatisticsCollector {
    /** Default maximum number of retained field names. */
    public static final int DEFAULT_MAX_TRACKED_FIELDS = 1000;

    /** Default maximum retained name length in UTF-16 code units. */
    public static final int DEFAULT_MAX_FIELD_NAME_LENGTH = 1024;

    private final int maxTrackedFields;
    private final int maxFieldNameLength;
    private final TreeMap<String, FieldStatistics> fieldStats = new TreeMap<>();
    private long totalRecords;

    /** Creates a collector with bounded default field count and name length. */
    public VariantStatisticsCollector() {
        this(DEFAULT_MAX_TRACKED_FIELDS, DEFAULT_MAX_FIELD_NAME_LENGTH);
    }

    /** Creates a collector with positive limits on retained names and each name's length. */
    public VariantStatisticsCollector(int maxTrackedFields, int maxFieldNameLength) {
        checkArgument(maxTrackedFields > 0, "maxTrackedFields must be positive");
        checkArgument(maxFieldNameLength > 0, "maxFieldNameLength must be positive");
        this.maxTrackedFields = maxTrackedFields;
        this.maxFieldNameLength = maxFieldNameLength;
    }

    /** Collects one row without traversing nested objects or arrays. */
    public void collect(@Nullable Variant variant) {
        totalRecords++;
        if (variant == null || !variant.isObject()) {
            return;
        }
        byte[] metadata = variant.metadata();
        byte[] value = variant.value();
        int numFields = variant.objectSize();
        for (int i = 0; i < numFields; i++) {
            int fieldId = VariantUtil.objectFieldId(value, 0, i);
            String name = VariantUtil.metadataFieldName(metadata, fieldId);
            // Tracking limits must not determine whether a malformed child is accepted.
            int offset = VariantUtil.objectFieldValueOffset(value, 0, i);
            FieldStatistics stats = getOrCreateField(name);
            if (stats != null) {
                stats.record(
                        mapToDataTypeRoot(value, offset, VariantUtil.basicType(value, offset)));
            }
        }
    }

    /**
     * Adds another collector's counts without sharing mutable statistics. Both collectors must have
     * identical limits so every field retained after merging has complete counts.
     */
    public void merge(VariantStatisticsCollector other) {
        checkArgument(
                maxTrackedFields == other.maxTrackedFields
                        && maxFieldNameLength == other.maxFieldNameLength,
                "Cannot merge Variant statistics collected with different limits.");
        totalRecords += other.totalRecords;
        for (FieldStatistics source : other.fieldStats.values()) {
            FieldStatistics target = getOrCreateField(source.getFieldName());
            if (target != null) {
                target.merge(source);
            }
        }
    }

    /** Returns the number of sampled rows. */
    public long getTotalRecords() {
        return totalRecords;
    }

    /**
     * Returns an independently owned snapshot; changing its statistics cannot affect this
     * collector.
     */
    public Map<String, FieldStatistics> getStatistics() {
        Map<String, FieldStatistics> snapshot = new TreeMap<>();
        fieldStats.forEach((name, stats) -> snapshot.put(name, new FieldStatistics(stats)));
        return Collections.unmodifiableMap(snapshot);
    }

    /** Clears all counts and retained names to begin a new sample window. */
    public void reset() {
        fieldStats.clear();
        totalRecords = 0;
    }

    @Nullable
    private FieldStatistics getOrCreateField(String name) {
        if (name.length() > maxFieldNameLength) {
            return null;
        }
        FieldStatistics stats = fieldStats.get(name);
        if (stats == null) {
            if (fieldStats.size() == maxTrackedFields) {
                if (name.compareTo(fieldStats.lastKey()) >= 0) {
                    return null;
                }
                fieldStats.pollLastEntry();
            }
            stats = new FieldStatistics(name);
            fieldStats.put(name, stats);
        }
        return stats;
    }

    @Nullable
    private static DataTypeRoot mapToDataTypeRoot(byte[] value, int offset, int basicType) {
        switch (basicType) {
            case VariantUtil.BASIC_TYPE_PRIMITIVE:
                return mapPrimitiveType(value, offset);
            case VariantUtil.BASIC_TYPE_SHORT_STRING:
                return DataTypeRoot.STRING;
            case VariantUtil.BASIC_TYPE_OBJECT:
                return DataTypeRoot.ROW;
            case VariantUtil.BASIC_TYPE_ARRAY:
                return DataTypeRoot.ARRAY;
            default:
                return DataTypeRoot.VARIANT;
        }
    }

    @Nullable
    private static DataTypeRoot mapPrimitiveType(byte[] value, int offset) {
        int primitiveTypeId = VariantUtil.primitiveTypeId(value, offset);
        switch (primitiveTypeId) {
            case VariantUtil.PRIMITIVE_TYPE_NULL:
                return null;
            case VariantUtil.PRIMITIVE_TYPE_TRUE:
            case VariantUtil.PRIMITIVE_TYPE_FALSE:
                return DataTypeRoot.BOOLEAN;
            case VariantUtil.PRIMITIVE_TYPE_INT8:
                return DataTypeRoot.TINYINT;
            case VariantUtil.PRIMITIVE_TYPE_INT16:
                return DataTypeRoot.SMALLINT;
            case VariantUtil.PRIMITIVE_TYPE_INT32:
                return DataTypeRoot.INTEGER;
            case VariantUtil.PRIMITIVE_TYPE_INT64:
                return DataTypeRoot.BIGINT;
            case VariantUtil.PRIMITIVE_TYPE_FLOAT:
                return DataTypeRoot.FLOAT;
            case VariantUtil.PRIMITIVE_TYPE_DOUBLE:
                return DataTypeRoot.DOUBLE;
            case VariantUtil.PRIMITIVE_TYPE_STRING:
                return DataTypeRoot.STRING;
            case VariantUtil.PRIMITIVE_TYPE_DATE:
                return DataTypeRoot.DATE;
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP:
                return DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP_NTZ:
                return DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE;
            case VariantUtil.PRIMITIVE_TYPE_DECIMAL4:
            case VariantUtil.PRIMITIVE_TYPE_DECIMAL8:
            case VariantUtil.PRIMITIVE_TYPE_DECIMAL16:
                return DataTypeRoot.DECIMAL;
            case VariantUtil.PRIMITIVE_TYPE_BINARY:
                return DataTypeRoot.BYTES;
            default:
                return DataTypeRoot.VARIANT;
        }
    }
}
