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
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DataTypes;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Selects typed top-level fields from Variant statistics. Presence is measured against all sampled
 * rows; type consistency is measured against present, non-null field values. Both thresholds are
 * inclusive. Null-only fields have no dominant type and are never selected.
 *
 * <p>Eligible fields rank by the number of values matching their selected type, descending, with
 * ties broken by {@link String#compareTo(String)} on literal field names. The selected layout is
 * then ordered by name so changes in ranking alone do not change the layout. Type-count ties use
 * enum names. Integer encoding widths and other numeric types are not coerced. DECIMAL and binary
 * values, objects and arrays are not selected in this version but still count against type
 * consistency.
 *
 * <p>This class only proposes layouts. Writers must preserve values that do not match a selected
 * type, as well as missing versus JSON null, when storage integration is added separately.
 */
@Internal
public final class ShreddingSchemaInferrer {
    /** Default minimum field presence among all sampled rows. */
    public static final double DEFAULT_PRESENCE_THRESHOLD = 0.5;

    /** Default minimum dominant-type ratio among present non-null field values. */
    public static final double DEFAULT_TYPE_CONSISTENCY_THRESHOLD = 0.9;

    /** Default maximum number of selected fields. */
    public static final int DEFAULT_MAX_SHREDDED_FIELDS = 100;

    /** Default minimum number of rows before inference. */
    public static final int DEFAULT_MIN_SAMPLE_SIZE = 1000;

    private double presenceThreshold = DEFAULT_PRESENCE_THRESHOLD;
    private double typeConsistencyThreshold = DEFAULT_TYPE_CONSISTENCY_THRESHOLD;
    private int maxShreddedFields = DEFAULT_MAX_SHREDDED_FIELDS;
    private int minSampleSize = DEFAULT_MIN_SAMPLE_SIZE;

    /** Sets the inclusive minimum presence ratio in [0, 1]. */
    public ShreddingSchemaInferrer setPresenceThreshold(double threshold) {
        checkArgument(threshold >= 0 && threshold <= 1, "presenceThreshold must be in [0, 1]");
        this.presenceThreshold = threshold;
        return this;
    }

    /** Sets the inclusive minimum non-null type consistency in [0, 1]. */
    public ShreddingSchemaInferrer setTypeConsistencyThreshold(double threshold) {
        checkArgument(
                threshold >= 0 && threshold <= 1, "typeConsistencyThreshold must be in [0, 1]");
        this.typeConsistencyThreshold = threshold;
        return this;
    }

    /** Sets the maximum selected field count; zero disables selection. */
    public ShreddingSchemaInferrer setMaxShreddedFields(int maxShreddedFields) {
        checkArgument(maxShreddedFields >= 0, "maxShreddedFields must be non-negative");
        this.maxShreddedFields = maxShreddedFields;
        return this;
    }

    /** Sets the positive minimum number of sampled rows. */
    public ShreddingSchemaInferrer setMinSampleSize(int minSampleSize) {
        checkArgument(minSampleSize > 0, "minSampleSize must be positive");
        this.minSampleSize = minSampleSize;
        return this;
    }

    /** Infers a layout, returning an empty layout if the sample is too small. */
    public ShreddingSchema infer(
            String variantColumnName, Map<String, FieldStatistics> stats, long totalRecords) {
        return inferWithRecentWindow(
                variantColumnName, stats, totalRecords, Collections.emptyMap(), 0);
    }

    /**
     * Infers from combined statistics, using the latest complete window's type only when combined
     * type consistency is below the threshold. Field presence must pass in the combined sample and,
     * when using the recent type, in that window too. The recent window must be included in the
     * combined statistics. Candidates share one field limit and rank by matching counts in the
     * combined sample.
     */
    public ShreddingSchema inferWithRecentWindow(
            String variantColumnName,
            Map<String, FieldStatistics> stats,
            long totalRecords,
            Map<String, FieldStatistics> recentStats,
            long recentRecords) {
        checkArgument(totalRecords >= 0, "totalRecords must be non-negative");
        checkArgument(
                recentRecords >= 0 && recentRecords <= totalRecords,
                "recentRecords must be between zero and totalRecords");
        if (totalRecords < minSampleSize || maxShreddedFields == 0) {
            return new ShreddingSchema(variantColumnName, Collections.emptyList());
        }
        List<Candidate> candidates = new ArrayList<>();
        for (FieldStatistics field : stats.values()) {
            if (field.presenceRatio(totalRecords) < presenceThreshold) {
                continue;
            }
            FieldStatistics typeStats = field;
            if (field.typeConsistency() < typeConsistencyThreshold) {
                typeStats = recentStats.get(field.getFieldName());
                if (recentRecords < minSampleSize
                        || typeStats == null
                        || typeStats.presenceRatio(recentRecords) < presenceThreshold
                        || typeStats.typeConsistency() < typeConsistencyThreshold) {
                    continue;
                }
            }
            DataTypeRoot typeRoot = typeStats.dominantType();
            DataType type = mapToDataType(typeRoot);
            if (type != null) {
                candidates.add(
                        new Candidate(field.getFieldName(), type, field.typeCount(typeRoot)));
            }
        }
        candidates.sort(
                Comparator.comparingLong((Candidate candidate) -> candidate.matchingCount)
                        .reversed()
                        .thenComparing(candidate -> candidate.name));
        List<ShreddedField> fields = new ArrayList<>();
        for (int i = 0; i < Math.min(candidates.size(), maxShreddedFields); i++) {
            Candidate candidate = candidates.get(i);
            fields.add(new ShreddedField(candidate.name, candidate.type));
        }
        return new ShreddingSchema(variantColumnName, fields);
    }

    /**
     * Reinfers from a complete sample window. Returns empty for an unchanged layout or insufficient
     * samples; a present empty layout means all previously selected fields should be removed.
     */
    public Optional<ShreddingSchema> update(
            ShreddingSchema current, Map<String, FieldStatistics> stats, long totalRecords) {
        checkArgument(totalRecords >= 0, "totalRecords must be non-negative");
        if (totalRecords < minSampleSize) {
            return Optional.empty();
        }
        ShreddingSchema inferred = infer(current.getVariantColumnName(), stats, totalRecords);
        return inferred.equals(current) ? Optional.empty() : Optional.of(inferred);
    }

    @Nullable
    private static DataType mapToDataType(@Nullable DataTypeRoot root) {
        if (root == null) {
            return null;
        }
        switch (root) {
            case BOOLEAN:
                return DataTypes.BOOLEAN();
            case TINYINT:
                return DataTypes.TINYINT();
            case SMALLINT:
                return DataTypes.SMALLINT();
            case INTEGER:
                return DataTypes.INT();
            case BIGINT:
                return DataTypes.BIGINT();
            case FLOAT:
                return DataTypes.FLOAT();
            case DOUBLE:
                return DataTypes.DOUBLE();
            case STRING:
                return DataTypes.STRING();
            case DATE:
                return DataTypes.DATE();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return DataTypes.TIMESTAMP(6);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return DataTypes.TIMESTAMP_LTZ(6);
            default:
                return null;
        }
    }

    private static final class Candidate {
        private final String name;
        private final DataType type;
        private final long matchingCount;

        private Candidate(String name, DataType type, long matchingCount) {
            this.name = name;
            this.type = type;
            this.matchingCount = matchingCount;
        }
    }
}
