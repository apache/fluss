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

package org.apache.fluss.metadata;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

import static org.apache.fluss.metadata.AggFunctions.PARAM_DELIMITER;
import static org.apache.fluss.metadata.AggFunctions.PARAM_SIZE;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Aggregation function type for aggregate merge engine.
 *
 * <p>This enum represents all supported aggregation function types that can be applied to
 * non-primary key columns in aggregation merge engine tables.
 */
@PublicEvolving
public enum AggFunctionType {
    // Numeric aggregation
    SUM,
    COUNT,
    PRODUCT,
    MAX,
    MIN,

    // Value selection
    LAST_VALUE,
    LAST_VALUE_IGNORE_NULLS,
    FIRST_VALUE,
    FIRST_VALUE_IGNORE_NULLS,

    // String aggregation
    LISTAGG,
    STRING_AGG, // Alias for LISTAGG - maps to same factory

    // Boolean aggregation
    BOOL_AND,
    BOOL_OR,

    // Collection aggregation
    COLLECT,
    MERGE_MAP,

    // Roaring bitmap aggregation
    RBM32,
    RBM64,

    // Apache DataSketches aggregation
    HLL_SKETCH,
    KLL_DOUBLE_SKETCH,

    // Array aggregation
    LAST_N;

    // ------------------------------------------------------------------------------------------

    static final DataTypeRoot[] NUMERIC_TYPES =
            new DataTypeRoot[] {
                DataTypeRoot.TINYINT,
                DataTypeRoot.SMALLINT,
                DataTypeRoot.INTEGER,
                DataTypeRoot.BIGINT,
                DataTypeRoot.FLOAT,
                DataTypeRoot.DOUBLE,
                DataTypeRoot.DECIMAL
            };

    static final DataTypeRoot[] MAX_MIN_TYPES =
            new DataTypeRoot[] {
                DataTypeRoot.CHAR,
                DataTypeRoot.STRING,
                DataTypeRoot.TINYINT,
                DataTypeRoot.SMALLINT,
                DataTypeRoot.INTEGER,
                DataTypeRoot.BIGINT,
                DataTypeRoot.FLOAT,
                DataTypeRoot.DOUBLE,
                DataTypeRoot.DECIMAL,
                DataTypeRoot.DATE,
                DataTypeRoot.TIME_WITHOUT_TIME_ZONE,
                DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
                DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
            };

    /** Parameter name for the distinct flag used in array aggregations. */
    public static final String PARAM_DISTINCT = "distinct";

    /**
     * Returns the set of supported parameter names for this aggregation function.
     *
     * @return an immutable set of parameter names
     */
    public Set<String> getSupportedParameters() {
        switch (this) {
            case LISTAGG:
            case STRING_AGG:
                // LISTAGG and STRING_AGG support optional "delimiter" parameter
                return Collections.singleton(PARAM_DELIMITER);
            case COLLECT:
                return Collections.singleton(PARAM_DISTINCT);
            case LAST_N:
                return Collections.unmodifiableSet(
                        new HashSet<>(Arrays.asList(PARAM_SIZE, PARAM_DISTINCT)));
            default:
                // All other functions do not accept parameters
                return Collections.emptySet();
        }
    }

    /**
     * Returns the set of parameter names that must be provided for this aggregation function.
     *
     * @return an immutable set of required parameter names
     */
    public Set<String> getRequiredParameters() {
        switch (this) {
            case LAST_N:
                // LAST_N has no default for "size"
                return Collections.singleton(PARAM_SIZE);
            default:
                return Collections.emptySet();
        }
    }

    /**
     * Returns the supported data type roots for this aggregation function.
     *
     * @return an array of supported DataTypeRoot values
     */
    public DataTypeRoot[] getSupportedDataTypeRoots() {
        switch (this) {
            case COUNT:
                return new DataTypeRoot[] {DataTypeRoot.BIGINT};
            case BOOL_AND:
            case BOOL_OR:
                return new DataTypeRoot[] {DataTypeRoot.BOOLEAN};
            case RBM32:
            case RBM64:
            case HLL_SKETCH:
            case KLL_DOUBLE_SKETCH:
                return new DataTypeRoot[] {DataTypeRoot.BYTES};
            case LAST_N:
            case COLLECT:
                return new DataTypeRoot[] {DataTypeRoot.ARRAY};
            case MERGE_MAP:
                return new DataTypeRoot[] {DataTypeRoot.MAP};
            case LISTAGG:
            case STRING_AGG:
                return new DataTypeRoot[] {DataTypeRoot.STRING, DataTypeRoot.CHAR};
            case SUM:
            case PRODUCT:
                return NUMERIC_TYPES;

            case MAX:
            case MIN:
                return MAX_MIN_TYPES;

            case LAST_VALUE:
            case LAST_VALUE_IGNORE_NULLS:
            case FIRST_VALUE:
            case FIRST_VALUE_IGNORE_NULLS:
                // all data types are supported
                return DataTypeRoot.values();
            default:
                throw new IllegalStateException("Unsupported aggregation function type: " + this);
        }
    }

    /**
     * Validates a parameter value for this aggregation function.
     *
     * @param parameterName the parameter name
     * @param parameterValue the parameter value
     * @throws IllegalArgumentException if the parameter value is invalid
     */
    public void validateParameter(String parameterName, String parameterValue) {
        // Check if parameter is supported
        if (!getSupportedParameters().contains(parameterName)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Parameter '%s' is not supported for aggregation function '%s'. "
                                    + "Supported parameters: %s",
                            parameterName,
                            this,
                            getSupportedParameters().isEmpty()
                                    ? "none"
                                    : getSupportedParameters()));
        }

        // Validate parameter value based on function type and parameter name
        switch (this) {
            case LISTAGG:
            case STRING_AGG:
                if (AggFunctions.PARAM_DELIMITER.equals(parameterName)) {
                    if (parameterValue == null || parameterValue.isEmpty()) {
                        throw new IllegalArgumentException(
                                String.format(
                                        "Parameter '%s' for aggregation function '%s' must be a non-empty string",
                                        parameterName, this));
                    }
                }
                break;
            case COLLECT:
            case LAST_N:
                if (PARAM_DISTINCT.equals(parameterName)) {
                    if (parameterValue == null
                            || (!parameterValue.equalsIgnoreCase("true")
                                    && !parameterValue.equalsIgnoreCase("false"))) {
                        throw new IllegalArgumentException(
                                String.format(
                                        "Parameter '%s' for aggregation function '%s' must be 'true' or 'false'",
                                        parameterName, this));
                    }
                } else if (AggFunctions.PARAM_SIZE.equals(parameterName)) {
                    int size;
                    try {
                        size = Integer.parseInt(parameterValue);
                    } catch (NumberFormatException e) {
                        size = -1;
                    }
                    if (size <= 0) {
                        throw new IllegalArgumentException(
                                String.format(
                                        "Parameter '%s' for aggregation function '%s' must be a positive integer, but was '%s'",
                                        parameterName, this, parameterValue));
                    }
                }
                break;
            default:
                // No validation needed for other functions (they don't have parameters)
                break;
        }
    }

    /**
     * Validates a data type for this aggregation function.
     *
     * @param fieldType the field data type
     * @throws IllegalArgumentException if the data type is invalid
     */
    public void validateDataType(DataType fieldType) {
        checkArgument(
                fieldType.isAnyOf(getSupportedDataTypeRoots()),
                "Data type for %s column must be part of %s but was '%s'.",
                toString(),
                Arrays.deepToString(getSupportedDataTypeRoots()),
                fieldType);
    }

    /**
     * Returns whether this aggregation function has a retract implementation.
     *
     * <p>The retract rule is specific to each function and does not reconstruct prior history:
     *
     * <ul>
     *   <li>{@link #SUM} subtracts the input, or negates it when the accumulator is null, using the
     *       field's numeric representation.
     *   <li>{@link #PRODUCT} divides by a non-null input when the accumulator is non-null, using
     *       the field's numeric division rules.
     *   <li>{@link #COLLECT} removes one matching occurrence per input element without remembering
     *       unmatched retracts or contribution counts discarded by distinct aggregation.
     *   <li>{@link #MERGE_MAP} removes entries by input key without restoring overwritten values.
     *   <li>{@link #LAST_VALUE} clears to null regardless of the input.
     *   <li>{@link #LAST_VALUE_IGNORE_NULLS} clears to null for a non-null input and preserves the
     *       accumulator for a null input.
     * </ul>
     *
     * @return true if this function has a retract implementation, false otherwise
     */
    public boolean supportsRetract() {
        switch (this) {
            case SUM:
            case PRODUCT:
            case COLLECT:
            case MERGE_MAP:
            case LAST_VALUE:
            case LAST_VALUE_IGNORE_NULLS:
                return true;
            default:
                return false;
        }
    }

    /**
     * Converts a string to an AggFunctionType enum value.
     *
     * <p>This method supports multiple naming formats:
     *
     * <ul>
     *   <li>Underscore format: "last_value_ignore_nulls"
     *   <li>Hyphen format: "last-value-ignore-nulls"
     *   <li>Case insensitive matching
     * </ul>
     *
     * <p>Note: For string_agg, this will return STRING_AGG enum, but the server-side factory will
     * map it to the same implementation as listagg.
     *
     * @param name the aggregation function type name
     * @return the AggFunctionType enum value, or null if not found
     */
    public static AggFunctionType fromString(String name) {
        if (name == null || name.trim().isEmpty()) {
            return null;
        }

        // Normalize the input: convert hyphens to underscores and uppercase
        String normalized = name.replace('-', '_').toUpperCase(Locale.ROOT).trim();

        try {
            return AggFunctionType.valueOf(normalized);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * Converts this AggFunctionType to its string identifier.
     *
     * <p>The identifier is the lowercase name with underscores, e.g., "sum", "last_value".
     *
     * @return the identifier string
     */
    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
