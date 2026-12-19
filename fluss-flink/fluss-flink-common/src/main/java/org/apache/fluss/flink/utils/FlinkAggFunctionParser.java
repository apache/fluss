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

package org.apache.fluss.flink.utils;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.metadata.AggFunction;
import org.apache.fluss.metadata.AggFunctionType;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.types.DataType;

import org.apache.flink.configuration.Configuration;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Parser for aggregation function configuration from Flink table properties.
 *
 * <p>Configuration format (column-level only):
 *
 * <pre>
 * fields.&lt;column&gt;.agg = &lt;function_name&gt;
 * fields.&lt;column&gt;.&lt;function_name&gt;.&lt;param_name&gt; = &lt;param_value&gt;
 * fields.&lt;column&gt;.ignore-retract = true|false
 * </pre>
 *
 * <p>Examples:
 *
 * <pre>
 * 'fields.tags.agg' = 'listagg'
 * 'fields.tags.listagg.delimiter' = ';'
 * </pre>
 */
public class FlinkAggFunctionParser {

    private static final String AGG_PREFIX = "fields.";
    private static final String AGG_SUFFIX = ".agg";
    private static final String IGNORE_RETRACT_SUFFIX = ".ignore-retract";

    /** Whether an option configures a column aggregation function ({@code fields.<col>.agg}). */
    public static boolean isAggFunctionOption(String key) {
        return key.startsWith(AGG_PREFIX)
                && key.endsWith(AGG_SUFFIX)
                && key.length() > AGG_PREFIX.length() + AGG_SUFFIX.length();
    }

    /** Returns the field named by an aggregation function option. */
    public static String aggFunctionColumn(String key) {
        return key.substring(AGG_PREFIX.length(), key.length() - AGG_SUFFIX.length());
    }

    /** Whether an option configures field-level retract behavior. */
    public static boolean isIgnoreRetractOption(String key) {
        return key.startsWith(AGG_PREFIX)
                && key.endsWith(IGNORE_RETRACT_SUFFIX)
                && key.length() > AGG_PREFIX.length() + IGNORE_RETRACT_SUFFIX.length();
    }

    /** Returns the field named by an ignore-retract option. */
    public static String ignoreRetractColumn(String key) {
        return key.substring(AGG_PREFIX.length(), key.length() - IGNORE_RETRACT_SUFFIX.length());
    }

    /**
     * Whether an option configures a column aggregation function, its parameters, or field-level
     * retract behavior.
     */
    public static boolean isAggOption(String key) {
        return isAggFunctionOption(key)
                || isIgnoreRetractOption(key)
                || parseAggParameterOption(key) != null;
    }

    /**
     * Validates that all aggregation-related {@code fields.*} options belong to known non-primary
     * key physical columns on an aggregation merge-engine table and match each column's configured
     * aggregation function.
     */
    public static void validateAggOptions(
            Configuration options,
            boolean isAggregationEngine,
            Set<String> physicalColumns,
            Set<String> primaryKeyColumns,
            Map<String, AggFunctionType> configuredFunctions) {
        for (String key : options.keySet()) {
            String column = null;
            AggParameterOption paramOption = null;
            if (isAggFunctionOption(key)) {
                column = aggFunctionColumn(key);
            } else if (isIgnoreRetractOption(key)) {
                column = ignoreRetractColumn(key);
            } else {
                paramOption = parseAggParameterOption(key);
                if (paramOption != null) {
                    column = paramOption.columnName;
                }
            }
            if (column == null) {
                continue;
            }
            if (!isAggregationEngine || !physicalColumns.contains(column)) {
                throw new IllegalArgumentException(
                        "Option '" + key + "' requires a known aggregation table column.");
            }
            if (primaryKeyColumns.contains(column)) {
                throw new IllegalArgumentException(
                        "Cannot set option '" + key + "' for primary key column '" + column + "'.");
            }
            if (paramOption != null) {
                if (AggFunctions.PARAM_IGNORE_RETRACT.equals(paramOption.paramName)) {
                    throw new IllegalArgumentException(
                            "Use '"
                                    + AGG_PREFIX
                                    + column
                                    + IGNORE_RETRACT_SUFFIX
                                    + "' for the field retract rule.");
                }
                AggFunctionType configuredType = configuredFunctions.get(column);
                if (configuredType != paramOption.functionType) {
                    throw new IllegalArgumentException(
                            "Option '"
                                    + key
                                    + "' does not match the aggregation function configured for column '"
                                    + column
                                    + "'.");
                }
            }
        }
    }

    @Nullable
    private static AggParameterOption parseAggParameterOption(String key) {
        if (!key.startsWith(AGG_PREFIX) || isAggFunctionOption(key) || isIgnoreRetractOption(key)) {
            return null;
        }
        String rest = key.substring(AGG_PREFIX.length());
        int firstDot = rest.indexOf('.');
        while (firstDot > 0) {
            int secondDot = rest.indexOf('.', firstDot + 1);
            if (secondDot < 0) {
                break;
            }
            if (secondDot < rest.length() - 1) {
                String funcSegment = rest.substring(firstDot + 1, secondDot);
                AggFunctionType functionType = AggFunctionType.fromString(funcSegment);
                if (functionType != null) {
                    return new AggParameterOption(
                            rest.substring(0, firstDot),
                            functionType,
                            rest.substring(secondDot + 1));
                }
            }
            firstDot = rest.indexOf('.', firstDot + 1);
        }
        return null;
    }

    private static final class AggParameterOption {
        private final String columnName;
        private final AggFunctionType functionType;
        private final String paramName;

        private AggParameterOption(
                String columnName, AggFunctionType functionType, String paramName) {
            this.columnName = columnName;
            this.functionType = functionType;
            this.paramName = paramName;
        }
    }

    /**
     * Parse aggregation function for a column.
     *
     * <p>Returns empty if no aggregation function is configured for this column.
     */
    public static Optional<AggFunction> parseAggFunction(
            String columnName, DataType dataType, Configuration options) {

        // Check column-level configuration: fields.<column>.agg
        String columnFuncKey = AGG_PREFIX + columnName + AGG_SUFFIX;
        String ignoreRetractKey = AGG_PREFIX + columnName + IGNORE_RETRACT_SUFFIX;
        boolean hasIgnoreRetract = options.containsKey(ignoreRetractKey);
        if (!options.containsKey(columnFuncKey) && !hasIgnoreRetract) {
            return Optional.empty();
        }

        boolean ignoreRetract = false;
        if (hasIgnoreRetract) {
            String value = options.getString(ignoreRetractKey, null);
            if (value == null
                    || (!value.equalsIgnoreCase("true") && !value.equalsIgnoreCase("false"))) {
                throw new IllegalArgumentException(
                        "Option '" + ignoreRetractKey + "' must be 'true' or 'false'.");
            }
            ignoreRetract = Boolean.parseBoolean(value);
        }
        if (!options.containsKey(columnFuncKey)) {
            return ignoreRetract
                    ? Optional.of(AggFunctions.LAST_VALUE_IGNORE_NULLS().withIgnoreRetract(true))
                    : Optional.empty();
        }

        String rawFuncName = options.getString(columnFuncKey, null);
        AggFunctionType type = parseAggFunctionType(rawFuncName, columnName);
        String canonicalFuncName = type.toString();
        String normalizedFuncName = rawFuncName.trim().toLowerCase(Locale.ROOT);

        // Collect column-level parameters: fields.<column>.<function_name>.*
        Map<String, String> params =
                collectParameters(AGG_PREFIX + columnName + "." + canonicalFuncName + ".", options);
        if (!normalizedFuncName.equals(canonicalFuncName)) {
            for (Map.Entry<String, String> entry :
                    collectParameters(
                                    AGG_PREFIX + columnName + "." + normalizedFuncName + ".",
                                    options)
                            .entrySet()) {
                if (params.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
                    throw new IllegalArgumentException(
                            "Duplicate parameter '"
                                    + entry.getKey()
                                    + "' for aggregation function on column '"
                                    + columnName
                                    + "'.");
                }
            }
        }
        if (params.containsKey(AggFunctions.PARAM_IGNORE_RETRACT)) {
            throw new IllegalArgumentException(
                    "Use '" + ignoreRetractKey + "' for the field retract rule.");
        }

        return Optional.of(
                createAggFunction(type, params, columnName, dataType)
                        .withIgnoreRetract(ignoreRetract));
    }

    /**
     * Format aggregation function to Flink table options.
     *
     * <p>Converts: AggFunction → Map&lt;String, String&gt;
     *
     * <p>Output format:
     *
     * <pre>
     * fields.&lt;column&gt;.agg = &lt;function_name&gt;
     * fields.&lt;column&gt;.&lt;function_name&gt;.&lt;param&gt; = &lt;value&gt;
     * fields.&lt;column&gt;.ignore-retract = true|false (omitted when false)
     * </pre>
     */
    public static void formatAggFunctionToOptions(
            String columnName, AggFunction aggFunction, Map<String, String> options) {
        // Set function name
        String funcKey = AGG_PREFIX + columnName + AGG_SUFFIX;
        // funcName has already in lower case
        String funcName = aggFunction.getType().toString();
        options.put(funcKey, funcName);

        // Set parameters: fields.<column>.<function_name>.<param>
        for (Map.Entry<String, String> param : aggFunction.getParameters().entrySet()) {
            String paramKey =
                    AggFunctions.PARAM_IGNORE_RETRACT.equals(param.getKey())
                            ? AGG_PREFIX + columnName + IGNORE_RETRACT_SUFFIX
                            : AGG_PREFIX + columnName + "." + funcName + "." + param.getKey();
            options.put(paramKey, param.getValue());
        }
    }

    /**
     * Parse aggregation function type from string.
     *
     * @throws IllegalArgumentException if function name is invalid
     */
    @VisibleForTesting
    static AggFunctionType parseAggFunctionType(@Nullable String funcName, String columnName) {
        if (funcName == null || funcName.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    String.format("Empty aggregation function name for column '%s'", columnName));
        }

        AggFunctionType type = AggFunctionType.fromString(funcName.trim());
        if (type == null) {
            throw new IllegalArgumentException(
                    String.format(
                            "Unknown aggregation function for column '%s': %s\n"
                                    + "Supported functions: %s",
                            columnName, funcName, getSupportedFunctionNames()));
        }

        return type;
    }

    /**
     * Get a comma-separated list of all supported aggregation function names.
     *
     * <p>This method dynamically generates the list from the AggFunctionType enum, ensuring that
     * the error message automatically includes any newly added functions without requiring manual
     * updates.
     *
     * @return comma-separated list of supported function names
     */
    private static String getSupportedFunctionNames() {
        return Arrays.stream(AggFunctionType.values())
                .map(AggFunctionType::toString)
                .sorted()
                .collect(Collectors.joining(", "));
    }

    /**
     * Collect parameters with given prefix.
     *
     * <p>For prefix "fields.tags.listagg.", collects:
     *
     * <ul>
     *   <li>fields.tags.listagg.delimiter → delimiter
     *   <li>fields.tags.listagg.xxx → xxx
     * </ul>
     */
    @VisibleForTesting
    static Map<String, String> collectParameters(String prefix, Configuration options) {
        Map<String, String> params = new HashMap<>();

        for (String key : options.keySet()) {
            if (key.startsWith(prefix)) {
                String paramName = key.substring(prefix.length());
                String paramValue = options.getString(key, null);
                if (paramValue != null) {
                    params.put(paramName, paramValue);
                }
            }
        }

        return params;
    }

    /**
     * Create AggFunction from type and parameters.
     *
     * <p>This method uses the generic factory method from {@link AggFunctions} to create
     * aggregation functions, making it independent of specific function implementations. When new
     * aggregation functions are added to the system, no changes are required here.
     *
     * @param type the aggregation function type
     * @param params the function parameters (may be empty)
     * @param columnName the column name (used for error messages)
     * @param dataType the column data type (use for validate)
     * @return the created aggregation function
     */
    private static AggFunction createAggFunction(
            AggFunctionType type,
            Map<String, String> params,
            String columnName,
            DataType dataType) {
        // Use generic factory method to create aggregation function
        // This delegates parameter handling and validation to the underlying implementation
        AggFunction aggFunction =
                params.isEmpty() ? AggFunctions.of(type) : AggFunctions.of(type, params);

        // Validate all parameters to ensure they are supported and valid
        try {
            aggFunction.validateParameters();
            aggFunction.validateDataType(dataType);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid aggregation function configuration for column '%s': %s",
                            columnName, e.getMessage()),
                    e);
        }

        return aggFunction;
    }
}
