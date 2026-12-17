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

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Aggregation function with optional parameters for aggregate merge engine.
 *
 * <p>This class represents a parameterized aggregation function that can be applied to non-primary
 * key columns in aggregation merge engine tables. It encapsulates both the function type and
 * function-specific parameters (e.g., delimiter for LISTAGG).
 *
 * <p>Use {@link AggFunctions} utility class to create instances:
 *
 * <pre>{@code
 * AggFunction sumFunc = AggFunctions.SUM();
 * AggFunction listaggFunc = AggFunctions.LISTAGG(";");
 * }</pre>
 *
 * @since 0.9
 */
@PublicEvolving
public final class AggFunction implements Serializable {

    private static final long serialVersionUID = 1L;

    private final AggFunctionType type;
    private final Map<String, String> parameters;

    /**
     * Creates an aggregation function with the specified type and parameters.
     *
     * @param type the aggregation function type
     * @param parameters the function parameters (nullable)
     */
    AggFunction(AggFunctionType type, @Nullable Map<String, String> parameters) {
        this.type = Objects.requireNonNull(type, "Aggregation function type must not be null");
        if (parameters == null || parameters.isEmpty()) {
            this.parameters = Collections.emptyMap();
        } else {
            Map<String, String> normalized = new HashMap<>(parameters);
            String ignoreRetract = normalized.get(AggFunctions.PARAM_IGNORE_RETRACT);
            if ("false".equalsIgnoreCase(ignoreRetract)) {
                normalized.remove(AggFunctions.PARAM_IGNORE_RETRACT);
            } else if ("true".equalsIgnoreCase(ignoreRetract)) {
                normalized.put(AggFunctions.PARAM_IGNORE_RETRACT, "true");
            }
            this.parameters =
                    normalized.isEmpty()
                            ? Collections.emptyMap()
                            : Collections.unmodifiableMap(normalized);
        }
    }

    /**
     * Returns the aggregation function type.
     *
     * @return the function type
     */
    public AggFunctionType getType() {
        return type;
    }

    /**
     * Returns the function parameters.
     *
     * @return an immutable map of parameters
     */
    public Map<String, String> getParameters() {
        return parameters;
    }

    /**
     * Whether retract leaves this field's accumulator unchanged.
     *
     * @since 1.1
     */
    public boolean isIgnoreRetract() {
        return Boolean.parseBoolean(parameters.get(AggFunctions.PARAM_IGNORE_RETRACT));
    }

    /**
     * Returns a function with the requested retract behavior.
     *
     * @since 1.1
     */
    public AggFunction withIgnoreRetract(boolean ignoreRetract) {
        Map<String, String> updated = new HashMap<>(parameters);
        if (ignoreRetract) {
            updated.put(AggFunctions.PARAM_IGNORE_RETRACT, "true");
        } else {
            updated.remove(AggFunctions.PARAM_IGNORE_RETRACT);
        }
        return new AggFunction(type, updated);
    }

    /**
     * Gets a specific parameter value.
     *
     * @param key the parameter key
     * @return the parameter value, or null if not found
     */
    @Nullable
    public String getParameter(String key) {
        return parameters.get(key);
    }

    /**
     * Checks if this function has any parameters.
     *
     * @return true if parameters are present, false otherwise
     */
    public boolean hasParameters() {
        return !parameters.isEmpty();
    }

    /**
     * Validates data type of this aggregation function. This method checks that the field data type
     * is valid
     *
     * @param fieldType the field data type
     * @throws IllegalArgumentException if any data type is invalid
     */
    public void validateDataType(DataType fieldType) {
        type.validateDataType(fieldType);
    }

    /**
     * Validates all parameters of this aggregation function.
     *
     * <p>This method checks that:
     *
     * <ul>
     *   <li>All parameters required by the function type are present
     *   <li>All parameter names are supported by the function type
     *   <li>All parameter values are valid
     * </ul>
     *
     * @throws IllegalArgumentException if any parameter is missing or invalid
     */
    public void validateParameters() {
        for (String required : type.getRequiredParameters()) {
            if (!parameters.containsKey(required)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Parameter '%s' is required for aggregation function '%s'.",
                                required, type));
            }
        }
        for (Map.Entry<String, String> entry : parameters.entrySet()) {
            type.validateParameter(entry.getKey(), entry.getValue());
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        AggFunction that = (AggFunction) o;
        return type == that.type && parameters.equals(that.parameters);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, parameters);
    }

    @Override
    public String toString() {
        if (parameters.isEmpty()) {
            return type.toString();
        }
        return type.toString() + parameters;
    }
}
