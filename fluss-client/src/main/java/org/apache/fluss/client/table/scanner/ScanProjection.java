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

package org.apache.fluss.client.table.scanner;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.types.DataType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * An explicit column or top-level Variant field selection for a Java log scan.
 *
 * <p>Column and field names are separate references, so adding a similarly named column cannot
 * change the selection. Nested paths are not supported.
 *
 * @since 1.1
 */
@PublicEvolving
public final class ScanProjection implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String columnName;
    @Nullable private final String fieldName;
    @Nullable private final DataType targetType;

    private ScanProjection(
            String columnName, @Nullable String fieldName, @Nullable DataType targetType) {
        this.columnName = checkNotNull(columnName, "Column name must not be null.");
        this.fieldName = fieldName;
        this.targetType = targetType == null ? null : targetType.copy(true);
        if (fieldName != null) {
            validateFieldName(fieldName, columnName + ":" + fieldName);
        }
        checkArgument(
                targetType == null || VariantCasts.supports(targetType),
                "Unsupported Variant cast target: %s",
                targetType);
    }

    /** Selects a complete column by its exact name, including names containing colons. */
    public static ScanProjection column(String columnName) {
        return new ScanProjection(columnName, null, null);
    }

    /** Selects a top-level field as a Variant, preserving JSON null as a value. */
    public static ScanProjection variantField(String columnName, String fieldName) {
        return new ScanProjection(
                columnName, checkNotNull(fieldName, "Field name must not be null."), null);
    }

    /** Selects and casts a top-level field; missing fields and failed casts yield SQL NULL. */
    public static ScanProjection variantField(
            String columnName, String fieldName, DataType targetType) {
        return new ScanProjection(
                columnName,
                checkNotNull(fieldName, "Field name must not be null."),
                checkNotNull(targetType, "Target type must not be null."));
    }

    /** Returns the exact source column name. */
    public String getColumnName() {
        return columnName;
    }

    /** Returns the selected field name, or null for a complete column. */
    @Nullable
    public String getFieldName() {
        return fieldName;
    }

    /** Returns the nullable cast target, or null when no cast is requested. */
    @Nullable
    public DataType getTargetType() {
        return targetType;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ScanProjection)) {
            return false;
        }
        ScanProjection that = (ScanProjection) other;
        return columnName.equals(that.columnName)
                && Objects.equals(fieldName, that.fieldName)
                && Objects.equals(targetType, that.targetType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(columnName, fieldName, targetType);
    }

    @Override
    public String toString() {
        return "ScanProjection{column="
                + columnName
                + ", field="
                + fieldName
                + ", type="
                + targetType
                + '}';
    }

    static void validateFieldName(String fieldName, String expression) {
        checkArgument(
                !fieldName.isEmpty()
                        && fieldName.indexOf('.') < 0
                        && fieldName.indexOf('[') < 0
                        && fieldName.indexOf(']') < 0
                        && !fieldName.contains("::"),
                "Variant projection '%s' must select a single non-empty top-level field; nested paths are not supported.",
                expression);
    }
}
