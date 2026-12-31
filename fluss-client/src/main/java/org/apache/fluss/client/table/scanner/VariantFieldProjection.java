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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.ValidationException;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeParser;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.VariantType;
import org.apache.fluss.types.variant.Variant;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** A top-level Variant field projection over materialized log records. */
@Internal
public final class VariantFieldProjection {
    private final int[] columns;
    private final Map<Integer, List<String>> fieldNames;
    private final InternalRow.FieldGetter[] getters;

    private VariantFieldProjection(
            int[] columns,
            Map<Integer, List<String>> fieldNames,
            InternalRow.FieldGetter[] getters) {
        this.columns = columns;
        this.fieldNames = fieldNames;
        this.getters = getters;
    }

    /**
     * Parses literal column names and {@code column:field[::TYPE]} expressions. Returns null when
     * all expressions are literal columns so existing column projection semantics remain intact.
     * Field segments must be non-empty and cannot contain dots or brackets.
     */
    @Nullable
    public static VariantFieldProjection parse(List<String> expressions, RowType rowType) {
        boolean hasFields = expressions.stream().anyMatch(e -> rowType.getFieldIndex(e) < 0);
        if (!hasFields) {
            return null;
        }
        List<ScanProjection> selections = new ArrayList<>();
        for (String expression : expressions) {
            int column = rowType.getFieldIndex(expression);
            String field = null;
            DataType cast = null;
            if (column < 0) {
                // Resolve the longest column name first, including column names containing ':'.
                int prefixLength = -1;
                for (int c = 0; c < rowType.getFieldCount(); c++) {
                    String name = rowType.getFieldNames().get(c);
                    if (expression.startsWith(name + ":") && name.length() > prefixLength) {
                        column = c;
                        prefixLength = name.length();
                    }
                }
                checkArgument(
                        column >= 0,
                        "Field '%s' not found in table schema. Available fields: %s",
                        expression,
                        rowType.getFieldNames());
                field = expression.substring(prefixLength + 1);
                int separator = field.indexOf("::");
                if (separator >= 0) {
                    String type = field.substring(separator + 2).trim();
                    checkArgument(
                            !type.isEmpty(), "Missing cast type in projection '%s'.", expression);
                    try {
                        cast = DataTypeParser.parse(type);
                    } catch (ValidationException e) {
                        throw new IllegalArgumentException(
                                String.format("Invalid cast type in projection '%s'.", expression),
                                e);
                    }
                    field = field.substring(0, separator);
                }
                ScanProjection.validateFieldName(field, expression);
            }
            String columnName = rowType.getFieldNames().get(column);
            selections.add(
                    field == null
                            ? ScanProjection.column(columnName)
                            : cast == null
                                    ? ScanProjection.variantField(columnName, field)
                                    : ScanProjection.variantField(columnName, field, cast));
        }
        return of(selections, rowType);
    }

    /** Resolves explicit selections without interpreting column names as expressions. */
    @Nullable
    public static VariantFieldProjection of(List<ScanProjection> selections, RowType rowType) {
        Map<Integer, Integer> positions = new LinkedHashMap<>();
        Map<Integer, Set<String>> fields = new LinkedHashMap<>();
        Set<Integer> wholeColumns = new LinkedHashSet<>();
        for (ScanProjection selection : selections) {
            if (selection.getFieldName() == null) {
                wholeColumns.add(rowType.getFieldIndex(selection.getColumnName()));
            }
        }
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[selections.size()];
        for (int i = 0; i < selections.size(); i++) {
            ScanProjection selection = selections.get(i);
            int column = rowType.getFieldIndex(selection.getColumnName());
            checkArgument(
                    column >= 0,
                    "Field '%s' not found in table schema. Available fields: %s",
                    selection.getColumnName(),
                    rowType.getFieldNames());
            String field = selection.getFieldName();
            DataType cast = selection.getTargetType();
            checkArgument(
                    field == null || rowType.getTypeAt(column) instanceof VariantType,
                    "Column '%s' is not a VARIANT column.",
                    selection.getColumnName());
            int position = positions.computeIfAbsent(column, unused -> positions.size());
            if (field == null) {
                getters[i] = InternalRow.createFieldGetter(rowType.getTypeAt(column), position);
            } else {
                fields.computeIfAbsent(column, unused -> new LinkedHashSet<>()).add(field);
                boolean detach = !wholeColumns.contains(column);
                getters[i] =
                        row -> {
                            Variant value =
                                    row.isNullAt(position) ? null : row.getVariant(position);
                            Variant child =
                                    value == null || !value.isObject()
                                            ? null
                                            : value.getFieldByName(field);
                            if (cast == null) {
                                // Preserve JSON null and the shared dictionary, but release
                                // unselected parent values.
                                return child == null || !detach
                                        ? child
                                        : new Variant(child.metadata(), child.value());
                            }
                            Object converted = VariantCasts.cast(child, cast);
                            return converted instanceof String
                                    ? BinaryString.fromString((String) converted)
                                    : converted;
                        };
            }
        }
        if (fields.isEmpty()) {
            return null;
        }
        // Whole-column selections must retain every shredded field, irrespective of order.
        fields.keySet().removeAll(wholeColumns);
        Map<Integer, List<String>> hints = new LinkedHashMap<>();
        fields.forEach(
                (column, names) ->
                        hints.put(column, Collections.unmodifiableList(new ArrayList<>(names))));
        return new VariantFieldProjection(
                positions.keySet().stream().mapToInt(Integer::intValue).toArray(),
                Collections.unmodifiableMap(hints),
                getters);
    }

    /** Returns the deduplicated source columns in their materialized row order. */
    public int[] getColumns() {
        return columns.clone();
    }

    /** Returns field hints indexed by the original table column, excluding whole-column reads. */
    public Map<Integer, List<String>> getFieldNames() {
        return fieldNames;
    }

    /** Projects an owned row, detaching raw fields from unselected parent values. */
    InternalRow project(InternalRow source) {
        GenericRow result = new GenericRow(getters.length);
        for (int i = 0; i < getters.length; i++) {
            result.setField(i, getters[i].getFieldOrNull(source));
        }
        return result;
    }

    /** Preserves record identity and consumed offsets while exposing the requested field order. */
    public ScanRecords project(ScanRecords source) {
        if (source.isEmpty()) {
            return source;
        }
        Map<TableBucket, List<ScanRecord>> records = new LinkedHashMap<>();
        Map<TableBucket, Long> offsets = new LinkedHashMap<>();
        for (TableBucket bucket : source.buckets()) {
            List<ScanRecord> projected = new ArrayList<>();
            for (ScanRecord record : source.records(bucket)) {
                projected.add(
                        new ScanRecord(
                                record.getTableId(),
                                record.getSchemaId(),
                                record.logOffset(),
                                record.timestamp(),
                                record.getChangeType(),
                                project(record.getRow()),
                                record.getSizeInBytes()));
            }
            records.put(bucket, projected);
            Long offset = source.consumedUpToOffset(bucket);
            if (offset != null) {
                offsets.put(bucket, offset);
            }
        }
        return new ScanRecords(records, offsets);
    }
}
