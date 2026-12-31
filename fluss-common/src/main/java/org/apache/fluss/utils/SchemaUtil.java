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

package org.apache.fluss.utils;

import org.apache.fluss.exception.SchemaChangeException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToIntFunction;

import static org.apache.fluss.row.ProjectedRow.UNEXIST_MAPPING;

/** Schema util. */
public class SchemaUtil {
    /** Resolves whole-row protection against the current schema. */
    public static List<String> resolveProtectedColumnNames(
            Schema schema, Schema.SequenceGroup group) {
        if (!group.isAllColumns()) {
            return group.getProtectedColumnNames();
        }
        return resolveProtectedColumnNames(
                schema.getColumnNames(),
                new HashSet<>(schema.getPrimaryKeyColumnNames()),
                new HashSet<>(schema.getAutoIncrementColumnNames()),
                group);
    }

    /** Returns explicit names or all business columns in schema order for a whole-row group. */
    public static List<String> resolveProtectedColumnNames(
            List<String> allColumnNames,
            Set<String> primaryKeyColumns,
            Set<String> autoIncrementColumns,
            Schema.SequenceGroup group) {
        if (!group.isAllColumns()) {
            return group.getProtectedColumnNames();
        }
        List<String> names = new ArrayList<>();
        for (String name : allColumnNames) {
            if (!primaryKeyColumns.contains(name)
                    && !autoIncrementColumns.contains(name)
                    && !group.getSequenceColumnNames().contains(name)) {
                names.add(name);
            }
        }
        return names;
    }

    /**
     * Returns sequence column indexes for the targeted groups, or all groups for a null projection.
     * Each group must be targeted in full or omitted.
     */
    public static BitSet resolveTargetedSequenceColumns(
            Schema schema, @Nullable int[] targetColumns) {
        RowType rowType = schema.getRowType();
        BitSet sequences = new BitSet();
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            List<String> names = group.getSequenceColumnNames();
            if (targetColumns != null) {
                int first = rowType.getFieldIndex(names.get(0));
                boolean targeted = false;
                for (int target : targetColumns) {
                    if (target == first) {
                        targeted = true;
                        break;
                    }
                }
                if (!targeted) {
                    continue;
                }
            }
            for (String name : names) {
                sequences.set(rowType.getFieldIndex(name));
            }
        }
        return sequences;
    }

    /**
     * Returns the first group split by the target columns, or null if each group is whole or
     * omitted.
     */
    @Nullable
    public static Schema.SequenceGroup findIncompleteSequenceGroup(Schema schema, BitSet targets) {
        return findIncompleteSequenceGroup(
                schema.getSequenceGroups(),
                schema.getRowType()::getFieldIndex,
                group -> resolveProtectedColumnNames(schema, group),
                targets);
    }

    /**
     * Returns the first sequence group split by the target columns, or null if each group is whole
     * or omitted.
     */
    @Nullable
    public static Schema.SequenceGroup findIncompleteSequenceGroup(
            List<Schema.SequenceGroup> sequenceGroups,
            ToIntFunction<String> fieldIndexLookup,
            Function<Schema.SequenceGroup, List<String>> protectedColumns,
            BitSet targets) {
        for (Schema.SequenceGroup group : sequenceGroups) {
            List<String> sequenceColumnNames = group.getSequenceColumnNames();
            boolean targeted =
                    targets.get(resolveFieldIndex(fieldIndexLookup, sequenceColumnNames.get(0)));
            for (int i = 1; i < sequenceColumnNames.size(); i++) {
                String name = sequenceColumnNames.get(i);
                if (targets.get(resolveFieldIndex(fieldIndexLookup, name)) != targeted) {
                    return group;
                }
            }
            for (String name : protectedColumns.apply(group)) {
                if (targets.get(resolveFieldIndex(fieldIndexLookup, name)) != targeted) {
                    return group;
                }
            }
        }
        return null;
    }

    private static int resolveFieldIndex(ToIntFunction<String> fieldIndexLookup, String name) {
        int index = fieldIndexLookup.applyAsInt(name);
        if (index < 0) {
            throw new IllegalArgumentException(
                    "Sequence group column '" + name + "' does not exist in schema.");
        }
        return index;
    }

    /**
     * Get the index mapping from origin schema to expected schema. This mapping can be used to
     * convert the row with origin schema to the row with expected schema via {@code
     * ProjectedRow.from(getIndexMapping(inputSchema, targetSchema)).replace(inputRow)}.
     *
     * @param originSchema The origin schema.
     * @param expectedSchema The expected schema.
     * @return The index mapping array. The length of the array is the number of columns in the
     *     expected schema. Each element in the array is the index of the corresponding column in
     *     the origin schema. If a column in the expected schema does not exist in the origin
     *     schema, the corresponding element is UNEXIST_MAPPING (-1).
     * @throws SchemaChangeException if there is a datatype mismatch between the two schemas.
     */
    public static int[] getIndexMapping(Schema originSchema, Schema expectedSchema) {
        List<Schema.Column> originColumns = originSchema.getColumns();
        Map<Integer, Integer> originColumnIdToIndex = new HashMap<>();
        for (int i = 0; i < originColumns.size(); i++) {
            originColumnIdToIndex.put(originColumns.get(i).getColumnId(), i);
        }
        List<Schema.Column> expectedColumns = expectedSchema.getColumns();

        int[] indexMapping = new int[expectedColumns.size()];
        for (int i = 0; i < expectedColumns.size(); i++) {
            Schema.Column expectedColumn = expectedColumns.get(i);
            indexMapping[i] =
                    originColumnIdToIndex.getOrDefault(
                            expectedColumn.getColumnId(), UNEXIST_MAPPING);
            Schema.Column originColumn =
                    indexMapping[i] == UNEXIST_MAPPING ? null : originColumns.get(indexMapping[i]);

            if (originColumn != null
                    && !Objects.equals(
                            expectedColumn.getDataType().copy(true),
                            originColumn.getDataType().copy(true))) {

                throw new SchemaChangeException(
                        String.format(
                                "Expected datatype of column(id=%s,name=%s) is [%s], while the actual datatype is [%s]",
                                expectedColumn.getColumnId(),
                                expectedColumn.getName(),
                                expectedColumn.getDataType(),
                                originColumn.getDataType()),
                        true);
            }
        }

        return indexMapping;
    }
}
