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

package org.apache.fluss.flink.source.lookup;

import org.apache.fluss.client.lookup.Lookup;
import org.apache.fluss.client.lookup.LookupType;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.flink.utils.FlinkUtils;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.Ints;
import org.apache.fluss.utils.ArrayUtils;

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.RowData.FieldGetter;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * A utility class to normalize the lookup key row to match the Fluss key fields order and drop the
 * lookup result that doesn't match remaining conditions.
 *
 * <p>For example, if we have a Fluss table with the following schema: <code>
 * [id: int, name: string, age: int, score: double]</code> with primary key (name, id). And a lookup
 * condition <code>dim.id = src.id AND dim.name = src.name AND dim.age = 32</code>. The lookup key
 * row will be <code>[1001, "Alice", 32]</code>. We need to normalize the lookup key row into <code>
 * ["Alice", 1001]</code>, and construct a remaining filter for <code>{age == 32}</code>.
 */
public class LookupNormalizer implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(LookupNormalizer.class);

    /** Mapping from normalized key index to the lookup key index (in the lookup row). */
    private final FieldGetter[] normalizedKeyGetters;

    /** The field getter to get remaining condition value from the lookup key row. */
    @Nullable private final FieldGetter[] conditionFieldGetters;

    /** The field getter to get the remaining condition result from the lookup result row. */
    @Nullable private final FieldGetter[] resultFieldGetters;

    /**
     * The lookup request type (primary key lookup or prefix lookup) requested from Flink to Fluss.
     */
    private final LookupType lookupType;

    @Nullable private final Schema.Index secondaryIndex;

    /** The indexes of the lookup keys in the lookup key row. */
    private final int[] lookupKeyIndexes;

    private LookupNormalizer(
            LookupType lookupType,
            @Nullable Schema.Index secondaryIndex,
            int[] lookupKeyIndexes,
            FieldGetter[] normalizedKeyGetters,
            @Nullable FieldGetter[] conditionFieldGetters,
            @Nullable FieldGetter[] resultFieldGetters) {
        this.lookupType = lookupType;
        this.secondaryIndex = secondaryIndex;
        this.lookupKeyIndexes = lookupKeyIndexes;
        this.normalizedKeyGetters = normalizedKeyGetters;
        this.conditionFieldGetters = conditionFieldGetters;
        this.resultFieldGetters = resultFieldGetters;
        if (conditionFieldGetters != null) {
            checkState(resultFieldGetters != null, "The resultFieldGetters should not be null.");
            checkState(
                    conditionFieldGetters.length == resultFieldGetters.length,
                    "The length of conditionFieldGetters and resultFieldGetters should be equal.");
        }
    }

    /**
     * Returns the lookup type (primary key lookup, or prefix key lookup) requested from Flink to
     * Fluss.
     */
    public LookupType getLookupType() {
        return lookupType;
    }

    /** Returns the indexes of the normalized lookup keys. */
    public int[] getLookupKeyIndexes() {
        return lookupKeyIndexes;
    }

    Lookuper createLookuper(Table table, RowType flinkRowType, boolean insertIfNotExists) {
        List<String> lookupColumns =
                FlinkUtils.projectRowType(flinkRowType, lookupKeyIndexes).getFieldNames();
        if (lookupType == LookupType.SECONDARY_INDEX_LOOKUP) {
            String indexName = requirePlannedSecondaryIndex(table.getTableInfo().getSchema());
            Lookuper lookuper = table.getSecondaryIndexLookuper(indexName);
            LOG.info(
                    "Created secondary-index lookup for table {} on columns {} using index {}",
                    table.getTableInfo().getTablePath(),
                    lookupColumns,
                    indexName);
            return lookuper;
        } else {
            Lookup lookup = table.newLookup();
            if (lookupType == LookupType.PREFIX_LOOKUP) {
                lookup = lookup.lookupBy(lookupColumns);
            } else if (insertIfNotExists) {
                lookup = lookup.enableInsertIfNotExists();
            }
            Lookuper lookuper = lookup.createLookuper();
            LOG.info(
                    "Created {} lookup for table {} on columns {}",
                    lookupType == LookupType.PREFIX_LOOKUP ? "prefix" : "primary-key",
                    table.getTableInfo().getTablePath(),
                    lookupColumns);
            return lookuper;
        }
    }

    /** Normalize the lookup key row to match the request key and the key fields order. */
    public RowData normalizeLookupKey(RowData lookupKey) {
        GenericRowData normalizedKey = new GenericRowData(normalizedKeyGetters.length);
        for (int i = 0; i < normalizedKeyGetters.length; i++) {
            normalizedKey.setField(i, normalizedKeyGetters[i].getFieldOrNull(lookupKey));
        }
        return normalizedKey;
    }

    @Nullable
    public RemainingFilter createRemainingFilter(RowData lookupKey) {
        if (conditionFieldGetters == null || resultFieldGetters == null) {
            return null;
        }

        FieldCondition[] fieldConditions = new FieldCondition[conditionFieldGetters.length];
        for (int i = 0; i < conditionFieldGetters.length; i++) {
            fieldConditions[i] =
                    new FieldCondition(
                            copyConditionValue(conditionFieldGetters[i].getFieldOrNull(lookupKey)),
                            resultFieldGetters[i]);
        }
        return new RemainingFilter(fieldConditions);
    }

    private static Object copyConditionValue(Object value) {
        if (value instanceof byte[]) {
            return ((byte[]) value).clone();
        }
        if (value instanceof StringData) {
            return StringData.fromString(value.toString());
        }
        return value;
    }

    /** A filter to check if the lookup result matches the remaining conditions. */
    public static class RemainingFilter {
        private final FieldCondition[] fieldConditions;

        private RemainingFilter(FieldCondition[] fieldConditions) {
            this.fieldConditions = fieldConditions;
        }

        public boolean isMatch(RowData result) {
            for (FieldCondition condition : fieldConditions) {
                if (!condition.fieldMatches(result)) {
                    return false;
                }
            }
            return true;
        }
    }

    private static class FieldCondition {
        private final Object expectedValue;
        private final FieldGetter resultFieldGetter;

        private FieldCondition(Object expectedValue, FieldGetter resultFieldGetter) {
            this.expectedValue = expectedValue;
            this.resultFieldGetter = resultFieldGetter;
        }

        public boolean fieldMatches(RowData result) {
            Object fieldValue = resultFieldGetter.getFieldOrNull(result);
            return Objects.deepEquals(expectedValue, fieldValue);
        }
    }

    // --------------------------------------------------------------------------------------------

    /** Create a {@link LookupNormalizer} for primary key lookup. */
    public static LookupNormalizer createPrimaryKeyLookupNormalizer(
            int[] primaryKeys, RowType schema) {
        List<String> primaryKeyNames = fieldNames(primaryKeys, schema);
        return createLookupNormalizer(
                primaryKeyNames, primaryKeyNames, primaryKeys, schema, LookupType.LOOKUP, null);
    }

    /** Resolves a lookup on a table without secondary indexes. */
    public static LookupNormalizer validateAndCreateLookupNormalizer(
            int[][] lookupKeyIndexes,
            int[] primaryKeys,
            int[] bucketKeys,
            int[] partitionKeys,
            RowType schema,
            @Nullable int[] projectedFields) {
        return validateAndCreateLookupNormalizer(
                lookupKeyIndexes,
                primaryKeys,
                bucketKeys,
                partitionKeys,
                schema,
                projectedFields,
                Collections.emptyList());
    }

    /**
     * Validate the lookup key indexes and primary keys, and create a {@link LookupNormalizer}.
     *
     * @param lookupKeyIndexes the indexes of the lookup keys in the table row
     * @param primaryKeys the indexes of the primary keys of the table
     * @param bucketKeys the indexes of the bucket keys of the table, must be a part of primary keys
     * @param partitionKeys the indexes of the partition keys of the table, maybe empty if the table
     *     is not partitioned
     * @param schema the schema of the table
     * @param projectedFields the projected fields, or null if no projection pushdown
     * @param secondaryIndexes the secondary index definitions captured at planning time
     */
    public static LookupNormalizer validateAndCreateLookupNormalizer(
            int[][] lookupKeyIndexes,
            int[] primaryKeys,
            int[] bucketKeys,
            int[] partitionKeys,
            RowType schema,
            @Nullable int[] projectedFields,
            List<Schema.Index> secondaryIndexes) {
        validateTableStructure(primaryKeys, bucketKeys, partitionKeys);
        int[] lookupKeysBeforeProjection = new int[lookupKeyIndexes.length];
        int[] lookupKeys = new int[lookupKeyIndexes.length];
        for (int i = 0; i < lookupKeysBeforeProjection.length; i++) {
            int[] innerKeyArr = lookupKeyIndexes[i];
            checkArgument(innerKeyArr.length == 1, "Do not support nested lookup keys");
            // lookupKeyIndexes passed by Flink is key indexed after projection pushdown,
            // we restore the lookup key indexes before pushdown to easier compare with primary
            // keys.
            if (projectedFields != null) {
                lookupKeysBeforeProjection[i] = projectedFields[innerKeyArr[0]];
            } else {
                lookupKeysBeforeProjection[i] = innerKeyArr[0];
            }
            lookupKeys[i] = innerKeyArr[0];
        }
        List<String> lookupKeyNames = fieldNames(lookupKeysBeforeProjection, schema);
        Set<Integer> lookupFields = new HashSet<>(Ints.asList(lookupKeysBeforeProjection));
        if (lookupFields.containsAll(Ints.asList(primaryKeys))) {
            return createLookupNormalizer(
                    lookupKeyNames,
                    fieldNames(primaryKeys, schema),
                    lookupKeys,
                    schema,
                    LookupType.LOOKUP,
                    null);
        }

        int[] prefixKeys = prefixLookupKeys(primaryKeys, bucketKeys, partitionKeys, lookupFields);
        if (prefixKeys == null || !lookupFields.containsAll(Ints.asList(prefixKeys))) {
            Schema.Index index = findMatchingSecondaryIndex(lookupFields, secondaryIndexes, schema);
            if (index != null) {
                return createLookupNormalizer(
                        lookupKeyNames,
                        index.getColumnNames(),
                        lookupKeys,
                        schema,
                        LookupType.SECONDARY_INDEX_LOOKUP,
                        index);
            }
        }
        if (prefixKeys == null) {
            throw new TableException(
                    "The Fluss lookup function supports lookup tables where the lookup keys "
                            + "include all primary keys, all bucket keys, or match a secondary "
                            + "index. The primary keys are "
                            + fieldNames(primaryKeys, schema)
                            + ", but the lookup keys are "
                            + lookupKeyNames);
        }
        return createLookupNormalizer(
                lookupKeyNames,
                fieldNames(prefixKeys, schema),
                lookupKeys,
                schema,
                LookupType.PREFIX_LOOKUP,
                null);
    }

    private static void validateTableStructure(
            int[] primaryKeys, int[] bucketKeys, int[] partitionKeys) {
        if (primaryKeys.length == 0) {
            throw new UnsupportedOperationException(
                    "Fluss lookup function only support lookup table with primary key.");
        }
        // bucket keys must not be empty
        if (bucketKeys.length == 0 || !ArrayUtils.isSubset(primaryKeys, bucketKeys)) {
            throw new IllegalArgumentException(
                    "Illegal bucket keys: "
                            + Arrays.toString(bucketKeys)
                            + ", must be a part of primary keys: "
                            + Arrays.toString(primaryKeys));
        }
        // partition keys can be empty
        if (partitionKeys.length != 0 && !ArrayUtils.isSubset(primaryKeys, partitionKeys)) {
            throw new IllegalArgumentException(
                    "Illegal partition keys: "
                            + Arrays.toString(partitionKeys)
                            + ", must be a part of primary keys: "
                            + Arrays.toString(primaryKeys));
        }
    }

    @Nullable
    private static int[] prefixLookupKeys(
            int[] primaryKeys, int[] bucketKeys, int[] partitionKeys, Set<Integer> lookupFields) {
        int[] physicalKeys = ArrayUtils.removeSet(primaryKeys, partitionKeys);
        if (bucketKeys.length > physicalKeys.length
                || !ArrayUtils.isPrefix(physicalKeys, bucketKeys)) {
            return null;
        }
        int length = bucketKeys.length;
        while (length < physicalKeys.length - 1 && lookupFields.contains(physicalKeys[length])) {
            length++;
        }
        return ArrayUtils.intersection(
                primaryKeys, ArrayUtils.concat(Arrays.copyOf(physicalKeys, length), partitionKeys));
    }

    @Nullable
    private static Schema.Index findMatchingSecondaryIndex(
            Set<Integer> lookupFields, List<Schema.Index> secondaryIndexes, RowType schema) {
        Schema.Index bestMatch = null;
        int[] bestColumns = null;
        for (Schema.Index index : secondaryIndexes) {
            int[] columns = fieldIndexes(index.getColumnNames(), schema);
            if (lookupFields.containsAll(Ints.asList(columns))
                    && isBetterIndexMatch(columns, bestColumns)) {
                bestMatch = index;
                bestColumns = columns;
            }
        }
        if (bestMatch == null || bestMatch.getVisibility() == IndexVisibility.SYNC) {
            return bestMatch;
        }
        // Delta Join and ordinary Lookup Join share a column-only context. If both guarantees
        // exist on the selected column set, use SYNC regardless of the declared column order.
        Set<String> selected = new HashSet<>(bestMatch.getColumnNames());
        bestColumns = null;
        for (Schema.Index index : secondaryIndexes) {
            if (index.getVisibility() == IndexVisibility.SYNC
                    && index.getColumnNames().size() == selected.size()
                    && selected.containsAll(index.getColumnNames())) {
                int[] columns = fieldIndexes(index.getColumnNames(), schema);
                if (isBetterIndexMatch(columns, bestColumns)) {
                    bestMatch = index;
                    bestColumns = columns;
                }
            }
        }
        return bestMatch;
    }

    private static boolean isBetterIndexMatch(int[] candidate, @Nullable int[] current) {
        if (current == null || candidate.length != current.length) {
            return current == null || candidate.length > current.length;
        }
        return Ints.lexicographicalComparator().compare(candidate, current) < 0;
    }

    private String requirePlannedSecondaryIndex(Schema schema) {
        if (secondaryIndex == null) {
            throw new IllegalStateException(
                    "Secondary index was not bound at planning time. Replan the lookup.");
        }
        for (Schema.Index index : schema.getIndexes()) {
            if (index.getIndexName().equals(secondaryIndex.getIndexName())
                    && index.getColumnNames().equals(secondaryIndex.getColumnNames())
                    && (secondaryIndex.getVisibility() == IndexVisibility.ASYNC
                            || index.getVisibility() == IndexVisibility.SYNC)) {
                return index.getIndexName();
            }
        }
        throw new IllegalStateException(
                "Planned "
                        + secondaryIndex.getVisibility()
                        + " secondary index "
                        + secondaryIndex.getIndexName()
                        + " on "
                        + secondaryIndex.getColumnNames()
                        + " is no longer available. Replan the lookup.");
    }

    /**
     * Create a {@link LookupNormalizer}.
     *
     * <p>Note: We compare string names rather than int index for better error message and
     * readability, the length of lookup key and keys (primary key or index key) shouldn't be large,
     * so the overhead is low.
     *
     * @param originalLookupKeys the original lookup keys that is determined by Flink.
     * @param expectedLookupKeys the expected lookup keys to lookup Fluss.
     */
    private static LookupNormalizer createLookupNormalizer(
            List<String> originalLookupKeys,
            List<String> expectedLookupKeys,
            int[] lookupKeyIndexes,
            RowType schema,
            LookupType lookupType,
            @Nullable Schema.Index secondaryIndex) {
        FieldGetter[] normalizedKeyGetters = new FieldGetter[expectedLookupKeys.size()];
        for (int i = 0; i < expectedLookupKeys.size(); i++) {
            String expectedKey = expectedLookupKeys.get(i);
            LogicalType fieldType = schema.getTypeAt(schema.getFieldIndex(expectedKey));
            int idxInLookupKey = findIndex(originalLookupKeys, expectedKey);
            normalizedKeyGetters[i] = RowData.createFieldGetter(fieldType, idxInLookupKey);
        }

        if (originalLookupKeys.size() == expectedLookupKeys.size()) {
            return new LookupNormalizer(
                    lookupType,
                    secondaryIndex,
                    fieldIndexes(expectedLookupKeys, schema),
                    normalizedKeyGetters,
                    null,
                    null);
        }

        List<FieldGetter> conditionFieldGetters = new ArrayList<>();
        List<FieldGetter> resultFieldGetters = new ArrayList<>();
        for (int i = 0; i < originalLookupKeys.size(); i++) {
            String originalKey = originalLookupKeys.get(i);
            if (!expectedLookupKeys.contains(originalKey)) {
                LogicalType fieldType = schema.getTypeAt(schema.getFieldIndex(originalKey));
                // get the condition field from the original lookup key row
                conditionFieldGetters.add(RowData.createFieldGetter(fieldType, i));
                // get the result field from the lookup result row (projected)
                resultFieldGetters.add(RowData.createFieldGetter(fieldType, lookupKeyIndexes[i]));
            }
        }

        return new LookupNormalizer(
                lookupType,
                secondaryIndex,
                fieldIndexes(expectedLookupKeys, schema),
                normalizedKeyGetters,
                conditionFieldGetters.toArray(new FieldGetter[0]),
                resultFieldGetters.toArray(new FieldGetter[0]));
    }

    private static int findIndex(List<String> columnNames, String key) {
        for (int i = 0; i < columnNames.size(); i++) {
            if (columnNames.get(i).equals(key)) {
                return i;
            }
        }
        throw new TableException(
                "The Fluss lookup function supports lookup tables where the lookup keys "
                        + "include all primary keys, all bucket keys, or match a secondary index."
                        + " Can't find expected key '"
                        + key
                        + "' in lookup keys "
                        + columnNames);
    }

    private static List<String> fieldNames(int[] fieldIndexes, RowType schema) {
        return Arrays.stream(fieldIndexes)
                .mapToObj(i -> schema.getFields().get(i).getName())
                .collect(Collectors.toList());
    }

    private static int[] fieldIndexes(List<String> fieldNames, RowType schema) {
        return fieldNames.stream().mapToInt(schema::getFieldIndex).toArray();
    }
}
