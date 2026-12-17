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
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.utils.ArrayUtils;

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.RowData.FieldGetter;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkArgument;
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

    /** Mapping from normalized key index to the lookup key index (in the lookup row). */
    @Nullable private final FieldGetter[] normalizedKeyGetters;

    /** The field getter to get remaining condition value from the lookup key row. */
    @Nullable private final FieldGetter[] conditionFieldGetters;

    /** The field getter to get the remaining condition result from the lookup result row. */
    @Nullable private final FieldGetter[] resultFieldGetters;

    /**
     * The lookup request type (primary key lookup or prefix lookup) requested from Flink to Fluss.
     */
    @Nullable private final LookupType lookupType;

    @Nullable private final Schema.Index index;

    /** The indexes of the lookup keys in the lookup key row. */
    private final int[] lookupKeyIndexes;

    private LookupNormalizer(
            @Nullable LookupType lookupType,
            @Nullable Schema.Index index,
            int[] lookupKeyIndexes,
            @Nullable FieldGetter[] normalizedKeyGetters,
            @Nullable FieldGetter[] conditionFieldGetters,
            @Nullable FieldGetter[] resultFieldGetters) {
        this.lookupType = lookupType;
        this.index = index;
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

    /** Returns the main-table lookup type, or null for an index lookup. */
    @Nullable
    public LookupType getLookupType() {
        return lookupType;
    }

    /** Returns the indexes of the normalized lookup keys. */
    public int[] getLookupKeyIndexes() {
        return lookupKeyIndexes;
    }

    /** Normalize the lookup key row to match the request key and the key fields order. */
    public RowData normalizeLookupKey(RowData lookupKey) {
        if (normalizedKeyGetters == null) {
            return lookupKey;
        }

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
                            conditionFieldGetters[i].getFieldOrNull(lookupKey),
                            resultFieldGetters[i]);
        }
        return new RemainingFilter(fieldConditions);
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

    /** Returns whether this lookup uses a secondary index. */
    public boolean isIndexLookup() {
        return index != null;
    }

    /** Returns the selected index, or null for primary key and prefix lookups. */
    @Nullable
    Schema.Index getIndex() {
        return index;
    }

    Lookuper createLookuper(
            Table table,
            RowType schema,
            boolean insertIfNotExists,
            boolean historicalPartitionFallbackEnabled) {
        Lookup lookup = table.newLookup();
        if (!historicalPartitionFallbackEnabled) {
            lookup = lookup.disableHistoricalPartitionFallback();
        }
        if (index != null) {
            // Reject drops or downgrades before lookupBy resolves by column set, preferring SYNC.
            if (table.getTableInfo().getSchema().getIndexes().stream()
                    .noneMatch(live -> matchesPlannedIndex(live, index))) {
                throw new TableException(
                        "Index '"
                                + index.getIndexName()
                                + "' is no longer available. Replan the lookup.");
            }
            lookup = lookup.lookupBy(index.getColumnNames());
        } else if (lookupType == LookupType.PREFIX_LOOKUP) {
            lookup = lookup.lookupBy(fieldNames(lookupKeyIndexes, schema));
        } else if (insertIfNotExists) {
            lookup = lookup.enableInsertIfNotExists();
        }
        return lookup.createLookuper();
    }

    private static boolean matchesPlannedIndex(Schema.Index live, Schema.Index planned) {
        // A declared bucket count may be absent until the server resolves it.
        return live.getIndexName().equals(planned.getIndexName())
                && live.getIndexType() == planned.getIndexType()
                && live.getColumnNames().equals(planned.getColumnNames())
                && live.getVisibility() == planned.getVisibility();
    }

    /** Create a {@link LookupNormalizer} for primary key lookup. */
    public static LookupNormalizer createPrimaryKeyLookupNormalizer(
            int[] primaryKeys, RowType schema) {
        List<String> primaryKeyNames = fieldNames(primaryKeys, schema);
        return createLookupNormalizer(
                primaryKeyNames, primaryKeyNames, primaryKeys, schema, LookupType.LOOKUP, null);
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
     */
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
                Collections.emptyList(),
                false);
    }

    /** Plans a primary key, routable prefix or secondary index lookup, in that order. */
    public static LookupNormalizer validateAndCreateLookupNormalizer(
            int[][] lookupKeyIndexes,
            int[] primaryKeys,
            int[] bucketKeys,
            int[] partitionKeys,
            RowType schema,
            @Nullable int[] projectedFields,
            List<Schema.Index> indexes,
            boolean allowAsyncIndex) {
        if (primaryKeys.length == 0) {
            throw new UnsupportedOperationException(
                    "Fluss lookup function only support lookup table with primary key.");
        }
        checkArgument(
                bucketKeys.length != 0 && ArrayUtils.isSubset(primaryKeys, bucketKeys),
                "Illegal bucket keys: %s, must be a part of primary keys: %s",
                Arrays.toString(bucketKeys),
                Arrays.toString(primaryKeys));
        checkArgument(
                partitionKeys.length == 0 || ArrayUtils.isSubset(primaryKeys, partitionKeys),
                "Illegal partition keys: %s, must be a part of primary keys: %s",
                Arrays.toString(partitionKeys),
                Arrays.toString(primaryKeys));

        int[] lookupKeysBeforeProjection = new int[lookupKeyIndexes.length];
        int[] lookupKeys = new int[lookupKeyIndexes.length];
        for (int i = 0; i < lookupKeys.length; i++) {
            checkArgument(lookupKeyIndexes[i].length == 1, "Do not support nested lookup keys");
            lookupKeys[i] = lookupKeyIndexes[i][0];
            lookupKeysBeforeProjection[i] =
                    projectedFields == null ? lookupKeys[i] : projectedFields[lookupKeys[i]];
        }
        List<String> lookupKeyNames = fieldNames(lookupKeysBeforeProjection, schema);
        List<String> primaryKeyNames = fieldNames(primaryKeys, schema);
        Set<String> keySet = new LinkedHashSet<>(lookupKeyNames);
        if (keySet.containsAll(primaryKeyNames)) {
            return createLookupNormalizer(
                    lookupKeyNames, primaryKeyNames, lookupKeys, schema, LookupType.LOOKUP, null);
        }

        int[] encodedPrimaryKeys = ArrayUtils.removeSet(primaryKeys, partitionKeys);
        boolean supportsPrefix = ArrayUtils.isPrefix(encodedPrimaryKeys, bucketKeys);
        boolean canRoutePrefix =
                ArrayUtils.isSubset(lookupKeysBeforeProjection, bucketKeys)
                        && ArrayUtils.isSubset(lookupKeysBeforeProjection, partitionKeys);
        // Without indexes, let the normalizer report the exact missing prefix key.
        if (supportsPrefix && (canRoutePrefix || indexes.isEmpty())) {
            // Extend the prefix so Fluss can filter consecutive primary key columns.
            int prefixLength = bucketKeys.length;
            while (prefixLength < encodedPrimaryKeys.length - 1
                    && keySet.contains(
                            schema.getFields().get(encodedPrimaryKeys[prefixLength]).getName())) {
                prefixLength++;
            }
            int[] prefixKeys = Arrays.copyOf(encodedPrimaryKeys, prefixLength);
            int[] expectedLookupKeys =
                    ArrayUtils.intersection(
                            primaryKeys, ArrayUtils.concat(prefixKeys, partitionKeys));
            return createLookupNormalizer(
                    lookupKeyNames,
                    fieldNames(expectedLookupKeys, schema),
                    lookupKeys,
                    schema,
                    LookupType.PREFIX_LOOKUP,
                    null);
        }
        if (indexes.isEmpty()) {
            throw new TableException(
                    "The Fluss lookup function supports lookup tables where the lookup keys include all primary keys, the primary keys are "
                            + primaryKeyNames
                            + ", but the lookup keys are "
                            + lookupKeyNames);
        }
        Schema.Index selected = selectIndex(indexes, keySet, schema, allowAsyncIndex);
        return createLookupNormalizer(
                lookupKeyNames, selected.getColumnNames(), lookupKeys, schema, null, selected);
    }

    private static Schema.Index selectIndex(
            List<Schema.Index> indexes,
            Set<String> keySet,
            RowType schema,
            boolean allowAsyncIndex) {
        Comparator<Schema.Index> order =
                Comparator.comparingInt((Schema.Index index) -> index.getColumnNames().size())
                        .reversed()
                        .thenComparing(index -> index.getVisibility() != IndexVisibility.SYNC)
                        .thenComparing((left, right) -> compareColumns(left, right, schema))
                        .thenComparing(Schema.Index::getIndexName);
        Schema.Index best = null;
        boolean asyncDisabled = false;
        for (Schema.Index candidate : indexes) {
            if (candidate.getIndexType() != IndexType.SECONDARY
                    || !keySet.containsAll(candidate.getColumnNames())) {
                continue;
            }
            if (!allowAsyncIndex && candidate.getVisibility() == IndexVisibility.ASYNC) {
                asyncDisabled = true;
                continue;
            }
            if (best == null || order.compare(candidate, best) < 0) {
                best = candidate;
            }
        }
        if (best == null) {
            throw new TableException(
                    "No eligible primary key, prefix or index for lookup keys "
                            + keySet
                            + (asyncDisabled
                                    ? ". ASYNC indexes require lookup.allow-async-index=true."
                                    : "."));
        }
        return best;
    }

    private static int compareColumns(Schema.Index left, Schema.Index right, RowType schema) {
        for (int i = 0; i < left.getColumnNames().size(); i++) {
            int diff =
                    Integer.compare(
                            schema.getFieldIndex(left.getColumnNames().get(i)),
                            schema.getFieldIndex(right.getColumnNames().get(i)));
            if (diff != 0) {
                return diff;
            }
        }
        return 0;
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
            @Nullable LookupType lookupType,
            @Nullable Schema.Index index) {
        if (originalLookupKeys.equals(expectedLookupKeys)) {
            int[] normalizedLookupKeys = fieldIndexes(expectedLookupKeys, schema);
            return new LookupNormalizer(lookupType, index, normalizedLookupKeys, null, null, null);
        }

        FieldGetter[] normalizedKeyGetters = new FieldGetter[expectedLookupKeys.size()];
        for (int i = 0; i < expectedLookupKeys.size(); i++) {
            String expectedKey = expectedLookupKeys.get(i);
            LogicalType fieldType = schema.getTypeAt(schema.getFieldIndex(expectedKey));
            int idxInLookupKey = findIndex(originalLookupKeys, expectedKey);
            normalizedKeyGetters[i] = RowData.createFieldGetter(fieldType, idxInLookupKey);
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
                index,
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
                "The Fluss lookup function supports lookup tables where the lookup keys include all primary keys or all bucket keys."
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
