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

package org.apache.fluss.server.kv.rowmerger;

import org.apache.fluss.config.TableConfig;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.server.kv.TargetColumns;
import org.apache.fluss.server.kv.rowmerger.aggregate.AggregateFieldsProcessor;
import org.apache.fluss.server.kv.rowmerger.aggregate.AggregationContext;
import org.apache.fluss.server.kv.rowmerger.aggregate.AggregationContextCache;
import org.apache.fluss.server.kv.rowmerger.aggregate.functions.FieldAggregator;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A row merger that aggregates rows with the same primary key using field-level aggregate
 * functions.
 *
 * <p>Each field can have its own aggregate function (e.g., sum, max, min, etc.). This allows for
 * flexible aggregation semantics at the field level.
 *
 * <p>This merger supports schema evolution by dynamically retrieving schemas based on schema IDs
 * when merging rows with different schema versions.
 *
 * <p>This class is thread-safe as it is guaranteed to be accessed by a single thread at a time
 * (protected by KvTablet's write lock).
 */
public class AggregateRowMerger implements RowMerger {

    // Cache configuration constants
    private static final int PARTIAL_MERGER_CACHE_MAX_SIZE = 4;
    private static final Duration PARTIAL_MERGER_CACHE_EXPIRE_DURATION = Duration.ofMinutes(5);

    private final SchemaGetter schemaGetter;
    private final DeleteBehavior deleteBehavior;
    private final AggregationContextCache contextCache;

    // Cache for PartialAggregateRowMerger instances to avoid repeated creation
    private final Cache<CacheKey, PartialAggregateRowMerger> partialMergerCache;

    // the current target schema id which is updated before merge() operation
    private short targetSchemaId = -1;
    private short validatedInputSchemaId = -1;

    // the all-fields bit set for the current target schema, computed on demand and reused
    private @Nullable BitSet allTargetFields;
    private int allTargetFieldsCount = -1;

    public AggregateRowMerger(
            TableConfig tableConfig, KvFormat kvFormat, SchemaGetter schemaGetter) {
        this.schemaGetter = schemaGetter;
        // Extract configuration from TableConfig to ensure single source of truth
        this.deleteBehavior = tableConfig.getDeleteBehavior().orElse(DeleteBehavior.IGNORE);
        this.contextCache = new AggregationContextCache(schemaGetter, kvFormat);
        // Initialize cache with same settings as PartialUpdaterCache and AggregationContextCache
        this.partialMergerCache =
                Caffeine.newBuilder()
                        .maximumSize(PARTIAL_MERGER_CACHE_MAX_SIZE)
                        .expireAfterAccess(PARTIAL_MERGER_CACHE_EXPIRE_DURATION)
                        .build();
    }

    @Override
    public BinaryValue merge(@Nullable BinaryValue oldValue, BinaryValue newValue) {
        boolean firstWrite = oldValue == null || oldValue.row == null;
        AggregationContext newContext = contextCache.getContext(newValue.schemaId);
        AggregationContext targetContext = contextCache.getContext(targetSchemaId);
        SequenceGroups sequenceGroups = targetContext.getSequenceGroups();
        // arbitrate once for every path below, so the early-return checks and the field processor
        // consume the same decisions instead of arbitrating the rows twice
        if (sequenceGroups != null) {
            sequenceGroups.arbitrate(firstWrite ? null : oldValue.row, newValue.row);
        }
        if (firstWrite && sequenceGroups == null) {
            return mergeFirstRow(newValue);
        }
        if (firstWrite && sequenceGroups.acceptsEveryArbitratedGroup()) {
            return mergeFirstRow(newValue);
        }

        // a fully rejected write is a no-op: return the stored row itself, so the processor sees
        // no change. Only under the target schema, since returning it keeps that schema.
        if (!firstWrite
                && sequenceGroups != null
                && oldValue.schemaId == targetSchemaId
                && sequenceGroups.rejectsEveryTargetField(allFields(targetContext), true)) {
            return oldValue;
        }

        // Get the old context only when a stored row exists
        AggregationContext oldContext =
                firstWrite ? null : contextCache.getContext(oldValue.schemaId);

        // Use target schema encoder to ensure merged row uses latest schema
        RowEncoder encoder = targetContext.getRowEncoder();
        encoder.startNewRow();

        // Aggregate using target schema context to ensure output uses server's latest schema
        AggregateFieldsProcessor.aggregateAllFieldsWithTargetSchema(
                firstWrite ? null : oldValue.row,
                newValue.row,
                oldContext,
                newContext,
                targetContext,
                sequenceGroups,
                encoder);
        BinaryRow mergedRow = encoder.finishRow();

        return new BinaryValue(targetSchemaId, mergedRow);
    }

    private BinaryValue mergeFirstRow(BinaryValue value) {
        AggregationContext context = contextCache.getContext(value.schemaId);
        return context.requiresAggOnFirstWrite() ? aggregateFirstRow(context, value, null) : value;
    }

    private static BinaryValue aggregateFirstRow(
            AggregationContext context, BinaryValue value, @Nullable BitSet targetPosBitSet) {
        RowEncoder encoder = context.getRowEncoder();
        encoder.startNewRow();
        AggregateFieldsProcessor.aggregateFirstRow(value.row, context, targetPosBitSet, encoder);
        return new BinaryValue(value.schemaId, encoder.finishRow());
    }

    /** Returns a cached bit set covering every field of the given context's schema. */
    private BitSet allFields(AggregationContext context) {
        int fieldCount = context.getFieldCount();
        if (allTargetFields == null || allTargetFieldsCount != fieldCount) {
            BitSet all = new BitSet();
            all.set(0, fieldCount);
            this.allTargetFields = all;
            this.allTargetFieldsCount = fieldCount;
        }
        return allTargetFields;
    }

    @Override
    public BinaryValue delete(BinaryValue oldValue) {
        // Remove the entire row (returns null to indicate deletion)
        return null;
    }

    @Override
    public BinaryValue retract(@Nullable BinaryValue oldValue, BinaryValue retractValue) {
        if (validatedInputSchemaId != retractValue.schemaId) {
            validateRetractFields(
                    contextCache.getContext(targetSchemaId),
                    contextCache.getContext(retractValue.schemaId),
                    null);
            validatedInputSchemaId = retractValue.schemaId;
        }
        return retractFields(contextCache, targetSchemaId, oldValue, retractValue, null);
    }

    private static BinaryValue retractFields(
            AggregationContextCache contextCache,
            short targetSchemaId,
            @Nullable BinaryValue oldValue,
            BinaryValue input,
            @Nullable BitSet targetColumnIds) {
        AggregationContext target = contextCache.getContext(targetSchemaId);
        AggregationContext inputContext = contextCache.getContext(input.schemaId);
        RowEncoder encoder = target.getRowEncoder();
        encoder.startNewRow();
        if (oldValue == null || oldValue.row == null) {
            AggregateFieldsProcessor.retractFirstRow(
                    input.row, inputContext, target, targetColumnIds, encoder);
            return new BinaryValue(targetSchemaId, encoder.finishRow());
        }
        boolean changed =
                AggregateFieldsProcessor.retractFieldsWithTargetSchema(
                        oldValue.row,
                        input.row,
                        contextCache.getContext(oldValue.schemaId),
                        inputContext,
                        target,
                        targetColumnIds,
                        encoder);
        return changed ? new BinaryValue(targetSchemaId, encoder.finishRow()) : oldValue;
    }

    @Override
    public DeleteBehavior deleteBehavior() {
        return deleteBehavior;
    }

    @Override
    public RowMerger configureTargetColumns(
            @Nullable int[] targetColumns, short latestSchemaId, Schema latestSchema) {
        if (targetColumns == null) {
            if (this.targetSchemaId != latestSchemaId) {
                validatedInputSchemaId = -1;
            }
            this.targetSchemaId = latestSchemaId;
            return this;
        }

        // Use cache to get or create PartialAggregateRowMerger
        // This avoids repeated object creation and BitSet construction
        CacheKey cacheKey = new CacheKey(latestSchemaId, targetColumns);
        return partialMergerCache.get(
                cacheKey,
                k -> {
                    TargetColumns.checkSequenceGroupsAreFullyTargeted(latestSchema, targetColumns);
                    // TODO: Currently, this conversion is broken when DROP COLUMN is supported,
                    //  because `targetColumns` still references column indexes from an outdated
                    //  schema, which no longer align with the current (latest) schema.
                    //  In #2239, we plan to refactor `targetColumns` to use column IDs instead of
                    //  indexes. Once that change is in place, this conversion logic can be safely
                    //  removed.
                    List<Schema.Column> columns = latestSchema.getColumns();
                    Set<Integer> targetColumnIds = new HashSet<>();
                    for (int colIdx : targetColumns) {
                        targetColumnIds.add(columns.get(colIdx).getColumnId());
                    }

                    // Build BitSet for fast target column lookup
                    BitSet targetColumnIdBitSet = new BitSet();
                    for (Integer columnId : targetColumnIds) {
                        targetColumnIdBitSet.set(columnId);
                    }

                    // Create the PartialAggregateRowMerger instance
                    return new PartialAggregateRowMerger(
                            targetColumnIdBitSet,
                            deleteBehavior,
                            schemaGetter,
                            contextCache,
                            latestSchema,
                            latestSchemaId);
                });
    }

    private static void validateRetractFields(
            AggregationContext context,
            AggregationContext inputContext,
            @Nullable BitSet targetColumnIds) {
        FieldAggregator[] aggregators = context.getAggregators();
        List<Schema.Column> columns = context.getSchema().getColumns();
        BitSet primaryKeyColumns = context.getPrimaryKeyColsBitSet();
        for (int i = 0; i < aggregators.length; i++) {
            Schema.Column column = columns.get(i);
            FieldAggregator aggregator = aggregators[i];
            if (primaryKeyColumns.get(i)
                    || (targetColumnIds != null && !targetColumnIds.get(column.getColumnId()))) {
                continue;
            }
            Integer inputIndex = inputContext.getFieldIndex(column.getColumnId());
            if (inputIndex == null) {
                continue;
            }
            aggregator.validateRetract(
                    column.getName(),
                    inputContext.getSchema().getColumns().get(inputIndex).getDataType());
        }
    }

    /**
     * Cache key for PartialAggregateRowMerger instances.
     *
     * <p>Efficiently encodes schema ID and target column indices for cache lookup. Uses array
     * content-based equality and hashCode for correct cache behavior.
     */
    private static class CacheKey {
        private final short schemaId;
        private final int[] targetColumns;
        private final int hashCode;

        CacheKey(short schemaId, int[] targetColumns) {
            this.schemaId = schemaId;
            this.targetColumns = targetColumns;
            // Pre-compute hash code for efficiency
            this.hashCode = computeHashCode();
        }

        private int computeHashCode() {
            int result = schemaId;
            result = 31 * result + Arrays.hashCode(targetColumns);
            return result;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            CacheKey cacheKey = (CacheKey) o;
            return schemaId == cacheKey.schemaId
                    && Arrays.equals(targetColumns, cacheKey.targetColumns);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }

    /**
     * A merger that partially aggregates specified columns with the new row while keeping other
     * columns unchanged.
     *
     * <p>This merger is used when only a subset of columns need to be aggregated during merge
     * operations, allowing for partial updates while preserving other column values.
     *
     * <p>This merger supports schema evolution by using column IDs to identify target columns,
     * rather than relying on field positions.
     *
     * <p>Performance optimization: Uses BitSet for O(1) target column lookup and fast path for same
     * schema scenarios.
     *
     * <p>This class is thread-safe as it is guaranteed to be accessed by a single thread at a time
     * (protected by KvTablet's write lock).
     */
    private static class PartialAggregateRowMerger implements RowMerger {
        // Cache size and expiration configuration
        private static final int TARGET_POS_BITSET_CACHE_MAX_SIZE = 4;
        private static final Duration TARGET_POS_BITSET_CACHE_EXPIRE_DURATION =
                Duration.ofMinutes(5);

        // BitSet for fast O(1) lookup of target columns by columnId
        private final BitSet targetColumnIdBitSet;

        private final DeleteBehavior deleteBehavior;

        // Schema evolution support
        private final SchemaGetter schemaGetter;
        private final AggregationContextCache contextCache;
        // The schema ID this PartialAggregateRowMerger was created for
        private final short targetSchemaId;

        private final BitSet targetPosBitSet;

        private final boolean targetRequiresAggOnFirstWrite;
        private short validatedInputSchemaId = -1;

        // Cache target positions for other schemas used by first writes and delete operations
        private final Cache<Short, BitSet> targetPosBitSetCache;

        // The groups restricted to the target fields, null when the schema declares none
        private final @Nullable SequenceGroups sequenceGroups;

        // the target fields as row field indexes, matching the schema this merger was built for
        private final BitSet targetFieldPositions;

        // whether every field of the schema is arbitrated, so the first write may return directly
        private final boolean arbitratesEveryField;

        PartialAggregateRowMerger(
                BitSet targetColumnIdBitSet,
                DeleteBehavior deleteBehavior,
                SchemaGetter schemaGetter,
                AggregationContextCache contextCache,
                Schema schema,
                short schemaId) {
            this.targetColumnIdBitSet = targetColumnIdBitSet;
            this.deleteBehavior = deleteBehavior;
            this.schemaGetter = schemaGetter;
            this.contextCache = contextCache;
            this.targetSchemaId = schemaId;

            // Perform sanity check using the provided schema
            AggregationContext context = contextCache.getOrCreateContext(schemaId, schema);
            context.sanityCheckTargetColumns(targetColumnIdBitSet);
            this.targetPosBitSet = computeTargetPosBitSet(schema);
            this.targetRequiresAggOnFirstWrite = requiresAggOnFirstWrite(context, targetPosBitSet);

            // a group the write doesn't cover must not arbitrate, since its sequence is never
            // stored
            this.targetFieldPositions = targetPositions(schema, targetColumnIdBitSet);
            SequenceGroups declared = context.getSequenceGroups();
            this.sequenceGroups =
                    declared == null ? null : declared.restrictTo(targetFieldPositions);
            // a partial write leaves fields unarbitrated, so an incoming row must never be
            // accepted as a whole, however its covered groups decide
            this.arbitratesEveryField =
                    this.sequenceGroups == null
                            || this.targetFieldPositions.length()
                                    == schema.getRowType().getFieldCount();

            // Initialize cache for target position BitSets
            this.targetPosBitSetCache =
                    Caffeine.newBuilder()
                            .maximumSize(TARGET_POS_BITSET_CACHE_MAX_SIZE)
                            .expireAfterAccess(TARGET_POS_BITSET_CACHE_EXPIRE_DURATION)
                            .build();
        }

        /** Maps the target column ids onto the row field indexes of the given schema. */
        private static BitSet targetPositions(Schema schema, BitSet targetColumnIdBitSet) {
            BitSet positions = new BitSet();
            List<Schema.Column> columns = schema.getColumns();
            for (int pos = 0; pos < columns.size(); pos++) {
                if (targetColumnIdBitSet.get(columns.get(pos).getColumnId())) {
                    positions.set(pos);
                }
            }
            return positions;
        }

        @Override
        public BinaryValue merge(@Nullable BinaryValue oldValue, BinaryValue newValue) {
            boolean firstWrite = oldValue == null || oldValue.row == null;
            // arbitrate once for every path below, so the early-return checks and the field
            // processor consume the same decisions instead of arbitrating the rows twice
            if (sequenceGroups != null) {
                sequenceGroups.arbitrate(firstWrite ? null : oldValue.row, newValue.row);
            }
            if (firstWrite
                    && (sequenceGroups == null
                            || (arbitratesEveryField
                                    && sequenceGroups.acceptsEveryArbitratedGroup()))) {
                return mergeFirstRow(newValue);
            }

            // the same no-op shortcut as the full aggregation path, over this write's target
            // fields; the groups here are already restricted to those fields
            if (!firstWrite
                    && sequenceGroups != null
                    && oldValue.schemaId == targetSchemaId
                    && sequenceGroups.rejectsEveryTargetField(targetFieldPositions, true)) {
                return oldValue;
            }

            // Get contexts for schema evolution support
            AggregationContext oldContext =
                    firstWrite ? null : contextCache.getContext(oldValue.schemaId);
            AggregationContext newContext = contextCache.getContext(newValue.schemaId);
            AggregationContext targetContext = contextCache.getContext(targetSchemaId);

            // Use target schema encoder to ensure merged row uses latest schema
            RowEncoder encoder = targetContext.getRowEncoder();
            encoder.startNewRow();

            // Aggregate using target schema to ensure output uses server's latest schema
            AggregateFieldsProcessor.aggregateTargetFieldsWithTargetSchema(
                    firstWrite ? null : oldValue.row,
                    newValue.row,
                    oldContext,
                    newContext,
                    targetContext,
                    targetColumnIdBitSet,
                    sequenceGroups,
                    encoder);
            BinaryRow mergedRow = encoder.finishRow();

            return new BinaryValue(targetSchemaId, mergedRow);
        }

        @Override
        public BinaryValue retract(@Nullable BinaryValue oldValue, BinaryValue retractValue) {
            if (validatedInputSchemaId != retractValue.schemaId) {
                validateRetractFields(
                        contextCache.getContext(targetSchemaId),
                        contextCache.getContext(retractValue.schemaId),
                        targetColumnIdBitSet);
                validatedInputSchemaId = retractValue.schemaId;
            }
            return retractFields(
                    contextCache, targetSchemaId, oldValue, retractValue, targetColumnIdBitSet);
        }

        @Override
        public BinaryValue delete(BinaryValue oldValue) {
            // Fast path: if oldValue uses the same schema as target, use simple logic
            if (oldValue.schemaId == targetSchemaId) {
                BitSet targetPosBitSet = getOrComputeTargetPosBitSet(targetSchemaId);

                // Check if all non-target columns are null
                if (!AggregateFieldsProcessor.hasNonTargetNonNullField(
                        oldValue.row, targetPosBitSet)) {
                    return null;
                }

                // Partial delete: set target columns (except primary key) to null
                AggregationContext context = contextCache.getContext(targetSchemaId);
                BitSet pkPosBitSet = context.getPrimaryKeyColsBitSet();

                RowEncoder encoder = context.getRowEncoder();
                encoder.startNewRow();
                AggregateFieldsProcessor.encodePartialDeleteWithSameSchema(
                        oldValue.row, context, targetPosBitSet, pkPosBitSet, encoder);
                BinaryRow deletedRow = encoder.finishRow();
                return new BinaryValue(targetSchemaId, deletedRow);
            }

            // Schema evolution path: oldValue uses different schema
            // Check non-target columns using old schema
            BitSet oldTargetPosBitSet = getOrComputeTargetPosBitSet(oldValue.schemaId);
            if (!AggregateFieldsProcessor.hasNonTargetNonNullField(
                    oldValue.row, oldTargetPosBitSet)) {
                return null;
            }

            // Get contexts for both schemas
            AggregationContext oldContext = contextCache.getContext(oldValue.schemaId);
            AggregationContext targetContext = contextCache.getContext(targetSchemaId);
            BitSet targetPkPosBitSet = targetContext.getPrimaryKeyColsBitSet();

            RowEncoder encoder = targetContext.getRowEncoder();
            encoder.startNewRow();
            AggregateFieldsProcessor.encodePartialDeleteWithDifferentSchema(
                    oldValue.row,
                    oldContext,
                    targetContext,
                    targetColumnIdBitSet,
                    targetPkPosBitSet,
                    encoder);
            BinaryRow deletedRow = encoder.finishRow();
            return new BinaryValue(targetSchemaId, deletedRow);
        }

        @Override
        public DeleteBehavior deleteBehavior() {
            return deleteBehavior;
        }

        @Override
        public RowMerger configureTargetColumns(
                @Nullable int[] targetColumns, short latestSchemaId, Schema latestSchema) {
            throw new IllegalStateException(
                    "PartialAggregateRowMerger does not support reconfigure target merge columns.");
        }

        /**
         * Get or compute target position BitSet for a given schema ID.
         *
         * <p>This method uses a cache to avoid repeated computation of target position BitSets for
         * different schemas during first writes and delete operations.
         *
         * @param schemaId the schema ID
         * @return BitSet marking target column positions
         */
        private BitSet getOrComputeTargetPosBitSet(short schemaId) {
            if (schemaId == targetSchemaId) {
                return targetPosBitSet;
            }
            return targetPosBitSetCache.get(
                    schemaId,
                    sid -> {
                        Schema schema = schemaGetter.getSchema(sid);
                        if (schema == null) {
                            throw new IllegalStateException(
                                    String.format("Schema with ID %d not found", sid));
                        }
                        return computeTargetPosBitSet(schema);
                    });
        }

        private BinaryValue mergeFirstRow(BinaryValue value) {
            AggregationContext context = contextCache.getContext(value.schemaId);
            BitSet positions = getOrComputeTargetPosBitSet(value.schemaId);
            boolean requiresAggregation =
                    value.schemaId == targetSchemaId
                            ? targetRequiresAggOnFirstWrite
                            : requiresAggOnFirstWrite(context, positions);
            if (!requiresAggregation
                    && !AggregateFieldsProcessor.hasNonTargetNonNullField(value.row, positions)) {
                return value;
            }
            return aggregateFirstRow(context, value, positions);
        }

        private BitSet computeTargetPosBitSet(Schema schema) {
            BitSet positions = new BitSet();
            for (int pos = 0; pos < schema.getColumns().size(); pos++) {
                if (targetColumnIdBitSet.get(schema.getColumns().get(pos).getColumnId())) {
                    positions.set(pos);
                }
            }
            return positions;
        }

        private static boolean requiresAggOnFirstWrite(
                AggregationContext context, BitSet positions) {
            if (!context.requiresAggOnFirstWrite()) {
                return false;
            }
            for (int pos = positions.nextSetBit(0); pos >= 0; pos = positions.nextSetBit(pos + 1)) {
                if (context.getAggregators()[pos].requiresAggOnFirstWrite()) {
                    return true;
                }
            }
            return false;
        }
    }
}
