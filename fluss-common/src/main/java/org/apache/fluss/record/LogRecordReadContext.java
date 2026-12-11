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

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.InternalRow.FieldGetter;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.AllocationManager;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.SchemaUtil;
import org.apache.fluss.utils.UnshadedArrowReadUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A simple implementation for {@link LogRecordBatch.ReadContext}. */
@ThreadSafe
public class LogRecordReadContext
        implements LogRecordBatch.ReadContext, ArrowRecordBatchContext, AutoCloseable {

    /**
     * Schema resolution strategy for reading records.
     *
     * <p>Replaces an earlier {@code boolean readAsTargetSchema} flag that was adjacent to {@code
     * boolean readFromRemote} in the factory signature and prone to accidental swaps at call sites.
     */
    public enum SchemaResolution {
        /**
         * Records are projected to the table's current target schema. Columns added via later
         * schema evolutions are hidden; columns removed from the target are dropped.
         */
        TARGET,
        /**
         * Records are returned with their original write-time schema. Callers observe schema
         * evolution: fields added in a newer schema version become visible once written with that
         * schema.
         */
        DYNAMIC
    }

    private final long tableId;
    private final LogFormat logFormat;
    /**
     * When present, provides fixed schema identity, data row type, and pre-built field getters.
     * When {@code null}, the reader dynamically adapts to each batch's schema so that columns added
     * via schema evolution are visible.
     */
    @Nullable private final ReadTarget target;

    @Nullable private final BufferAllocator bufferAllocator;
    // the unshaded Arrow memory buffer allocator, declared as AutoCloseable to avoid
    // importing unshaded Arrow classes in this module (they are provided-scope)
    @Nullable private volatile AutoCloseable unshadedBufferAllocator;
    private final boolean projectionPushDowned;
    private final boolean deduplicating;
    private final SchemaGetter schemaGetter;
    private final ConcurrentHashMap<Integer, ArrowReadPlan> arrowReadPlans =
            new ConcurrentHashMap<>();
    private final Object unshadedArrowResourceLock = new Object();
    private final ConcurrentHashMap<Integer, FieldGetter[]> fieldGetterCache =
            new ConcurrentHashMap<>();

    // -------------------------------------------------------------------------
    //  Main factory methods
    // -------------------------------------------------------------------------

    /**
     * Creates a {@link LogRecordReadContext} with a custom {@link AllocationManager.Factory}.
     *
     * <p>When {@code schemaResolution} is {@link SchemaResolution#DYNAMIC} and {@code projection}
     * is {@code null}, no fixed {@link ReadTarget} is created. In that mode the reader dynamically
     * builds field getters per batch schema, so columns added via schema evolution become visible.
     *
     * @param tableInfo the table info of the table to read
     * @param readFromRemote whether the data is read from remote storage
     * @param schemaResolution how to resolve the output schema: see {@link SchemaResolution}
     * @param projection the projection to apply, or null for all fields
     * @param schemaGetter the schema getter to resolve schema by id
     * @param allocationManagerFactory the factory for creating Arrow memory allocations
     */
    public static LogRecordReadContext createReadContext(
            TableInfo tableInfo,
            boolean readFromRemote,
            SchemaResolution schemaResolution,
            @Nullable Projection projection,
            SchemaGetter schemaGetter,
            AllocationManager.Factory allocationManagerFactory) {
        checkNotNull(schemaResolution, "schemaResolution");
        boolean readAsTargetSchema = schemaResolution == SchemaResolution.TARGET;
        RowType rowType = tableInfo.getRowType();
        LogFormat logFormat = tableInfo.getTableConfig().getLogFormat();
        // only for arrow log format, the projection can be push downed to the server side
        boolean projectionPushDowned =
                logFormat == LogFormat.ARROW && !readFromRemote && projection != null;

        // Compute ReadTarget when there is a fixed output configuration.
        // When schemaResolution is DYNAMIC and no projection is set, target is null and
        // the reader dynamically adapts to each batch's schema.
        ReadTarget target = null;
        if (readAsTargetSchema || projection != null) {
            int schemaId = tableInfo.getSchemaId();
            if (projection == null) {
                // set a default dummy projection to simplify code
                projection = Projection.of(IntStream.range(0, rowType.getFieldCount()).toArray());
            }
            RowType dataRowType;
            int[] selectedFields;
            if (projectionPushDowned) {
                dataRowType = projection.projectInOrder(rowType);
                selectedFields = projection.getReorderingIndexes();
            } else {
                dataRowType = rowType;
                selectedFields = projection.getProjection();
            }
            target =
                    new ReadTarget(
                            schemaId,
                            dataRowType,
                            selectedFields,
                            logFormat,
                            projectionPushDowned ? projection.getProjectionInOrder() : null);
        }

        if (logFormat == LogFormat.ARROW) {
            return createArrowReadContext(
                    tableInfo.getTableId(),
                    target,
                    projectionPushDowned,
                    schemaGetter,
                    allocationManagerFactory,
                    tableInfo.hasDedupKeys());
        } else if (logFormat == LogFormat.INDEXED) {
            return createIndexedReadContext(tableInfo.getTableId(), target, schemaGetter);
        } else if (logFormat == LogFormat.COMPACTED) {
            return createCompactedRowReadContext(tableInfo.getTableId(), target, schemaGetter);
        } else {
            throw new IllegalArgumentException("Unsupported log format: " + logFormat);
        }
    }

    // -------------------------------------------------------------------------
    //  Internal factory methods
    // -------------------------------------------------------------------------

    /** Creates a local Arrow reader that owns the supplied allocator. */
    @Internal
    public static LogRecordReadContext createArrowReadContext(
            TableInfo tableInfo,
            @Nullable Projection projection,
            SchemaGetter schemaGetter,
            BufferAllocator bufferAllocator) {
        RowType rowType = tableInfo.getRowType();
        int[] fields =
                projection == null
                        ? IntStream.range(0, rowType.getFieldCount()).toArray()
                        : projection.getProjection();
        return new LogRecordReadContext(
                tableInfo.getTableId(),
                LogFormat.ARROW,
                new ReadTarget(tableInfo.getSchemaId(), rowType, fields, LogFormat.ARROW),
                bufferAllocator,
                false,
                schemaGetter,
                tableInfo.hasDedupKeys());
    }

    private static LogRecordReadContext createArrowReadContext(
            long tableId,
            @Nullable ReadTarget target,
            boolean projectionPushDowned,
            SchemaGetter schemaGetter,
            @Nullable AllocationManager.Factory allocationManagerFactory,
            boolean deduplicating) {
        // TODO: use a more reasonable memory limit
        // When allocationManagerFactory is null, the RootAllocator falls back to Arrow's default
        // Netty-based allocator, so the context owns nothing beyond the allocator it closes.
        BufferAllocator allocator =
                BufferAllocatorUtil.createBufferAllocator(allocationManagerFactory);
        return new LogRecordReadContext(
                tableId,
                LogFormat.ARROW,
                target,
                allocator,
                projectionPushDowned,
                schemaGetter,
                deduplicating);
    }

    private static LogRecordReadContext createIndexedReadContext(
            long tableId, @Nullable ReadTarget target, SchemaGetter schemaGetter) {
        return new LogRecordReadContext(
                tableId, LogFormat.INDEXED, target, null, false, schemaGetter, false);
    }

    private static LogRecordReadContext createCompactedRowReadContext(
            long tableId, @Nullable ReadTarget target, @Nullable SchemaGetter schemaGetter) {
        return new LogRecordReadContext(
                tableId, LogFormat.COMPACTED, target, null, false, schemaGetter, false);
    }

    // -------------------------------------------------------------------------
    //  @VisibleForTesting and convenience factory methods
    // -------------------------------------------------------------------------

    /**
     * Creates a LogRecordReadContext for ARROW log format, that underlying Arrow resources are not
     * reused. The context uses Arrow's default Netty-based allocator, so no external allocation
     * factory needs to be tracked or closed by the caller.
     *
     * @param rowType the schema of the table
     * @param schemaId the schemaId of the table
     * @param schemaGetter the schema getter of to get schema by schemaId
     */
    @VisibleForTesting
    public static LogRecordReadContext createArrowReadContext(
            RowType rowType, int schemaId, SchemaGetter schemaGetter) {
        int[] selectedFields = IntStream.range(0, rowType.getFieldCount()).toArray();
        ReadTarget target = new ReadTarget(schemaId, rowType, selectedFields, LogFormat.ARROW);
        return createArrowReadContext(-1L, target, false, schemaGetter, null, false);
    }

    @VisibleForTesting
    public static LogRecordReadContext createArrowReadContext(
            RowType rowType,
            int schemaId,
            SchemaGetter schemaGetter,
            boolean projectionPushDowned) {
        int[] selectedFields = IntStream.range(0, rowType.getFieldCount()).toArray();
        int[] sourceFields =
                projectionPushDowned
                        ? rowType.getFieldNames().stream()
                                .mapToInt(
                                        schemaGetter.getSchema(schemaId).getRowType()
                                                ::getFieldIndex)
                                .toArray()
                        : null;
        ReadTarget target =
                new ReadTarget(schemaId, rowType, selectedFields, LogFormat.ARROW, sourceFields);
        return createArrowReadContext(-1L, target, projectionPushDowned, schemaGetter, null, false);
    }

    /**
     * Creates a LogRecordReadContext for INDEXED log format.
     *
     * @param rowType the schema of the table
     * @param schemaId the schemaId of the table
     * @param schemaGetter the schema getter of to get schema by schemaId
     */
    @VisibleForTesting
    public static LogRecordReadContext createIndexedReadContext(
            RowType rowType, int schemaId, SchemaGetter schemaGetter) {
        int[] selectedFields = IntStream.range(0, rowType.getFieldCount()).toArray();
        ReadTarget target = new ReadTarget(schemaId, rowType, selectedFields, LogFormat.INDEXED);
        return createIndexedReadContext(-1L, target, schemaGetter);
    }

    /** Creates a LogRecordReadContext for COMPACTED log format. */
    public static LogRecordReadContext createCompactedRowReadContext(
            RowType rowType, int schemaId, SchemaGetter schemaGetter) {
        int[] selectedFields = IntStream.range(0, rowType.getFieldCount()).toArray();
        ReadTarget target = new ReadTarget(schemaId, rowType, selectedFields, LogFormat.COMPACTED);
        return createCompactedRowReadContext(-1L, target, schemaGetter);
    }

    // -------------------------------------------------------------------------
    //  Constructor
    // -------------------------------------------------------------------------

    private LogRecordReadContext(
            long tableId,
            LogFormat logFormat,
            @Nullable ReadTarget target,
            @Nullable BufferAllocator bufferAllocator,
            boolean projectionPushDowned,
            SchemaGetter schemaGetter,
            boolean deduplicating) {
        this.tableId = tableId;
        this.logFormat = logFormat;
        this.target = target;
        this.bufferAllocator = bufferAllocator;
        this.projectionPushDowned = projectionPushDowned;
        this.schemaGetter = schemaGetter;
        this.deduplicating = deduplicating;
    }

    // -------------------------------------------------------------------------
    //  ReadContext interface methods
    // -------------------------------------------------------------------------

    @Override
    public LogFormat getLogFormat() {
        return logFormat;
    }

    @Override
    public RowType getRowType(int schemaId) {
        if (target != null && target.schemaId == schemaId) {
            return target.dataRowType;
        }
        RowType historicalType = schemaGetter.getSchema(schemaId).getRowType();
        if (isProjectionPushDowned()) {
            int[] existingFields =
                    Arrays.stream(target.sourceFields)
                            .filter(p -> p < historicalType.getFieldCount())
                            .toArray();
            return historicalType.project(existingFields);
        }
        return historicalType;
    }

    /**
     * Get the selected field getters for the read data. When no fixed {@link ReadTarget} is
     * configured, getters are built dynamically from the batch's actual schema so that columns
     * added via schema evolution are visible.
     */
    public FieldGetter[] getSelectedFieldGetters(int schemaId) {
        if (target != null) {
            return target.fieldGetters;
        }
        // Dynamic: build all-field getters from the batch's actual schema.
        return fieldGetterCache.computeIfAbsent(
                schemaId,
                id -> {
                    RowType batchRowType = schemaGetter.getSchema(id).getRowType();
                    int[] allFields = IntStream.range(0, batchRowType.getFieldCount()).toArray();
                    return buildProjectedFieldGetters(batchRowType, allFields, logFormat);
                });
    }

    /** Whether the projection is push downed to the server side and the returned data is pruned. */
    public boolean isProjectionPushDowned() {
        return projectionPushDowned;
    }

    /** Returns whether this context reads a deduplicating log table. */
    @Internal
    public boolean isDeduplicating() {
        return deduplicating;
    }

    /** Get the schema getter. */
    public SchemaGetter getSchemaGetter() {
        return schemaGetter;
    }

    /** Looks up the batch schemas before decoding so the scanner can report lookup failures. */
    public void resolveBatchSchema(int schemaId) {
        if (target == null || target.schemaId != schemaId) {
            checkNotNull(schemaGetter.getSchema(schemaId), "Missing schema %s.", schemaId);
            if (target != null && !projectionPushDowned) {
                checkNotNull(
                        schemaGetter.getSchema(target.schemaId),
                        "Missing schema %s.",
                        target.schemaId);
            }
        }
    }

    /**
     * Returns the column index mapping for schema evolution, or {@code null} if the batch schema
     * matches the current schema and no remapping is needed.
     *
     * <p>Each entry maps an output column to its position in the batch's schema. A value of {@code
     * -1} means the column does not exist in the batch's schema and should be filled with nulls.
     */
    @Nullable
    private int[] getSchemaEvolutionMapping(int schemaId) {
        if (target == null || schemaId == target.schemaId) {
            return null;
        }
        if (isProjectionPushDowned()) {
            int fieldCount = schemaGetter.getSchema(schemaId).getRowType().getFieldCount();
            int[] mapping = new int[target.sourceFields.length];
            int inputIndex = 0;
            for (int i = 0; i < mapping.length; i++) {
                mapping[i] = target.sourceFields[i] < fieldCount ? inputIndex++ : -1;
            }
            return mapping;
        }
        return SchemaUtil.getIndexMapping(
                schemaGetter.getSchema(schemaId), schemaGetter.getSchema(target.schemaId));
    }

    @Override
    public ArrowReadPlan getArrowReadPlan(int schemaId) {
        if (logFormat != LogFormat.ARROW) {
            throw new IllegalArgumentException("Only Arrow log format provides Arrow read plan.");
        }
        return arrowReadPlans.computeIfAbsent(schemaId, this::createArrowReadPlan);
    }

    private ArrowReadPlan createArrowReadPlan(int schemaId) {
        RowType rowType = getRowType(schemaId);
        int[] selectedFields =
                target == null
                        ? IntStream.range(0, rowType.getFieldCount()).toArray()
                        : target.selectedFields;
        return new ArrowReadPlan(
                rowType, getSchemaEvolutionMapping(schemaId), selectedFields, bufferAllocator);
    }

    /** Gets the buffer allocator of the {@link LogFormat#ARROW} read plans. */
    public BufferAllocator getBufferAllocator() {
        if (logFormat != LogFormat.ARROW) {
            throw new IllegalArgumentException("Only Arrow log format provides buffer allocator.");
        }
        checkNotNull(bufferAllocator, "The buffer allocator is not available.");
        return bufferAllocator;
    }

    @Override
    public UnshadedArrowBatchAccess createUnshadedArrowBatchAccess(int schemaId) {
        if (logFormat != LogFormat.ARROW) {
            throw new IllegalArgumentException(
                    "Only Arrow log format provides unshaded Arrow resources.");
        }
        return new UnshadedArrowBatchAccessImpl(schemaId);
    }

    @Nullable
    @Override
    public ProjectedRow getOutputProjectedRow(int schemaId) {
        checkArgument(
                logFormat == LogFormat.INDEXED || logFormat == LogFormat.COMPACTED,
                "Only indexed and compacted log formats provide output projected rows.");
        int[] mapping = getSchemaEvolutionMapping(schemaId);
        return mapping == null ? null : ProjectedRow.from(mapping);
    }

    public void close() {
        arrowReadPlans.values().forEach(ArrowReadPlan::close);
        arrowReadPlans.clear();
        if (bufferAllocator != null) {
            bufferAllocator.close();
        }

        synchronized (unshadedArrowResourceLock) {
            if (unshadedBufferAllocator != null) {
                try {
                    unshadedBufferAllocator.close();
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to close Arrow buffer allocator. "
                                    + "Arrow batches returned by pollRecordBatch() must be closed "
                                    + "before closing the scanner.",
                            e);
                }
                unshadedBufferAllocator = null;
            }
        }
    }

    private AutoCloseable getOrCreateUnshadedBufferAllocator() {
        AutoCloseable allocator = unshadedBufferAllocator;
        if (allocator != null) {
            return allocator;
        }

        synchronized (unshadedArrowResourceLock) {
            if (unshadedBufferAllocator == null) {
                unshadedBufferAllocator = new org.apache.arrow.memory.RootAllocator(Long.MAX_VALUE);
            }
            return unshadedBufferAllocator;
        }
    }

    private final class UnshadedArrowBatchAccessImpl implements UnshadedArrowBatchAccess {
        private final org.apache.arrow.memory.BufferAllocator allocator;
        private final RowType rowType;
        private org.apache.arrow.vector.VectorSchemaRoot readRoot;
        private org.apache.arrow.vector.VectorSchemaRoot outputRoot;

        private UnshadedArrowBatchAccessImpl(int schemaId) {
            this.rowType = getRowType(schemaId);
            this.allocator =
                    (org.apache.arrow.memory.BufferAllocator) getOrCreateUnshadedBufferAllocator();
            this.readRoot =
                    org.apache.arrow.vector.VectorSchemaRoot.create(
                            org.apache.fluss.utils.UnshadedArrowReadUtils.toArrowSchema(rowType),
                            allocator);
            this.outputRoot = readRoot;
        }

        @Override
        public void loadArrowBatch(MemorySegment segment, int arrowOffset, int arrowLength) {
            readRoot =
                    UnshadedArrowReadUtils.loadArrowBatch(
                            segment, arrowOffset, arrowLength, readRoot, allocator, rowType);
            outputRoot = readRoot;
        }

        @Override
        public ArrowBatchData createArrowBatchData(
                long baseLogOffset, long timestamp, int schemaId) {
            if (target != null) {
                int[] schemaMapping = getSchemaEvolutionMapping(schemaId);
                int[] outputMapping =
                        Arrays.stream(target.selectedFields)
                                .map(i -> schemaMapping == null ? i : schemaMapping[i])
                                .toArray();
                boolean identity = outputMapping.length == readRoot.getFieldVectors().size();
                for (int i = 0; identity && i < outputMapping.length; i++) {
                    identity = outputMapping[i] == i;
                }
                if (!identity) {
                    outputRoot =
                            UnshadedArrowReadUtils.projectVectorSchemaRoot(
                                    readRoot,
                                    target.dataRowType.project(target.selectedFields),
                                    outputMapping,
                                    allocator);
                    readRoot.close();
                    readRoot = null;
                }
            }
            ArrowBatchData arrowBatchData =
                    new ArrowBatchData(outputRoot, baseLogOffset, timestamp, schemaId);
            outputRoot = null;
            readRoot = null;
            return arrowBatchData;
        }

        @Override
        public void close() {
            IOUtils.closeQuietly(outputRoot);
            if (outputRoot != readRoot) {
                IOUtils.closeQuietly(readRoot);
            }
        }
    }

    // -------------------------------------------------------------------------
    //  Private helpers
    // -------------------------------------------------------------------------
    static FieldGetter[] buildProjectedFieldGetters(
            RowType rowType, int[] selectedFields, LogFormat logFormat) {
        // ARROW already copies strings during deserialization;
        // other formats reference pooled network buffers and need explicit copying.
        boolean copyStrings = logFormat != LogFormat.ARROW;
        List<DataType> dataTypeList = rowType.getChildren();
        FieldGetter[] fieldGetters = new FieldGetter[selectedFields.length];
        for (int i = 0; i < fieldGetters.length; i++) {
            fieldGetters[i] =
                    InternalRow.createDeepFieldGetter(
                            dataTypeList.get(selectedFields[i]), selectedFields[i], copyStrings);
        }
        return fieldGetters;
    }

    // -------------------------------------------------------------------------
    //  ReadTarget
    // -------------------------------------------------------------------------

    /**
     * Encapsulates the target output configuration for reading log records. Contains the target
     * schema identity, data row type, selected field indices, and pre-built field getters.
     *
     * <p>When a {@code ReadTarget} is provided, field getters are fixed and schema evolution may be
     * enabled. When absent ({@code null}), the reader dynamically adapts to each batch's schema so
     * that columns added via schema evolution are visible.
     */
    static class ReadTarget {
        /** The schema id this configuration was built for. */
        final int schemaId;

        /** The row type of the data (may be server-projected for ARROW format). */
        final RowType dataRowType;

        /** The field indices to select from the data row type. */
        final int[] selectedFields;

        /** Sorted positions in the full target schema for server-side projection, or null. */
        @Nullable final int[] sourceFields;

        /** Pre-built field getters corresponding to {@link #selectedFields}. */
        final FieldGetter[] fieldGetters;

        ReadTarget(int schemaId, RowType dataRowType, int[] selectedFields, LogFormat logFormat) {
            this(schemaId, dataRowType, selectedFields, logFormat, null);
        }

        ReadTarget(
                int schemaId,
                RowType dataRowType,
                int[] selectedFields,
                LogFormat logFormat,
                @Nullable int[] sourceFields) {
            this.sourceFields = sourceFields;
            this.schemaId = schemaId;
            this.dataRowType = dataRowType;
            this.selectedFields = selectedFields;
            this.fieldGetters = buildProjectedFieldGetters(dataRowType, selectedFields, logFormat);
        }
    }
}
