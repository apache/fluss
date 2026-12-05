/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.compression.ArrowCompressionFactory;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.row.arrow.ArrowVariantShredding;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.TypeLayout;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Field;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.VariantType;
import org.apache.fluss.utils.ArrowUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

/**
 * Reads Arrow record batches of one source schema. The loaded vectors, the buffers selected before
 * decompression and the output row mapping are all derived from the same selected source fields, so
 * they cannot disagree.
 *
 * <p>The plan owns a {@link VectorSchemaRoot} that is reused across batches: each {@link
 * #load(MemorySegment, int, int)} replaces the buffers of the previous one, and {@link #clear()}
 * releases them once a batch has been consumed. For shredded Variant batches, the embedded IPC
 * schema determines both the vectors and the selected buffer indexes. Only the current physical
 * layout is retained; changing a layout does not require a new logical schema ID.
 */
@Internal
@NotThreadSafe
public final class ArrowReadPlan implements AutoCloseable {
    private final BufferAllocator allocator;
    private final RowType loadedRowType;
    private final RowType sourceType;
    private final Schema logicalSchema;
    private final int[] selectedSourceFields;
    private final boolean readPhysicalSchema;
    private VectorSchemaRoot root;
    private Schema currentSchema;
    // null when every source field is loaded and no buffer needs to be skipped
    @Nullable private int[] nodeIndexes;
    @Nullable private int[] bufferIndexes;
    private int nodeCount;
    private int bufferCount;
    // null when loaded rows can be returned as-is
    @Nullable private final int[] outputMapping;

    /**
     * Creates a plan reading batches of {@code sourceType} into {@code allocator}.
     *
     * @param sourceType the row type of the serialized batch
     * @param outputToSource maps each output field to its source field (-1 if absent), or null if
     *     the output fields are the source fields
     * @param selectedFields the output fields read by the caller; unselected ones are never loaded
     */
    ArrowReadPlan(
            RowType sourceType,
            @Nullable int[] outputToSource,
            int[] selectedFields,
            BufferAllocator allocator) {
        int sourceFieldCount = sourceType.getFieldCount();
        int[] mapping = outputToSource;
        if (mapping == null) {
            mapping = new int[sourceFieldCount];
            Arrays.setAll(mapping, i -> i);
        }
        BitSet sourceFields = new BitSet(sourceFieldCount);
        for (int selectedField : selectedFields) {
            if (mapping[selectedField] >= 0) {
                sourceFields.set(mapping[selectedField]);
            }
        }
        this.selectedSourceFields = sourceFields.stream().toArray();
        boolean pruneBuffers = selectedSourceFields.length < sourceFieldCount;

        this.allocator = allocator;
        this.loadedRowType = pruneBuffers ? sourceType.project(selectedSourceFields) : sourceType;
        this.outputMapping =
                outputToSource == null && !pruneBuffers
                        ? null
                        : toLoadedPositions(mapping, selectedSourceFields, sourceFieldCount);

        this.sourceType = sourceType;
        this.logicalSchema = ArrowUtils.toArrowSchema(sourceType);
        this.readPhysicalSchema =
                sourceType.getFields().stream()
                        .anyMatch(field -> field.getType() instanceof VariantType);
        updateSchema(logicalSchema);
    }

    /** Returns the row type of the loaded vectors: the selected source fields in source order. */
    public RowType getLoadedRowType() {
        return loadedRowType;
    }

    /** Returns whether this plan skips any source fields. */
    public boolean isProjected() {
        return nodeIndexes != null;
    }

    /**
     * Loads a projected batch from a file, reading only IPC metadata and selected buffers. The
     * channel remains open and its position is unchanged. Whole-batch CRC validation, if required,
     * must happen before calling this method.
     *
     * <p>This method requires a projected plan: {@link #isProjected()} must return {@code true}.
     *
     * @throws IllegalArgumentException if this plan is not projected
     */
    public ArrowReader load(FileChannel channel, long arrowOffset, int arrowLength) {
        try {
            if (readPhysicalSchema) {
                int schemaLength =
                        prepare(ArrowBatchSchema.read(channel, arrowOffset, arrowLength));
                arrowOffset += schemaLength;
                arrowLength -= schemaLength;
            }
            try (ArrowRecordBatch batch =
                    ArrowUtils.deserializeProjectedArrowRecordBatch(
                            channel,
                            arrowOffset,
                            arrowLength,
                            allocator,
                            nodeCount,
                            bufferCount,
                            nodeIndexes,
                            bufferIndexes)) {
                new FlussVectorLoader(root, ArrowCompressionFactory.INSTANCE).load(batch);
                return ArrowUtils.createArrowReader(root, loadedRowType);
            }
        } catch (RuntimeException | Error e) {
            root.clear();
            throw e;
        }
    }

    /**
     * Deserializes the Arrow batch, skipping vector loading and decompression for unselected
     * columns. Buffers of a previously loaded batch are replaced.
     */
    public ArrowReader load(MemorySegment segment, int arrowOffset, int arrowLength) {
        try {
            if (readPhysicalSchema) {
                int schemaLength =
                        prepare(ArrowBatchSchema.read(segment, arrowOffset, arrowLength));
                arrowOffset += schemaLength;
                arrowLength -= schemaLength;
            }
            try (ArrowRecordBatch batch =
                    nodeIndexes == null
                            ? ArrowUtils.deserializeArrowRecordBatch(
                                    segment, arrowOffset, arrowLength, allocator)
                            : ArrowUtils.deserializeProjectedArrowRecordBatch(
                                    segment,
                                    arrowOffset,
                                    arrowLength,
                                    allocator,
                                    nodeCount,
                                    bufferCount,
                                    nodeIndexes,
                                    bufferIndexes)) {
                new FlussVectorLoader(root, ArrowCompressionFactory.INSTANCE).load(batch);
                return ArrowUtils.createArrowReader(root, loadedRowType);
            }
        } catch (RuntimeException | Error e) {
            // The root is shared across batches, so partially loaded buffers must not linger.
            root.clear();
            throw e;
        }
    }

    /**
     * Creates a row view exposing loaded rows at the output positions expected by the caller, or
     * null if loaded rows already match them. Only selected output fields may be read; the others,
     * like fields absent from the source schema, are reported as null.
     */
    @Nullable
    public ProjectedRow createOutputRow() {
        return outputMapping == null ? null : ProjectedRow.from(outputMapping);
    }

    /** Releases the buffers of the last loaded batch while keeping the plan reusable. */
    public void clear() {
        root.clear();
    }

    @Override
    public void close() {
        root.close();
    }

    private void updateSchema(Schema physicalSchema) {
        List<Field> fields = physicalSchema.getFields();
        List<Field> loadedFields = new ArrayList<>();
        BitSet sourceFields = new BitSet(fields.size());
        for (int selected : selectedSourceFields) {
            sourceFields.set(selected);
            loadedFields.add(fields.get(selected));
        }
        Schema loadedSchema = new Schema(loadedFields);
        // Even when the loaded fields are identical, skipped fields may have a different buffer
        // count. Rebuild the selection geometry whenever the full physical schema changes.
        List<Field> flattenedFields = new ArrayList<>();
        BitSet selectedNodes = new BitSet();
        for (int i = 0; i < fields.size(); i++) {
            int start = flattenedFields.size();
            flattenField(fields.get(i), flattenedFields);
            if (sourceFields.get(i)) {
                selectedNodes.set(start, flattenedFields.size());
            }
        }
        BitSet selectedBuffers = new BitSet();
        int bufferIndex = 0;
        for (int i = 0; i < flattenedFields.size(); i++) {
            int count = TypeLayout.getTypeBufferCount(flattenedFields.get(i).getType());
            if (selectedNodes.get(i)) {
                selectedBuffers.set(bufferIndex, bufferIndex + count);
            }
            bufferIndex += count;
        }
        boolean pruneBuffers = selectedSourceFields.length < fields.size();
        nodeCount = flattenedFields.size();
        bufferCount = bufferIndex;
        nodeIndexes = pruneBuffers ? selectedNodes.stream().toArray() : null;
        bufferIndexes = pruneBuffers ? selectedBuffers.stream().toArray() : null;
        if (root == null || !root.getSchema().equals(loadedSchema)) {
            VectorSchemaRoot replacement = VectorSchemaRoot.create(loadedSchema, allocator);
            if (root != null) {
                root.close();
            }
            root = replacement;
        }
        currentSchema = physicalSchema;
    }

    private int prepare(ArrowBatchSchema batchSchema) {
        Schema physicalSchema = batchSchema.schema == null ? logicalSchema : batchSchema.schema;
        if (!physicalSchema.equals(currentSchema)) {
            ArrowVariantShredding.validateSchema(sourceType, physicalSchema);
            updateSchema(physicalSchema);
        }
        return batchSchema.length;
    }

    private static int[] toLoadedPositions(
            int[] outputToSource, int[] selectedSourceFields, int sourceFieldCount) {
        int[] sourceToLoaded = new int[sourceFieldCount];
        Arrays.fill(sourceToLoaded, -1);
        for (int i = 0; i < selectedSourceFields.length; i++) {
            sourceToLoaded[selectedSourceFields[i]] = i;
        }
        int[] outputToLoaded = new int[outputToSource.length];
        for (int i = 0; i < outputToSource.length; i++) {
            int sourceField = outputToSource[i];
            outputToLoaded[i] = sourceField < 0 ? -1 : sourceToLoaded[sourceField];
        }
        return outputToLoaded;
    }

    private static void flattenField(Field field, List<Field> flattenedFields) {
        flattenedFields.add(field);
        for (Field child : field.getChildren()) {
            flattenField(child, flattenedFields);
        }
    }
}
