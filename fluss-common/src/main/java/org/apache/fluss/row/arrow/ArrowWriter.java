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

package org.apache.fluss.row.arrow;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.compression.ArrowCompressionRatioEstimator;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.memory.AbstractPagedOutputView;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.writers.ArrowFieldWriter;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.BitVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.FieldVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VectorUnloader;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.ListVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ArrowUtils;
import org.apache.fluss.utils.PagedMemorySegmentWritableChannel;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.shaded.arrow.org.apache.arrow.vector.util.DataSizeRoundingUtil.divideBy8Ceil;
import static org.apache.fluss.shaded.arrow.org.apache.arrow.vector.util.DataSizeRoundingUtil.roundUpTo8Multiple;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Writer which serializes the Fluss rows to Arrow record batches. The {@link ArrowWriter} is pooled
 * in {@link ArrowWriterPool}. See Javadoc of {@link VectorSchemaRoot} for more information about
 * pooling.
 */
@Internal
public class ArrowWriter implements AutoCloseable {
    /**
     * The initial capacity of the vectors which are used to store the rows. The capacity will be
     * expanded automatically if the rows exceed the initial capacity.
     *
     * <p>Public for use by nested writers (e.g., ArrowArrayWriter) to determine when to use safe
     * write mode based on element indices.
     */
    public static final int INITIAL_CAPACITY = 1024;

    /**
     * The buffer usage ratio which is used to determine whether the writer is full. The writer is
     * full if the buffer usage ratio exceeds the threshold.
     */
    public static final float BUFFER_USAGE_RATIO = 0.95f;

    private static final int MAX_RECORDS_BETWEEN_SIZE_CHECKS = 64;

    /**
     * The identifier of the writer which is used to identify the writer in the {@link
     * ArrowWriterPool}.
     */
    final String writerKey;

    /** Container that holds a set of vectors for the rows. */
    final VectorSchemaRoot root;

    /** Empty for ordinary batches; otherwise an IPC Schema message preceding the RecordBatch. */
    final byte[] schemaMessage;

    /** The schema of the rows. */
    private final RowType schema;

    /**
     * An array of writers which are responsible for the serialization of each column of the rows.
     */
    private final ArrowFieldWriter[] fieldWriters;

    private final @Nullable FlatSizeEstimator flatSizeEstimator;

    /** The provider which manages the {@link ArrowWriter} instances. */
    private final ArrowWriterProvider provider;

    /**
     * The metadata length of each serialized {@link ArrowRecordBatch} generated by this root. The
     * metadata length should be consistent if the arrow schema is not changed. It includes the
     * embedded Schema message when the physical layout differs from the logical schema.
     */
    private final int metadataLength;

    private final CompressionCodec compressionCodec;
    private final ArrowCompressionRatioEstimator compressionRatioEstimator;

    private int writeLimitInBytes;

    private int nextSizeCheckRecordsCount;
    private int recordsCount;

    /** The latest estimated compression ratio for this ArrowWriter. */
    private float estimatedCompressionRatio;

    /** identify the number of used times of the writer, used for idempotent recycle() invoking. */
    private long epoch;

    ArrowWriter(
            String writerKey,
            int bufferSizeInBytes,
            RowType schema,
            Schema physicalSchema,
            BufferAllocator allocator,
            ArrowWriterProvider provider,
            ArrowCompressionInfo compressionInfo,
            ArrowCompressionRatioEstimator compressionRatioEstimator) {
        this.writerKey = writerKey;
        this.schema = schema;
        this.schemaMessage =
                physicalSchema.equals(ArrowUtils.toArrowSchema(schema))
                        ? new byte[0]
                        : serializeSchema(physicalSchema);
        this.root = VectorSchemaRoot.create(physicalSchema, allocator);
        this.provider = checkNotNull(provider);
        this.compressionCodec = compressionInfo.createCompressionCodec();
        this.compressionRatioEstimator = compressionRatioEstimator;
        this.estimatedCompressionRatio = compressionRatioEstimator.estimation();

        this.metadataLength =
                ArrowUtils.estimateArrowMetadataLength(
                                root.getSchema(),
                                CompressionUtil.createBodyCompression(compressionCodec))
                        + schemaMessage.length;
        this.writeLimitInBytes = (int) (bufferSizeInBytes * BUFFER_USAGE_RATIO);
        this.nextSizeCheckRecordsCount = 1;
        this.recordsCount = 0;
        this.epoch = 0;
        this.fieldWriters = new ArrowFieldWriter[schema.getFieldCount()];
        for (int i = 0; i < fieldWriters.length; i++) {
            FieldVector fieldVector = root.getVector(i);
            initFieldVector(fieldVector);
            fieldWriters[i] = ArrowUtils.createArrowFieldWriter(fieldVector, schema.getTypeAt(i));
        }
        this.flatSizeEstimator = FlatSizeEstimator.tryCreate(root, fieldWriters.length);
    }

    public int getRecordsCount() {
        return recordsCount;
    }

    /**
     * Returns a view of the rows written so far. The reader and its rows are valid only until the
     * writer is modified or recycled.
     */
    public ArrowReader createReader() {
        root.setRowCount(recordsCount);
        return ArrowUtils.createArrowReader(root, schema);
    }

    public int getWriteLimitInBytes() {
        return writeLimitInBytes;
    }

    public RowType getSchema() {
        return schema;
    }

    public boolean isFull() {
        if (recordsCount >= nextSizeCheckRecordsCount) {
            int metadataLength = getMetadataLength();
            int estimatedBodyLength = estimatedBytesWritten(getBodyLength());
            int currentSize = metadataLength + estimatedBodyLength;
            if (currentSize >= writeLimitInBytes) {
                return true;
            } else {
                int estimatedMaxRecordsCount =
                        (int)
                                Math.ceil(
                                        (writeLimitInBytes - metadataLength)
                                                / (estimatedBodyLength / (recordsCount * 1.0)));
                // Small samples must not postpone the next check arbitrarily far when later
                // rows can be much larger. Grow the interval with the sample, capped at 64 rows.
                int checkInterval = Math.min(recordsCount, MAX_RECORDS_BETWEEN_SIZE_CHECKS);
                nextSizeCheckRecordsCount =
                        (int)
                                Math.min(
                                        estimatedMaxRecordsCount,
                                        (long) recordsCount + checkInterval);
                return false;
            }
        } else {
            // Avoid visiting all nested vectors between scheduled size checks.
            return false;
        }
    }

    public void reset(int bufferSizeInBytes) {
        // The next batch may have a different row-size distribution, even with the same limit.
        nextSizeCheckRecordsCount = 1;
        writeLimitInBytes = (int) (bufferSizeInBytes * BUFFER_USAGE_RATIO);
        for (int i = 0; i < fieldWriters.length; i++) {
            FieldVector fieldVector = root.getVector(i);
            initFieldVector(fieldVector);
        }
        // Reset field writers to clear their offset counters (for ArrayWriter)
        for (ArrowFieldWriter fieldWriter : fieldWriters) {
            fieldWriter.reset();
        }
        root.setRowCount(0);
        recordsCount = 0;
        // reset the compression ratio.
        estimatedCompressionRatio = compressionRatioEstimator.estimation();
    }

    /** Writes the specified row which is serialized into Arrow format. */
    public void writeRow(InternalRow row) {
        if (isFull()) {
            throw new IllegalStateException(
                    "The arrow batch size is full and it shouldn't accept writing new rows, it's a bug.");
        }

        // need to handle safe if exceed initial capacity
        boolean handleSafe = recordsCount >= INITIAL_CAPACITY;
        for (int i = 0; i < fieldWriters.length; i++) {
            fieldWriters[i].write(recordsCount, row, i, handleSafe);
        }
        recordsCount++;
    }

    /**
     * Gets the metadata length of each serialized {@link ArrowRecordBatch} generated by this root.
     * The metadata length should be consistent if the arrow schema is not changed.
     */
    public int getMetadataLength() {
        return metadataLength;
    }

    /**
     * Gets the buffer body part length of each serialized {@link ArrowRecordBatch} generated by
     * this root.
     */
    public int getBodyLength() {
        return flatSizeEstimator == null
                ? setRowCountAndGetBodyLength()
                : checkedBodyLength(flatSizeEstimator.estimate(recordsCount));
    }

    /**
     * Gets the total size in bytes of each serialized {@link ArrowRecordBatch} generated by this
     * root. Return the estimated compressed size if compression is enabled.
     */
    public int estimatedSizeInBytes() {
        int metadataLength = getMetadataLength();
        int estimatedBodyLength = estimatedBytesWritten(getBodyLength());
        return metadataLength + estimatedBodyLength;
    }

    /** Serializes the current row batch to Arrow format and returns the written size in bytes. */
    public int serializeToOutputView(AbstractPagedOutputView outputView, int position)
            throws IOException {
        // Whether there is any record to write, we need to advance the position to make sure the
        // batch header will be written in outputView.
        outputView.setPosition(position);
        return serializeToOutputView(outputView);
    }

    /**
     * Serializes the current row batch to Arrow format at the current position of the output view
     * and returns the written size in bytes. Unlike {@link #serializeToOutputView(
     * AbstractPagedOutputView, int)}, this method does not call {@code setPosition} and can be used
     * when pages have already been advanced (e.g., after writing statistics data).
     */
    public int serializeToOutputView(AbstractPagedOutputView outputView) throws IOException {
        if (recordsCount == 0) {
            return 0;
        }

        int uncompressedBodySizeInBytes = setRowCountAndGetBodyLength();
        try (ArrowRecordBatch arrowBatch =
                new VectorUnloader(root, true, compressionCodec, true).getRecordBatch()) {
            PagedMemorySegmentWritableChannel channel =
                    new PagedMemorySegmentWritableChannel(outputView);
            WriteChannel writeChannel = new WriteChannel(channel);
            if (schemaMessage.length > 0) {
                writeChannel.write(ByteBuffer.wrap(schemaMessage));
            }
            ArrowBlock block = MessageSerializer.serialize(writeChannel, arrowBatch);

            checkState(
                    uncompressedBodySizeInBytes > 0,
                    "uncompressedRecordsSizeInBytes is 0 or negative");
            float actualCompressionRatio =
                    (float) block.getBodyLength() / uncompressedBodySizeInBytes;
            compressionRatioEstimator.updateEstimation(actualCompressionRatio);

            return (int) (schemaMessage.length + block.getMetadataLength() + block.getBodyLength());
        }
    }

    public long getEpoch() {
        return epoch;
    }

    public void increaseEpoch() {
        epoch++;
    }

    /**
     * Return the root and writer resources to the pool. If the given epoch is not equal to the
     * current epoch, the method will do nothing, which means this writer has been recycled and
     * maybe been used by another user in a newer epoch.
     *
     * <p>Note: this only makes calling recycle() multiple times safe (idempotent), but doesn't
     * guarantee thread-safe.
     */
    public void recycle(long epoch) {
        if (this.epoch == epoch) {
            root.clear();
            recordsCount = 0;
            // Reset array writers when recycling
            for (ArrowFieldWriter fieldWriter : fieldWriters) {
                fieldWriter.reset();
            }
            provider.recycleWriter(this);
        }
    }

    @Override
    public void close() {
        this.recycle(epoch);
    }

    private int setRowCountAndGetBodyLength() {
        root.setRowCount(recordsCount);
        return checkedBodyLength(ArrowUtils.estimateArrowBodyLength(root));
    }

    private static int checkedBodyLength(long length) {
        checkState(length <= Integer.MAX_VALUE, "The arrow batch body length is too large.");
        return (int) length;
    }

    private void initFieldVector(FieldVector fieldVector) {
        fieldVector.setInitialCapacity(INITIAL_CAPACITY);

        // pre-allocate memory.
        if (fieldVector instanceof BaseFixedWidthVector) {
            ((BaseFixedWidthVector) fieldVector).allocateNew(INITIAL_CAPACITY);
        } else if (fieldVector instanceof BaseVariableWidthVector) {
            ((BaseVariableWidthVector) fieldVector).allocateNew(INITIAL_CAPACITY);
        } else if (fieldVector instanceof ListVector) {
            ListVector listVector = (ListVector) fieldVector;
            listVector.allocateNew();
            FieldVector dataVector = listVector.getDataVector();
            if (dataVector != null) {
                initFieldVector(dataVector);
            }
        } else {
            fieldVector.allocateNew();
        }
    }

    private static byte[] serializeSchema(Schema physicalSchema) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (WriteChannel channel = new WriteChannel(Channels.newChannel(output))) {
            MessageSerializer.serialize(channel, physicalSchema);
        } catch (IOException e) {
            throw new FlussRuntimeException("Failed to serialize Arrow schema.", e);
        }
        return output.toByteArray();
    }

    private int estimatedBytesWritten(int currentBytes) {
        if (compressionCodec.getCodecType() == CompressionUtil.CodecType.NO_COMPRESSION) {
            return currentBytes;
        } else {
            return (int) (currentBytes * estimatedCompressionRatio);
        }
    }

    @VisibleForTesting
    public ArrowCompressionRatioEstimator getCompressionRatioEstimator() {
        return compressionRatioEstimator;
    }

    /** Computes the IPC body length without finalizing vectors during flat batch size checks. */
    private static final class FlatSizeEstimator {
        private final long[] padding = new long[8];
        private final List<BaseVariableWidthVector> variableVectors = new ArrayList<>();
        private long fixedBytesPerRow;
        private int bitmapCount;

        @Nullable
        static FlatSizeEstimator tryCreate(VectorSchemaRoot root, int fieldCount) {
            FlatSizeEstimator estimator = new FlatSizeEstimator();
            // Each vector has a validity bitmap. Boolean data is a second bitmap.
            estimator.bitmapCount = fieldCount;
            for (int i = 0; i < fieldCount; i++) {
                FieldVector vector = root.getVector(i);
                if (vector instanceof BitVector) {
                    estimator.bitmapCount++;
                } else if (vector instanceof BaseFixedWidthVector) {
                    estimator.addFixedWidth(((BaseFixedWidthVector) vector).getTypeWidth());
                } else if (vector instanceof BaseVariableWidthVector) {
                    estimator.variableVectors.add((BaseVariableWidthVector) vector);
                } else {
                    // Nested vectors need recursive accounting of their child buffers.
                    return null;
                }
            }
            return estimator;
        }

        private void addFixedWidth(int width) {
            fixedBytesPerRow += width;
            // IPC pads each buffer separately. The padding repeats every eight rows.
            for (int i = 1; i < padding.length; i++) {
                long bytes = (long) width * i;
                padding[i] += roundUpTo8Multiple(bytes) - bytes;
            }
        }

        long estimate(int rows) {
            if (rows == 0) {
                return 0;
            }
            long bytes = fixedBytesPerRow * rows + padding[rows % padding.length];
            bytes += bitmapCount * roundUpTo8Multiple(divideBy8Ceil((long) rows));
            bytes +=
                    variableVectors.size()
                            * roundUpTo8Multiple(
                                    (rows + 1L) * BaseVariableWidthVector.OFFSET_WIDTH);
            for (int i = 0; i < variableVectors.size(); i++) {
                BaseVariableWidthVector vector = variableVectors.get(i);
                // Trailing nulls may have no offset yet. A failed append may have written
                // a later offset, so only consider rows that were fully appended.
                int last = Math.min(rows - 1, vector.getLastSet());
                if (last >= 0) {
                    bytes += roundUpTo8Multiple((long) vector.getEndOffset(last));
                }
            }
            return bytes;
        }
    }
}
