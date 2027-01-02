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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.record.FileLogInputStream.FileChannelLogRecordBatch;
import org.apache.fluss.record.ProjectionPushdownCache.ProjectionKey;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.row.SchemaMapping;
import org.apache.fluss.row.arrow.ArrowVariantShredding;
import org.apache.fluss.shaded.arrow.com.google.flatbuffers.FlatBufferBuilder;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.Buffer;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.FieldNode;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.Message;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.MessageHeader;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.RecordBatch;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.TypeLayout;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowBodyCompression;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowBuffer;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Field;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.VariantType;
import org.apache.fluss.utils.ArrowUtils;
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.DefaultLogRecordBatch.APPEND_ONLY_FLAG_MASK;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.V0_RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.LogRecordBatchFormat.V1_RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.LogRecordBatchFormat.V2_RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.LogRecordBatchFormat.attributeOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.recordsCountOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.statisticsLengthOffset;
import static org.apache.fluss.utils.FileUtils.readFully;
import static org.apache.fluss.utils.FileUtils.readFullyOrFail;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Column projection util on Arrow format {@link FileLogRecords}. */
public class FileLogProjection {

    // see the arrow binary message format in the page:
    // https://arrow.apache.org/docs/format/Columnar.html#encapsulated-message-format
    private static final int ARROW_IPC_CONTINUATION_LENGTH = 4;
    private static final int ARROW_IPC_METADATA_SIZE_OFFSET = ARROW_IPC_CONTINUATION_LENGTH;
    private static final int ARROW_IPC_METADATA_SIZE_LENGTH = 4;
    private static final int ARROW_HEADER_SIZE =
            ARROW_IPC_CONTINUATION_LENGTH + ARROW_IPC_METADATA_SIZE_LENGTH;

    // the projection cache shared in the TabletServer
    private final ProjectionPushdownCache projectionsCache;

    // shared resources for multiple projections
    private final ByteArrayOutputStream outputStream;
    private final WriteChannel writeChannel;

    /**
     * Buffer to read log records batch header. V1 is larger than V0, so use V1 head buffer can read
     * V0 header even if there is no enough bytes in log file.
     */
    private final ByteBuffer logHeaderBuffer = ByteBuffer.allocate(V2_RECORD_BATCH_HEADER_SIZE);

    private final ByteBuffer arrowHeaderBuffer = ByteBuffer.allocate(ARROW_HEADER_SIZE);
    private ByteBuffer arrowMetadataBuffer;
    private SchemaGetter schemaGetter;
    private long tableId;
    private ArrowCompressionInfo compressionInfo;
    private int[] selectedFieldPositions;
    private Map<Integer, List<String>> variantFields;
    @Nullable private SchemaInfo readerSchema;
    @Nullable private ProjectionInfo lastProjection;
    private short lastSchemaId;

    public FileLogProjection(ProjectionPushdownCache projectionsCache) {
        this.projectionsCache = projectionsCache;
        this.outputStream = new ByteArrayOutputStream();
        this.writeChannel = new WriteChannel(Channels.newChannel(outputStream));
        // fluss use little endian for encoding log records batch
        this.logHeaderBuffer.order(ByteOrder.LITTLE_ENDIAN);
        // arrow force use little endian to encode int32 values
        this.arrowHeaderBuffer.order(ByteOrder.LITTLE_ENDIAN);
    }

    /** Configures a legacy positional projection. */
    public void setCurrentProjection(
            long tableId,
            SchemaGetter schemaGetter,
            ArrowCompressionInfo compressionInfo,
            int[] selectedFieldPositions,
            Map<Integer, List<String>> variantFields) {
        setCurrentProjection(
                tableId,
                schemaGetter,
                compressionInfo,
                null,
                selectedFieldPositions,
                variantFields);
    }

    /**
     * When a reader schema is supplied, bind positions to its field IDs. Every batch retains its
     * source schema ID, including batches with zero selected columns.
     */
    public void setCurrentProjection(
            long tableId,
            SchemaGetter schemaGetter,
            ArrowCompressionInfo compressionInfo,
            @Nullable SchemaInfo readerSchema,
            int[] readerPositions,
            Map<Integer, List<String>> variantFields) {
        if (readerSchema == null && readerPositions != null && readerPositions.length == 0) {
            throw new InvalidColumnProjectionException(
                    "Empty projection is not supported. "
                            + "Please project at least one column. "
                            + "For aggregations like COUNT(*) / COUNT(1), "
                            + "the connector should push down a projection that selects "
                            + "at least one column.");
        }
        this.readerSchema = readerSchema;
        this.lastProjection = null;
        this.tableId = tableId;
        this.schemaGetter = schemaGetter;
        this.compressionInfo = compressionInfo;
        this.selectedFieldPositions = readerPositions;
        this.variantFields = variantFields;
        if (!variantFields.isEmpty()) {
            RowType type =
                    readerSchema == null
                            ? schemaGetter.getLatestSchemaInfo().getSchema().getRowType()
                            : readerSchema.getSchema().getRowType();
            // Bind hints once so a moved VARIANT keeps its selection in every batch.
            if (readerSchema != null) {
                this.variantFields = new HashMap<>();
            }
            for (int column : variantFields.keySet()) {
                if (readerSchema == null && column >= type.getFieldCount()) {
                    type = schemaGetter.refreshLatestSchemaInfo().getSchema().getRowType();
                }
                if (column < 0
                        || column >= type.getFieldCount()
                        || !(type.getTypeAt(column) instanceof VariantType)
                        || Arrays.stream(readerPositions).noneMatch(index -> index == column)) {
                    throw new InvalidColumnProjectionException(
                            "Variant field hints require a projected VARIANT column: " + column);
                }
                if (readerSchema != null) {
                    this.variantFields.put(
                            type.getFields().get(column).getFieldId(), variantFields.get(column));
                }
            }
        }
    }

    /**
     * Project a single record batch to a subset of fields. This is used by the filter path where
     * batches are iterated individually rather than as a contiguous file region.
     *
     * @param batch the file channel log record batch to project
     * @return the projected bytes view
     */
    public BytesView projectRecordBatch(FileChannelLogRecordBatch batch) throws IOException {
        FileChannel channel = batch.fileRecords.channel();
        int position = batch.position();

        // Schema ID determines which projection mapping to use (handles schema evolution).
        logHeaderBuffer.rewind();
        readLogHeaderFullyOrFail(channel, logHeaderBuffer, position);
        logHeaderBuffer.rewind();
        byte magic = logHeaderBuffer.get(MAGIC_OFFSET);
        int recordBatchHeaderSize = recordBatchHeaderSize(magic);
        int batchSizeInBytes = LOG_OVERHEAD + logHeaderBuffer.getInt(LENGTH_OFFSET);
        short schemaId = logHeaderBuffer.getShort(schemaIdOffset(magic));

        ProjectionInfo currentProjection = getOrCreateProjectionInfo(schemaId);
        checkNotNull(currentProjection, "There is no projection registered yet.");

        MultiBytesView.Builder builder = MultiBytesView.builder();

        // Empty batches (header-only) can occur for CDC log batches with no changes;
        // return empty projection to preserve offset advancement.
        if (batchSizeInBytes == recordBatchHeaderSize) {
            return builder.build();
        }

        projectSingleBatch(channel, position, currentProjection, builder, Integer.MAX_VALUE);
        return builder.build();
    }

    /**
     * Project the log records to a subset of fields and the size of returned log records shouldn't
     * exceed maxBytes.
     *
     * @return the projected records.
     */
    public BytesViewLogRecords project(FileChannel channel, int start, int end, int maxBytes)
            throws IOException {

        MultiBytesView.Builder builder = MultiBytesView.builder();
        int position = start;

        // The condition is an optimization to avoid read log header when there is no enough bytes,
        // So we use V0 header size here for a conservative judgment. In the end, the condition
        // of (position >= end - recordBatchHeaderSize) will ensure the final correctness.
        while (maxBytes > V0_RECORD_BATCH_HEADER_SIZE) {
            if (position > end - V0_RECORD_BATCH_HEADER_SIZE) {
                // the remaining bytes in the file are not enough to read a batch header up to
                // magic.
                return new BytesViewLogRecords(builder.build());
            }
            // read log header
            logHeaderBuffer.rewind();
            readLogHeaderFullyOrFail(channel, logHeaderBuffer, position);

            logHeaderBuffer.rewind();
            byte magic = logHeaderBuffer.get(MAGIC_OFFSET);
            int recordBatchHeaderSize = recordBatchHeaderSize(magic);
            int batchSizeInBytes = LOG_OVERHEAD + logHeaderBuffer.getInt(LENGTH_OFFSET);
            short schemaId = logHeaderBuffer.getShort(schemaIdOffset(magic));

            ProjectionInfo currentProjection = getOrCreateProjectionInfo(schemaId);

            if (position > end - batchSizeInBytes) {
                // the remaining bytes in the file are not enough to read a full batch
                return new BytesViewLogRecords(builder.build());
            }

            // Return empty batch to push forward log offset. The empty batch was generated when
            // build cdc log batch when there
            // is no cdc log generated for this kv batch. See the comments about the field
            // 'lastOffsetDelta' in DefaultLogRecordBatch.
            if (batchSizeInBytes == recordBatchHeaderSize) {
                builder.addBytes(channel, position, batchSizeInBytes);
                position += batchSizeInBytes;
                continue;
            }

            int newBatchSizeInBytes =
                    projectSingleBatch(channel, position, currentProjection, builder, maxBytes);
            if (newBatchSizeInBytes < 0) {
                // the projected batch exceeds the remaining budget, stop here
                return new BytesViewLogRecords(builder.build());
            }

            maxBytes -= newBatchSizeInBytes;
            position += batchSizeInBytes;
        }

        return new BytesViewLogRecords(builder.build());
    }

    /**
     * Project a single non-empty record batch and append the projected bytes to the builder.
     *
     * <p>The caller must have already read the log header into {@link #logHeaderBuffer} and
     * verified that the batch is non-empty (i.e., batchSizeInBytes != recordBatchHeaderSize).
     *
     * @param channel the file channel to read from
     * @param position the start position of the batch in the file
     * @param currentProjection the projection info for the current schema
     * @param builder the builder to append projected bytes to
     * @param maxBytes the maximum allowed projected batch size; returns -1 if exceeded
     * @return the projected batch size in bytes, or -1 if the projected size exceeds maxBytes
     */
    private int projectSingleBatch(
            FileChannel channel,
            int position,
            ProjectionInfo currentProjection,
            MultiBytesView.Builder builder,
            int maxBytes)
            throws IOException {
        logHeaderBuffer.rewind();
        byte magic = logHeaderBuffer.get(MAGIC_OFFSET);
        int recordBatchHeaderSize = recordBatchHeaderSize(magic);

        boolean isAppendOnly =
                (logHeaderBuffer.get(attributeOffset(magic)) & APPEND_ONLY_FLAG_MASK) > 0;

        // For V1+, skip statistics data between header and records
        int statisticsLength = 0;
        if (magic >= LOG_MAGIC_VALUE_V1) {
            statisticsLength = logHeaderBuffer.getInt(statisticsLengthOffset(magic));
        }
        int recordsStartOffset = recordBatchHeaderSize + statisticsLength;

        final int changeTypeBytes;
        long arrowHeaderOffset;
        if (isAppendOnly) {
            changeTypeBytes = 0;
            arrowHeaderOffset = position + recordsStartOffset;
        } else {
            changeTypeBytes = logHeaderBuffer.getInt(recordsCountOffset(magic));
            arrowHeaderOffset = position + recordsStartOffset + changeTypeBytes;
        }

        int batchSize = LOG_OVERHEAD + logHeaderBuffer.getInt(LENGTH_OFFSET);
        int arrowLength = (int) ((long) position + batchSize - arrowHeaderOffset);
        byte[] schemaMessage = new byte[0];
        ArrowIpcMessage batchMetadata = null;
        if (currentProjection.hasVariant) {
            ArrowIpcMessage batchSchema =
                    ArrowIpcMessage.read(channel, arrowHeaderOffset, arrowLength);
            batchMetadata = batchSchema;
            if (batchSchema.schema != null) {
                RowType rowType = currentProjection.rowType;
                ArrowVariantShredding.validateSchema(rowType, batchSchema.schema);
                int[] existingFields = currentProjection.existingFieldPositions;
                // The shared cache is keyed by logical schema ID, but physical layouts can
                // change within that ID. Compute this batch's selection without caching it.
                currentProjection =
                        createProjectionInfo(
                                rowType, batchSchema.schema, existingFields, variantFields);
                Schema projectedSchema = currentProjection.projectedSchema;
                if (!projectedSchema.equals(
                        ArrowUtils.toArrowSchema(rowType.project(existingFields)))) {
                    outputStream.reset();
                    MessageSerializer.serialize(writeChannel, projectedSchema);
                    schemaMessage = outputStream.toByteArray();
                }
                arrowHeaderOffset += batchSchema.length;
                arrowLength -= batchSchema.length;
                batchMetadata = ArrowIpcMessage.read(channel, arrowHeaderOffset, arrowLength);
            }
        }

        Message metadata;
        final long bufferOffset;
        if (batchMetadata != null) {
            metadata = batchMetadata.message;
            bufferOffset = arrowHeaderOffset + batchMetadata.length;
        } else {
            // read arrow header
            if (arrowLength < ARROW_HEADER_SIZE) {
                throw new EOFException(
                        "Failed to read `arrow header` from file channel: truncated record batch.");
            }
            arrowHeaderBuffer.rewind();
            readFullyOrFail(channel, arrowHeaderBuffer, arrowHeaderOffset, "arrow header");
            arrowHeaderBuffer.position(ARROW_IPC_METADATA_SIZE_OFFSET);
            int arrowMetadataSize = arrowHeaderBuffer.getInt();
            checkArgument(
                    arrowMetadataSize > 0 && arrowMetadataSize <= arrowLength - ARROW_HEADER_SIZE,
                    "Invalid Arrow record batch metadata length: %s",
                    arrowMetadataSize);

            resizeArrowMetadataBuffer(arrowMetadataSize);
            arrowMetadataBuffer.rewind();
            readFullyOrFail(
                    channel,
                    arrowMetadataBuffer,
                    arrowHeaderOffset + ARROW_HEADER_SIZE,
                    "arrow metadata");

            arrowMetadataBuffer.rewind();
            metadata = Message.getRootAsMessage(arrowMetadataBuffer);
            bufferOffset = arrowHeaderOffset + ARROW_HEADER_SIZE + arrowMetadataSize;
        }
        ProjectedArrowBatch projectedArrowBatch =
                projectArrowBatch(
                        metadata,
                        currentProjection.nodesProjection,
                        currentProjection.buffersProjection,
                        currentProjection.bufferCount);
        long arrowBodyLength = projectedArrowBatch.bodyLength();

        // A projection can contain no stored columns while still containing rows. Its
        // zero-length body has a different FlatBuffer layout from the metadata estimate.
        byte[] headerMetadata =
                serializeArrowRecordBatchMetadata(
                        projectedArrowBatch, arrowBodyLength, currentProjection.bodyCompression);
        int newBatchSizeInBytes =
                recordBatchHeaderSize
                        + changeTypeBytes
                        + schemaMessage.length
                        + headerMetadata.length
                        + (int) arrowBodyLength;
        if (newBatchSizeInBytes > maxBytes) {
            return -1;
        }

        // update and copy log batch header
        logHeaderBuffer.position(LENGTH_OFFSET);
        logHeaderBuffer.putInt(newBatchSizeInBytes - LOG_OVERHEAD);

        // For V1+ format, clear statistics information since projection removes statistics
        LogRecordBatchFormat.clearStatisticsFromHeader(logHeaderBuffer, magic);

        logHeaderBuffer.rewind();
        byte[] logHeader = new byte[recordBatchHeaderSize];
        logHeaderBuffer.get(logHeader);

        // build log records
        builder.addBytes(logHeader);
        if (!isAppendOnly) {
            builder.addBytes(channel, position + recordsStartOffset, changeTypeBytes);
        }
        if (schemaMessage.length > 0) {
            builder.addBytes(schemaMessage);
        }
        builder.addBytes(headerMetadata);
        projectedArrowBatch.buffers.forEach(
                b -> builder.addBytes(channel, bufferOffset + b.getOffset(), (int) b.getSize()));

        return newBatchSizeInBytes;
    }

    private ProjectedArrowBatch projectArrowBatch(
            Message metadata, BitSet nodesProjection, BitSet buffersProjection, int bufferCount) {
        List<ArrowFieldNode> newNodes = new ArrayList<>();
        List<ArrowBuffer> newBufferLayouts = new ArrayList<>();
        List<ArrowBuffer> selectedBuffers = new ArrayList<>();
        checkArgument(
                metadata.headerType() == MessageHeader.RecordBatch,
                "Expected Arrow RecordBatch metadata.");
        RecordBatch recordBatch = (RecordBatch) metadata.header(new RecordBatch());
        long numRecords = recordBatch.length();
        for (int i = nodesProjection.nextSetBit(0); i >= 0; i = nodesProjection.nextSetBit(i + 1)) {
            FieldNode node = recordBatch.nodes(i);
            newNodes.add(new ArrowFieldNode(node.length(), node.nullCount()));
        }
        long bodyLength = metadata.bodyLength();
        long newOffset = 0L;
        for (int i = buffersProjection.nextSetBit(0);
                i >= 0;
                i = buffersProjection.nextSetBit(i + 1)) {
            Buffer buf = recordBatch.buffers(i);
            long nextOffset =
                    i < bufferCount - 1 ? recordBatch.buffers(i + 1).offset() : bodyLength;
            long paddedLength = nextOffset - buf.offset();
            selectedBuffers.add(new ArrowBuffer(buf.offset(), paddedLength));
            newBufferLayouts.add(new ArrowBuffer(newOffset, buf.length()));
            newOffset += paddedLength;
        }

        return new ProjectedArrowBatch(numRecords, newNodes, newBufferLayouts, selectedBuffers);
    }

    /**
     * Serialize metadata of a {@link ArrowRecordBatch}. This avoids to create an instance of {@link
     * ArrowRecordBatch}.
     *
     * @see MessageSerializer#serialize(WriteChannel, ArrowRecordBatch)
     * @see ArrowRecordBatch#writeTo(FlatBufferBuilder)
     */
    private byte[] serializeArrowRecordBatchMetadata(
            ProjectedArrowBatch batch, long arrowBodyLength, ArrowBodyCompression bodyCompression)
            throws IOException {
        outputStream.reset();
        ArrowUtils.serializeArrowRecordBatchMetadata(
                writeChannel,
                batch.numRecords,
                batch.nodes,
                batch.buffersLayout,
                bodyCompression,
                arrowBodyLength);
        return outputStream.toByteArray();
    }

    private void resizeArrowMetadataBuffer(int metadataSize) {
        if (arrowMetadataBuffer == null || arrowMetadataBuffer.capacity() < metadataSize) {
            arrowMetadataBuffer = ByteBuffer.allocate(metadataSize);
            arrowMetadataBuffer.order(ByteOrder.LITTLE_ENDIAN);
        } else {
            arrowMetadataBuffer.limit(metadataSize);
        }
    }

    /** Collects nodes in original IPC order while constructing the matching projected schema. */
    private static Field projectField(
            Field field,
            boolean selected,
            @Nullable List<String> variantFields,
            int depth,
            List<Tuple2<Field, Boolean>> flattenedFields) {
        flattenedFields.add(Tuple2.of(field, selected));
        List<Field> children = new ArrayList<>();
        for (Field child : field.getChildren()) {
            // Keep metadata, the complete residual and each requested field's binary fallback.
            // Only siblings under the top-level Variant's typed_value struct may be omitted.
            boolean keep =
                    selected
                            && (variantFields == null
                                    || depth != 1
                                    || !field.getName().equals("typed_value")
                                    || variantFields.contains(child.getName()));
            Field projected = projectField(child, keep, variantFields, depth + 1, flattenedFields);
            if (keep) {
                children.add(projected);
            }
        }
        return !selected || children.equals(field.getChildren())
                ? field
                : new Field(field.getName(), field.getFieldType(), children);
    }

    private static BitSet toBitSet(int length, int[] selectedIndexes) {
        BitSet bitset = new BitSet(length);
        int prev = -1;
        for (int i : selectedIndexes) {
            if (i < prev) {
                throw new InvalidColumnProjectionException(
                        "The projection indexes should be in field order, but is "
                                + Arrays.toString(selectedIndexes));
            } else if (i == prev) {
                throw new InvalidColumnProjectionException(
                        "The projection indexes should not contain duplicated fields, but is "
                                + Arrays.toString(selectedIndexes));
            } else if (i >= length) {
                throw new InvalidColumnProjectionException(
                        "Projected fields "
                                + Arrays.toString(selectedIndexes)
                                + " is out of bound for schema with "
                                + length
                                + " fields.");
            }
            bitset.set(i);
            prev = i;
        }
        return bitset;
    }

    /**
     * Read log header fully or fail with EOFException if there is no enough bytes to read a full
     * log header. This handles different log header size for magic v0, v1 and v2.
     */
    static void readLogHeaderFullyOrFail(FileChannel channel, ByteBuffer buffer, int position)
            throws IOException {
        if (position < 0) {
            throw new IllegalArgumentException(
                    "The file channel position cannot be negative, but it is " + position);
        }
        readFully(channel, buffer, position);
        if (buffer.hasRemaining()) {
            int size = buffer.position();
            byte magic = buffer.get(MAGIC_OFFSET);
            if (magic == LOG_MAGIC_VALUE_V0 && size < V0_RECORD_BATCH_HEADER_SIZE) {
                throw new EOFException(
                        String.format(
                                "Failed to read v0 log header from file channel `%s`. Expected to"
                                        + " read %d bytes, but reached end of file after reading %d"
                                        + " bytes. Started read from position %d.",
                                channel, V0_RECORD_BATCH_HEADER_SIZE, size, position));
            } else if (magic == LOG_MAGIC_VALUE_V1 && size < V1_RECORD_BATCH_HEADER_SIZE) {
                throw new EOFException(
                        String.format(
                                "Failed to read v1 log header from file channel `%s`. Expected to"
                                        + " read %d bytes, but reached end of file after reading %d"
                                        + " bytes. Started read from position %d.",
                                channel, V1_RECORD_BATCH_HEADER_SIZE, size, position));
            } else if (magic == LOG_MAGIC_VALUE_V2 && size < V2_RECORD_BATCH_HEADER_SIZE) {
                throw new EOFException(
                        String.format(
                                "Failed to read v2 log header from file channel `%s`. Expected to"
                                        + " read %d bytes, but reached end of file after reading %d"
                                        + " bytes. Started read from position %d.",
                                channel, V2_RECORD_BATCH_HEADER_SIZE, size, position));
            }
        }
    }

    @VisibleForTesting
    ByteBuffer getLogHeaderBuffer() {
        return logHeaderBuffer;
    }

    private ProjectionInfo getOrCreateProjectionInfo(short schemaId) {
        if (lastProjection != null && schemaId == lastSchemaId) {
            return lastProjection;
        }
        int readerSchemaId = readerSchema == null ? -1 : readerSchema.getSchemaId();
        ProjectionKey key =
                new ProjectionKey(tableId, schemaId, readerSchemaId, selectedFieldPositions);
        ProjectionInfo cachedProjection = projectionsCache.getProjectionInfo(key);
        if (cachedProjection == null) {
            RowType source =
                    readerSchema != null && schemaId == readerSchemaId
                            ? readerSchema.getSchema().getRowType()
                            : schemaGetter.getSchema(schemaId).getRowType();
            int[] existingFields =
                    readerSchema == null
                            ? existingPositions(source.getFieldCount())
                            : SchemaMapping.physicalProjection(
                                    source,
                                    readerSchema.getSchema().getRowType(),
                                    selectedFieldPositions);
            cachedProjection =
                    createProjectionInfo(
                            source,
                            ArrowUtils.toArrowSchema(source),
                            existingFields,
                            Collections.emptyMap());
            projectionsCache.setProjectionInfo(key, cachedProjection);
        }
        lastSchemaId = schemaId;
        lastProjection = cachedProjection;
        return cachedProjection;
    }

    private int[] existingPositions(int fieldCount) {
        // Added columns are valid requests even when absent from a historical batch. The
        // client reconstructs the target schema; the server only sends stored columns.
        int validationFieldCount = fieldCount;
        int maxRequestedIndex = Arrays.stream(selectedFieldPositions).max().orElse(-1);
        if (maxRequestedIndex >= fieldCount) {
            SchemaInfo latest = schemaGetter.getLatestSchemaInfo();
            if (maxRequestedIndex >= latest.getSchema().getRowType().getFieldCount()) {
                latest = schemaGetter.refreshLatestSchemaInfo();
            }
            validationFieldCount = latest.getSchema().getRowType().getFieldCount();
        }
        toBitSet(validationFieldCount, selectedFieldPositions);
        return Arrays.stream(selectedFieldPositions).filter(p -> p < fieldCount).toArray();
    }

    private ProjectionInfo createProjectionInfo(
            RowType rowType,
            Schema arrowSchema,
            int[] existingFields,
            Map<Integer, List<String>> variantFields) {
        BitSet selection = toBitSet(arrowSchema.getFields().size(), existingFields);
        List<Tuple2<Field, Boolean>> flattenedFields = new ArrayList<>();
        List<Field> projectedFields = new ArrayList<>();
        for (int i = 0; i < arrowSchema.getFields().size(); i++) {
            Field projected =
                    projectField(
                            arrowSchema.getFields().get(i),
                            selection.get(i),
                            variantFields.get(
                                    readerSchema == null
                                            ? i
                                            : rowType.getFields().get(i).getFieldId()),
                            0,
                            flattenedFields);
            if (selection.get(i)) {
                projectedFields.add(projected);
            }
        }
        int totalFieldNodes = flattenedFields.size();
        int[] bufferLayoutCount = new int[totalFieldNodes];
        BitSet nodesProjection = new BitSet(totalFieldNodes);
        int totalBuffers = 0;
        for (int i = 0; i < totalFieldNodes; i++) {
            Field fieldNode = flattenedFields.get(i).f0;
            boolean selected = flattenedFields.get(i).f1;
            nodesProjection.set(i, selected);
            bufferLayoutCount[i] = TypeLayout.getTypeBufferCount(fieldNode.getType());
            totalBuffers += bufferLayoutCount[i];
        }
        BitSet buffersProjection = new BitSet(totalBuffers);
        int bufferIndex = 0;
        for (int i = 0; i < totalFieldNodes; i++) {
            if (nodesProjection.get(i)) {
                buffersProjection.set(bufferIndex, bufferIndex + bufferLayoutCount[i]);
            }
            bufferIndex += bufferLayoutCount[i];
        }

        ArrowBodyCompression bodyCompression =
                CompressionUtil.createBodyCompression(compressionInfo.createCompressionCodec());
        return new ProjectionInfo(
                nodesProjection,
                buffersProjection,
                bufferIndex,
                bodyCompression,
                existingFields,
                rowType,
                new Schema(projectedFields));
    }

    /** Projection pushdown information for a specific schema and selected fields. */
    public static final class ProjectionInfo {
        final BitSet nodesProjection;
        final BitSet buffersProjection;
        final int bufferCount;
        final ArrowBodyCompression bodyCompression;
        final int[] existingFieldPositions;
        final RowType rowType;
        final boolean hasVariant;
        final Schema projectedSchema;

        private ProjectionInfo(
                BitSet nodesProjection,
                BitSet buffersProjection,
                int bufferCount,
                ArrowBodyCompression bodyCompression,
                int[] existingFieldPositions,
                RowType rowType,
                Schema projectedSchema) {
            this.nodesProjection = nodesProjection;
            this.buffersProjection = buffersProjection;
            this.bufferCount = bufferCount;
            this.bodyCompression = bodyCompression;
            this.existingFieldPositions = existingFieldPositions;
            this.rowType = rowType;
            this.projectedSchema = projectedSchema;
            this.hasVariant =
                    rowType.getFields().stream()
                            .anyMatch(field -> field.getType() instanceof VariantType);
        }
    }

    /** Metadata of a projected arrow record batch. */
    static final class ProjectedArrowBatch {
        /** Number of records. */
        final long numRecords;

        /** The projected nodes of {@link ArrowRecordBatch#getNodes()}. */
        final List<ArrowFieldNode> nodes;

        /** The new buffer layouts of the {@link #buffers}. */
        final List<ArrowBuffer> buffersLayout;

        /** The projected buffer positions of {@link ArrowRecordBatch#getBuffers()}. */
        final List<ArrowBuffer> buffers;

        public ProjectedArrowBatch(
                long numRecords,
                List<ArrowFieldNode> nodes,
                List<ArrowBuffer> buffersLayout,
                List<ArrowBuffer> buffers) {
            this.numRecords = numRecords;
            this.nodes = nodes;
            this.buffersLayout = buffersLayout;
            this.buffers = buffers;
        }

        public long bodyLength() {
            long bodyLength = 0;
            for (ArrowBuffer buffer : buffers) {
                bodyLength += buffer.getSize();
            }
            return bodyLength;
        }
    }
}
