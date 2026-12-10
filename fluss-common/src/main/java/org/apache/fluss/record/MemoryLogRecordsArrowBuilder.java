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
import org.apache.fluss.memory.AbstractPagedOutputView;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.MemorySegmentOutputView;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.utils.crc.Crc32C;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;

import static org.apache.fluss.record.LogRecordBatchFormat.BASE_OFFSET_LENGTH;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_LENGTH;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_LEADER_EPOCH;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Builder for {@link MemoryLogRecords} of log records in {@link LogFormat#ARROW} format. */
public class MemoryLogRecordsArrowBuilder implements AutoCloseable {
    private static final int BUILDER_DEFAULT_OFFSET = 0;
    private static final Logger LOG = LoggerFactory.getLogger(MemoryLogRecordsArrowBuilder.class);

    private final long baseLogOffset;
    private final int schemaId;
    private final byte magic;
    private final ArrowWriter arrowWriter;
    private final long writerEpoch;
    private final ChangeTypeVectorWriter changeTypeWriter;
    private final MemorySegment firstSegment;
    private final AbstractPagedOutputView pagedOutputView;
    private final boolean appendOnly;
    @Nullable private final LogRecordBatchStatisticsCollector statisticsCollector;

    private volatile MultiBytesView bytesView = null;

    private long writerId;
    private int batchSequence;
    private int systemRecordCount;
    private int systemStateBytesLength;
    @Nullable private byte[] systemStateBytes;
    private int estimatedSizeInBytes;
    private int recordCount;
    private volatile boolean isClosed;
    private boolean reCalculateSizeInBytes = false;
    private boolean resetBatchHeader = false;
    private boolean aborted = false;
    // Length of statistics bytes written directly to pagedOutputView (V1+)
    private int statisticsBytesLength = 0;

    private MemoryLogRecordsArrowBuilder(
            long baseLogOffset,
            int schemaId,
            byte magic,
            ArrowWriter arrowWriter,
            AbstractPagedOutputView pagedOutputView,
            boolean appendOnly,
            @Nullable LogRecordBatchStatisticsCollector statisticsCollector) {
        this.appendOnly = appendOnly;
        checkArgument(
                schemaId <= Short.MAX_VALUE,
                "schemaId shouldn't be greater than the max value of short: " + Short.MAX_VALUE);
        this.baseLogOffset = baseLogOffset;
        this.schemaId = schemaId;
        this.magic = magic;
        this.arrowWriter = checkNotNull(arrowWriter);
        this.writerEpoch = arrowWriter.getEpoch();

        this.writerId = NO_WRITER_ID;
        this.batchSequence = NO_BATCH_SEQUENCE;
        this.isClosed = false;

        this.pagedOutputView = pagedOutputView;
        this.firstSegment = pagedOutputView.getCurrentSegment();
        int headerSize = recordBatchHeaderSize(magic);
        checkArgument(
                firstSegment.size() >= headerSize,
                "The size of first segment of pagedOutputView is too small, need at least "
                        + headerSize
                        + " bytes.");
        this.changeTypeWriter = new ChangeTypeVectorWriter();
        this.estimatedSizeInBytes = headerSize;
        this.recordCount = 0;
        this.statisticsCollector = statisticsCollector;
    }

    @VisibleForTesting
    public static MemoryLogRecordsArrowBuilder builder(
            long baseLogOffset,
            byte magic,
            int schemaId,
            ArrowWriter arrowWriter,
            AbstractPagedOutputView outputView,
            LogRecordBatchStatisticsCollector statisticsCollector) {
        return new MemoryLogRecordsArrowBuilder(
                baseLogOffset,
                schemaId,
                magic,
                arrowWriter,
                outputView,
                false,
                statisticsCollector);
    }

    @VisibleForTesting
    public static MemoryLogRecordsArrowBuilder builder(
            long baseLogOffset,
            byte magic,
            int schemaId,
            ArrowWriter arrowWriter,
            AbstractPagedOutputView outputView) {
        return new MemoryLogRecordsArrowBuilder(
                baseLogOffset, schemaId, magic, arrowWriter, outputView, false, null);
    }

    @VisibleForTesting
    public static MemoryLogRecordsArrowBuilder builder(
            long baseLogOffset,
            byte magic,
            int schemaId,
            ArrowWriter arrowWriter,
            AbstractPagedOutputView outputView,
            boolean appendOnly) {
        return new MemoryLogRecordsArrowBuilder(
                baseLogOffset, schemaId, magic, arrowWriter, outputView, appendOnly, null);
    }

    /** Builder with limited write size and the memory segment used to serialize records. */
    public static MemoryLogRecordsArrowBuilder builder(
            int schemaId,
            ArrowWriter arrowWriter,
            AbstractPagedOutputView outputView,
            boolean appendOnly,
            LogRecordBatchStatisticsCollector statisticsCollector) {
        // Use V1 when statistics collector is provided, V0 otherwise
        byte magic = statisticsCollector != null ? LOG_MAGIC_VALUE_V1 : LOG_MAGIC_VALUE_V0;
        return new MemoryLogRecordsArrowBuilder(
                BUILDER_DEFAULT_OFFSET,
                schemaId,
                magic,
                arrowWriter,
                outputView,
                appendOnly,
                statisticsCollector);
    }

    /** Creates an Arrow batch with an explicit log format version. */
    public static MemoryLogRecordsArrowBuilder builder(
            int schemaId,
            ArrowWriter arrowWriter,
            AbstractPagedOutputView outputView,
            boolean appendOnly,
            @Nullable LogRecordBatchStatisticsCollector statisticsCollector,
            byte magic) {
        return new MemoryLogRecordsArrowBuilder(
                BUILDER_DEFAULT_OFFSET,
                schemaId,
                magic,
                arrowWriter,
                outputView,
                appendOnly,
                statisticsCollector);
    }

    public MultiBytesView build() throws IOException {
        if (aborted) {
            throw new IllegalStateException("Attempting to build an aborted record batch");
        }

        if (bytesView != null) {
            if (resetBatchHeader) {
                writeBatchHeader();
                resetBatchHeader = false;
            }
            return bytesView;
        }

        int headerSize = recordBatchHeaderSize(magic);
        recordCount = arrowWriter.getRecordsCount();

        // Everything after the header is written sequentially to pagedOutputView, so each part
        // may cross a page boundary: [header] [statistics (V1+)] [changeTypes] [arrow data]
        pagedOutputView.setPosition(headerSize);

        if (magic >= LOG_MAGIC_VALUE_V1 && statisticsCollector != null && recordCount > 0) {
            // Write statistics directly to pagedOutputView (no temp byte[])
            try {
                statisticsBytesLength = statisticsCollector.writeStatistics(pagedOutputView);
            } catch (Exception e) {
                LOG.error("Failed to serialize statistics for record batch", e);
                statisticsBytesLength = 0;
                // Rewind to undo any partial writes from writeStatistics().
                // This is safe because statistics data is typically small (a few hundred
                // bytes) and the first page is usually 1MB+, so no page boundary has
                // been crossed and setPosition() can rewind within the same page.
                pagedOutputView.setPosition(headerSize);
            }
        }

        changeTypeWriter.writeTo(pagedOutputView);

        // Use the no-position overload since pages may have advanced.
        arrowWriter.serializeToOutputView(pagedOutputView);

        if (systemStateBytes != null) {
            pagedOutputView.write(systemStateBytes);
            systemStateBytesLength = systemStateBytes.length;
        }

        // Reset the statistics collector for reuse
        if (statisticsCollector != null) {
            statisticsCollector.reset();
        }

        // Build MultiBytesView from contiguous pagedOutputView segments (zero-copy)
        bytesView =
                MultiBytesView.builder()
                        .addMemorySegmentByteViewList(pagedOutputView.getWrittenSegments())
                        .build();
        arrowWriter.recycle(writerEpoch);

        writeBatchHeader();

        return bytesView;
    }

    /** Check if the builder is full. */
    public boolean isFull() {
        return arrowWriter.isFull();
    }

    /**
     * Try to append a record to the builder. Return true if the record is appended successfully,
     * false if the builder is full.
     */
    public void append(ChangeType changeType, InternalRow row) throws Exception {
        if (aborted) {
            throw new IllegalStateException(
                    "Tried to append a record, but MemoryLogRecordsArrowBuilder has already been aborted");
        }

        if (isClosed) {
            throw new IllegalStateException(
                    "Tried to append a record, but MemoryLogRecordsArrowBuilder is closed for record appends");
        }
        if (appendOnly && changeType != ChangeType.APPEND_ONLY) {
            throw new IllegalArgumentException(
                    "Only append-only change type is allowed for append-only arrow log builder, but got "
                            + changeType);
        }

        arrowWriter.writeRow(row);
        if (!appendOnly) {
            changeTypeWriter.writeChangeType(changeType);
        }
        // Collect statistics for the row if enabled
        if (statisticsCollector != null) {
            statisticsCollector.processRow(row);
        }
        reCalculateSizeInBytes = true;
    }

    public long writerId() {
        return writerId;
    }

    public int batchSequence() {
        return batchSequence;
    }

    /** Sets the system-state trailer, consumed when this batch is built. */
    public void setSystemState(int systemRecordCount, byte[] systemStateBytes) {
        checkArgument(magic >= LOG_MAGIC_VALUE_V3, "System state requires V3.");
        checkArgument(
                !isClosed && !aborted && bytesView == null && systemStateBytesLength == 0,
                "Batch has already been built or closed.");
        checkArgument(
                systemRecordCount > 0 && systemStateBytes != null && systemStateBytes.length > 0,
                "Invalid system state.");
        this.systemRecordCount = systemRecordCount;
        this.systemStateBytes = systemStateBytes;
        reCalculateSizeInBytes = true;
    }

    public void setWriterState(long writerId, int batchBaseSequence) {
        // trigger to rewrite batch header when next build.
        this.resetBatchHeader = true;
        this.writerId = writerId;
        this.batchSequence = batchBaseSequence;
    }

    public void abort() {
        arrowWriter.recycle(writerEpoch);
        aborted = true;
    }

    public boolean isClosed() {
        return isClosed;
    }

    @Override
    public void close() throws Exception {
        if (aborted) {
            throw new IllegalStateException(
                    "Cannot close MemoryLogRecordsArrowBuilder as it has already been aborted");
        }

        if (isClosed) {
            return;
        }

        isClosed = true;

        // Build arrowBatch when batch close to recycle arrow writer.
        build();
    }

    public void recycleArrowWriter() {
        arrowWriter.recycle(writerEpoch);
    }

    public int estimatedSizeInBytes() {
        if (bytesView != null) {
            // accurate total size in bytes (compressed if compression is enabled)
            return bytesView.getBytesLength();
        }

        if (reCalculateSizeInBytes) {
            // make size in bytes up-to-date
            estimatedSizeInBytes =
                    recordBatchHeaderSize(magic)
                            + changeTypeWriter.sizeInBytes()
                            + arrowWriter.estimatedSizeInBytes();
            // For V1+, add estimated statistics size (placed between header and records)
            if (magic >= LOG_MAGIC_VALUE_V1 && statisticsCollector != null) {
                estimatedSizeInBytes += statisticsCollector.estimatedSizeInBytes();
            }
        }

        reCalculateSizeInBytes = false;
        return estimatedSizeInBytes + (systemStateBytes == null ? 0 : systemStateBytes.length);
    }

    // ----------------------- internal methods -------------------------------
    private void writeBatchHeader() throws IOException {
        // pagedOutputView doesn't support seek to previous segment,
        // so we create a new output view on the first segment
        MemorySegmentOutputView outputView = new MemorySegmentOutputView(firstSegment);
        outputView.setPosition(0);
        // update header.
        outputView.writeLong(baseLogOffset);
        outputView.writeInt(bytesView.getBytesLength() - BASE_OFFSET_LENGTH - LENGTH_LENGTH);
        outputView.writeByte(magic);

        // write empty timestamp which will be overridden on server side
        outputView.writeLong(0);

        // write empty leaderEpoch which will be overridden on server side
        if (magic >= LOG_MAGIC_VALUE_V2) {
            outputView.writeInt(NO_LEADER_EPOCH);
        }

        // write empty crc first.
        outputView.writeUnsignedInt(0);
        // write schema id
        outputView.writeShort((short) schemaId);

        // write attributes (appendOnly flag)
        byte attributes = 0;
        if (appendOnly) {
            attributes |= 0x01; // set appendOnly flag
        }

        outputView.writeByte(attributes);

        // write lastOffsetDelta
        int totalOffsets = Math.addExact(recordCount, systemRecordCount);
        if (totalOffsets > 0) {
            outputView.writeInt(totalOffsets - 1);
        } else {
            // If there is no record, we write 0 for field lastOffsetDelta, see the comments about
            // the field 'lastOffsetDelta' in DefaultLogRecordBatch.
            outputView.writeInt(0);
        }
        outputView.writeLong(writerId);
        outputView.writeInt(batchSequence);
        outputView.writeInt(recordCount);

        // For V1+, write statistics length
        if (magic >= LOG_MAGIC_VALUE_V1) {
            outputView.writeInt(statisticsBytesLength);
        }

        if (magic >= LOG_MAGIC_VALUE_V3) {
            outputView.writeInt(systemStateBytesLength);
        }

        // Update crc - CRC covers from schemaId to end of the batch.
        // All data is contiguous in pagedOutputView, so we can compute CRC directly.
        long crc = Crc32C.compute(pagedOutputView.getWrittenSegments(), schemaIdOffset(magic));
        outputView.setPosition(crcOffset(magic));
        outputView.writeUnsignedInt(crc);
    }

    @VisibleForTesting
    int getWriteLimitInBytes() {
        return arrowWriter.getWriteLimitInBytes();
    }
}
