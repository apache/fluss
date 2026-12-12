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
import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.row.columnar.ColumnarRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.crc.Crc32C;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.apache.fluss.record.LogRecordBatchFormat.BASE_OFFSET_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.COMMIT_TIMESTAMP_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_LEADER_EPOCH;
import static org.apache.fluss.record.LogRecordBatchFormat.attributeOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.batchSequenceOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.lastOffsetDeltaOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.leaderEpochOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.recordsCountOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.statisticsDataOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.statisticsLengthOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.writeClientIdOffset;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * LogRecordBatch implementation for different magic version.
 *
 * <p>To learn more about the recordBatch format, see {@link LogRecordBatchFormat}. Supported
 * recordBatch format:
 *
 * <ul>
 *   <li>V0 => {@link LogRecordBatchFormat#LOG_MAGIC_VALUE_V0}
 *   <li>V1 => {@link LogRecordBatchFormat#LOG_MAGIC_VALUE_V1}
 *   <li>V2 => {@link LogRecordBatchFormat#LOG_MAGIC_VALUE_V2}
 * </ul>
 *
 * @since 0.1
 */
// TODO rename to MemoryLogRecordBatch
@PublicEvolving
public class DefaultLogRecordBatch implements LogRecordBatch {
    private static final Logger LOG = LoggerFactory.getLogger(DefaultLogRecordBatch.class);
    private static final String ARROW_ROW_COUNT_MISMATCH =
            "Arrow row count does not match log batch record count.";

    public static final byte APPEND_ONLY_FLAG_MASK = 0x01;

    private MemorySegment segment;
    private int position;
    private byte magic;
    @Nullable private MemorySegment payloadSegment;
    private int payloadPosition;
    private int payloadLength;

    // Cache for statistics to avoid repeated parsing
    private Optional<LogRecordBatchStatistics> cachedStatistics = null;

    public void pointTo(MemorySegment segment, int position) {
        this.segment = segment;
        this.position = position;
        this.magic = segment.get(position + MAGIC_OFFSET);
        this.payloadSegment = null;
        this.payloadPosition = 0;
        this.payloadLength = 0;
        // Reset cache when pointing to new memory segment
        this.cachedStatistics = null;
    }

    void pointToSplit(
            MemorySegment prefixSegment,
            int prefixPosition,
            MemorySegment payloadSegment,
            int payloadPosition,
            int payloadLength) {
        pointTo(prefixSegment, prefixPosition);
        this.payloadSegment = payloadSegment;
        this.payloadPosition = payloadPosition;
        this.payloadLength = payloadLength;
    }

    public void setBaseLogOffset(long baseLogOffset) {
        segment.putLong(position + BASE_OFFSET_OFFSET, baseLogOffset);
    }

    @Override
    public byte magic() {
        return magic;
    }

    @Override
    public long commitTimestamp() {
        return segment.getLong(position + COMMIT_TIMESTAMP_OFFSET);
    }

    public void setCommitTimestamp(long timestamp) {
        segment.putLong(position + COMMIT_TIMESTAMP_OFFSET, timestamp);
    }

    public void setLeaderEpoch(int leaderEpoch) {
        if (magic >= LOG_MAGIC_VALUE_V2) {
            segment.putInt(position + leaderEpochOffset(magic), leaderEpoch);
        } else {
            throw new UnsupportedOperationException(
                    "Set leader epoch is not supported for magic v" + magic + " record batch");
        }
    }

    @Override
    public long writerId() {
        return segment.getLong(position + writeClientIdOffset(magic));
    }

    @Override
    public int batchSequence() {
        return segment.getInt(position + batchSequenceOffset(magic));
    }

    @Override
    public int leaderEpoch() {
        if (magic >= LOG_MAGIC_VALUE_V2) {
            return segment.getInt(position + leaderEpochOffset(magic));
        } else {
            return NO_LEADER_EPOCH;
        }
    }

    @Override
    public void ensureValid() {
        int sizeInBytes = sizeInBytes();
        int headerSize = recordBatchHeaderSize(magic);
        if (sizeInBytes < headerSize) {
            throw new CorruptMessageException(
                    "Record batch is corrupt (the size "
                            + sizeInBytes
                            + " is smaller than the minimum allowed overhead "
                            + headerSize
                            + ")");
        }

        long storedCrc = checksum();
        long computedCrc = computeChecksum();
        if (storedCrc != computedCrc) {
            throw new CorruptMessageException(
                    "Record batch is corrupt (stored crc = "
                            + storedCrc
                            + ", computed crc = "
                            + computedCrc
                            + ")");
        }
    }

    @Override
    public boolean isValid() {
        return sizeInBytes() >= recordBatchHeaderSize(magic) && checksum() == computeChecksum();
    }

    private long computeChecksum() {
        int schemaOffset = schemaIdOffset(magic);
        if (payloadSegment != null) {
            return computeSplitChecksum(
                    segment.wrap(
                            position + schemaOffset, sizeInBytes() - payloadLength - schemaOffset),
                    payloadSegment.wrap(payloadPosition, payloadLength));
        }
        return Crc32C.compute(
                segment.wrap(position, sizeInBytes()), schemaOffset, sizeInBytes() - schemaOffset);
    }

    private static long computeSplitChecksum(ByteBuffer prefix, ByteBuffer payload) {
        return Crc32C.compute(
                new ByteBuffer[] {prefix, payload},
                new int[] {0, 0},
                new int[] {prefix.remaining(), payload.remaining()});
    }

    private byte attributes() {
        // note we're not using the byte of attributes now.
        return segment.get(attributeOffset(magic) + position);
    }

    @Override
    public long nextLogOffset() {
        return lastLogOffset() + 1;
    }

    @Override
    public long checksum() {
        return segment.getUnsignedInt(crcOffset(magic) + position);
    }

    @Override
    public short schemaId() {
        return segment.getShort(schemaIdOffset(magic) + position);
    }

    @Override
    public long baseLogOffset() {
        return segment.getLong(BASE_OFFSET_OFFSET + position);
    }

    @Override
    public long lastLogOffset() {
        return baseLogOffset() + lastOffsetDelta();
    }

    private int lastOffsetDelta() {
        return segment.getInt(lastOffsetDeltaOffset(magic) + position);
    }

    @Override
    public int sizeInBytes() {
        return LOG_OVERHEAD + segment.getInt(LENGTH_OFFSET + position);
    }

    @Override
    public int getRecordCount() {
        return segment.getInt(position + recordsCountOffset(magic));
    }

    public int getStatisticsLength() {
        if (magic < LOG_MAGIC_VALUE_V1) {
            return 0;
        }
        return segment.getInt(position + statisticsLengthOffset(magic));
    }

    @Override
    public CloseableIterator<LogRecord> records(ReadContext context) {
        if (getRecordCount() == 0) {
            checkArgument(
                    recordsDataOffset() == sizeInBytes(),
                    "Invalid payload length for a log batch with zero record count.");
            return CloseableIterator.emptyIterator();
        }

        int schemaId = schemaId();
        long timestamp = commitTimestamp();
        LogFormat logFormat = context.getLogFormat();

        switch (logFormat) {
            case ARROW:
                return columnRecordIterator(context.getArrowReadPlan(schemaId));
            case INDEXED:
                return rowRecordIterator(
                        context.getRowType(schemaId),
                        context.getOutputProjectedRow(schemaId),
                        timestamp);
            case COMPACTED:
                return compactedRowRecordIterator(
                        context.getRowType(schemaId),
                        context.getOutputProjectedRow(schemaId),
                        timestamp);
            default:
                throw new IllegalArgumentException("Unsupported log format: " + logFormat);
        }
    }

    @Override
    public ArrowBatchData loadArrowBatch(ReadContext context) {
        if (context.getLogFormat() != LogFormat.ARROW) {
            throw new UnsupportedOperationException(
                    "loadArrowBatch is only supported for ARROW log format.");
        }

        int schemaId = schemaId();
        checkArgument(
                context instanceof ArrowRecordBatchContext,
                "Arrow batch loading requires context to implement ArrowRecordBatchContext, but is %s.",
                context.getClass().getName());
        ArrowRecordBatchContext arrowRecordBatchContext = (ArrowRecordBatchContext) context;
        checkArgument(isAppendOnly(), "Arrow batch loading only supports append-only batches.");
        ArrowRecordBatchContext.UnshadedArrowBatchAccess batchAccess =
                arrowRecordBatchContext.createUnshadedArrowBatchAccess(schemaId);

        try {
            int recordsDataOffset = recordsDataOffset();
            int arrowOffset = position + recordsDataOffset;
            int arrowLength = sizeInBytes() - recordsDataOffset;
            batchAccess.loadArrowBatch(segment, arrowOffset, arrowLength);
            ArrowBatchData arrowBatchData =
                    batchAccess.createArrowBatchData(baseLogOffset(), commitTimestamp(), schemaId);
            batchAccess = null;
            if (arrowBatchData.getRecordCount() != getRecordCount()) {
                arrowBatchData.close();
                throw new IllegalArgumentException(ARROW_ROW_COUNT_MISMATCH);
            }
            return arrowBatchData;
        } catch (Throwable t) {
            IOUtils.closeQuietly(batchAccess);
            throw t;
        }
    }

    /** Adds change types to an append-only Arrow batch, dropping its original statistics. */
    @Internal
    public MemoryLogRecords withChangeTypeVector(byte[] changeTypes) {
        checkArgument(isAppendOnly(), "Expected an append-only Arrow batch");
        int headerSize = recordBatchHeaderSize(magic);
        int recordCount = getRecordCount();
        checkArgument(recordCount > 0, "Expected a non-empty Arrow batch");
        checkArgument(
                lastOffsetDelta() == recordCount - 1,
                "Expected dense offset delta matching record count");
        checkArgument(
                changeTypes != null && changeTypes.length == recordCount,
                "Expected one change-type entry per record");
        int oldRecordsOffset = recordsDataOffset();
        checkArgument(
                oldRecordsOffset >= headerSize && oldRecordsOffset <= sizeInBytes(),
                "Invalid records data offset");
        int arrowPayloadLength = sizeInBytes() - oldRecordsOffset;
        byte[] prefix = new byte[headerSize + changeTypes.length];
        segment.get(position, prefix, 0, headerSize);
        MemorySegment header = MemorySegment.wrap(prefix);
        header.put(attributeOffset(magic), (byte) (attributes() & ~APPEND_ONLY_FLAG_MASK));
        if (magic >= LOG_MAGIC_VALUE_V1) {
            header.putInt(statisticsLengthOffset(magic), 0);
        }
        System.arraycopy(changeTypes, 0, prefix, headerSize, changeTypes.length);
        header.putInt(LENGTH_OFFSET, prefix.length + arrowPayloadLength - LOG_OVERHEAD);
        int schemaOffset = schemaIdOffset(magic);
        int arrowPayloadPosition = position + oldRecordsOffset;
        header.putInt(
                crcOffset(magic),
                (int)
                        computeSplitChecksum(
                                header.wrap(schemaOffset, prefix.length - schemaOffset),
                                segment.wrap(arrowPayloadPosition, arrowPayloadLength)));
        return MemoryLogRecords.pointToSplitBatch(
                header, 0, prefix.length, segment, arrowPayloadPosition, arrowPayloadLength);
    }

    /** Creates a header-only batch that preserves writer state and occupies one log offset. */
    @Internal
    public DefaultLogRecordBatch toEmptyRecordBatch() {
        int headerSize = recordBatchHeaderSize(magic);
        byte[] bytes = new byte[headerSize];
        segment.get(position, bytes, 0, headerSize);
        MemorySegment header = MemorySegment.wrap(bytes);
        header.putLong(BASE_OFFSET_OFFSET, 0L);
        header.putLong(COMMIT_TIMESTAMP_OFFSET, 0L);
        header.put(attributeOffset(magic), (byte) 0);
        header.putInt(lastOffsetDeltaOffset(magic), 0);
        header.putInt(recordsCountOffset(magic), 0);
        if (magic >= LOG_MAGIC_VALUE_V1) {
            header.putInt(statisticsLengthOffset(magic), 0);
        }
        finalizeHeader(bytes, magic);
        DefaultLogRecordBatch batch = new DefaultLogRecordBatch();
        batch.pointTo(header, 0);
        return batch;
    }

    /** Returns a view of this batch as a single set of records. */
    @Internal
    public MemoryLogRecords toMemoryLogRecords() {
        if (payloadSegment != null) {
            return MemoryLogRecords.pointToSplitBatch(
                    segment,
                    position,
                    sizeInBytes() - payloadLength,
                    payloadSegment,
                    payloadPosition,
                    payloadLength);
        }
        return MemoryLogRecords.pointToMemory(segment, position, sizeInBytes());
    }

    private static void finalizeHeader(byte[] bytes, byte magic) {
        MemorySegment header = MemorySegment.wrap(bytes);
        header.putInt(LENGTH_OFFSET, bytes.length - LOG_OVERHEAD);
        int schemaOffset = schemaIdOffset(magic);
        header.putInt(
                crcOffset(magic),
                (int) Crc32C.compute(bytes, schemaOffset, bytes.length - schemaOffset));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        DefaultLogRecordBatch that = (DefaultLogRecordBatch) o;
        int sizeInBytes = sizeInBytes();
        if (sizeInBytes != that.sizeInBytes()) {
            return false;
        }
        if (payloadSegment == null) {
            return that.payloadSegment == null
                    ? segment.equalTo(that.segment, position, that.position, sizeInBytes)
                    : that.equals(this);
        }
        int prefixLength = sizeInBytes - payloadLength;
        if (that.payloadSegment != null && payloadLength != that.payloadLength) {
            return false;
        }
        return segment.equalTo(that.segment, position, that.position, prefixLength)
                && (that.payloadSegment == null
                        ? payloadSegment.equalTo(
                                that.segment,
                                payloadPosition,
                                that.position + prefixLength,
                                payloadLength)
                        : payloadSegment.equalTo(
                                that.payloadSegment,
                                payloadPosition,
                                that.payloadPosition,
                                payloadLength));
    }

    @Override
    public int hashCode() {
        return 31 * Long.hashCode(baseLogOffset()) + (int) checksum();
    }

    private CloseableIterator<LogRecord> rowRecordIterator(
            RowType rowType, @Nullable ProjectedRow outputProjection, long timestamp) {
        DataType[] fieldTypes = rowType.getChildren().toArray(new DataType[0]);
        return new LogRecordIterator() {
            int position = DefaultLogRecordBatch.this.position + recordsDataOffset();
            int rowId = 0;

            @Override
            protected LogRecord readNext(long baseOffset) {
                IndexedLogRecord logRecord =
                        IndexedLogRecord.readFrom(
                                segment, position, baseOffset + rowId, timestamp, fieldTypes);
                rowId++;
                position += logRecord.getSizeInBytes();
                if (outputProjection == null) {
                    return logRecord;
                } else {
                    // apply projection
                    return new GenericRecord(
                            logRecord.logOffset(),
                            logRecord.timestamp(),
                            logRecord.getChangeType(),
                            outputProjection.replaceRow(logRecord.getRow()));
                }
            }

            @Override
            protected boolean ensureNoneRemaining() {
                return true;
            }

            @Override
            public void close() {}
        };
    }

    private CloseableIterator<LogRecord> compactedRowRecordIterator(
            RowType rowType, @Nullable ProjectedRow outputProjection, long timestamp) {
        DataType[] fieldTypes = rowType.getChildren().toArray(new DataType[0]);
        return new LogRecordIterator() {
            int position = DefaultLogRecordBatch.this.position + recordsDataOffset();
            int rowId = 0;

            @Override
            protected LogRecord readNext(long baseOffset) {
                CompactedLogRecord logRecord =
                        CompactedLogRecord.readFrom(
                                segment, position, baseOffset + rowId, timestamp, fieldTypes);
                rowId++;
                position += logRecord.getSizeInBytes();
                if (outputProjection == null) {
                    return logRecord;
                } else {
                    return new GenericRecord(
                            logRecord.logOffset(),
                            logRecord.timestamp(),
                            logRecord.getChangeType(),
                            outputProjection.replaceRow(logRecord.getRow()));
                }
            }

            @Override
            protected boolean ensureNoneRemaining() {
                return true;
            }

            @Override
            public void close() {}
        };
    }

    private CloseableIterator<LogRecord> columnRecordIterator(ArrowReadPlan plan) {
        boolean isAppendOnly = isAppendOnly();
        int recordsDataOffset = recordsDataOffset();
        if (isAppendOnly) {
            // append only batch, no change type vector,
            // the start of the arrow data is the beginning of the batch records
            int arrowOffset = position + recordsDataOffset;
            int arrowLength = sizeInBytes() - recordsDataOffset;
            ArrowReader reader = plan.load(segment, arrowOffset, arrowLength);
            return columnRecordIterator(plan, reader, null);
        } else {
            // with change type, decode the change type vector first,
            // the arrow data starts after the change type vector
            int changeTypeOffset = position + recordsDataOffset;
            ChangeTypeVector changeTypeVector =
                    new ChangeTypeVector(segment, changeTypeOffset, getRecordCount());
            ArrowReader reader =
                    payloadSegment != null
                            ? plan.load(payloadSegment, payloadPosition, payloadLength)
                            : plan.load(
                                    segment,
                                    changeTypeOffset + changeTypeVector.sizeInBytes(),
                                    sizeInBytes()
                                            - recordsDataOffset
                                            - changeTypeVector.sizeInBytes());
            return columnRecordIterator(plan, reader, changeTypeVector);
        }
    }

    /** Creates an iterator from already loaded Arrow data and this batch's header. */
    CloseableIterator<LogRecord> columnRecordIterator(
            ArrowReadPlan plan, ArrowReader reader, @Nullable ChangeTypeVector changeTypes) {
        if (reader.getRowCount() != getRecordCount()) {
            plan.clear();
            throw new IllegalArgumentException(ARROW_ROW_COUNT_MISMATCH);
        }
        return new ArrowLogRecordIterator(
                plan, reader, commitTimestamp(), plan.createOutputRow(), changeTypes);
    }

    /** Returns whether the batch uses append-only encoding. */
    @Internal
    public boolean isAppendOnly() {
        return (attributes() & APPEND_ONLY_FLAG_MASK) > 0;
    }

    /** The basic implementation for Arrow log record iterator. */
    private final class ArrowLogRecordIterator extends LogRecordIterator {
        private final ArrowReadPlan plan;
        private final ArrowReader reader;
        private final long timestamp;
        private int rowId = 0;
        @Nullable private final ProjectedRow outputProjection;
        @Nullable private final ChangeTypeVector changeTypes;

        private ArrowLogRecordIterator(
                ArrowReadPlan plan,
                ArrowReader reader,
                long timestamp,
                @Nullable ProjectedRow outputProjection,
                @Nullable ChangeTypeVector changeTypes) {
            this.plan = plan;
            this.reader = reader;
            this.timestamp = timestamp;
            this.outputProjection = outputProjection;
            this.changeTypes = changeTypes;
        }

        private void advanceToNextValidRow() {
            while (rowId < reader.getRowCount()
                    && changeTypes != null
                    && changeTypes.isSkipped(rowId)) {
                rowId++;
            }
        }

        @Override
        public boolean hasNext() {
            advanceToNextValidRow();
            return rowId < reader.getRowCount();
        }

        @Override
        protected LogRecord readNext(long baseOffset) {
            advanceToNextValidRow();
            if (rowId >= reader.getRowCount()) {
                throw new NoSuchElementException();
            }
            ColumnarRow originalRow = reader.read(rowId);
            LogRecord record =
                    new GenericRecord(
                            baseOffset + rowId,
                            timestamp,
                            changeTypes == null
                                    ? ChangeType.APPEND_ONLY
                                    : changeTypes.getChangeType(rowId),
                            outputProjection == null
                                    ? originalRow
                                    : outputProjection.replaceRow(originalRow));
            rowId++;
            return record;
        }

        @Override
        protected boolean ensureNoneRemaining() {
            return true;
        }

        @Override
        public void close() {
            // Clear old buffers before the next batch load to avoid temporary
            // duplication of buffers (old + new) during loadFieldBuffers.
            plan.clear();
        }
    }

    /** Default log record iterator. */
    private abstract class LogRecordIterator implements CloseableIterator<LogRecord> {
        private final long baseOffset;
        private final int numRecords;
        private int readRecords = 0;

        public LogRecordIterator() {
            this.baseOffset = baseLogOffset();
            int numRecords = getRecordCount();
            if (numRecords < 0) {
                throw new IllegalArgumentException(
                        "Found invalid record count "
                                + numRecords
                                + " in magic v"
                                + magic
                                + " batch");
            }
            this.numRecords = numRecords;
        }

        @Override
        public boolean hasNext() {
            return readRecords < numRecords;
        }

        @Override
        public LogRecord next() {
            if (readRecords >= numRecords) {
                throw new NoSuchElementException();
            }

            readRecords++;
            LogRecord rec = readNext(baseOffset);
            if (readRecords == numRecords) {
                // Validate that the actual size of the batch is equal to declared size
                // by checking that after reading declared number of items, there no items left
                // (overflow case, i.e. reading past buffer end is checked elsewhere).
                if (!ensureNoneRemaining()) {
                    throw new IllegalArgumentException(
                            "Incorrect declared batch size, records still remaining in file");
                }
            }
            return rec;
        }

        protected abstract LogRecord readNext(long baseOffset);

        protected abstract boolean ensureNoneRemaining();

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }
    }

    @Override
    public Optional<LogRecordBatchStatistics> getStatistics(ReadContext context) {
        if (context == null) {
            return Optional.empty();
        }

        if (cachedStatistics != null) {
            return cachedStatistics;
        }

        cachedStatistics = parseStatistics(context);
        return cachedStatistics;
    }

    private Optional<LogRecordBatchStatistics> parseStatistics(ReadContext context) {
        try {
            if (magic < LOG_MAGIC_VALUE_V1) {
                return Optional.empty();
            }

            int statisticsLength = segment.getInt(position + statisticsLengthOffset(magic));
            if (statisticsLength == 0) {
                return Optional.empty();
            }

            RowType rowType = context.getRowType(schemaId());
            if (rowType == null) {
                LOG.debug("Skipping statistics parsing: schema {} not found", schemaId());
                return Optional.empty();
            }

            int statsDataOffset = statisticsDataOffset(magic);
            LogRecordBatchStatistics statistics =
                    LogRecordBatchStatisticsParser.parseStatistics(
                            segment, position + statsDataOffset, rowType, schemaId());
            return Optional.ofNullable(statistics);
        } catch (Exception e) {
            LOG.warn("Failed to parse statistics", e);
            return Optional.empty();
        }
    }

    /**
     * Get the offset where records data starts, relative to the batch start. For V1+, records start
     * after the fixed header + statistics data. For V0, records start right after the header.
     */
    private int recordsDataOffset() {
        int headerSize = recordBatchHeaderSize(magic);
        if (magic >= LOG_MAGIC_VALUE_V1) {
            int statsLength = segment.getInt(position + statisticsLengthOffset(magic));
            return headerSize + statsLength;
        }
        return headerSize;
    }

    // -----------------------------------------------------------------------
    // Methods for testing only
    // -----------------------------------------------------------------------

    @VisibleForTesting
    MemorySegment segment() {
        return segment;
    }

    @VisibleForTesting
    int position() {
        return position;
    }
}
