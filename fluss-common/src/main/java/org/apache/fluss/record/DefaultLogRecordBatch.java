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
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.row.columnar.ColumnarRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.MurmurHashUtils;
import org.apache.fluss.utils.crc.Crc32C;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.apache.fluss.record.LogRecordBatchFormat.BASE_OFFSET_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.COMMIT_TIMESTAMP_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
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
    @Nullable private List<MemorySegmentBytesView> batchSegments;

    // Cache for statistics to avoid repeated parsing
    private Optional<LogRecordBatchStatistics> cachedStatistics = null;

    public void pointTo(MemorySegment segment, int position) {
        this.segment = segment;
        this.position = position;
        this.magic = segment.get(position + MAGIC_OFFSET);
        this.batchSegments = null;
        // Reset cache when pointing to new memory segment
        this.cachedStatistics = null;
    }

    static DefaultLogRecordBatch pointToBatchSegments(List<MemorySegmentBytesView> segments) {
        DefaultLogRecordBatch batch = new DefaultLogRecordBatch();
        MemorySegmentBytesView header = segments.get(0);
        batch.pointTo(header.getMemorySegment(), header.getPosition());
        batch.batchSegments = segments;
        return batch;
    }

    private DefaultLogRecordBatch contiguousBatch() {
        DefaultLogRecordBatch batch = new DefaultLogRecordBatch();
        batch.pointTo(MemoryLogRecords.copyBatchSegments(batchSegments, sizeInBytes()), 0);
        return batch;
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
        int schemaIdOffset = schemaIdOffset(magic);
        if (batchSegments != null) {
            return Crc32C.compute(batchSegments, schemaIdOffset);
        }
        ByteBuffer buffer = segment.wrap(position, sizeInBytes());
        return Crc32C.compute(buffer, schemaIdOffset, sizeInBytes() - schemaIdOffset);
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

    @Override
    public int validRecordCount(LogFormat logFormat) {
        int recordCount = getRecordCount();
        if (recordCount == 0 || logFormat != LogFormat.ARROW || isAppendOnly()) {
            return recordCount;
        }
        if (batchSegments != null) {
            return contiguousBatch().validRecordCount(logFormat);
        }
        return new ChangeTypeVector(segment, position + recordsDataOffset(), recordCount)
                .countValidRecords();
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

        if (batchSegments != null) {
            return contiguousBatch().records(context);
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
        if (batchSegments != null) {
            return contiguousBatch().loadArrowBatch(context);
        }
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

    /**
     * Adds a change-type vector to a non-empty append-only Arrow batch without re-encoding its IPC
     * payload. Drops statistics because they describe the original, unfiltered rows. The source
     * payload must remain readable until the synchronous WAL append finishes.
     */
    @Internal
    public MemoryLogRecords withChangeTypeVector(byte[] changeTypes) {
        checkArgument(isAppendOnly(), "Expected an append-only Arrow batch");
        validateSupportedMagic(magic);
        int recordCount = getRecordCount();
        checkArgument(recordCount > 0, "Expected a non-empty Arrow batch");
        checkArgument(
                lastLogOffset() - baseLogOffset() == (long) recordCount - 1,
                "Expected dense offset delta matching record count");
        checkArgument(
                changeTypes != null && changeTypes.length == recordCount,
                "Expected one change-type entry per record");
        if (batchSegments != null) {
            return contiguousBatch().withChangeTypeVector(changeTypes);
        }
        int headerSize = recordBatchHeaderSize(magic);
        int oldRecordsOffset = recordsDataOffset();
        checkArgument(
                oldRecordsOffset >= headerSize && oldRecordsOffset <= sizeInBytes(),
                "Invalid records data offset");
        int arrowPayloadLength = sizeInBytes() - oldRecordsOffset;
        byte[] prefix = new byte[Math.addExact(headerSize, changeTypes.length)];
        segment.get(position, prefix, 0, headerSize);
        MemorySegment header = MemorySegment.wrap(prefix);
        if (magic >= LOG_MAGIC_VALUE_V1) {
            header.putInt(statisticsLengthOffset(magic), 0);
        }
        System.arraycopy(changeTypes, 0, prefix, headerSize, changeTypes.length);
        header.put(attributeOffset(magic), (byte) (attributes() & ~APPEND_ONLY_FLAG_MASK));
        header.putInt(
                LENGTH_OFFSET, Math.addExact(prefix.length, arrowPayloadLength) - LOG_OVERHEAD);
        List<MemorySegmentBytesView> segments =
                Arrays.asList(
                        new MemorySegmentBytesView(header, 0, prefix.length),
                        new MemorySegmentBytesView(
                                segment, position + oldRecordsOffset, arrowPayloadLength));
        header.putInt(crcOffset(magic), (int) Crc32C.compute(segments, schemaIdOffset(magic)));
        return MemoryLogRecords.pointToSingleBatch(segments);
    }

    /** Creates a header-only batch that preserves writer state and occupies one log offset. */
    @Internal
    public static MemoryLogRecords emptyControlBatch(
            byte magic, short schemaId, long writerId, int batchSequence) {
        validateSupportedMagic(magic);
        int headerSize = recordBatchHeaderSize(magic);
        MemorySegment segment = MemorySegment.allocateHeapMemory(headerSize);
        segment.putLong(BASE_OFFSET_OFFSET, 0L);
        segment.putInt(LENGTH_OFFSET, headerSize - LOG_OVERHEAD);
        segment.put(MAGIC_OFFSET, magic);
        segment.putLong(COMMIT_TIMESTAMP_OFFSET, 0L);
        if (magic >= LOG_MAGIC_VALUE_V2) {
            segment.putInt(leaderEpochOffset(magic), NO_LEADER_EPOCH);
        }
        int schemaOffset = schemaIdOffset(magic);
        segment.putShort(schemaOffset, schemaId);
        segment.put(attributeOffset(magic), (byte) 0);
        segment.putInt(lastOffsetDeltaOffset(magic), 0);
        segment.putLong(writeClientIdOffset(magic), writerId);
        segment.putInt(batchSequenceOffset(magic), batchSequence);
        segment.putInt(recordsCountOffset(magic), 0);
        if (magic >= LOG_MAGIC_VALUE_V1) {
            segment.putInt(statisticsLengthOffset(magic), 0);
        }
        int crc =
                (int)
                        Crc32C.compute(
                                segment.wrap(0, headerSize),
                                schemaOffset,
                                headerSize - schemaOffset);
        segment.putInt(crcOffset(magic), crc);
        return MemoryLogRecords.pointToMemory(segment, 0, headerSize);
    }

    private static void validateSupportedMagic(byte magic) {
        checkArgument(
                magic >= LOG_MAGIC_VALUE_V0 && magic <= LOG_MAGIC_VALUE_V2,
                "Unsupported log batch magic: %s",
                magic);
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
        int size = sizeInBytes();
        if (size != that.sizeInBytes()) {
            return false;
        }
        DefaultLogRecordBatch left = batchSegments == null ? this : contiguousBatch();
        DefaultLogRecordBatch right = that.batchSegments == null ? that : that.contiguousBatch();
        return left.segment.equalTo(right.segment, left.position, right.position, size);
    }

    @Override
    public int hashCode() {
        return batchSegments == null
                ? MurmurHashUtils.hashBytes(segment, position, sizeInBytes())
                : contiguousBatch().hashCode();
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
            int arrowOffset = changeTypeOffset + changeTypeVector.sizeInBytes();
            int arrowLength = sizeInBytes() - recordsDataOffset - changeTypeVector.sizeInBytes();
            ArrowReader reader = plan.load(segment, arrowOffset, arrowLength);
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
                baseLogOffset(), plan, reader, commitTimestamp(), changeTypes);
    }

    /** Returns whether the batch uses append-only encoding. */
    @Internal
    public boolean isAppendOnly() {
        return (attributes() & APPEND_ONLY_FLAG_MASK) > 0;
    }

    /** Iterates over retained Arrow rows using their physical slot offsets. */
    private static final class ArrowLogRecordIterator implements CloseableIterator<LogRecord> {
        private final long baseOffset;
        private final ArrowReadPlan plan;
        private final ArrowReader reader;
        private final long timestamp;
        private final int rowCount;
        @Nullable private final ChangeTypeVector changeTypes;
        @Nullable private final ProjectedRow outputProjection;
        private int rowId;

        private ArrowLogRecordIterator(
                long baseOffset,
                ArrowReadPlan plan,
                ArrowReader reader,
                long timestamp,
                @Nullable ChangeTypeVector changeTypes) {
            this.baseOffset = baseOffset;
            this.plan = plan;
            this.reader = reader;
            this.timestamp = timestamp;
            this.rowCount = reader.getRowCount();
            this.changeTypes = changeTypes;
            this.outputProjection = plan.createOutputRow();
            advanceToNextValidRow();
        }

        private void advanceToNextValidRow() {
            while (rowId < rowCount && changeTypes != null && changeTypes.isSkipped(rowId)) {
                rowId++;
            }
        }

        @Override
        public boolean hasNext() {
            return rowId < rowCount;
        }

        @Override
        public LogRecord next() {
            if (!hasNext()) {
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
            advanceToNextValidRow();
            return record;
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
            if (statisticsLength > 0 && batchSegments != null) {
                return contiguousBatch().parseStatistics(context);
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
