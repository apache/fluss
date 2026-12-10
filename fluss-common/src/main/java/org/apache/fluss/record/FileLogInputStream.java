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

import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.FileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.util.Objects;
import java.util.Optional;

import static org.apache.fluss.record.LogRecordBatchFormat.BASE_OFFSET_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.HEADER_SIZE_UP_TO_MAGIC;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_LENGTH;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/** A log input stream which is backed by a {@link FileChannel}. */
public class FileLogInputStream
        implements LogInputStream<FileLogInputStream.FileChannelLogRecordBatch> {
    private static final Logger LOG = LoggerFactory.getLogger(FileLogInputStream.class);

    private int position;
    private final int end;
    private final FileLogRecords fileRecords;
    private final ByteBuffer logHeaderBuffer = ByteBuffer.allocate(HEADER_SIZE_UP_TO_MAGIC);

    /** Create a new log input stream over the FileChannel. */
    FileLogInputStream(FileLogRecords records, int start, int end) {
        this.fileRecords = records;
        this.position = start;
        this.end = end;
        this.logHeaderBuffer.order(ByteOrder.LITTLE_ENDIAN);
    }

    @Override
    public FileChannelLogRecordBatch nextBatch() throws IOException {
        int remaining = end - position;
        if (remaining < LOG_OVERHEAD) {
            return null;
        }

        logHeaderBuffer.clear();
        logHeaderBuffer.limit(Math.min(remaining, HEADER_SIZE_UP_TO_MAGIC));
        FileUtils.readFullyOrFail(fileRecords.channel(), logHeaderBuffer, position, "log header");

        long offset = logHeaderBuffer.getLong(BASE_OFFSET_OFFSET);
        int length = logHeaderBuffer.getInt(LENGTH_OFFSET);

        if (length < MAGIC_LENGTH) {
            throw new CorruptMessageException("Invalid log batch length " + length);
        }
        if (length > remaining - LOG_OVERHEAD) {
            return null;
        }

        byte magic = logHeaderBuffer.get(MAGIC_OFFSET);
        FileChannelLogRecordBatch batch =
                new FileChannelLogRecordBatch(offset, magic, fileRecords, position, length);

        position += batch.sizeInBytes();
        return batch;
    }

    /**
     * Log entry backed by an underlying FileChannel. This allows iteration over the record batches
     * without needing to read the record data into memory until it is needed. The downside is that
     * entries will generally no longer be readable when the underlying channel is closed.
     */
    public static class FileChannelLogRecordBatch implements LogRecordBatch {
        protected final long offset;
        protected final byte magic;
        protected final FileLogRecords fileRecords;
        protected final int position;
        protected final int batchSize;

        private DefaultLogRecordBatch fullBatch;
        private DefaultLogRecordBatch batchHeader;

        // Cache for statistics to avoid repeated parsing
        private Optional<LogRecordBatchStatistics> cachedStatistics = null;

        FileChannelLogRecordBatch(
                long offset, byte magic, FileLogRecords fileRecords, int position, int batchSize) {
            this.offset = offset;
            this.magic = magic;
            this.fileRecords = fileRecords;
            this.position = position;
            this.batchSize = batchSize;
        }

        @Override
        public long checksum() {
            return loadBatchHeader().checksum();
        }

        @Override
        public short schemaId() {
            return loadBatchHeader().schemaId();
        }

        @Override
        public int getSystemStateLength() {
            return magic < LogRecordBatchFormat.LOG_MAGIC_VALUE_V3
                    ? 0
                    : loadBatchHeader().getSystemStateLength();
        }

        @Override
        public byte[] systemStateBytes() {
            if (fullBatch != null) {
                return fullBatch.systemStateBytes();
            }
            int length = getSystemStateLength();
            if (length == 0) {
                return null;
            }
            checkArgument(
                    length > 0 && length <= sizeInBytes() - headerSize(),
                    "Invalid system state length: %s",
                    length);
            return loadByteBufferWithSize(length, position + sizeInBytes() - length, "system state")
                    .array();
        }

        @Override
        public long baseLogOffset() {
            return offset;
        }

        public int position() {
            return position;
        }

        @Override
        public byte magic() {
            return magic;
        }

        @Override
        public long commitTimestamp() {
            return loadBatchHeader().commitTimestamp();
        }

        @Override
        public long nextLogOffset() {
            return lastLogOffset() + 1;
        }

        @Override
        public long writerId() {
            return loadBatchHeader().writerId();
        }

        @Override
        public int batchSequence() {
            return loadBatchHeader().batchSequence();
        }

        @Override
        public int leaderEpoch() {
            return loadBatchHeader().leaderEpoch();
        }

        @Override
        public long lastLogOffset() {
            return loadBatchHeader().lastLogOffset();
        }

        @Override
        public int getRecordCount() {
            return loadBatchHeader().getRecordCount();
        }

        @Override
        public CloseableIterator<LogRecord> records(ReadContext context) {
            // CRC validation is the caller's responsibility and loads fullBatch before iteration.
            // Reuse that data when available; otherwise avoid reading unselected Arrow buffers.
            if (fullBatch == null && context.getLogFormat() == LogFormat.ARROW) {
                checkArgument(
                        sizeInBytes() >= headerSize(), "Log batch is smaller than its header.");
                DefaultLogRecordBatch header = loadBatchHeader();
                if (header.getRecordCount() == 0) {
                    return header.records(context);
                }
                ArrowReadPlan plan = context.getArrowReadPlan(header.schemaId());
                if (plan.isProjected()) {
                    return projectedRecords(header, plan);
                }
            }
            return loadFullBatch().records(context);
        }

        private CloseableIterator<LogRecord> projectedRecords(
                DefaultLogRecordBatch header, ArrowReadPlan plan) {
            int statisticsLength = header.getStatisticsLength();
            checkArgument(
                    statisticsLength >= 0 && statisticsLength <= sizeInBytes() - headerSize(),
                    "Invalid statistics length: %s.",
                    statisticsLength);
            int systemStateLength = getSystemStateLength();
            checkArgument(
                    systemStateLength >= 0
                            && systemStateLength <= sizeInBytes() - headerSize() - statisticsLength,
                    "Invalid system state length: %s.",
                    systemStateLength);
            int recordsEnd = sizeInBytes() - systemStateLength;
            int recordsOffset = headerSize() + statisticsLength;
            int recordCount = header.getRecordCount();
            checkArgument(recordCount >= 0, "Invalid record count: %s.", recordCount);
            ChangeTypeVector changeTypes = null;
            if (!header.isAppendOnly()) {
                checkArgument(
                        recordCount <= recordsEnd - recordsOffset,
                        "Change type vector exceeds batch size.");
                ByteBuffer buffer =
                        loadByteBufferWithSize(
                                recordCount, position + recordsOffset, "change type vector");
                changeTypes =
                        new ChangeTypeVector(MemorySegment.wrap(buffer.array()), 0, recordCount);
                recordsOffset += recordCount;
            }
            ArrowReader reader =
                    plan.load(
                            fileRecords.channel(),
                            (long) position + recordsOffset,
                            recordsEnd - recordsOffset);
            return header.columnRecordIterator(plan, reader, changeTypes);
        }

        @Override
        public ArrowBatchData loadArrowBatch(ReadContext context) {
            return loadFullBatch().loadArrowBatch(context);
        }

        @Override
        public boolean isValid() {
            return loadFullBatch().isValid();
        }

        @Override
        public void ensureValid() {
            loadFullBatch().ensureValid();
        }

        @Override
        public int sizeInBytes() {
            return LOG_OVERHEAD + batchSize;
        }

        private DefaultLogRecordBatch toMemoryRecordBatch(ByteBuffer buffer) {
            DefaultLogRecordBatch records = new DefaultLogRecordBatch();
            records.pointTo(MemorySegment.wrap(buffer.array()), 0);
            return records;
        }

        private int headerSize() {
            return recordBatchHeaderSize(magic);
        }

        protected LogRecordBatch loadFullBatch() {
            if (fullBatch == null) {
                batchHeader = null;
                fullBatch = loadBatchWithSize(sizeInBytes(), "full record batch");
            }
            return fullBatch;
        }

        protected DefaultLogRecordBatch loadBatchHeader() {
            if (fullBatch != null) {
                return fullBatch;
            }

            if (batchHeader == null) {
                batchHeader = loadBatchWithSize(headerSize(), "record batch header");
            }

            return batchHeader;
        }

        protected ByteBuffer loadByteBufferWithSize(int size, int position, String description) {
            FileChannel channel = fileRecords.channel();
            try {
                return FileUtils.loadByteBufferFromFile(channel, size, position, description);
            } catch (IOException e) {
                throw new FlussRuntimeException(
                        "Failed to load record batch at position "
                                + position
                                + " from "
                                + fileRecords,
                        e);
            }
        }

        private DefaultLogRecordBatch loadBatchWithSize(int size, String description) {
            ByteBuffer buffer = loadByteBufferWithSize(size, position, description);
            return toMemoryRecordBatch(buffer);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }

            FileChannelLogRecordBatch that = (FileChannelLogRecordBatch) o;

            FileChannel channel = fileRecords == null ? null : fileRecords.channel();
            FileChannel thatChannel = that.fileRecords == null ? null : that.fileRecords.channel();

            return offset == that.offset
                    && position == that.position
                    && batchSize == that.batchSize
                    && Objects.equals(channel, thatChannel);
        }

        @Override
        public int hashCode() {
            FileChannel channel = fileRecords == null ? null : fileRecords.channel();

            int result = Long.hashCode(offset);
            result = 31 * result + (channel != null ? channel.hashCode() : 0);
            result = 31 * result + position;
            result = 31 * result + batchSize;
            return result;
        }

        @Override
        public String toString() {
            return "FileChannelLogRecordBatch(magic: "
                    + magic
                    + ", offset: "
                    + offset
                    + ", size: "
                    + batchSize
                    + ")";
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
            if (magic < LogRecordBatchFormat.LOG_MAGIC_VALUE_V1) {
                return Optional.empty();
            }

            try {
                RowType rowType = context.getRowType(schemaId());
                if (rowType == null) {
                    return Optional.empty();
                }

                DefaultLogRecordBatch header = loadBatchHeader();
                int statisticsLength = header.getStatisticsLength();
                if (statisticsLength == 0) {
                    return Optional.empty();
                }

                int statsDataOffset = LogRecordBatchFormat.statisticsDataOffset(magic);
                ByteBuffer statisticsData =
                        loadByteBufferWithSize(
                                statisticsLength, position + statsDataOffset, "statistics");

                LogRecordBatchStatistics parsedStatistics =
                        LogRecordBatchStatisticsParser.parseStatistics(
                                statisticsData.array(), rowType, schemaId());
                return Optional.ofNullable(parsedStatistics);
            } catch (Exception e) {
                LOG.error("Failed to load statistics for record batch at position {}", position, e);
                return Optional.empty();
            }
        }
    }
}
