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
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.memory.AbstractPagedOutputView;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.MemorySegmentOutputView;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.utils.crc.Crc32C;

import javax.annotation.Nullable;

import java.io.IOException;

import static org.apache.fluss.record.DefaultKvRecordBatch.CRC_OFFSET;
import static org.apache.fluss.record.DefaultKvRecordBatch.LENGTH_LENGTH;
import static org.apache.fluss.record.DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.DefaultKvRecordBatch.SCHEMA_ID_OFFSET;
import static org.apache.fluss.record.KvRecordBatch.CURRENT_KV_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Builder for {@link DefaultKvRecordBatch} memory bytes. */
public class KvRecordBatchBuilder implements AutoCloseable {

    private final int schemaId;
    private final byte magic;
    // The max bytes can be appended.
    private final int writeLimit;
    private final AbstractPagedOutputView pagedOutputView;
    private final MemorySegment firstSegment;

    private BytesView builtBuffer = null;
    private long writerId;
    private int batchSequence;
    private int currentRecordNumber;
    private int sizeInBytes;
    private volatile boolean isClosed;
    private final KvFormat kvFormat;
    private final boolean hasMutationType;
    private boolean aborted = false;

    private KvRecordBatchBuilder(
            int schemaId,
            byte magic,
            int writeLimit,
            AbstractPagedOutputView pagedOutputView,
            KvFormat kvFormat,
            boolean hasMutationType) {
        checkArgument(
                schemaId <= Short.MAX_VALUE,
                "schemaId shouldn't be greater than the max value of short: " + Short.MAX_VALUE);
        this.schemaId = schemaId;
        this.magic = magic;
        this.writeLimit = writeLimit;
        this.pagedOutputView = pagedOutputView;
        this.firstSegment = pagedOutputView.getCurrentSegment();
        this.writerId = NO_WRITER_ID;
        this.batchSequence = NO_BATCH_SEQUENCE;
        this.currentRecordNumber = 0;
        this.isClosed = false;
        // We don't need to write header information while the builder creating,
        // we'll skip it first.
        pagedOutputView.setPosition(RECORD_BATCH_HEADER_SIZE);
        this.sizeInBytes = RECORD_BATCH_HEADER_SIZE;
        this.kvFormat = kvFormat;
        this.hasMutationType = hasMutationType;
    }

    public static KvRecordBatchBuilder builder(
            int schemaId, int writeLimit, AbstractPagedOutputView outputView, KvFormat kvFormat) {
        return builder(schemaId, writeLimit, outputView, kvFormat, false);
    }

    public static KvRecordBatchBuilder builder(
            int schemaId,
            int writeLimit,
            AbstractPagedOutputView outputView,
            KvFormat kvFormat,
            boolean hasMutationType) {
        return new KvRecordBatchBuilder(
                schemaId,
                CURRENT_KV_MAGIC_VALUE,
                writeLimit,
                outputView,
                kvFormat,
                hasMutationType);
    }

    /**
     * Check if we have room for a new record containing the given row. The record size is computed
     * according to whether this builder includes the extra MutationType byte.
     */
    public boolean hasRoomFor(byte[] key, @Nullable BinaryRow row) {
        int recordSize =
                hasMutationType
                        ? DefaultKvRecord.sizeOfWithMutationType(key, row)
                        : DefaultKvRecord.sizeOf(key, row);
        return sizeInBytes + recordSize <= writeLimit;
    }

    /**
     * Wrap a KvRecord with the given key, value and append the KvRecord to DefaultKvRecordBatch.
     * The mutation type is inferred from the row: {@link MutationType#DELETE} for a null row,
     * {@link MutationType#UPSERT} otherwise.
     *
     * @param key the key in the KvRecord to be appended
     * @param row the value in the KvRecord to be appended. If the value is null, it means the
     *     KvRecord is for delete the corresponding key.
     */
    public void append(byte[] key, @Nullable BinaryRow row) throws IOException {
        append(row == null ? MutationType.DELETE : MutationType.UPSERT, key, row);
    }

    /**
     * Append a KvRecord with an explicit {@link MutationType} to the batch. The record is written
     * according to the batch attributes. Builders with mutation types persist a per-record byte.
     * Builders without mutation types infer the operation from row nullability and only accept
     * {@link MutationType#UPSERT} and {@link MutationType#DELETE} consistent with the row.
     *
     * @param mutationType the mutation type of this record
     * @param key the key in the KvRecord to be appended
     * @param row the value in the KvRecord to be appended. Null for DELETE records.
     */
    public void append(MutationType mutationType, byte[] key, @Nullable BinaryRow row)
            throws IOException {
        if (!hasMutationType) {
            if (mutationType == MutationType.RETRACT) {
                throw new IllegalStateException(
                        "RETRACT records require a builder with mutation types. "
                                + "Use builder(..., hasMutationType=true).");
            }
            if ((mutationType == MutationType.DELETE) != (row == null)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Inconsistent mutation type %s for a %s row without an explicit mutation type, "
                                        + "which encodes the mutation type via row nullability.",
                                mutationType, row == null ? "null" : "non-null"));
            }
        }
        if (aborted) {
            throw new IllegalStateException(
                    "Tried to append a record, but KvRecordBatchBuilder has already been aborted");
        }

        if (isClosed) {
            throw new IllegalStateException(
                    "Tried to put a record, but KvRecordBatchBuilder is closed for record puts.");
        }
        int recordByteSizes =
                hasMutationType
                        ? DefaultKvRecord.writeToWithMutationType(
                                pagedOutputView, mutationType, key, validateRowFormat(row))
                        : DefaultKvRecord.writeTo(pagedOutputView, key, validateRowFormat(row));
        currentRecordNumber++;
        if (currentRecordNumber == Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "Maximum number of records per batch exceeded, max records: "
                            + Integer.MAX_VALUE);
        }
        sizeInBytes += recordByteSizes;
    }

    public void setWriterState(long writerId, int batchBaseSequence) {
        this.writerId = writerId;
        this.batchSequence = batchBaseSequence;
    }

    public synchronized void resetWriterState(long writerId, int batchSequence) {
        this.writerId = writerId;
        this.batchSequence = batchSequence;
        this.builtBuffer = null;
    }

    public synchronized BytesView build() throws IOException {
        if (aborted) {
            throw new IllegalStateException("Attempting to build an aborted record batch");
        }

        if (builtBuffer != null) {
            return builtBuffer;
        }

        writeBatchHeader();
        builtBuffer =
                MultiBytesView.builder()
                        .addMemorySegmentByteViewList(pagedOutputView.getWrittenSegments())
                        .build();
        return builtBuffer;
    }

    /**
     * Returns the records for one PUT_KV request. The first byte access picks up sequence changes
     * made while the request waited for the connection. Version checks and encoding then use the
     * same buffer for that send attempt.
     */
    @Internal
    public BytesView recordsForRequest() {
        int length = sizeInBytes;
        return new BytesView() {
            private ByteBuf records;

            @Override
            public ByteBuf getByteBuf() {
                if (records == null) {
                    try {
                        records = build().getByteBuf();
                    } catch (IOException e) {
                        throw new FlussRuntimeException("Failed to build KV record batch.", e);
                    }
                }
                return records;
            }

            @Override
            public int getBytesLength() {
                return length;
            }

            @Override
            public int getZeroCopyLength() {
                return length;
            }
        };
    }

    public long writerId() {
        return writerId;
    }

    public int batchSequence() {
        return batchSequence;
    }

    public boolean isClosed() {
        return isClosed;
    }

    public void abort() {
        aborted = true;
    }

    @Override
    public void close() throws IOException {
        if (aborted) {
            throw new IllegalStateException(
                    "Cannot close KvRecordBatchBuilder as it has already been aborted");
        }

        isClosed = true;
    }

    public int getSizeInBytes() {
        return sizeInBytes;
    }

    // ----------------------- internal methods -------------------------------
    private void writeBatchHeader() throws IOException {
        // pagedOutputView doesn't support seek to previous segment,
        // so we create a new output view on the first segment
        MemorySegmentOutputView outputView = new MemorySegmentOutputView(firstSegment);
        outputView.setPosition(0);
        // update header.
        outputView.writeInt(sizeInBytes - LENGTH_LENGTH);
        outputView.writeByte(magic);
        // write empty crc first.
        outputView.writeUnsignedInt(0);
        outputView.writeShort((short) schemaId);
        outputView.writeByte(computeAttributes());
        outputView.writeLong(writerId);
        outputView.writeInt(batchSequence);
        outputView.writeInt(currentRecordNumber);
        // Update crc.
        long crc = Crc32C.compute(pagedOutputView.getWrittenSegments(), SCHEMA_ID_OFFSET);
        outputView.setPosition(CRC_OFFSET);
        outputView.writeUnsignedInt(crc);
    }

    private byte computeAttributes() {
        return hasMutationType ? DefaultKvRecordBatch.HAS_MUTATION_TYPE_FLAG : 0;
    }

    /** Validate the row instance according to the kv format. */
    private BinaryRow validateRowFormat(BinaryRow row) {
        if (row == null) {
            return null;
        }
        if (kvFormat == KvFormat.COMPACTED) {
            if (row instanceof CompactedRow) {
                return row;
            } else {
                // currently, we don't support to do row conversion for simplicity,
                // just throw exception
                throw new IllegalArgumentException(
                        "The row to be appended to kv record batch with compacted format "
                                + "should be a compacted row, but got a "
                                + row.getClass().getSimpleName());
            }
        } else if (kvFormat == KvFormat.INDEXED) {
            if (row instanceof IndexedRow) {
                return row;
            } else {
                throw new IllegalArgumentException(
                        "The row to be appended to kv record batch "
                                + "with indexed format should be a indexed row, but got "
                                + row.getClass().getSimpleName());
            }
        } else {
            throw new UnsupportedOperationException("Unsupported kv format: " + kvFormat);
        }
    }
}
