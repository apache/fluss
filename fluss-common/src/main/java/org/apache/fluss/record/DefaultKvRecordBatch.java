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
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.MurmurHashUtils;
import org.apache.fluss.utils.crc.Crc32C;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * KvRecordBatch implementation for magic 0 and above. The schema of {@link KvRecordBatch} is given
 * below:
 *
 * <ul>
 *   RecordBatch =>
 *   <li>Length => Int32
 *   <li>Magic => Int8
 *   <li>CRC => Uint32
 *   <li>SchemaId => Int16
 *   <li>Attributes => Int8
 *   <li>WriterID => Int64
 *   <li>SequenceID => Int32
 *   <li>RecordCount => Int32
 *   <li>Records => [Record]
 * </ul>
 *
 * <p>The CRC covers the data from the schemaId to the end of the batch (i.e. all the bytes that
 * follow the CRC), including the attributes that select optional record fields. PUT_KV version
 * negotiation prevents sending batches with mutation types to servers that cannot decode them. The
 * CRC-32C (Castagnoli) polynomial is used for the computation.
 *
 * <p>The current attributes are given below:
 *
 * <pre>
 * -----------------------------------------------------------------------------------------------
 * | Unused (1-7) | Has MutationType (0)
 * -----------------------------------------------------------------------------------------------
 * </pre>
 *
 * @since 0.1
 */
@PublicEvolving
public class DefaultKvRecordBatch implements KvRecordBatch {

    static final int LENGTH_LENGTH = 4;
    static final int MAGIC_LENGTH = 1;
    static final int CRC_LENGTH = 4;
    static final int SCHEMA_ID_LENGTH = 2;
    static final int ATTRIBUTE_LENGTH = 1;
    static final int WRITE_CLIENT_ID_LENGTH = 8;
    static final int BATCH_SEQUENCE_LENGTH = 4;
    static final int RECORDS_COUNT_LENGTH = 4;

    static final int LENGTH_OFFSET = 0;
    static final int MAGIC_OFFSET = LENGTH_OFFSET + LENGTH_LENGTH;
    static final int CRC_OFFSET = MAGIC_OFFSET + MAGIC_LENGTH;
    static final int SCHEMA_ID_OFFSET = CRC_OFFSET + CRC_LENGTH;
    static final int ATTRIBUTES_OFFSET = SCHEMA_ID_OFFSET + SCHEMA_ID_LENGTH;
    static final int WRITE_CLIENT_ID_OFFSET = ATTRIBUTES_OFFSET + ATTRIBUTE_LENGTH;
    static final int BATCH_SEQUENCE_OFFSET = WRITE_CLIENT_ID_OFFSET + WRITE_CLIENT_ID_LENGTH;
    public static final int RECORDS_COUNT_OFFSET = BATCH_SEQUENCE_OFFSET + BATCH_SEQUENCE_LENGTH;
    static final int RECORDS_OFFSET = RECORDS_COUNT_OFFSET + RECORDS_COUNT_LENGTH;
    public static final int RECORD_BATCH_HEADER_SIZE = RECORDS_OFFSET;

    /** Attribute flag indicating that each record carries a mutation type byte. */
    static final byte HAS_MUTATION_TYPE_FLAG = 0x01;

    public static final int KV_OVERHEAD = LENGTH_OFFSET + LENGTH_LENGTH;

    private MemorySegment segment;
    private int position;

    public void pointTo(MemorySegment segment, int position) {
        this.segment = segment;
        this.position = position;
    }

    @Override
    public boolean isValid() {
        return sizeInBytes() >= RECORD_BATCH_HEADER_SIZE && checksum() == computeChecksum();
    }

    @Override
    public void ensureValid() {
        int sizeInBytes = sizeInBytes();
        if (sizeInBytes < RECORD_BATCH_HEADER_SIZE) {
            throw new CorruptMessageException(
                    "Record batch is corrupt (the size "
                            + sizeInBytes
                            + " is smaller than the minimum allowed overhead "
                            + RECORD_BATCH_HEADER_SIZE
                            + ")");
        }
        if (!isValid()) {
            throw new CorruptMessageException(
                    "Record batch is corrupt (stored crc = "
                            + checksum()
                            + ", computed crc = "
                            + computeChecksum()
                            + ")");
        }
    }

    @Override
    public long checksum() {
        return segment.getUnsignedInt(position + CRC_OFFSET);
    }

    @Override
    public short schemaId() {
        return segment.getShort(position + SCHEMA_ID_OFFSET);
    }

    @Override
    public byte magic() {
        return segment.get(position + MAGIC_OFFSET);
    }

    @Override
    public long writerId() {
        return segment.getLong(position + WRITE_CLIENT_ID_OFFSET);
    }

    @Override
    public int batchSequence() {
        return segment.getInt(position + BATCH_SEQUENCE_OFFSET);
    }

    @Override
    public int sizeInBytes() {
        return KV_OVERHEAD + segment.getInt(position + LENGTH_OFFSET);
    }

    @Override
    public int getRecordCount() {
        return segment.getInt(position + RECORDS_COUNT_OFFSET);
    }

    @Override
    @Internal
    public boolean hasMutationType() {
        return (segment.get(position + ATTRIBUTES_OFFSET) & HAS_MUTATION_TYPE_FLAG) != 0;
    }

    /**
     * Reads the mutation type flag from a batch header at the buffer's current position without
     * changing the buffer position.
     */
    @Internal
    public static boolean hasMutationType(ByteBuffer buffer) {
        return (buffer.get(buffer.position() + ATTRIBUTES_OFFSET) & HAS_MUTATION_TYPE_FLAG) != 0;
    }

    public MemorySegment getMemorySegment() {
        return segment;
    }

    public int getPosition() {
        return position;
    }

    @Override
    public Iterable<KvRecord> records(ReadContext readContext) {
        return () -> iterator(readContext);
    }

    private Iterator<KvRecord> iterator(ReadContext readContext) {
        final boolean hasMutationType = hasMutationType();
        final int batchEnd = hasMutationType ? validatedBatchEnd() : 0;
        if (getRecordCount() == 0) {
            if (hasMutationType && batchEnd != position + RECORD_BATCH_HEADER_SIZE) {
                throw new InvalidKvMutationException(
                        "Empty KV record batch with mutation type has "
                                + (batchEnd - position - RECORD_BATCH_HEADER_SIZE)
                                + " unexpected trailing bytes.");
            }
            return Collections.emptyIterator();
        }

        return new KvRecordIterator() {
            final short schemaId = schemaId();
            int position = DefaultKvRecordBatch.this.position + RECORD_BATCH_HEADER_SIZE;

            @Override
            protected KvRecord readNext() {
                KvRecord kvRecord;
                if (hasMutationType) {
                    kvRecord =
                            DefaultKvRecord.readFromWithMutationType(
                                    segment, position, batchEnd - position, schemaId, readContext);
                } else {
                    kvRecord = DefaultKvRecord.readFrom(segment, position, schemaId, readContext);
                }
                position += kvRecord.getSizeInBytes();
                return kvRecord;
            }

            @Override
            protected boolean ensureNoneRemaining() {
                if (hasMutationType && position != batchEnd) {
                    throw new InvalidKvMutationException(
                            "KV record batch with mutation type has "
                                    + (batchEnd - position)
                                    + " unexpected trailing bytes.");
                }
                return true;
            }

            @Override
            public void close() {
                // do nothing
            }
        };
    }

    private int validatedBatchEnd() {
        int batchSize = sizeInBytes();
        int available = segment.size() - position;
        if (batchSize < RECORD_BATCH_HEADER_SIZE || batchSize > available) {
            throw new InvalidKvMutationException(
                    "Invalid KV record batch size "
                            + batchSize
                            + " at position "
                            + position
                            + " (available bytes: "
                            + available
                            + ").");
        }
        return position + batchSize;
    }

    private long computeChecksum() {
        ByteBuffer buffer = segment.wrap(position, sizeInBytes());
        return Crc32C.compute(buffer, SCHEMA_ID_OFFSET, sizeInBytes() - SCHEMA_ID_OFFSET);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DefaultKvRecordBatch that = (DefaultKvRecordBatch) o;
        int sizeInBytes = sizeInBytes();
        return sizeInBytes == that.sizeInBytes()
                && segment.equalTo(that.segment, position, that.position, sizeInBytes);
    }

    @Override
    public int hashCode() {
        return MurmurHashUtils.hashBytes(segment, position, sizeInBytes());
    }

    abstract class KvRecordIterator implements CloseableIterator<KvRecord> {
        private final int numRecords;
        private int readRecords = 0;

        KvRecordIterator() {
            int numRecords = getRecordCount();
            if (numRecords < 0) {
                throw new IllegalArgumentException(
                        "Found invalid record count "
                                + numRecords
                                + " in magic v"
                                + magic()
                                + " batch");
            }
            this.numRecords = numRecords;
        }

        @Override
        public boolean hasNext() {
            return readRecords < numRecords;
        }

        @Override
        public KvRecord next() {
            if (readRecords >= numRecords) {
                throw new NoSuchElementException();
            }
            readRecords++;
            KvRecord rec = readNext();
            if (readRecords == numRecords) {
                // Validate that the actual size of the batch is equal to declared size
                // by checking that after reading declared number of items, there no items left
                // (overflow case, i.e. reading past buffer end is checked elsewhere).
                if (!ensureNoneRemaining()) {
                    throw new IllegalArgumentException("Incorrect declared batch size");
                }
            }
            return rec;
        }

        protected abstract KvRecord readNext();

        protected abstract boolean ensureNoneRemaining();

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }
    }

    /** Make a {@link DefaultKvRecordBatch} instance from the given bytes. */
    public static DefaultKvRecordBatch pointToBytes(byte[] bytes) {
        return pointToBytes(bytes, 0);
    }

    /** Make a {@link DefaultKvRecordBatch} instance from the given bytes. */
    public static DefaultKvRecordBatch pointToBytes(byte[] bytes, int offset) {
        DefaultKvRecordBatch records = new DefaultKvRecordBatch();
        records.pointTo(MemorySegment.wrap(bytes), offset);
        return records;
    }

    /** Make a {@link DefaultKvRecordBatch} instance from the given memory segment. */
    public static DefaultKvRecordBatch pointToMemory(MemorySegment segment, int position) {
        DefaultKvRecordBatch records = new DefaultKvRecordBatch();
        records.pointTo(segment, position);
        return records;
    }

    /**
     * Make a {@link DefaultKvRecordBatch} instance from the given byte buffer. The byte buffer can
     * be either direct or non-direct.
     */
    public static DefaultKvRecordBatch pointToByteBuffer(ByteBuffer buffer) {
        if (buffer.isDirect()) {
            MemorySegment segment = MemorySegment.wrapOffHeapMemory(buffer);
            return pointToMemory(segment, buffer.position());
        } else if (buffer.hasArray()) {
            byte[] bytes = buffer.array();
            int offset = buffer.arrayOffset() + buffer.position();
            return pointToBytes(bytes, offset);
        } else {
            // fallback to copy bytes
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return pointToBytes(bytes);
        }
    }

    /**
     * Make a {@link DefaultKvRecordBatch} instance from the given {@link BytesView}.
     *
     * <p>Note: this is a heavy operation involving copy bytes, only used for testing.
     */
    @VisibleForTesting
    public static DefaultKvRecordBatch pointToBytesView(BytesView bytesView) {
        return pointToByteBuffer(bytesView.getByteBuf().nioBuffer());
    }
}
