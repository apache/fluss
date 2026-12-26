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
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.exception.InvalidRecordException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.OutputView;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.compacted.CompactedRowWriter;
import org.apache.fluss.row.decode.RowDecoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.row.indexed.IndexedRowWriter;
import org.apache.fluss.utils.MurmurHashUtils;
import org.apache.fluss.utils.VarLengthUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * This class is an immutable kv record. Different from {@link IndexedLogRecord}, it isn't designed
 * for persistence. The layout without a mutation type is as follows:
 *
 * <ul>
 *   <li>Length => int32
 *   <li>KeyLength => unsigned varint
 *   <li>Key => bytes
 *   <li>Row => {@link BinaryRow}
 * </ul>
 *
 * <p>When the enclosing batch carries mutation types, a MutationType byte follows Length:
 *
 * <ul>
 *   <li>Length => int32
 *   <li>MutationType => int8
 *   <li>KeyLength => unsigned varint
 *   <li>Key => bytes
 *   <li>Row => {@link BinaryRow}
 * </ul>
 *
 * <p>For an unconditional delete no bytes remain after Key. A conditional delete carries a row and
 * requires an explicit mutation type.
 *
 * @since 0.1
 */
@PublicEvolving
public class DefaultKvRecord implements KvRecord {

    static final int LENGTH_LENGTH = 4;

    /** Size of the MutationType byte. */
    private static final int MUTATION_TYPE_LENGTH = 1;

    /**
     * Minimum body size of a record with a mutation type: 1 byte MutationType + 1 byte varint key
     * length.
     */
    private static final int MIN_TYPED_RECORD_BODY_SIZE = MUTATION_TYPE_LENGTH + 1;

    private final MemorySegment segment;
    private final int offset;
    private final int sizeInBytes;
    private final boolean hasMutationType;

    private final ByteBuffer key;
    private final @Nullable BinaryRow value;
    private final MutationType mutationType;

    private DefaultKvRecord(
            MemorySegment segment,
            int offset,
            int sizeInBytes,
            boolean hasMutationType,
            ByteBuffer key,
            @Nullable BinaryRow value,
            MutationType mutationType) {
        this.segment = segment;
        this.offset = offset;
        this.sizeInBytes = sizeInBytes;
        this.hasMutationType = hasMutationType;
        this.key = key;
        this.value = value;
        this.mutationType = mutationType;
    }

    private static DefaultKvRecord create(
            MemorySegment segment,
            int offset,
            int sizeInBytes,
            int keyOffset,
            int keyLength,
            @Nullable MutationType explicitMutationType,
            RowDecoder rowDecoder) {
        ByteBuffer key = segment.wrap(keyOffset, keyLength);
        int currentOffset = keyOffset + keyLength;
        int valueLength = sizeInBytes - (currentOffset - offset);
        BinaryRow value =
                valueLength == 0 ? null : rowDecoder.decode(segment, currentOffset, valueLength);
        MutationType mutationType =
                explicitMutationType != null
                        ? explicitMutationType
                        : (value == null ? MutationType.DELETE : MutationType.UPSERT);
        return new DefaultKvRecord(
                segment,
                offset,
                sizeInBytes,
                explicitMutationType != null,
                key,
                value,
                mutationType);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DefaultKvRecord that = (DefaultKvRecord) o;
        return sizeInBytes == that.sizeInBytes
                && hasMutationType == that.hasMutationType
                && segment.equalTo(that.segment, offset, that.offset, sizeInBytes);
    }

    @Override
    public int hashCode() {
        return 31 * MurmurHashUtils.hashBytes(segment, offset, sizeInBytes)
                + (hasMutationType ? 1 : 0);
    }

    public static int writeTo(OutputView outputView, byte[] key, @Nullable BinaryRow row)
            throws IOException {
        return writeTo(outputView, null, key, row);
    }

    static int writeTo(
            OutputView outputView,
            @Nullable MutationType mutationType,
            byte[] key,
            @Nullable BinaryRow row)
            throws IOException {
        int bodySize = sizeWithoutLength(key, row, mutationType != null);
        outputView.writeInt(bodySize);
        if (mutationType != null) {
            outputView.writeByte(mutationType.toByteValue());
        }
        VarLengthUtils.writeUnsignedVarInt(key.length, outputView);
        outputView.write(key);

        if (row != null) {
            serializeInternalRow(outputView, row);
        }
        return LENGTH_LENGTH + bodySize;
    }

    public static KvRecord readFrom(
            MemorySegment segment,
            int position,
            short schemaId,
            KvRecordBatch.ReadContext readContext) {
        int sizeInBytes = segment.getInt(position) + LENGTH_LENGTH;
        int keyOffset = position + LENGTH_LENGTH;
        int keyLength;
        try {
            keyLength = VarLengthUtils.readUnsignedVarInt(segment, keyOffset);
        } catch (IOException e) {
            throw new InvalidRecordException("Found invalid kv record structure.", e);
        }
        keyOffset += VarLengthUtils.sizeOfUnsignedVarInt(keyLength);
        return create(
                segment,
                position,
                sizeInBytes,
                keyOffset,
                keyLength,
                null,
                readContext.getRowDecoder(schemaId));
    }

    /** Reads a KV record with mutation type within its enclosing batch. */
    static KvRecord readFromWithMutationType(
            MemorySegment segment,
            int position,
            int remaining,
            short schemaId,
            KvRecordBatch.ReadContext readContext) {
        if (remaining < LENGTH_LENGTH) {
            throw new InvalidKvMutationException("Truncated KV record with mutation type length.");
        }
        int bodySize = segment.getInt(position);
        if (bodySize < MIN_TYPED_RECORD_BODY_SIZE || bodySize > remaining - LENGTH_LENGTH) {
            throw new InvalidKvMutationException(
                    "Invalid KV record with mutation type length "
                            + bodySize
                            + " at position "
                            + position
                            + ".");
        }
        byte mutationByte = segment.get(position + LENGTH_LENGTH);
        MutationType mutationType;
        try {
            mutationType = MutationType.fromByteValue(mutationByte);
        } catch (IllegalArgumentException e) {
            throw new InvalidKvMutationException(
                    "Invalid MutationType byte 0x"
                            + Integer.toHexString(mutationByte & 0xFF)
                            + " at position "
                            + (position + LENGTH_LENGTH)
                            + ".",
                    e);
        }
        int totalSize = bodySize + LENGTH_LENGTH;
        int keyOffset = position + LENGTH_LENGTH + MUTATION_TYPE_LENGTH;
        int keyLength;
        try {
            keyLength = VarLengthUtils.readUnsignedVarInt(segment, keyOffset, position + totalSize);
        } catch (IllegalArgumentException e) {
            throw new InvalidKvMutationException(
                    "Invalid key length in KV record with mutation type at position "
                            + position
                            + ".",
                    e);
        }
        keyOffset += VarLengthUtils.sizeOfUnsignedVarInt(keyLength);
        if (keyLength > position + totalSize - keyOffset) {
            throw new InvalidKvMutationException(
                    "Invalid key length in KV record with mutation type at position "
                            + position
                            + ".");
        }
        return create(
                segment,
                position,
                totalSize,
                keyOffset,
                keyLength,
                mutationType,
                mutationType == MutationType.DELETE
                                && totalSize > (keyOffset - position) + keyLength
                        ? readContext.getDeleteRowDecoder(schemaId)
                        : readContext.getRowDecoder(schemaId));
    }

    /** Calculate the size of the kv record write to batch, including {@link #LENGTH_LENGTH}. */
    public static int sizeOf(byte[] key, @Nullable BinaryRow row) {
        return sizeOf(key, row, false);
    }

    /**
     * Calculate the size of a kv record written to a batch, including {@link #LENGTH_LENGTH} and,
     * when {@code hasMutationType} is true, the {@link MutationType} byte.
     */
    @Internal
    public static int sizeOf(byte[] key, @Nullable BinaryRow row, boolean hasMutationType) {
        return LENGTH_LENGTH + sizeWithoutLength(key, row, hasMutationType);
    }

    private static int sizeWithoutLength(
            byte[] key, @Nullable BinaryRow row, boolean hasMutationType) {
        return (hasMutationType ? MUTATION_TYPE_LENGTH : 0)
                + VarLengthUtils.sizeOfUnsignedVarInt(key.length)
                + key.length
                + (row == null ? 0 : row.getSizeInBytes());
    }

    @Override
    public ByteBuffer getKey() {
        return key;
    }

    @Override
    public @Nullable BinaryRow getRow() {
        return value;
    }

    @Override
    @Internal
    public MutationType getMutationType() {
        return mutationType;
    }

    @Override
    public int getSizeInBytes() {
        return sizeInBytes;
    }

    private static void serializeInternalRow(OutputView outputView, InternalRow internalRow)
            throws IOException {
        if (internalRow instanceof IndexedRow) {
            IndexedRow indexedRow = (IndexedRow) internalRow;
            IndexedRowWriter.serializeIndexedRow(indexedRow, outputView);
        } else if (internalRow instanceof CompactedRow) {
            CompactedRow compactedRow = (CompactedRow) internalRow;
            CompactedRowWriter.serializeCompactedRow(compactedRow, outputView);
        } else {
            throw new IllegalArgumentException(
                    "No such internal row serializer for: "
                            + internalRow.getClass().getSimpleName());
        }
    }
}
