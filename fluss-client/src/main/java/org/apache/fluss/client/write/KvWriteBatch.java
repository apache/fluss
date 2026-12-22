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

package org.apache.fluss.client.write;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.memory.AbstractPagedOutputView;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.rpc.protocol.ReturnMode;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * A batch of kv records that is or will be sent to server by {@link PutKvRequest}.
 *
 * <p>This class is not thread safe and external synchronization must be used when modifying it.
 */
@NotThreadSafe
@Internal
public class KvWriteBatch extends WriteBatch {
    private final AbstractPagedOutputView outputView;
    private final KvRecordBatchBuilder recordsBuilder;
    private final @Nullable int[] targetColumns;
    private final MergeMode mergeMode;
    private final ReturnMode returnMode;
    private final boolean hasMutationType;

    public KvWriteBatch(
            long tableId,
            int bucketId,
            int bucketCount,
            PhysicalTablePath physicalTablePath,
            int schemaId,
            KvFormat kvFormat,
            int writeLimit,
            AbstractPagedOutputView outputView,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            ReturnMode returnMode,
            boolean isHistoricalPartition,
            boolean hasMutationType,
            long createdMs) {
        super(
                tableId,
                bucketId,
                bucketCount,
                physicalTablePath,
                schemaId,
                WriteFormat.fromKvFormat(kvFormat),
                isHistoricalPartition,
                createdMs);
        this.outputView = outputView;
        this.recordsBuilder =
                KvRecordBatchBuilder.builder(
                        schemaId, writeLimit, outputView, kvFormat, hasMutationType);
        this.targetColumns = targetColumns;
        this.mergeMode = mergeMode;
        this.returnMode = returnMode;
        this.hasMutationType = hasMutationType;
    }

    @Override
    public boolean isLogBatch() {
        return false;
    }

    /** Returns the result mode shared by all mutations in this batch. */
    public ReturnMode getReturnMode() {
        return returnMode;
    }

    @Override
    boolean tryAppendRecord(WriteRecord writeRecord, WriteCallback callback) throws Exception {
        if (writeRecord.getReturnMode() != returnMode) {
            return false;
        }
        // A PUT_KV request carries one projection for all of its batches.
        if (!Arrays.equals(targetColumns, writeRecord.getTargetColumns())) {
            throw new IllegalStateException(
                    String.format(
                            "target columns %s of the write record to append are not the same as the current target columns %s in the batch.",
                            Arrays.toString(writeRecord.getTargetColumns()),
                            Arrays.toString(targetColumns)));
        }

        // Validate mergeMode consistency - records with different mergeMode cannot be batched
        // together
        if (writeRecord.getMergeMode() != this.mergeMode) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot mix records with different mergeMode in the same batch. "
                                    + "Batch mergeMode: %s, Record mergeMode: %s",
                            this.mergeMode, writeRecord.getMergeMode()));
        }

        // Keep a mutation-typed record out of a legacy batch shared with another writer.
        if (!hasMutationType && writeRecord.hasMutationType()) {
            return false;
        }

        byte[] key = writeRecord.getKey();
        checkNotNull(key, "key must be not null for kv record");
        checkNotNull(callback, "write callback must be not null");
        BinaryRow row = checkRow(writeRecord.getRow());

        // hasRoomFor() and append() are format-aware: the builder sizes and writes records
        // according to whether the batch includes mutation types.
        if (!recordsBuilder.hasRoomFor(key, row) || isClosed()) {
            return false;
        } else {
            MutationType mutationType = writeRecord.getMutationType();
            if (mutationType != null) {
                recordsBuilder.append(mutationType, key, row);
            } else {
                recordsBuilder.append(key, row);
            }
            callbacks.add(callback);
            recordCount++;
            return true;
        }
    }

    @Nullable
    public int[] getTargetColumns() {
        return targetColumns;
    }

    public MergeMode getMergeMode() {
        return mergeMode;
    }

    @Override
    public BytesView build() {
        try {
            return recordsBuilder.build();
        } catch (IOException e) {
            throw new FlussRuntimeException("Failed to build kv record batch.", e);
        }
    }

    @Override
    public void close() throws Exception {
        recordsBuilder.close();
        reopened = false;
    }

    @Override
    public boolean isClosed() {
        return recordsBuilder.isClosed();
    }

    @Override
    public int estimatedSizeInBytes() {
        return recordsBuilder.getSizeInBytes();
    }

    @Override
    public List<MemorySegment> pooledMemorySegments() {
        return outputView.allocatedPooledSegments();
    }

    @Override
    public void setWriterState(long writerId, int batchSequence) {
        recordsBuilder.setWriterState(writerId, batchSequence);
    }

    @Override
    public long writerId() {
        return recordsBuilder.writerId();
    }

    @Override
    public int batchSequence() {
        return recordsBuilder.batchSequence();
    }

    @Override
    public void abortRecordAppends() {
        recordsBuilder.abort();
    }

    @Override
    public void resetWriterState(long writerId, int batchSequence) {
        super.resetWriterState(writerId, batchSequence);
        recordsBuilder.resetWriterState(writerId, batchSequence);
    }

    private static BinaryRow checkRow(@Nullable InternalRow row) {
        if (row != null) {
            checkArgument(row instanceof BinaryRow, "row must be BinaryRow for kv record");
            return (BinaryRow) row;
        } else {
            return null;
        }
    }
}
