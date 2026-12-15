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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.memory.AbstractPagedOutputView;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.index.IndexReplicationEncoder.IndexEntry;
import org.apache.fluss.shaded.netty4.io.netty.util.collection.IntObjectHashMap;
import org.apache.fluss.shaded.netty4.io.netty.util.collection.IntObjectMap;
import org.apache.fluss.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/** Decodes each FULL changelog batch once per build, isolating output failures by index. */
@Internal
final class IndexWindowBuilder implements AutoCloseable {
    final IndexReplicationWindow window;
    final IndexSendBuffer.Reservation reservation;
    final List<IndexBatch> batches = new ArrayList<>();
    private final IndexReplicationEncoder encoder;
    private final int pageSize;
    private final long maxTransportRequestBytes;
    private final IntObjectMap<BucketBuilder> buckets = new IntObjectHashMap<>();
    @Nullable Throwable failure;
    long largestFrameBytes;
    long retainedBytes;
    @Nullable private byte[] beforeKey;
    private int beforeBucket;

    IndexWindowBuilder(
            IndexReplicationEncoder encoder,
            IndexReplicationWindow window,
            IndexSendBuffer buffer,
            int pageSize,
            long maxTransportRequestBytes) {
        this.encoder = encoder;
        this.window = window;
        this.reservation = buffer.newReservation();
        this.pageSize = pageSize;
        this.maxTransportRequestBytes = maxTransportRequestBytes;
    }

    static void build(
            TableBucket sourceBucket,
            LogRecordBatch.ReadContext readContext,
            IndexSourceReader.ReadResult input,
            Collection<IndexWindowBuilder> outputs,
            long requestTimeoutMs) {
        try {
            for (LogRecordBatch batch : input.batches()) {
                try (CloseableIterator<LogRecord> records = batch.records(readContext)) {
                    while (records.hasNext()) {
                        appendMutationGroup(sourceBucket, records, outputs);
                    }
                }
            }
            for (IndexWindowBuilder output : outputs) {
                output.finish(requestTimeoutMs);
            }
        } catch (RuntimeException | Error failure) {
            outputs.forEach(IndexWindowBuilder::close);
            throw failure;
        }
    }

    @Override
    public void close() {
        reservation.close();
    }

    private static void appendMutationGroup(
            TableBucket source,
            CloseableIterator<LogRecord> records,
            Collection<IndexWindowBuilder> outputs) {
        LogRecord record = records.next();
        ChangeType type = record.getChangeType();
        if (type != ChangeType.INSERT
                && type != ChangeType.DELETE
                && type != ChangeType.UPDATE_BEFORE) {
            throw new CorruptMessageException(
                    String.format("Unexpected %s for %s at %d", type, source, record.logOffset()));
        }
        if (type != ChangeType.INSERT) {
            for (IndexWindowBuilder output : outputs) {
                output.captureBefore(record.getRow());
            }
        }
        if (type == ChangeType.UPDATE_BEFORE) {
            long offset = record.logOffset();
            record = records.hasNext() ? records.next() : null;
            if (record == null || record.getChangeType() != ChangeType.UPDATE_AFTER) {
                throw new CorruptMessageException(
                        "Unpaired UPDATE_BEFORE for " + source + " at " + offset);
            }
        }
        InternalRow after = type == ChangeType.DELETE ? null : record.getRow();
        for (IndexWindowBuilder output : outputs) {
            output.appendAfter(after);
        }
    }

    /** The iterator may overwrite the row on next(), so retain only the encoded key. */
    private void captureBefore(InternalRow row) {
        if (failure != null) {
            return;
        }
        try {
            IndexEntry before = encoder.encodeDataEntry(row);
            if (before != null) {
                beforeKey = before.key;
                beforeBucket = before.targetBucket;
            }
        } catch (RuntimeException error) {
            recordFailure(error);
        }
    }

    private void appendAfter(@Nullable InternalRow row) {
        if (failure != null) {
            return;
        }
        try {
            IndexEntry after = row == null ? null : encoder.encodeDataEntry(row);
            if (Arrays.equals(beforeKey, after == null ? null : after.key)) {
                return;
            }
            if (beforeKey != null) {
                builder(beforeBucket).append(beforeKey, null);
            }
            if (after != null) {
                builder(after.targetBucket).append(after.key, after.value);
            }
        } catch (IOException | RuntimeException error) {
            recordFailure(error);
        } finally {
            beforeKey = null;
        }
    }

    private void recordFailure(Throwable error) {
        failure = error;
        batches.clear();
        buckets.clear();
        reservation.close();
    }

    private BucketBuilder builder(int bucket) {
        BucketBuilder bucketBuilder = buckets.get(bucket);
        if (bucketBuilder == null) {
            bucketBuilder =
                    new BucketBuilder(
                            encoder.indexTable, reservation, pageSize, maxTransportRequestBytes);
            buckets.put(bucket, bucketBuilder);
        }
        return bucketBuilder;
    }

    private void finish(long timeoutMs) {
        if (failure != null) {
            return;
        }
        long tableId = encoder.indexTable.getTableId();
        try {
            long base =
                    IndexRequestFactory.baseFramedBytes(
                            tableId, window.sourceBucket.getTableId(), timeoutMs);
            for (IntObjectMap.PrimitiveEntry<BucketBuilder> entry : buckets.entries()) {
                BucketBuilder bucket = entry.value();
                IndexBatch batch =
                        new IndexBatch(
                                new TableBucket(tableId, entry.key()),
                                bucket.kvBatchBuilder.build(),
                                bucket.retainedBytes,
                                window);
                long frameBytes = base + IndexRequestFactory.bucketWireBytes(batch);
                if (IndexRequestFactory.exceedsFrameLimit(frameBytes, maxTransportRequestBytes)) {
                    throw new RecordTooLargeException(
                            String.format(
                                    "PutIndex for %s requires %d bytes, limit %d",
                                    batch.targetBucket, frameBytes, maxTransportRequestBytes));
                }
                batches.add(batch);
                largestFrameBytes = Math.max(largestFrameBytes, frameBytes);
                retainedBytes += batch.retainedBytes;
            }
        } catch (IOException | RuntimeException error) {
            recordFailure(error);
        }
    }

    private static final class BucketBuilder {
        private final KvRecordBatchBuilder kvBatchBuilder;
        private long retainedBytes;

        private BucketBuilder(
                IndexTableInfo indexTable,
                IndexSendBuffer.Reservation reservation,
                int pageSize,
                long maxTransportRequestBytes) {

            AbstractPagedOutputView output =
                    new AbstractPagedOutputView(reservation.allocatePage(pageSize), pageSize) {
                        @Override
                        protected MemorySegment nextSegment() {
                            MemorySegment page = reservation.allocatePage(pageSize);
                            retainedBytes += pageSize;
                            return page;
                        }

                        @Override
                        public List<MemorySegment> allocatedPooledSegments() {
                            return Collections.emptyList();
                        }
                    };
            retainedBytes = pageSize;
            kvBatchBuilder =
                    KvRecordBatchBuilder.builder(
                            indexTable.getSchemaId(),
                            (int) Math.min(Integer.MAX_VALUE, maxTransportRequestBytes),
                            output,
                            indexTable.getTableConfig().getKvFormat());
        }

        private void append(byte[] key, @Nullable BinaryRow value) throws IOException {
            if (!kvBatchBuilder.hasRoomFor(key, value)) {
                throw new RecordTooLargeException("Index bucket payload exceeds transport limit");
            }
            kvBatchBuilder.append(key, value);
        }
    }
}
