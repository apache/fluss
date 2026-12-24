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

package org.apache.fluss.server.kv;

import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.bucketing.FlussBucketingFunction;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeTypeVector;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.TruncateReason;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.clock.Clock;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Stages deduplication keys at their original Arrow WAL offsets under the tablet write lock. */
final class KvDedupWriteProcessor implements AutoCloseable {
    private static final byte[] PLAIN_PRESENCE_MARKER = new byte[] {1};

    private final TableBucket tableBucket;
    private final LogTablet logTablet;
    private final SchemaGetter schemaGetter;
    private final KvValueLayout kvValueLayout;
    private final Clock clock;
    private final BufferAllocator arrowBufferAllocator;

    private int schemaId = -1;
    @Nullable private LogRecordReadContext readContext;
    private KeyEncoder keyEncoder;
    private KeyEncoder bucketKeyEncoder;
    private BucketingFunction bucketingFunction;
    @Nullable private RowPartitionGetter partitionGetter;

    KvDedupWriteProcessor(
            TableBucket tableBucket,
            LogTablet logTablet,
            SchemaGetter schemaGetter,
            KvValueLayout kvValueLayout,
            Clock clock,
            BufferAllocator arrowBufferAllocator) {
        this.tableBucket = tableBucket;
        this.logTablet = logTablet;
        this.schemaGetter = schemaGetter;
        this.kvValueLayout = kvValueLayout;
        this.clock = clock;
        this.arrowBufferAllocator = arrowBufferAllocator;
    }

    DefaultLogRecordBatch validateInputBatch(MemoryLogRecords records) {
        Iterator<LogRecordBatch> batches = records.batches().iterator();
        if (!batches.hasNext()) {
            throw new InvalidTableException("ProduceLog requires one complete log batch.");
        }
        LogRecordBatch input = batches.next();
        if (!(input instanceof DefaultLogRecordBatch)
                || !((DefaultLogRecordBatch) input).isAppendOnly()
                || input.sizeInBytes() != records.sizeInBytes()
                || input.getRecordCount() <= 0) {
            throw new InvalidTableException(
                    "ProduceLog requires one complete append-only Arrow log batch.");
        }
        if (input.lastLogOffset() - input.baseLogOffset() != (long) input.getRecordCount() - 1) {
            throw new InvalidTableException(
                    "ProduceLog batch lastOffsetDelta must match record count.");
        }
        input.ensureValid();
        int latestSchemaId = schemaGetter.getLatestSchemaInfo().getSchemaId();
        if (input.schemaId() < 0 || input.schemaId() > latestSchemaId) {
            throw new SchemaNotExistException(
                    "Invalid schema id: "
                            + input.schemaId()
                            + ", latest schema id: "
                            + latestSchemaId);
        }
        return (DefaultLogRecordBatch) input;
    }

    LogAppendInfo append(
            MemoryLogRecords records,
            DefaultLogRecordBatch batch,
            TableInfo tableInfo,
            int bucketCount,
            @Nullable String partitionName,
            KvStateAccessor stateAccessor,
            TableMetricGroup tableMetrics,
            Runnable flushBudgetCheck)
            throws Exception {
        if (readContext == null || schemaId != tableInfo.getSchemaId()) {
            close();
            RowType rowType = tableInfo.getRowType();
            DataLakeFormat lakeFormat = tableInfo.getTableConfig().getDataLakeFormat().orElse(null);
            bucketingFunction = BucketingFunction.of(lakeFormat);
            keyEncoder =
                    CompactedKeyEncoder.createKeyEncoder(rowType, tableInfo.getPhysicalDedupKeys());
            bucketKeyEncoder =
                    (lakeFormat == null || lakeFormat == DataLakeFormat.LANCE)
                                    && tableInfo.isDefaultBucketKey()
                            ? keyEncoder
                            : KeyEncoder.ofBucketKeyEncoder(
                                    rowType, tableInfo.getBucketKeys(), lakeFormat);
            partitionGetter =
                    tableInfo.isPartitioned()
                            ? new RowPartitionGetter(rowType, tableInfo.getPartitionKeys())
                            : null;
            int[] keyIndexes =
                    tableInfo.getDedupKeys().stream().mapToInt(rowType::getFieldIndex).toArray();
            readContext =
                    LogRecordReadContext.createArrowReadContext(
                            tableInfo,
                            Projection.of(keyIndexes),
                            schemaGetter,
                            arrowBufferAllocator.newChildAllocator(
                                    "dedup-" + tableBucket, 0, Long.MAX_VALUE));
            schemaId = tableInfo.getSchemaId();
        }

        long startOffset = logTablet.localLogEndOffset();
        long commitTimestamp =
                kvValueLayout.hasValueTag()
                        ? Math.max(logTablet.localMaxTimestamp(), clock.milliseconds())
                        : 0L;
        KvPreWriteBuffer.Value marker =
                KvPreWriteBuffer.Value.of(encodePresenceMarker(kvValueLayout, commitTimestamp));
        int recordCount = batch.getRecordCount();
        byte[] changeTypes = null;
        int retained = 0;
        try {
            Map<KvPreWriteBuffer.Key, Integer> firstIndexes =
                    new LinkedHashMap<>(Math.max(16, (int) (recordCount / 0.75f) + 1));
            List<byte[]> keys = new ArrayList<>(recordCount);
            try (CloseableIterator<LogRecord> rows = batch.records(readContext)) {
                for (int index = 0; rows.hasNext(); index++) {
                    InternalRow row = rows.next().getRow();
                    if (partitionGetter != null
                            && !Objects.equals(partitionName, partitionGetter.getPartition(row))) {
                        throw new InvalidTableException(
                                "ProduceLog row does not match its partition.");
                    }
                    byte[] bucketKey = encodeKey(bucketKeyEncoder, row);
                    byte[] keyBytes =
                            bucketKeyEncoder == keyEncoder ? bucketKey : encodeKey(keyEncoder, row);
                    KvPreWriteBuffer.Key key = stateAccessor.encodeKey(keyBytes, null);
                    int bucket =
                            key.get() == bucketKey
                                            && bucketKey.length != 0
                                            && bucketingFunction instanceof FlussBucketingFunction
                                    ? FlussBucketingFunction.bucketForKeyHash(
                                            key.hashCode(), bucketCount)
                                    : bucketingFunction.bucketing(bucketKey, bucketCount);
                    if (bucket != tableBucket.getBucket()) {
                        throw new InvalidTableException(
                                "ProduceLog row does not match its bucket.");
                    }
                    if (stateAccessor.containsInPreWriteBuffer(key)
                            || firstIndexes.putIfAbsent(key, index) != null) {
                        changeTypes = markSkipped(changeTypes, recordCount, index);
                    } else {
                        keys.add(key.get());
                    }
                }
            }
            if (!keys.isEmpty()) {
                boolean[] present = stateAccessor.containsKeysInRocksDB(keys);
                int candidate = 0;
                for (Map.Entry<KvPreWriteBuffer.Key, Integer> entry : firstIndexes.entrySet()) {
                    int firstIndex = entry.getValue();
                    if (present[candidate++]) {
                        changeTypes = markSkipped(changeTypes, recordCount, firstIndex);
                    } else {
                        stateAccessor.insert(entry.getKey(), marker, startOffset + firstIndex);
                        retained++;
                    }
                }
            }
            // The pre-write buffer already accounts for all markers accepted from this batch.
            flushBudgetCheck.run();
            LogAppendInfo appendInfo =
                    logTablet.appendDedupAsLeader(records, batch, changeTypes, retained);
            if (appendInfo.duplicated()) {
                stateAccessor.truncateTo(startOffset, TruncateReason.DUPLICATED);
            } else {
                tableMetrics.recordDedupBatch(recordCount, recordCount - retained);
            }
            return appendInfo;
        } catch (Throwable t) {
            stateAccessor.truncateTo(startOffset, TruncateReason.ERROR);
            throw t;
        }
    }

    private static byte[] markSkipped(@Nullable byte[] changeTypes, int recordCount, int index) {
        if (changeTypes == null) {
            // APPEND_ONLY is zero, so only skipped rows need to be written.
            changeTypes = new byte[recordCount];
        }
        changeTypes[index] = ChangeTypeVector.SKIPPED_BYTE;
        return changeTypes;
    }

    @Override
    public void close() {
        if (readContext != null) {
            readContext.close();
            readContext = null;
        }
    }

    static byte[] encodePresenceMarker(KvValueLayout layout, long timestamp) {
        if (!layout.hasValueTag()) {
            return PLAIN_PRESENCE_MARKER;
        }
        int bodyOffset = layout.valueBodyOffset();
        byte[] marker = new byte[bodyOffset + PLAIN_PRESENCE_MARKER.length];
        marker[bodyOffset] = PLAIN_PRESENCE_MARKER[0];
        layout.writeValueTag(marker, timestamp);
        return marker;
    }

    private static byte[] encodeKey(KeyEncoder encoder, InternalRow row) {
        try {
            return encoder.encodeKey(row);
        } catch (IllegalArgumentException e) {
            throw new InvalidTableException(e.getMessage(), e);
        }
    }
}
