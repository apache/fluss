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
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.ChangeTypeVector;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.TruncateReason;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.clock.Clock;

import javax.annotation.Nullable;

import java.util.Iterator;
import java.util.Objects;

/** Stages deduplication keys at their original Arrow WAL offsets under the tablet write lock. */
final class KvDedupWriteProcessor implements AutoCloseable {
    private static final BucketingFunction BUCKETING_FUNCTION = BucketingFunction.of(null);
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

    LogAppendInfo append(
            MemoryLogRecords records,
            TableInfo tableInfo,
            int bucketCount,
            @Nullable String partitionName,
            KvStateAccessor stateAccessor)
            throws Exception {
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

        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) input;
        if (readContext == null || schemaId != tableInfo.getSchemaId()) {
            close();
            RowType rowType = tableInfo.getRowType();
            keyEncoder = KeyEncoder.ofDedupKeyEncoder(rowType, tableInfo.getPhysicalDedupKeys());
            bucketKeyEncoder =
                    tableInfo.isDefaultBucketKey()
                            ? keyEncoder
                            : KeyEncoder.ofDedupKeyEncoder(rowType, tableInfo.getBucketKeys());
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
        byte[] marker = encodePresenceMarker(kvValueLayout, commitTimestamp);
        byte[] changeTypes = new byte[batch.getRecordCount()];
        int retained = 0;
        try {
            try (CloseableIterator<LogRecord> rows = batch.records(readContext)) {
                for (int index = 0; rows.hasNext(); index++) {
                    InternalRow row = rows.next().getRow();
                    if (partitionGetter != null
                            && !Objects.equals(partitionName, partitionGetter.getPartition(row))) {
                        throw new InvalidTableException(
                                "ProduceLog row does not match its partition.");
                    }
                    byte[] bucketKey = encodeKey(bucketKeyEncoder, row);
                    if (BUCKETING_FUNCTION.bucketing(bucketKey, bucketCount)
                            != tableBucket.getBucket()) {
                        throw new InvalidTableException(
                                "ProduceLog row does not match its bucket.");
                    }
                    byte[] keyBytes =
                            bucketKeyEncoder == keyEncoder ? bucketKey : encodeKey(keyEncoder, row);
                    KvPreWriteBuffer.Key key = stateAccessor.encodeKey(keyBytes, null);
                    if (stateAccessor.lookupLocal(key).isPresent()) {
                        changeTypes[index] = ChangeTypeVector.SKIPPED_BYTE;
                    } else {
                        stateAccessor.insert(key, marker, startOffset + index);
                        changeTypes[index] = ChangeType.APPEND_ONLY.toByteValue();
                        retained++;
                    }
                }
            }
            MemoryLogRecords outRecords =
                    retained == changeTypes.length
                            ? records
                            : retained == 0
                                    ? batch.toEmptyRecordBatch().toMemoryLogRecords()
                                    : batch.withChangeTypeVector(changeTypes);
            LogAppendInfo appendInfo = logTablet.appendAsLeader(outRecords);
            if (appendInfo.duplicated()) {
                stateAccessor.truncateTo(startOffset, TruncateReason.DUPLICATED);
            }
            return appendInfo;
        } catch (Throwable t) {
            stateAccessor.truncateTo(startOffset, TruncateReason.ERROR);
            throw t;
        }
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
