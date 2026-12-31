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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.entity.PutIndexDataForBucket;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.metadata.PartitionTombstone;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Collections;
import java.util.Optional;
import java.util.function.Supplier;

import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Validates source windows against the index schema and applies them atomically. */
@Internal
@ThreadSafe
public final class IndexReplicationApplier {
    // All index writes go through this applier under Replica's leaderIsrUpdateLock read lock.
    // Serializing the progress check and append here is sufficient: async flushes only move
    // buffered entries to RocksDB atomically under kvLock.
    private final Object applyLock = new Object();
    private final SystemKvCodec systemCodec;
    private final IndexTableInfo indexTableInfo;
    private final Supplier<Optional<PartitionTombstone>> tombstoneSupplier;
    private final boolean partitioned;

    /** Creates an applier that checks source partitions against the owner's current tombstones. */
    public IndexReplicationApplier(
            IndexTableInfo indexTableInfo,
            Supplier<Optional<PartitionTombstone>> tombstoneSupplier) {
        this.indexTableInfo = checkNotNull(indexTableInfo, "indexTableInfo must not be null.");
        KvValueLayout valueLayout = KvValueLayout.fromTableConfig(indexTableInfo.getTableConfig());
        this.systemCodec = new SystemKvCodec(valueLayout);
        this.partitioned = valueLayout.hasValueTag();
        this.tombstoneSupplier =
                checkNotNull(tombstoneSupplier, "tombstoneSupplier must not be null.");
    }

    /**
     * Validates before locking, then atomically checks progress and appends. Null skips a settled
     * window.
     */
    @Nullable
    public LogAppendInfo apply(KvTablet kvTablet, PutIndexDataForBucket data) throws Exception {
        if (!validate(data)) {
            return null;
        }
        Long sourcePartitionId = data.sourcePartitionId();
        long partitionId =
                sourcePartitionId == null ? SystemKvCodec.NO_PARTITION_ID : sourcePartitionId;
        int sourceBucketId = data.sourceBucketId();
        long windowEndOffset = data.windowEndOffset();
        KvSystemRecord progressRecord =
                KvSystemRecord.upsert(
                        KvNamespace.INDEX_PROGRESS,
                        GenericRow.of(partitionId, sourceBucketId, windowEndOffset));
        synchronized (applyLock) {
            byte[] progressKey =
                    systemCodec
                            .encodeSystemRecords(Collections.singletonList(progressRecord))
                            .get(0)
                            .key;
            if (isProgressAtLeast(
                    progressKey, kvTablet.lookupFlushedPhysicalKey(progressKey), windowEndOffset)) {
                return null;
            }
            if (isProgressAtLeast(
                    progressKey, kvTablet.lookupPhysicalKey(progressKey), windowEndOffset)) {
                throw new StorageBackpressureException(
                        String.format(
                                "Index progress is not flushed: sourcePartitionId=%d, sourceBucketId=%d, windowEndOffset=%d",
                                partitionId, sourceBucketId, windowEndOffset));
            }
            return kvTablet.putAsLeader(
                    data.records(),
                    null,
                    MergeMode.DEFAULT,
                    Collections.singletonList(progressRecord));
        }
    }

    private boolean isProgressAtLeast(
            byte[] progressKey, KvStateLookupResult result, long windowEndOffset) {
        return result.isPresent()
                && systemCodec
                                .decodeValue(
                                        KvNamespace.INDEX_PROGRESS, progressKey, result.value())
                                .getLong(SystemKvCodec.INDEX_PROGRESS_OFFSET_FIELD_INDEX)
                        >= windowEndOffset;
    }

    boolean validate(PutIndexDataForBucket data) {
        if (data.mainTableId() != indexTableInfo.getMainTableId()) {
            throw new InvalidRequestException("PutIndex main table does not own the index.");
        }
        Long sourcePartitionId = data.sourcePartitionId();
        if (partitioned) {
            if (sourcePartitionId == null || sourcePartitionId < 0) {
                throw new InvalidRequestException("Expected a non-negative source partition ID.");
            }
        } else if (sourcePartitionId != null) {
            throw new InvalidRequestException("Unexpected partition ID for non-partitioned owner.");
        }
        if (data.sourceBucketId() < 0 || data.windowEndOffset() < 0) {
            throw new InvalidRequestException("Source bucket and window end must be non-negative.");
        }
        if (sourcePartitionId != null) {
            PartitionTombstone tombstone =
                    tombstoneSupplier
                            .get()
                            .orElseThrow(
                                    () ->
                                            new LeaderNotAvailableException(
                                                    "Missing partition tombstones for table "
                                                            + data.mainTableId()));
            if (tombstone.isTombstoned(sourcePartitionId)) {
                return false;
            }
        }
        KvRecordBatch records = data.records();
        if (records.writerId() != NO_WRITER_ID || records.batchSequence() != NO_BATCH_SEQUENCE) {
            throw new InvalidRequestException("PutIndex does not accept writer sequences.");
        }
        if (records.schemaId() != indexTableInfo.getSchemaId()) {
            throw new InvalidRequestException(
                    "Unexpected PutIndex schema ID: " + records.schemaId());
        }
        return true;
    }
}
