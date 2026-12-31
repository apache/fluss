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

package org.apache.fluss.server.entity;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.KvRecordBatch;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** One source window and its mutations for a target index bucket. */
public final class PutIndexDataForBucket {
    private final TableBucket tableBucket;
    private final long mainTableId;
    @Nullable private final Long sourcePartitionId;
    private final int sourceBucketId;
    private final long windowEndOffset;
    private final KvRecordBatch records;

    /** Borrows the batch for one source window until processing completes. */
    public PutIndexDataForBucket(
            TableBucket tableBucket,
            long mainTableId,
            @Nullable Long sourcePartitionId,
            int sourceBucketId,
            long windowEndOffset,
            KvRecordBatch records) {
        this.tableBucket = checkNotNull(tableBucket, "tableBucket must not be null.");
        this.mainTableId = mainTableId;
        this.sourcePartitionId = sourcePartitionId;
        this.sourceBucketId = sourceBucketId;
        this.windowEndOffset = windowEndOffset;
        this.records = checkNotNull(records, "records must not be null.");
    }

    /** Returns the target index bucket. */
    public TableBucket tableBucket() {
        return tableBucket;
    }

    /** Returns the ID of the table that owns the index. */
    public long mainTableId() {
        return mainTableId;
    }

    /** Returns the source partition ID, or null for an unpartitioned table. */
    @Nullable
    public Long sourcePartitionId() {
        return sourcePartitionId;
    }

    /** Returns the source bucket ID within the main table or partition. */
    public int sourceBucketId() {
        return sourceBucketId;
    }

    /** Returns the exclusive end offset in the source bucket. */
    public long windowEndOffset() {
        return windowEndOffset;
    }

    /** Returns the borrowed batch of index mutations. */
    public KvRecordBatch records() {
        return records;
    }
}
