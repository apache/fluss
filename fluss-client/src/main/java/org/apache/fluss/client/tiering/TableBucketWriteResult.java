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

package org.apache.fluss.client.tiering;

import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.io.Serializable;

/**
 * This class contains the {@link WriteResult} of {@link LakeWriter}, the table path and the bucket
 * that the write result is for, the end log offset of tiering, the total number of write results in
 * one round of tiering. It'll be passed to downstream committer operator to collect all the write
 * results of a table and do commit.
 */
public class TableBucketWriteResult<WriteResult> implements Serializable {

    private static final long serialVersionUID = 1L;

    // unknown bucket timestamp for empty split or snapshot split
    public static final long UNKNOWN_BUCKET_TIMESTAMP = -1;

    // unknown bucket offset for empty split or snapshot split
    public static final long UNKNOWN_BUCKET_OFFSET = -1;

    // the failure reason is serialized as a string of at most 64 KB
    private static final int MAX_FAILURE_REASON_LENGTH = 8192;

    private final TablePath tablePath;

    private final TableBucket tableBucket;

    // null when the bucket is not for a partition
    @Nullable private final String partitionName;

    // will be null when no any data write, such as for tiering an empty log split
    @Nullable private final WriteResult writeResult;

    // the end offset of tiering, should be the last tiered record's offset + 1
    private final long logEndOffset;

    // the max timestamp of tiering, should be the last tiered record's timestamp,
    // will be -1 for empty log splits or snapshot splits
    private final long maxTimestamp;

    // the total number of write results in one round of tiering,
    // used for downstream committer operator to determine when all write results
    // for the round of tiering is finished
    private final int numberOfWriteResults;

    // why the bucket's split failed, or null
    @Nullable private final String failureReason;

    private final long baseLakeSnapshotId;

    /** Creates a result with the lake snapshot on which its split was planned. */
    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable String failureReason,
            long baseLakeSnapshotId) {
        this.tablePath = tablePath;
        this.tableBucket = tableBucket;
        this.partitionName = partitionName;
        this.writeResult = writeResult;
        this.logEndOffset = logEndOffset;
        this.maxTimestamp = maxTimestamp;
        this.numberOfWriteResults = numberOfWriteResults;
        this.failureReason = failureReason;
        this.baseLakeSnapshotId = baseLakeSnapshotId;
    }

    /** Creates a completed split result, including progress made without writing any data. */
    public static <WriteResult> TableBucketWriteResult<WriteResult> completed(
            TieringSplit split,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp) {
        return fromSplit(split, writeResult, logEndOffset, maxTimestamp, null);
    }

    /** Creates the result of a split that tiered nothing. */
    public static <WriteResult> TableBucketWriteResult<WriteResult> empty(TieringSplit split) {
        return completed(split, null, UNKNOWN_BUCKET_OFFSET, UNKNOWN_BUCKET_TIMESTAMP);
    }

    /** Creates the result of a split that failed. */
    public static <WriteResult> TableBucketWriteResult<WriteResult> failed(
            TieringSplit split, Throwable failure) {
        // with the causes, since a lake writer wraps the original failure
        StringBuilder reason = new StringBuilder(failure.toString());
        for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
            reason.append("; caused by ").append(cause);
        }
        reason.setLength(Math.min(reason.length(), MAX_FAILURE_REASON_LENGTH));
        return fromSplit(
                split, null, UNKNOWN_BUCKET_OFFSET, UNKNOWN_BUCKET_TIMESTAMP, reason.toString());
    }

    private static <WriteResult> TableBucketWriteResult<WriteResult> fromSplit(
            TieringSplit split,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            @Nullable String failureReason) {
        return new TableBucketWriteResult<>(
                split.getTablePath(),
                split.getTableBucket(),
                split.getPartitionName(),
                writeResult,
                logEndOffset,
                maxTimestamp,
                split.getNumberOfSplits(),
                failureReason,
                split.getBaseLakeSnapshotId());
    }

    public TablePath tablePath() {
        return tablePath;
    }

    public TableBucket tableBucket() {
        return tableBucket;
    }

    @Nullable
    public String partitionName() {
        return partitionName;
    }

    @Nullable
    public WriteResult writeResult() {
        return writeResult;
    }

    public int numberOfWriteResults() {
        return numberOfWriteResults;
    }

    public long logEndOffset() {
        return logEndOffset;
    }

    public long maxTimestamp() {
        return maxTimestamp;
    }

    /** Returns the base lake snapshot ID from {@link TieringSplit#getBaseLakeSnapshotId()}. */
    public long baseLakeSnapshotId() {
        return baseLakeSnapshotId;
    }

    /**
     * Returns why the bucket's split failed, or null. A failed split fails the table's round of
     * tiering.
     */
    @Nullable
    public String failureReason() {
        return failureReason;
    }
}
