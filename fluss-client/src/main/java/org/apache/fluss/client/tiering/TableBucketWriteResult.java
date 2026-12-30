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

import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.StagedBucketProvider;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.io.Serializable;

/**
 * The result of a tiering split. The committer uses {@link #writeResult()} to commit lake writes
 * and {@link #positionIndexDelta()} to update the position index.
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

    // An existing lake snapshot to register, even when no data files need indexing.
    // Null for normal tiering, which determines the snapshot ID at commit time.
    @Nullable private final Long targetLakeSnapshotId;

    // Only external rewrites store the delta here. Lake writers carry it in their write result.
    @Nullable private final StagedBucketDelta positionIndexDelta;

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
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                failureReason,
                baseLakeSnapshotId,
                null,
                null);
    }

    /** Creates a result with an optional target lake snapshot and position index delta. */
    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            @Nullable String failureReason,
            long baseLakeSnapshotId,
            @Nullable Long targetLakeSnapshotId,
            @Nullable StagedBucketDelta positionIndexDelta) {
        this.positionIndexDelta = positionIndexDelta;
        this.targetLakeSnapshotId = targetLakeSnapshotId;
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
        return fromSplit(split, writeResult, logEndOffset, maxTimestamp, null, null);
    }

    /** Creates a completed file change split result with its staged position index delta. */
    public static <WriteResult> TableBucketWriteResult<WriteResult> completed(
            LakeFileChangeSplit split, StagedBucketDelta positionIndexDelta) {
        return fromSplit(
                split,
                null,
                UNKNOWN_BUCKET_OFFSET,
                UNKNOWN_BUCKET_TIMESTAMP,
                null,
                positionIndexDelta);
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
                split,
                null,
                UNKNOWN_BUCKET_OFFSET,
                UNKNOWN_BUCKET_TIMESTAMP,
                reason.toString(),
                null);
    }

    private static <WriteResult> TableBucketWriteResult<WriteResult> fromSplit(
            TieringSplit split,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            @Nullable String failureReason,
            @Nullable StagedBucketDelta positionIndexDelta) {
        return new TableBucketWriteResult<>(
                split.getTablePath(),
                split.getTableBucket(),
                split.getPartitionName(),
                writeResult,
                logEndOffset,
                maxTimestamp,
                split.getNumberOfSplits(),
                failureReason,
                split.getBaseLakeSnapshotId(),
                split instanceof LakeFileChangeSplit
                        ? ((LakeFileChangeSplit) split).getTargetLakeSnapshotId()
                        : null,
                positionIndexDelta);
    }

    /**
     * Returns the position index delta staged by the lake writer or built from an external rewrite,
     * or {@code null} if this split staged no index changes.
     */
    @Nullable
    public StagedBucketDelta positionIndexDelta() {
        return writeResult instanceof StagedBucketProvider
                ? ((StagedBucketProvider) writeResult).stagedBucket()
                : positionIndexDelta;
    }

    /** Returns whether this result came from a {@link LakeFileChangeSplit}. */
    public boolean isLakeFileChange() {
        return targetLakeSnapshotId != null;
    }

    /** Returns the snapshot to register, or null for normal tiering. */
    @Nullable
    public Long targetLakeSnapshotId() {
        return targetLakeSnapshotId;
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

    /** Returns the {@link LakeWriter} output, or {@code null} if this split had no writer. */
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
