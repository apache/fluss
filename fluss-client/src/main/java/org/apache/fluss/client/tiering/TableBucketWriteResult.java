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

    @Nullable private final TieringLogSplit range;
    @Nullable private final Long wholeBucketStartOffset;
    private final long roundTimestamp;

    /** Records progress against the split assigned to the writer. */
    public TableBucketWriteResult(
            TieringSplit split,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp) {
        this(
                split.getTablePath(),
                split.getTableBucket(),
                split.getPartitionName(),
                writeResult,
                logEndOffset,
                maxTimestamp,
                split.getNumberOfSplits(),
                split.getTieringRoundTimestamp(),
                TieringLogSplit.isRange(split) ? split.asTieringLogSplit() : null,
                split.isTieringLogSplit() && !TieringLogSplit.isRange(split)
                        ? split.asTieringLogSplit().getStartingOffset()
                        : null);
    }

    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                logEndOffset,
                maxTimestamp,
                numberOfWriteResults,
                -1,
                null,
                null);
    }

    /** Captures actual progress and the planned range for one result in a tiering round. */
    public TableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long logEndOffset,
            long maxTimestamp,
            int numberOfWriteResults,
            long roundTimestamp,
            @Nullable TieringLogSplit range,
            @Nullable Long wholeBucketStartOffset) {
        this.roundTimestamp = roundTimestamp;
        this.range = range;
        this.wholeBucketStartOffset = wholeBucketStartOffset;
        this.tablePath = tablePath;
        this.tableBucket = tableBucket;
        this.partitionName = partitionName;
        this.writeResult = writeResult;
        this.logEndOffset = logEndOffset;
        this.maxTimestamp = maxTimestamp;
        this.numberOfWriteResults = numberOfWriteResults;
    }

    /** Returns the range for a bucket split into concurrent writers. */
    @Nullable
    public TieringLogSplit range() {
        return range;
    }

    /** Bucket offset used to plan this write, or null if the result carries no WAL start. */
    @Nullable
    public Long plannedBucketStartOffset() {
        if (range != null) {
            return range.getBucketStartOffset();
        }
        return wholeBucketStartOffset;
    }

    /** Returns the planning round timestamp, or -1 for results from older writers. */
    public long roundTimestamp() {
        return roundTimestamp;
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
}
