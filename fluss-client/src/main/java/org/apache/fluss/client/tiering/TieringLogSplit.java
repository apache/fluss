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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The table split for tiering service. It's used to describe the log data of a table bucket.
 *
 * <p>For a table with deletion vectors, a split requires the deletion vectors of its bucket on a
 * lake snapshot, its base. It ends where the bucket leader's deletion vectors end, not at the
 * planned stopping offset.
 */
public class TieringLogSplit extends TieringSplit {

    private static final long serialVersionUID = 1L;

    private static final String TIERING_LOG_SPLIT_PREFIX = "tiering-log-split-";

    private final long startingOffset;
    private final long stoppingOffset;
    // the lake snapshot whose deletion vectors the split requires, -1 for the empty lake; null for
    // a split that requires none
    @Nullable private final Long baseLakeSnapshotId;

    public TieringLogSplit(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                UNKNOWN_NUMBER_OF_SPLITS);
    }

    public TieringLogSplit(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset,
            int numberOfSplits) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                numberOfSplits,
                false);
    }

    public TieringLogSplit(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset,
            int numberOfSplits,
            int splitIndex,
            long tieringRoundTimestamp) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                numberOfSplits,
                false,
                splitIndex,
                tieringRoundTimestamp,
                null);
    }

    public TieringLogSplit(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset,
            int numberOfSplits,
            boolean skipCurrentRound) {
        this(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                numberOfSplits,
                skipCurrentRound,
                UNKNOWN_SPLIT_INDEX,
                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                null);
    }

    public TieringLogSplit(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset,
            int numberOfSplits,
            boolean skipCurrentRound,
            int splitIndex,
            long tieringRoundTimestamp,
            @Nullable Long baseLakeSnapshotId) {
        super(
                tablePath,
                tableBucket,
                partitionName,
                numberOfSplits,
                skipCurrentRound,
                splitIndex,
                tieringRoundTimestamp);
        this.startingOffset = startingOffset;
        this.stoppingOffset = stoppingOffset;
        this.baseLakeSnapshotId = baseLakeSnapshotId;
    }

    /**
     * Returns a split of a table with deletion vectors, which requires the deletion vectors of its
     * bucket on lake snapshot {@code baseLakeSnapshotId} (-1 for the empty lake). The bucket's log
     * ended at {@code stoppingOffset} when the split was generated.
     */
    public static TieringLogSplit forDeletionVectors(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset,
            long baseLakeSnapshotId) {
        return new TieringLogSplit(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                UNKNOWN_NUMBER_OF_SPLITS,
                false,
                UNKNOWN_SPLIT_INDEX,
                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                baseLakeSnapshotId);
    }

    @Override
    public String splitId() {
        return toSplitId(TIERING_LOG_SPLIT_PREFIX, this.tableBucket);
    }

    public long getStartingOffset() {
        return startingOffset;
    }

    public long getStoppingOffset() {
        return stoppingOffset;
    }

    /** Returns whether the split requires the deletion vectors of its bucket. */
    public boolean requiresDeletionVectors() {
        return baseLakeSnapshotId != null;
    }

    /**
     * Returns the lake snapshot whose deletion vectors the split requires, or -1 for the empty
     * lake.
     */
    public long getBaseLakeSnapshotId() {
        checkState(
                baseLakeSnapshotId != null,
                "Split %s does not require deletion vectors.",
                splitId());
        return baseLakeSnapshotId;
    }

    /** Returns a copy of this split that ends at {@code stoppingOffset}. */
    public TieringLogSplit withStoppingOffset(long stoppingOffset) {
        checkState(
                baseLakeSnapshotId != null,
                "Split %s does not require deletion vectors.",
                splitId());
        return new TieringLogSplit(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                numberOfSplits,
                skipCurrentRound,
                splitIndex,
                tieringRoundTimestamp,
                baseLakeSnapshotId);
    }

    @Override
    public String toString() {
        return "TieringLogSplit{"
                + "tablePath="
                + tablePath
                + ", tableBucket="
                + tableBucket
                + ", partitionName='"
                + partitionName
                + '\''
                + ", numberOfSplits="
                + numberOfSplits
                + ", skipCurrentRound="
                + skipCurrentRound
                + ", startingOffset="
                + startingOffset
                + ", stoppingOffset="
                + stoppingOffset
                + ", splitIndex="
                + splitIndex
                + ", tieringRoundTimestamp="
                + tieringRoundTimestamp
                + (baseLakeSnapshotId == null ? "" : ", baseLakeSnapshotId=" + baseLakeSnapshotId)
                + '}';
    }

    @Override
    public TieringLogSplit copy(int numberOfSplits, int splitIndex, long tieringRoundTimestamp) {
        return new TieringLogSplit(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                numberOfSplits,
                skipCurrentRound,
                splitIndex,
                tieringRoundTimestamp,
                baseLakeSnapshotId);
    }

    @Override
    public boolean equals(Object object) {
        if (!(object instanceof TieringLogSplit)) {
            return false;
        }
        if (!super.equals(object)) {
            return false;
        }
        TieringLogSplit that = (TieringLogSplit) object;
        return startingOffset == that.startingOffset
                && stoppingOffset == that.stoppingOffset
                && Objects.equals(baseLakeSnapshotId, that.baseLakeSnapshotId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), startingOffset, stoppingOffset, baseLakeSnapshotId);
    }
}
