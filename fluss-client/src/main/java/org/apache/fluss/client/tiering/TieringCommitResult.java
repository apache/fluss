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

import org.apache.fluss.lake.committer.TieringStats;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The result of a tiering round or of processing lake file changes before resuming tiering.
 *
 * @param <Committable> the type of the lake committable
 */
public class TieringCommitResult<Committable> {

    /** The lake committable, or {@code null} if nothing was written in this round. */
    @Nullable private final Committable committable;

    /** Per-table tiering statistics collected during this round. */
    @Nullable private final TieringStats stats;

    /**
     * The target snapshot ID from {@link LakeFileChangeSplit}, or {@code null} for regular tiering.
     */
    @Nullable private final Long fileChangeTargetSnapshotId;

    /** Creates the result of a completed tiering round. */
    public TieringCommitResult(@Nullable Committable committable, @Nullable TieringStats stats) {
        this(committable, stats, null);
    }

    private TieringCommitResult(
            @Nullable Committable committable,
            @Nullable TieringStats stats,
            @Nullable Long targetLakeSnapshotId) {
        this.committable = committable;
        this.stats = stats;
        this.fileChangeTargetSnapshotId = targetLakeSnapshotId;
    }

    /** Signals that the file changes for this target are complete and tiering can be replanned. */
    public static <C> TieringCommitResult<C> lakeFileChangesProcessed(long targetLakeSnapshotId) {
        return new TieringCommitResult<>(null, null, targetLakeSnapshotId);
    }

    /** Returns whether this round processed lake file changes and tiering should resume. */
    public boolean hasProcessedLakeFileChanges() {
        return fileChangeTargetSnapshotId != null;
    }

    /** Returns the snapshot targeted by the processed lake file changes. */
    public long getTargetLakeSnapshotId() {
        return checkNotNull(fileChangeTargetSnapshotId, "No lake file changes were processed.");
    }

    /** Returns the committable to forward downstream, if any. */
    @Nullable
    public Committable getCommittable() {
        return committable;
    }

    /** Returns the tiering statistics, if any. */
    @Nullable
    public TieringStats getStats() {
        return stats;
    }
}
