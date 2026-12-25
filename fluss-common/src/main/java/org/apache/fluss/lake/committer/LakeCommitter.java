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

package org.apache.fluss.lake.committer;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The LakeCommitter interface for committing write results. It extends the AutoCloseable interface
 * to ensure resources are released after use.
 *
 * @param <WriteResult> the type of the write result
 * @param <CommittableT> the type of the committable object
 * @since 0.7
 */
@PublicEvolving
public interface LakeCommitter<WriteResult, CommittableT> extends AutoCloseable {

    /**
     * The property key used to store the file path of lake table bucket offsets in snapshot
     * properties.
     */
    String FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY = "fluss-offsets";

    /** Snapshot property that stores the path to the position index delta manifest. */
    String FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY =
            "fluss-position-index-delta-manifest";

    /**
     * Converts a list of write results to a committable object.
     *
     * @param writeResults the list of write results
     * @return the committable object
     * @throws IOException if an I/O error occurs
     */
    CommittableT toCommittable(List<WriteResult> writeResults) throws IOException;

    /**
     * Commits the given committable object.
     *
     * <p>For a table with deletion vectors, the data and delete files must land in one lake commit,
     * on the base snapshot ({@link CommitContext#baseSnapshotId()}) or on a later one that rewrote
     * no data file. The latest snapshot committed by Fluss must be protected from expiration.
     *
     * @param committable the committable object
     * @param context the snapshot properties and tiered log end offsets for this commit
     * @return the commit result, which always includes the latest committed snapshot ID and may
     *     optionally contain distinct readable snapshot information if the physical tiered offsets
     *     do not yet represent a consistent readable state (e.g., in Paimon DV tables where the
     *     tiered log records may still in level0 which is not readable).
     * @throws LakeBaseChangedException if the base snapshot is no longer valid for this commit
     * @throws LakeCommitRejectedException if the lake definitely rejected the commit
     * @throws TableNoLongerTierableException if the table can no longer be tiered safely.
     *     Implementations must throw this exception only before committing any changes, as the
     *     caller may delete the files prepared for this commit.
     * @throws IOException for other failures. If the commit outcome is unknown, the caller must
     *     keep the files because the lake may have already committed them.
     */
    LakeCommitResult commit(CommittableT committable, CommitContext context) throws IOException;

    /** Context for committing a lake snapshot. */
    final class CommitContext {
        private final Map<String, String> snapshotProperties;
        private final Map<TableBucket, Long> tieredLogEndOffsets;
        private final long baseSnapshotId;

        /**
         * Creates a commit context.
         *
         * @param snapshotProperties the properties stored in the lake snapshot
         * @param tieredLogEndOffsets the previous lake snapshot offsets merged with this commit's
         *     log end offsets
         */
        public CommitContext(
                Map<String, String> snapshotProperties,
                Map<TableBucket, Long> tieredLogEndOffsets) {
            this(snapshotProperties, tieredLogEndOffsets, -1L);
        }

        /**
         * Creates a commit context with a base snapshot.
         *
         * @param snapshotProperties the properties stored in the lake snapshot
         * @param tieredLogEndOffsets this round's log end offsets for tables with Fluss deletion
         *     vectors, or the offsets merged with the previous snapshot otherwise
         * @param baseSnapshotId the lake snapshot the commit is based on, -1 for none
         */
        public CommitContext(
                Map<String, String> snapshotProperties,
                Map<TableBucket, Long> tieredLogEndOffsets,
                long baseSnapshotId) {
            this.snapshotProperties = checkNotNull(snapshotProperties);
            this.tieredLogEndOffsets = checkNotNull(tieredLogEndOffsets);
            this.baseSnapshotId = baseSnapshotId;
        }

        /** Returns the properties stored in the lake snapshot. */
        public Map<String, String> snapshotProperties() {
            return snapshotProperties;
        }

        /**
         * Returns the tiered log end offsets. For tables with Fluss deletion vectors, this map
         * covers only the current round. The offsets file referenced by the snapshot properties
         * covers all tiered buckets.
         */
        public Map<TableBucket, Long> tieredLogEndOffsets() {
            return tieredLogEndOffsets;
        }

        /** Returns the lake snapshot the commit is based on, or -1 if none. */
        public long baseSnapshotId() {
            return baseSnapshotId;
        }
    }

    /**
     * Aborts the given committable object.
     *
     * <p>For a table with deletion vectors, it deletes only files the committable wrote, never one
     * a lake snapshot references.
     *
     * @param committable the committable object
     * @throws IOException if an I/O error occurs
     */
    void abort(CommittableT committable) throws IOException;

    /**
     * Returns the properties of the specified snapshot. Required for tables with deletion vectors.
     *
     * @throws IOException if the snapshot is unavailable
     * @throws UnsupportedOperationException if the lake cannot read snapshot properties
     */
    default Map<String, String> getSnapshotProperties(long snapshotId) throws IOException {
        throw new UnsupportedOperationException("Reading snapshot properties is not supported.");
    }

    /**
     * Get missing lake snapshot that has been committed to lake but didn't commit to fluss.
     *
     * @param latestLakeSnapshotIdOfFluss the latest lake snapshot id in fluss, used to judge which
     *     lake snapshot is missing.
     * @return the missing lake snapshot, returns null if no any missing snapshot found
     * @throws IOException if an I/O error occurs
     */
    @Nullable
    CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long latestLakeSnapshotIdOfFluss)
            throws IOException;
}
