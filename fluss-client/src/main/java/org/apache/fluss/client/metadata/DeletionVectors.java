/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.metadata;

import org.apache.fluss.annotation.PublicEvolving;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The deletion vectors of a bucket of a primary key table with deletion vectors, on a lake
 * snapshot, as the bucket's leader serves them. They cover the bucket's log from {@link
 * #getLogStartOffset()}, the snapshot's readable offset, up to {@link #getLogEndOffset()}:
 *
 * <ul>
 *   <li>the log deletion vector holds the offsets in that range whose versions a change in the
 *       range supersedes;
 *   <li>the lake deletion vectors hold, per data file of the snapshot, the positions of the rows
 *       whose keys changed in that range.
 * </ul>
 *
 * <p>Each vector is a serialized 64-bit Roaring bitmap.
 *
 * @since 1.1
 */
@PublicEvolving
public final class DeletionVectors {

    private final long lakeSnapshotId;
    private final long logStartOffset;
    private final long logEndOffset;
    @Nullable private final byte[] logDeletionVector;
    private final Map<String, byte[]> lakeDeletionVectors;

    /**
     * Creates the deletion vectors of a bucket.
     *
     * @param lakeSnapshotId the lake snapshot they are on, -1 for the empty lake
     * @param logDeletionVector the log deletion vector, or null if it holds no offsets
     * @param lakeDeletionVectors the lake deletion vectors, by the path of their data file
     */
    public DeletionVectors(
            long lakeSnapshotId,
            long logStartOffset,
            long logEndOffset,
            @Nullable byte[] logDeletionVector,
            Map<String, byte[]> lakeDeletionVectors) {
        this.lakeSnapshotId = lakeSnapshotId;
        this.logStartOffset = logStartOffset;
        this.logEndOffset = logEndOffset;
        this.logDeletionVector = logDeletionVector;
        this.lakeDeletionVectors =
                Collections.unmodifiableMap(new LinkedHashMap<>(lakeDeletionVectors));
    }

    /** Returns the lake snapshot the deletion vectors are on, -1 for the empty lake. */
    public long getLakeSnapshotId() {
        return lakeSnapshotId;
    }

    /** Returns the first log offset the deletion vectors cover. */
    public long getLogStartOffset() {
        return logStartOffset;
    }

    /** Returns the log offset the deletion vectors cover up to, exclusive. */
    public long getLogEndOffset() {
        return logEndOffset;
    }

    /** Returns the serialized log deletion vector, or null if it holds no offsets. */
    @Nullable
    public byte[] getLogDeletionVector() {
        return logDeletionVector;
    }

    /** Returns the serialized lake deletion vectors, by the path of their data file. */
    public Map<String, byte[]> getLakeDeletionVectors() {
        return lakeDeletionVectors;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DeletionVectors)) {
            return false;
        }
        DeletionVectors that = (DeletionVectors) o;
        if (lakeSnapshotId != that.lakeSnapshotId
                || logStartOffset != that.logStartOffset
                || logEndOffset != that.logEndOffset
                || !Arrays.equals(logDeletionVector, that.logDeletionVector)
                || !lakeDeletionVectors.keySet().equals(that.lakeDeletionVectors.keySet())) {
            return false;
        }
        for (Map.Entry<String, byte[]> entry : lakeDeletionVectors.entrySet()) {
            if (!Arrays.equals(entry.getValue(), that.lakeDeletionVectors.get(entry.getKey()))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        int hash =
                Objects.hash(
                        lakeSnapshotId,
                        logStartOffset,
                        logEndOffset,
                        Arrays.hashCode(logDeletionVector));
        for (Map.Entry<String, byte[]> entry : lakeDeletionVectors.entrySet()) {
            hash += entry.getKey().hashCode() ^ Arrays.hashCode(entry.getValue());
        }
        return hash;
    }

    @Override
    public String toString() {
        return "DeletionVectors{"
                + "lakeSnapshotId="
                + lakeSnapshotId
                + ", logStartOffset="
                + logStartOffset
                + ", logEndOffset="
                + logEndOffset
                + ", logDeletionVectorBytes="
                + (logDeletionVector == null ? 0 : logDeletionVector.length)
                + ", lakeDeletionVectorFiles="
                + lakeDeletionVectors.size()
                + '}';
    }
}
