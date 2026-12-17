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

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The manifest of a whole position index delta ({@code rowpos-delta.manifest}), which the delta
 * writes last; the delta is complete once it exists. It names the snapshot the delta applies to,
 * the largest file id the index uses after the delta, and the buckets the delta touches. A reader
 * checks it before it reads a bucket's part, and a delta can be registered from it alone.
 */
@Internal
public final class RowPosDeltaManifest {

    /** The file name of a delta manifest. */
    public static final String FILE_NAME = "rowpos-delta.manifest";

    private final long baseSnapshotId;
    private final long maxFileId;
    // partition id (-1 if the table is not partitioned) -> buckets the delta touches
    private final Map<Long, Set<Integer>> buckets;

    public RowPosDeltaManifest(
            long baseSnapshotId, long maxFileId, Map<Long, Set<Integer>> buckets) {
        this.baseSnapshotId = baseSnapshotId;
        this.maxFileId = maxFileId;
        Map<Long, Set<Integer>> sorted = new TreeMap<>();
        for (Map.Entry<Long, Set<Integer>> e : buckets.entrySet()) {
            sorted.put(e.getKey(), Collections.unmodifiableSet(new TreeSet<>(e.getValue())));
        }
        this.buckets = Collections.unmodifiableMap(sorted);
    }

    /**
     * Returns the snapshot the delta applies to, or {@link LakeIndexRegistration#EMPTY_LAKE} for
     * the first delta.
     */
    public long getBaseSnapshotId() {
        return baseSnapshotId;
    }

    /**
     * Returns the largest file id the index uses after this delta, or {@link
     * LakeIndexRegistration#NO_FILE_ID} if none.
     */
    public long getMaxFileId() {
        return maxFileId;
    }

    /**
     * Returns the buckets the delta touches, by partition id ({@code -1} if the table is not
     * partitioned).
     */
    public Map<Long, Set<Integer>> getBuckets() {
        return buckets;
    }

    /**
     * Returns whether the delta touches the bucket, i.e. has SSTs, added files or removed files for
     * it.
     */
    public boolean touches(TableBucket bucket) {
        Set<Integer> touched = buckets.get(partitionKey(bucket));
        return touched != null && touched.contains(bucket.getBucket());
    }

    /**
     * Returns the registration of the snapshot this delta leads to, with this manifest stored at
     * {@code path}.
     */
    public LakeIndexRegistration registration(String path) {
        return new LakeIndexRegistration(path, baseSnapshotId, maxFileId);
    }

    static long partitionKey(TableBucket bucket) {
        return bucket.getPartitionId() == null ? -1L : bucket.getPartitionId();
    }

    byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, RowPosDeltaManifestJsonSerde.INSTANCE);
    }

    /**
     * Reads a manifest.
     *
     * @throws IllegalArgumentException if this release cannot read its format version
     */
    static RowPosDeltaManifest fromJsonBytes(byte[] bytes) {
        return JsonSerdeUtils.readValue(bytes, RowPosDeltaManifestJsonSerde.INSTANCE);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof RowPosDeltaManifest)) {
            return false;
        }
        RowPosDeltaManifest that = (RowPosDeltaManifest) o;
        return baseSnapshotId == that.baseSnapshotId
                && maxFileId == that.maxFileId
                && buckets.equals(that.buckets);
    }

    @Override
    public int hashCode() {
        return Objects.hash(baseSnapshotId, maxFileId, buckets);
    }

    @Override
    public String toString() {
        return "RowPosDeltaManifest{base="
                + baseSnapshotId
                + ", maxFileId="
                + maxFileId
                + ", buckets="
                + buckets
                + '}';
    }
}
