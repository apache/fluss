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

package org.apache.fluss.lake.dv.index;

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
 * The file a position index change writes last; the change is complete once it exists. It names the
 * snapshot the change applies to, the largest file id the index uses after the change, and the
 * buckets the change touches, so the change can be registered from this file alone.
 */
@Internal
public final class RecoveryManifest {

    /** The file name of a change's recovery manifest. */
    public static final String FILE_NAME = "recovery.manifest";

    private final long baseSnapshotId;
    private final long maxFileId;
    // partition id (-1 if the table is not partitioned) -> buckets the change touches
    private final Map<Long, Set<Integer>> buckets;

    public RecoveryManifest(long baseSnapshotId, long maxFileId, Map<Long, Set<Integer>> buckets) {
        this.baseSnapshotId = baseSnapshotId;
        this.maxFileId = maxFileId;
        Map<Long, Set<Integer>> sorted = new TreeMap<>();
        for (Map.Entry<Long, Set<Integer>> e : buckets.entrySet()) {
            sorted.put(e.getKey(), Collections.unmodifiableSet(new TreeSet<>(e.getValue())));
        }
        this.buckets = Collections.unmodifiableMap(sorted);
    }

    /**
     * Returns the snapshot the change applies to, or {@link LakeIndexRegistration#EMPTY_LAKE} for
     * the first change.
     */
    public long baseSnapshotId() {
        return baseSnapshotId;
    }

    /**
     * Returns the largest file id the index uses after this change, or {@link
     * LakeIndexRegistration#NO_FILE_ID} if none.
     */
    public long maxFileId() {
        return maxFileId;
    }

    /**
     * Returns the buckets the change touches, by partition id ({@code -1} if the table is not
     * partitioned).
     */
    public Map<Long, Set<Integer>> buckets() {
        return buckets;
    }

    /**
     * Returns whether the change touches the bucket, i.e. has SSTs, added files or removed files
     * for it.
     */
    public boolean touches(TableBucket bucket) {
        Set<Integer> touched = buckets.get(partitionKey(bucket));
        return touched != null && touched.contains(bucket.getBucket());
    }

    /**
     * Returns the registration of the snapshot this change leads to, with this manifest stored at
     * {@code path}.
     */
    public LakeIndexRegistration registration(String path) {
        return new LakeIndexRegistration(path, baseSnapshotId, maxFileId);
    }

    static long partitionKey(TableBucket bucket) {
        return bucket.getPartitionId() == null ? -1L : bucket.getPartitionId();
    }

    byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, RecoveryManifestJsonSerde.INSTANCE);
    }

    /**
     * Reads a manifest.
     *
     * @throws IllegalStateException if its format version is newer than this release reads
     */
    static RecoveryManifest fromJsonBytes(byte[] bytes) {
        return JsonSerdeUtils.readValue(bytes, RecoveryManifestJsonSerde.INSTANCE);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof RecoveryManifest)) {
            return false;
        }
        RecoveryManifest that = (RecoveryManifest) o;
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
        return "RecoveryManifest{base="
                + baseSnapshotId
                + ", maxFileId="
                + maxFileId
                + ", buckets="
                + buckets
                + '}';
    }
}
