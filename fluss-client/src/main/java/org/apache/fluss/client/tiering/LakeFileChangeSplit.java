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
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableList;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Describes the data files added to and removed from a bucket between two lake snapshots. Both
 * lists are empty when only the target snapshot needs to be registered.
 */
public final class LakeFileChangeSplit extends TieringSplit {
    private static final long serialVersionUID = 1L;

    // The target snapshot already exists in the lake. For an external rewrite, baseLakeSnapshotId
    // identifies the last snapshot registered in Fluss when this split was planned. Fluss applies
    // the file changes between these snapshots to the position index before registering the target.
    private final long targetLakeSnapshotId;
    private final List<byte[]> addedFileSplits;
    private final List<String> removedFileNames;

    /** Creates a split for the base and target lake snapshots chosen during planning. */
    public LakeFileChangeSplit(
            TablePath path,
            TableBucket bucket,
            @Nullable String partition,
            int count,
            int index,
            long timestamp,
            long baseLakeSnapshotId,
            long targetLakeSnapshotId,
            List<byte[]> addedFileSplits,
            List<String> removedFileNames) {
        super(path, bucket, partition, count, false, index, timestamp, baseLakeSnapshotId);
        this.targetLakeSnapshotId = targetLakeSnapshotId;
        this.addedFileSplits = ImmutableList.copyOf(addedFileSplits);
        this.removedFileNames = ImmutableList.copyOf(removedFileNames);
    }

    static LakeFileChangeSplit forBucket(
            TablePath path,
            TableBucket bucket,
            @Nullable String partition,
            long baseLakeSnapshotId,
            long targetLakeSnapshotId,
            List<byte[]> addedFileSplits,
            List<String> removedFileNames) {
        return new LakeFileChangeSplit(
                path,
                bucket,
                partition,
                UNKNOWN_NUMBER_OF_SPLITS,
                UNKNOWN_SPLIT_INDEX,
                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                baseLakeSnapshotId,
                targetLakeSnapshotId,
                addedFileSplits,
                removedFileNames);
    }

    /**
     * Creates a split to register a snapshot without indexing any files. Fluss may have already
     * indexed a write that it committed but failed to register. An external rewrite may also leave
     * data files unchanged, as when it compacts only delete files.
     */
    static LakeFileChangeSplit empty(
            TableInfo table, long baseLakeSnapshotId, long targetLakeSnapshotId) {
        // An empty plan skips the committer. Use bucket 0 as a placeholder so one split
        // carries the target snapshot to the committer.
        return forBucket(
                table.getTablePath(),
                new TableBucket(table.getTableId(), 0),
                null,
                baseLakeSnapshotId,
                targetLakeSnapshotId,
                Collections.emptyList(),
                Collections.emptyList());
    }

    /** Returns whether this split has no data files to add to or remove from the index. */
    public boolean isEmpty() {
        return addedFileSplits.isEmpty() && removedFileNames.isEmpty();
    }

    /** Returns the lake snapshot whose position index Fluss will register. */
    public long getTargetLakeSnapshotId() {
        return targetLakeSnapshotId;
    }

    /** Returns the serialized scan tasks for the new files in this bucket. */
    public List<byte[]> getAddedFileSplits() {
        return addedFileSplits;
    }

    /** Returns the names of files to remove from the position index. */
    public List<String> getRemovedFileNames() {
        return removedFileNames;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof LakeFileChangeSplit) || !super.equals(other)) {
            return false;
        }
        LakeFileChangeSplit that = (LakeFileChangeSplit) other;
        return targetLakeSnapshotId == that.targetLakeSnapshotId;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), targetLakeSnapshotId);
    }

    @Override
    public String splitId() {
        return toSplitId("position-index-update-" + targetLakeSnapshotId + "-", tableBucket);
    }

    @Override
    public LakeFileChangeSplit copy(int count, int index, long timestamp) {
        return new LakeFileChangeSplit(
                tablePath,
                tableBucket,
                partitionName,
                count,
                index,
                timestamp,
                baseLakeSnapshotId,
                targetLakeSnapshotId,
                addedFileSplits,
                removedFileNames);
    }
}
