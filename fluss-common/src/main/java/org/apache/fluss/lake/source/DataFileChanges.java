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

package org.apache.fluss.lake.source;

import org.apache.fluss.annotation.PublicEvolving;

import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The splits for added data files and the names of removed data files between two lake snapshots,
 * as returned by {@link SupportsDataFileChangeDetection#getDataFileChanges}.
 *
 * @param <Split> the type of data split
 * @since 1.1
 */
@PublicEvolving
public final class DataFileChanges<Split extends LakeSplit> {

    private final long snapshotId;
    private final List<Split> addedFileSplits;
    private final Map<String, Map<Integer, List<String>>> removedFiles;

    /**
     * Creates the result of a comparison.
     *
     * @param snapshotId the snapshot the comparison ended at
     * @param addedFileSplits splits covering the added data files
     * @param removedFiles the names of the removed data files by partition name, null for a
     *     non-partitioned table, and bucket
     */
    public DataFileChanges(
            long snapshotId,
            List<Split> addedFileSplits,
            Map<String, Map<Integer, List<String>>> removedFiles) {
        this.snapshotId = snapshotId;
        this.addedFileSplits = checkNotNull(addedFileSplits);
        this.removedFiles = checkNotNull(removedFiles);
    }

    /**
     * Returns the snapshot the comparison ended at: the {@code toSnapshotId} the caller passed, or
     * the current snapshot if it passed null.
     */
    public long getSnapshotId() {
        return snapshotId;
    }

    /**
     * Returns the splits for the added data files. A split may cover multiple files in the same
     * bucket and partition. For each row, {@link RowWithPosResult#getFileName()} must return one of
     * the names in {@link LakeSplit#fileNames()}.
     */
    public List<Split> getAddedFileSplits() {
        return addedFileSplits;
    }

    /**
     * Returns the names of the removed data files by partition name, null for a non-partitioned
     * table, and bucket.
     */
    public Map<String, Map<Integer, List<String>>> getRemovedFiles() {
        return removedFiles;
    }
}
