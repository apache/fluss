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
 * How the data files of a lake table changed between two snapshots: the added files, one split per
 * file, and the names of the removed files.
 *
 * @param <Split> the type of data split
 * @since 1.1
 */
@PublicEvolving
public final class FileChangePlan<Split extends LakeSplit> {

    private final long targetSnapshotId;
    private final List<Split> addedFiles;
    private final Map<String, Map<Integer, List<String>>> removedFiles;

    /**
     * Creates a plan.
     *
     * @param targetSnapshotId the lake snapshot the plan leads to
     * @param addedFiles the added data files, one split each
     * @param removedFiles the names of the removed data files by partition name, null for a
     *     non-partitioned table, and bucket
     */
    public FileChangePlan(
            long targetSnapshotId,
            List<Split> addedFiles,
            Map<String, Map<Integer, List<String>>> removedFiles) {
        this.targetSnapshotId = targetSnapshotId;
        this.addedFiles = checkNotNull(addedFiles);
        this.removedFiles = checkNotNull(removedFiles);
    }

    /** Returns the lake snapshot the plan leads to. */
    public long getTargetSnapshotId() {
        return targetSnapshotId;
    }

    /** Returns the added data files, one split each. */
    public List<Split> getAddedFiles() {
        return addedFiles;
    }

    /**
     * Returns the names of the removed data files by partition name, null for a non-partitioned
     * table, and bucket.
     */
    public Map<String, Map<Integer, List<String>>> getRemovedFiles() {
        return removedFiles;
    }
}
