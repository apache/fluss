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
import org.apache.fluss.exception.TableNoLongerTierableException;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * A {@link LakeSource} that can detect how the data files of a table changed between two snapshots.
 * Tables with deletion vectors require it.
 *
 * @param <Split> the split type of the lake source
 * @since 1.1
 */
@PublicEvolving
public interface SupportsDataFileChangeDetection<Split extends LakeSplit> {

    /**
     * Returns how the data files changed from one snapshot to another, such as by a compaction. It
     * compares the live data files of the two snapshots and returns the added ones as splits and
     * the names of the removed ones.
     *
     * <p>It returns null if no data file was removed: the tiering writer already indexes the files
     * it appends.
     *
     * @param fromSnapshotId the snapshot to compare from, -1 for none
     * @param toSnapshotId the snapshot to compare to, null for the current one
     * @return the changes, or null if there is no {@code from} snapshot, the two snapshots are the
     *     same, or no data file was removed
     * @throws TableNoLongerTierableException if the {@code to} snapshot does not descend from the
     *     {@code from} snapshot, or its history since then expired
     * @throws IOException if an I/O error occurs
     */
    @Nullable
    DataFileChanges<Split> getDataFileChanges(long fromSnapshotId, @Nullable Long toSnapshotId)
            throws IOException;
}
