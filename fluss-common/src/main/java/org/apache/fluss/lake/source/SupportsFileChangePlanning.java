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
import org.apache.fluss.exception.LakeTableTieringStoppedException;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * A {@link LakeSource} that can plan how the data files of a table changed between two snapshots.
 * Tables with deletion vectors require it.
 *
 * @param <Split> the split type of the lake source
 * @since 1.1
 */
@PublicEvolving
public interface SupportsFileChangePlanning<Split extends LakeSplit> {

    /**
     * Plans how the data files changed from one snapshot to another, such as by a compaction. It
     * compares the live data files of the two snapshots and returns the added ones as splits and
     * the names of the removed ones.
     *
     * <p>Appends need no plan, as the tiering writer indexes the files it writes, so the method
     * returns null if no data file was removed.
     *
     * @param baseSnapshotId the snapshot to compare from, -1 for none
     * @param targetSnapshotId the snapshot to compare to, null for the current one
     * @return the plan, or null if there is no base, the target is the base, or no data file was
     *     removed
     * @throws LakeTableTieringStoppedException if the target does not descend from the base, or its
     *     history since the base expired
     * @throws IOException if an I/O error occurs
     */
    @Nullable
    FileChangePlan<Split> planFileChanges(long baseSnapshotId, @Nullable Long targetSnapshotId)
            throws IOException;
}
