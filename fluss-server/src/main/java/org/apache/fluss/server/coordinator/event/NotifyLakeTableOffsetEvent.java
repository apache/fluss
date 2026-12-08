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

package org.apache.fluss.server.coordinator.event;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;

import java.util.Map;
import java.util.Set;

/** An event for notify lake table offset to local tablet servers. */
public class NotifyLakeTableOffsetEvent implements CoordinatorEvent {

    private final Map<Long, LakeTableSnapshot> lakeTableSnapshots;
    private final Map<Long, Map<TableBucket, Long>> tableMaxTieredTimestamps;
    private final Set<Long> snapshotCommitTableIds;

    public NotifyLakeTableOffsetEvent(
            Map<Long, LakeTableSnapshot> lakeTableSnapshots,
            Map<Long, Map<TableBucket, Long>> tableMaxTieredTimestamps,
            Set<Long> snapshotCommitTableIds) {
        this.lakeTableSnapshots = lakeTableSnapshots;
        this.tableMaxTieredTimestamps = tableMaxTieredTimestamps;
        this.snapshotCommitTableIds = snapshotCommitTableIds;
    }

    /** Tables whose commit was attempted, including commits with an uncertain outcome. */
    public Set<Long> getSnapshotCommitTableIds() {
        return snapshotCommitTableIds;
    }

    public Map<Long, LakeTableSnapshot> getLakeTableSnapshots() {
        return lakeTableSnapshots;
    }

    public Map<Long, Map<TableBucket, Long>> getTableMaxTieredTimestamps() {
        return tableMaxTieredTimestamps;
    }
}
