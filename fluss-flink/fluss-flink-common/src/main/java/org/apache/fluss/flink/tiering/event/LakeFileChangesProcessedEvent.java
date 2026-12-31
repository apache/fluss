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

package org.apache.fluss.flink.tiering.event;

import org.apache.flink.api.connector.source.SourceEvent;

/** Signals that the enumerator can resume tiering after processing lake file changes. */
public final class LakeFileChangesProcessedEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final long tableId;
    private final long targetLakeSnapshotId;

    /** Creates a completion event for the file changes planned for a target snapshot. */
    public LakeFileChangesProcessedEvent(long tableId, long targetLakeSnapshotId) {
        this.tableId = tableId;
        this.targetLakeSnapshotId = targetLakeSnapshotId;
    }

    /** Returns the ID of the table being tiered. */
    public long getTableId() {
        return tableId;
    }

    /** Returns the target snapshot ID of the completed file change splits. */
    public long getTargetLakeSnapshotId() {
        return targetLakeSnapshotId;
    }
}
