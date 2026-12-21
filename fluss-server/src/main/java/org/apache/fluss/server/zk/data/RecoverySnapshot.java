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

package org.apache.fluss.server.zk.data;

import javax.annotation.Nullable;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** The physical recovery snapshot and optional SYNC reader startup snapshot. */
public final class RecoverySnapshot {
    private final long snapshotId;
    @Nullable private final Long snapshotIdForSIWReads;

    public RecoverySnapshot(long snapshotId, @Nullable Long snapshotIdForSIWReads) {
        checkArgument(snapshotId >= 0, "Invalid recovery snapshot ID: %s", snapshotId);
        checkArgument(
                snapshotIdForSIWReads == null || snapshotIdForSIWReads >= 0,
                "Invalid SYNC index snapshot ID: %s",
                snapshotIdForSIWReads);
        this.snapshotId = snapshotId;
        this.snapshotIdForSIWReads = snapshotIdForSIWReads;
    }

    public long snapshotId() {
        return snapshotId;
    }

    @Nullable
    public Long snapshotIdForSIWReads() {
        return snapshotIdForSIWReads;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof RecoverySnapshot)) {
            return false;
        }
        RecoverySnapshot other = (RecoverySnapshot) obj;
        return snapshotId == other.snapshotId
                && Objects.equals(snapshotIdForSIWReads, other.snapshotIdForSIWReads);
    }

    @Override
    public int hashCode() {
        return Objects.hash(snapshotId, snapshotIdForSIWReads);
    }
}
