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

package org.apache.fluss.server.replica;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.entity.FollowerFetchOffsets;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Tracks index progress across roles and fences snapshot callbacks by leader epoch. */
@ThreadSafe
final class ReplicaIndexWatermarks {
    private final Object lock = new Object();
    private volatile long allIndexAckedOffset;

    @GuardedBy("lock")
    private long snapshotMinRetainOffset;

    @GuardedBy("lock")
    private int activeLeaderEpoch = -1;

    ReplicaIndexWatermarks(long initialAllIndexAckedOffset) {
        allIndexAckedOffset = initialAllIndexAckedOffset;
    }

    long allIndexAckedOffset() {
        return allIndexAckedOffset;
    }

    @VisibleForTesting
    long snapshotMinRetainOffset() {
        synchronized (lock) {
            return snapshotMinRetainOffset;
        }
    }

    long onLeaderActivated(
            TableBucket tableBucket,
            int leaderEpoch,
            long walStartOffset,
            long highWatermark,
            long snapshotOffset,
            boolean hasSyncIndexes) {
        checkState(
                walStartOffset <= highWatermark,
                "WAL start offset %s exceeds high watermark %s for %s.",
                walStartOffset,
                highWatermark,
                tableBucket);
        synchronized (lock) {
            allIndexAckedOffset =
                    Math.max(walStartOffset, Math.min(allIndexAckedOffset, highWatermark));
            snapshotMinRetainOffset = hasSyncIndexes ? 0L : snapshotOffset;
            activeLeaderEpoch = leaderEpoch;
            return Math.min(snapshotMinRetainOffset, allIndexAckedOffset);
        }
    }

    void onDemoted() {
        synchronized (lock) {
            activeLeaderEpoch = -1;
            snapshotMinRetainOffset = 0L;
        }
    }

    long onSnapshotCommitted(int snapshotLeaderEpoch, long snapshotOffset, boolean hasSyncIndexes) {
        synchronized (lock) {
            if (activeLeaderEpoch != snapshotLeaderEpoch) {
                return -1L;
            }
            if (hasSyncIndexes) {
                snapshotMinRetainOffset = 0L;
            } else if (snapshotOffset > snapshotMinRetainOffset) {
                snapshotMinRetainOffset = snapshotOffset;
            }
            return Math.min(snapshotMinRetainOffset, allIndexAckedOffset);
        }
    }

    long onIndexAcked(long acknowledgedOffset, long highWatermark) {
        checkArgument(
                acknowledgedOffset >= 0,
                "Acknowledged offset must be non-negative: %s",
                acknowledgedOffset);
        synchronized (lock) {
            if (activeLeaderEpoch < 0) {
                return -1L;
            }
            long bounded = Math.min(acknowledgedOffset, highWatermark);
            if (bounded <= allIndexAckedOffset) {
                return -1L;
            }
            allIndexAckedOffset = bounded;
            return Math.min(snapshotMinRetainOffset, allIndexAckedOffset);
        }
    }

    long onFollowerFetch(FollowerFetchOffsets offsets, long highWatermark) {
        if (!offsets.hasAllIndexAckedOffset()) {
            return -1L;
        }
        synchronized (lock) {
            long bounded = Math.min(offsets.getAllIndexAckedOffset(), highWatermark);
            if (bounded > allIndexAckedOffset) {
                allIndexAckedOffset = bounded;
            }
            return Math.min(offsets.getMinRetainOffset(), allIndexAckedOffset);
        }
    }

    void onLogTruncated(long highWatermark) {
        synchronized (lock) {
            if (allIndexAckedOffset > highWatermark) {
                allIndexAckedOffset = highWatermark;
            }
        }
    }
}
