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

import org.apache.fluss.server.log.LogTablet;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Publishes WAL retention bounded by index progress and the recovery snapshot. */
@ThreadSafe
final class ReplicaIndexWatermarks {
    private final LogTablet logTablet;
    private volatile long allIndexAckedOffset;

    /** Only an active leader has a snapshot retention boundary. */
    @GuardedBy("this")
    private long snapshotRetainOffset = -1L;

    ReplicaIndexWatermarks(LogTablet logTablet, long checkpointOffset) {
        this.logTablet = logTablet;
        allIndexAckedOffset =
                Math.min(Math.max(0L, checkpointOffset), logTablet.getHighWatermark());
    }

    long allIndexAckedOffset() {
        return allIndexAckedOffset;
    }

    void onLeaderActivated(long snapshotRetainOffset) {
        long logStartOffset = logTablet.logStartOffsetExcludingLake();
        long highWatermark = logTablet.getHighWatermark();
        checkState(
                logStartOffset <= highWatermark,
                "WAL start offset %s exceeds high watermark %s for %s.",
                logStartOffset,
                highWatermark,
                logTablet.getTableBucket());
        long minRetainOffset;
        synchronized (this) {
            allIndexAckedOffset =
                    Math.max(logStartOffset, Math.min(allIndexAckedOffset, highWatermark));
            this.snapshotRetainOffset = snapshotRetainOffset;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    synchronized void onDemoted() {
        snapshotRetainOffset = -1L;
    }

    void onSnapshotCommitted(long committedOffset) {
        long minRetainOffset;
        synchronized (this) {
            if (snapshotRetainOffset < 0 || committedOffset <= snapshotRetainOffset) {
                return;
            }
            snapshotRetainOffset = committedOffset;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    void onIndexAcked(long acknowledgedOffset) {
        checkArgument(
                acknowledgedOffset >= 0,
                "Acknowledged offset must be non-negative: %s",
                acknowledgedOffset);
        long minRetainOffset;
        synchronized (this) {
            long ackedOffset = Math.min(acknowledgedOffset, logTablet.getHighWatermark());
            if (snapshotRetainOffset < 0 || ackedOffset <= allIndexAckedOffset) {
                return;
            }
            allIndexAckedOffset = ackedOffset;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    void onFollowerFetch(long leaderMinRetainOffset, long leaderAckedOffset) {
        long minRetainOffset;
        synchronized (this) {
            long ackedOffset = Math.min(leaderAckedOffset, logTablet.getHighWatermark());
            allIndexAckedOffset = Math.max(allIndexAckedOffset, ackedOffset);
            minRetainOffset = Math.min(leaderMinRetainOffset, allIndexAckedOffset);
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    synchronized void onLogTruncated() {
        allIndexAckedOffset = Math.min(allIndexAckedOffset, logTablet.getHighWatermark());
    }

    @GuardedBy("this")
    private long leaderMinRetainOffset() {
        return Math.min(snapshotRetainOffset, allIndexAckedOffset);
    }
}
