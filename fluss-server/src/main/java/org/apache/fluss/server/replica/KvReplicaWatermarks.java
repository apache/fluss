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

import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.server.log.LogTablet;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Publishes KV WAL retention bounded by the recovery snapshot and any secondary indexes. */
@ThreadSafe
final class KvReplicaWatermarks {
    private final LogTablet logTablet;
    private volatile boolean hasIndexes;
    private volatile boolean hasSyncIndex;
    private volatile long latestSnapshotLogOffset = -1L;
    private volatile long allIndexAckedOffset;
    private volatile long syncIndexAckedOffset = -1L;

    /** A negative boundary fences snapshot callbacks after demotion. */
    @GuardedBy("this")
    private long snapshotRetainOffset = -1L;

    KvReplicaWatermarks(
            LogTablet logTablet,
            Schema schema,
            ReplicaWatermarkCheckpoints.Reader watermarkReader) {
        this.logTablet = logTablet;
        hasIndexes = !schema.getIndexes().isEmpty();
        hasSyncIndex =
                schema.getIndexes().stream()
                        .anyMatch(index -> index.getVisibility() == IndexVisibility.SYNC);
        if (hasIndexes) {
            long checkpointOffset =
                    watermarkReader.readAllIndexAckedOffset(logTablet.getTableBucket());
            allIndexAckedOffset =
                    Math.min(Math.max(0L, checkpointOffset), logTablet.getHighWatermark());
        } else {
            allIndexAckedOffset = -1L;
        }
    }

    long syncIndexAckedOffset() {
        return syncIndexAckedOffset;
    }

    long allIndexAckedOffset() {
        return allIndexAckedOffset;
    }

    boolean hasSyncIndex() {
        return hasSyncIndex;
    }

    // Unindexed KV tables can use the restore offset before replay. Indexed tables must wait
    // until the WAL start and high watermark are available to bound index progress.
    void publishRecoveryBoundary(long restoreStartOffset) {
        if (!hasIndexes) {
            logTablet.updateMinRetainOffset(restoreStartOffset);
        }
    }

    void onLeaderActivated(long restoreStartOffset, long syncSnapshotOffset) {
        if (!hasIndexes) {
            synchronized (this) {
                latestSnapshotLogOffset = restoreStartOffset;
                snapshotRetainOffset = restoreStartOffset;
            }
            return;
        }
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
            latestSnapshotLogOffset = restoreStartOffset;
            allIndexAckedOffset =
                    Math.max(logStartOffset, Math.min(allIndexAckedOffset, highWatermark));
            syncIndexAckedOffset =
                    syncSnapshotOffset < 0
                            ? -1L
                            : Math.min(
                                    highWatermark,
                                    Math.max(allIndexAckedOffset, syncSnapshotOffset));
            snapshotRetainOffset =
                    syncSnapshotOffset < 0
                            ? restoreStartOffset
                            : Math.min(restoreStartOffset, syncSnapshotOffset);
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    synchronized void onDemoted() {
        latestSnapshotLogOffset = -1L;
        snapshotRetainOffset = -1L;
        syncIndexAckedOffset = -1L;
    }

    long latestSnapshotLogOffset() {
        return latestSnapshotLogOffset;
    }

    boolean onIndexesUpdated(
            Schema newSchema,
            long syncAckedOffset,
            long allAckedOffset,
            long fallbackSnapshotOffset) {
        boolean newHasIndexes = !newSchema.getIndexes().isEmpty();
        boolean newHasSyncIndex =
                newSchema.getIndexes().stream()
                        .anyMatch(index -> index.getVisibility() == IndexVisibility.SYNC);
        long minRetainOffset = -1L;
        boolean syncBoundaryChanged;
        synchronized (this) {
            boolean hadSyncIndex = hasSyncIndex;
            long previous = syncIndexAckedOffset;
            hasIndexes = newHasIndexes;
            hasSyncIndex = newHasSyncIndex;
            if (!hasSyncIndex) {
                syncIndexAckedOffset = -1L;
            }
            if (!hasIndexes) {
                allIndexAckedOffset = -1L;
            }
            if (snapshotRetainOffset >= 0) {
                if (!hasSyncIndex) {
                    snapshotRetainOffset =
                            Math.max(
                                    snapshotRetainOffset,
                                    Math.max(fallbackSnapshotOffset, latestSnapshotLogOffset));
                }
                long highWatermark = logTablet.getHighWatermark();
                if (hasSyncIndex && syncAckedOffset >= 0) {
                    syncIndexAckedOffset =
                            Math.min(
                                    highWatermark, Math.max(syncIndexAckedOffset, syncAckedOffset));
                }
                if (hasIndexes && allAckedOffset >= 0) {
                    allIndexAckedOffset =
                            Math.min(highWatermark, Math.max(allIndexAckedOffset, allAckedOffset));
                }
                minRetainOffset = leaderMinRetainOffset();
            }
            syncBoundaryChanged =
                    (hadSyncIndex && !hasSyncIndex) || syncIndexAckedOffset > previous;
        }
        if (minRetainOffset >= 0) {
            logTablet.updateMinRetainOffset(minRetainOffset);
        }
        return syncBoundaryChanged;
    }

    void onSnapshotCommitted(long snapshotOffset, long retainOffset) {
        long minRetainOffset;
        synchronized (this) {
            if (snapshotRetainOffset < 0) {
                return;
            }
            latestSnapshotLogOffset = Math.max(latestSnapshotLogOffset, snapshotOffset);
            long committedOffset = hasSyncIndex ? retainOffset : latestSnapshotLogOffset;
            if (committedOffset <= snapshotRetainOffset) {
                return;
            }
            snapshotRetainOffset = committedOffset;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    void onIndexAcked(long syncAckedOffset, long allAckedOffset) {
        checkArgument(
                allAckedOffset >= 0,
                "Acknowledged offset must be non-negative: %s",
                allAckedOffset);
        long minRetainOffset;
        synchronized (this) {
            if (!hasIndexes || snapshotRetainOffset < 0) {
                return;
            }
            long highWatermark = logTablet.getHighWatermark();
            if (syncIndexAckedOffset >= 0) {
                syncIndexAckedOffset =
                        Math.min(highWatermark, Math.max(syncIndexAckedOffset, syncAckedOffset));
            }
            long ackedOffset = Math.min(allAckedOffset, highWatermark);
            if (ackedOffset <= allIndexAckedOffset) {
                return;
            }
            allIndexAckedOffset = ackedOffset;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    void onFollowerWatermarks(long leaderMinRetainOffset, long leaderAckedOffset) {
        if (!hasIndexes) {
            logTablet.updateMinRetainOffset(leaderMinRetainOffset);
            return;
        }
        if (leaderAckedOffset < 0) {
            return;
        }
        long minRetainOffset;
        synchronized (this) {
            long ackedOffset = Math.min(leaderAckedOffset, logTablet.getHighWatermark());
            allIndexAckedOffset = Math.max(allIndexAckedOffset, ackedOffset);
            minRetainOffset = Math.min(leaderMinRetainOffset, allIndexAckedOffset);
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    synchronized void onLogTruncated() {
        long highWatermark = logTablet.getHighWatermark();
        allIndexAckedOffset = Math.min(allIndexAckedOffset, highWatermark);
        syncIndexAckedOffset = Math.min(syncIndexAckedOffset, highWatermark);
    }

    @GuardedBy("this")
    private long leaderMinRetainOffset() {
        return Math.min(snapshotRetainOffset, hasIndexes ? allIndexAckedOffset : Long.MAX_VALUE);
    }
}
