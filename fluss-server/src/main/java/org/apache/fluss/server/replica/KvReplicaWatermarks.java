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

import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.zk.ZooKeeperClient;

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
    private volatile long allIndexAckedOffset;
    private volatile long syncIndexAckedOffset = -1L;

    /** A negative boundary fences snapshot callbacks after demotion. */
    @GuardedBy("this")
    private long snapshotRetainOffset = -1L;

    @GuardedBy("this")
    private long latestSnapshotOffset = -1L;

    enum SyncAckState {
        NO_SYNC_INDEX,
        DEMOTED,
        PENDING,
        ACKNOWLEDGED
    }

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

    boolean hasSyncIndex() {
        return hasSyncIndex;
    }

    synchronized SyncAckState checkSyncAck(long requiredOffset) {
        if (!hasSyncIndex) {
            return SyncAckState.NO_SYNC_INDEX;
        }
        if (syncIndexAckedOffset < 0) {
            return SyncAckState.DEMOTED;
        }
        return Math.min(logTablet.getHighWatermark(), syncIndexAckedOffset) >= requiredOffset
                ? SyncAckState.ACKNOWLEDGED
                : SyncAckState.PENDING;
    }

    long syncIndexAckedOffset() {
        return syncIndexAckedOffset;
    }

    long allIndexAckedOffset() {
        return allIndexAckedOffset;
    }

    // Unindexed KV tables can use the restore offset before replay. Indexed tables must wait
    // until the WAL start and high watermark are available to bound index progress.
    void publishRecoveryBoundary(long restoreStartOffset) {
        if (!hasIndexes) {
            logTablet.updateMinRetainOffset(restoreStartOffset);
        }
    }

    static long resolveSyncSnapshotOffset(ZooKeeperClient zkClient, TableBucket tableBucket) {
        try {
            return zkClient.getSyncSnapshotOffset(tableBucket);
        } catch (Exception e) {
            throw new KvStorageException("Cannot resolve SYNC snapshot for " + tableBucket, e);
        }
    }

    void onLeaderActivated(long restoreStartOffset, long syncSnapshotOffset) {
        if (!hasIndexes) {
            synchronized (this) {
                snapshotRetainOffset = restoreStartOffset;
                latestSnapshotOffset = restoreStartOffset;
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
        checkArgument(
                !hasSyncIndex || syncSnapshotOffset >= 0,
                "Invalid SYNC snapshot offset %s for %s.",
                syncSnapshotOffset,
                logTablet.getTableBucket());
        long minRetainOffset;
        synchronized (this) {
            allIndexAckedOffset =
                    Math.max(logStartOffset, Math.min(allIndexAckedOffset, highWatermark));
            syncIndexAckedOffset =
                    hasSyncIndex
                            ? Math.min(
                                    highWatermark,
                                    Math.max(allIndexAckedOffset, syncSnapshotOffset))
                            : -1L;
            snapshotRetainOffset =
                    hasSyncIndex
                            ? Math.min(restoreStartOffset, syncSnapshotOffset)
                            : restoreStartOffset;
            minRetainOffset = leaderMinRetainOffset();
            latestSnapshotOffset = restoreStartOffset;
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    synchronized void onDemoted() {
        snapshotRetainOffset = -1L;
        latestSnapshotOffset = -1L;
        syncIndexAckedOffset = -1L;
    }

    void onSnapshotCommitted(long committedOffset, long retainOffset) {
        long minRetainOffset;
        synchronized (this) {
            if (snapshotRetainOffset < 0) {
                return;
            }
            latestSnapshotOffset = Math.max(latestSnapshotOffset, committedOffset);
            long boundary = hasSyncIndex ? retainOffset : latestSnapshotOffset;
            if (boundary <= snapshotRetainOffset) {
                return;
            }
            snapshotRetainOffset = boundary;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
    }

    boolean onIndexAcked(long syncAckedOffset, long allAckedOffset) {
        checkArgument(
                allAckedOffset >= 0,
                "Acknowledged offset must be non-negative: %s",
                allAckedOffset);
        boolean advanced;
        long minRetainOffset;
        synchronized (this) {
            if (!hasIndexes || snapshotRetainOffset < 0) {
                return false;
            }
            long highWatermark = logTablet.getHighWatermark();
            long previousSync = syncIndexAckedOffset;
            if (syncIndexAckedOffset >= 0) {
                syncIndexAckedOffset =
                        Math.min(highWatermark, Math.max(syncIndexAckedOffset, syncAckedOffset));
            }
            advanced = syncIndexAckedOffset > previousSync;
            long ackedOffset = Math.min(allAckedOffset, highWatermark);
            if (ackedOffset <= allIndexAckedOffset) {
                return advanced;
            }
            allIndexAckedOffset = ackedOffset;
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
        return advanced;
    }

    boolean onIndexesChanged(Schema schema, long syncAckedOffset, long allAckedOffset) {
        boolean nextHasIndexes = !schema.getIndexes().isEmpty();
        boolean nextHasSyncIndex =
                schema.getIndexes().stream()
                        .anyMatch(index -> index.getVisibility() == IndexVisibility.SYNC);
        boolean wake;
        long minRetainOffset;
        synchronized (this) {
            wake = hasSyncIndex && !nextHasSyncIndex;
            hasIndexes = nextHasIndexes;
            hasSyncIndex = nextHasSyncIndex;
            if (!hasSyncIndex) {
                syncIndexAckedOffset = -1L;
            }
            if (!hasIndexes) {
                allIndexAckedOffset = -1L;
            }
            if (snapshotRetainOffset < 0) {
                return false;
            }
            long hw = logTablet.getHighWatermark();
            if (syncIndexAckedOffset >= 0 && syncAckedOffset >= 0) {
                long nextSync = Math.min(hw, Math.max(syncIndexAckedOffset, syncAckedOffset));
                wake |= nextSync > syncIndexAckedOffset;
                syncIndexAckedOffset = nextSync;
            }
            if (hasIndexes && allAckedOffset >= 0) {
                allIndexAckedOffset = Math.min(hw, Math.max(allIndexAckedOffset, allAckedOffset));
            }
            if (!hasSyncIndex) {
                snapshotRetainOffset = latestSnapshotOffset;
            }
            minRetainOffset = leaderMinRetainOffset();
        }
        logTablet.updateMinRetainOffset(minRetainOffset);
        return wake;
    }

    void onFollowerWatermarks(long leaderMinRetainOffset, long leaderAckedOffset) {
        if (!hasIndexes) {
            logTablet.updateMinRetainOffset(leaderMinRetainOffset);
            return;
        }
        long minRetainOffset = leaderMinRetainOffset;
        synchronized (this) {
            if (hasIndexes) {
                if (leaderAckedOffset < 0) {
                    return;
                }
                long ackedOffset = Math.min(leaderAckedOffset, logTablet.getHighWatermark());
                allIndexAckedOffset = Math.max(allIndexAckedOffset, ackedOffset);
                minRetainOffset = Math.min(leaderMinRetainOffset, allIndexAckedOffset);
            }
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
