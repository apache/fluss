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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTable.LakeSnapshotMetadata;
import org.apache.fluss.utils.function.SupplierWithException;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Downloads what moves a bucket's {@link PositionIndex} to the latest registered lake snapshot. */
@Internal
public final class PositionIndexLoader {

    private final TableBucket tableBucket;
    private final PositionIndexStore store;
    private final SupplierWithException<Optional<LakeTable>, Exception> lakeTableSupplier;

    public PositionIndexLoader(
            TableBucket tableBucket,
            PositionIndexStore store,
            SupplierWithException<Optional<LakeTable>, Exception> lakeTableSupplier) {
        this.tableBucket = tableBucket;
        this.store = store;
        this.lakeTableSupplier = lakeTableSupplier;
    }

    /**
     * Loads the latest lake snapshot into {@code localDir}, or returns null if it is {@code
     * currentSnapshotId} or there is none.
     */
    @Nullable
    LoadedSnapshot loadLatestSnapshot(long currentSnapshotId, File localDir) throws Exception {
        LakeTable lakeTable = lakeTableSupplier.get().orElse(LakeTable.EMPTY);
        LakeSnapshotMetadata latest = lakeTable.getLatestLakeSnapshotMetadata();
        if (latest == null || latest.getSnapshotId() == currentSnapshotId) {
            return null;
        }
        // A bucket that has never been tiered has no registered offset, so all its changes are
        // still in the log.
        long lakeSnapshotEndOffset =
                lakeTable.getOrReadLatestTableSnapshot().getLogEndOffset(tableBucket).orElse(0L);
        List<RegisteredIndexDelta> registeredDeltas = lakeTable.getRegisteredIndexDeltas();
        List<RegisteredIndexDelta> incrementalDeltas =
                findIncrementalDeltas(registeredDeltas, currentSnapshotId);
        if (incrementalDeltas != null) {
            return new LoadedSnapshot(
                    new SnapshotMetadata(registeredDeltas),
                    lakeSnapshotEndOffset,
                    false,
                    null,
                    downloadDeltas(incrementalDeltas, localDir));
        }
        // The history always has the current snapshot of a bucket that is in the lake. The leader
        // of a bucket that isn't can fall behind it, but its index is still empty, so it can
        // start over. PositionIndex#initialize checks this.
        return loadInitialSnapshot(lakeTable, registeredDeltas, lakeSnapshotEndOffset, localDir);
    }

    /** Loads the latest checkpoint and the deltas after it, or all deltas if there is none. */
    private LoadedSnapshot loadInitialSnapshot(
            LakeTable lakeTable,
            List<RegisteredIndexDelta> registeredDeltas,
            long lakeSnapshotEndOffset,
            File localDir)
            throws IOException {
        SnapshotMetadata metadata = new SnapshotMetadata(registeredDeltas);
        for (int i = registeredDeltas.size() - 1; i >= 0; i--) {
            IndexCheckpoint checkpoint = store.getCheckpoint(tableBucket, registeredDeltas.get(i));
            if (checkpoint != null) {
                return new LoadedSnapshot(
                        metadata,
                        lakeSnapshotEndOffset,
                        true,
                        store.readCheckpoint(checkpoint, localDir),
                        downloadDeltas(
                                registeredDeltas.subList(i + 1, registeredDeltas.size()),
                                localDir));
            }
        }
        checkNoDeltaDropped(lakeTable, registeredDeltas.get(0));
        return new LoadedSnapshot(
                metadata,
                lakeSnapshotEndOffset,
                true,
                null,
                downloadDeltas(registeredDeltas, localDir));
    }

    /**
     * Old deltas are only dropped once every bucket in the lake has a checkpoint. So a bucket
     * without one either came to the lake later, or its checkpoint is lost or in a format this
     * release cannot read.
     */
    private void checkNoDeltaDropped(LakeTable lakeTable, RegisteredIndexDelta oldestDelta)
            throws IOException {
        if (oldestDelta.getParentSnapshotId() == EMPTY_LAKE) {
            return;
        }
        long endOffset =
                lakeTable
                        .getOrReadTableSnapshot(oldestDelta.getSnapshotId())
                        .getLogEndOffset(tableBucket)
                        .orElse(0L);
        checkState(
                endOffset == 0,
                "Bucket %s has no readable checkpoint of its position index, and its older deltas"
                        + " have been dropped.",
                tableBucket);
    }

    PositionIndexStore store() {
        return store;
    }

    /** Returns the deltas after the current snapshot, or null if it is not registered. */
    @Nullable
    private static List<RegisteredIndexDelta> findIncrementalDeltas(
            List<RegisteredIndexDelta> registeredDeltas, long currentSnapshotId) {
        // a new leader is on the empty lake, which is never registered
        if (currentSnapshotId == EMPTY_LAKE) {
            return null;
        }
        for (int i = registeredDeltas.size() - 1; i >= 0; i--) {
            if (registeredDeltas.get(i).getSnapshotId() == currentSnapshotId) {
                return registeredDeltas.subList(i + 1, registeredDeltas.size());
            }
        }
        return null;
    }

    private List<LocalBucketDelta> downloadDeltas(List<RegisteredIndexDelta> deltas, File localDir)
            throws IOException {
        List<LocalBucketDelta> localDeltas = new ArrayList<>();
        for (RegisteredIndexDelta delta : deltas) {
            localDeltas.add(store.downloadBucket(delta, tableBucket, localDir));
        }
        return localDeltas;
    }

    /** The registration of a lake snapshot. */
    static final class SnapshotMetadata {
        final RegisteredIndexDelta registeredDelta;
        // of the snapshots registered before it
        private final Set<Long> olderSnapshotIds;

        private SnapshotMetadata(List<RegisteredIndexDelta> registeredDeltas) {
            int latest = registeredDeltas.size() - 1;
            this.registeredDelta = registeredDeltas.get(latest);
            this.olderSnapshotIds =
                    registeredDeltas.subList(0, latest).stream()
                            .map(RegisteredIndexDelta::getSnapshotId)
                            .collect(Collectors.toSet());
        }

        boolean isKnownOlderSnapshot(long snapshotId) {
            return snapshotId == EMPTY_LAKE || olderSnapshotIds.contains(snapshotId);
        }
    }

    /** A lake snapshot, with the downloaded parts of the index that lead to it. */
    static final class LoadedSnapshot {
        final SnapshotMetadata metadata;
        final long lakeSnapshotEndOffset;
        // whether it initializes the index, instead of moving it on from the current snapshot
        final boolean initial;
        // null if there is none, or if it isn't an initial snapshot
        @Nullable final LocalBucketCheckpoint checkpoint;
        final List<LocalBucketDelta> deltas;

        private LoadedSnapshot(
                SnapshotMetadata metadata,
                long lakeSnapshotEndOffset,
                boolean initial,
                @Nullable LocalBucketCheckpoint checkpoint,
                List<LocalBucketDelta> deltas) {
            this.metadata = metadata;
            this.lakeSnapshotEndOffset = lakeSnapshotEndOffset;
            this.initial = initial;
            this.checkpoint = checkpoint;
            this.deltas = deltas;
        }
    }
}
