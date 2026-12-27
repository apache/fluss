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

/** Downloads what moves a bucket's {@link PositionIndex} to the latest registered lake snapshot. */
@Internal
public final class PositionIndexLoader {

    private final TableBucket tableBucket;
    private final PositionIndexStore store;
    private final SupplierWithException<Optional<LakeTable>, Exception> lakeTableSupplier;

    /** Creates a loader that reads the registered snapshots from {@code lakeTableSupplier}. */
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
        LakeTable lakeTable = lakeTableSupplier.get().orElse(null);
        LakeSnapshotMetadata latest =
                lakeTable == null ? null : lakeTable.getLatestLakeSnapshotMetadata();
        if (latest == null || latest.getSnapshotId() == currentSnapshotId) {
            return null;
        }
        long readableOffset =
                lakeTable.getOrReadLatestTableSnapshot().getLogEndOffset(tableBucket).orElse(0L);
        List<RegisteredIndexDelta> registeredDeltas =
                lakeTable.getLakeSnapshotMetadatas().stream()
                        .map(LakeSnapshotMetadata::toRegisteredIndexDelta)
                        .collect(Collectors.toList());
        int start = indexOf(registeredDeltas, currentSnapshotId);
        LocalBucketCheckpoint checkpoint = null;
        // a new leader is on the empty lake, which is never registered
        if (start < 0) {
            IndexCheckpoint latestCheckpoint = findLatestCheckpoint(registeredDeltas);
            if (latestCheckpoint != null) {
                checkpoint = store.readCheckpoint(latestCheckpoint, localDir);
                start = indexOf(registeredDeltas, latestCheckpoint.getSnapshotId());
            }
        }
        List<LocalBucketDelta> deltas = new ArrayList<>();
        for (RegisteredIndexDelta delta :
                registeredDeltas.subList(start + 1, registeredDeltas.size())) {
            deltas.add(store.downloadBucket(delta, tableBucket, localDir));
        }
        return new LoadedSnapshot(registeredDeltas, readableOffset, checkpoint, deltas);
    }

    PositionIndexStore store() {
        return store;
    }

    private static int indexOf(List<RegisteredIndexDelta> registeredDeltas, long snapshotId) {
        for (int i = registeredDeltas.size() - 1; i >= 0; i--) {
            if (registeredDeltas.get(i).getSnapshotId() == snapshotId) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Returns null if the bucket has no checkpoint, in which case none of its deltas is dropped.
     */
    @Nullable
    private IndexCheckpoint findLatestCheckpoint(List<RegisteredIndexDelta> registeredDeltas)
            throws IOException {
        for (int i = registeredDeltas.size() - 1; i >= 0; i--) {
            IndexCheckpoint checkpoint = store.getCheckpoint(tableBucket, registeredDeltas.get(i));
            if (checkpoint != null) {
                return checkpoint;
            }
        }
        return null;
    }

    /** A lake snapshot, with the downloaded parts of the index that lead to it. */
    static final class LoadedSnapshot {
        final RegisteredIndexDelta registeredDelta;
        // of the snapshots registered before it
        final Set<Long> olderSnapshotIds;
        final long readableOffset;
        // null if the deltas apply to the current index
        @Nullable final LocalBucketCheckpoint checkpoint;
        final List<LocalBucketDelta> deltas;

        private LoadedSnapshot(
                List<RegisteredIndexDelta> registeredDeltas,
                long readableOffset,
                @Nullable LocalBucketCheckpoint checkpoint,
                List<LocalBucketDelta> deltas) {
            int latest = registeredDeltas.size() - 1;
            this.registeredDelta = registeredDeltas.get(latest);
            this.olderSnapshotIds =
                    registeredDeltas.subList(0, latest).stream()
                            .map(RegisteredIndexDelta::getSnapshotId)
                            .collect(Collectors.toSet());
            this.readableOffset = readableOffset;
            this.checkpoint = checkpoint;
            this.deltas = deltas;
        }
    }
}
