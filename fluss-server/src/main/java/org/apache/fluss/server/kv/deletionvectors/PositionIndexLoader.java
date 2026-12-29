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
        List<RegisteredIndexDelta> deltasToLoad =
                findIncrementalDeltas(registeredDeltas, currentSnapshotId);
        LocalBucketCheckpoint checkpoint = null;
        // a new leader is on the empty lake, which is never registered
        if (deltasToLoad == null) {
            // without a checkpoint, none of the bucket's deltas is dropped
            deltasToLoad = registeredDeltas;
            for (int i = registeredDeltas.size() - 1; i >= 0; i--) {
                IndexCheckpoint candidate =
                        store.getCheckpoint(tableBucket, registeredDeltas.get(i));
                if (candidate != null) {
                    checkpoint = store.readCheckpoint(candidate, localDir);
                    deltasToLoad = registeredDeltas.subList(i + 1, registeredDeltas.size());
                    break;
                }
            }
        }
        return new LoadedSnapshot(
                new SnapshotMetadata(registeredDeltas),
                readableOffset,
                checkpoint,
                downloadDeltas(deltasToLoad, localDir));
    }

    PositionIndexStore store() {
        return store;
    }

    /** Returns the deltas after the current snapshot, or null if it is not registered. */
    @Nullable
    private static List<RegisteredIndexDelta> findIncrementalDeltas(
            List<RegisteredIndexDelta> registeredDeltas, long currentSnapshotId) {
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
        final Set<Long> olderSnapshotIds;

        private SnapshotMetadata(List<RegisteredIndexDelta> registeredDeltas) {
            int latest = registeredDeltas.size() - 1;
            this.registeredDelta = registeredDeltas.get(latest);
            this.olderSnapshotIds =
                    registeredDeltas.subList(0, latest).stream()
                            .map(RegisteredIndexDelta::getSnapshotId)
                            .collect(Collectors.toSet());
        }
    }

    /** A lake snapshot, with the downloaded parts of the index that lead to it. */
    static final class LoadedSnapshot {
        final SnapshotMetadata metadata;
        final long readableOffset;
        // null if the deltas apply to the current index
        @Nullable final LocalBucketCheckpoint checkpoint;
        final List<LocalBucketDelta> deltas;

        private LoadedSnapshot(
                SnapshotMetadata metadata,
                long readableOffset,
                @Nullable LocalBucketCheckpoint checkpoint,
                List<LocalBucketDelta> deltas) {
            this.metadata = metadata;
            this.readableOffset = readableOffset;
            this.checkpoint = checkpoint;
            this.deltas = deltas;
        }
    }
}
