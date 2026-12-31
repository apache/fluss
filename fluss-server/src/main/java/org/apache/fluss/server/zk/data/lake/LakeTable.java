/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.zk.data.lake;

import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.json.TableBucketOffsets;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.metrics.registry.MetricRegistry.LOG;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Represents lake table snapshot information stored in {@link ZkData.LakeTableZNode}.
 *
 * <p>This class supports two storage formats:
 *
 * <ul>
 *   <li>Version 1 (legacy): Contains the full {@link LakeTableSnapshot} data directly
 *   <li>Version 2 (current): Contains a list of lake snapshot, recording the metadata file path for
 *       different lake snapshots, with actual metadata storing in file to reduce zk pressure
 * </ul>
 *
 * @see LakeTableJsonSerde for JSON serialization and deserialization
 */
public class LakeTable {

    /** A lake table without snapshots. */
    public static final LakeTable EMPTY = new LakeTable(Collections.emptyList());

    // Version 2 (current):
    // a list of lake snapshot metadata, record the metadata for different lake snapshots
    @Nullable private final List<LakeSnapshotMetadata> lakeSnapshotMetadatas;

    // Version 1 (legacy): the full lake table snapshot info stored in ZK, will be null in version2
    @Nullable private final LakeTableSnapshot lakeTableSnapshot;

    /**
     * Creates a LakeTable from a LakeTableSnapshot (version 1 format).
     *
     * @param lakeTableSnapshot the snapshot data
     */
    public LakeTable(LakeTableSnapshot lakeTableSnapshot) {
        this(lakeTableSnapshot, null);
    }

    /**
     * Creates a LakeTable with a lake snapshot metadata (version 2 format).
     *
     * @param lakeSnapshotMetadata the metadata containing the file path to the snapshot data
     */
    public LakeTable(LakeSnapshotMetadata lakeSnapshotMetadata) {
        this(null, Collections.singletonList(lakeSnapshotMetadata));
    }

    /**
     * Creates a LakeTable with a list of lake snapshot metadata (version 2 format).
     *
     * @param lakeSnapshotMetadatas the list of lake snapshot metadata
     */
    public LakeTable(List<LakeSnapshotMetadata> lakeSnapshotMetadatas) {
        this(null, lakeSnapshotMetadatas);
    }

    private LakeTable(
            @Nullable LakeTableSnapshot lakeTableSnapshot,
            List<LakeSnapshotMetadata> lakeSnapshotMetadatas) {
        this.lakeTableSnapshot = lakeTableSnapshot;
        this.lakeSnapshotMetadatas = lakeSnapshotMetadatas;
    }

    @Nullable
    public LakeSnapshotMetadata getLatestLakeSnapshotMetadata() {
        if (lakeSnapshotMetadatas != null && !lakeSnapshotMetadatas.isEmpty()) {
            // the last one snapshot may be a compacted snapshot which is
            // not latest snapshot. todo: fix to return the real latest snapshot in
            // #2625
            return lakeSnapshotMetadatas.get(lakeSnapshotMetadatas.size() - 1);
        }
        return null;
    }

    /** Returns the metadata for the given snapshot, or {@code null} if it is not registered. */
    @Nullable
    public LakeSnapshotMetadata getLakeSnapshotMetadata(long snapshotId) {
        if (lakeSnapshotMetadatas != null) {
            for (LakeSnapshotMetadata lakeSnapshotMetadata : lakeSnapshotMetadatas) {
                if (lakeSnapshotMetadata.snapshotId == snapshotId) {
                    return lakeSnapshotMetadata;
                }
            }
        }
        return null;
    }

    @Nullable
    public List<LakeSnapshotMetadata> getLakeSnapshotMetadatas() {
        return lakeSnapshotMetadatas;
    }

    /**
     * Returns the position index deltas of the lake snapshots of a table with deletion vectors, in
     * registration order.
     */
    public List<RegisteredIndexDelta> getRegisteredIndexDeltas() {
        return checkNotNull(lakeSnapshotMetadatas).stream()
                .map(LakeSnapshotMetadata::toRegisteredIndexDelta)
                .collect(Collectors.toList());
    }

    @Nullable
    public LakeTableSnapshot getLakeTableSnapshot() {
        return lakeTableSnapshot;
    }

    /**
     * Get or read the latest table snapshot for the lake table.
     *
     * <p>If this LakeTable was created from a LakeTableSnapshot (version 1), returns it directly.
     * Otherwise, reads the snapshot data from the lake snapshot file.
     *
     * @return the LakeTableSnapshot
     */
    public LakeTableSnapshot getOrReadLatestTableSnapshot() throws IOException {
        if (lakeTableSnapshot != null) {
            return lakeTableSnapshot;
        }
        return toLakeTableSnapshot(getLatestLakeSnapshotMetadata());
    }

    /**
     * Gets the table snapshot for the given ID.
     *
     * <p>Returns the cached snapshot if the ID matches; otherwise, reads and reconstructs it from
     * lake metadata.
     *
     * @return the {@link LakeTableSnapshot}, or null if not found.
     */
    @Nullable
    public LakeTableSnapshot getOrReadTableSnapshot(long snapshotId) throws IOException {
        // only happen in v1
        if (lakeTableSnapshot != null && lakeTableSnapshot.getSnapshotId() == snapshotId) {
            return lakeTableSnapshot;
        }
        LakeSnapshotMetadata lakeSnapshotMetadata = getLakeSnapshotMetadata(snapshotId);
        if (lakeSnapshotMetadata == null) {
            return null;
        }
        return toLakeTableSnapshot(lakeSnapshotMetadata);
    }

    /**
     * Gets the latest readable table snapshot. *
     *
     * <p>Searches metadata in reverse order to find the newest snapshot with valid readable
     * offsets.
     *
     * @return the latest readable {@link LakeTableSnapshot}, or null if none exist.
     */
    @Nullable
    public LakeTableSnapshot getOrReadLatestReadableTableSnapshot() throws IOException {
        // only happen in v1
        if (lakeTableSnapshot != null) {
            return lakeTableSnapshot;
        }

        // when fluss cluster upgrade, tiering service not upgrade,
        // flink connector upgrade, and call getOrReadLatestReadableTableSnapshot
        // will always get null.
        // todo: do we need to consider such case?
        for (int i = checkNotNull(lakeSnapshotMetadatas).size() - 1; i >= 0; i--) {
            LakeSnapshotMetadata snapshotMetadata = lakeSnapshotMetadatas.get(i);
            if (snapshotMetadata.readableOffsetsFilePath != null) {
                return toLakeTableSnapshot(
                        snapshotMetadata.snapshotId, snapshotMetadata.readableOffsetsFilePath);
            }
        }
        return null;
    }

    private LakeTableSnapshot toLakeTableSnapshot(LakeSnapshotMetadata lakeSnapshotMetadata)
            throws IOException {
        FsPath tieredOffsetsFilePath = checkNotNull(lakeSnapshotMetadata).tieredOffsetsFilePath;
        return toLakeTableSnapshot(lakeSnapshotMetadata.snapshotId, tieredOffsetsFilePath);
    }

    private LakeTableSnapshot toLakeTableSnapshot(long snapshotId, FsPath offsetFilePath)
            throws IOException {
        FSDataInputStream inputStream = offsetFilePath.getFileSystem().open(offsetFilePath);
        try (ByteArrayOutputStream outputStream = new ByteArrayOutputStream()) {
            IOUtils.copyBytes(inputStream, outputStream, true);
            Map<TableBucket, Long> logOffsets =
                    TableBucketOffsets.fromJsonBytes(outputStream.toByteArray()).getOffsets();
            return new LakeTableSnapshot(snapshotId, logOffsets);
        }
    }

    /** The lake snapshot metadata entry stored in zk lake table. */
    public static class LakeSnapshotMetadata {
        private final long snapshotId;

        // the file path to file storing the tiered offsets,
        // it points a file storing LakeTableSnapshot which includes tiered offsets
        private final FsPath tieredOffsetsFilePath;

        // the file path to file storing the readable offsets,
        // will be null if we don't now the readable offsets for this snapshot
        @Nullable private final FsPath readableOffsetsFilePath;

        // the position index delta that leads to this snapshot, for a table with deletion vectors;
        // null for other tables
        @Nullable private final LakeIndexRegistration indexRegistration;

        public LakeSnapshotMetadata(
                long snapshotId,
                FsPath tieredOffsetsFilePath,
                @Nullable FsPath readableOffsetsFilePath) {
            this(snapshotId, tieredOffsetsFilePath, readableOffsetsFilePath, null);
        }

        /**
         * Creates the metadata of a snapshot, registered with the position index delta {@code
         * indexRegistration} if it is not null.
         */
        public LakeSnapshotMetadata(
                long snapshotId,
                FsPath tieredOffsetsFilePath,
                @Nullable FsPath readableOffsetsFilePath,
                @Nullable LakeIndexRegistration indexRegistration) {
            this.snapshotId = snapshotId;
            this.tieredOffsetsFilePath = tieredOffsetsFilePath;
            this.readableOffsetsFilePath = readableOffsetsFilePath;
            this.indexRegistration = indexRegistration;
        }

        /** Returns this snapshot registered with the position index delta {@code registration}. */
        public LakeSnapshotMetadata withIndexRegistration(LakeIndexRegistration registration) {
            return new LakeSnapshotMetadata(
                    snapshotId, tieredOffsetsFilePath, readableOffsetsFilePath, registration);
        }

        public long getSnapshotId() {
            return snapshotId;
        }

        public FsPath getTieredOffsetsFilePath() {
            return tieredOffsetsFilePath;
        }

        public FsPath getReadableOffsetsFilePath() {
            return readableOffsetsFilePath;
        }

        /**
         * Returns the position index delta that leads to this snapshot, or null if there is none.
         */
        @Nullable
        public LakeIndexRegistration getIndexRegistration() {
            return indexRegistration;
        }

        /** Returns the registered position index delta of a table with deletion vectors. */
        public RegisteredIndexDelta toRegisteredIndexDelta() {
            return new RegisteredIndexDelta(
                    checkNotNull(indexRegistration).getBaseSnapshotId(),
                    snapshotId,
                    indexRegistration.getManifest());
        }

        /**
         * Deletes offsets files except those still referenced by retained snapshots.
         *
         * @param retainedOffsetFilePaths the paths referenced by snapshots that must be kept
         */
        public void discard(Set<FsPath> retainedOffsetFilePaths) {
            if (tieredOffsetsFilePath != null
                    && !retainedOffsetFilePaths.contains(tieredOffsetsFilePath)) {
                delete(tieredOffsetsFilePath);
            }
            if (readableOffsetsFilePath != null
                    && !readableOffsetsFilePath.equals(tieredOffsetsFilePath)
                    && !retainedOffsetFilePaths.contains(readableOffsetsFilePath)) {
                delete(readableOffsetsFilePath);
            }
        }

        private void delete(FsPath fsPath) {
            try {
                FileSystem fileSystem = fsPath.getFileSystem();
                if (fileSystem.exists(fsPath)) {
                    fileSystem.delete(fsPath, false);
                }
            } catch (IOException e) {
                LOG.warn("Error deleting filePath at {}", fsPath, e);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof LakeSnapshotMetadata)) {
                return false;
            }
            LakeSnapshotMetadata that = (LakeSnapshotMetadata) o;
            return snapshotId == that.snapshotId
                    && Objects.equals(tieredOffsetsFilePath, that.tieredOffsetsFilePath)
                    && Objects.equals(readableOffsetsFilePath, that.readableOffsetsFilePath)
                    && Objects.equals(indexRegistration, that.indexRegistration);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    snapshotId, tieredOffsetsFilePath, readableOffsetsFilePath, indexRegistration);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LakeTable)) {
            return false;
        }
        LakeTable lakeTable = (LakeTable) o;
        return Objects.equals(lakeSnapshotMetadatas, lakeTable.lakeSnapshotMetadatas)
                && Objects.equals(lakeTableSnapshot, lakeTable.lakeTableSnapshot);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lakeSnapshotMetadatas, lakeTableSnapshot);
    }

    @Override
    public String toString() {
        return "LakeTable{"
                + "lakeSnapshotMetadatas="
                + lakeSnapshotMetadatas
                + ", lakeTableSnapshot="
                + lakeTableSnapshot
                + '}';
    }
}
