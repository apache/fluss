/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.FlussPaths;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * The remote copy of a primary key table's position index. The index maps each key to the data file
 * and row position of its live row in a lake snapshot.
 *
 * <p>A delta turns the index of one snapshot into the index of the next, and never changes once it
 * is complete. The index of a snapshot is its registered deltas applied in order. Reads throw
 * instead of treating missing data as empty.
 *
 * <p>A checkpoint is one bucket's full index at a registration, so the registrations before it can
 * be dropped. Everything is found by name: a registration names its delta manifest, and a
 * checkpoint lives under the delta of its registration.
 */
@Internal
public interface PositionIndexStore {

    /**
     * Returns the remote data directory that holds a table's position index: the table's own
     * directory, which is deleted with the table, or else the default one. Tiering and the tablet
     * servers must resolve the same directory, so the result does not depend on the order of a
     * process's remote data directories.
     */
    static String remoteDataDirOf(TableInfo tableInfo, Supplier<String> defaultRemoteDataDir) {
        String own = tableInfo.getRemoteDataDir();
        return own != null ? own : defaultRemoteDataDir.get();
    }

    /** Returns the remote lake directory of a table, which holds its position index. */
    static FsPath lakeTableDirOf(TableInfo tableInfo, Supplier<String> defaultRemoteDataDir) {
        return FlussPaths.remoteLakeTableSnapshotDir(
                remoteDataDirOf(tableInfo, defaultRemoteDataDir),
                tableInfo.getTablePath(),
                tableInfo.getTableId());
    }

    /**
     * Opens a writer that stages one bucket's part of a delta on {@code baseSnapshotId}. The part
     * stays invisible until a delta publishes it with {@link IndexDeltaWriter#addStagedBucket}.
     */
    StagedBucketWriter stageBucket(TableBucket bucket, long baseSnapshotId) throws IOException;

    /**
     * Opens a writer of a delta on {@code base}. Each delta is written to a directory of its own,
     * so a retry never overwrites the files of an earlier attempt.
     */
    IndexDeltaWriter newDelta(IndexBase base);

    /**
     * Reads the delta manifest at {@code manifest}, and throws if it does not exist.
     *
     * @throws IllegalArgumentException if {@code manifest} is not the path of a delta manifest of
     *     this store, such as one of another table
     */
    RowPosDeltaManifest readDeltaManifest(String manifest) throws IOException;

    /**
     * Downloads one bucket's part of a registered delta into a new directory under {@code
     * localDir}. The part is empty if the delta does not touch the bucket. A missing file throws,
     * and so does a delta whose base is not the snapshot the registered delta names as its parent.
     *
     * @param localDir the directory to download under, such as next to the RocksDB instance that
     *     ingests the files, so ingestion moves them instead of copying
     */
    LocalBucketDelta downloadBucket(
            RegisteredIndexDelta registeredDelta, TableBucket bucket, File localDir)
            throws IOException;

    /** Deletes a staged part. */
    void deleteStaged(StagedBucketDelta staged) throws IOException;

    /**
     * Deletes the delta of the delta manifest at {@code manifest}. Only a delta that no
     * registration names may be deleted. Deleting a delta that does not exist does nothing.
     */
    void deleteDelta(String manifest) throws IOException;

    // ------------------------------------------------------------------------------------------
    // Checkpoints
    // ------------------------------------------------------------------------------------------

    /**
     * Returns the bucket's checkpoint at the registration of {@code registeredDelta}, or null if
     * there is no complete one this release can read. It reads one file and never lists the store.
     */
    @Nullable
    IndexCheckpoint getCheckpoint(TableBucket bucket, RegisteredIndexDelta registeredDelta)
            throws IOException;

    /**
     * Downloads a checkpoint into a new directory under {@code localDir}. Throws if a file is
     * missing.
     *
     * @param localDir the directory to download under, such as next to the RocksDB instance that
     *     ingests the files, so ingestion moves them instead of copying
     */
    LocalBucketCheckpoint readCheckpoint(IndexCheckpoint checkpoint, File localDir)
            throws IOException;

    /**
     * Stores the bucket's full index at the registration {@code registeredDelta}, unless there is a
     * checkpoint already. A checkpoint is written once and never replaced or deleted, even an
     * incomplete one; a later registration gets a new checkpoint instead.
     *
     * @param localIndexSst the SST of the index, or null for an empty index
     * @param dataFileNamesById the data files the index uses, by their file ids
     */
    void writeCheckpoint(
            RegisteredIndexDelta registeredDelta,
            TableBucket bucket,
            @Nullable File localIndexSst,
            Map<Long, String> dataFileNamesById)
            throws IOException;

    // ------------------------------------------------------------------------------------------
    // Writers and values
    // ------------------------------------------------------------------------------------------

    /**
     * Writes a staged bucket part. Its positions use the writer's own file ids, which {@link
     * #addFile} maps to data files, and which the delta renumbers when it publishes the part.
     */
    interface StagedBucketWriter extends Closeable {

        /**
         * Adds a key at a position. Keys must be strictly ascending in unsigned byte order across
         * all puts and deletes.
         */
        void put(byte[] key, FilePos pos) throws IOException;

        /** Adds a deleted key; see {@link #put} for the key order. */
        void delete(byte[] key) throws IOException;

        /** Adds the data file that the positions of file id {@code fileId} point into. */
        void addFile(long fileId, String fileName);

        /** Adds a data file the delta removes from the bucket, such as one a compaction rewrote. */
        void removeFile(String fileName);

        /** Stores the remaining entries and returns the staged part. */
        StagedBucketDelta finish() throws IOException;

        /** Deletes the local files of an unfinished part. */
        @Override
        void close();
    }

    /** A staged bucket part. */
    final class StagedBucketDelta implements Serializable {
        private static final long serialVersionUID = 1L;

        private final TableBucket bucket;
        private final long baseSnapshotId;
        private final long stageId;
        private final int formatVersion;
        private final List<SstFileEntry> ssts;
        private final Map<Long, String> files;
        private final List<String> removedFiles;

        /**
         * Creates a staged part.
         *
         * @param stageId the id of the directory of the part's SSTs
         * @param formatVersion the format version of the part's SSTs
         * @param files the data files the part's positions point into, by the part's file ids
         */
        public StagedBucketDelta(
                TableBucket bucket,
                long baseSnapshotId,
                long stageId,
                int formatVersion,
                List<SstFileEntry> ssts,
                Map<Long, String> files,
                List<String> removedFiles) {
            this.bucket = bucket;
            this.baseSnapshotId = baseSnapshotId;
            this.stageId = stageId;
            this.formatVersion = formatVersion;
            this.ssts = Collections.unmodifiableList(new ArrayList<>(ssts));
            this.files = Collections.unmodifiableMap(new HashMap<>(files));
            this.removedFiles = Collections.unmodifiableList(new ArrayList<>(removedFiles));
        }

        public TableBucket getBucket() {
            return bucket;
        }

        public long getBaseSnapshotId() {
            return baseSnapshotId;
        }

        public long getStageId() {
            return stageId;
        }

        public int getFormatVersion() {
            return formatVersion;
        }

        public List<SstFileEntry> getSsts() {
            return ssts;
        }

        public Map<Long, String> getFiles() {
            return files;
        }

        public List<String> getRemovedFiles() {
            return removedFiles;
        }
    }

    /** The registered index a delta applies to. */
    final class IndexBase {
        /** The base of the first delta, on an empty lake. */
        public static final IndexBase EMPTY_LAKE =
                new IndexBase(LakeIndexRegistration.EMPTY_LAKE, LakeIndexRegistration.NO_FILE_ID);

        private final long snapshotId;
        private final long maxFileId;

        /**
         * Creates a base.
         *
         * @param snapshotId the last registered snapshot, which the delta applies to
         * @param maxFileId the largest file id the index of that snapshot uses, {@link
         *     LakeIndexRegistration#NO_FILE_ID} if none; the delta numbers its data files above it
         */
        public IndexBase(long snapshotId, long maxFileId) {
            this.snapshotId = snapshotId;
            this.maxFileId = maxFileId;
        }

        public long getSnapshotId() {
            return snapshotId;
        }

        public long getMaxFileId() {
            return maxFileId;
        }
    }

    /** Writes a delta. */
    interface IndexDeltaWriter extends Closeable {

        /**
         * Publishes a staged part as its bucket's part of the delta, with its data files numbered
         * above the largest file id so far. It can be called concurrently for different buckets.
         * The staged part is kept, so another delta can publish it too.
         */
        void addStagedBucket(StagedBucketDelta staged) throws IOException;

        /**
         * Completes the delta: writes the partition manifests and, last, the delta manifest, which
         * makes the delta complete. Buckets the delta changes nothing in are left out.
         *
         * @return the registration of the snapshot the delta leads to
         */
        LakeIndexRegistration finish() throws IOException;

        /** Deletes the files of an unfinished delta. It must not run while a bucket is added. */
        @Override
        void close() throws IOException;
    }

    /** A registered delta from one snapshot to the next, by the path of its delta manifest. */
    final class RegisteredIndexDelta {
        private final long parentSnapshotId;
        private final long snapshotId;
        private final String manifest;

        public RegisteredIndexDelta(long parentSnapshotId, long snapshotId, String manifest) {
            this.parentSnapshotId = parentSnapshotId;
            this.snapshotId = snapshotId;
            this.manifest = manifest;
        }

        public long getParentSnapshotId() {
            return parentSnapshotId;
        }

        public long getSnapshotId() {
            return snapshotId;
        }

        /** Returns the path of the delta manifest. */
        public String getManifest() {
            return manifest;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof RegisteredIndexDelta)) {
                return false;
            }
            RegisteredIndexDelta e = (RegisteredIndexDelta) o;
            return parentSnapshotId == e.parentSnapshotId
                    && snapshotId == e.snapshotId
                    && manifest.equals(e.manifest);
        }

        @Override
        public int hashCode() {
            return Objects.hash(parentSnapshotId, snapshotId, manifest);
        }

        @Override
        public String toString() {
            return parentSnapshotId + "->" + snapshotId + " (" + manifest + ")";
        }
    }

    /** One bucket's part of a delta, downloaded into a local directory it owns. */
    final class LocalBucketDelta implements Closeable {
        public static final LocalBucketDelta EMPTY =
                new LocalBucketDelta(
                        null,
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyList());

        @Nullable private final File localDir;
        private final List<String> localSsts;
        private final Map<Long, String> addedFiles;
        private final List<String> removedFiles;

        /**
         * Creates a downloaded part.
         *
         * @param localDir the directory of the local SSTs, deleted on close; null if there are none
         */
        public LocalBucketDelta(
                @Nullable File localDir,
                List<String> localSsts,
                Map<Long, String> addedFiles,
                List<String> removedFiles) {
            this.localDir = localDir;
            this.localSsts = localSsts;
            this.addedFiles = addedFiles;
            this.removedFiles = removedFiles;
        }

        /** Returns the local SSTs to ingest, in order. */
        public List<String> getLocalSsts() {
            return localSsts;
        }

        /** Returns the data files the delta adds, by their file ids. */
        public Map<Long, String> getAddedFiles() {
            return addedFiles;
        }

        /** Returns the data files the delta removes. */
        public List<String> getRemovedFiles() {
            return removedFiles;
        }

        /** Deletes the local SSTs. */
        @Override
        public void close() {
            if (localDir != null) {
                FileUtils.deleteDirectoryQuietly(localDir);
            }
        }
    }

    /** A bucket's complete checkpoint: its full index at the registration of a delta. */
    final class IndexCheckpoint {
        private final RegisteredIndexDelta registeredDelta;
        // the directory of the checkpoint, under its bucket
        private final FsPath dir;
        // the manifest read when the checkpoint was found
        private final RowPosCheckpointManifest manifest;

        IndexCheckpoint(
                RegisteredIndexDelta registeredDelta,
                FsPath dir,
                RowPosCheckpointManifest manifest) {
            this.registeredDelta = registeredDelta;
            this.dir = dir;
            this.manifest = manifest;
        }

        /** Returns the registration the checkpoint is at. */
        public RegisteredIndexDelta getRegisteredDelta() {
            return registeredDelta;
        }

        /** Returns the snapshot of the registration the checkpoint is at. */
        public long getSnapshotId() {
            return registeredDelta.getSnapshotId();
        }

        FsPath getDir() {
            return dir;
        }

        RowPosCheckpointManifest getManifest() {
            return manifest;
        }

        @Override
        public String toString() {
            return "checkpoint@" + registeredDelta.getSnapshotId() + " (" + dir + ")";
        }
    }

    /** A bucket's checkpoint, downloaded into a local directory it owns. */
    final class LocalBucketCheckpoint implements Closeable {
        @Nullable private final File localDir;
        private final List<String> localSstPaths;
        private final Map<Long, String> dataFileNamesById;

        /**
         * Creates a downloaded checkpoint.
         *
         * @param localDir the directory of the local SSTs, deleted on close; null if there are none
         */
        LocalBucketCheckpoint(
                @Nullable File localDir,
                List<String> localSstPaths,
                Map<Long, String> dataFileNamesById) {
            this.localDir = localDir;
            this.localSstPaths = localSstPaths;
            this.dataFileNamesById = dataFileNamesById;
        }

        /** Returns the local SSTs to ingest, none for an empty index. */
        public List<String> getLocalSstPaths() {
            return localSstPaths;
        }

        /** Returns the data files the index uses, by their file ids. */
        public Map<Long, String> getDataFileNamesById() {
            return dataFileNamesById;
        }

        /** Deletes the local SSTs. */
        @Override
        public void close() {
            if (localDir != null) {
                FileUtils.deleteDirectoryQuietly(localDir);
            }
        }
    }
}
