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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The remote copy of a primary key table's position index. The index maps each key to the data file
 * and row position of its live row in a lake snapshot.
 *
 * <p>A change turns the index of one snapshot into the index of the next, and never changes once it
 * is complete. The index of a snapshot is its registered changes applied in order. Reads throw
 * instead of treating missing data as empty.
 */
@Internal
public interface PositionIndexStore {

    // ------------------------------------------------------------------------------------------
    // Writing a change
    // ------------------------------------------------------------------------------------------

    /**
     * Writes one bucket's part of a change. The write can be repeated and stays invisible until
     * {@link #commitChange}.
     *
     * @param entries entries in strictly ascending unsigned key order; a null position is a
     *     tombstone
     */
    BucketPart writeBucket(
            long changeId, TableBucket bucket, Iterator<Map.Entry<byte[], FilePos>> entries)
            throws IOException;

    /**
     * Opens a writer for a bucket part staged under {@code stagingId}, which {@link #publishStaged}
     * publishes later. Unlike {@link #writeBucket}, a staged part keeps deletes as entries, and its
     * positions number the part's data files from 0.
     *
     * @param namePrefix the prefix of the part's SST names, so writers of one staging change never
     *     write the same file
     * @param localDir where the SSTs are written before they are stored; null to use the store's
     *     temporary directory
     */
    StagedPartWriter stageBucket(
            long stagingId, TableBucket bucket, String namePrefix, @Nullable File localDir)
            throws IOException;

    /**
     * Publishes a staged part as the bucket's part of change {@code changeId}, renumbering its file
     * ids by {@code newIds}. The staged part is kept, so it can be published again; it is deleted
     * with its staging change.
     */
    BucketPart publishStaged(
            long stagingId,
            long changeId,
            TableBucket bucket,
            BucketPart staged,
            Map<Long, Long> newIds)
            throws IOException;

    /**
     * Completes a change: writes the manifests and, last, the recovery manifest, which makes the
     * change visible. Buckets without SSTs, added or removed files are left out.
     *
     * <p>A complete change never changes. Committing it again returns its registration if the
     * recovery manifest would be the same, and fails otherwise.
     *
     * @param baseSnapshotId the snapshot the change applies to, {@link
     *     LakeIndexRegistration#EMPTY_LAKE} for the first
     * @param maxFileId the largest file id the index uses with this change, at least every file id
     *     the change adds
     * @return the registration of the snapshot the change leads to
     */
    LakeIndexRegistration commitChange(
            long changeId,
            long baseSnapshotId,
            long maxFileId,
            Map<TableBucket, BucketChange> buckets)
            throws IOException;

    /** Reads the recovery manifest at {@code manifest}, and throws if it does not exist. */
    RecoveryManifest readRecoveryManifest(String manifest) throws IOException;

    /** Deletes a change. Only a change that no registration names may be deleted. */
    void deleteChange(long changeId) throws IOException;

    // ------------------------------------------------------------------------------------------
    // Reading a change
    // ------------------------------------------------------------------------------------------

    /**
     * Reads one bucket's part of a registered change into {@code localDir}. The part is empty if
     * the change does not touch the bucket. A missing file throws, and so does a change whose base
     * is not the snapshot the entry names as its parent.
     */
    BucketData readChange(ChainEntry entry, TableBucket bucket, File localDir) throws IOException;

    // ------------------------------------------------------------------------------------------
    // Values
    // ------------------------------------------------------------------------------------------

    /** A registered change from one snapshot to the next, by the path of its recovery manifest. */
    final class ChainEntry {
        public final long parentSnapshotId;
        public final long snapshotId;
        public final String manifest;

        public ChainEntry(long parentSnapshotId, long snapshotId, String manifest) {
            this.parentSnapshotId = parentSnapshotId;
            this.snapshotId = snapshotId;
            this.manifest = manifest;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof ChainEntry)) {
                return false;
            }
            ChainEntry e = (ChainEntry) o;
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

    /** Writes a staged bucket part. */
    interface StagedPartWriter extends Closeable {

        /** Adds a key at a position; keys must be strictly ascending. */
        void put(byte[] key, FilePos pos) throws IOException;

        /** Adds a deleted key; keys must be strictly ascending. */
        void delete(byte[] key) throws IOException;

        /** Stores the remaining entries and returns the part. */
        BucketPart finish() throws IOException;

        /** Deletes the local files of an unfinished part. */
        @Override
        void close();
    }

    /** One bucket's stored part of a change. */
    final class BucketPart {
        public static final BucketPart NONE = new BucketPart(Collections.emptyList());

        public final List<RowPosSstIndex.SstFileEntry> files;

        public BucketPart(List<RowPosSstIndex.SstFileEntry> files) {
            this.files = files;
        }
    }

    /** What a change does to one bucket. */
    final class BucketChange {
        public final BucketPart part;
        public final Map<Long, String> addedFiles;
        public final List<String> removedFiles;

        public BucketChange(
                BucketPart part, Map<Long, String> addedFiles, List<String> removedFiles) {
            this.part = part;
            this.addedFiles = addedFiles;
            this.removedFiles = removedFiles;
        }
    }

    /** One bucket's part of a change, read into local files. */
    final class BucketData {
        public static final BucketData EMPTY =
                new BucketData(
                        Collections.emptyList(), Collections.emptyMap(), Collections.emptyList());

        /** Local SSTs to ingest, in order. */
        public final List<String> localSsts;
        /** The data files the change adds, by their file ids. */
        public final Map<Long, String> addedFiles;
        /** The data files the change removes. */
        public final List<String> removedFiles;

        public BucketData(
                List<String> localSsts, Map<Long, String> addedFiles, List<String> removedFiles) {
            this.localSsts = localSsts;
            this.addedFiles = addedFiles;
            this.removedFiles = removedFiles;
        }
    }
}
