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

import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyFromLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.copyToLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.readBytesIfExists;
import static org.apache.fluss.fs.utils.FileSystemUtils.writeBytes;
import static org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore.createTempDirectory;

/**
 * The checkpoints of a {@link FlussPositionIndexStore}: one bucket's full index at a registration.
 *
 * <p>A checkpoint lives in a directory named after the delta of its registration. Each writer
 * attempt writes its own SST, then a {@code _DONE} file ({@link RowPosCheckpointManifest}) that
 * names the SST and its size. The first complete {@code _DONE} wins: a later writer, such as a new
 * leader, writes its own only if there is no complete one, and never replaces one in a format it
 * cannot read, which a newer release wrote. A reader finds a checkpoint through the {@code _DONE}
 * of a registration it knows, so a rebuild never lists the store.
 */
final class IndexCheckpoints {

    private static final String SST_SUFFIX = ".sst";

    private final IndexLayout layout;

    IndexCheckpoints(IndexLayout layout) {
        this.layout = layout;
    }

    /** See {@link PositionIndexStore#latestCheckpoint}. */
    @Nullable
    IndexCheckpoint latestCheckpoint(TableBucket bucket, List<ChainEntry> chain, int upTo)
            throws IOException {
        for (int i = Math.min(upTo, chain.size() - 1); i >= 0; i--) {
            ChainEntry entry = chain.get(i);
            FsPath dir = layout.checkpointDir(bucket, layout.deltaIdOf(entry.getManifest()));
            Done done = Done.read(dir);
            // missing, truncated, or in a format this release cannot read: try an older one
            if (done.manifest != null) {
                return new IndexCheckpoint(i, entry, done.manifest);
            }
        }
        return null;
    }

    /** See {@link PositionIndexStore#readCheckpoint}. */
    LocalBucketCheckpoint readCheckpoint(
            IndexCheckpoint checkpoint, TableBucket bucket, File localDir) throws IOException {
        FsPath dir =
                layout.checkpointDir(bucket, layout.deltaIdOf(checkpoint.getEntry().getManifest()));
        RowPosCheckpointManifest manifest = checkpoint.getManifest();
        if (manifest.getSsts().isEmpty()) {
            return new LocalBucketCheckpoint(null, Collections.emptyList(), manifest.getFiles());
        }
        File target = createTempDirectory(localDir, "fluss-pkidx-ckpt-");
        try {
            List<String> localSsts = new ArrayList<>();
            for (SstFileEntry f : manifest.getSsts()) {
                File local = new File(target, f.getFileName());
                copyToLocal(new FsPath(dir, f.getFileName()), local); // throws if gone
                if (local.length() != f.getFileSize()) {
                    throw new IOException(
                            String.format(
                                    "%s/%s has %s bytes, but its %s lists %s.",
                                    dir,
                                    f.getFileName(),
                                    local.length(),
                                    RowPosCheckpointManifest.FILE_NAME,
                                    f.getFileSize()));
                }
                localSsts.add(local.getPath());
            }
            return new LocalBucketCheckpoint(target, localSsts, manifest.getFiles());
        } catch (IOException | RuntimeException e) {
            FileUtils.deleteDirectoryQuietly(target);
            throw e;
        }
    }

    /** See {@link PositionIndexStore#writeCheckpoint}. */
    void writeCheckpoint(
            ChainEntry entry, TableBucket bucket, @Nullable File localSst, Map<Long, String> files)
            throws IOException {
        FsPath dir = layout.checkpointDir(bucket, layout.deltaIdOf(entry.getManifest()));
        Done existing = Done.read(dir);
        if (existing.foreign || isWhole(dir, existing)) {
            // Another writer, such as the previous leader or a newer release, already wrote it.
            // Rewriting its _DONE in place could leave no complete one if this writer crashed.
            return;
        }
        List<SstFileEntry> ssts = new ArrayList<>();
        if (localSst != null) {
            // a unique name per attempt, so no attempt overwrites the SST of a complete checkpoint
            String name =
                    String.format("%016x", ThreadLocalRandom.current().nextLong()) + SST_SUFFIX;
            copyFromLocal(localSst, new FsPath(dir, name));
            ssts.add(new SstFileEntry(name, localSst.length()));
        }
        byte[] manifest = new RowPosCheckpointManifest(ssts, files).toJsonBytes();
        FsPath donePath = new FsPath(dir, RowPosCheckpointManifest.FILE_NAME);
        // Write _DONE only if there is none, so a racing writer that published first keeps its
        // own. A truncated _DONE, or one naming missing files, is replaced.
        try {
            writeBytes(
                    donePath,
                    manifest,
                    existing.exists
                            ? FileSystem.WriteMode.OVERWRITE
                            : FileSystem.WriteMode.NO_OVERWRITE);
        } catch (IOException e) {
            if (!existing.exists) {
                Done written = Done.read(dir);
                if (written.foreign || isWhole(dir, written)) {
                    return;
                }
            }
            throw e;
        }
    }

    /** Returns whether {@code done} is complete and every SST it names exists with its size. */
    private static boolean isWhole(FsPath dir, Done done) throws IOException {
        if (done.manifest == null) {
            return false;
        }
        FileSystem fs = dir.getFileSystem();
        for (SstFileEntry f : done.manifest.getSsts()) {
            try {
                if (fs.getFileStatus(new FsPath(dir, f.getFileName())).getLen()
                        != f.getFileSize()) {
                    return false;
                }
            } catch (FileNotFoundException e) {
                return false;
            }
        }
        return true;
    }

    /** A checkpoint's {@code _DONE} as read. */
    private static final class Done {
        private static final Done MISSING = new Done(false, null, false);
        // present, but truncated by a crash on a file system without atomic writes
        private static final Done CUT_SHORT = new Done(true, null, false);
        // present, but in a format version this release cannot read, such as a newer one
        private static final Done FOREIGN = new Done(true, null, true);

        private final boolean exists;
        // set if it is complete
        @Nullable private final RowPosCheckpointManifest manifest;
        private final boolean foreign;

        private Done(boolean exists, @Nullable RowPosCheckpointManifest manifest, boolean foreign) {
            this.exists = exists;
            this.manifest = manifest;
            this.foreign = foreign;
        }

        static Done read(FsPath dir) throws IOException {
            byte[] bytes = readBytesIfExists(new FsPath(dir, RowPosCheckpointManifest.FILE_NAME));
            if (bytes == null) {
                return MISSING;
            }
            try {
                return new Done(true, RowPosCheckpointManifest.fromJsonBytes(bytes), false);
            } catch (UncheckedIOException e) {
                return CUT_SHORT;
            } catch (IllegalArgumentException e) {
                return FOREIGN;
            }
        }
    }
}
