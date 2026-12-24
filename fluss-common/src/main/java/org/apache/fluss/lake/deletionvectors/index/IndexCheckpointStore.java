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

import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyFromLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.copyToLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.deleteOrThrow;
import static org.apache.fluss.fs.utils.FileSystemUtils.readBytesIfExists;
import static org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore.createTempDirectory;

/**
 * The checkpoints of a {@link FlussPositionIndexStore}: one bucket's full index at a registration.
 *
 * <p>A checkpoint lives in a directory named after the delta of its registration and is written
 * once. Each writer attempt uploads its own SST, then creates the checkpoint manifest ({@link
 * RowPosCheckpointManifest}) only if there is none; the manifest makes the checkpoint complete. A
 * checkpoint is never replaced, even an incomplete one, so a delayed writer cannot destroy a
 * complete checkpoint that another writer published. Readers skip a checkpoint whose manifest is
 * missing, cut short by a crash or in a format this release cannot read, and a later registration
 * gets a new checkpoint. A reader finds a checkpoint through the manifest of a registration it
 * knows, so a rebuild never lists the store.
 */
final class IndexCheckpointStore {

    private static final String SST_SUFFIX = ".sst";

    private final IndexLayout layout;

    IndexCheckpointStore(IndexLayout layout) {
        this.layout = layout;
    }

    /** See {@link PositionIndexStore#getCheckpoint}. */
    @Nullable
    IndexCheckpoint getCheckpoint(TableBucket bucket, RegisteredIndexDelta registeredDelta)
            throws IOException {
        FsPath dir = layout.checkpointDir(bucket, registeredDelta.getManifest());
        RowPosCheckpointManifest manifest = readCheckpointManifest(dir);
        return manifest == null ? null : new IndexCheckpoint(registeredDelta, dir, manifest);
    }

    /** See {@link PositionIndexStore#deleteCheckpoint}. */
    void deleteCheckpoint(IndexCheckpoint checkpoint) throws IOException {
        // Other writer attempts may have their own SSTs in this directory.
        FsPath dir = checkpoint.getDir();
        deleteOrThrow(new FsPath(dir, RowPosCheckpointManifest.FILE_NAME), false);
        for (SstFileEntry sst : checkpoint.getManifest().getSsts()) {
            deleteOrThrow(new FsPath(dir, sst.getFileName()), false);
        }
    }

    /** See {@link PositionIndexStore#readCheckpoint}. */
    LocalBucketCheckpoint readCheckpoint(IndexCheckpoint checkpoint, File localDir)
            throws IOException {
        FsPath dir = checkpoint.getDir();
        RowPosCheckpointManifest manifest = checkpoint.getManifest();
        if (manifest.getSsts().isEmpty()) {
            return new LocalBucketCheckpoint(null, Collections.emptyList(), manifest.getFiles());
        }
        File target = createTempDirectory(localDir, "fluss-pkidx-ckpt-");
        try {
            List<String> localSstPaths = new ArrayList<>();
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
                localSstPaths.add(local.getPath());
            }
            return new LocalBucketCheckpoint(target, localSstPaths, manifest.getFiles());
        } catch (IOException | RuntimeException e) {
            FileUtils.deleteDirectoryQuietly(target);
            throw e;
        }
    }

    /** See {@link PositionIndexStore#writeCheckpoint}. */
    void writeCheckpoint(
            RegisteredIndexDelta registeredDelta,
            TableBucket bucket,
            @Nullable File localIndexSst,
            Map<Long, String> dataFileNamesById)
            throws IOException {
        FsPath dir = layout.checkpointDir(bucket, registeredDelta.getManifest());
        FsPath manifestPath = new FsPath(dir, RowPosCheckpointManifest.FILE_NAME);
        if (readBytesIfExists(manifestPath) != null) {
            return;
        }
        List<SstFileEntry> ssts = new ArrayList<>();
        if (localIndexSst != null) {
            // a unique name per attempt, so no attempt overwrites the SST of another
            String name =
                    String.format("%016x", ThreadLocalRandom.current().nextLong()) + SST_SUFFIX;
            copyFromLocal(localIndexSst, new FsPath(dir, name));
            ssts.add(new SstFileEntry(name, localIndexSst.length()));
        }
        byte[] manifest = new RowPosCheckpointManifest(ssts, dataFileNamesById).toJsonBytes();
        FSDataOutputStream out;
        try {
            out =
                    manifestPath
                            .getFileSystem()
                            .create(manifestPath, FileSystem.WriteMode.NO_OVERWRITE);
        } catch (IOException e) {
            if (readBytesIfExists(manifestPath) != null) {
                // another writer created it first; its checkpoint stays
                return;
            }
            throw e;
        }
        try (FSDataOutputStream stream = out) {
            stream.write(manifest);
        }
    }

    /**
     * Reads the manifest of the checkpoint in {@code dir}, or returns null if it is missing, cut
     * short by a crash on a file system without atomic writes, or in a format version this release
     * cannot read, such as a newer one.
     */
    @Nullable
    private static RowPosCheckpointManifest readCheckpointManifest(FsPath dir) throws IOException {
        byte[] bytes = readBytesIfExists(new FsPath(dir, RowPosCheckpointManifest.FILE_NAME));
        if (bytes == null) {
            return null;
        }
        try {
            RowPosCheckpointManifest manifest = RowPosCheckpointManifest.fromJsonBytes(bytes);
            // Reads and cleanup resolve these names relative to the checkpoint directory.
            for (SstFileEntry sst : manifest.getSsts()) {
                String name = sst.getFileName();
                if (!name.endsWith(SST_SUFFIX)
                        || name.contains("/")
                        || name.contains("\\")
                        || name.contains(":")) {
                    return null;
                }
            }
            return manifest;
        } catch (UncheckedIOException | IllegalArgumentException e) {
            return null;
        }
    }
}
