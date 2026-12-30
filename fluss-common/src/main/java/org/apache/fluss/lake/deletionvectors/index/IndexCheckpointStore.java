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
import org.apache.fluss.fs.FileStatus;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosCheckpointManifest.CheckpointFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.FileUtils;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyFromLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.copyToLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.deleteOrThrow;
import static org.apache.fluss.fs.utils.FileSystemUtils.listStatusIfExists;
import static org.apache.fluss.fs.utils.FileSystemUtils.readBytesIfExists;
import static org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore.createTempDirectory;

/**
 * The checkpoints of a {@link FlussPositionIndexStore}: one bucket's full index at a registration.
 *
 * <p>Each bucket writes its checkpoint under the delta directory of its registration, except the
 * SSTs, which its later checkpoints share. A writer uploads the RocksDB files that its previous
 * checkpoint doesn't have, under unique names, and publishes a {@link RowPosCheckpointManifest}
 * only if none exists. The manifest marks the checkpoint as complete. Writers never replace a
 * manifest, even an incomplete one, so a delayed writer cannot overwrite another writer's
 * checkpoint.
 *
 * <p>Readers skip missing, truncated or unsupported manifests and can use a checkpoint at another
 * registration. The registered delta manifest path identifies the checkpoint directory for each
 * bucket, so recovery never lists the store.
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
        return manifest == null ? null : new IndexCheckpoint(registeredDelta, bucket, manifest);
    }

    /** See {@link PositionIndexStore#readCheckpoint}. */
    LocalBucketCheckpoint readCheckpoint(IndexCheckpoint checkpoint, File localDir)
            throws IOException {
        TableBucket bucket = checkpoint.getBucket();
        FsPath dir = layout.checkpointDir(bucket, checkpoint.getRegisteredDelta().getManifest());
        RowPosCheckpointManifest manifest = checkpoint.getManifest();
        File target = createTempDirectory(localDir, "fluss-pkidx-ckpt-");
        try {
            for (CheckpointFileEntry f : manifest.getCheckpointFiles()) {
                FsPath remote = remotePath(dir, bucket, f);
                File local = new File(target, f.getLocalName());
                copyToLocal(remote, local); // throws if gone
                if (local.length() != f.getFileSize()) {
                    throw new IOException(
                            String.format(
                                    "%s has %s bytes, but the %s in %s lists %s.",
                                    remote,
                                    local.length(),
                                    RowPosCheckpointManifest.FILE_NAME,
                                    dir,
                                    f.getFileSize()));
                }
            }
            return new LocalBucketCheckpoint(target, manifest.getDataFileNamesById());
        } catch (IOException | RuntimeException e) {
            FileUtils.deleteDirectoryQuietly(target);
            throw e;
        }
    }

    /** See {@link PositionIndexStore#writeCheckpoint}. */
    @Nullable
    IndexCheckpoint writeCheckpoint(
            RegisteredIndexDelta registeredDelta,
            TableBucket bucket,
            LocalBucketCheckpoint checkpoint,
            @Nullable IndexCheckpoint previousCheckpoint)
            throws IOException {
        FsPath dir = layout.checkpointDir(bucket, registeredDelta.getManifest());
        FsPath manifestPath = new FsPath(dir, RowPosCheckpointManifest.FILE_NAME);
        if (readBytesIfExists(manifestPath) != null) {
            return null;
        }
        RowPosCheckpointManifest manifest =
                new RowPosCheckpointManifest(
                        uploadFiles(dir, bucket, checkpoint.getLocalDir(), previousCheckpoint),
                        checkpoint.getDataFileNamesById());
        if (previousCheckpoint != null) {
            // A cleanup can have deleted it during the upload. One that deletes it from now on sees
            // the uploaded files, and keeps the SSTs of the bucket.
            checkNotDeleted(previousCheckpoint.getRegisteredDelta().getManifest());
        }
        FSDataOutputStream out;
        try {
            out =
                    manifestPath
                            .getFileSystem()
                            .create(manifestPath, FileSystem.WriteMode.NO_OVERWRITE);
        } catch (IOException e) {
            if (readBytesIfExists(manifestPath) != null) {
                // another writer created it first; its checkpoint stays
                return null;
            }
            throw e;
        }
        try (FSDataOutputStream stream = out) {
            stream.write(manifest.toJsonBytes());
        }
        return new IndexCheckpoint(registeredDelta, bucket, manifest);
    }

    /** Uploads the files, except the SSTs of the previous checkpoint, which never change. */
    private List<CheckpointFileEntry> uploadFiles(
            FsPath dir,
            TableBucket bucket,
            File localDir,
            @Nullable IndexCheckpoint previousCheckpoint)
            throws IOException {
        Map<String, CheckpointFileEntry> uploadedSsts = new HashMap<>();
        if (previousCheckpoint != null) {
            for (CheckpointFileEntry f : previousCheckpoint.getManifest().getCheckpointFiles()) {
                if (isSst(f)) {
                    uploadedSsts.put(f.getLocalName(), f);
                }
            }
        }
        List<CheckpointFileEntry> files = new ArrayList<>();
        for (Path path : FileUtils.listDirectory(localDir.toPath())) {
            File local = path.toFile();
            CheckpointFileEntry uploaded = uploadedSsts.get(local.getName());
            if (uploaded == null) {
                uploaded =
                        new CheckpointFileEntry(
                                local.getName(), UUID.randomUUID().toString(), local.length());
                copyFromLocal(local, remotePath(dir, bucket, uploaded));
            }
            files.add(uploaded);
        }
        return files;
    }

    /** Returns the path of a file of the bucket's checkpoint in {@code dir}. */
    private FsPath remotePath(FsPath dir, TableBucket bucket, CheckpointFileEntry file) {
        return new FsPath(isSst(file) ? layout.sharedDir(bucket) : dir, file.getRemoteName());
    }

    private static boolean isSst(CheckpointFileEntry file) {
        return file.getLocalName().endsWith(SST_SUFFIX);
    }

    Set<FsPath> listSsts(String deltaManifest) throws IOException {
        Set<FsPath> ssts = new HashSet<>();
        for (Map.Entry<FsPath, FsPath> e : listCheckpointDirs(deltaManifest).entrySet()) {
            RowPosCheckpointManifest manifest = readCheckpointManifest(e.getValue());
            if (manifest != null) {
                ssts.addAll(getSsts(manifest, e.getKey()));
            }
        }
        return ssts;
    }

    /** Deletes the SSTs of dropped deltas that no checkpoint of the kept ones uses. */
    void deleteUnusedSsts(Set<FsPath> ssts, Collection<String> keptDeltaManifests)
            throws IOException {
        if (ssts.isEmpty()) {
            return;
        }
        Set<FsPath> unused = new HashSet<>(ssts);
        for (String deltaManifest : keptDeltaManifests) {
            for (Map.Entry<FsPath, FsPath> e : listCheckpointDirs(deltaManifest).entrySet()) {
                FsPath sharedDir = e.getKey();
                RowPosCheckpointManifest manifest = readCheckpointManifest(e.getValue());
                if (manifest == null) {
                    // It is unfinished or unreadable, so it could use any SST of its bucket.
                    unused.removeIf(sst -> sst.getParent().equals(sharedDir));
                } else {
                    unused.removeAll(getSsts(manifest, sharedDir));
                }
            }
            // A later cleanup, for example by a new coordinator, can delete these checkpoints
            // meanwhile, and their SSTs would look unused.
            checkNotDeleted(deltaManifest);
        }
        IOException failure = null;
        for (FsPath sst : unused) {
            try {
                deleteOrThrow(sst, false);
            } catch (IOException e) {
                failure = ExceptionUtils.firstOrSuppressed(e, failure);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /** A cleanup deletes the manifest of a delta before the SSTs of its checkpoints. */
    private static void checkNotDeleted(String deltaManifest) throws IOException {
        FsPath path = new FsPath(deltaManifest);
        if (!path.getFileSystem().exists(path)) {
            throw new IOException(
                    "The index delta " + deltaManifest + " has already been deleted.");
        }
    }

    private static Set<FsPath> getSsts(RowPosCheckpointManifest manifest, FsPath sharedDir) {
        return manifest.getCheckpointFiles().stream()
                .filter(IndexCheckpointStore::isSst)
                .map(f -> new FsPath(sharedDir, f.getRemoteName()))
                .collect(Collectors.toSet());
    }

    /** Returns the directories of the delta's checkpoints, by the directories of their SSTs. */
    private Map<FsPath, FsPath> listCheckpointDirs(String deltaManifest) throws IOException {
        Map<FsPath, FsPath> checkpointDirs = new HashMap<>();
        listCheckpointDirs(
                layout.checkpointsDir(deltaManifest), layout.sharedDir(), checkpointDirs);
        return checkpointDirs;
    }

    /** Both directories have the same subdirectories for partitions and buckets. */
    private static void listCheckpointDirs(
            FsPath dir, FsPath sharedDir, Map<FsPath, FsPath> checkpointDirs) throws IOException {
        for (FileStatus child : listStatusIfExists(dir)) {
            FsPath path = child.getPath();
            if (child.isDir()) {
                listCheckpointDirs(path, new FsPath(sharedDir, path.getName()), checkpointDirs);
            } else {
                checkpointDirs.put(sharedDir, dir);
            }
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
            // Reads and deletions resolve these names relative to a directory.
            for (CheckpointFileEntry f : manifest.getCheckpointFiles()) {
                if (!isFileName(f.getLocalName()) || !isFileName(f.getRemoteName())) {
                    return null;
                }
            }
            return manifest;
        } catch (UncheckedIOException | IllegalArgumentException e) {
            return null;
        }
    }

    private static boolean isFileName(String name) {
        return !name.contains("/") && !name.contains("\\") && !name.contains(":");
    }
}
