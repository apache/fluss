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
import org.apache.fluss.utils.FileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyFromLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.copyToLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.deleteOrThrow;
import static org.apache.fluss.fs.utils.FileSystemUtils.listStatusIfExists;
import static org.apache.fluss.fs.utils.FileSystemUtils.readBytesIfExists;
import static org.apache.fluss.fs.utils.FileSystemUtils.writeBytes;
import static org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore.createTempDirectory;

/**
 * The checkpoints of a {@link FlussPositionIndexStore}: one bucket's full index at a registration.
 *
 * <p>Each bucket writes its checkpoint under the delta directory of its registration, except the
 * SSTs, which its later checkpoints can share. A writer uploads the RocksDB files, except the SSTs
 * of its previous checkpoint, under unique names, and publishes a {@link RowPosCheckpointManifest}
 * only if none exists. The manifest marks the checkpoint as complete. Writers never replace a
 * manifest, even an incomplete one, so a delayed writer cannot overwrite another writer's
 * checkpoint.
 *
 * <p>Before a writer publishes a checkpoint, it records which SSTs of its previous one the new one
 * doesn't use, and a replaced leader records all SSTs of its last one, see {@link RetiredSsts}.
 * Deleting a delta deletes only the recorded SSTs.
 *
 * <p>Readers skip missing, truncated or unsupported manifests and can use a checkpoint at another
 * registration. The registered delta manifest path identifies the checkpoint directory for each
 * bucket, so recovery never lists the store.
 */
final class IndexCheckpointStore {

    private static final Logger LOG = LoggerFactory.getLogger(IndexCheckpointStore.class);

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
        RowPosCheckpointManifest manifest =
                parseIfReadable(
                        new FsPath(dir, RowPosCheckpointManifest.FILE_NAME),
                        RowPosCheckpointManifest::fromJsonBytes);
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
            if (previousCheckpoint != null) {
                // no later checkpoint reuses its SSTs
                retireCheckpoint(previousCheckpoint);
            }
            return null;
        }
        RowPosCheckpointManifest manifest =
                new RowPosCheckpointManifest(
                        uploadFiles(dir, bucket, checkpoint.getLocalDir(), previousCheckpoint),
                        checkpoint.getDataFileNamesById());
        if (previousCheckpoint != null) {
            // before the checkpoint is published, as the previous one can be deleted from then on
            retireSsts(previousCheckpoint, manifest.getCheckpointFiles());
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
            CheckpointFileEntry file = uploadedSsts.get(local.getName());
            if (file == null) {
                file =
                        new CheckpointFileEntry(
                                local.getName(), UUID.randomUUID().toString(), local.length());
                copyFromLocal(local, remotePath(dir, bucket, file));
            }
            files.add(file);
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

    /** See {@link PositionIndexStore#retireCheckpoint}. */
    void retireCheckpoint(IndexCheckpoint checkpoint) {
        retireSsts(checkpoint, Collections.emptyList());
    }

    /** Records which SSTs of {@code checkpoint} are not in {@code nextCheckpointFiles}. */
    private void retireSsts(
            IndexCheckpoint checkpoint, List<CheckpointFileEntry> nextCheckpointFiles) {
        List<String> retiredSsts =
                checkpoint.getManifest().getCheckpointFiles().stream()
                        .filter(f -> isSst(f) && !nextCheckpointFiles.contains(f))
                        .map(CheckpointFileEntry::getRemoteName)
                        .collect(Collectors.toList());
        if (retiredSsts.isEmpty()) {
            return;
        }
        FsPath dir = layout.retiredDir(checkpoint.getRegisteredDelta().getManifest());
        try {
            writeBytes(
                    new FsPath(dir, UUID.randomUUID().toString()),
                    new RetiredSsts(checkpoint.getBucket(), retiredSsts).toJsonBytes(),
                    FileSystem.WriteMode.NO_OVERWRITE);
        } catch (IOException e) {
            // must not fail the next checkpoint, whose files are uploaded already
            LOG.warn(
                    "Failed to record the retired SSTs of the position index {}, orphaned files may"
                            + " exist.",
                    checkpoint,
                    e);
        }
    }

    /** Deletes the SSTs that the retirement records of a delta list. */
    void deleteRetiredSsts(String deltaManifest) throws IOException {
        // TODO: Let remove_orphan_files delete the SSTs that no readable record lists (#5692).
        for (FileStatus record : listStatusIfExists(layout.retiredDir(deltaManifest))) {
            RetiredSsts retiredSsts = parseIfReadable(record.getPath(), RetiredSsts::fromJsonBytes);
            if (retiredSsts == null) {
                continue;
            }
            FsPath sharedDir = layout.sharedDir(retiredSsts.getBucket());
            for (String fileName : retiredSsts.getFileNames()) {
                deleteOrThrow(new FsPath(sharedDir, fileName), false);
            }
        }
    }

    /**
     * Reads the file at {@code path}, or returns null if it is missing, cut short by a crash on a
     * file system without atomic writes, or in a format version this release cannot read, such as a
     * newer one.
     */
    @Nullable
    private static <T> T parseIfReadable(FsPath path, Function<byte[], T> parser)
            throws IOException {
        byte[] bytes = readBytesIfExists(path);
        if (bytes == null) {
            return null;
        }
        try {
            return parser.apply(bytes);
        } catch (UncheckedIOException | IllegalArgumentException e) {
            return null;
        }
    }
}
