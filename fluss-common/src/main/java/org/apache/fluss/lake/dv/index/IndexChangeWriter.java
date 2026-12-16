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

import org.apache.fluss.fs.FileStatus;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.lake.dv.index.PositionIndexStore.BucketChange;
import org.apache.fluss.lake.dv.index.PositionIndexStore.BucketPart;
import org.apache.fluss.lake.dv.index.PositionIndexStore.StagedPartWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.RetryUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.fluss.lake.dv.index.IndexFiles.deleteOrThrow;
import static org.apache.fluss.lake.dv.index.IndexFiles.download;
import static org.apache.fluss.lake.dv.index.IndexFiles.exists;
import static org.apache.fluss.lake.dv.index.IndexFiles.readBytesIfExists;
import static org.apache.fluss.lake.dv.index.IndexFiles.upload;
import static org.apache.fluss.lake.dv.index.IndexFiles.writeBytes;
import static org.apache.fluss.lake.dv.index.IndexLayout.CHANGE_STARTED;
import static org.apache.fluss.lake.dv.index.IndexSsts.publishSst;
import static org.apache.fluss.lake.dv.index.RecoveryManifest.partitionKey;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Writes, completes and deletes the changes of a {@link FlussPositionIndexStore}. A change writes
 * its {@code _STARTED} marker first and its recovery manifest last; until the recovery manifest
 * exists, the change can be written again. Staging changes are never completed.
 */
final class IndexChangeWriter {

    // Creating the start marker while another writer uploads it is retried for about 2.6 s in
    // total.
    private static final int MARK_STARTED_ATTEMPTS = 10;
    private static final long MARK_STARTED_INITIAL_BACKOFF_MS = 20;
    private static final long MARK_STARTED_MAX_BACKOFF_MS = 500;

    private final IndexLayout layout;
    // null to use the JVM's temporary directory
    @Nullable private final File localTmpDir;
    private final Clock clock;
    // Changes whose format version has been checked. A change's format version never changes.
    private final Set<Long> checkedChanges = ConcurrentHashMap.newKeySet();

    IndexChangeWriter(IndexLayout layout, @Nullable File localTmpDir, Clock clock) {
        this.layout = layout;
        this.localTmpDir = localTmpDir;
        this.clock = clock;
    }

    BucketPart writeBucket(
            long changeId, TableBucket bucket, Iterator<Map.Entry<byte[], FilePos>> entries)
            throws IOException {
        markStarted(changeId);
        try (SstPartWriter ssts =
                new SstPartWriter(
                        createTempDirectory("fluss-pkidx-"),
                        layout.bucketDir(changeId, bucket),
                        "")) {
            while (entries.hasNext()) {
                Map.Entry<byte[], FilePos> e = entries.next();
                if (e.getValue() == null) {
                    ssts.delete(e.getKey());
                } else {
                    ssts.put(e.getKey(), e.getValue().encode());
                }
            }
            return ssts.finish();
        }
    }

    StagedPartWriter stageBucket(
            long stagingId, TableBucket bucket, String namePrefix, @Nullable File localDir)
            throws IOException {
        markStarted(stagingId);
        File tmp =
                IndexFiles.createTempDirectory(
                        localDir == null ? localTmpDir : localDir, "fluss-pkidx-stage-");
        return new FsStagedPartWriter(tmp, layout.bucketDir(stagingId, bucket), namePrefix);
    }

    BucketPart publishStaged(
            long stagingId,
            long changeId,
            TableBucket bucket,
            BucketPart staged,
            Map<Long, Long> newIds)
            throws IOException {
        markStarted(changeId);
        if (staged.files.isEmpty()) {
            return BucketPart.NONE;
        }
        checkChangeVersion(stagingId);
        FsPath source = layout.bucketDir(stagingId, bucket);
        FsPath target = layout.bucketDir(changeId, bucket);
        File tmp = createTempDirectory("fluss-pkidx-publish-");
        try {
            List<RowPosSstIndex.SstFileEntry> published = new ArrayList<>();
            for (RowPosSstIndex.SstFileEntry f : staged.files) {
                File in = new File(tmp, "staged-" + f.getFileName());
                download(new FsPath(source, f.getFileName()), in); // throws if gone
                File out = new File(tmp, f.getFileName());
                publishSst(in, out, newIds);
                upload(out, new FsPath(target, f.getFileName()));
                published.add(new RowPosSstIndex.SstFileEntry(f.getFileName(), out.length()));
                Files.delete(in.toPath());
                Files.delete(out.toPath());
            }
            return new BucketPart(published);
        } finally {
            FileUtils.deleteDirectoryQuietly(tmp);
        }
    }

    LakeIndexRegistration commitChange(
            long changeId,
            long baseSnapshotId,
            long maxFileId,
            Map<TableBucket, BucketChange> buckets)
            throws IOException {
        Map<Long, Map<Integer, List<RowPosSstIndex.SstFileEntry>>> ssts = new TreeMap<>();
        Map<Long, Map<Integer, Map<Long, String>>> added = new HashMap<>();
        Map<Long, Map<Integer, List<String>>> removed = new HashMap<>();
        for (Map.Entry<TableBucket, BucketChange> e : buckets.entrySet()) {
            TableBucket tb = e.getKey();
            BucketChange c = e.getValue();
            if (c.part.files.isEmpty() && c.addedFiles.isEmpty() && c.removedFiles.isEmpty()) {
                // untouched buckets are left out
                continue;
            }
            for (long fileId : c.addedFiles.keySet()) {
                // The next change takes ids above maxFileId, so a higher id here would be reused.
                checkArgument(
                        fileId <= maxFileId,
                        "Index change %s adds file id %s, above its max file id %s.",
                        changeId,
                        fileId,
                        maxFileId);
            }
            long pid = partitionKey(tb);
            ssts.computeIfAbsent(pid, k -> new HashMap<>()).put(tb.getBucket(), c.part.files);
            added.computeIfAbsent(pid, k -> new HashMap<>()).put(tb.getBucket(), c.addedFiles);
            if (!c.removedFiles.isEmpty()) {
                removed.computeIfAbsent(pid, k -> new HashMap<>())
                        .put(tb.getBucket(), c.removedFiles);
            }
        }
        Map<Long, Set<Integer>> touched = new TreeMap<>();
        for (Map.Entry<Long, Map<Integer, List<RowPosSstIndex.SstFileEntry>>> e : ssts.entrySet()) {
            touched.put(e.getKey(), new TreeSet<>(e.getValue().keySet()));
        }
        RecoveryManifest recovery = new RecoveryManifest(baseSnapshotId, maxFileId, touched);
        FsPath path = layout.recoveryManifestPath(changeId);
        byte[] json = recovery.toJsonBytes();
        byte[] existing = readBytesIfExists(path);
        if (existing != null) {
            // A complete change never changes. A retry of its commit writes the same recovery
            // manifest, so it gets the registration without writing anything.
            if (!Arrays.equals(existing, json)) {
                throw new IOException(
                        String.format(
                                "Index change %s is already complete with another recovery"
                                        + " manifest.",
                                changeId));
            }
            return recovery.registration(path.toString());
        }

        markStarted(changeId);
        for (long pid : ssts.keySet()) {
            writeBytes(
                    layout.manifestPath(changeId, pid == -1L ? null : pid),
                    RowPosSstIndex.manifest(
                                    ssts.get(pid),
                                    added.get(pid),
                                    removed.getOrDefault(pid, Collections.emptyMap()))
                            .toJsonBytes());
        }
        // Written last: the change is complete once this file exists.
        writeBytes(path, json, FileSystem.WriteMode.NO_OVERWRITE);
        return recovery.registration(path.toString());
    }

    /** Creates a local directory for temporary files. */
    private File createTempDirectory(String prefix) throws IOException {
        return IndexFiles.createTempDirectory(localTmpDir, prefix);
    }

    /**
     * Deletes a change. Its recovery manifest is deleted first, so a reader fails instead of
     * reading part of the change. Deleting a change that does not exist does nothing.
     */
    void deleteChange(long changeId) throws IOException {
        FsPath dir = layout.changeDir(changeId);
        // A reader fails on a change without its recovery manifest instead of reading part of it.
        deleteOrThrow(layout.recoveryManifestPath(changeId), false);
        FileStatus[] children;
        try {
            children = dir.getFileSystem().listStatus(dir);
        } catch (FileNotFoundException e) {
            children = null;
        }
        if (children != null) {
            for (FileStatus child : children) {
                if (!CHANGE_STARTED.equals(child.getPath().getName())) {
                    deleteOrThrow(child.getPath(), child.isDir());
                }
            }
        }
        // Deleted last, so the orphan cleanup can still tell when a partly deleted change started.
        deleteOrThrow(new FsPath(dir, CHANGE_STARTED), false);
        deleteOrThrow(dir, false);
        checkedChanges.remove(changeId);
    }

    /**
     * Writes the change's {@code _STARTED} marker unless it already exists. Writers of one change
     * may call this concurrently. A create that fails because another writer created the marker
     * first succeeds. On an object store, a create that races another writer's upload fails before
     * the marker is visible, so it is retried until the marker exists.
     */
    private void markStarted(long changeId) throws IOException {
        FsPath started = new FsPath(layout.changeDir(changeId), CHANGE_STARTED);
        RetryUtils.executeIOWithRetry(
                () -> {
                    if (!exists(started)) {
                        try {
                            // Keep the start time of the first writer.
                            writeBytes(
                                    started,
                                    JsonSerdeUtils.writeValueAsBytes(
                                            clock.milliseconds(), ChangeStartedJsonSerde.INSTANCE),
                                    FileSystem.WriteMode.NO_OVERWRITE);
                        } catch (IOException e) {
                            if (!exists(started)) {
                                throw e;
                            }
                        }
                    }
                    return null;
                },
                "Marking index change " + changeId + " started",
                MARK_STARTED_ATTEMPTS,
                MARK_STARTED_INITIAL_BACKOFF_MS,
                MARK_STARTED_MAX_BACKOFF_MS);
    }

    /** Checks the format version in a change's {@code _STARTED} before its SSTs are read. */
    private void checkChangeVersion(long changeId) throws IOException {
        if (checkedChanges.contains(changeId)) {
            return;
        }
        FsPath started = new FsPath(layout.changeDir(changeId), CHANGE_STARTED);
        byte[] json = readBytesIfExists(started);
        if (json == null) {
            throw new IOException("Index change " + changeId + ": " + started + " is missing.");
        }
        try {
            JsonSerdeUtils.readValue(json, ChangeStartedJsonSerde.INSTANCE);
        } catch (RuntimeException e) {
            throw new IOException(String.format("Failed to read %s.", started), e);
        }
        checkedChanges.add(changeId);
    }
}
