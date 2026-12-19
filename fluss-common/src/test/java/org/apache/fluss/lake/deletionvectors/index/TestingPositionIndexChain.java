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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.TableBucket;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * A test model of a table's position index registrations, oldest first, as Fluss keeps them. The
 * first registration is for snapshot {@link #FIRST_SNAPSHOT}, and each later one is for the next
 * snapshot.
 */
final class TestingPositionIndexChain {

    private static final long FIRST_SNAPSHOT = 100L;

    private final PositionIndexStore store;
    private final List<ChainEntry> entries = new ArrayList<>();
    private long nextSnapshot = FIRST_SNAPSHOT;
    private long maxFileId = LakeIndexRegistration.NO_FILE_ID;

    TestingPositionIndexChain(PositionIndexStore store) {
        this.store = store;
    }

    /** Returns the registrations, oldest first; the list changes with the chain. */
    List<ChainEntry> entries() {
        return entries;
    }

    ChainEntry get(int index) {
        return entries.get(index);
    }

    /** Returns the base of the next delta. */
    IndexBase base() {
        return new IndexBase(lastSnapshotId(), maxFileId);
    }

    long lastSnapshotId() {
        return entries.isEmpty()
                ? LakeIndexRegistration.EMPTY_LAKE
                : entries.get(entries.size() - 1).getSnapshotId();
    }

    /** Registers the next snapshot with the delta of {@code registration}. */
    ChainEntry append(LakeIndexRegistration registration) {
        ChainEntry entry =
                new ChainEntry(
                        registration.getBaseSnapshotId(),
                        nextSnapshot++,
                        registration.getManifest());
        entries.add(entry);
        maxFileId = Math.max(maxFileId, registration.getMaxFileId());
        return entry;
    }

    /** Writes a delta with {@code parts} on the last snapshot, without registering it. */
    LakeIndexRegistration writeDelta(StagedBucketDelta... parts) throws IOException {
        try (IndexDeltaWriter delta = store.newDelta(base())) {
            for (StagedBucketDelta part : parts) {
                delta.addStagedBucket(part);
            }
            return delta.finish();
        }
    }

    /** Writes an empty delta on the last snapshot, and registers the next snapshot with it. */
    ChainEntry appendEmpty() throws IOException {
        return append(writeDelta());
    }

    /**
     * Stages a part of {@code bucket} with one key at position {@code pos} of data file {@code
     * file}.
     */
    static StagedBucketDelta stage(
            PositionIndexStore store,
            TableBucket bucket,
            long baseSnapshotId,
            String key,
            String file,
            long pos)
            throws IOException {
        try (StagedBucketWriter writer = store.stageBucket(bucket, baseSnapshotId)) {
            writer.put(key.getBytes(StandardCharsets.UTF_8), new FilePos(0, pos));
            writer.addFile(0, file);
            return writer.finish();
        }
    }

    static long deltaId(ChainEntry entry) {
        return deltaId(entry.getManifest());
    }

    static long deltaId(String manifest) {
        return Long.parseLong(new FsPath(manifest).getParent().getName());
    }

    static Path deltaDir(String manifest) {
        return localPath(manifest).getParent();
    }

    /** Returns the local path of a file of a store on a local file system. */
    static Path localPath(String path) {
        return Paths.get(new FsPath(path).toUri().getPath());
    }

    /**
     * Returns the delta ids of the checkpoints of a bucket of the store under {@code lakeDir}, in
     * ascending order.
     */
    static List<Long> checkpointIds(Path lakeDir, TableBucket bucket) throws IOException {
        return new ArrayList<>(childIds(checkpointsDir(lakeDir, bucket)));
    }

    /** Returns the directory of the checkpoints of a bucket of the store under {@code lakeDir}. */
    static Path checkpointsDir(Path lakeDir, TableBucket bucket) {
        Path dir = lakeDir.resolve("rowPos/checkpoints");
        if (bucket.getPartitionId() != null) {
            dir = dir.resolve(String.valueOf(bucket.getPartitionId()));
        }
        return dir.resolve(String.valueOf(bucket.getBucket()));
    }

    private static Set<Long> childIds(Path dir) throws IOException {
        Set<Long> ids = new TreeSet<>();
        if (Files.isDirectory(dir)) {
            try (Stream<Path> children = Files.list(dir)) {
                children.forEach(c -> ids.add(Long.parseLong(c.getFileName().toString())));
            }
        }
        return ids;
    }
}
