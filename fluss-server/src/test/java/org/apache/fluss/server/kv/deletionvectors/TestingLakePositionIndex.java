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

import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTable.LakeSnapshotMetadata;
import org.apache.fluss.utils.json.TableBucketOffsets;

import io.github.fluss_contrib.rocksdb.Checkpoint;
import io.github.fluss_contrib.rocksdb.RocksDBException;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.stream.Collectors;

import static org.apache.fluss.fs.utils.FileSystemUtils.writeBytes;

/** The position index of one bucket in the lake: its registered snapshots and checkpoints. */
final class TestingLakePositionIndex {

    private final TableBucket bucket;
    private final File dir;
    private final PositionIndexStore store;
    private final TestingRegisteredIndexDeltas registeredDeltas;
    private final List<LakeSnapshotMetadata> registeredSnapshots = new ArrayList<>();

    TestingLakePositionIndex(TableBucket bucket, File dir) {
        this.bucket = bucket;
        this.dir = dir;
        this.store = new FlussPositionIndexStore(new FsPath(new File(dir, "lake").toURI()), dir);
        this.registeredDeltas = new TestingRegisteredIndexDeltas(store);
    }

    PositionIndexStore store() {
        return store;
    }

    /** Returns the table's registered lake snapshots. */
    Optional<LakeTable> lakeTable() {
        return registeredSnapshots.isEmpty()
                ? Optional.empty()
                : Optional.of(new LakeTable(new ArrayList<>(registeredSnapshots)));
    }

    /** Hides the latest registered lake snapshot, as an outdated read would. */
    void hideLatestSnapshot() {
        registeredSnapshots.remove(registeredSnapshots.size() - 1);
    }

    /** Drops the oldest registered lake snapshot. */
    void dropOldestSnapshot() {
        registeredSnapshots.remove(0);
    }

    /**
     * Drops the registered lake snapshots before the latest one with a checkpoint, and deletes
     * their files. Returns how many there were.
     */
    int dropSnapshotsBeforeTheLatestCheckpoint() throws IOException {
        for (int i = registeredSnapshots.size() - 1; i > 0; i--) {
            if (hasCheckpoint(registeredSnapshots.get(i).toRegisteredIndexDelta())) {
                List<LakeSnapshotMetadata> dropped = registeredSnapshots.subList(0, i);
                store.deleteDroppedDeltas(
                        deltaManifestsOf(dropped),
                        deltaManifestsOf(
                                registeredSnapshots.subList(i, registeredSnapshots.size())));
                dropped.clear();
                return i;
            }
        }
        return 0;
    }

    private static List<String> deltaManifestsOf(List<LakeSnapshotMetadata> snapshots) {
        return snapshots.stream()
                .map(snapshot -> snapshot.getIndexRegistration().getManifest())
                .collect(Collectors.toList());
    }

    /** Stores {@code checkpoint} as the one at the lake snapshot of {@code delta}. */
    @Nullable
    IndexCheckpoint writeCheckpoint(
            RegisteredIndexDelta delta,
            LocalBucketCheckpoint checkpoint,
            @Nullable IndexCheckpoint previousCheckpoint)
            throws IOException {
        return store.writeCheckpoint(delta, bucket, checkpoint, previousCheckpoint);
    }

    /** Stores a checkpoint without rows, as another leader would. */
    void writeEmptyCheckpoint(RegisteredIndexDelta delta, Map<Long, String> dataFileNamesById)
            throws IOException {
        File tempDir = Files.createTempDirectory(dir.toPath(), "empty").toFile();
        File checkpointDir = new File(tempDir, "checkpoint");
        try (RocksDBInstance rocksDB =
                        RocksDBInstance.openEmpty(new File(tempDir, "db"), null, null);
                Checkpoint checkpoint = Checkpoint.create(rocksDB.db())) {
            checkpoint.createCheckpoint(checkpointDir.getPath());
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
        writeCheckpoint(delta, new LocalBucketCheckpoint(checkpointDir, dataFileNamesById), null);
    }

    /** Downloads the checkpoint of the index at the lake snapshot of {@code delta}. */
    LocalBucketCheckpoint readCheckpoint(RegisteredIndexDelta delta) throws IOException {
        return store.readCheckpoint(store.getCheckpoint(bucket, delta), new File(dir, "downloads"));
    }

    /** Returns the names of the remote SSTs of all checkpoints. */
    String[] sharedSsts() {
        return new File(dir, "lake/rowPos/shared/" + bucket.getBucket()).list();
    }

    boolean hasCheckpoint(RegisteredIndexDelta delta) throws IOException {
        return store.getCheckpoint(bucket, delta) != null;
    }

    /** Returns the delta of the latest registered lake snapshot. */
    RegisteredIndexDelta latestDelta() {
        return registeredSnapshots.get(registeredSnapshots.size() - 1).toRegisteredIndexDelta();
    }

    /** Registers the next snapshot, and returns the bucket's part of its delta. */
    LocalBucketDelta next(
            SortedMap<String, FilePos> rows, List<String> addedFiles, List<String> removedFiles)
            throws IOException {
        return store.downloadBucket(
                register(rows, addedFiles, removedFiles, 0), bucket, new File(dir, "downloads"));
    }

    /**
     * Registers the next snapshot.
     *
     * @param rows the new positions of keys, or null for deleted keys. The file id of a position is
     *     the index of its data file in {@code addedFiles}
     */
    RegisteredIndexDelta register(
            SortedMap<String, FilePos> rows,
            List<String> addedFiles,
            List<String> removedFiles,
            long readableOffset)
            throws IOException {
        try (StagedBucketWriter writer =
                store.stageBucket(bucket, registeredDeltas.lastSnapshotId())) {
            for (Map.Entry<String, FilePos> row : rows.entrySet()) {
                byte[] key = row.getKey().getBytes(StandardCharsets.UTF_8);
                if (row.getValue() == null) {
                    writer.delete(key);
                } else {
                    writer.put(key, row.getValue());
                }
            }
            for (int i = 0; i < addedFiles.size(); i++) {
                writer.addFile(i, addedFiles.get(i));
            }
            removedFiles.forEach(writer::removeFile);
            LakeIndexRegistration registration = registeredDeltas.writeDelta(writer.finish());
            RegisteredIndexDelta delta = registeredDeltas.append(registration);
            FsPath offsets = new FsPath(new File(dir, delta.getSnapshotId() + ".offsets").toURI());
            writeBytes(
                    offsets,
                    new TableBucketOffsets(
                                    bucket.getTableId(),
                                    Collections.singletonMap(bucket, readableOffset))
                            .toJsonBytes(),
                    FileSystem.WriteMode.OVERWRITE);
            registeredSnapshots.add(
                    new LakeSnapshotMetadata(
                            delta.getSnapshotId(), offsets, offsets, registration));
            return delta;
        }
    }
}
