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

import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.deletionvectors.PositionIndex.PendingCheckpoint;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.roaringbitmap.longlong.Roaring64NavigableMap.bitmapOf;

/** Tests for {@link PositionIndex}. */
class PositionIndexTest {

    private final TreeMap<String, FilePos> rows = new TreeMap<>();

    private @TempDir File tempDir;
    private TestingLakePositionIndex lakeIndex;
    private PositionIndex index;

    @BeforeEach
    void beforeEach() throws Exception {
        lakeIndex = new TestingLakePositionIndex(new TableBucket(1, 0), tempDir);
        index = PositionIndex.open(new File(tempDir, "index"), null, null);
        rows.put("a", new FilePos(0, 0));
        rows.put("b", new FilePos(0, 1));
        rows.put("c", new FilePos(0, 2));
        ingest("file1", Collections.emptyList());
    }

    @AfterEach
    void afterEach() {
        index.close();
    }

    @Test
    void testLookupReturnsTheRowsOfTheLatestSnapshot() throws Exception {
        assertThat(lookup("c", "a", "b")).containsOnly(entry("file1", bitmapOf(0, 1, 2)));

        rows.put("b", new FilePos(0, 0));
        rows.put("c", null);
        rows.put("d", new FilePos(0, 1));
        ingest("file2", Collections.emptyList());
        assertThat(lookup("d", "a", "b"))
                .containsOnly(entry("file1", bitmapOf(0)), entry("file2", bitmapOf(0, 1)));
        assertThatThrownBy(() -> lookup("a", "c"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no row for a key");
    }

    /** A compaction writes the rows of a data file again and removes the file. */
    @Test
    void testRemovedDataFile() throws Exception {
        rows.put("a", new FilePos(0, 1));
        rows.put("b", new FilePos(0, 0));
        ingest("compacted", Collections.singletonList("file1"));

        assertThat(lookup("a")).containsOnly(entry("compacted", bitmapOf(1)));
        assertThat(lookup("b")).containsOnly(entry("compacted", bitmapOf(0)));
        // not written again
        assertThatThrownBy(() -> lookup("c"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no data file");
    }

    /** The later deltas win, also where they delete a key, and a failure changes nothing. */
    @Test
    void testIngestOfSeveralDeltas() throws Exception {
        rows.put("a", new FilePos(0, 5));
        rows.put("b", new FilePos(0, 6));
        LocalBucketDelta first = next("file2", Collections.emptyList());
        rows.put("a", new FilePos(0, 7));
        rows.put("b", null);
        LocalBucketDelta second = next("file3", Collections.singletonList("file1"));
        File sst = new File(second.getLocalSsts().get(0));
        File hidden = new File(tempDir, "hidden");
        Files.move(sst.toPath(), hidden.toPath());
        assertThatThrownBy(() -> index.ingest(Arrays.asList(first, second)))
                .isInstanceOf(IOException.class);
        assertThat(lookup("a", "b", "c")).containsOnly(entry("file1", bitmapOf(0, 1, 2)));

        Files.move(hidden.toPath(), sst.toPath());
        index.ingest(Arrays.asList(first, second));
        assertThat(lookup("a")).containsOnly(entry("file3", bitmapOf(7)));
        assertThatThrownBy(() -> lookup("b")).hasMessageContaining("no row for a key");
        assertThatThrownBy(() -> lookup("c")).hasMessageContaining("no data file");
    }

    /** A checkpoint is due once the deltas since the last one are as large, or too many. */
    @Test
    void testNeedsCheckpoint() throws Exception {
        assertThat(index.needsCheckpoint()).isTrue();
        putRows(2000);
        ingest("file2", Collections.emptyList());
        writeCheckpoint();
        assertThat(index.needsCheckpoint()).isFalse();

        rows.put("a", new FilePos(0, 0));
        ingest("file3", Collections.emptyList());
        assertThat(index.needsCheckpoint()).isFalse();
        putRows(4000);
        ingest("file4", Collections.emptyList());
        assertThat(index.needsCheckpoint()).isTrue();
        writeCheckpoint();

        // the bucket doesn't change, but the coordinator keeps the deltas of the table for it
        for (int i = 0; i < 49; i++) {
            index.ingest(Collections.singletonList(LocalBucketDelta.EMPTY));
            assertThat(index.needsCheckpoint()).isFalse();
        }
        index.ingest(Collections.singletonList(LocalBucketDelta.EMPTY));
        assertThat(index.needsCheckpoint()).isTrue();
    }

    /** A new leader counts from the checkpoint it loads, but doesn't reuse its SSTs. */
    @Test
    void testNeedsCheckpointOnNewLeader() throws Exception {
        putRows(2000);
        ingest("file2", Collections.emptyList());
        RegisteredIndexDelta checkpointedDelta = lakeIndex.latestDelta();
        writeCheckpoint();

        rows.put("a", new FilePos(0, 0));
        try (PositionIndex newIndex = PositionIndex.open(new File(tempDir, "new"), null, null);
                LocalBucketCheckpoint checkpoint = lakeIndex.readCheckpoint(checkpointedDelta);
                LocalBucketDelta delta = next("file3", Collections.emptyList())) {
            newIndex.initialize(checkpoint, Collections.singletonList(delta));
            assertThat(newIndex.needsCheckpoint()).isFalse();
            assertThat(newIndex.getAndClearPreviousCheckpoint()).isNull();
            assertThat(DeletionVectorsTestUtils.lookup(newIndex, "a", "b"))
                    .containsOnly(entry("file1", bitmapOf(1)), entry("file3", bitmapOf(0)));
        }
    }

    /** Deltas ingested during a checkpoint don't change it, and count towards the next one. */
    @Test
    void testIngestDuringCheckpoint() throws Exception {
        rows.put("a", null);
        ingest("file2", Collections.emptyList());
        RegisteredIndexDelta checkpointedDelta = lakeIndex.latestDelta();
        PendingCheckpoint checkpointed = index.createCheckpoint(new File(tempDir, "checkpoint"));
        rows.put("a", new FilePos(0, 0));
        rows.put("b", null);
        rows.put("c", new FilePos(0, 1));
        putRows(4000);
        ingest("file3", Collections.singletonList("file1"));
        store(checkpointed, checkpointedDelta);
        assertThat(index.needsCheckpoint()).isTrue();
        assertThat(lookup("a", "c")).containsOnly(entry("file3", bitmapOf(0, 1)));

        try (PositionIndex newIndex = PositionIndex.open(new File(tempDir, "new"), null, null);
                LocalBucketCheckpoint checkpoint = lakeIndex.readCheckpoint(checkpointedDelta)) {
            newIndex.initialize(checkpoint, Collections.emptyList());
            assertThat(DeletionVectorsTestUtils.lookup(newIndex, "b", "c"))
                    .containsOnly(entry("file1", bitmapOf(1, 2)));
            assertThatThrownBy(() -> DeletionVectorsTestUtils.lookup(newIndex, "a"))
                    .hasMessageContaining("no row for a key");
        }
    }

    @Test
    void testInitializeWithIncompleteCheckpoint() throws Exception {
        deleteAllRows();
        File emptyDir = Files.createDirectory(new File(tempDir, "incomplete").toPath()).toFile();
        LocalBucketCheckpoint checkpoint =
                new LocalBucketCheckpoint(emptyDir, Collections.emptyMap());

        assertThatThrownBy(() -> index.initialize(checkpoint, Collections.emptyList()))
                .isInstanceOf(IOException.class);
    }

    /** Only an index without rows can be initialized. */
    @Test
    void testInitializeUsedIndex() throws Exception {
        assertThatThrownBy(() -> index.initialize(null, Collections.emptyList()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("index with rows");

        deleteAllRows();
        index.initialize(null, Collections.emptyList());
        PendingCheckpoint checkpoint = index.createCheckpoint(new File(tempDir, "checkpoint"));
        assertThat(checkpoint.localCheckpoint.getDataFileNamesById()).isEmpty();
        // the files of the previous RocksDB instance are deleted
        assertThat(new File(tempDir, "index").list()).hasSize(1);
    }

    /** SSTs of two RocksDB instances can have the same names, so they never share checkpoints. */
    @Test
    void testInitializeDuringCheckpoint() throws Exception {
        deleteAllRows();
        writeCheckpoint();
        ingest("file3", Collections.emptyList());
        PendingCheckpoint checkpoint = index.createCheckpoint(new File(tempDir, "checkpoint"));
        index.initialize(null, Collections.emptyList());
        assertThat(index.getAndClearPreviousCheckpoint()).isNull();
        store(checkpoint, lakeIndex.latestDelta());
        assertThat(index.getAndClearPreviousCheckpoint()).isNull();
    }

    @Test
    void testFailedInitialize() throws Exception {
        deleteAllRows();
        rows.put("a", new FilePos(0, 0));
        try (LocalBucketDelta delta = next("file3", Collections.emptyList())) {
            File sst = new File(delta.getLocalSsts().get(0));
            File hidden = new File(tempDir, "hidden");
            Files.move(sst.toPath(), hidden.toPath());
            assertThatThrownBy(() -> index.initialize(null, Collections.singletonList(delta)))
                    .isInstanceOf(IOException.class);
            assertThat(new File(tempDir, "index").list()).hasSize(1);

            Files.move(hidden.toPath(), sst.toPath());
            index.initialize(null, Collections.singletonList(delta));
        }
        assertThat(lookup("a")).containsOnly(entry("file3", bitmapOf(0)));
    }

    private void deleteAllRows() throws IOException {
        rows.put("a", null);
        rows.put("b", null);
        rows.put("c", null);
        ingest("file2", Collections.singletonList("file1"));
    }

    /** The size of a checkpoint includes RocksDB's own files, which only many rows outweigh. */
    private void putRows(int count) {
        for (int i = 0; i < count; i++) {
            rows.put("key" + i, new FilePos(0, i));
        }
    }

    private void writeCheckpoint() throws IOException {
        store(
                index.createCheckpoint(new File(tempDir, UUID.randomUUID().toString())),
                lakeIndex.latestDelta());
    }

    private void store(PendingCheckpoint checkpoint, RegisteredIndexDelta delta)
            throws IOException {
        index.completeCheckpoint(
                checkpoint,
                lakeIndex.writeCheckpoint(
                        delta, checkpoint.localCheckpoint, index.getAndClearPreviousCheckpoint()));
    }

    private void ingest(String addedFile, List<String> removedFiles) throws IOException {
        try (LocalBucketDelta delta = next(addedFile, removedFiles)) {
            index.ingest(Collections.singletonList(delta));
        }
    }

    /** Returns a delta with {@link #rows}, whose positions are in {@code addedFile}. */
    private LocalBucketDelta next(String addedFile, List<String> removedFiles) throws IOException {
        LocalBucketDelta delta =
                lakeIndex.next(rows, Collections.singletonList(addedFile), removedFiles);
        rows.clear();
        return delta;
    }

    private Map<String, Roaring64NavigableMap> lookup(String... keys) throws IOException {
        return DeletionVectorsTestUtils.lookup(index, keys);
    }
}
