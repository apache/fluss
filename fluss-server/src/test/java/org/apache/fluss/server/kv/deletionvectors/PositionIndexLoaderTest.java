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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.deletionvectors.PositionIndexLoader.LoadedSnapshot;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.roaringbitmap.longlong.Roaring64Bitmap.bitmapOf;

/** Tests for {@link PositionIndexLoader}. */
class PositionIndexLoaderTest {

    private static final TableBucket BUCKET = new TableBucket(1, 0);
    private static final long EMPTY_LAKE = -1;

    private @TempDir File tempDir;
    private File localDir;
    private TestingLocalBucketDeltas bucketDeltas;
    private PositionIndexLoader loader;
    private PositionIndex index;
    private RegisteredIndexDelta latest;

    @BeforeEach
    void beforeEach() throws Exception {
        localDir = new File(tempDir, "local");
        bucketDeltas = new TestingLocalBucketDeltas(BUCKET, tempDir);
        loader = new PositionIndexLoader(BUCKET, bucketDeltas.store(), bucketDeltas::lakeTable);
        index = PositionIndex.open(new File(tempDir, "index"), null, null);
    }

    @AfterEach
    void afterEach() {
        index.close();
    }

    @Test
    void testLoadsTheDeltasAfterTheCurrentSnapshot() throws Exception {
        assertThat(loader.loadLatestSnapshot(EMPTY_LAKE, localDir)).isNull();

        register("file1", 10, "a", "b");
        load(EMPTY_LAKE, 10, 1);
        long currentSnapshotId = latest.getSnapshotId();
        register("file2", 20, "a");
        register("file3", 30, "c");
        // not needed, since the current snapshot is registered
        register("file4", 40, "a", "b", "c");
        writeCheckpoint();
        load(currentSnapshotId, 40, 3);
        assertThat(lookup("a", "b", "c")).containsOnly(entry("file4", bitmapOf(0, 1, 2)));

        assertThat(loader.loadLatestSnapshot(latest.getSnapshotId(), localDir)).isNull();
    }

    @Test
    void testNewLeaderStartsFromTheLatestCheckpoint() throws Exception {
        register("file1", 10, "a", "b");
        writeCheckpoint();
        register("file2", 20, "a", "b");
        writeCheckpoint();
        register("file3", 30, "a");
        register("file4", 40, "c");

        load(EMPTY_LAKE, 40, 2);
        assertThat(lookup("a", "b", "c"))
                .containsOnly(
                        entry("file2", bitmapOf(1)),
                        entry("file3", bitmapOf(0)),
                        entry("file4", bitmapOf(0)));
    }

    /** The coordinator drops old deltas once every bucket in the lake has a checkpoint. */
    @Test
    void testBucketThatCameToTheLakeAfterOldDeltasWereDropped() throws Exception {
        register("other", 0);
        register("file1", 10, "a", "b");
        register("file2", 20, "a");
        bucketDeltas.dropOldestSnapshot();

        load(EMPTY_LAKE, 20, 2);
        assertThat(lookup("a", "b"))
                .containsOnly(entry("file1", bitmapOf(1)), entry("file2", bitmapOf(0)));
    }

    /** Registers a snapshot with one data file, which has a row for each of {@code keys}. */
    private void register(String dataFile, long readableOffset, String... keys) throws IOException {
        TreeMap<String, FilePos> rows = new TreeMap<>();
        for (String key : keys) {
            rows.put(key, new FilePos(0, rows.size()));
        }
        latest =
                bucketDeltas.register(
                        rows,
                        Collections.singletonList(dataFile),
                        Collections.emptyList(),
                        readableOffset);
    }

    /** Writes a checkpoint at the latest snapshot, whose delta must have a row for every key. */
    private void writeCheckpoint() throws IOException {
        PositionIndexStore store = bucketDeltas.store();
        try (LocalBucketDelta delta = store.downloadBucket(latest, BUCKET, tempDir)) {
            store.writeCheckpoint(
                    latest, BUCKET, new File(delta.getLocalSsts().get(0)), delta.getAddedFiles());
        }
    }

    /** Loads the latest snapshot into the index. */
    private void load(long currentSnapshotId, long readableOffset, int deltas) throws Exception {
        LoadedSnapshot loaded = loader.loadLatestSnapshot(currentSnapshotId, localDir);
        assertThat(loaded.registeredDelta).isEqualTo(latest);
        assertThat(loaded.readableOffset).isEqualTo(readableOffset);
        assertThat(loaded.deltas).hasSize(deltas);
        index.ingest(loaded.checkpoint, loaded.deltas);
    }

    private Map<String, Roaring64Bitmap> lookup(String... keys) throws IOException {
        return DeletionVectorsTestUtils.lookup(index, keys);
    }
}
