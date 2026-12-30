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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.deletionvectors.PositionIndexLoader.LoadedSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PositionIndexLoader}. */
class PositionIndexLoaderTest {

    private static final TableBucket BUCKET = new TableBucket(1, 0);
    private static final long EMPTY_LAKE = -1;

    private @TempDir File tempDir;
    private File localDir;
    private TestingLakePositionIndex lakeIndex;
    private PositionIndexLoader loader;

    @BeforeEach
    void beforeEach() {
        localDir = new File(tempDir, "local");
        lakeIndex = new TestingLakePositionIndex(BUCKET, tempDir);
        loader = new PositionIndexLoader(BUCKET, lakeIndex.store(), lakeIndex::lakeTable);
    }

    @Test
    void testLoadDeltasAfterCurrentSnapshot() throws Exception {
        assertThat(loader.loadLatestSnapshot(EMPTY_LAKE, localDir)).isNull();

        RegisteredIndexDelta current = register("file1", 10);
        register("file2", 20);
        register("file3", 30);
        RegisteredIndexDelta latest = register("file4", 40);
        // not needed, since the current snapshot is registered
        writeCheckpoint(latest, "file4");

        LoadedSnapshot loaded = loader.loadLatestSnapshot(current.getSnapshotId(), localDir);
        assertThat(loaded.metadata.registeredDelta).isEqualTo(latest);
        assertThat(loaded.lakeSnapshotEndOffset).isEqualTo(40);
        assertThat(loaded.initial).isFalse();
        assertThat(loaded.checkpoint).isNull();
        assertThat(loaded.deltas)
                .flatExtracting(delta -> delta.getAddedFiles().values())
                .containsExactly("file2", "file3", "file4");

        assertThat(loader.loadLatestSnapshot(latest.getSnapshotId(), localDir)).isNull();
    }

    @Test
    void testNewLeaderStartsFromLatestCheckpoint() throws Exception {
        writeCheckpoint(register("file1", 10), "file1");
        writeCheckpoint(register("file2", 20), "file2");
        register("file3", 30);
        RegisteredIndexDelta latest = register("file4", 40);

        LoadedSnapshot loaded = loader.loadLatestSnapshot(EMPTY_LAKE, localDir);
        assertThat(loaded.metadata.registeredDelta).isEqualTo(latest);
        assertThat(loaded.lakeSnapshotEndOffset).isEqualTo(40);
        assertThat(loaded.initial).isTrue();
        assertThat(loaded.checkpoint).isNotNull();
        assertThat(loaded.checkpoint.getDataFileNamesById().values()).containsExactly("file2");
        assertThat(loaded.deltas)
                .flatExtracting(delta -> delta.getAddedFiles().values())
                .containsExactly("file3", "file4");
    }

    /** The coordinator drops old deltas once every bucket in the lake has a checkpoint. */
    @Test
    void testLoadAllDeltasWithoutCheckpoint() throws Exception {
        // the bucket is not in the lake yet
        for (int i = 0; i < 2; i++) {
            lakeIndex.register(
                    new TreeMap<>(), Collections.emptyList(), Collections.emptyList(), 0);
        }
        register("file1", 10);
        register("file2", 20);
        lakeIndex.dropOldestSnapshot();

        LoadedSnapshot loaded = loader.loadLatestSnapshot(EMPTY_LAKE, localDir);
        assertThat(loaded.lakeSnapshotEndOffset).isEqualTo(20);
        assertThat(loaded.initial).isTrue();
        assertThat(loaded.checkpoint).isNull();
        assertThat(loaded.deltas)
                .flatExtracting(delta -> delta.getAddedFiles().values())
                .containsExactly("file1", "file2");
    }

    /** The checkpoint can be lost, or in a format of a later release. */
    @Test
    void testDroppedDeltasWithoutCheckpoint() throws Exception {
        register("file1", 10);
        register("file2", 20);
        lakeIndex.dropOldestSnapshot();

        assertThatThrownBy(() -> loader.loadLatestSnapshot(EMPTY_LAKE, localDir))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has no readable checkpoint");
    }

    /** Registers a snapshot with one data file, which has one row. */
    private RegisteredIndexDelta register(String dataFile, long readableOffset) throws IOException {
        TreeMap<String, FilePos> rows = new TreeMap<>();
        rows.put("a", new FilePos(0, 0));
        return lakeIndex.register(
                rows, Collections.singletonList(dataFile), Collections.emptyList(), readableOffset);
    }

    private void writeCheckpoint(RegisteredIndexDelta delta, String dataFile) throws IOException {
        lakeIndex.writeEmptyCheckpoint(delta, Collections.singletonMap(0L, dataFile));
    }
}
