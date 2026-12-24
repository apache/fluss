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
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas.checkpointIds;
import static org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas.checkpointsDir;
import static org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas.deltaId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for the checkpoints of {@link FlussPositionIndexStore}. */
class FlussPositionIndexStoreCheckpointTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket B0 = new TableBucket(TABLE_ID, 0);

    @TempDir Path tempDir;

    private Path root;
    private FlussPositionIndexStore store;
    private TestingRegisteredIndexDeltas registeredDeltas;

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        store = new FlussPositionIndexStore(new FsPath(root.toUri()));
        registeredDeltas = new TestingRegisteredIndexDeltas(store);
    }

    @Test
    void testCheckpointRoundTrip() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 9L, 1);
        appendEmpty(3);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();

        store.writeCheckpoint(
                registeredDeltas.get(0), bucket, sst, Collections.singletonMap(1L, "a"));
        // an empty index
        store.writeCheckpoint(registeredDeltas.get(2), bucket, null, Collections.emptyMap());

        // writers never delete a checkpoint
        assertThat(checkpointIds(root, bucket))
                .containsExactlyInAnyOrder(
                        deltaId(registeredDeltas.get(0)), deltaId(registeredDeltas.get(2)));
        assertThat(store.getCheckpoint(bucket, registeredDeltas.get(1))).isNull();
        assertThat(store.getCheckpoint(new TableBucket(TABLE_ID, 9L, 0), registeredDeltas.get(0)))
                .isNull();

        IndexCheckpoint full = store.getCheckpoint(bucket, registeredDeltas.get(0));
        assertThat(full.getRegisteredDelta()).isEqualTo(registeredDeltas.get(0));
        assertThat(full.getSnapshotId()).isEqualTo(registeredDeltas.get(0).getSnapshotId());
        assertThat(full.toString())
                .startsWith("checkpoint@" + registeredDeltas.get(0).getSnapshotId() + " (");
        try (LocalBucketCheckpoint local = store.readCheckpoint(full, dl())) {
            assertThat(local.getDataFileNamesById()).containsOnly(entry(1L, "a"));
            assertThat(Files.readAllBytes(Paths.get(local.getLocalSstPaths().get(0))))
                    .containsExactly(1, 2, 3);
        }
        try (LocalBucketCheckpoint empty =
                store.readCheckpoint(store.getCheckpoint(bucket, registeredDeltas.get(2)), dl())) {
            assertThat(empty.getLocalSstPaths()).isEmpty();
            assertThat(empty.getDataFileNamesById()).isEmpty();
        }
    }

    /** A downloaded checkpoint owns a new directory under the given one, deleted on close. */
    @Test
    void testEachCheckpointDownloadHasADirectoryOfItsOwn() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1}).toFile();
        store.writeCheckpoint(registeredDeltas.get(0), B0, sst, Collections.singletonMap(1L, "a"));
        IndexCheckpoint checkpoint = store.getCheckpoint(B0, registeredDeltas.get(0));
        File localDir = dl();

        LocalBucketCheckpoint one = store.readCheckpoint(checkpoint, localDir);
        LocalBucketCheckpoint two = store.readCheckpoint(checkpoint, localDir);
        Path oneSst = Paths.get(one.getLocalSstPaths().get(0));
        Path twoSst = Paths.get(two.getLocalSstPaths().get(0));
        assertThat(oneSst.getParent()).isNotEqualTo(twoSst.getParent());
        assertThat(oneSst.getParent().getParent()).isEqualTo(localDir.toPath());
        assertThat(two.getDataFileNamesById()).containsOnly(entry(1L, "a"));

        one.close();
        assertThat(oneSst.getParent()).doesNotExist();
        assertThat(twoSst).exists();
        two.close();
        assertThat(list(localDir.toPath())).isEmpty();
    }

    @Test
    void testMissingCheckpointDataFailsTheRead() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1}).toFile();
        store.writeCheckpoint(registeredDeltas.get(0), B0, sst, Collections.singletonMap(1L, "a"));
        IndexCheckpoint checkpoint = store.getCheckpoint(B0, registeredDeltas.get(0));
        File localDir = dl();

        // an index with an SST is never read as an empty index, and the failed read leaves nothing
        Files.delete(checkpointSst(B0, registeredDeltas.get(0)));
        assertThatThrownBy(() -> store.readCheckpoint(checkpoint, localDir))
                .isInstanceOf(FileNotFoundException.class);
        assertThat(list(localDir.toPath())).isEmpty();
    }

    @Test
    void testCheckpointSstOfAnotherSizeFailsTheRead() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2}).toFile();
        store.writeCheckpoint(registeredDeltas.get(0), B0, sst, Collections.emptyMap());
        Files.write(checkpointSst(B0, registeredDeltas.get(0)), new byte[] {1});
        IndexCheckpoint checkpoint = store.getCheckpoint(B0, registeredDeltas.get(0));
        File localDir = dl();

        assertThatThrownBy(() -> store.readCheckpoint(checkpoint, localDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("has 1 bytes, but its rowpos-checkpoint.manifest lists 2");
        assertThat(list(localDir.toPath())).isEmpty();
    }

    /**
     * Two writers of one checkpoint, such as an old and a new leader of the bucket: the first
     * writer's checkpoint stays, and the second writes nothing.
     */
    @Test
    void testSecondWriterOfACheckpointWritesNothing() throws Exception {
        appendEmpty(1);
        File first = Files.write(tempDir.resolve("first.sst"), new byte[] {1}).toFile();
        File second = Files.write(tempDir.resolve("second.sst"), new byte[] {2, 2}).toFile();
        store.writeCheckpoint(
                registeredDeltas.get(0), B0, first, Collections.singletonMap(1L, "a"));
        store.writeCheckpoint(
                registeredDeltas.get(0), B0, second, Collections.singletonMap(2L, "b"));

        assertFirstCheckpoint(registeredDeltas.get(0));
        assertThat(list(checkpointDir(B0, registeredDeltas.get(0))))
                .filteredOn(f -> f.toString().endsWith(".sst"))
                .hasSize(1);
    }

    /**
     * A manifest cut short by a crash, or in a format version this release cannot read, is not
     * found, and no writer replaces it: a later registration gets a new checkpoint instead.
     */
    @Test
    void testIncompleteCheckpointIsSkippedAndNeverReplaced() throws Exception {
        appendEmpty(2);
        store.writeCheckpoint(registeredDeltas.get(0), B0, null, Collections.singletonMap(1L, "a"));
        store.writeCheckpoint(registeredDeltas.get(1), B0, null, Collections.singletonMap(2L, "b"));
        Path cutShort = manifestPath(B0, registeredDeltas.get(0));
        String text = read(cutShort);
        // truncated inside the record of a data file
        byte[] truncated = bytes(text.substring(0, text.indexOf("\"name\"")));
        Files.write(cutShort, truncated);
        Path newer = manifestPath(B0, registeredDeltas.get(1));
        byte[] newerFormat = bytes("{\"version\":2,\"layout\":\"future\"}");
        Files.write(newer, newerFormat);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1}).toFile();

        store.writeCheckpoint(registeredDeltas.get(0), B0, sst, Collections.singletonMap(3L, "c"));
        store.writeCheckpoint(registeredDeltas.get(1), B0, sst, Collections.singletonMap(3L, "c"));

        assertThat(store.getCheckpoint(B0, registeredDeltas.get(0))).isNull();
        assertThat(store.getCheckpoint(B0, registeredDeltas.get(1))).isNull();
        assertThat(Files.readAllBytes(cutShort)).isEqualTo(truncated);
        assertThat(Files.readAllBytes(newer)).isEqualTo(newerFormat);
        assertThat(list(checkpointDir(B0, registeredDeltas.get(0)))).containsExactly(cutShort);
        assertThat(list(checkpointDir(B0, registeredDeltas.get(1)))).containsExactly(newer);
    }

    /**
     * Two writers of a checkpoint both find no manifest, and the first publishes while the second
     * uploads its SST. The second then leaves the first one's checkpoint whole.
     */
    @Test
    void testLateWriterOfACheckpointLeavesTheFirstOneWhole() throws Exception {
        useTestFileSystem();
        appendEmpty(1);
        File firstSst = Files.write(tempDir.resolve("first.sst"), new byte[] {1}).toFile();
        File lateSst = Files.write(tempDir.resolve("late.sst"), new byte[] {2, 2}).toFile();
        // the late writer uploads its SST after it found no manifest
        TestFileSystem.beforeCreate(
                path -> {
                    if (path.getName().endsWith(".sst")) {
                        TestFileSystem.beforeCreate(null);
                        store.writeCheckpoint(
                                registeredDeltas.get(0),
                                B0,
                                firstSst,
                                Collections.singletonMap(1L, "a"));
                    }
                });
        try {
            store.writeCheckpoint(
                    registeredDeltas.get(0), B0, lateSst, Collections.singletonMap(2L, "b"));
        } finally {
            TestFileSystem.beforeCreate(null);
        }

        assertFirstCheckpoint(registeredDeltas.get(0));
    }

    /** Writing, finding and reading a checkpoint never lists the store. */
    @Test
    void testWritingFindingAndReadingACheckpointListNothing() throws Exception {
        useTestFileSystem();
        RegisteredIndexDelta registeredDelta = registeredDeltas.appendEmpty();
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();

        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            store.writeCheckpoint(
                    registeredDelta, B0, sst, Collections.singletonMap(0L, "a.parquet"));
            IndexCheckpoint checkpoint = store.getCheckpoint(B0, registeredDelta);
            try (LocalBucketCheckpoint local = store.readCheckpoint(checkpoint, dl())) {
                assertThat(local.getDataFileNamesById()).containsOnly(entry(0L, "a.parquet"));
                assertThat(Files.readAllBytes(Paths.get(local.getLocalSstPaths().get(0))))
                        .containsExactly(1, 2, 3);
            }
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    @Test
    void testDeleteCheckpointOnlyDeletesPublishedSsts() throws Exception {
        RegisteredIndexDelta delta = writeCheckpointManifest("000001.sst", "000002.sst");
        Path dir = checkpointDir(B0, delta);
        Path first = Files.write(dir.resolve("000001.sst"), new byte[] {1});
        Path second = Files.write(dir.resolve("000002.sst"), new byte[] {2});
        Path other = Files.write(dir.resolve("other.sst"), new byte[] {2});

        store.deleteCheckpoint(B0, delta);
        assertThat(manifestPath(B0, delta)).doesNotExist();
        assertThat(first).doesNotExist();
        assertThat(second).doesNotExist();
        store.deleteCheckpoint(B0, delta);
        assertThat(other).exists();
    }

    @ParameterizedTest
    @ValueSource(strings = {"../a.sst", "dir/a.sst", "dir\\a.sst", "file:a.sst", "other.txt"})
    void testCheckpointRejectsInvalidSstName(String name) throws Exception {
        RegisteredIndexDelta delta = writeCheckpointManifest(name);
        assertThat(store.getCheckpoint(B0, delta)).isNull();
    }

    @Test
    void testCheckpointLayout() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();
        store.writeCheckpoint(
                registeredDeltas.get(0), B0, sst, Collections.singletonMap(1L, "a.parquet"));

        Path sstPath = checkpointSst(B0, registeredDeltas.get(0));
        String sstName = sstPath.getFileName().toString();
        assertThat(sstName).matches("[0-9a-f]{16}\\.sst");
        assertThat(list(checkpointDir(B0, registeredDeltas.get(0))))
                .extracting(p -> p.getFileName().toString())
                .containsExactlyInAnyOrder(sstName, RowPosCheckpointManifest.FILE_NAME);
        // the checkpoints of a partition's buckets are under the partition
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 2);
        store.writeCheckpoint(registeredDeltas.get(0), partitioned, null, Collections.emptyMap());
        assertThat(
                        root.resolve("rowPos/checkpoints/7/2")
                                .resolve(String.valueOf(deltaId(registeredDeltas.get(0))))
                                .resolve(RowPosCheckpointManifest.FILE_NAME))
                .exists();
    }

    /** A checkpoint at a registration of another table's index is refused. */
    @Test
    void testCheckpointAtADeltaOfAnotherTableIsRefused() throws Exception {
        FlussPositionIndexStore other =
                new FlussPositionIndexStore(
                        new FsPath(Files.createDirectories(tempDir.resolve("other")).toUri()));
        RegisteredIndexDelta foreign = new TestingRegisteredIndexDeltas(other).appendEmpty();

        assertThatThrownBy(() -> store.writeCheckpoint(foreign, B0, null, Collections.emptyMap()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not a delta manifest of the position index");
        assertThatThrownBy(() -> store.getCheckpoint(B0, foreign))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    private void appendEmpty(int count) throws IOException {
        for (int i = 0; i < count; i++) {
            registeredDeltas.appendEmpty();
        }
    }

    /** Uses a store of the same table on the test file system, with no registered deltas. */
    private void useTestFileSystem() {
        store =
                new FlussPositionIndexStore(
                        new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath()));
        registeredDeltas = new TestingRegisteredIndexDeltas(store);
    }

    /** Asserts that the bucket's checkpoint is the first writer's: file 1 and a one-byte SST. */
    private void assertFirstCheckpoint(RegisteredIndexDelta registeredDelta) throws IOException {
        try (LocalBucketCheckpoint local =
                store.readCheckpoint(store.getCheckpoint(B0, registeredDelta), dl())) {
            assertThat(local.getDataFileNamesById()).containsOnly(entry(1L, "a"));
            assertThat(Files.readAllBytes(Paths.get(local.getLocalSstPaths().get(0))))
                    .containsExactly(1);
        }
    }

    private RegisteredIndexDelta writeCheckpointManifest(String... sstNames) throws IOException {
        RegisteredIndexDelta delta = registeredDeltas.appendEmpty();
        Files.createDirectories(checkpointDir(B0, delta));
        RowPosCheckpointManifest manifest =
                new RowPosCheckpointManifest(
                        Arrays.stream(sstNames)
                                .map(name -> new SstFileEntry(name, 1))
                                .collect(Collectors.toList()),
                        Collections.emptyMap());
        Files.write(manifestPath(B0, delta), manifest.toJsonBytes());
        return delta;
    }

    private Path checkpointDir(TableBucket bucket, RegisteredIndexDelta registeredDelta) {
        return checkpointsDir(root, bucket).resolve(String.valueOf(deltaId(registeredDelta)));
    }

    private Path manifestPath(TableBucket bucket, RegisteredIndexDelta registeredDelta) {
        return checkpointDir(bucket, registeredDelta).resolve(RowPosCheckpointManifest.FILE_NAME);
    }

    private Path checkpointSst(TableBucket bucket, RegisteredIndexDelta registeredDelta)
            throws IOException {
        Path dir = checkpointDir(bucket, registeredDelta);
        return list(dir).stream()
                .filter(p -> p.getFileName().toString().endsWith(".sst"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no SST in " + dir));
    }

    private File dl() throws IOException {
        return Files.createTempDirectory(tempDir, "dl").toFile();
    }

    private static List<Path> list(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return Collections.emptyList();
        }
        try (Stream<Path> children = Files.list(dir)) {
            return children.collect(Collectors.toList());
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String read(Path path) throws IOException {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }
}
