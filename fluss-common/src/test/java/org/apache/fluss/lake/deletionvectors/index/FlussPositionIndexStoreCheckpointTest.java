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
import org.apache.fluss.lake.deletionvectors.index.RowPosCheckpointManifest.CheckpointFileEntry;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas.deltaDir;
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
        appendEmpty(2);

        IndexCheckpoint written =
                store.writeCheckpoint(
                        registeredDeltas.get(0), bucket, local("a", "1.sst", "CURRENT"), null);

        assertThat(store.getCheckpoint(bucket, registeredDeltas.get(1))).isNull();
        assertThat(store.getCheckpoint(new TableBucket(TABLE_ID, 9L, 0), registeredDeltas.get(0)))
                .isNull();

        IndexCheckpoint found = store.getCheckpoint(bucket, registeredDeltas.get(0));
        assertThat(found.getManifest()).isEqualTo(written.getManifest());
        assertThat(found.getRegisteredDelta()).isEqualTo(registeredDeltas.get(0));
        assertThat(found.getSnapshotId()).isEqualTo(registeredDeltas.get(0).getSnapshotId());
        assertThat(found.toString())
                .startsWith("checkpoint@" + registeredDeltas.get(0).getSnapshotId() + " (");
        assertCheckpoint(bucket, registeredDeltas.get(0), "a", "1.sst", "CURRENT");
    }

    /** RocksDB never changes an SST, but it does write to its other files. */
    @Test
    void testUploadsOnlyNewSsts() throws Exception {
        appendEmpty(3);
        IndexCheckpoint first =
                store.writeCheckpoint(
                        registeredDeltas.get(0), B0, local("a", "1.sst", "2.sst", "CURRENT"), null);
        IndexCheckpoint second =
                store.writeCheckpoint(
                        registeredDeltas.get(1),
                        B0,
                        local("b", "2.sst", "3.sst", "CURRENT"),
                        first);

        assertThat(list(sharedDir())).hasSize(3);
        assertThat(remoteName(second, "2.sst")).isEqualTo(remoteName(first, "2.sst"));
        assertCheckpoint(B0, registeredDeltas.get(0), "a", "1.sst", "2.sst", "CURRENT");
        assertCheckpoint(B0, registeredDeltas.get(1), "b", "2.sst", "3.sst", "CURRENT");

        // of another RocksDB instance, whose SSTs can have the same names
        store.writeCheckpoint(registeredDeltas.get(2), B0, local("c", "2.sst"), null);
        assertThat(list(sharedDir())).hasSize(4);
    }

    /** A downloaded checkpoint owns a new directory under the given one, deleted on close. */
    @Test
    void testEachCheckpointDownloadHasADirectoryOfItsOwn() throws Exception {
        appendEmpty(1);
        IndexCheckpoint checkpoint =
                store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        File localDir = dl();

        LocalBucketCheckpoint one = store.readCheckpoint(checkpoint, localDir);
        LocalBucketCheckpoint two = store.readCheckpoint(checkpoint, localDir);
        assertThat(one.getLocalDir()).isNotEqualTo(two.getLocalDir()).hasParent(localDir);

        one.close();
        assertThat(one.getLocalDir()).doesNotExist();
        assertThat(two.getLocalDir()).isNotEmptyDirectory();
        two.close();
        assertThat(localDir).isEmptyDirectory();
    }

    @Test
    void testMissingCheckpointDataFailsTheRead() throws Exception {
        appendEmpty(1);
        IndexCheckpoint checkpoint =
                store.writeCheckpoint(
                        registeredDeltas.get(0), B0, local("a", "1.sst", "2.sst"), null);
        File localDir = dl();

        // the failed read leaves nothing
        Files.delete(sharedDir().resolve(remoteName(checkpoint, "2.sst")));
        assertThatThrownBy(() -> store.readCheckpoint(checkpoint, localDir))
                .isInstanceOf(FileNotFoundException.class);
        assertThat(localDir).isEmptyDirectory();
    }

    @Test
    void testCheckpointFileSizeMismatch() throws Exception {
        appendEmpty(1);
        IndexCheckpoint checkpoint =
                store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        Files.write(sharedDir().resolve(remoteName(checkpoint, "1.sst")), new byte[] {1});
        File localDir = dl();

        assertThatThrownBy(() -> store.readCheckpoint(checkpoint, localDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("has 1 bytes, but the rowpos-checkpoint.manifest in ")
                .hasMessageContaining(" lists 5");
        assertThat(localDir).isEmptyDirectory();
    }

    /**
     * Two writers of one checkpoint, such as an old and a new leader of the bucket: the first
     * writer's checkpoint stays, and the second writes nothing.
     */
    @Test
    void testSecondWriterOfACheckpointWritesNothing() throws Exception {
        appendEmpty(1);
        store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        assertThat(store.writeCheckpoint(registeredDeltas.get(0), B0, local("b", "2.sst"), null))
                .isNull();

        assertCheckpoint(B0, registeredDeltas.get(0), "a", "1.sst");
        assertThat(list(sharedDir())).hasSize(1);
    }

    /**
     * A manifest cut short by a crash, or in a format version this release cannot read, is not
     * found, and no writer replaces it: a later registration gets a new checkpoint instead.
     */
    @Test
    void testIncompleteCheckpointIsSkippedAndNeverReplaced() throws Exception {
        appendEmpty(2);
        store.writeCheckpoint(registeredDeltas.get(0), B0, local("a"), null);
        store.writeCheckpoint(registeredDeltas.get(1), B0, local("b"), null);
        Path cutShort = manifestPath(B0, registeredDeltas.get(0));
        String text = read(cutShort);
        // truncated inside the record of a data file
        byte[] truncated = bytes(text.substring(0, text.indexOf("\"name\"")));
        Files.write(cutShort, truncated);
        Path newer = manifestPath(B0, registeredDeltas.get(1));
        byte[] newerFormat = bytes("{\"version\":2,\"layout\":\"future\"}");
        Files.write(newer, newerFormat);

        store.writeCheckpoint(registeredDeltas.get(0), B0, local("c", "1.sst"), null);
        store.writeCheckpoint(registeredDeltas.get(1), B0, local("c", "1.sst"), null);

        assertThat(store.getCheckpoint(B0, registeredDeltas.get(0))).isNull();
        assertThat(store.getCheckpoint(B0, registeredDeltas.get(1))).isNull();
        assertThat(Files.readAllBytes(cutShort)).isEqualTo(truncated);
        assertThat(Files.readAllBytes(newer)).isEqualTo(newerFormat);
        assertThat(list(sharedDir())).isEmpty();
    }

    /**
     * Two writers of a checkpoint both find no manifest, and the first publishes while the second
     * uploads its files. The second then leaves the first one's checkpoint whole.
     */
    @Test
    void testLateWriterOfACheckpointLeavesTheFirstOneWhole() throws Exception {
        useTestFileSystem();
        appendEmpty(1);
        LocalBucketCheckpoint first = local("a", "1.sst");
        LocalBucketCheckpoint late = local("b", "2.sst");
        // the late writer uploads its file after it found no manifest
        TestFileSystem.beforeCreate(
                path -> {
                    TestFileSystem.beforeCreate(null);
                    store.writeCheckpoint(registeredDeltas.get(0), B0, first, null);
                });
        try {
            assertThat(store.writeCheckpoint(registeredDeltas.get(0), B0, late, null)).isNull();
        } finally {
            TestFileSystem.beforeCreate(null);
        }

        assertCheckpoint(B0, registeredDeltas.get(0), "a", "1.sst");
    }

    /** Writing, finding and reading a checkpoint never lists the store. */
    @Test
    void testWritingFindingAndReadingACheckpointListNothing() throws Exception {
        useTestFileSystem();
        appendEmpty(1);

        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
            assertCheckpoint(B0, registeredDeltas.get(0), "a", "1.sst");
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    @Test
    void testDeleteDeltaDeletesItsCheckpoints() throws Exception {
        RegisteredIndexDelta dropped = registeredDeltas.appendEmpty();
        RegisteredIndexDelta kept = registeredDeltas.appendEmpty();
        TableBucket other = new TableBucket(TABLE_ID, 1);
        store.writeCheckpoint(dropped, B0, local("a"), null);
        store.writeCheckpoint(dropped, other, local("a"), null);
        store.writeCheckpoint(kept, B0, local("a"), null);

        store.deleteDelta(dropped.getManifest());

        assertThat(store.getCheckpoint(B0, dropped)).isNull();
        assertThat(store.getCheckpoint(other, dropped)).isNull();
        assertThat(deltaDir(dropped.getManifest())).doesNotExist();
        assertThat(store.getCheckpoint(B0, kept)).isNotNull();
    }

    @Test
    void testDeleteDroppedDeltas() throws Exception {
        appendEmpty(3);
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 2);
        IndexCheckpoint first =
                store.writeCheckpoint(
                        registeredDeltas.get(0), B0, local("a", "1.sst", "2.sst"), null);
        store.writeCheckpoint(registeredDeltas.get(1), partitioned, local("b", "1.sst"), null);
        IndexCheckpoint last =
                store.writeCheckpoint(
                        registeredDeltas.get(2), B0, local("c", "2.sst", "3.sst"), first);
        // isn't read by anyone, so it doesn't stop the cleanup
        Path unreadable = manifestPath(new TableBucket(TABLE_ID, 1), registeredDeltas.get(0));
        Files.createDirectories(unreadable.getParent());
        Files.write(unreadable, bytes("{"));

        store.deleteDroppedDeltas(
                Arrays.asList(
                        registeredDeltas.get(0).getManifest(),
                        registeredDeltas.get(1).getManifest()),
                Collections.singletonList(registeredDeltas.get(2).getManifest()));

        assertThat(list(sharedDir()))
                .extracting(file -> file.getFileName().toString())
                .containsExactlyInAnyOrder(remoteName(last, "2.sst"), remoteName(last, "3.sst"));
        assertCheckpoint(B0, registeredDeltas.get(2), "c", "2.sst", "3.sst");
        assertThat(list(root.resolve("rowPos/shared/7/2"))).isEmpty();
        assertThat(deltaDir(registeredDeltas.get(0).getManifest())).doesNotExist();
        assertThat(deltaDir(registeredDeltas.get(1).getManifest())).doesNotExist();
    }

    /** Another leader has written a later checkpoint, so a cleanup deletes the previous one. */
    @Test
    void testWriteCheckpointAfterPreviousIsDeleted() throws Exception {
        appendEmpty(3);
        String first = registeredDeltas.get(0).getManifest();
        String second = registeredDeltas.get(1).getManifest();
        IndexCheckpoint previous =
                store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        store.writeCheckpoint(registeredDeltas.get(1), B0, local("b", "2.sst"), null);
        store.deleteDroppedDeltas(
                Collections.singletonList(first), Collections.singletonList(second));

        LocalBucketCheckpoint next = local("c", "1.sst", "3.sst");
        assertThatThrownBy(() -> store.writeCheckpoint(registeredDeltas.get(2), B0, next, previous))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("has already been deleted");
        assertThat(store.getCheckpoint(B0, registeredDeltas.get(2))).isNull();
    }

    /** The checkpoint isn't there yet, but its files are. */
    @Test
    void testDeleteDroppedDeltasBeforeCheckpointIsPublished() throws Exception {
        useTestFileSystem();
        appendEmpty(2);
        List<String> first = Collections.singletonList(registeredDeltas.get(0).getManifest());
        List<String> second = Collections.singletonList(registeredDeltas.get(1).getManifest());
        IndexCheckpoint previous =
                store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        TestFileSystem.beforeCreate(
                path -> {
                    if (path.getName().equals(RowPosCheckpointManifest.FILE_NAME)) {
                        TestFileSystem.beforeCreate(null);
                        store.deleteDroppedDeltas(first, second);
                    }
                });
        try {
            store.writeCheckpoint(
                    registeredDeltas.get(1), B0, local("b", "1.sst", "CURRENT"), previous);
        } finally {
            TestFileSystem.beforeCreate(null);
        }
        assertCheckpoint(B0, registeredDeltas.get(1), "b", "1.sst", "CURRENT");
    }

    /** Writers and other cleanups check the delta to know that the SSTs are still there. */
    @Test
    void testDeleteDeltaBeforeSsts() throws Exception {
        useTestFileSystem();
        appendEmpty(1);
        String delta = registeredDeltas.get(0).getManifest();
        store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);

        TestFileSystem.recordWrites(true);
        try {
            store.deleteDroppedDeltas(Collections.singletonList(delta), Collections.emptyList());
            List<String> deletes = TestFileSystem.getRecordedWrites();
            assertThat(deletes.get(0)).contains(new FsPath(delta).getPath());
            assertThat(deletes.get(deletes.size() - 1)).contains(sharedDir().toString());
        } finally {
            TestFileSystem.recordWrites(false);
        }
    }

    /** A delayed cleanup can't read the checkpoints that a later one has deleted. */
    @Test
    void testDelayedDeleteOfDroppedDeltas() throws Exception {
        appendEmpty(3);
        IndexCheckpoint checkpoint = null;
        for (int i = 0; i < 3; i++) {
            checkpoint =
                    store.writeCheckpoint(
                            registeredDeltas.get(i), B0, local("a", "1.sst"), checkpoint);
        }
        List<String> first = Collections.singletonList(registeredDeltas.get(0).getManifest());
        List<String> second = Collections.singletonList(registeredDeltas.get(1).getManifest());
        List<String> third = Collections.singletonList(registeredDeltas.get(2).getManifest());
        store.deleteDroppedDeltas(second, third);

        assertThatThrownBy(() -> store.deleteDroppedDeltas(first, second))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("has already been deleted");

        assertCheckpoint(B0, registeredDeltas.get(2), "a", "1.sst");
    }

    /** Its SSTs are unknown, so the ones of the dropped delta stay. */
    @Test
    void testDeleteDroppedDeltasWithUnsupportedCheckpoint() throws Exception {
        appendEmpty(2);
        store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        Path unsupported = manifestPath(B0, registeredDeltas.get(1));
        Files.createDirectories(unsupported.getParent());
        Files.write(unsupported, bytes("{\"version\": 2}"));

        store.deleteDroppedDeltas(
                Collections.singletonList(registeredDeltas.get(0).getManifest()),
                Collections.singletonList(registeredDeltas.get(1).getManifest()));

        assertThat(list(sharedDir())).hasSize(1);
        assertThat(deltaDir(registeredDeltas.get(0).getManifest())).doesNotExist();
    }

    /** A file that cannot be deleted doesn't stop the other deletions. */
    @Test
    void testDeleteDroppedDeltasWithFailures() throws Exception {
        useTestFileSystem();
        appendEmpty(2);
        String first = registeredDeltas.get(0).getManifest();
        String second = registeredDeltas.get(1).getManifest();
        store.writeCheckpoint(registeredDeltas.get(0), B0, local("a", "1.sst"), null);
        store.writeCheckpoint(registeredDeltas.get(1), B0, local("b", "2.sst", "3.sst"), null);
        TestFileSystem.failNextDeleteUnder(new FsPath(TestFileSystem.SCHEME + "://" + sharedDir()));
        TestFileSystem.failNextDeleteUnder(new FsPath(first).getParent());

        assertThatThrownBy(
                        () ->
                                store.deleteDroppedDeltas(
                                        Arrays.asList(first, second), Collections.emptyList()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Injected delete failure");

        assertCheckpoint(B0, registeredDeltas.get(0), "a", "1.sst");
        assertThat(list(sharedDir())).hasSize(2);
        assertThat(deltaDir(second)).doesNotExist();
    }

    @ParameterizedTest
    @CsvSource({
        "../a.sst, a",
        "dir/a.sst, a",
        "dir\\a.sst, a",
        "file:a.sst, a",
        "a.sst, ../a",
        "a.sst, dir/a"
    })
    void testCheckpointRejectsInvalidFileName(String localName, String remoteName)
            throws Exception {
        RegisteredIndexDelta delta = registeredDeltas.appendEmpty();
        Files.createDirectories(checkpointDir(B0, delta));
        RowPosCheckpointManifest manifest =
                new RowPosCheckpointManifest(
                        Collections.singletonList(
                                new CheckpointFileEntry(localName, remoteName, 1)),
                        Collections.emptyMap());
        Files.write(manifestPath(B0, delta), manifest.toJsonBytes());
        assertThat(store.getCheckpoint(B0, delta)).isNull();
    }

    @Test
    void testCheckpointLayout() throws Exception {
        appendEmpty(1);
        IndexCheckpoint checkpoint =
                store.writeCheckpoint(
                        registeredDeltas.get(0), B0, local("a", "1.sst", "CURRENT"), null);

        assertThat(list(checkpointDir(B0, registeredDeltas.get(0))))
                .containsExactlyInAnyOrder(
                        manifestPath(B0, registeredDeltas.get(0)),
                        checkpointDir(B0, registeredDeltas.get(0))
                                .resolve(remoteName(checkpoint, "CURRENT")));
        assertThat(list(sharedDir()))
                .containsExactly(sharedDir().resolve(remoteName(checkpoint, "1.sst")));
        // the files of a partition's buckets are under the partition
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 2);
        store.writeCheckpoint(registeredDeltas.get(0), partitioned, local("a", "1.sst"), null);
        assertThat(list(root.resolve("rowPos/shared/7/2"))).hasSize(1);
        assertThat(
                        deltaDir(registeredDeltas.get(0).getManifest())
                                .resolve("checkpoints/7/2")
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

        assertThatThrownBy(() -> store.writeCheckpoint(foreign, B0, local("a"), null))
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

    /** Returns a local checkpoint with {@code files}, which contain their names. */
    private LocalBucketCheckpoint local(String dataFile, String... files) throws IOException {
        File dir = dl();
        for (String file : files) {
            Files.write(dir.toPath().resolve(file), bytes(file));
        }
        return new LocalBucketCheckpoint(dir, Collections.singletonMap(1L, dataFile));
    }

    /** Asserts that the bucket's checkpoint is the one of {@link #local}. */
    private void assertCheckpoint(
            TableBucket bucket, RegisteredIndexDelta delta, String dataFile, String... files)
            throws IOException {
        try (LocalBucketCheckpoint local =
                store.readCheckpoint(store.getCheckpoint(bucket, delta), dl())) {
            assertThat(local.getDataFileNamesById()).containsOnly(entry(1L, dataFile));
            assertThat(local.getLocalDir().list()).containsExactlyInAnyOrder(files);
            for (String file : files) {
                assertThat(new File(local.getLocalDir(), file)).hasContent(file);
            }
        }
    }

    private static String remoteName(IndexCheckpoint checkpoint, String localName) {
        return checkpoint.getManifest().getCheckpointFiles().stream()
                .filter(file -> file.getLocalName().equals(localName))
                .map(CheckpointFileEntry::getRemoteName)
                .findFirst()
                .get();
    }

    /** Returns the directory of the SSTs of {@link #B0}. */
    private Path sharedDir() {
        return root.resolve("rowPos/shared/0");
    }

    private Path checkpointDir(TableBucket bucket, RegisteredIndexDelta registeredDelta) {
        Path dir = deltaDir(registeredDelta.getManifest()).resolve("checkpoints");
        if (bucket.getPartitionId() != null) {
            dir = dir.resolve(String.valueOf(bucket.getPartitionId()));
        }
        return dir.resolve(String.valueOf(bucket.getBucket()));
    }

    private Path manifestPath(TableBucket bucket, RegisteredIndexDelta registeredDelta) {
        return checkpointDir(bucket, registeredDelta).resolve(RowPosCheckpointManifest.FILE_NAME);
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
