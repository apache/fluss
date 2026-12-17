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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.lake.deletionvectors.index.TestingPositionIndexChain.checkpointIds;
import static org.apache.fluss.lake.deletionvectors.index.TestingPositionIndexChain.checkpointsDir;
import static org.apache.fluss.lake.deletionvectors.index.TestingPositionIndexChain.deltaId;
import static org.apache.fluss.lake.deletionvectors.index.TestingPositionIndexChain.stage;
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
    private TestingPositionIndexChain chain;

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        store = new FlussPositionIndexStore(new FsPath(root.toUri()));
        chain = new TestingPositionIndexChain(store);
    }

    @Test
    void testCheckpointRoundTrip() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 9L, 1);
        appendEmpty(3);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();

        store.writeCheckpoint(chain.get(0), bucket, sst, Collections.singletonMap(1L, "a"));
        store.writeCheckpoint(chain.get(1), bucket, null, Collections.emptyMap()); // empty index
        store.writeCheckpoint(chain.get(2), bucket, sst, Collections.singletonMap(2L, "b"));

        // writers never delete a checkpoint
        assertThat(checkpointIds(root, bucket))
                .containsExactlyInAnyOrder(
                        deltaId(chain.get(0)), deltaId(chain.get(1)), deltaId(chain.get(2)));
        assertThat(store.latestCheckpoint(bucket, chain.entries(), 2).getSnapshotId())
                .isEqualTo(chain.get(2).getSnapshotId());
        assertThat(store.latestCheckpoint(bucket, chain.entries(), 1).getChainIndex()).isEqualTo(1);
        assertThat(store.latestCheckpoint(bucket, chain.entries(), 0).getEntry())
                .isEqualTo(chain.get(0));
        assertThat(store.latestCheckpoint(new TableBucket(TABLE_ID, 9L, 0), chain.entries(), 2))
                .isNull();

        IndexCheckpoint latest = store.latestCheckpoint(bucket, chain.entries(), 2);
        assertThat(latest)
                .hasToString("checkpoint@" + chain.get(2).getSnapshotId() + " (chain index 2)");
        try (LocalBucketCheckpoint full = store.readCheckpoint(latest, bucket, dl())) {
            assertThat(full.getFiles()).containsOnly(entry(2L, "b"));
            assertThat(Files.readAllBytes(Paths.get(full.getLocalSsts().get(0))))
                    .containsExactly(1, 2, 3);
        }
        try (LocalBucketCheckpoint empty =
                store.readCheckpoint(
                        store.latestCheckpoint(bucket, chain.entries(), 1), bucket, dl())) {
            assertThat(empty.getLocalSsts()).isEmpty();
            assertThat(empty.getFiles()).isEmpty();
        }
    }

    /** A downloaded checkpoint owns a new directory under the given one, deleted on close. */
    @Test
    void testEachCheckpointDownloadHasADirectoryOfItsOwn() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1}).toFile();
        store.writeCheckpoint(chain.get(0), B0, sst, Collections.singletonMap(1L, "a"));
        IndexCheckpoint checkpoint = store.latestCheckpoint(B0, chain.entries(), 0);
        File localDir = dl();

        LocalBucketCheckpoint one = store.readCheckpoint(checkpoint, B0, localDir);
        LocalBucketCheckpoint two = store.readCheckpoint(checkpoint, B0, localDir);
        Path oneSst = Paths.get(one.getLocalSsts().get(0));
        Path twoSst = Paths.get(two.getLocalSsts().get(0));
        assertThat(oneSst.getParent()).isNotEqualTo(twoSst.getParent());
        assertThat(oneSst.getParent().getParent()).isEqualTo(localDir.toPath());
        assertThat(two.getFiles()).containsOnly(entry(1L, "a"));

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
        store.writeCheckpoint(chain.get(0), B0, sst, Collections.singletonMap(1L, "a"));
        IndexCheckpoint checkpoint = store.latestCheckpoint(B0, chain.entries(), 0);
        File localDir = dl();

        // an index with an SST is never read as an empty index, and the failed read leaves nothing
        Files.delete(checkpointSst(B0, chain.get(0)));
        assertThatThrownBy(() -> store.readCheckpoint(checkpoint, B0, localDir))
                .isInstanceOf(FileNotFoundException.class);
        assertThat(list(localDir.toPath())).isEmpty();
    }

    @Test
    void testCheckpointSstOfAnotherSizeFailsTheRead() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2}).toFile();
        store.writeCheckpoint(chain.get(0), B0, sst, Collections.emptyMap());
        Files.write(checkpointSst(B0, chain.get(0)), new byte[] {1});
        File localDir = dl();

        assertThatThrownBy(
                        () ->
                                store.readCheckpoint(
                                        store.latestCheckpoint(B0, chain.entries(), 0),
                                        B0,
                                        localDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("has 1 bytes, but its _DONE lists 2");
        assertThat(list(localDir.toPath())).isEmpty();
    }

    /**
     * A leader finds its newest checkpoint at or before the target by reading the {@code _DONE} of
     * each registration from the target back, without listing the store.
     */
    @Test
    void testLatestCheckpointReadsTheRegistrationsBackWithoutListing() throws Exception {
        useTestFileSystem();
        appendEmpty(5);
        store.writeCheckpoint(chain.get(1), B0, null, Collections.singletonMap(1L, "a"));
        store.writeCheckpoint(chain.get(3), B0, null, Collections.singletonMap(2L, "b"));

        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            assertThat(store.latestCheckpoint(B0, chain.entries(), 4).getChainIndex()).isEqualTo(3);
            assertThat(store.latestCheckpoint(B0, chain.entries(), 2).getSnapshotId())
                    .isEqualTo(chain.get(1).getSnapshotId());
            assertThat(store.latestCheckpoint(B0, chain.entries(), 0)).isNull();
            assertThat(store.latestCheckpoint(new TableBucket(TABLE_ID, 1), chain.entries(), 4))
                    .isNull();
            try (LocalBucketCheckpoint checkpoint =
                    store.readCheckpoint(
                            store.latestCheckpoint(B0, chain.entries(), 4), B0, dl())) {
                assertThat(checkpoint.getFiles()).containsOnly(entry(2L, "b"));
            }
            assertThat(TestFileSystem.getRecordedWrites()).isEmpty();
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    /**
     * Two writers of one checkpoint, such as an old and a new leader of the bucket: the first
     * writer's complete checkpoint stays, and the second writes nothing.
     */
    @Test
    void testTwoWritersOfOneCheckpointLeaveAWholeOne() throws Exception {
        appendEmpty(1);
        File first = Files.write(tempDir.resolve("first.sst"), new byte[] {1}).toFile();
        File second = Files.write(tempDir.resolve("second.sst"), new byte[] {2, 2}).toFile();
        store.writeCheckpoint(chain.get(0), B0, first, Collections.singletonMap(1L, "a"));
        store.writeCheckpoint(chain.get(0), B0, second, Collections.singletonMap(2L, "b"));

        try (LocalBucketCheckpoint checkpoint =
                store.readCheckpoint(store.latestCheckpoint(B0, chain.entries(), 0), B0, dl())) {
            assertThat(checkpoint.getFiles()).containsOnly(entry(1L, "a"));
            assertThat(Files.readAllBytes(Paths.get(checkpoint.getLocalSsts().get(0))))
                    .containsExactly(1);
        }
        assertThat(list(checkpointDir(B0, chain.get(0))))
                .filteredOn(f -> f.toString().endsWith(".sst"))
                .hasSize(1);
    }

    /**
     * A {@code _DONE} truncated by a crash, or in a format version this release cannot read, is
     * ignored and the next older checkpoint is used.
     */
    @Test
    void testCheckpointCutShortOrOfANewerVersionIsSkipped() throws Exception {
        appendEmpty(3);
        store.writeCheckpoint(chain.get(0), B0, null, Collections.singletonMap(1L, "a"));
        store.writeCheckpoint(chain.get(1), B0, null, Collections.singletonMap(2L, "b"));
        store.writeCheckpoint(chain.get(2), B0, null, Collections.singletonMap(3L, "c"));
        Path done1 = done(B0, chain.get(1));
        String text = read(done1);
        // truncated inside the record of a data file
        Files.write(done1, bytes(text.substring(0, text.indexOf("\"name\""))));
        Path done2 = done(B0, chain.get(2));
        Files.write(done2, bytes(read(done2).replace("\"version\":1", "\"version\":2")));

        IndexCheckpoint checkpoint = store.latestCheckpoint(B0, chain.entries(), 2);
        assertThat(checkpoint.getSnapshotId()).isEqualTo(chain.get(0).getSnapshotId());
        try (LocalBucketCheckpoint local = store.readCheckpoint(checkpoint, B0, dl())) {
            assertThat(local.getFiles()).containsOnly(entry(1L, "a"));
        }
    }

    /**
     * A writer leaves a {@code _DONE} in a format this release cannot read alone: a newer Fluss
     * wrote it, and the first complete {@code _DONE} wins.
     */
    @Test
    void testCheckpointOfANewerVersionIsNotOverwritten() throws Exception {
        appendEmpty(1);
        Path dir = Files.createDirectories(checkpointDir(B0, chain.get(0)));
        byte[] newer = bytes("{\"version\":2,\"layout\":\"future\"}");
        Files.write(dir.resolve(RowPosCheckpointManifest.FILE_NAME), newer);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1}).toFile();

        store.writeCheckpoint(chain.get(0), B0, sst, Collections.singletonMap(1L, "a"));

        assertThat(Files.readAllBytes(dir.resolve(RowPosCheckpointManifest.FILE_NAME)))
                .isEqualTo(newer);
        assertThat(list(dir)).containsExactly(dir.resolve(RowPosCheckpointManifest.FILE_NAME));
    }

    /** The next writer of a checkpoint replaces a {@code _DONE} truncated by a crash. */
    @Test
    void testCheckpointCutShortIsReplaced() throws Exception {
        appendEmpty(1);
        store.writeCheckpoint(chain.get(0), B0, null, Collections.singletonMap(1L, "a"));
        Path done = done(B0, chain.get(0));
        Files.write(done, bytes(read(done).substring(0, 10)));
        assertThat(store.latestCheckpoint(B0, chain.entries(), 0)).isNull();

        store.writeCheckpoint(chain.get(0), B0, null, Collections.singletonMap(2L, "b"));
        try (LocalBucketCheckpoint local =
                store.readCheckpoint(store.latestCheckpoint(B0, chain.entries(), 0), B0, dl())) {
            assertThat(local.getFiles()).containsOnly(entry(2L, "b"));
        }
    }

    /** The next writer of a checkpoint replaces a complete {@code _DONE} whose SST is gone. */
    @Test
    void testCheckpointWithoutItsSstIsReplaced() throws Exception {
        appendEmpty(1);
        File first = Files.write(tempDir.resolve("first.sst"), new byte[] {1}).toFile();
        File second = Files.write(tempDir.resolve("second.sst"), new byte[] {2, 2}).toFile();
        store.writeCheckpoint(chain.get(0), B0, first, Collections.singletonMap(1L, "a"));
        Files.delete(checkpointSst(B0, chain.get(0)));

        store.writeCheckpoint(chain.get(0), B0, second, Collections.singletonMap(2L, "b"));
        try (LocalBucketCheckpoint local =
                store.readCheckpoint(store.latestCheckpoint(B0, chain.entries(), 0), B0, dl())) {
            assertThat(local.getFiles()).containsOnly(entry(2L, "b"));
            assertThat(Files.readAllBytes(Paths.get(local.getLocalSsts().get(0))))
                    .containsExactly(2, 2);
        }
    }

    /**
     * If a second writer crashes while publishing, on a file system without atomic writes, the
     * first writer's complete checkpoint stays readable: a complete {@code _DONE} is never
     * rewritten.
     */
    @Test
    void testSecondWriterOfACheckpointCrashingLeavesTheFirstOne() throws Exception {
        useTestFileSystem();
        appendEmpty(1);
        store.writeCheckpoint(chain.get(0), B0, null, Collections.singletonMap(1L, "a"));

        TestFileSystem.crashWrites(RowPosCheckpointManifest.FILE_NAME, 4);
        try {
            store.writeCheckpoint(chain.get(0), B0, null, Collections.singletonMap(2L, "b"));
        } finally {
            TestFileSystem.crashWrites(null, 0);
        }

        try (LocalBucketCheckpoint local =
                store.readCheckpoint(store.latestCheckpoint(B0, chain.entries(), 0), B0, dl())) {
            assertThat(local.getFiles()).containsOnly(entry(1L, "a"));
        }
    }

    /**
     * Two writers of a checkpoint both find no {@code _DONE}: the one that publishes second never
     * corrupts the first one's complete {@code _DONE}, even if its write would crash on a file
     * system without atomic writes.
     */
    @Test
    void testConcurrentWritersOfACheckpointLeaveTheFirstWholeOne() throws Exception {
        useTestFileSystem();
        appendEmpty(1);
        File firstSst = Files.write(tempDir.resolve("first.sst"), new byte[] {1}).toFile();
        File secondSst = Files.write(tempDir.resolve("second.sst"), new byte[] {2, 2}).toFile();
        CyclicBarrier bothFoundNone = new CyclicBarrier(2);
        CountDownLatch firstPublished = new CountDownLatch(1);
        AtomicReference<Thread> second = new AtomicReference<>();
        // a writer uploads its SST after checking for a _DONE
        TestFileSystem.beforeCreate(
                path -> {
                    if (path.getName().endsWith(".sst")) {
                        try {
                            bothFoundNone.await(1, TimeUnit.MINUTES);
                            if (Thread.currentThread() == second.get()) {
                                assertThat(firstPublished.await(1, TimeUnit.MINUTES)).isTrue();
                            }
                        } catch (Exception e) {
                            throw new IOException(e);
                        }
                    }
                });
        ExecutorService writers = Executors.newFixedThreadPool(2);
        try {
            CompletableFuture<Void> first =
                    FutureUtils.runAsync(
                            () ->
                                    store.writeCheckpoint(
                                            chain.get(0),
                                            B0,
                                            firstSst,
                                            Collections.singletonMap(1L, "a")),
                            writers);
            CompletableFuture<Void> late =
                    FutureUtils.runAsync(
                            () -> {
                                second.set(Thread.currentThread());
                                store.writeCheckpoint(
                                        chain.get(0),
                                        B0,
                                        secondSst,
                                        Collections.singletonMap(2L, "b"));
                            },
                            writers);
            first.get(1, TimeUnit.MINUTES);
            TestFileSystem.crashWrites(RowPosCheckpointManifest.FILE_NAME, 4);
            firstPublished.countDown();
            try {
                late.get(1, TimeUnit.MINUTES);
            } catch (ExecutionException e) {
                assertThat(e.getCause()).hasMessageContaining("Injected crash");
            }
        } finally {
            TestFileSystem.crashWrites(null, 0);
            TestFileSystem.beforeCreate(null);
            writers.shutdownNow();
        }

        try (LocalBucketCheckpoint local =
                store.readCheckpoint(store.latestCheckpoint(B0, chain.entries(), 0), B0, dl())) {
            assertThat(local.getFiles()).containsOnly(entry(1L, "a"));
            assertThat(Files.readAllBytes(Paths.get(local.getLocalSsts().get(0))))
                    .containsExactly(1);
        }
    }

    @Test
    void testCheckpointFormat() throws Exception {
        appendEmpty(1);
        File sst = Files.write(tempDir.resolve("full.sst"), new byte[] {1, 2, 3}).toFile();
        store.writeCheckpoint(chain.get(0), B0, sst, Collections.singletonMap(1L, "a.parquet"));

        Path sstPath = checkpointSst(B0, chain.get(0));
        String sstName = sstPath.getFileName().toString();
        assertThat(sstName).matches("[0-9a-f]{16}\\.sst");
        assertThat(list(checkpointDir(B0, chain.get(0))))
                .extracting(p -> p.getFileName().toString())
                .containsExactlyInAnyOrder(sstName, RowPosCheckpointManifest.FILE_NAME);
        assertThat(read(done(B0, chain.get(0))))
                .isEqualTo(
                        "{\"version\":1,\"sst_value_version\":1,\"sst_files\":[{\"name\":\""
                                + sstName
                                + "\",\"size\":3}],\"files\":[{\"file_id\":1,"
                                + "\"name\":\"a.parquet\"}]}");
        // the checkpoints of a partition's buckets are under the partition
        TableBucket partitioned = new TableBucket(TABLE_ID, 7L, 2);
        store.writeCheckpoint(chain.get(0), partitioned, null, Collections.emptyMap());
        assertThat(
                        root.resolve("rowPos/checkpoints/7/2")
                                .resolve(String.valueOf(deltaId(chain.get(0))))
                                .resolve(RowPosCheckpointManifest.FILE_NAME))
                .exists();
    }

    /** A checkpoint at a registration of another table's index is refused. */
    @Test
    void testCheckpointAtADeltaOfAnotherTableIsRefused() throws Exception {
        FlussPositionIndexStore other =
                new FlussPositionIndexStore(
                        new FsPath(Files.createDirectories(tempDir.resolve("other")).toUri()));
        ChainEntry foreign = new TestingPositionIndexChain(other).appendEmpty();

        assertThatThrownBy(() -> store.writeCheckpoint(foreign, B0, null, Collections.emptyMap()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not a delta manifest of the position index");
        assertThatThrownBy(() -> store.latestCheckpoint(B0, Collections.singletonList(foreign), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A round stages, publishes and finishes its delta, a leader catches up and checkpoints, and a
     * new leader rebuilds from the checkpoint, all without listing the store.
     */
    @Test
    void testRoundsAndRebuildsListNothing() throws Exception {
        useTestFileSystem();
        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            StagedBucketDelta staged =
                    stage(store, B0, LakeIndexRegistration.EMPTY_LAKE, "k1", "a.parquet", 0);
            ChainEntry entry = chain.append(chain.writeDelta(staged));
            store.deleteStaged(staged);

            try (LocalBucketDelta part = store.downloadBucket(entry, B0, dl())) {
                assertThat(part.getLocalSsts()).hasSize(1);
            }
            store.writeCheckpoint(entry, B0, null, Collections.singletonMap(0L, "a.parquet"));
            try (LocalBucketCheckpoint checkpoint =
                    store.readCheckpoint(
                            store.latestCheckpoint(B0, chain.entries(), 0), B0, dl())) {
                assertThat(checkpoint.getFiles()).containsOnly(entry(0L, "a.parquet"));
            }
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    private void appendEmpty(int count) throws IOException {
        for (int i = 0; i < count; i++) {
            chain.appendEmpty();
        }
    }

    /** Uses a store of the same table on the test file system, with an empty chain. */
    private void useTestFileSystem() {
        store =
                new FlussPositionIndexStore(
                        new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath()));
        chain = new TestingPositionIndexChain(store);
    }

    private Path checkpointDir(TableBucket bucket, ChainEntry entry) {
        return checkpointsDir(root, bucket).resolve(String.valueOf(deltaId(entry)));
    }

    private Path done(TableBucket bucket, ChainEntry entry) {
        return checkpointDir(bucket, entry).resolve(RowPosCheckpointManifest.FILE_NAME);
    }

    private Path checkpointSst(TableBucket bucket, ChainEntry entry) throws IOException {
        Path dir = checkpointDir(bucket, entry);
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
