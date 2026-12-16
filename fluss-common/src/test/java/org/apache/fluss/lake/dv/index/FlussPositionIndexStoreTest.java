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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link FlussPositionIndexStore}. */
class FlussPositionIndexStoreTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket B0 = new TableBucket(TABLE_ID, 0);
    // above the int range, as staging ids usually are
    private static final long STAGING_ID = 5_000_000_000L;

    @TempDir Path tempDir;

    private Path root;
    private FlussPositionIndexStore store;
    // the registered changes, oldest first
    private final List<PositionIndexStore.ChainEntry> chain = new ArrayList<>();
    // change id -> the registration its completion returned
    private final Map<Long, LakeIndexRegistration> completed = new HashMap<>();

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        store = new FlussPositionIndexStore(new FsPath(root.toUri()));
    }

    // ------------------------------------------------------------------------------------------
    // writing and reading a change
    // ------------------------------------------------------------------------------------------

    @Test
    void testBuilderChangeRoundTripsSortedWithTombstones() throws Exception {
        byte[] high = new byte[] {(byte) 0x80, 1}; // sorts after "k*" unsigned, before signed
        byte[] k1 = bytes("k1");
        byte[] k2 = bytes("k2");
        byte[] k3 = bytes("k3");
        Map<String, Long> fileIds = new HashMap<>();
        fileIds.put("a.parquet", 1L);
        fileIds.put("b.parquet", 2L);
        TableBucket bucket = new TableBucket(TABLE_ID, 3L, 2);
        PositionIndexStore.ChainEntry registered =
                new TestingPositionIndexChangeBuilder(store)
                        .add(bucket, fileIds)
                        .put(bucket, high, "b.parquet", 7)
                        .put(bucket, k2, "b.parquet", 5)
                        .put(bucket, k1, "a.parquet", 0)
                        .delete(bucket, k3)
                        .commit(9, -1, 100);
        chain.add(registered);

        assertThat(root.resolve("rowPos/9/3/rowpos.manifest")).exists();
        PositionIndexStore.BucketData data = store.readChange(chainEntry(100), bucket, dl());
        assertThat(data.addedFiles).containsOnly(entry(1L, "a.parquet"), entry(2L, "b.parquet"));
        assertThat(data.removedFiles).isEmpty();
        assertThat(data.localSsts).hasSize(1);
        // unsigned key order; the k3 tombstone is not visible to reads
        assertThat(readSst(Paths.get(data.localSsts.get(0))))
                .containsExactly(
                        "k1=" + new FilePos(1, 0),
                        "k2=" + new FilePos(2, 5),
                        "80 01=" + new FilePos(2, 7));
    }

    @Test
    void testChangeWithRemovedFilesAndUntouchedBuckets() throws Exception {
        TableBucket b0 = new TableBucket(TABLE_ID, 5L, 0);
        TableBucket b1 = new TableBucket(TABLE_ID, 5L, 1);
        Map<TableBucket, PositionIndexStore.BucketChange> change = new HashMap<>();
        change.put(
                b0,
                new PositionIndexStore.BucketChange(
                        store.writeBucket(42, b0, entries("a", 4, 0)),
                        Collections.singletonMap(4L, "n.parquet"),
                        Arrays.asList("old1.parquet", "old2.parquet")));
        commit(42, change);
        register(-1, 100, 42);

        PositionIndexStore.BucketData d0 = store.readChange(chainEntry(100), b0, dl());
        assertThat(d0.localSsts).hasSize(1);
        assertThat(d0.addedFiles).containsOnly(entry(4L, "n.parquet"));
        assertThat(d0.removedFiles).containsExactly("old1.parquet", "old2.parquet");
        // untouched: another bucket of the partition, another partition, no partition
        assertThat(store.readChange(chainEntry(100), b1, dl()).localSsts).isEmpty();
        assertThat(store.readChange(chainEntry(100), new TableBucket(TABLE_ID, 6L, 0), dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
        assertThat(store.readChange(chainEntry(100), B0, dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
    }

    @Test
    void testEmptyChangeIsCommittedAndReadsEmpty() throws Exception {
        commit(7, Collections.emptyMap());
        register(-1, 100, 7);
        assertThat(store.readChange(chainEntry(100), B0, dl()))
                .isSameAs(PositionIndexStore.BucketData.EMPTY);
    }

    @Test
    void testWriteBucketRejectsKeysOutOfOrder() {
        TreeMap<byte[], FilePos> wrong = new TreeMap<>((a, b) -> -compare(a, b)); // descending
        wrong.put(bytes("a"), new FilePos(1, 0));
        wrong.put(bytes("b"), new FilePos(1, 1));
        assertThatThrownBy(() -> store.writeBucket(1, B0, wrong.entrySet().iterator()))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testCommitChangeRejectsAnAddedFileIdAboveItsMaxFileId() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(5, B0, entries("a", 2, 0));
        Map<TableBucket, PositionIndexStore.BucketChange> change =
                Collections.singletonMap(
                        B0,
                        new PositionIndexStore.BucketChange(
                                part,
                                Collections.singletonMap(2L, "b.parquet"),
                                Collections.emptyList()));

        assertThatThrownBy(() -> store.commitChange(5, LakeIndexRegistration.EMPTY_LAKE, 1, change))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("adds file id 2, above its max file id 1");
        assertThat(indexDir(5).resolve(RecoveryManifest.FILE_NAME)).doesNotExist();
    }

    @Test
    void testCommitOfACompleteChangeChangesNothing() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(5, B0, entries("a", 1, 0));
        LakeIndexRegistration registration =
                store.commitChange(
                        5, LakeIndexRegistration.EMPTY_LAKE, 1, addsFile(part, "a.parquet"));
        Path manifest = indexDir(5).resolve("rowpos.manifest");
        byte[] manifestBytes = Files.readAllBytes(manifest);

        // a retry of the same commit gets the same registration
        assertThat(
                        store.commitChange(
                                5,
                                LakeIndexRegistration.EMPTY_LAKE,
                                1,
                                addsFile(part, "a.parquet")))
                .isEqualTo(registration);
        // another commit is refused before it writes anything
        assertThatThrownBy(() -> store.commitChange(5, 7, 1, addsFile(part, "other.parquet")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("already complete");
        assertThat(Files.readAllBytes(manifest)).isEqualTo(manifestBytes);
    }

    @Test
    void testReadingAChangeRegisteredOnAnotherBaseFails() throws Exception {
        commit(5, change(B0, store.writeBucket(5, B0, entries("a", 1, 0))));
        PositionIndexStore.ChainEntry wrongBase =
                new PositionIndexStore.ChainEntry(7, 8, completed.get(5L).manifest());

        assertThatThrownBy(() -> store.readChange(wrongBase, B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("applies to snapshot -1, not to 7");
    }

    @Test
    void testMissingDataOfARegisteredChangeFailsTheRead() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(5, B0, entries("a", 1, 0));
        commit(5, change(B0, part));
        register(-1, 100, 5);

        // one SST is missing
        Files.delete(root.resolve("rowPos/5/0/" + part.files.get(0).getFileName()));
        assertThatThrownBy(() -> store.readChange(chainEntry(100), B0, dl()))
                .isInstanceOf(IOException.class);
        Files.delete(root.resolve("rowPos/5/rowpos.manifest"));
        assertThatThrownBy(() -> store.readChange(chainEntry(100), B0, dl()))
                .isInstanceOf(IOException.class);
        // the whole change is missing: it must not be read as an empty change
        FileUtils.deleteDirectory(indexDir(5).toFile());
        assertThatThrownBy(() -> store.readChange(chainEntry(100), B0, dl()))
                .hasMessageContaining("is gone");
    }

    /**
     * On an object store, a writer that races another writer to create the start marker waits for
     * the marker instead of failing.
     */
    @Test
    void testWritersOfAChangeMarkItStartedConcurrently() throws Exception {
        FsPath lakeDir = new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath());
        ManualClock clock = new ManualClock(1765800000000L);
        FlussPositionIndexStore objectStore = new FlussPositionIndexStore(lakeDir, null, clock);
        ExecutorService pool = Executors.newFixedThreadPool(16);
        TestFileSystem.simulateObjectStoreWrites(true);
        try {
            // another writer of change 10 is uploading the marker
            FsPath started = startedMarker(lakeDir, 10);
            FSDataOutputStream other =
                    started.getFileSystem().create(started, FileSystem.WriteMode.NO_OVERWRITE);
            other.write(started(1));
            Future<PositionIndexStore.BucketPart> write =
                    pool.submit(() -> objectStore.writeBucket(10, B0, entries("a", 1, 0)));
            waitUntil(
                    () -> TestFileSystem.getRacingCreatesRefused() > 0 || write.isDone(),
                    Duration.ofSeconds(30),
                    "the writer did not race the marker being uploaded");
            other.close();
            assertThat(write.get(30, TimeUnit.SECONDS).files).hasSize(1);
            assertThat(TestFileSystem.getRacingCreatesRefused()).isPositive();
            assertThat(IndexFiles.readBytes(started)).isEqualTo(started(1));

            // many writers of one change at once
            int writers = 16;
            CyclicBarrier barrier = new CyclicBarrier(writers);
            List<Future<PositionIndexStore.BucketPart>> writes = new ArrayList<>();
            for (int b = 0; b < writers; b++) {
                TableBucket bucket = new TableBucket(TABLE_ID, b);
                writes.add(
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return objectStore.writeBucket(11, bucket, entries("k", 1, 0));
                                }));
            }
            for (Future<PositionIndexStore.BucketPart> w : writes) {
                assertThat(w.get(30, TimeUnit.SECONDS).files).hasSize(1);
            }
        } finally {
            TestFileSystem.simulateObjectStoreWrites(false);
            pool.shutdownNow();
        }
        assertThat(IndexFiles.readBytes(startedMarker(lakeDir, 11)))
                .isEqualTo(started(1765800000000L));
    }

    private static byte[] started(long startTime) {
        return JsonSerdeUtils.writeValueAsBytes(startTime, ChangeStartedJsonSerde.INSTANCE);
    }

    private static FsPath startedMarker(FsPath lakeDir, long changeId) {
        return new FsPath(
                new FsPath(new FsPath(lakeDir, "rowPos"), String.valueOf(changeId)),
                IndexLayout.CHANGE_STARTED);
    }

    /**
     * A writer that fails to create the start marker because another writer created it first goes
     * on, and the marker keeps the other writer's start time.
     */
    @Test
    void testWriterLosingTheStartMarkerRaceSucceeds() throws Exception {
        store = testFsStore();
        Path started = indexDir(12).resolve(IndexLayout.CHANGE_STARTED);
        // another writer creates the marker after this writer found it missing
        TestFileSystem.beforeNextCreate(
                () -> {
                    Files.createDirectories(started.getParent());
                    Files.write(started, started(1));
                });
        try {
            assertThat(store.writeBucket(12, B0, entries("a", 1, 0)).files).hasSize(1);
        } finally {
            TestFileSystem.beforeNextCreate(null);
        }
        // the marker keeps the start time of the other writer
        assertThat(Files.readAllBytes(started)).isEqualTo(started(1));
    }

    /** A manifest of another table's index is refused instead of being read as this table's. */
    @Test
    void testRecoveryManifestOfAnotherTableIsRefused() throws Exception {
        commitEmpty(1);
        FlussPositionIndexStore other =
                new FlussPositionIndexStore(
                        new FsPath(Files.createDirectories(tempDir.resolve("other")).toUri()));
        String manifest = completed.get(1L).manifest();
        assertThat(store.readRecoveryManifest(manifest).baseSnapshotId()).isEqualTo(-1);
        assertThatThrownBy(() -> other.readRecoveryManifest(manifest))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not a recovery manifest of the position index");
        assertThatThrownBy(
                        () ->
                                other.readChange(
                                        new PositionIndexStore.ChainEntry(-1, 100, manifest),
                                        B0,
                                        dl()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testRecoveryManifestOfAnIncompleteChangeIsNotFound() throws Exception {
        store.writeBucket(3, B0, entries("a", 1, 0));
        String manifest =
                new FsPath(new FsPath(root.toUri()), "rowPos/3/" + RecoveryManifest.FILE_NAME)
                        .toString();

        assertThatThrownBy(() -> store.readRecoveryManifest(manifest))
                .isInstanceOf(FileNotFoundException.class);
    }

    /** A change writes its start marker first and its recovery manifest last. */
    @Test
    void testChangeWritesStartMarkerFirstAndRecoveryManifestLast() throws Exception {
        store = testFsStore();
        TableBucket b1 = new TableBucket(TABLE_ID, 1);
        TestFileSystem.recordWrites(true);
        try {
            new TestingPositionIndexChangeBuilder(store)
                    .add(B0, Collections.singletonMap("a.parquet", 0L))
                    .put(B0, bytes("k1"), "a.parquet", 0)
                    .add(b1, Collections.singletonMap("b.parquet", 1L))
                    .put(b1, bytes("k2"), "b.parquet", 0)
                    .commit(9, LakeIndexRegistration.EMPTY_LAKE, 100);

            List<String> writes =
                    TestFileSystem.getRecordedWrites().stream()
                            .filter(op -> op.contains("/rowPos/9/"))
                            .collect(Collectors.toList());
            assertThat(writes).hasSizeGreaterThan(3);
            assertThat(writes.get(0))
                    .startsWith("create NO_OVERWRITE ")
                    .endsWith("/rowPos/9/_STARTED");
            assertThat(writes.get(writes.size() - 1)).endsWith("/rowPos/9/recovery.manifest");
        } finally {
            TestFileSystem.recordWrites(false);
        }
    }

    /** Staging, publishing, completing and reading a change never list a directory. */
    @Test
    void testWritingAndReadingAChangeListsNothing() throws Exception {
        store = testFsStore();
        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            PositionIndexStore.BucketPart staged;
            try (PositionIndexStore.StagedPartWriter writer =
                    store.stageBucket(STAGING_ID, B0, "w_", null)) {
                writer.put(bytes("k1"), new FilePos(0, 0));
                staged = writer.finish();
            }
            PositionIndexStore.BucketPart part =
                    store.publishStaged(
                            STAGING_ID, 10, B0, staged, Collections.singletonMap(0L, 0L));
            LakeIndexRegistration registration =
                    store.commitChange(
                            10,
                            LakeIndexRegistration.EMPTY_LAKE,
                            0,
                            Collections.singletonMap(
                                    B0,
                                    new PositionIndexStore.BucketChange(
                                            part,
                                            Collections.singletonMap(0L, "a.parquet"),
                                            Collections.emptyList())));
            assertThat(store.readRecoveryManifest(registration.manifest()).maxFileId()).isZero();
            chain.add(new PositionIndexStore.ChainEntry(-1, 100, registration.manifest()));

            assertThat(store.readChange(chain.get(0), B0, dl()).localSsts).hasSize(1);
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
        // Deleting a change deletes its directory recursively, which lists it on an object store.
        store.deleteChange(STAGING_ID);
        assertThat(indexDir(STAGING_ID)).doesNotExist();
    }

    /** Deleting a change deletes its recovery manifest first, so it is never read half deleted. */
    @Test
    void testDeleteChangeDeletesItsRecoveryManifestFirstAndStartMarkerLast() throws Exception {
        store = testFsStore();
        commit(5, change(B0, store.writeBucket(5, B0, entries("a", 1, 0))));
        TestFileSystem.recordWrites(true);
        try {
            store.deleteChange(5);

            List<String> deletes = TestFileSystem.getRecordedWrites();
            assertThat(deletes)
                    .containsExactlyInAnyOrder(
                            "delete " + indexDir(5).resolve(RecoveryManifest.FILE_NAME) + " true",
                            "delete " + indexDir(5).resolve("rowpos.manifest") + " true",
                            "delete -r " + indexDir(5).resolve("0") + " true",
                            "delete " + indexDir(5).resolve(IndexLayout.CHANGE_STARTED) + " true",
                            "delete " + indexDir(5) + " true");
            // the recovery manifest first, so readers fail; the start marker last, so the
            // orphan cleanup can still date a partly deleted change
            assertThat(deletes.get(0)).contains(RecoveryManifest.FILE_NAME);
            assertThat(deletes.subList(deletes.size() - 2, deletes.size()))
                    .containsExactly(
                            "delete " + indexDir(5).resolve(IndexLayout.CHANGE_STARTED) + " true",
                            "delete " + indexDir(5) + " true");
        } finally {
            TestFileSystem.recordWrites(false);
        }
        assertThat(indexDir(5)).doesNotExist();
        // deleting a change that does not exist does nothing
        store.deleteChange(5);
    }

    /**
     * A change leaves out the buckets it does not touch, and the partitions where it touches no
     * bucket.
     */
    @Test
    void testChangeLeavesOutUntouchedBuckets() throws Exception {
        TableBucket touched = new TableBucket(TABLE_ID, 5L, 0);
        TableBucket untouchedOfPartition = new TableBucket(TABLE_ID, 5L, 1);
        TableBucket untouchedPartition = new TableBucket(TABLE_ID, 9L, 0);
        LakeIndexRegistration registration =
                new TestingPositionIndexChangeBuilder(store)
                        .add(touched, Collections.singletonMap("a.parquet", 1L))
                        .put(touched, bytes("k"), "a.parquet", 0)
                        .add(untouchedOfPartition, Collections.emptyMap())
                        .add(untouchedPartition, Collections.emptyMap())
                        .commit(11, 100);

        RecoveryManifest recovery = store.readRecoveryManifest(registration.manifest());
        assertThat(recovery.buckets()).containsOnly(entry(5L, Collections.singleton(0)));
        assertThat(recovery.baseSnapshotId()).isEqualTo(100);
        assertThat(recovery.maxFileId()).isEqualTo(1);
        assertThat(indexDir(11).resolve("9")).doesNotExist();
        RowPosSstIndex manifest =
                RowPosSstIndex.fromJsonBytes(
                        Files.readAllBytes(indexDir(11).resolve("5").resolve("rowpos.manifest")));
        assertThat(manifest.getBucketIds()).containsExactly(0);
    }

    // ------------------------------------------------------------------------------------------
    // staged parts
    // ------------------------------------------------------------------------------------------

    @Test
    void testStagedPartIsPublishedWithItsDeletesAndKeys() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 3L, 2);
        byte[] high = new byte[] {(byte) 0x80, 1};
        PositionIndexStore.BucketPart staged;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(STAGING_ID, bucket, "w1_", tempDir.toFile())) {
            writer.put(bytes("k1"), new FilePos(0, 0));
            writer.delete(bytes("k2"));
            writer.put(bytes("k3"), new FilePos(1, 4));
            writer.put(high, new FilePos(0, 1));
            // keys must ascend
            assertThatThrownBy(() -> writer.put(bytes("k0"), new FilePos(0, 2)))
                    .isInstanceOf(IOException.class);
            staged = writer.finish();
        }
        assertThat(staged.files).hasSize(1);
        assertThat(staged.files.get(0).getFileName()).isEqualTo("w1_sst_0.sst");
        assertThat(root.resolve("rowPos/" + STAGING_ID + "/3/2/w1_sst_0.sst")).exists();
        // nothing local is left behind
        try (Stream<Path> local = Files.list(tempDir)) {
            assertThat(local.map(p -> p.getFileName().toString()))
                    .noneMatch(n -> n.startsWith("fluss-pkidx-stage-"));
        }

        Map<Long, Long> newIds = new HashMap<>();
        newIds.put(0L, 7L);
        newIds.put(1L, 8L);
        PositionIndexStore.BucketPart part =
                store.publishStaged(STAGING_ID, 42, bucket, staged, newIds);
        Map<Long, String> added = new HashMap<>();
        added.put(7L, "a.parquet");
        added.put(8L, "b.parquet");
        commit(
                42,
                Collections.singletonMap(
                        bucket,
                        new PositionIndexStore.BucketChange(part, added, Collections.emptyList())));
        register(-1, 100, 42);
        PositionIndexStore.BucketData data = store.readChange(chainEntry(100), bucket, dl());
        assertThat(data.addedFiles).containsOnly(entry(7L, "a.parquet"), entry(8L, "b.parquet"));
        assertThat(data.localSsts).hasSize(1);
        Path sst = Paths.get(data.localSsts.get(0));
        assertThat(readSst(sst))
                .containsExactly(
                        "k1=" + new FilePos(7, 0),
                        "k3=" + new FilePos(8, 4),
                        "80 01=" + new FilePos(7, 1));
        // the delete is published as a tombstone
        assertThat(deletions(sst)).isEqualTo(1);

        // the staged part stays until its staging change is deleted
        assertThat(store.publishStaged(STAGING_ID, 43, bucket, staged, newIds).files)
                .isEqualTo(part.files);
        store.deleteChange(STAGING_ID);
        assertThat(root.resolve("rowPos/" + STAGING_ID)).doesNotExist();
        assertThatThrownBy(() -> store.publishStaged(STAGING_ID, 44, bucket, staged, newIds))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testPublishingAStagedPartNeedsAnIdForEveryFile() throws Exception {
        PositionIndexStore.BucketPart staged;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(STAGING_ID, B0, "", null)) {
            writer.put(bytes("k1"), new FilePos(3, 0));
            staged = writer.finish();
        }
        assertThatThrownBy(
                        () ->
                                store.publishStaged(
                                        STAGING_ID,
                                        9,
                                        B0,
                                        staged,
                                        Collections.singletonMap(0L, 5L)))
                .hasMessageContaining("no new id for file id 3");
    }

    @Test
    void testUnfinishedStagedPartWriterStoresNothing() throws Exception {
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(STAGING_ID, B0, "", null)) {
            writer.delete(bytes("k1"));
            assertThat(writer.finish().files).hasSize(1);
        }
        // an unfinished writer stores nothing more
        PositionIndexStore.StagedPartWriter unfinished =
                store.stageBucket(STAGING_ID, B0, "x_", null);
        unfinished.put(bytes("k1"), new FilePos(0, 0));
        unfinished.close();
        assertThat(root.resolve("rowPos/" + STAGING_ID + "/0/x_sst_0.sst")).doesNotExist();
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    /**
     * Completes a change on top of the last registered snapshot, with the largest file id it adds
     * or the registered one.
     */
    private LakeIndexRegistration commit(
            long changeId, Map<TableBucket, PositionIndexStore.BucketChange> change)
            throws IOException {
        long base = chain.isEmpty() ? -1 : chain.get(chain.size() - 1).snapshotId;
        long maxFileId = registeredMaxFileId();
        for (PositionIndexStore.BucketChange c : change.values()) {
            for (long id : c.addedFiles.keySet()) {
                maxFileId = Math.max(maxFileId, id);
            }
        }
        LakeIndexRegistration registration = store.commitChange(changeId, base, maxFileId, change);
        completed.put(changeId, registration);
        return registration;
    }

    private void commitEmpty(long changeId) throws IOException {
        commit(changeId, Collections.emptyMap());
    }

    /** Registers snapshot {@code snapshotId} with change {@code changeId}. */
    private PositionIndexStore.ChainEntry register(long parent, long snapshotId, long changeId) {
        PositionIndexStore.ChainEntry e =
                new PositionIndexStore.ChainEntry(
                        parent, snapshotId, completed.get(changeId).manifest());
        chain.add(e);
        return e;
    }

    private long registeredMaxFileId() {
        long max = LakeIndexRegistration.NO_FILE_ID;
        for (LakeIndexRegistration r : completed.values()) {
            max = Math.max(max, r.maxFileId());
        }
        return max;
    }

    private PositionIndexStore.ChainEntry chainEntry(long snapshotId) {
        for (PositionIndexStore.ChainEntry e : chain) {
            if (e.snapshotId == snapshotId) {
                return e;
            }
        }
        throw new AssertionError("snapshot " + snapshotId + " not in the chain");
    }

    private static long deletions(Path sst) throws Exception {
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options)) {
            reader.open(sst.toString());
            return reader.getTableProperties().getNumDeletions();
        }
    }

    /** A change of B0 that adds data file {@code file} as file id 1. */
    private static Map<TableBucket, PositionIndexStore.BucketChange> addsFile(
            PositionIndexStore.BucketPart part, String file) {
        return Collections.singletonMap(
                B0,
                new PositionIndexStore.BucketChange(
                        part, Collections.singletonMap(1L, file), Collections.emptyList()));
    }

    private static Map<TableBucket, PositionIndexStore.BucketChange> change(
            TableBucket bucket, PositionIndexStore.BucketPart part) {
        return Collections.singletonMap(
                bucket,
                new PositionIndexStore.BucketChange(
                        part, Collections.emptyMap(), Collections.emptyList()));
    }

    private static Iterator<Map.Entry<byte[], FilePos>> entries(String key, int fileId, long pos) {
        TreeMap<byte[], FilePos> m = new TreeMap<>(FlussPositionIndexStoreTest::compare);
        m.put(bytes(key), new FilePos(fileId, pos));
        return m.entrySet().iterator();
    }

    private static int compare(byte[] a, byte[] b) {
        return TestingPositionIndexChangeBuilder.compareUnsigned(a, b);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private File dl() throws IOException {
        return Files.createTempDirectory(tempDir, "dl").toFile();
    }

    /** A store of the same table on the test file system. */
    private FlussPositionIndexStore testFsStore() {
        return new FlussPositionIndexStore(
                new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath()));
    }

    private Path indexDir(long indexId) {
        return root.resolve("rowPos").resolve(String.valueOf(indexId));
    }

    private static List<String> readSst(Path sst) throws Exception {
        RocksDB.loadLibrary();
        List<String> out = new ArrayList<>();
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions readOptions = new ReadOptions()) {
            reader.open(sst.toString());
            try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    out.add(keyString(it.key()) + "=" + FilePos.decode(it.value()));
                }
            }
        }
        return out;
    }

    private static String keyString(byte[] key) {
        if (key.length > 0 && (key[0] & 0x80) != 0) {
            StringBuilder sb = new StringBuilder();
            for (byte b : key) {
                if (sb.length() > 0) {
                    sb.append(' ');
                }
                sb.append(String.format("%02x", b & 0xff));
            }
            return sb.toString();
        }
        return new String(key, StandardCharsets.UTF_8);
    }
}
