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
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link FlussPositionIndexStore}. */
class FlussPositionIndexStoreTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket B0 = new TableBucket(TABLE_ID, 0);
    private static final TableBucket B1 = new TableBucket(TABLE_ID, 1);
    private static final long BASE = 100L;
    // the index of snapshot BASE, which uses no file ids yet
    private static final IndexBase BASE_WITHOUT_FILES =
            new IndexBase(BASE, LakeIndexRegistration.NO_FILE_ID);

    @TempDir Path tempDir;

    private Path root;
    private Path localTmp;
    private FlussPositionIndexStore store;

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        localTmp = tempDir.resolve("tmp");
        store = new FlussPositionIndexStore(new FsPath(root.toUri()), localTmp.toFile());
    }

    // ------------------------------------------------------------------------------------------
    // writing and reading a delta
    // ------------------------------------------------------------------------------------------

    @Test
    void testStagedPartIsPublishedWithNewFileIds() throws Exception {
        TableBucket bucket = new TableBucket(TABLE_ID, 3L, 2);
        byte[] high = new byte[] {(byte) 0x80, 1}; // sorts after "k*" unsigned, before signed
        StagedBucketDelta staged;
        try (StagedBucketWriter writer = store.stageBucket(bucket, BASE)) {
            writer.put(bytes("k1"), new FilePos(0, 0));
            writer.delete(bytes("k2"));
            writer.put(bytes("k3"), new FilePos(1, 4));
            writer.put(high, new FilePos(0, 1));
            writer.addFile(1, "b.parquet");
            writer.addFile(0, "a.parquet");
            staged = writer.finish();
        }
        assertThat(staged.getBucket()).isEqualTo(bucket);
        assertThat(staged.getBaseSnapshotId()).isEqualTo(BASE);
        assertThat(staged.getFiles()).containsOnly(entry(0L, "a.parquet"), entry(1L, "b.parquet"));
        assertThat(staged.getRemovedFiles()).isEmpty();
        assertThat(staged.getSsts())
                .extracting(SstFileEntry::getFileName)
                .containsExactly("sst_0.sst");
        assertThat(stageDir(staged).resolve("sst_0.sst")).exists();

        // the index of the base uses file ids up to 9
        LakeIndexRegistration registration = writeDelta(BASE, 9, staged);
        assertThat(registration.getBaseSnapshotId()).isEqualTo(BASE);
        assertThat(registration.getMaxFileId()).isEqualTo(11);
        Path deltaDir = deltaDir(registration);
        assertThat(deltaDir.getParent()).isEqualTo(root.resolve("rowPos/deltas"));
        assertThat(deltaDir.resolve("3/rowpos.manifest")).exists();
        assertThat(deltaDir.resolve("3/2/sst_0.sst")).exists();

        try (LocalBucketDelta data = store.downloadBucket(register(registration), bucket, dl())) {
            assertThat(data.getAddedFiles())
                    .containsOnly(entry(10L, "a.parquet"), entry(11L, "b.parquet"));
            assertThat(data.getRemovedFiles()).isEmpty();
            assertThat(data.getLocalSsts()).hasSize(1);
            Path sst = Paths.get(data.getLocalSsts().get(0));
            // unsigned key order; the k2 tombstone is not visible to reads
            assertThat(readSst(sst))
                    .containsExactly(
                            "k1=" + new FilePos(10, 0),
                            "k3=" + new FilePos(11, 4),
                            "80 01=" + new FilePos(10, 1));
            assertThat(deletions(sst)).isEqualTo(1);
        }
        // nothing local is left behind
        try (Stream<Path> local = Files.list(localTmp)) {
            assertThat(local).isEmpty();
        }
    }

    @Test
    void testDeltaWithRemovedFilesAndUntouchedBuckets() throws Exception {
        TableBucket b0 = new TableBucket(TABLE_ID, 5L, 0);
        TableBucket onlyRemoves = new TableBucket(TABLE_ID, 5L, 1);
        TableBucket untouched = new TableBucket(TABLE_ID, 5L, 2);
        TableBucket untouchedPartition = new TableBucket(TABLE_ID, 9L, 0);
        ChainEntry registered =
                new TestingPositionIndexDeltaBuilder(store)
                        .add(b0, Collections.singletonMap("n.parquet", 0L))
                        .put(b0, bytes("a"), "n.parquet", 0)
                        .removeFile(b0, "old1.parquet")
                        .removeFile(b0, "old2.parquet")
                        .add(onlyRemoves, Collections.emptyMap())
                        .removeFile(onlyRemoves, "old3.parquet")
                        .add(untouched, Collections.emptyMap())
                        .add(untouchedPartition, Collections.emptyMap())
                        .write(BASE, 3, BASE + 1);

        try (LocalBucketDelta d0 = store.downloadBucket(registered, b0, dl())) {
            assertThat(d0.getLocalSsts()).hasSize(1);
            assertThat(d0.getAddedFiles()).containsOnly(entry(4L, "n.parquet"));
            assertThat(d0.getRemovedFiles()).containsExactly("old1.parquet", "old2.parquet");
        }
        try (LocalBucketDelta d1 = store.downloadBucket(registered, onlyRemoves, dl())) {
            assertThat(d1.getLocalSsts()).isEmpty();
            assertThat(d1.getAddedFiles()).isEmpty();
            assertThat(d1.getRemovedFiles()).containsExactly("old3.parquet");
        }
        // untouched: another bucket of the partition, another partition, no partition
        assertThat(store.downloadBucket(registered, untouched, dl()))
                .isSameAs(LocalBucketDelta.EMPTY);
        assertThat(store.downloadBucket(registered, untouchedPartition, dl()))
                .isSameAs(LocalBucketDelta.EMPTY);
        assertThat(store.downloadBucket(registered, B0, dl())).isSameAs(LocalBucketDelta.EMPTY);
        // untouched buckets and partitions are left out of the manifests
        RowPosDeltaManifest manifest = store.readDeltaManifest(registered.getManifest());
        assertThat(manifest.getBuckets()).containsOnly(entry(5L, set(0, 1)));
        assertThat(manifest.getMaxFileId()).isEqualTo(4);
        Path deltaDir = localPath(registered.getManifest()).getParent();
        assertThat(deltaDir.resolve("9")).doesNotExist();
        assertThat(
                        RowPosPartitionManifest.fromJsonBytes(
                                        Files.readAllBytes(deltaDir.resolve("5/rowpos.manifest")))
                                .getBuckets())
                .containsOnlyKeys(0, 1);
    }

    @Test
    void testEmptyDeltaKeepsTheMaxFileIdAndReadsEmpty() throws Exception {
        ChainEntry registered = register(writeDelta(BASE, 9));

        assertThat(store.readDeltaManifest(registered.getManifest()).getMaxFileId()).isEqualTo(9);
        assertThat(store.downloadBucket(registered, B0, dl())).isSameAs(LocalBucketDelta.EMPTY);
    }

    @Test
    void testStagedWriterRejectsKeysOutOfOrderAndAFileIdAddedTwice() throws Exception {
        try (StagedBucketWriter writer = store.stageBucket(B0, BASE)) {
            writer.put(bytes("b"), new FilePos(0, 0));
            assertThatThrownBy(() -> writer.put(bytes("a"), new FilePos(0, 1)))
                    .isInstanceOf(IOException.class);
            writer.addFile(0, "a.parquet");
            assertThatThrownBy(() -> writer.addFile(0, "b.parquet"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("File id 0 of");
        }
    }

    @Test
    void testDataFilesAreNumberedAboveTheMaxFileIdAcrossBuckets() throws Exception {
        LakeIndexRegistration registration =
                writeDelta(
                        BASE,
                        41,
                        stage(B0, BASE, "a", "a.parquet", 0),
                        stage(B1, BASE, "a", "b.parquet", 0));

        assertThat(registration.getMaxFileId()).isEqualTo(43);
        ChainEntry registered = register(registration);
        assertThat(addedFiles(registered, B0, B1))
                .containsOnly(entry(42L, "a.parquet"), entry(43L, "b.parquet"));
    }

    @Test
    void testBucketsAreAddedConcurrently() throws Exception {
        List<StagedBucketDelta> parts = new ArrayList<>();
        TableBucket[] buckets = new TableBucket[16];
        for (int b = 0; b < buckets.length; b++) {
            buckets[b] = new TableBucket(TABLE_ID, b);
            try (StagedBucketWriter writer = store.stageBucket(buckets[b], BASE)) {
                writer.put(bytes("a"), new FilePos(0, 0));
                writer.put(bytes("b"), new FilePos(1, 0));
                writer.addFile(0, "a" + b + ".parquet");
                writer.addFile(1, "b" + b + ".parquet");
                parts.add(writer.finish());
            }
        }
        ExecutorService pool = Executors.newFixedThreadPool(8);
        LakeIndexRegistration registration;
        try (IndexDeltaWriter delta = store.newDelta(BASE_WITHOUT_FILES)) {
            List<Future<?>> adds = new ArrayList<>();
            for (StagedBucketDelta part : parts) {
                adds.add(
                        pool.submit(
                                () -> {
                                    delta.addStagedBucket(part);
                                    return null;
                                }));
            }
            for (Future<?> add : adds) {
                add.get();
            }
            registration = delta.finish();
        } finally {
            pool.shutdownNow();
        }

        // every data file has an id of its own
        assertThat(registration.getMaxFileId()).isEqualTo(31);
        assertThat(addedFiles(register(registration), buckets).keySet())
                .containsExactlyInAnyOrderElementsOf(
                        Stream.iterate(0L, i -> i + 1).limit(32).collect(Collectors.toList()));
    }

    @Test
    void testDeltaRefusesAPartStagedOnAnotherBase() throws Exception {
        StagedBucketDelta staged = stage(B0, BASE, "a", "a.parquet", 0);

        try (IndexDeltaWriter delta =
                store.newDelta(new IndexBase(BASE + 1, LakeIndexRegistration.NO_FILE_ID))) {
            assertThatThrownBy(() -> delta.addStagedBucket(staged))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "is staged on snapshot 100, but the delta applies to snapshot 101");
        }
    }

    @Test
    void testDeltaRefusesABucketTwiceAndChangesAfterFinish() throws Exception {
        StagedBucketDelta staged = stage(B0, BASE, "a", "a.parquet", 0);

        try (IndexDeltaWriter delta = store.newDelta(BASE_WITHOUT_FILES)) {
            delta.addStagedBucket(staged);
            assertThatThrownBy(() -> delta.addStagedBucket(staged))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("already has");
            delta.finish();
            StagedBucketDelta other = stage(B1, BASE, "a", "b.parquet", 0);
            assertThatThrownBy(() -> delta.addStagedBucket(other))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("is finished");
            assertThatThrownBy(delta::finish).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testDeltaWithAFailedBucketCannotFinish() throws Exception {
        StagedBucketDelta staged;
        try (StagedBucketWriter writer = store.stageBucket(B0, BASE)) {
            // file id 3 is never added
            writer.put(bytes("k1"), new FilePos(3, 0));
            staged = writer.finish();
        }

        try (IndexDeltaWriter delta = store.newDelta(BASE_WITHOUT_FILES)) {
            assertThatThrownBy(() -> delta.addStagedBucket(staged))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("file id 3 has no data file");
            assertThatThrownBy(delta::finish)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("failed to be added");
        }
    }

    @Test
    void testClosingAnUnfinishedDeltaDeletesItsFiles() throws Exception {
        StagedBucketDelta staged = stage(B0, BASE, "a", "a.parquet", 0);

        IndexDeltaWriter delta = store.newDelta(BASE_WITHOUT_FILES);
        delta.addStagedBucket(staged);
        assertThat(list(root.resolve("rowPos/deltas"))).hasSize(1);
        delta.close();

        assertThat(list(root.resolve("rowPos/deltas"))).isEmpty();
        // the staged part stays
        assertThat(stageDir(staged).resolve("sst_0.sst")).exists();
    }

    @Test
    void testEachDeltaHasADirectoryOfItsOwnAndTheStagedPartStays() throws Exception {
        StagedBucketDelta staged = stage(B0, BASE, "a", "a.parquet", 0);

        LakeIndexRegistration first = writeDelta(BASE, LakeIndexRegistration.NO_FILE_ID, staged);
        // a retry publishes the staged part again, to another directory
        LakeIndexRegistration retry = writeDelta(BASE, LakeIndexRegistration.NO_FILE_ID, staged);
        assertThat(retry.getManifest()).isNotEqualTo(first.getManifest());

        store.deleteStaged(staged);
        assertThat(stageDir(staged)).doesNotExist();
        // the published deltas do not need the staged part
        assertThat(addedFiles(register(first), B0)).containsOnly(entry(0L, "a.parquet"));
        assertThat(addedFiles(register(retry), B0)).containsOnly(entry(0L, "a.parquet"));
        try (IndexDeltaWriter delta = store.newDelta(BASE_WITHOUT_FILES)) {
            assertThatThrownBy(() -> delta.addStagedBucket(staged))
                    .isInstanceOf(FileNotFoundException.class);
        }
    }

    @Test
    void testEachDownloadHasADirectoryOfItsOwn() throws Exception {
        // both deltas name their SST sst_0.sst
        ChainEntry first = register(writeDelta(BASE, 0, stage(B0, BASE, "a", "a.parquet", 0)));
        ChainEntry second =
                new ChainEntry(
                        BASE + 1,
                        BASE + 2,
                        writeDelta(BASE + 1, 1, stage(B0, BASE + 1, "a", "b.parquet", 0))
                                .getManifest());
        File localDir = dl();

        LocalBucketDelta one = store.downloadBucket(first, B0, localDir);
        LocalBucketDelta two = store.downloadBucket(second, B0, localDir);
        Path oneSst = Paths.get(one.getLocalSsts().get(0));
        Path twoSst = Paths.get(two.getLocalSsts().get(0));
        assertThat(oneSst.getParent()).isNotEqualTo(twoSst.getParent());
        assertThat(oneSst.getParent().getParent()).isEqualTo(localDir.toPath());
        assertThat(readSst(oneSst)).containsExactly("a=" + new FilePos(1, 0));
        assertThat(readSst(twoSst)).containsExactly("a=" + new FilePos(2, 0));

        one.close();
        assertThat(oneSst.getParent()).doesNotExist();
        assertThat(twoSst).exists();
        two.close();
        assertThat(list(localDir.toPath())).isEmpty();
    }

    @Test
    void testReadingADeltaRegisteredOnAnotherBaseFails() throws Exception {
        LakeIndexRegistration registration =
                writeDelta(BASE, 0, stage(B0, BASE, "a", "a.parquet", 0));
        ChainEntry wrongBase = new ChainEntry(7, 8, registration.getManifest());

        assertThatThrownBy(() -> store.downloadBucket(wrongBase, B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("applies to snapshot 100, not to 7");
    }

    @Test
    void testMissingDataOfARegisteredDeltaFailsTheRead() throws Exception {
        ChainEntry registered = register(writeDelta(BASE, 0, stage(B0, BASE, "a", "a.parquet", 0)));
        Path deltaDir = localPath(registered.getManifest()).getParent();
        File localDir = dl();

        // the SST is missing, and the failed download leaves nothing behind
        Files.delete(deltaDir.resolve("0/sst_0.sst"));
        assertThatThrownBy(() -> store.downloadBucket(registered, B0, localDir))
                .isInstanceOf(FileNotFoundException.class);
        assertThat(list(localDir.toPath())).isEmpty();
        // the partition manifest is missing
        Files.delete(deltaDir.resolve("rowpos.manifest"));
        assertThatThrownBy(() -> store.downloadBucket(registered, B0, localDir))
                .isInstanceOf(FileNotFoundException.class);
        // the whole delta is missing: it must not be read as an empty delta
        FileUtils.deleteDirectory(deltaDir.toFile());
        assertThatThrownBy(() -> store.downloadBucket(registered, B0, localDir))
                .hasMessageContaining("is gone");
    }

    @Test
    void testPartitionManifestWithoutATouchedBucketFailsTheRead() throws Exception {
        ChainEntry registered = register(writeDelta(BASE, 0, stage(B0, BASE, "a", "a.parquet", 0)));
        Path partitionManifest =
                localPath(registered.getManifest()).resolveSibling("rowpos.manifest");
        Files.write(
                partitionManifest,
                new RowPosPartitionManifest(Collections.emptyMap()).toJsonBytes());

        assertThatThrownBy(() -> store.downloadBucket(registered, B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("does not list bucket 0");
    }

    /** A manifest of another table's index is refused instead of being read as this table's. */
    @Test
    void testDeltaManifestOfAnotherTableIsRefused() throws Exception {
        String manifest = writeDelta(BASE, LakeIndexRegistration.NO_FILE_ID).getManifest();
        FlussPositionIndexStore other =
                new FlussPositionIndexStore(
                        new FsPath(Files.createDirectories(tempDir.resolve("other")).toUri()));

        assertThat(store.readDeltaManifest(manifest).getBaseSnapshotId()).isEqualTo(BASE);
        assertThatThrownBy(() -> other.readDeltaManifest(manifest))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not a delta manifest of the position index");
        assertThatThrownBy(
                        () ->
                                other.downloadBucket(
                                        new ChainEntry(BASE, BASE + 1, manifest), B0, dl()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> other.deleteDelta(manifest))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testDeltaManifestOfAnUnfinishedDeltaIsNotFound() throws Exception {
        try (IndexDeltaWriter delta = store.newDelta(BASE_WITHOUT_FILES)) {
            delta.addStagedBucket(stage(B0, BASE, "a", "a.parquet", 0));
            List<Path> deltas = list(root.resolve("rowPos/deltas"));
            assertThat(deltas).hasSize(1);
            String manifest =
                    new FsPath(deltas.get(0).resolve(RowPosDeltaManifest.FILE_NAME).toUri())
                            .toString();

            assertThatThrownBy(() -> store.readDeltaManifest(manifest))
                    .isInstanceOf(FileNotFoundException.class);
        }
    }

    /** A delta writes its manifest last, and every file of a delta only once. */
    @Test
    void testDeltaWritesItsManifestLast() throws Exception {
        store = testFsStore();
        TestFileSystem.recordWrites(true);
        try {
            LakeIndexRegistration registration =
                    new TestingPositionIndexDeltaBuilder(store)
                            .add(B0, Collections.singletonMap("a.parquet", 0L))
                            .put(B0, bytes("k1"), "a.parquet", 0)
                            .add(B1, Collections.singletonMap("b.parquet", 0L))
                            .put(B1, bytes("k2"), "b.parquet", 0)
                            .write(BASE, LakeIndexRegistration.NO_FILE_ID);

            String deltaDir = localPath(registration.getManifest()).getParent().toString();
            List<String> writes =
                    TestFileSystem.getRecordedWrites().stream()
                            .filter(op -> op.contains(deltaDir))
                            .collect(Collectors.toList());
            assertThat(writes)
                    .containsExactly(
                            "create OVERWRITE " + deltaDir + "/0/sst_0.sst",
                            "create OVERWRITE " + deltaDir + "/1/sst_0.sst",
                            "create NO_OVERWRITE " + deltaDir + "/rowpos.manifest",
                            "create NO_OVERWRITE " + deltaDir + "/rowpos-delta.manifest");
        } finally {
            TestFileSystem.recordWrites(false);
        }
    }

    /** Staging, publishing, completing and reading a delta never list a directory. */
    @Test
    void testWritingAndReadingADeltaListsNothing() throws Exception {
        store = testFsStore();
        TestFileSystem.recordWrites(true);
        TestFileSystem.recordLists(true);
        try {
            ChainEntry registered =
                    register(writeDelta(BASE, 0, stage(B0, BASE, "a", "a.parquet", 0)));
            try (LocalBucketDelta data = store.downloadBucket(registered, B0, dl())) {
                assertThat(data.getLocalSsts()).hasSize(1);
            }
            assertThat(TestFileSystem.getRecordedWrites()).noneMatch(op -> op.startsWith("list "));
        } finally {
            TestFileSystem.recordLists(false);
            TestFileSystem.recordWrites(false);
        }
    }

    /** Deleting a delta deletes its manifest first, so it is never read half deleted. */
    @Test
    void testDeleteDeltaDeletesItsManifestFirst() throws Exception {
        store = testFsStore();
        LakeIndexRegistration registration =
                writeDelta(BASE, 0, stage(B0, BASE, "a", "a.parquet", 0));
        Path deltaDir = localPath(registration.getManifest()).getParent();
        TestFileSystem.recordWrites(true);
        try {
            store.deleteDelta(registration.getManifest());

            assertThat(TestFileSystem.getRecordedWrites())
                    .containsExactly(
                            "delete " + deltaDir.resolve(RowPosDeltaManifest.FILE_NAME) + " true",
                            "delete -r " + deltaDir + " true");
        } finally {
            TestFileSystem.recordWrites(false);
        }
        assertThat(deltaDir).doesNotExist();
        // deleting a delta that does not exist does nothing
        store.deleteDelta(registration.getManifest());
    }

    @Test
    void testUnfinishedStagedWriterStoresNothing() throws Exception {
        StagedBucketWriter unfinished = store.stageBucket(B0, BASE);
        unfinished.put(bytes("k1"), new FilePos(0, 0));
        unfinished.close();

        assertThat(root.resolve("rowPos/staging")).doesNotExist();
        try (Stream<Path> local = Files.list(localTmp)) {
            assertThat(local).isEmpty();
        }
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    /**
     * Stages a part of {@code bucket} with one key at position {@code pos} of data file {@code
     * file}.
     */
    private StagedBucketDelta stage(
            TableBucket bucket, long baseSnapshotId, String key, String file, long pos)
            throws IOException {
        try (StagedBucketWriter writer = store.stageBucket(bucket, baseSnapshotId)) {
            writer.put(bytes(key), new FilePos(0, pos));
            writer.addFile(0, file);
            return writer.finish();
        }
    }

    /** Writes a delta of the staged parts, added one after another. */
    private LakeIndexRegistration writeDelta(
            long baseSnapshotId, long maxFileId, StagedBucketDelta... parts) throws IOException {
        try (IndexDeltaWriter delta = store.newDelta(new IndexBase(baseSnapshotId, maxFileId))) {
            for (StagedBucketDelta part : parts) {
                delta.addStagedBucket(part);
            }
            return delta.finish();
        }
    }

    /** Returns the chain entry of the delta registered as the snapshot after its base. */
    private static ChainEntry register(LakeIndexRegistration registration) {
        return new ChainEntry(
                registration.getBaseSnapshotId(),
                registration.getBaseSnapshotId() + 1,
                registration.getManifest());
    }

    /** Returns the data files the delta adds to the buckets, by their file ids. */
    private Map<Long, String> addedFiles(ChainEntry registered, TableBucket... buckets)
            throws IOException {
        Map<Long, String> added = new HashMap<>();
        for (TableBucket bucket : buckets) {
            try (LocalBucketDelta data = store.downloadBucket(registered, bucket, dl())) {
                added.putAll(data.getAddedFiles());
            }
        }
        return added;
    }

    private static long deletions(Path sst) throws Exception {
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options)) {
            reader.open(sst.toString());
            return reader.getTableProperties().getNumDeletions();
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Set<Integer> set(Integer... ids) {
        return new TreeSet<>(Arrays.asList(ids));
    }

    private File dl() throws IOException {
        return Files.createTempDirectory(tempDir, "dl").toFile();
    }

    /** A store of the same table on the test file system. */
    private FlussPositionIndexStore testFsStore() {
        return new FlussPositionIndexStore(
                new FsPath(TestFileSystem.SCHEME + "://" + root.toAbsolutePath()),
                localTmp.toFile());
    }

    private Path stageDir(StagedBucketDelta staged) {
        return root.resolve("rowPos/staging").resolve(String.valueOf(staged.getStageId()));
    }

    private static Path deltaDir(LakeIndexRegistration registration) {
        return localPath(registration.getManifest()).getParent();
    }

    /** Returns the local path of a file of the store. */
    private static Path localPath(String path) {
        return Paths.get(new FsPath(path).toUri().getPath());
    }

    private static List<Path> list(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return Collections.emptyList();
        }
        try (Stream<Path> children = Files.list(dir)) {
            return children.collect(Collectors.toList());
        }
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
