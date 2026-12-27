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

import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.utils.RoaringBitmapUtils;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.kv.deletionvectors.DeletionVectorManager.RETRY_DELAY_MS;
import static org.apache.fluss.server.kv.deletionvectors.PendingDeletes.BATCH_SIZE;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeGetDeletionVectorsResponse;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorManager}. */
class DeletionVectorManagerTest {

    private static final TableBucket BUCKET = new TableBucket(1, 0);
    private static final byte[] VALUE = new byte[] {1};

    private final KvPreWriteBuffer buffer =
            new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);
    private final ManualScheduler scheduler = new ManualScheduler();
    // every version written: its offset, and the version itself
    private final TreeMap<Long, Version> versions = new TreeMap<>();
    // the live version of each key
    private final TreeMap<String, Version> live = new TreeMap<>();
    // the rows of the lake snapshot: the version of each row, by data file
    private final Map<String, List<Version>> lakeRows = new HashMap<>();

    private @TempDir File tempDir;
    private TestingLocalBucketDeltas bucketDeltas;
    private DeletionVectorManager manager;
    private long logEndOffset;
    private long highWatermark;
    private long readableOffset;
    private long lakeSnapshotId = -1;

    @BeforeEach
    void beforeEach() throws Exception {
        bucketDeltas = new TestingLocalBucketDeltas(BUCKET, tempDir);
        manager =
                DeletionVectorManager.open(
                        BUCKET,
                        new File(tempDir, "kv"),
                        null,
                        null,
                        () -> highWatermark,
                        scheduler);
    }

    @AfterEach
    void afterEach() {
        manager.close();
    }

    /**
     * Writes, commits and tiers random changes. After every task, the deletion vectors must leave
     * exactly the versions that are live at the offset they are applied up to.
     */
    @Test
    void testDeletionVectorsLeaveTheLiveVersions() throws Exception {
        Random random = new Random(42); // fixed seed for reproducible tests
        for (int step = 0; step < 2000; step++) {
            String key = "k" + random.nextInt(50);
            if (live.containsKey(key) && random.nextInt(4) == 0) {
                delete(key);
            } else {
                upsert(key);
            }
            if (random.nextInt(5) == 0) {
                commit(highWatermark + random.nextInt((int) (logEndOffset - highWatermark) + 1));
            }
            if (random.nextInt(5) == 0) {
                runNextAndAssertCaughtUp();
                assertOnlyLiveVersionsAreVisible();
            }
            if (random.nextInt(50) == 0) {
                long tiered = highWatermark - readableOffset;
                tier(readableOffset + random.nextInt((int) tiered + 1));
                runNextAndAssertCaughtUp();
                assertOnlyLiveVersionsAreVisible();
            }
        }
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();
        // the test covered both kinds of deletion vectors
        assertThat(lakeDeletionVectors()).isNotEmpty();
        assertThat(logDeletionVector()).isNotEmpty();
    }

    /** One task is scheduled at a time, and each applies one batch. */
    @Test
    void testBucketFarBehindTakesSeveralTasks() throws Exception {
        for (int i = 0; i <= BATCH_SIZE + 10; i++) {
            upsert("k");
        }
        commit(5);
        commit(logEndOffset);
        assertThat(scheduler.delays).containsExactly(0L);

        // the first pending delete is at offset 1
        scheduler.runNext();
        assertThat(nextOffsetToApply()).isEqualTo(BATCH_SIZE + 1);
        assertOnlyLiveVersionsAreVisible();
        assertThat(scheduler.delays).containsExactly(0L);

        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();
        assertThat(scheduler.delays).isEmpty();
    }

    /** A failed batch changes nothing and is retried after a delay. */
    @Test
    void testFailedBatchIsRetried() throws Exception {
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        readableOffset = logEndOffset;
        // the index misses the row of b
        switchToSnapshot(row("a"), Collections.singletonList("file1"));
        upsert("a");
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertThat(lakeDeletionVectors()).containsOnlyKeys("file1");

        upsert("a");
        upsert("b");
        commit(logEndOffset);
        scheduler.runNext();
        assertThat(nextOffsetToApply()).isEqualTo(3);
        assertThat(lakeDeletionVectors()).containsOnlyKeys("file1");
        assertThat(logDeletionVector()).isEmpty();
        assertThat(scheduler.delays).containsExactly(RETRY_DELAY_MS);

        switchToSnapshot(row("b"), Collections.singletonList("file2"));
        runNextAndAssertCaughtUp();
        assertThat(lakeDeletionVectors()).containsOnlyKeys("file1", "file2");
        assertThat(logDeletionVector()).containsExactly(2L);
    }

    /** A retry continues with the failed batch, and keeps the results of the batches before it. */
    @Test
    void testRetryContinuesWithTheFailedBatch() throws Exception {
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        readableOffset = logEndOffset;
        // the index misses the row of b
        switchToSnapshot(row("a"), Collections.singletonList("file1"));
        for (int i = 0; i < BATCH_SIZE; i++) {
            upsert("a");
        }
        upsert("b");
        commit(logEndOffset);

        scheduler.runNext();
        long failedOffset = nextOffsetToApply();
        assertThat(failedOffset).isEqualTo(highWatermark - 1);
        long[] logDeletionVector = logDeletionVector();
        scheduler.runNext();
        assertThat(scheduler.delays).containsExactly(RETRY_DELAY_MS);
        assertThat(nextOffsetToApply()).isEqualTo(failedOffset);

        // the lookup succeeds now, on the same snapshot
        try (LocalBucketDelta delta =
                bucketDeltas.next(
                        row("b"), Collections.singletonList("file2"), Collections.emptyList())) {
            manager.positionIndex().ingest(delta);
        }
        runNextAndAssertCaughtUp();
        assertThat(lakeDeletionVectors()).containsOnlyKeys("file1", "file2");
        assertThat(logDeletionVector()).hasSize(BATCH_SIZE - 1).containsExactly(logDeletionVector);
    }

    /** After a switch, reads wait until the changes that earlier reads saw are applied again. */
    @Test
    void testReadsDoNotGoBackAfterASnapshotSwitch() throws Exception {
        for (int i = 0; i < 3; i++) {
            upsert("k");
        }
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertThat(manager.getDeletionVectors(-1L).getLogEndOffset()).isEqualTo(3);

        tier(1);
        assertThatThrownBy(this::read).isInstanceOf(DeletionVectorsNotReadyException.class);
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();

        // this snapshot has all changes, so there is nothing to wait for
        tier(3);
        assertOnlyLiveVersionsAreVisible();
        assertThat(manager.getDeletionVectors(lakeSnapshotId).getLogEndOffset()).isEqualTo(3);
        assertThatThrownBy(() -> manager.getDeletionVectors(-1L))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("on lake snapshot " + lakeSnapshotId + ", not on -1");
    }

    /** Every read covers the acknowledged writes, also after a snapshot switch. */
    @Test
    void testWritesAreAcknowledgedOnceReadsCoverThem() throws Exception {
        AtomicInteger appliedBatches = new AtomicInteger();
        manager.setBatchAppliedListener(appliedBatches::incrementAndGet);
        for (int i = 0; i < 3; i++) {
            upsert("k");
        }
        commit(logEndOffset);
        assertThat(manager.canAcknowledge(3)).isFalse();
        runNextAndAssertCaughtUp();
        assertThat(appliedBatches).hasValue(1);
        assertThat(manager.canAcknowledge(3)).isTrue();

        tier(1);
        upsert("k");
        commit(logEndOffset);
        assertThatThrownBy(this::read).isInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(manager.canAcknowledge(3)).isTrue();
        assertThat(manager.canAcknowledge(4)).isFalse();
        runNextAndAssertCaughtUp();
        assertThat(manager.canAcknowledge(4)).isTrue();
        assertOnlyLiveVersionsAreVisible();
    }

    /** A task, a new lake snapshot and a read can come after the close. */
    @Test
    void testCallsAfterClose() throws Exception {
        upsert("a");
        commit(logEndOffset);
        manager.close();

        scheduler.runNext();
        switchToSnapshot(new TreeMap<>(), Collections.singletonList("file"));
        assertThat(nextOffsetToApply()).isZero();
        assertThat(scheduler.delays).isEmpty();
        assertThatThrownBy(this::read).isInstanceOf(NotLeaderOrFollowerException.class);
    }

    private void upsert(String key) {
        Version previous = live.get(key);
        Version version = new Version(key, logEndOffset++);
        if (previous == null) {
            buffer.insert(bufferKey(key), VALUE, version.offset);
        } else {
            previous.supersededAt = version.offset;
            buffer.update(bufferKey(key), VALUE, version.offset, previous.offset);
        }
        versions.put(version.offset, version);
        live.put(key, version);
    }

    private void delete(String key) {
        Version previous = live.remove(key);
        previous.supersededAt = logEndOffset;
        buffer.delete(bufferKey(key), logEndOffset++, previous.offset);
    }

    /** Flushes the changes before {@code offset}, then moves the high watermark there. */
    private void commit(long offset) throws Exception {
        KvPreWriteBuffer.PreparedFlush flush = buffer.prepareFlush(offset);
        manager.writePendingDeletes(flush.entries());
        buffer.completeFlush(flush);
        highWatermark = offset;
        manager.requestApplyCommittedDeletes();
    }

    private void runNextAndAssertCaughtUp() {
        scheduler.runNext();
        assertThat(nextOffsetToApply()).isEqualTo(highWatermark);
    }

    /**
     * Tiers the changes before {@code offset} into a new data file, and switches to the snapshot.
     */
    private void tier(long offset) throws Exception {
        String dataFile = "file" + offset + "-" + versions.size();
        List<Version> newRows = new ArrayList<>();
        TreeMap<String, FilePos> positions = new TreeMap<>();
        for (Version version : versions.headMap(offset).values()) {
            if (version.isLiveAt(readableOffset) && !version.isLiveAt(offset)) {
                positions.put(version.key, null);
            } else if (version.offset >= readableOffset && version.isLiveAt(offset)) {
                positions.put(version.key, new FilePos(0, newRows.size()));
                newRows.add(version);
            }
        }
        // the lake deletes its superseded rows itself
        lakeRows.put(dataFile, newRows);
        readableOffset = offset;
        switchToSnapshot(positions, Collections.singletonList(dataFile));
    }

    /** The index entry of a key in the first row of an added data file. */
    private static TreeMap<String, FilePos> row(String key) {
        TreeMap<String, FilePos> rows = new TreeMap<>();
        rows.put(key, new FilePos(0, 0));
        return rows;
    }

    private void switchToSnapshot(TreeMap<String, FilePos> rows, List<String> addedFiles)
            throws Exception {
        try (LocalBucketDelta delta =
                bucketDeltas.next(rows, addedFiles, Collections.emptyList())) {
            // the ids don't grow with the snapshots, as in Iceberg
            lakeSnapshotId = 1000 - readableOffset;
            manager.switchToSnapshot(lakeSnapshotId, readableOffset, delta);
        }
    }

    private GetDeletionVectorsResponse read() throws IOException {
        return makeGetDeletionVectorsResponse(manager.getDeletionVectors(null));
    }

    private long[] logDeletionVector() throws IOException {
        GetDeletionVectorsResponse response = read();
        return response.hasLogDvBitmap()
                ? deserialize(response.getLogDvBitmap()).toArray()
                : new long[0];
    }

    private Map<String, Roaring64Bitmap> lakeDeletionVectors() throws IOException {
        Map<String, Roaring64Bitmap> lakeDeletionVectors = new HashMap<>();
        for (PbLakeDvEntry entry : read().getLakeDvEntriesList()) {
            lakeDeletionVectors.put(
                    entry.getFilePath(), deserialize(entry.getDeletedPositionsBitmap()));
        }
        return lakeDeletionVectors;
    }

    private static Roaring64Bitmap deserialize(byte[] bytes) throws IOException {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        RoaringBitmapUtils.deserializeRoaringBitmap64(bitmap, bytes);
        return bitmap;
    }

    private void assertOnlyLiveVersionsAreVisible() throws IOException {
        GetDeletionVectorsResponse response = read();
        assertThat(response.getReadableSnapshotId()).isEqualTo(lakeSnapshotId);
        assertThat(response.getLogStartOffset()).isEqualTo(readableOffset);
        long endOffset = response.getLogEndOffset();
        assertThat(endOffset).isEqualTo(nextOffsetToApply());
        TreeSet<Long> visible = new TreeSet<>();
        Map<String, Roaring64Bitmap> lakeDeletionVectors = lakeDeletionVectors();
        for (Map.Entry<String, List<Version>> file : lakeRows.entrySet()) {
            Roaring64Bitmap deleted =
                    lakeDeletionVectors.getOrDefault(file.getKey(), new Roaring64Bitmap());
            for (int row = 0; row < file.getValue().size(); row++) {
                Version version = file.getValue().get(row);
                if (version.isLiveAt(readableOffset) && !deleted.contains(row)) {
                    visible.add(version.offset);
                }
            }
        }
        visible.addAll(versions.subMap(readableOffset, endOffset).keySet());
        for (long offset : logDeletionVector()) {
            assertThat(visible.remove(offset)).isTrue();
        }

        TreeSet<Long> expected = new TreeSet<>();
        for (Version version : versions.headMap(endOffset).values()) {
            if (version.isLiveAt(endOffset)) {
                expected.add(version.offset);
            }
        }
        assertThat(visible).isEqualTo(expected);
    }

    private long nextOffsetToApply() {
        return manager.pendingDeletes().nextOffsetToApply();
    }

    private static KvPreWriteBuffer.Key bufferKey(String key) {
        return KvPreWriteBuffer.Key.of(key.getBytes(StandardCharsets.UTF_8));
    }

    /** A value of a key, by the log offset that wrote it. */
    private static final class Version {
        private final String key;
        private final long offset;
        private long supersededAt = Long.MAX_VALUE;

        private Version(String key, long offset) {
            this.key = key;
            this.offset = offset;
        }

        /**
         * Whether this is the key's value once the changes before {@code endOffset} are applied.
         */
        private boolean isLiveAt(long endOffset) {
            return offset < endOffset && supersededAt >= endOffset;
        }
    }

    /** Keeps the scheduled tasks until the test runs them. */
    private static final class ManualScheduler implements Scheduler {
        private final List<Runnable> tasks = new ArrayList<>();
        private final List<Long> delays = new ArrayList<>();

        /** Runs the oldest task, if there is one. */
        private void runNext() {
            if (!tasks.isEmpty()) {
                delays.remove(0);
                tasks.remove(0).run();
            }
        }

        @Override
        public ScheduledFuture<?> schedule(
                String name, Runnable task, long delayMs, long periodMs) {
            tasks.add(task);
            delays.add(delayMs);
            return null;
        }

        @Override
        public void startup() {}

        @Override
        public void shutdown() {}
    }
}
