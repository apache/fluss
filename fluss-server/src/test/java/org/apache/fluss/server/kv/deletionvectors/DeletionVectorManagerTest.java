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
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.utils.RoaringBitmapUtils;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
    private static final Runnable FAILURE =
            () -> {
                throw new IllegalStateException("expected");
            };

    private final KvPreWriteBuffer buffer =
            new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);
    private final ManualScheduler scheduler = new ManualScheduler();
    private final ManualScheduler loadScheduler = new ManualScheduler();
    private final ManualScheduler rebuildScheduler = new ManualScheduler();
    private final ManualScheduler checkpointScheduler = new ManualScheduler();
    // every version written: its offset, and the version itself
    private final TreeMap<Long, Version> versions = new TreeMap<>();
    // every change written, by its offset
    private final TreeMap<Long, Change> changes = new TreeMap<>();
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
    // runs once, after the next load read the registered snapshots
    private Runnable duringNextLoad = () -> {};
    // runs once, after the next rebuild read the changes
    private Runnable duringNextRebuild = () -> {};

    @BeforeEach
    void beforeEach() throws Exception {
        bucketDeltas = new TestingLocalBucketDeltas(BUCKET, tempDir);
        manager = openManager();
    }

    private DeletionVectorManager openManager() throws IOException {
        return DeletionVectorManager.open(
                BUCKET,
                new File(tempDir, "kv"),
                null,
                null,
                () -> highWatermark,
                new DeletionVectorSchedulers(
                        scheduler, loadScheduler, rebuildScheduler, checkpointScheduler),
                new PositionIndexLoader(
                        BUCKET, bucketDeltas.store(), this::readRegisteredSnapshots));
    }

    /** Opens the bucket on a new leader, which has the log but no pending deletes. */
    private void changeLeader() throws IOException {
        manager.close();
        runAllTasks();
        manager = openManager();
        manager.setChangeReader(
                (startOffset, endOffset, dir, consumer) -> {
                    for (Map.Entry<Long, Change> change :
                            changes.subMap(startOffset, endOffset).entrySet()) {
                        consumer.accept(
                                change.getValue().changeType,
                                bytes(change.getValue().key),
                                change.getKey());
                    }
                    Runnable callback = duringNextRebuild;
                    duringNextRebuild = () -> {};
                    callback.run();
                });
        manager.setReadBarrierOffset(logEndOffset);
        manager.markNeedsRebuild(highWatermark);
    }

    private Optional<LakeTable> readRegisteredSnapshots() {
        Optional<LakeTable> lakeTable = bucketDeltas.lakeTable();
        Runnable callback = duringNextLoad;
        duringNextLoad = () -> {};
        callback.run();
        return lakeTable;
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
        int droppedSnapshots = 0;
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
            if (random.nextInt(100) == 0) {
                // a load can find several new snapshots
                for (int i = random.nextInt(3); i >= 0; i--) {
                    long tiered = highWatermark - readableOffset;
                    tier(readableOffset + random.nextInt((int) tiered + 1));
                }
                loadLatestSnapshot();
                runNextAndAssertCaughtUp();
                assertOnlyLiveVersionsAreVisible();
            }
            if (random.nextInt(100) == 0) {
                checkpointScheduler.runNext();
                droppedSnapshots += bucketDeltas.dropSnapshotsBeforeTheLatestCheckpoint();
            }
            if (random.nextInt(400) == 0) {
                changeLeader();
                loadLatestSnapshot();
                rebuildScheduler.runNext();
                // reads wait for the whole log of the new leader
                commit(logEndOffset);
                runAllTasks();
                assertOnlyLiveVersionsAreVisible();
            }
        }
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();
        // the test covered both kinds of deletion vectors
        assertThat(lakeDeletionVectors()).isNotEmpty();
        assertThat(logDeletionVector()).isNotEmpty();
        assertThat(droppedSnapshots).isPositive();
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
        registerSnapshot(row("a"), "file1");
        loadLatestSnapshot();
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

        registerSnapshot(row("b"), "file2");
        loadLatestSnapshot();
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
        registerSnapshot(row("a"), "file1");
        loadLatestSnapshot();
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
            manager.positionIndex().ingest(null, Collections.singletonList(delta));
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
        loadLatestSnapshot();
        assertThatThrownBy(this::read).isInstanceOf(DeletionVectorsNotReadyException.class);
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();

        // this snapshot has all changes, so there is nothing to wait for
        tier(3);
        loadLatestSnapshot();
        assertOnlyLiveVersionsAreVisible();
        assertThat(manager.getDeletionVectors(lakeSnapshotId).getLogEndOffset()).isEqualTo(3);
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
        loadLatestSnapshot();
        upsert("k");
        commit(logEndOffset);
        assertThatThrownBy(this::read).isInstanceOf(DeletionVectorsNotReadyException.class);
        assertThat(manager.canAcknowledge(3)).isTrue();
        assertThat(manager.canAcknowledge(4)).isFalse();
        runNextAndAssertCaughtUp();
        assertThat(manager.canAcknowledge(4)).isTrue();
        assertOnlyLiveVersionsAreVisible();
    }

    @Test
    void testReadOfAnotherSnapshotLoadsTheLatest() throws Exception {
        upsert("a");
        commit(logEndOffset);
        tier(1);

        assertThatThrownBy(() -> manager.getDeletionVectors(lakeSnapshotId))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("on lake snapshot -1, not on " + lakeSnapshotId);
        loadScheduler.runNext();
        assertThat(manager.getDeletionVectors(lakeSnapshotId).getLogEndOffset()).isEqualTo(1);
        assertThat(loadScheduler.delays).isEmpty();
    }

    @Test
    void testReadOfAnOlderSnapshot() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        tier(1);
        long olderSnapshotId = lakeSnapshotId;
        tier(2);
        loadLatestSnapshot();

        for (long snapshotId : new long[] {-1, olderSnapshotId}) {
            assertThatThrownBy(() -> manager.getDeletionVectors(snapshotId))
                    .isInstanceOf(StaleSnapshotException.class)
                    .hasMessageContaining("newer than the requested " + snapshotId);
        }
        assertThat(loadScheduler.delays).isEmpty();
    }

    /** One load is scheduled at a time, and a request during a load is not lost. */
    @Test
    void testSnapshotRegisteredDuringALoad() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        tier(1);
        long firstSnapshotId = lakeSnapshotId;
        duringNextLoad =
                () -> {
                    tier(2);
                    manager.requestLoadLatestSnapshot();
                };

        manager.requestLoadLatestSnapshot();
        manager.requestLoadLatestSnapshot();
        assertThat(loadScheduler.delays).containsExactly(0L);
        loadScheduler.runNext();
        runNextAndAssertCaughtUp();
        assertThat(manager.getDeletionVectors(null).getLakeSnapshotId()).isEqualTo(firstSnapshotId);
        assertThat(loadScheduler.delays).containsExactly(0L);
        loadScheduler.runNext();
        assertThat(manager.getDeletionVectors(null).getLakeSnapshotId()).isEqualTo(lakeSnapshotId);
        assertThat(loadScheduler.delays).isEmpty();
    }

    /** A failed load keeps the current snapshot and is retried after a growing delay. */
    @Test
    void testFailedLoadIsRetried() throws Exception {
        upsert("a");
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        tier(1);

        duringNextLoad = FAILURE;
        loadLatestSnapshot();
        assertOneRetryAfter(1000, loadScheduler);
        duringNextLoad = FAILURE;
        loadScheduler.runNext();
        manager.requestLoadLatestSnapshot();
        assertOneRetryAfter(2000, loadScheduler);
        assertThat(manager.getDeletionVectors(-1L).getLogEndOffset()).isEqualTo(1);

        loadScheduler.runNext();
        assertThat(manager.getDeletionVectors(lakeSnapshotId).getLogEndOffset()).isEqualTo(1);
        assertThat(loadScheduler.delays).isEmpty();
    }

    /** The pending deletes of an earlier snapshot are gone, so the switch back is refused. */
    @Test
    void testLoadOfAnEarlierSnapshot() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        tier(1);
        tier(2);
        loadLatestSnapshot();
        bucketDeltas.hideLatestSnapshot();

        loadLatestSnapshot();
        assertThat(manager.getDeletionVectors(null).getLakeSnapshotId()).isEqualTo(lakeSnapshotId);
        assertThat(loadScheduler.delays).hasSize(1);
    }

    /** A load that still runs after the KV tablet is dropped leaves no files. */
    @Test
    void testDropDuringALoad() throws Exception {
        upsert("a");
        commit(logEndOffset);
        tier(1);
        File kvDir = new File(tempDir, "kv");
        duringNextLoad =
                () -> {
                    manager.close();
                    FileUtils.deleteDirectoryQuietly(kvDir);
                };

        loadLatestSnapshot();
        assertThat(loadScheduler.delays).isEmpty();
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv"));
    }

    /** One checkpoint is scheduled at a time, and it is of the snapshot the leader is on then. */
    @Test
    void testCheckpoint() throws Exception {
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        assertThat(checkpointScheduler.delays).isEmpty();
        tier(1);
        loadLatestSnapshot();
        tier(2);
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).containsExactly(0L);

        checkpointScheduler.runNext();
        assertThat(bucketDeltas.hasCheckpoint(bucketDeltas.latestSnapshot())).isTrue();
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv."));
        // too small for another one
        registerSnapshot(new TreeMap<>(), "file2");
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).isEmpty();
    }

    /** The next lake snapshot retries a failed checkpoint. */
    @Test
    void testFailedCheckpointIsRetried() throws Exception {
        upsert("a");
        commit(logEndOffset);
        tier(1);
        loadLatestSnapshot();
        // a file where the store creates the directory of the checkpoints
        FsPath deltaDir =
                new FsPath(bucketDeltas.latestSnapshot().getIndexRegistration().getManifest())
                        .getParent();
        Files.createFile(new File(deltaDir.toUri().getPath(), "checkpoints").toPath());

        checkpointScheduler.runNext();
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv."));
        assertThat(checkpointScheduler.delays).isEmpty();
        registerSnapshot(new TreeMap<>(), "file1");
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).containsExactly(0L);
        checkpointScheduler.runNext();
        assertThat(bucketDeltas.hasCheckpoint(bucketDeltas.latestSnapshot())).isTrue();
    }

    /** A new leader applies nothing, and serves no reads, until its pending deletes are rebuilt. */
    @Test
    void testNewLeaderWaitsForTheRebuild() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        changeLeader();

        upsert("a");
        commit(logEndOffset);
        runAllTasks();
        assertThat(nextOffsetToApply()).isZero();
        assertThat(manager.canAcknowledge(logEndOffset)).isFalse();
        assertThatThrownBy(this::read).isInstanceOf(DeletionVectorsNotReadyException.class);
        // the rebuild starts from the latest snapshot
        assertThat(rebuildScheduler.delays).isEmpty();

        loadLatestSnapshot();
        loadLatestSnapshot();
        assertThat(rebuildScheduler.delays).containsExactly(0L);
        rebuildScheduler.runNext();
        runNextAndAssertCaughtUp();
        assertThat(manager.canAcknowledge(logEndOffset)).isTrue();
        assertThat(logDeletionVector()).containsExactly(0, 1);
    }

    @Test
    void testNewLeaderRebuildsNothingIfTheLakeHasAllChanges() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        tier(2);
        changeLeader();

        loadLatestSnapshot();
        assertThat(rebuildScheduler.delays).isEmpty();
        assertOnlyLiveVersionsAreVisible();
    }

    /** Another snapshot can come during a rebuild, which then writes more than is needed. */
    @Test
    void testLoadDuringARebuild() throws Exception {
        upsert("a");
        upsert("a");
        upsert("b");
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        tier(1);
        changeLeader();
        loadLatestSnapshot();
        duringNextRebuild =
                () -> {
                    tier(3);
                    loadLatestSnapshot();
                };

        rebuildScheduler.runNext();
        assertThat(rebuildScheduler.delays).isEmpty();
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();
        assertThat(lakeDeletionVectors()).hasSize(1);
    }

    @Test
    void testFailedRebuildIsRetried() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        changeLeader();

        duringNextRebuild = FAILURE;
        loadLatestSnapshot();
        rebuildScheduler.runNext();
        assertOneRetryAfter(1000, rebuildScheduler);
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv."));
        duringNextRebuild = FAILURE;
        rebuildScheduler.runNext();
        loadLatestSnapshot();
        assertOneRetryAfter(2000, rebuildScheduler);
        assertThatThrownBy(this::read).isInstanceOf(DeletionVectorsNotReadyException.class);

        rebuildScheduler.runNext();
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();
        assertThat(rebuildScheduler.delays).isEmpty();
    }

    /** A rebuild that still runs after the KV tablet is dropped leaves no files. */
    @Test
    void testDropDuringARebuild() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        changeLeader();
        loadLatestSnapshot();
        duringNextRebuild =
                () -> {
                    manager.close();
                    FileUtils.deleteDirectoryQuietly(new File(tempDir, "kv"));
                };

        rebuildScheduler.runNext();
        assertThat(rebuildScheduler.delays).isEmpty();
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv"));
    }

    /** A task, a new lake snapshot and a read can come after the close. */
    @Test
    void testCallsAfterClose() throws Exception {
        upsert("a");
        commit(logEndOffset);
        manager.close();

        scheduler.runNext();
        tier(1);
        loadLatestSnapshot();
        checkpointScheduler.runNext();
        assertThat(nextOffsetToApply()).isZero();
        assertThat(scheduler.delays).isEmpty();
        assertThat(loadScheduler.delays).isEmpty();
        assertThatThrownBy(this::read).isInstanceOf(NotLeaderOrFollowerException.class);
    }

    private void upsert(String key) {
        Version previous = live.get(key);
        Version version = new Version(key, logEndOffset++);
        changes.put(
                version.offset,
                new Change(previous == null ? ChangeType.INSERT : ChangeType.UPDATE_AFTER, key));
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
        changes.put(logEndOffset, new Change(ChangeType.DELETE, key));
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

    /** Asserts that one task is scheduled, after {@code delayMs} give or take the 20% jitter. */
    private static void assertOneRetryAfter(long delayMs, ManualScheduler scheduler) {
        assertThat(scheduler.delays).hasSize(1);
        assertThat(scheduler.delays.get(0)).isBetween(delayMs * 8 / 10, delayMs * 12 / 10);
    }

    private void runAllTasks() {
        while (!scheduler.delays.isEmpty()) {
            scheduler.runNext();
        }
    }

    /** Tiers the changes before {@code offset} into a new data file, and registers the snapshot. */
    private void tier(long offset) {
        String dataFile = "file" + lakeRows.size();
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
        registerSnapshot(positions, dataFile);
    }

    /** The index entry of a key in the first row of an added data file. */
    private static TreeMap<String, FilePos> row(String key) {
        TreeMap<String, FilePos> rows = new TreeMap<>();
        rows.put(key, new FilePos(0, 0));
        return rows;
    }

    private void registerSnapshot(TreeMap<String, FilePos> rows, String addedFile) {
        try {
            lakeSnapshotId =
                    bucketDeltas
                            .register(
                                    rows,
                                    Collections.singletonList(addedFile),
                                    Collections.emptyList(),
                                    readableOffset)
                            .getSnapshotId();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void loadLatestSnapshot() {
        manager.requestLoadLatestSnapshot();
        loadScheduler.runNext();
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
        return KvPreWriteBuffer.Key.of(bytes(key));
    }

    private static byte[] bytes(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    /** A change in the log. */
    private static final class Change {
        private final ChangeType changeType;
        private final String key;

        private Change(ChangeType changeType, String key) {
            this.changeType = changeType;
            this.key = key;
        }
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
