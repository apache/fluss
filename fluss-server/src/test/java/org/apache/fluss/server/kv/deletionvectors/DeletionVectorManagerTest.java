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
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.utils.FileUtils;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static org.apache.fluss.server.kv.deletionvectors.DeletionVectorScheduler.APPLY_RETRY_DELAY_MS;
import static org.apache.fluss.server.kv.deletionvectors.PendingDeletes.BATCH_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.roaringbitmap.longlong.Roaring64NavigableMap.bitmapOf;

/** Tests for {@link DeletionVectorManager}. */
class DeletionVectorManagerTest extends DeletionVectorManagerTestBase {

    private static final Runnable FAILURE =
            () -> {
                throw new IllegalStateException("expected");
            };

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
        assertThat(manager.appliedEndOffset()).isEqualTo(BATCH_SIZE + 1);
        assertThat(read().getLogDeletionVector().toArray())
                .isEqualTo(LongStream.range(0, BATCH_SIZE).toArray());
        assertThat(scheduler.delays).containsExactly(0L);

        runNextAndAssertCaughtUp();
        assertThat(read().getLogDeletionVector().toArray())
                .isEqualTo(LongStream.range(0, BATCH_SIZE + 10).toArray());
        assertThat(scheduler.delays).isEmpty();
    }

    /** A failed batch changes nothing and is retried after a delay. */
    @Test
    void testFailedBatchIsRetried() throws Exception {
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        // the index misses the row of b
        registerSnapshot("file1", 2, "a");
        loadLatestSnapshot();
        upsert("a");
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertThat(read().getLakeDeletionVectors()).containsOnlyKeys("file1");

        upsert("a");
        upsert("b");
        commit(logEndOffset);
        scheduler.runNext();
        assertThat(manager.appliedEndOffset()).isEqualTo(3);
        BucketDeletionVectors afterFailure = read();
        assertThat(afterFailure.getLakeDeletionVectors()).containsOnlyKeys("file1");
        assertThat(afterFailure.getLogDeletionVector().toArray()).isEmpty();

        registerSnapshot("file2", 2, "b");
        loadLatestSnapshot();
        assertThat(scheduler.delays).containsExactly(APPLY_RETRY_DELAY_MS);
        runNextAndAssertCaughtUp();
        BucketDeletionVectors afterRetry = read();
        assertThat(afterRetry.getLakeDeletionVectors()).containsOnlyKeys("file1", "file2");
        assertThat(afterRetry.getLogDeletionVector().toArray()).containsExactly(2L);
    }

    /** A retry continues with the failed batch, and keeps the results of the batches before it. */
    @Test
    void testRetryContinuesWithTheFailedBatch() throws Exception {
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        // the index misses the row of b
        registerSnapshot("file1", 2, "a");
        loadLatestSnapshot();
        for (int i = 0; i < BATCH_SIZE; i++) {
            upsert("a");
        }
        upsert("b");
        commit(logEndOffset);

        scheduler.runNext();
        long failedOffset = manager.appliedEndOffset();
        assertThat(failedOffset).isEqualTo(highWatermark - 1);
        long[] logDeletionVector = read().getLogDeletionVector().toArray();
        scheduler.runNext();
        assertThat(scheduler.delays).containsExactly(APPLY_RETRY_DELAY_MS);
        assertThat(manager.appliedEndOffset()).isEqualTo(failedOffset);

        // the lookup succeeds now, on the same snapshot
        try (LocalBucketDelta delta =
                lakeIndex.next(
                        rowsOf("b"), Collections.singletonList("file2"), Collections.emptyList())) {
            manager.positionIndex().ingest(Collections.singletonList(delta));
        }
        runNextAndAssertCaughtUp();
        BucketDeletionVectors afterRetry = read();
        assertThat(afterRetry.getLakeDeletionVectors()).containsOnlyKeys("file1", "file2");
        assertThat(afterRetry.getLogDeletionVector().toArray())
                .hasSize(BATCH_SIZE - 1)
                .containsExactly(logDeletionVector);
    }

    /** Reads get the previous deletion vectors until the new ones have caught up with them. */
    @Test
    void testReadsDuringSnapshotSwitch() throws Exception {
        for (int i = 0; i < 3; i++) {
            upsert("k");
        }
        commit(logEndOffset);
        runNextAndAssertCaughtUp();

        long snapshotId = registerSnapshot("file1", 1, "k");
        loadLatestSnapshot();
        for (Long requestedSnapshotId : new Long[] {null, -1L}) {
            BucketDeletionVectors previous = manager.getDeletionVectors(requestedSnapshotId);
            assertThat(previous.getLakeSnapshotId()).isEqualTo(-1);
            assertThat(previous.getLogStartOffset()).isZero();
            assertThat(previous.getLogEndOffset()).isEqualTo(3);
            assertThat(previous.getLogDeletionVector().toArray()).containsExactly(0, 1);
        }
        assertThatThrownBy(() -> manager.getDeletionVectors(snapshotId))
                .isInstanceOf(DeletionVectorsNotReadyException.class);
        // it is loaded already
        assertThat(loadScheduler.delays).isEmpty();

        runNextAndAssertCaughtUp();
        BucketDeletionVectors current = manager.getDeletionVectors(snapshotId);
        assertThat(current.getLogStartOffset()).isEqualTo(1);
        assertThat(current.getLogEndOffset()).isEqualTo(3);
        assertThat(current.getLakeDeletionVectors()).containsOnly(entry("file1", bitmapOf(0)));
        assertThat(current.getLogDeletionVector().toArray()).containsExactly(1);
        assertThatThrownBy(() -> manager.getDeletionVectors(-1L))
                .isInstanceOf(StaleSnapshotException.class);

        // this snapshot has all changes, so there is nothing to wait for
        long completeSnapshotId = registerSnapshot("file2", 3, "k");
        loadLatestSnapshot();
        BucketDeletionVectors complete = manager.getDeletionVectors(completeSnapshotId);
        assertThat(complete.getLogEndOffset()).isEqualTo(3);
        assertThat(complete.getLakeDeletionVectors()).isEmpty();
        assertThat(complete.getLogDeletionVector().toArray()).isEmpty();
        assertThat(DeletionVectorsTestUtils.stored(manager.pendingDeletesStore(), String::new))
                .isEmpty();
    }

    /** Reads never get a snapshot that a newer one replaced before it had caught up. */
    @Test
    void testAnotherSnapshotDuringSnapshotSwitch() throws Exception {
        for (int i = 0; i < 4; i++) {
            upsert("k");
        }
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        long replacedSnapshotId = registerSnapshot("file1", 1, "k");
        loadLatestSnapshot();
        long latestSnapshotId = registerSnapshot("file2", 2, "k");
        loadLatestSnapshot();

        BucketDeletionVectors previous = read();
        assertThat(previous.getLakeSnapshotId()).isEqualTo(-1);
        assertThat(previous.getLogEndOffset()).isEqualTo(4);
        assertThat(previous.getLogDeletionVector().toArray()).containsExactly(0, 1, 2);
        assertThatThrownBy(() -> manager.getDeletionVectors(replacedSnapshotId))
                .isInstanceOf(StaleSnapshotException.class);
        runNextAndAssertCaughtUp();
        BucketDeletionVectors current = read();
        assertThat(current.getLakeSnapshotId()).isEqualTo(latestSnapshotId);
        assertThat(current.getLakeDeletionVectors()).containsOnly(entry("file2", bitmapOf(0)));
        assertThat(current.getLogDeletionVector().toArray()).containsExactly(2);
    }

    @Test
    void testLaterChangesDoNotAffectRead() throws Exception {
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        registerSnapshot("file1", 2, "a", "b");
        loadLatestSnapshot();
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        BucketDeletionVectors deletionVectors = read();

        // one more superseded row in the same data file, and one more in the log
        upsert("b");
        upsert("a");
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertThat(deletionVectors.getLakeDeletionVectors())
                .containsOnly(entry("file1", bitmapOf(0)));
        assertThat(deletionVectors.getLogDeletionVector().toArray()).containsExactly(2);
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

        registerSnapshot("file1", 1, "k");
        loadLatestSnapshot();
        upsert("k");
        commit(logEndOffset);
        assertThat(read().getLogEndOffset()).isEqualTo(3);
        assertThat(manager.canAcknowledge(3)).isTrue();
        assertThat(manager.canAcknowledge(4)).isFalse();
        runNextAndAssertCaughtUp();
        assertThat(manager.canAcknowledge(4)).isTrue();
        BucketDeletionVectors deletionVectors = read();
        assertThat(deletionVectors.getLakeDeletionVectors())
                .containsOnly(entry("file1", bitmapOf(0)));
        assertThat(deletionVectors.getLogDeletionVector().toArray()).containsExactly(1, 2);
    }

    @Test
    void testReadOfAnotherSnapshotLoadsLatest() throws Exception {
        upsert("a");
        commit(logEndOffset);
        long snapshotId = registerSnapshot("file1", 1, "a");

        assertThatThrownBy(() -> manager.getDeletionVectors(snapshotId))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("on lake snapshot -1, not on " + snapshotId);
        loadScheduler.runNext();
        assertThat(manager.getDeletionVectors(snapshotId).getLogEndOffset()).isEqualTo(1);
        assertThat(loadScheduler.delays).isEmpty();
    }

    @Test
    void testReadOfOlderSnapshot() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        long olderSnapshotId = registerSnapshot("file1", 1, "a");
        registerSnapshot("file2", 2, "a");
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
    void testSnapshotRegisteredDuringLoad() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        long firstSnapshotId = registerSnapshot("file1", 1, "a");
        duringNextLoad =
                () -> {
                    registerSnapshot("file2", 2, "a");
                    manager.requestLoadLatestSnapshot();
                };

        manager.requestLoadLatestSnapshot();
        manager.requestLoadLatestSnapshot();
        assertThat(loadScheduler.delays).containsExactly(0L);
        loadScheduler.runNext();
        runNextAndAssertCaughtUp();
        assertThat(read().getLakeSnapshotId()).isEqualTo(firstSnapshotId);
        assertThat(loadScheduler.delays).containsExactly(0L);
        loadScheduler.runNext();
        assertThat(read().getLakeSnapshotId()).isEqualTo(lakeIndex.latestDelta().getSnapshotId());
        assertThat(loadScheduler.delays).isEmpty();
    }

    /** A failed load keeps the current snapshot and is retried after a growing delay. */
    @Test
    void testFailedLoadIsRetried() throws Exception {
        upsert("a");
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        long snapshotId = registerSnapshot("file1", 1, "a");

        duringNextLoad = FAILURE;
        loadLatestSnapshot();
        assertOneRetryAfter(1000, loadScheduler);
        duringNextLoad = FAILURE;
        loadScheduler.runNext();
        manager.requestLoadLatestSnapshot();
        assertOneRetryAfter(2000, loadScheduler);
        assertThat(manager.getDeletionVectors(-1L).getLogEndOffset()).isEqualTo(1);

        loadScheduler.runNext();
        assertThat(manager.getDeletionVectors(snapshotId).getLogEndOffset()).isEqualTo(1);
        assertThat(loadScheduler.delays).isEmpty();
    }

    /** The pending deletes of an earlier snapshot are gone, so the switch back is refused. */
    @Test
    void testLoadOfEarlierSnapshot() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        registerSnapshot("file1", 1, "a");
        long latestSnapshotId = registerSnapshot("file2", 2, "a");
        loadLatestSnapshot();
        lakeIndex.hideLatestSnapshot();

        assertThatThrownBy(manager::loadLatestSnapshot)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ends at offset 1, before the current one at 2");
        assertThat(read().getLakeSnapshotId()).isEqualTo(latestSnapshotId);
    }

    /** An external compaction adds no changes, so its snapshot ends at the same offset. */
    @Test
    void testLoadOfEarlierSnapshotAtSameOffset() throws Exception {
        upsert("a");
        commit(logEndOffset);
        registerSnapshot("file1", 1, "a");
        long latestSnapshotId = registerSnapshot("compacted", 1, "a");
        loadLatestSnapshot();
        lakeIndex.hideLatestSnapshot();

        assertThatThrownBy(manager::loadLatestSnapshot)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("index with rows");
        assertThat(read().getLakeSnapshotId()).isEqualTo(latestSnapshotId);
    }

    /** A bucket that isn't in the lake doesn't keep the coordinator from dropping old deltas. */
    @Test
    void testCurrentSnapshotDropped() throws Exception {
        registerSnapshot("file1", 0);
        loadLatestSnapshot();
        registerSnapshot("file2", 0);
        lakeIndex.dropOldestSnapshot();
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        long latestSnapshotId = registerSnapshot("file3", 1, "a");

        loadLatestSnapshot();
        runNextAndAssertCaughtUp();
        BucketDeletionVectors deletionVectors = read();
        assertThat(deletionVectors.getLakeSnapshotId()).isEqualTo(latestSnapshotId);
        assertThat(deletionVectors.getLakeDeletionVectors())
                .containsOnly(entry("file3", bitmapOf(0)));
    }

    /** A load that still runs after the KV tablet is dropped leaves no files. */
    @Test
    void testDropDuringLoad() throws Exception {
        upsert("a");
        commit(logEndOffset);
        registerSnapshot("file1", 1, "a");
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
        registerSnapshot("file1", 1, "a");
        loadLatestSnapshot();
        registerSnapshot("file2", 2, "b");
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).containsExactly(0L);

        checkpointScheduler.runNext();
        assertThat(lakeIndex.hasCheckpoint(lakeIndex.latestDelta())).isTrue();
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv."));
        // too small for another one
        registerSnapshot("file3", 2);
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).isEmpty();
    }

    /** The next lake snapshot retries a failed checkpoint. */
    @Test
    void testFailedCheckpointIsRetried() throws Exception {
        upsert("a");
        commit(logEndOffset);
        registerSnapshot("file1", 1, "a");
        loadLatestSnapshot();
        // a file where the store creates the directory of the checkpoints
        FsPath deltaDir = new FsPath(lakeIndex.latestDelta().getManifest()).getParent();
        Files.createFile(new File(deltaDir.toUri().getPath(), "checkpoints").toPath());

        checkpointScheduler.runNext();
        assertThat(tempDir.list()).noneMatch(name -> name.startsWith("kv."));
        assertThat(checkpointScheduler.delays).isEmpty();
        registerSnapshot("file2", 1);
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).containsExactly(0L);
        checkpointScheduler.runNext();
        assertThat(lakeIndex.hasCheckpoint(lakeIndex.latestDelta())).isTrue();
    }

    /** The other checkpoint can be incomplete. */
    @Test
    void testCheckpointAlreadyExists() throws Exception {
        registerSnapshot("file1", 0, "a");
        loadLatestSnapshot();
        lakeIndex.writeEmptyCheckpoint(lakeIndex.latestDelta(), Collections.emptyMap());
        checkpointScheduler.runNext();

        registerSnapshot("file2", 0);
        loadLatestSnapshot();
        assertThat(checkpointScheduler.delays).containsExactly(0L);
    }

    @Test
    void testCheckpointReusesSsts() throws Exception {
        loadAndCheckpointSnapshot("file1", "a");
        assertThat(lakeIndex.sharedSsts()).hasSize(1);
        loadAndCheckpointSnapshot("file2", "b");
        assertThat(lakeIndex.sharedSsts()).hasSize(2);

        // the reused SST stays when the first checkpoint is deleted
        assertThat(lakeIndex.dropSnapshotsBeforeTheLatestCheckpoint()).isEqualTo(1);
        changeLeader();
        loadLatestSnapshot();
        assertThat(DeletionVectorsTestUtils.lookup(manager.positionIndex(), "a", "b"))
                .containsOnly(entry("file1", bitmapOf(0)), entry("file2", bitmapOf(0)));
    }

    /** RocksDB compacts the SSTs after a few snapshots, so later checkpoints have other ones. */
    @Test
    void testCheckpointRetiresCompactedSsts() throws Exception {
        for (int i = 0; i < 10; i++) {
            loadAndCheckpointSnapshot("file" + i, "a");
        }
        lakeIndex.dropSnapshotsBeforeTheLatestCheckpoint();
        try (LocalBucketCheckpoint last = lakeIndex.readCheckpoint(lakeIndex.latestDelta())) {
            assertThat(lakeIndex.sharedSsts())
                    .hasSameSizeAs(last.getLocalDir().list((dir, name) -> name.endsWith(".sst")));
        }
    }

    /** A new leader uploads its own SSTs, so nobody reuses the ones of the old leader. */
    @Test
    void testLeaderChangeRetiresCheckpoint() throws Exception {
        loadAndCheckpointSnapshot("file1", "a");
        String[] oldSsts = lakeIndex.sharedSsts();
        changeLeader();

        loadAndCheckpointSnapshot("file2", "b");
        assertThat(lakeIndex.dropSnapshotsBeforeTheLatestCheckpoint()).isEqualTo(1);
        assertThat(lakeIndex.sharedSsts()).hasSize(2).doesNotContain(oldSsts);
    }

    @Test
    void testStoppingServerSkipsRetirement() throws Exception {
        loadAndCheckpointSnapshot("file1", "a");
        manager.close();
        deletionVectorScheduler.close();
        assertThat(loadScheduler.delays).containsExactly(0L);
        loadScheduler.runNext();

        lakeIndex.store().deleteDelta(lakeIndex.latestDelta().getManifest());
        assertThat(lakeIndex.sharedSsts()).hasSize(1);
    }

    @Test
    void testCloseDuringCheckpoint() throws Exception {
        loadAndCheckpointSnapshot("file1", "a");
        registerSnapshot("file2", 0, "b");
        loadLatestSnapshot();
        TestFileSystem.beforeCreate(path -> manager.close());
        try {
            manager.writeCheckpoint();
        } finally {
            TestFileSystem.beforeCreate(null);
        }
        assertThat(lakeIndex.hasCheckpoint(lakeIndex.latestDelta())).isTrue();
        String[] oldSsts = lakeIndex.sharedSsts();
        changeLeader();

        loadAndCheckpointSnapshot("file3", "c");
        assertThat(lakeIndex.dropSnapshotsBeforeTheLatestCheckpoint()).isEqualTo(2);
        assertThat(lakeIndex.sharedSsts()).hasSize(3).doesNotContain(oldSsts);
    }

    /** The failed attempt could still store its checkpoint, so the next one shares no SSTs. */
    @Test
    void testCheckpointAfterFailedCheckpoint() throws Exception {
        loadAndCheckpointSnapshot("file1", "a");
        registerSnapshot("file2", 0, "b");
        loadLatestSnapshot();
        TestFileSystem.failNextCreates(1);
        manager.writeCheckpoint();
        assertThat(lakeIndex.hasCheckpoint(lakeIndex.latestDelta())).isFalse();

        loadAndCheckpointSnapshot("file3", "c");
        // the one of the first checkpoint, and three new ones
        assertThat(lakeIndex.sharedSsts()).hasSize(4);
    }

    /** Another leader has written a later checkpoint, so the delta of the first one is deleted. */
    @Test
    void testCheckpointOfReplacedLeader() throws Exception {
        loadAndCheckpointSnapshot("file1", "a");
        registerSnapshot("file2", 0, "b");
        loadLatestSnapshot();
        lakeIndex.writeEmptyCheckpoint(lakeIndex.latestDelta(), Collections.emptyMap());
        assertThat(lakeIndex.dropSnapshotsBeforeTheLatestCheckpoint()).isEqualTo(1);

        loadAndCheckpointSnapshot("file3", "c");
        changeLeader();
        loadLatestSnapshot();
        assertThat(DeletionVectorsTestUtils.lookup(manager.positionIndex(), "a", "b", "c"))
                .containsOnlyKeys("file1", "file2", "file3");
    }

    /** A new leader applies nothing, and serves no reads, until its pending deletes are rebuilt. */
    @Test
    void testNewLeaderWaitsForRebuild() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        changeLeader();

        upsert("a");
        commit(logEndOffset);
        runAllTasks();
        assertThat(manager.appliedEndOffset()).isZero();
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
        assertThat(read().getLogDeletionVector().toArray()).containsExactly(0, 1);
    }

    @Test
    void testNoRebuildIfLakeHasAllChanges() throws Exception {
        upsert("a");
        upsert("a");
        commit(logEndOffset);
        registerSnapshot("file1", 2, "a");
        changeLeader();

        loadLatestSnapshot();
        assertThat(rebuildScheduler.delays).isEmpty();
        BucketDeletionVectors deletionVectors = read();
        assertThat(deletionVectors.getLogEndOffset()).isEqualTo(2);
        assertThat(deletionVectors.getLakeDeletionVectors()).isEmpty();
        assertThat(deletionVectors.getLogDeletionVector().toArray()).isEmpty();
    }

    /** Another snapshot can come during a rebuild, which then writes more than is needed. */
    @Test
    void testLoadDuringRebuild() throws Exception {
        upsert("a");
        upsert("a");
        upsert("b");
        upsert("a");
        upsert("b");
        commit(logEndOffset);
        registerSnapshot("file1", 1, "a");
        changeLeader();
        loadLatestSnapshot();
        duringNextRebuild =
                () -> {
                    registerSnapshot("file2", 3, "a", "b");
                    loadLatestSnapshot();
                };

        rebuildScheduler.runNext();
        assertThat(rebuildScheduler.delays).isEmpty();
        runNextAndAssertCaughtUp();
        // the last change of each key supersedes its row in the lake
        BucketDeletionVectors deletionVectors = read();
        assertThat(deletionVectors.getLakeDeletionVectors())
                .containsOnly(entry("file2", bitmapOf(0, 1)));
        assertThat(deletionVectors.getLogDeletionVector().toArray()).isEmpty();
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
        assertThat(read().getLogDeletionVector().toArray()).containsExactly(0);
        assertThat(rebuildScheduler.delays).isEmpty();
    }

    /** A rebuild that still runs after the KV tablet is dropped leaves no files. */
    @Test
    void testDropDuringRebuild() throws Exception {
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
        registerSnapshot("file1", 1, "a");
        loadLatestSnapshot();
        checkpointScheduler.runNext();
        assertThat(manager.appliedEndOffset()).isZero();
        assertThat(scheduler.delays).isEmpty();
        assertThat(loadScheduler.delays).isEmpty();
        assertThatThrownBy(this::read).isInstanceOf(NotLeaderOrFollowerException.class);
    }

    /** Asserts that one task is scheduled, after {@code delayMs} give or take the 20% jitter. */
    private static void assertOneRetryAfter(long delayMs, ManualScheduler scheduler) {
        assertThat(scheduler.delays).hasSize(1);
        assertThat(scheduler.delays.get(0)).isBetween(delayMs * 8 / 10, delayMs * 12 / 10);
    }

    /** Registers a lake snapshot with one new data file, which has the rows of {@code keys}. */
    private long registerSnapshot(String dataFile, long readableOffset, String... keys) {
        return registerSnapshot(dataFile, readableOffset, rowsOf(keys));
    }

    /** Registers a lake snapshot like {@link #registerSnapshot}, and loads and checkpoints it. */
    private void loadAndCheckpointSnapshot(String dataFile, String... keys) throws Exception {
        registerSnapshot(dataFile, 0, keys);
        loadLatestSnapshot();
        manager.writeCheckpoint();
        assertThat(lakeIndex.hasCheckpoint(lakeIndex.latestDelta())).isTrue();
    }

    /** Returns the positions of {@code keys} in a data file that has their rows in this order. */
    private static TreeMap<String, FilePos> rowsOf(String... keys) {
        TreeMap<String, FilePos> rows = new TreeMap<>();
        for (String key : keys) {
            rows.put(key, new FilePos(0, rows.size()));
        }
        return rows;
    }
}
