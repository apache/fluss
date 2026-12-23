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

package org.apache.fluss.server.index;

import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.createLogRecords;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.localLogReader;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.table;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Exercises real WAL decoding, scheduling and buffer ownership with a controlled sender. */
class IndexReplicatorAndSchedulerTest {
    private static final int INDEX_BUCKETS = 4;
    private static final int PAGE = IndexBufferBudget.PAGE_SIZE;
    private final ManualClock clock = new ManualClock();
    private IndexReplicationCoordinator coordinator = new IndexReplicationCoordinator(1);
    private final List<IndexReplicator> replicators = new ArrayList<>();
    private IndexWorkerScheduler worker = newWorker();
    private int reads;
    private int progressUpdates;

    private IndexWorkerScheduler newWorker() {
        return new IndexWorkerScheduler(
                coordinator, clock, TimeUnit.MILLISECONDS.toNanos(50), () -> {});
    }

    private IndexSendBuffer buffer = new IndexSendBuffer(4 * PAGE);
    private int targetBytes = 8192;
    private final TableInfo main = table(1);

    @AfterEach
    void close() {
        replicators.forEach(IndexReplicator::close);
    }

    @Test
    void testProtectedWaitKeepsReadAndRearmsAfterPartialRelease() throws Exception {
        AtomicInteger wakes = new AtomicInteger();
        buffer.budget().setCapacityListener(wakes::incrementAndGet);
        IndexReplicator replicator =
                start(Collections.singletonList(batch(0, 1, 2, 3, 4, 5, 6, 7, 8)), 0);
        try (IndexBufferBudget.Reservation first = buffer.budget().newReservation();
                IndexBufferBudget.Reservation second = buffer.budget().newReservation()) {
            first.allocatePage(128);
            second.allocatePage(3 * PAGE - 128);
            poll();
            int before = wakes.get();
            first.close();
            assertThat(wakes.get()).isGreaterThan(before);
            before = wakes.get();
            assertThat(worker.poll()).isFalse();
            second.close();
            assertThat(wakes.get()).isGreaterThan(before);
            poll();
            assertThat(reads).isEqualTo(1);
            assertThat(buffer.budget().reservedBytes()).isGreaterThan(PAGE);
            ack(2L);
            worker.poll();
            assertThat(replicator.getAllIndexAckedOffset()).isEqualTo(8);
        }
    }

    @Test
    void testAsyncAckReturnsDuringSyncReadAndProgressWaitsForPoll() throws Exception {
        List<LogRecordBatch> wal = Arrays.asList(batch(0, 1), batch(1, 2));
        IndexSourceReader.LocalLogSource read =
                (offset, limit) -> {
                    if (offset == 1 && ++reads == 1) {
                        CompletableFuture<Void> callback = CompletableFuture.runAsync(() -> ack(3));
                        waitUntil(callback::isDone, Duration.ofSeconds(5), "ACK timed out");
                        callback.join();
                    }
                    return Collections.singletonList(wal.get((int) offset));
                };
        IndexReplicator replicator = register(localLogReader(2, read), 0, 1);
        poll();
        ack(2);
        poll();
        assertThat(replicator.getAllIndexAckedOffset()).isZero();
        ack(2);
        poll();
        assertThat(replicator.getSyncIndexAckedOffset()).isEqualTo(2L);
        assertThat(replicator.getAllIndexAckedOffset()).isOne();
        ack(3);
        worker.poll();
        assertThat(replicator.getAllIndexAckedOffset()).isEqualTo(2L);
    }

    @Test
    void testOptionalCapacityMissLeavesSyncPublishedAndAsyncGetsNextTurn() throws Exception {
        targetBytes = 1;
        buffer = new IndexSendBuffer(PAGE);
        IndexReplicator replicator = start(Arrays.asList(batch(0, 1), batch(1, 2)), 0, 1);
        poll();
        ack(2);
        poll();
        assertThat(replicator.getSyncIndexAckedOffset()).isOne();
        assertThat(replicator.getAllIndexAckedOffset()).isZero();
        ack(3);
        worker.poll();
        assertThat(replicator.getAllIndexAckedOffset()).isOne();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFailedAsyncReadYieldsToSyncAfterBackoffOrRetirement(boolean retire) throws Exception {
        buffer = new IndexSendBuffer(PAGE);
        List<LogRecordBatch> wal = Arrays.asList(batch(0, 1), batch(1, 2));
        IndexSourceReader.LocalLogSource read =
                (offset, limit) -> {
                    if (offset == 0 && ++reads == 2) {
                        throw new IOException("Failed to reread offset 0");
                    }
                    return Collections.singletonList(wal.get((int) offset));
                };
        IndexReplicator replicator = register(localLogReader(2, read), 0, 1);
        poll();
        ack(2);
        poll(); // ASYNC rereads offset 0 because only the SYNC window fit in the buffer.
        assertThat(worker.poll()).isFalse();
        if (retire) {
            replicator.retainIndexes(Collections.singleton("sync"));
            poll();
            ack(2);
            worker.poll();
            assertThat(replicator.getAllIndexAckedOffset()).isEqualTo(2L);
            return;
        }
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        poll();
        ack(2);
        poll();
        assertThat(replicator.getSyncIndexAckedOffset()).isEqualTo(2L);
        assertThat(replicator.getAllIndexAckedOffset()).isZero();

        ack(3);
        worker.poll();
        assertThat(replicator.getAllIndexAckedOffset()).isOne();
    }

    @Test
    void testOversizedSingleBatchNeverSkipped() throws Exception {
        buffer = new IndexSendBuffer(PAGE);
        IndexReplicator replicator =
                start(Collections.singletonList(batch(0, 1, 2, 3, 4, 5, 6, 7, 8)), 0);
        poll();
        assertThat(worker.poll()).isFalse();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        poll();
        assertThat(reads).isEqualTo(2);
        assertThat(buffer.budget().reservedBytes()).isZero();
        assertThat(replicator.getAllIndexAckedOffset()).isZero();
    }

    private IndexReplicator idleReplicator(int id, LongSupplier hw) throws Exception {
        LogRecordBatch row = batch(0, (Integer) null);
        return register(
                new IndexSourceReader(
                        new TableBucket(9L, id),
                        hw,
                        () -> 0,
                        (offset, bytes) -> Collections.singletonList(row),
                        () -> {
                            throw new AssertionError();
                        },
                        Runnable::run,
                        new IndexSourceReader.RemoteSessions(1)),
                0);
    }

    @Test
    void testIdleReplicatorsStayAsleepUntilHighWatermarkAdvances() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        AtomicInteger highWatermark = new AtomicInteger();
        IndexReplicator idle = idleReplicator(0, highWatermark::get);
        for (int id = 1; id <= 100; id++) {
            idleReplicator(
                    id,
                    () -> {
                        checks.incrementAndGet();
                        return 0;
                    });
        }
        register(reader(new TableBucket(1L, 0), new ArrayList<>(), 8), 0);
        poll();
        checks.set(0);
        for (int turn = 0; turn < 5; turn++) {
            clock.advanceTime(1, TimeUnit.SECONDS);
            poll();
        }
        highWatermark.incrementAndGet();
        idle.onHighWatermarkAdvanced();
        poll();
        poll();
        assertThat(idle.getAllIndexAckedOffset()).isOne();
        assertThat(checks.get()).isZero();
    }

    @Test
    void testWakeupDuringIdlePollIsRetained() throws Exception {
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        AtomicInteger hw = new AtomicInteger(-1);
        IndexReplicator replicator =
                idleReplicator(
                        0,
                        () -> {
                            int value = hw.get();
                            if (value == 0) {
                                entered.complete(null);
                                release.join();
                            }
                            return Math.max(0, value);
                        });
        hw.set(0);
        FutureTask<Boolean> polling = new FutureTask<>(worker::poll);
        new Thread(polling).start();
        try {
            entered.get(5, TimeUnit.SECONDS);
            hw.set(1);
            replicator.onHighWatermarkAdvanced();
        } finally {
            release.complete(null);
        }
        assertThat(polling.get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(worker.hasPendingEvents()).isTrue();
        poll();
    }

    @Test
    void testRetainIndexesReleasesReadBlockedByDroppedIndex() throws Exception {
        buffer = new IndexSendBuffer(PAGE);
        targetBytes = 1;
        IndexReplicator replicator = start(Arrays.asList(batch(0, 1), batch(1, 2)), 0, 2);
        poll();
        assertThat(coordinator.isCapacityContended()).isTrue();

        replicator.retainIndexes(Collections.singleton("sync"));
        assertThat(coordinator.isCapacityContended()).isFalse();
        ack(2);
        poll();
        assertThat(reads).isEqualTo(2);
        ack(2);
        worker.poll();
        assertThat(replicator.getAllIndexAckedOffset()).isEqualTo(2L);
    }

    @Test
    void testRetainHealthySyncIndex() throws Exception {
        IndexReplicator replicator = start(Collections.singletonList(batch(0, 1)), 0, 2);
        poll();
        ack(2);
        worker.poll();
        IndexReplicator.IndexReplicationState stalled = replicator.indexes.get(1);
        assertThat(stalled.inFlightWindow).isNotNull();
        assertThat(buffer.budget().reservedBytes()).isPositive();
        assertThat(replicator.getSyncIndexAckedOffset()).isZero();
        IndexReplicator.IndexProgress progress =
                replicator.retainIndexes(Collections.singleton("sync"));
        assertThat(progress.syncAckedOffset()).isOne();
        assertThat(replicator.getSyncIndexAckedOffset()).isOne();
        assertThat(stalled.inFlightWindow).isNull();
        assertThat(stalled.metrics.group().isClosed()).isTrue();
        assertThat(buffer.budget().reservedBytes()).isZero();
    }

    @Test
    void testCloseFencesQueuedAndLateAcksAcrossReplacement() throws Exception {
        List<LogRecordBatch> wal = Collections.singletonList(batch(0, 1));
        IndexReplicator old = start(wal, 0, 1);
        poll();
        ack(2);
        IndexBatch late = claim(3);
        old.close();
        buffer.completeClaimedBatch(late);
        late.window.onBatchAcked();
        IndexReplicator replacement = start(wal, 0);
        worker.markReady(old);
        poll();
        assertThat(progressUpdates).isZero();
        ack(2);
        worker.poll();
        assertThat(progressUpdates).isOne();
        assertThat(replacement.getAllIndexAckedOffset()).isOne();
    }

    @Test
    void testIdleWorkerSweepsBackoffOnlyAtTimerInterval() throws Exception {
        clock.advanceTime(1, TimeUnit.SECONDS);
        worker = newWorker();
        AtomicInteger checks = new AtomicInteger();
        IndexReplicator retry =
                idleReplicator(
                        0,
                        () -> {
                            checks.incrementAndGet();
                            return 1;
                        });
        retry.indexes.get(0).retry.onFailure();
        assertThat(worker.poll()).isFalse();
        checks.set(0);
        clock.advanceTime(49, TimeUnit.MILLISECONDS);
        assertThat(worker.poll()).isFalse();
        assertThat(worker.poll()).isFalse();
        assertThat(checks.get()).isZero();
        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        assertThat(worker.poll()).isFalse();
        assertThat(checks.get()).isOne();
        clock.advanceTime(50, TimeUnit.MILLISECONDS);
        poll();
        assertThat(retry.getAllIndexAckedOffset()).isOne();
    }

    @Test
    void testStalledWindowYieldsBudgetAndReplaysFromLastAck() throws Exception {
        buffer = new IndexSendBuffer(PAGE);
        buffer.budget().setCapacityListener(worker::onCapacityAvailable);
        LogRecordBatch row = batch(0, 1);
        IndexReplicator stalled = start(Collections.singletonList(row), 0);
        poll();
        assertThat(buffer.scheduleRetry(claim(2))).isTrue();
        stalled.wakeup();
        IndexReplicator healthy =
                register(
                        localLogReader(
                                new TableBucket(10L, 0),
                                1,
                                (offset, limit) -> Collections.singletonList(row)),
                        0);
        assertThat(worker.poll()).isFalse();
        clock.advanceTime(10001, TimeUnit.MILLISECONDS);
        assertThat(worker.poll()).isFalse();
        assertThat(worker.hasPendingEvents()).isTrue();
        poll();
        ack(11);
        worker.poll();
        assertThat(healthy.getAllIndexAckedOffset()).isOne();
        assertThat(stalled.getAllIndexAckedOffset()).isZero();
        clock.advanceTime(101, TimeUnit.MILLISECONDS);
        poll();
        ack(2);
        worker.poll();
        assertThat(stalled.getAllIndexAckedOffset()).isOne();
        assertThat(reads).isEqualTo(2);
        assertThat(buffer.budget().reservedBytes()).isZero();
    }

    @Test
    void testTableThenBucketRotation() throws Exception {
        List<TableBucket> reads = new ArrayList<>();
        TableBucket first = new TableBucket(1L, 0);
        TableBucket second = new TableBucket(1L, 1);
        TableBucket other = new TableBucket(8L, 0);
        for (TableBucket bucket : Arrays.asList(first, second, other)) {
            register(reader(bucket, reads, 2), 0);
        }
        for (int turn = 0; turn < 6; turn++) {
            poll();
        }
        assertThat(reads).containsExactly(first, other, second, other, first, second);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testHealthyTurnsDoNotStarveRetriesAcrossTables(boolean sameReplicator) throws Exception {
        List<TableBucket> reads = new ArrayList<>();
        TableBucket failed = new TableBucket(8L, 0);
        TableBucket recovered = new TableBucket(1L, 1);
        TableBucket healthy = new TableBucket(1L, 0);
        IndexSourceReader unavailable =
                localLogReader(
                        failed,
                        1,
                        (offset, bytes) -> {
                            reads.add(failed);
                            throw new IOException("unavailable");
                        });
        register(unavailable, 0).indexes.get(0).retry.onFailure();
        IndexReplicator retrying;
        if (sameReplicator) {
            retrying = register(reader(healthy, reads, 6), 0, 1);
            retrying.indexes.get(1).retry.onFailure();
        } else {
            retrying = register(reader(recovered, reads, 1), 0);
            retrying.indexes.get(0).retry.onFailure();
            register(reader(healthy, reads, 6), 0);
        }
        for (int turn = 0; turn < 6; turn++) {
            // Both retries are due even when the unavailable source bucket keeps failing.
            clock.advanceTime(10, TimeUnit.SECONDS);
            poll();
        }
        assertThat(reads).containsSubsequence(healthy, failed, healthy);
        assertThat(retrying.getAllIndexAckedOffset()).isPositive();
    }

    private IndexSourceReader reader(TableBucket bucket, List<TableBucket> reads, int batches)
            throws Exception {
        List<LogRecordBatch> wal = new ArrayList<>();
        for (int i = 0; i < batches; i++) {
            wal.add(batch(i, (Integer) null));
        }
        return localLogReader(
                bucket,
                wal.size(),
                (offset, bytes) -> {
                    reads.add(bucket);
                    return Collections.singletonList(wal.get((int) offset));
                });
    }

    @Test
    void testRemoteReadsHoldNodeAdmissionAcrossWorkersUntilRetired() {
        coordinator = new IndexReplicationCoordinator(2);
        worker = newWorker();
        IndexWorkerScheduler other = newWorker();
        List<Runnable> submitted = new ArrayList<>();
        for (int number = 0; number < 3; number++) {
            IndexSourceReader reader =
                    new IndexSourceReader(
                            new TableBucket(1L, number),
                            () -> 2,
                            () -> 2,
                            (offset, bytes) -> {
                                throw new AssertionError();
                            },
                            () -> {
                                throw new AssertionError();
                            },
                            submitted::add,
                            new IndexSourceReader.RemoteSessions(1));
            register(number == 1 ? other : worker, reader, 0);
        }
        poll();
        assertThat(other.poll()).isTrue();
        assertThat(worker.poll()).isFalse();
        assertThat(submitted).hasSize(2);
        replicators.get(1).close();
        poll();
        assertThat(submitted).hasSize(3);
    }

    private IndexBatch claim(long table) {
        for (int id = 0; id < INDEX_BUCKETS; id++) {
            IndexBatch batch = buffer.tryClaimHead(new TableBucket(table, id));
            if (batch != null) {
                return batch;
            }
        }
        throw new AssertionError("No ready bucket for table " + table);
    }

    private void poll() {
        assertThat(worker.poll()).isTrue();
    }

    private LogRecordBatch batch(long start, Integer... values) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (Integer value : values) {
            rows.add(new Object[] {1, value});
        }
        return createLogRecords(
                        start,
                        main.getRowType(),
                        Collections.nCopies(values.length, ChangeType.INSERT),
                        rows)
                .batchIterator()
                .next();
    }

    private IndexReplicator start(List<LogRecordBatch> batches, int... indexes) {
        long end = batches.get(batches.size() - 1).nextLogOffset();
        return register(
                localLogReader(
                        end,
                        (offset, limit) -> {
                            reads++;
                            return batches.subList((int) offset, batches.size());
                        }),
                indexes);
    }

    private IndexReplicator register(IndexSourceReader reader, int... indexes) {
        return register(worker, reader, indexes);
    }

    private IndexReplicator register(
            IndexWorkerScheduler ownerWorker, IndexSourceReader reader, int... indexes) {
        long tableId = reader.tableBucket().getTableId();
        TableInfo owner = table(tableId);
        List<IndexReplicationEncoder> encoders = new ArrayList<>();
        TableMetricGroup table = IndexReplicationTestUtils.createTableMetrics();
        Map<String, IndexReplicationMetricGroup.Source> metrics = new HashMap<>();
        for (int position : indexes) {
            Schema.Index index =
                    position == 2
                            ? Schema.newBuilder()
                                    .fromSchema(main.getSchema())
                                    .index("second", "id", "v")
                                    .build()
                                    .getIndexes()
                                    .get(2)
                            : main.getSchema().getIndexes().get(position);
            metrics.put(
                    index.getIndexName(),
                    table.addIndexReplicationSource(index, clock, reader::highWatermark, 0));
            encoders.add(
                    new IndexReplicationEncoder(
                            index,
                            owner,
                            reader.tableBucket(),
                            IndexTableInfo.derive(
                                    owner,
                                    index,
                                    tableId + 1 + position,
                                    INDEX_BUCKETS,
                                    Collections.emptyMap(),
                                    null)));
        }
        AtomicReference<IndexReplicator> ref = new AtomicReference<>();
        IndexReplicator replicator =
                new IndexReplicator(
                        reader,
                        encoders,
                        metrics,
                        table::removeIndexReplicationSource,
                        buffer,
                        LogRecordReadContext.createIndexedReadContext(main.getRowType(), 1, null),
                        0,
                        targetBytes,
                        (sync, all) -> progressUpdates++,
                        coordinator,
                        () -> ownerWorker.markReady(ref.get()),
                        new ExponentialBackoff(100, 2, 10000, 0),
                        clock,
                        () -> {},
                        65536,
                        () -> ownerWorker.unregister(ref.get()));
        ref.set(replicator);
        replicators.add(replicator);
        ownerWorker.register(replicator);
        return replicator;
    }

    private void ack(long table) {
        boolean found = false;
        for (int id = 0; id < INDEX_BUCKETS; id++) {
            IndexBatch batch = buffer.tryClaimHead(new TableBucket(table, id));
            if (batch != null) {
                assertThat(buffer.completeClaimedBatch(batch)).isTrue();
                batch.window.onBatchAcked();
                found = true;
            }
        }
        assertThat(found).isTrue();
    }
}
