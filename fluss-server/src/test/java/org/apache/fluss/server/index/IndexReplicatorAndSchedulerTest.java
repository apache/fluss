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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.createLogRecords;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.lagGauge;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.table;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Exercises real WAL decoding, scheduling and buffer ownership with a controlled sender. */
class IndexReplicatorAndSchedulerTest {
    private static final int INDEX_BUCKETS = 4;
    private static final int PAGE = IndexSendBuffer.PAGE_SIZE;
    private final ManualClock clock = new ManualClock();
    private IndexReplicationScheduler scheduler = new IndexReplicationScheduler(1);
    private final List<IndexReplicator> sources = new ArrayList<>();
    private final List<Integer> limits = new ArrayList<>();
    private final List<TableBucket> wakeups = new ArrayList<>();
    private IndexSendBuffer buffer = new IndexSendBuffer(4 * PAGE);
    private int targetBytes = 8192;
    private final TableInfo main = table(1);

    @AfterEach
    void close() {
        sources.forEach(IndexReplicator::close);
    }

    @Test
    void testProtectedWaitKeepsReadAndRearmsAfterPartialRelease() throws Exception {
        AtomicInteger wakes = new AtomicInteger();
        buffer.setCapacityListener(wakes::incrementAndGet);
        IndexReplicator source =
                start(Collections.singletonList(batch(0, 1, 2, 3, 4, 5, 6, 7, 8)), 0);
        try (IndexSendBuffer.Reservation first = buffer.newReservation();
                IndexSendBuffer.Reservation second = buffer.newReservation()) {
            first.allocatePage(128);
            second.allocatePage(3 * PAGE - 128);
            poll();
            int before = wakes.get();
            first.close();
            assertThat(wakes.get()).isGreaterThan(before);
            before = wakes.get();
            assertThat(scheduler.poll(0)).isFalse();
            second.close();
            assertThat(wakes.get()).isGreaterThan(before);
            poll();
            assertThat(limits).hasSize(1);
            assertThat(buffer.reservedBytes()).isGreaterThan(PAGE);
            ack(2L);
            assertThat(source.getAllIndexAckedOffset()).isEqualTo(8);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCapacityWaitPreservesRetryTurn(boolean earnAnotherRetryTurn) throws Exception {
        scheduler = new IndexReplicationScheduler(2);
        List<TableBucket> reads = new ArrayList<>();
        IndexReplicator blocked = start(Collections.singletonList(batch(0, 1)), 0);
        IndexReplicator next = register(reader(new TableBucket(1L, 1), reads, 1), 0);
        TableBucket healthy = new TableBucket(1L, 2);
        register(reader(healthy, reads, 3), 0);
        blocked.indexes.get(0).retry.onFailure();
        next.indexes.get(0).retry.onFailure();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);

        try (IndexSendBuffer.Reservation occupied = buffer.newReservation()) {
            occupied.allocatePage(4 * PAGE - 1);
            poll(); // A healthy read earns a retry turn.
            poll(); // The retry consumes its turn but cannot allocate a page.
            assertThat(limits).hasSize(1);
            assertThat(reads).containsExactly(healthy);
            if (earnAnotherRetryTurn) {
                poll();
                assertThat(reads).containsExactly(healthy, healthy);
            }
        }

        poll(); // Resuming the blocked retry neither earns nor consumes a turn.
        ack(2);
        assertThat(blocked.getAllIndexAckedOffset()).isOne();
        assertThat(limits).hasSize(1);
        poll();
        assertThat(reads).endsWith(earnAnotherRetryTurn ? next.sourceBucket() : healthy);
        assertThat(next.getAllIndexAckedOffset()).isEqualTo(earnAnotherRetryTurn ? 1L : 0L);
    }

    @Test
    void testPendingRetryResumesWithoutAnotherRead() throws Exception {
        IndexReplicator source = start(Collections.singletonList(batch(0, 1)), 0);
        source.indexes.get(0).retry.onFailure();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        try (IndexSendBuffer.Reservation occupied = buffer.newReservation()) {
            occupied.allocatePage(4 * PAGE - 1);
            assertThat(source.poll(true)).isEqualTo(IndexReplicator.PollResult.RETRY_STARTED);
            assertThat(source.poll(false)).isEqualTo(IndexReplicator.PollResult.IDLE);
        }
        assertThat(source.poll(false)).isEqualTo(IndexReplicator.PollResult.RETRY_RESUMED);
        assertThat(limits).hasSize(1);
        ack(2);
        assertThat(source.getAllIndexAckedOffset()).isOne();
    }

    @Test
    void testPartialBuildWaitsForItsOwnCapacityTurnAcrossWorkers() throws Exception {
        scheduler = new IndexReplicationScheduler(2);
        buffer = new IndexSendBuffer(2 * PAGE);
        LogRecordBatch batch = batch(0, 1);
        IndexReplicator first =
                register(
                        IndexReplicationTestUtils.localLogReader(
                                new TableBucket(10L, 0),
                                1,
                                (offset, bytes) -> Collections.singletonList(batch)),
                        0);
        IndexReplicator second = start(Collections.singletonList(batch), 0, 2);
        scheduler.unregister(0, second);
        scheduler.register(1, second);

        try (IndexSendBuffer.Reservation occupied = buffer.newReservation()) {
            occupied.allocatePage(2 * PAGE - 1);
            poll();
        }
        // Worker 0 has the next turn but hasn't yet protected it. Worker 1 can build one index.
        try (IndexSendBuffer.Reservation occupied = buffer.newReservation()) {
            occupied.allocatePage(PAGE);
            assertThat(scheduler.poll(1)).isTrue();
            ack(2);
            assertThat(second.getAllIndexAckedOffset()).isZero();
            assertThat(scheduler.poll(1)).isFalse();
            assertThat(buffer.reservedBytes()).isEqualTo(PAGE);
        }

        poll();
        ack(11);
        assertThat(first.getAllIndexAckedOffset()).isOne();
        assertThat(scheduler.poll(1)).isTrue();
        ack(4);
        assertThat(second.getAllIndexAckedOffset()).isOne();
        assertThat(limits).hasSize(1);
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testPromotedIndexUsesReleasedCapacityWithoutBackoff() throws Exception {
        buffer = new IndexSendBuffer(2 * PAGE);
        IndexReplicator source = start(Collections.singletonList(batch(0, 1)), 0, 2);
        try (IndexSendBuffer.Reservation occupied = buffer.newReservation()) {
            occupied.allocatePage(2 * PAGE - 1);
            poll();
            assertThat(scheduler.poll(0)).isFalse();
        }

        poll();
        poll();
        assertThat(limits).hasSize(1);
        ack(2);
        assertThat(lagGauge(source.indexes.get(0).metrics.group()).getValue()).isEqualTo(0L);
        assertThat(lagGauge(source.indexes.get(1).metrics.group()).getValue()).isEqualTo(1L);
        ack(4);
        assertThat(source.getSyncIndexAckedOffset()).isOne();
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testAlignedReuseAndCommonCoverage() throws Exception {
        long syncIndex = 2L;
        long asyncIndex = 3L;
        long secondSyncIndex = 4L;
        targetBytes = 1;
        IndexReplicator source =
                start(Arrays.asList(batch(0, 1), batch(1, 2), batch(2, 3)), 0, 1, 2);
        poll();
        assertThat(limits).containsExactly(1);
        ack(asyncIndex);
        ack(syncIndex);
        poll();
        ack(syncIndex);
        assertThat(source.getSyncIndexAckedOffset()).isZero();
        assertThat(scheduler.poll(0)).isFalse();
        ack(secondSyncIndex);
        assertThat(source.getSyncIndexAckedOffset()).isOne();
        poll();
        ack(secondSyncIndex);
        // ASYNC indexes can reuse only an aligned SYNC read.
        poll();
        ack(asyncIndex);
        assertThat(source.getAllIndexAckedOffset()).isEqualTo(2);
    }

    @Test
    void testSyncBuildDoesNotWaitForAsyncAckCallback() throws Exception {
        List<LogRecordBatch> wal = Arrays.asList(batch(0, 1), batch(1, 2));
        CompletableFuture<IndexReplicationWindow> asyncAck = new CompletableFuture<>();
        CompletableFuture<Void> callback =
                asyncAck.thenAcceptAsync(IndexReplicationWindow::onBatchAcked);
        IndexReplicator source =
                register(
                        IndexReplicationTestUtils.localLogReader(
                                2,
                                (offset, limit) -> {
                                    if (offset == 1 && !asyncAck.isDone()) {
                                        IndexBatch async = claim(3);
                                        assertThat(buffer.removeClaimedBatch(async)).isTrue();
                                        // The read holds the source lock, so the ACK cannot publish
                                        // progress yet.
                                        asyncAck.complete(async.window);
                                        waitUntil(
                                                () -> !async.window.acceptsBatches(),
                                                Duration.ofSeconds(5),
                                                "Missing ASYNC ACK");
                                    }
                                    return Collections.singletonList(wal.get((int) offset));
                                }),
                        0,
                        1);
        poll();
        ack(2);
        poll();
        callback.get(5, TimeUnit.SECONDS);
        ack(2);
        assertThat(source.getSyncIndexAckedOffset()).isEqualTo(2L);
        assertThat(source.getAllIndexAckedOffset()).isOne();
        poll();
        ack(3);
        assertThat(source.getAllIndexAckedOffset()).isEqualTo(2L);
    }

    @Test
    void testOptionalCapacityMissLeavesSyncPublishedAndAsyncGetsNextTurn() throws Exception {
        targetBytes = 1;
        buffer = new IndexSendBuffer(PAGE);
        IndexReplicator source = start(Arrays.asList(batch(0, 1), batch(1, 2)), 0, 1);
        poll();
        ack(2);
        assertThat(source.getSyncIndexAckedOffset()).isOne();
        assertThat(source.getAllIndexAckedOffset()).isZero();
        poll();
        ack(3);
        assertThat(source.getAllIndexAckedOffset()).isOne();
    }

    @Test
    void testSourceRetryClearsOnDecodeWhileAsyncStillFailed() throws Exception {
        LogRecordBatch first = batch(0, 1);
        LogRecordBatch second = batch(1, 2);
        AtomicInteger calls = new AtomicInteger();
        IndexReplicator source =
                register(
                        IndexReplicationTestUtils.localLogReader(
                                2,
                                (offset, limit) -> {
                                    if (calls.incrementAndGet() == 2) {
                                        throw new IOException("read failed");
                                    }
                                    return Collections.singletonList(offset == 0 ? first : second);
                                }),
                        0,
                        1);
        poll();
        ack(2);
        IndexBatch failed = claim(3);
        buffer.scheduleRetry(failed);
        poll();
        assertThat(source.sourceRetry.hasFailure()).isTrue();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        poll();
        assertThat(source.sourceRetry.hasFailure()).isFalse();
        ack(2);
        assertThat(source.getSyncIndexAckedOffset()).isEqualTo(2);
        assertThat(source.getAllIndexAckedOffset()).isZero();
    }

    @Test
    void testYieldRebuildsSameRangeAndFencesLateAck() throws Exception {
        targetBytes = 1;
        IndexReplicator source = start(Arrays.asList(batch(0, 1), batch(1, 2)), 0);
        poll();
        IndexBatch original = claim(2);
        buffer.scheduleRetry(original);
        clock.advanceTime(9900, TimeUnit.MILLISECONDS);
        assertThat(scheduler.poll(0)).isFalse();
        assertThat(buffer.reservedBytes()).isEqualTo(PAGE);
        buffer.scheduleRetry(claim(2));
        assertThat(scheduler.poll(0)).isFalse();
        assertThat(buffer.reservedBytes()).isZero();
        assertThat(source.indexes.get(0).retryWindowEndOffset).isOne();
        clock.advanceTime(199, TimeUnit.MILLISECONDS);
        assertThat(scheduler.poll(0)).isFalse();
        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        poll();
        original.window.onBatchAcked();
        assertThat(source.getAllIndexAckedOffset()).isZero();
        ack(2);
        assertThat(source.getAllIndexAckedOffset()).isOne();
        poll();
        ack(2);
        assertThat(source.getAllIndexAckedOffset()).isEqualTo(2);
    }

    @Test
    void testOversizedSingleBatchNeverSkipped() throws Exception {
        buffer = new IndexSendBuffer(PAGE);
        IndexReplicator source =
                start(Collections.singletonList(batch(0, 1, 2, 3, 4, 5, 6, 7, 8)), 0);
        poll();
        assertThat(scheduler.poll(0)).isFalse();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        poll();
        assertThat(limits).hasSize(2);
        assertThat(buffer.reservedBytes()).isZero();
        assertThat(source.getAllIndexAckedOffset()).isZero();
    }

    @Test
    void testShrinkAndRegrowAcrossEmptyAndLocallyClippedReads() throws Exception {
        buffer = new IndexSendBuffer(2 * PAGE);
        List<LogRecordBatch> batches = new ArrayList<>();
        for (int offset = 0; offset < 4; offset++) {
            batches.add(batch(offset, (Integer) null));
        }
        for (int offset = 4; offset < 12; offset++) {
            batches.add(batch(offset, offset - 3));
        }
        IndexReplicator source =
                register(
                        IndexReplicationTestUtils.localLogReader(
                                12,
                                (offset, limit) -> {
                                    limits.add(limit);
                                    return limits.size() == 1
                                            ? batches
                                            : Collections.singletonList(batches.get((int) offset));
                                }),
                        0);
        poll();
        assertThat(source.getAllIndexAckedOffset()).isZero();
        for (int count = 0; count < 5; count++) {
            poll();
        }
        assertThat(limits.get(1)).isLessThan(targetBytes);
        assertThat(limits.get(2)).isEqualTo(2 * limits.get(1));
        ack(2);
        poll();
        assertThat(limits.get(6)).isEqualTo(Math.min(targetBytes, 2 * limits.get(5)));
    }

    @Test
    void testIdleSourcesAreScannedOnceAndResumeOnNewWal() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        AtomicInteger end = new AtomicInteger();
        LogRecordBatch batch = batch(0, (Integer) null);
        IndexSourceReader reader =
                new IndexSourceReader(
                        new TableBucket(1L, 0),
                        () -> {
                            checks.incrementAndGet();
                            return end.get();
                        },
                        () -> 0,
                        (offset, bytes) -> Collections.singletonList(batch),
                        () -> {
                            throw new AssertionError();
                        },
                        Runnable::run,
                        new IndexSourceReader.RemoteSessions(1));
        IndexReplicator source = register(reader, 0);
        checks.set(0);
        assertThat(scheduler.poll(0)).isFalse();
        assertThat(checks.get()).isOne();
        end.set(1);
        poll();
        assertThat(source.getSyncIndexAckedOffset()).isOne();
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

    @Test
    void testCancellationPreservesTableTurnAndAdmissionWakesNextTable() throws Exception {
        scheduler = new IndexReplicationScheduler(2);
        for (int number = 0; number < 6; number++) {
            IndexReplicator source =
                    register(
                            reader(
                                    new TableBucket(number == 5 ? 2L : 1L, number),
                                    new ArrayList<>(),
                                    1),
                            0);
            assertThat(scheduler.tryAcquireReadSlot(source)).isEqualTo(number < 2);
        }
        wakeups.clear();
        scheduler.releaseReadSlot(sources.get(2));
        assertThat(wakeups).isEmpty();
        scheduler.releaseReadSlot(sources.get(0));
        assertThat(wakeups).containsExactly(sources.get(3).sourceBucket());
        scheduler.releaseReadSlot(sources.get(1));
        assertThat(wakeups).endsWith(sources.get(5).sourceBucket());
        assertThat(scheduler.tryAcquireReadSlot(sources.get(3))).isTrue();
        assertThat(scheduler.tryAcquireReadSlot(sources.get(5))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testHealthyTurnsDoNotStarveRetriesAcrossTables(boolean sameSource) throws Exception {
        List<TableBucket> reads = new ArrayList<>();
        TableBucket failed = new TableBucket(8L, 0);
        TableBucket recovered = new TableBucket(1L, 1);
        TableBucket healthy = new TableBucket(1L, 0);
        IndexSourceReader unavailable =
                IndexReplicationTestUtils.localLogReader(
                        failed,
                        1,
                        (offset, bytes) -> {
                            reads.add(failed);
                            throw new IOException("unavailable");
                        });
        register(unavailable, 0).indexes.get(0).retry.onFailure();
        IndexReplicator retrying;
        if (sameSource) {
            retrying = register(reader(healthy, reads, 6), 0, 1);
            retrying.indexes.get(1).retry.onFailure();
        } else {
            retrying = register(reader(recovered, reads, 1), 0);
            retrying.indexes.get(0).retry.onFailure();
            register(reader(healthy, reads, 6), 0);
        }
        for (int turn = 0; turn < 6; turn++) {
            // Both retries are due even when the unavailable source keeps failing.
            clock.advanceTime(10, TimeUnit.SECONDS);
            poll();
        }
        assertThat(reads).containsSubsequence(healthy, failed, healthy);
        assertThat(retrying.getAllIndexAckedOffset()).isPositive();
    }

    @Test
    void testIdleTablesDoNotDelayRetryAfterAHealthyRound() throws Exception {
        List<TableBucket> reads = new ArrayList<>();
        TableBucket recovering = new TableBucket(1L, 0);
        TableBucket healthy = new TableBucket(5L, 0);
        LogRecordBatch batch = batch(0, (Integer) null);
        register(
                IndexReplicationTestUtils.localLogReader(
                        recovering,
                        1,
                        (offset, bytes) -> {
                            reads.add(recovering);
                            if (reads.size() == 1) {
                                throw new IOException("transient read failure");
                            }
                            return Collections.singletonList(batch);
                        }),
                0);
        for (long table = 2; table < 5; table++) {
            register(reader(new TableBucket(table, 0), reads, 0), 0);
        }
        register(reader(healthy, reads, 4), 0);
        poll();
        poll();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        poll();
        assertThat(reads).containsExactly(recovering, healthy, recovering);
    }

    @Test
    void testSyncRetryDoesNotReuseReadForAsync() throws Exception {
        IndexReplicator source = start(Collections.singletonList(batch(0, 1)), 0, 1);
        source.indexes.get(0).retry.onFailure();
        clock.advanceTime(100, TimeUnit.MILLISECONDS);
        poll();
        ack(2);
        assertThat(buffer.reservedBytes()).isZero();
    }

    private IndexSourceReader reader(TableBucket bucket, List<TableBucket> reads, int batches)
            throws Exception {
        List<LogRecordBatch> wal = new ArrayList<>();
        for (int i = 0; i < batches; i++) {
            wal.add(batch(i, (Integer) null));
        }
        return IndexReplicationTestUtils.localLogReader(
                bucket,
                wal.size(),
                (offset, bytes) -> {
                    reads.add(bucket);
                    return Collections.singletonList(wal.get((int) offset));
                });
    }

    @Test
    void testRemoteReadsHoldNodeAdmissionAcrossWorkersUntilRetired() {
        scheduler = new IndexReplicationScheduler(2);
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
            IndexReplicator source = register(reader, 0);
            if (number == 1) {
                scheduler.unregister(0, source);
                scheduler.register(1, source);
            }
        }
        poll();
        assertThat(scheduler.poll(1)).isTrue();
        assertThat(scheduler.poll(0)).isFalse();
        assertThat(submitted).hasSize(2);
        sources.get(1).close();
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
        assertThat(scheduler.poll(0)).isTrue();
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
                IndexReplicationTestUtils.localLogReader(
                        end,
                        (offset, limit) -> {
                            limits.add(limit);
                            return batches.subList((int) offset, batches.size());
                        }),
                indexes);
    }

    private IndexReplicator register(IndexSourceReader reader, int... indexes) {
        long tableId = reader.tableBucket().getTableId();
        TableInfo owner = table(tableId);
        List<IndexReplicationEncoder> encoders = new ArrayList<>();
        TableMetricGroup table = IndexReplicationTestUtils.createTableMetrics();
        Map<String, IndexReplicationMetricGroup.Source> metrics = new HashMap<>();
        for (int position : indexes) {
            Schema.Index index = main.getSchema().getIndexes().get(position);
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
        IndexReplicator source =
                new IndexReplicator(
                        reader,
                        encoders,
                        metrics,
                        buffer,
                        LogRecordReadContext.createIndexedReadContext(main.getRowType(), 1, null),
                        0,
                        targetBytes,
                        (sync, all) -> {},
                        scheduler,
                        () -> wakeups.add(reader.tableBucket()),
                        new ExponentialBackoff(100, 2, 10000, 0),
                        clock,
                        () -> {},
                        65536);
        sources.add(source);
        scheduler.register(0, source);
        return source;
    }

    private void ack(long table) {
        boolean found = false;
        for (int id = 0; id < INDEX_BUCKETS; id++) {
            IndexBatch batch = buffer.tryClaimHead(new TableBucket(table, id));
            if (batch != null) {
                assertThat(buffer.removeClaimedBatch(batch)).isTrue();
                batch.window.onBatchAcked();
                found = true;
            }
        }
        assertThat(found).isTrue();
    }
}
