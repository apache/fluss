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

import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Page ownership, queue ordering and window transitions. */
class IndexSendBufferTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private final IndexSendBuffer buffer = new IndexSendBuffer(256);
    private final TableBucket target = new TableBucket(2L, 0);

    @Test
    void testReservationBudgetAndRollback() {
        AtomicInteger wakes = new AtomicInteger();
        buffer.setCapacityListener(wakes::incrementAndGet);
        try (IndexSendBuffer.Reservation first = buffer.newReservation();
                IndexSendBuffer.Reservation second = buffer.newReservation()) {
            first.allocatePage(256);
            assertThatThrownBy(() -> first.allocatePage(1))
                    .isInstanceOf(RecordTooLargeException.class);
            assertThatThrownBy(() -> second.allocatePage(1))
                    .isInstanceOf(IndexSendBuffer.BufferFullException.class);
            assertThat(buffer.reservedBytes()).isEqualTo(buffer.capacityBytes());
            assertThat(buffer.requestCapacityWakeupIfInsufficient(1)).isTrue();
        }
        assertThat(wakes).hasValue(1);
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testPartialPageWakeup() {
        AtomicInteger wakes = new AtomicInteger();
        buffer.setCapacityListener(wakes::incrementAndGet);
        try (IndexSendBuffer.Reservation reservation = buffer.newReservation()) {
            reservation.allocatePage(200);
            assertThat(buffer.requestCapacityWakeupIfInsufficient(56)).isFalse();
            assertThat(buffer.requestCapacityWakeupIfInsufficient(64)).isTrue();
        }
        assertThat(wakes).hasValue(1);
    }

    private IndexReplicationWindow publish() {
        IndexReplicationWindow window = createWindow(SOURCE, 2, (owner, bytes) -> {});
        try (IndexSendBuffer.Reservation reservation = buffer.newReservation()) {
            IndexBatch batch =
                    new IndexBatch(
                            target,
                            new MemorySegmentBytesView(reservation.allocatePage(64), 0, 64),
                            64,
                            window);
            buffer.publishWindow(Collections.singletonList(batch), reservation);
        }
        return window;
    }

    @Test
    void testUnownedRetry() {
        IndexReplicationWindow window = publish();
        IndexBatch batch = buffer.tryClaimHead(target);
        assertThat(buffer.removeClaimedBatch(batch)).isTrue();
        assertThat(buffer.scheduleRetry(batch)).isFalse();
        assertThat(window.hasWindowFailure()).isFalse();
    }

    @Test
    void testRetiringHeadWakesSuccessor() {
        IndexReplicationWindow head = publish();
        IndexReplicationWindow tail = publish();
        IndexBatch claim = buffer.tryClaimHead(target);
        List<TableBucket> ready = new ArrayList<>();
        buffer.setBucketScheduler((bucket, delay) -> ready.add(bucket));
        buffer.retireWindows(Collections.singleton(head));
        assertThat(ready).containsExactly(target);
        assertThat(buffer.tryClaimHead(target).window).isSameAs(tail);
        assertThat(buffer.removeClaimedBatch(claim)).isFalse();
        assertThat(buffer.reservedBytes()).isEqualTo(64);
    }

    @Test
    void testRetiringTailKeepsClaim() {
        publish();
        IndexReplicationWindow tail = publish();
        IndexBatch claim = buffer.tryClaimHead(target);
        buffer.retireWindows(Collections.singleton(tail));
        assertThat(buffer.removeClaimedBatch(claim)).isTrue();
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testRetiringBothDoesNotWakeEmptyBucket() {
        List<IndexReplicationWindow> both = Arrays.asList(publish(), publish());
        buffer.tryClaimHead(target);
        List<TableBucket> ready = new ArrayList<>();
        buffer.setBucketScheduler((bucket, delay) -> ready.add(bucket));
        buffer.retireWindows(both);
        assertThat(ready).isEmpty();
        assertThat(buffer.tryClaimHead(target)).isNull();
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testRetrySurvivesYield() {
        ManualClock clock = new ManualClock();
        IndexReplicationRetryState retry =
                new IndexReplicationRetryState(new ExponentialBackoff(4000, 2, 16000, 0), clock);
        retry.onFailure();
        clock.advanceTime(1, TimeUnit.SECONDS);
        retry.onFailure();
        assertThat(retry.remainingDelayNanos()).isEqualTo(TimeUnit.SECONDS.toNanos(3));
        assertThat(retry.shouldYieldPayload(TimeUnit.SECONDS.toNanos(10))).isFalse();
        clock.advanceTime(4, TimeUnit.SECONDS);
        retry.onFailure();
        assertThat(retry.shouldYieldPayload(TimeUnit.SECONDS.toNanos(10))).isTrue();
        clock.advanceTime(7, TimeUnit.SECONDS);
        retry.deferRetryAfterYield();
        assertThat(retry.remainingDelayNanos()).isEqualTo(TimeUnit.SECONDS.toNanos(8));
        retry.reset();
        assertThat(retry.hasFailure()).isFalse();
        assertThat(retry.remainingDelayNanos()).isZero();
    }

    @Test
    void testAckOrRetire() throws Exception {
        for (int attempt = 0; attempt < 50; attempt++) {
            AtomicInteger callbacks = new AtomicInteger();
            IndexReplicationWindow window =
                    createWindow(SOURCE, 1, (owner, bytes) -> callbacks.incrementAndGet());
            window.admit(1, Collections.singleton(new TableBucket(2L, 0)));
            CompletableFuture<Void> start = new CompletableFuture<>();
            CompletableFuture<Void> ack = start.thenRunAsync(window::onBatchAcked);
            CompletableFuture<Boolean> retired =
                    start.thenApplyAsync(ignored -> window.tryRetire());
            start.complete(null);
            ack.get(5, TimeUnit.SECONDS);
            boolean won = retired.get(5, TimeUnit.SECONDS);
            window.onBatchAcked();
            assertThat(callbacks).hasValue(won ? 0 : 1);
        }
    }
}
