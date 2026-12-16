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

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.rpc.protocol.MessageCodec.REQUEST_HEADER_LENGTH;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.addSource;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createTableMetrics;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.assertj.core.api.Assertions.assertThat;

/** Asynchronous delivery and claim fencing. */
class IndexSenderTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private static final int REQUEST_TIMEOUT_MS = 30000;
    private final IndexSendBuffer buffer = new IndexSendBuffer(320);
    private final CompletableFuture<Long> completed = new CompletableFuture<>();

    private final Gateway gateway = new Gateway();
    private final CompletableFuture<Throwable> fatal = new CompletableFuture<>();
    private final AtomicInteger retries = new AtomicInteger();
    private final TableMetricGroup table = createTableMetrics();
    private final IndexReplicationMetricGroup.Source source = addSource(table);

    private static Histogram latency(IndexReplicationMetricGroup.Source source) {
        return (Histogram)
                source.group().getMetrics().get(MetricNames.INDEX_REPLICATION_REQUEST_LATENCY_MS);
    }

    @Test
    void testPublishSchedulesOnlyNewHeadsAndRetainsAllTargets() {
        TableBucket first = new TableBucket(2L, 0);
        TableBucket second = new TableBucket(2L, 1);
        List<TableBucket> scheduled = new ArrayList<>();
        buffer.setBucketScheduler((bucket, delay) -> scheduled.add(bucket));
        publish(1);
        IndexBatch claim = buffer.tryClaimHead(first);
        IndexReplicationWindow mixed =
                createWindow(new TableBucket(1L, 1), 3, (owner, bytes) -> {});
        publish(2, mixed, 0);
        assertThat(scheduled).containsExactly(first, second);

        buffer.retireWindows(Collections.singleton(mixed));
        assertThat(buffer.reservedBytes()).isEqualTo(64);
        assertThat(buffer.removeClaimedBatch(claim)).isTrue();
        assertThat(buffer.reservedBytes()).isZero();
        assertThat(scheduled).containsExactly(first, second);
    }

    @Test
    void testTailWaitsForRetryingHead() {
        ManualClock clock = new ManualClock();
        IndexReplicationWindow head =
                new IndexReplicationWindow(
                        SOURCE,
                        2,
                        new IndexReplicationRetryState(
                                new ExponentialBackoff(10, 2, 100, 0), clock),
                        source.group(),
                        (owner, bytes) -> {});
        TableBucket target = new TableBucket(2L, 0);
        List<Long> delays = new ArrayList<>();
        buffer.setBucketScheduler((bucket, delay) -> delays.add(delay));
        publish(1, head, 0);
        assertThat(buffer.scheduleRetry(buffer.tryClaimHead(target))).isTrue();
        publish(1, createWindow(new TableBucket(1L, 1), 3, (owner, bytes) -> {}), 0);
        assertThat(delays).containsExactly(0L, TimeUnit.MILLISECONDS.toNanos(10));

        clock.advanceTime(10, TimeUnit.MILLISECONDS);
        assertThat(buffer.removeClaimedBatch(buffer.tryClaimHead(target))).isTrue();
        assertThat(delays).containsExactly(0L, TimeUnit.MILLISECONDS.toNanos(10), 0L);
    }

    @Test
    void testRetirementUnblocksHungBucketAndFencesLateAck() throws Exception {
        try (IndexSender sender = sender(1024, 1024)) {
            sender.start();
            IndexReplicationWindow retired = publish(1);
            Call hung = gateway.next();

            CompletableFuture<Long> healthy = new CompletableFuture<>();
            TableBucket other = new TableBucket(1L, 1);
            IndexReplicationMetricGroup.Source sibling = addSource(table);
            publish(
                    1,
                    createWindow(
                            other, 3, sibling.group(), (owner, bytes) -> healthy.complete(bytes)),
                    0);
            buffer.retireWindows(Collections.singleton(retired));
            table.removeIndexReplicationSource(source);
            assertThat(table.getIndexReplicationMetricGroup("sync")).isSameAs(sibling.group());
            assertThat(buffer.reservedBytes()).isEqualTo(64);
            Call next = gateway.next();
            assertThat(next.request.getBucketsReqAt(0).getWindowEndOffset()).isEqualTo(3);
            next.ack();
            assertThat(healthy.get(5, TimeUnit.SECONDS)).isEqualTo(64L);
            assertThat(hung.response).isNotDone();
            assertThat(buffer.reservedBytes()).isZero();
            hung.ack();
            assertThat(latency(sibling).getCount()).isEqualTo(2);
            assertThat(buffer.reservedBytes()).isZero();
            assertThat(completed).isNotDone();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testConsolidationAndSplitting(boolean hard) throws Exception {
        try (IndexSender sender = sender(hard ? 1024 : 128, hard ? twoBatchFrameBytes() : 1024)) {
            publish(3);
            sender.start();
            Call first = gateway.next();
            Call second = gateway.next();
            assertThat(first.request.getBucketsReqsCount()).isEqualTo(2);
            assertThat(second.request.getBucketsReqsCount()).isOne();

            ByteBuf frame = Unpooled.buffer();
            try {
                first.request.writeTo(frame);
                assertThat(twoBatchFrameBytes())
                        .isEqualTo(frame.readableBytes() + REQUEST_HEADER_LENGTH + Integer.BYTES);
            } finally {
                frame.release();
            }
            second.ack();
            assertThat(completed).isNotDone();
            first.ack();
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(192);
        }
        assertThat(buffer.reservedBytes()).isZero();
        assertThat(latency(source).getCount()).isEqualTo(2);
        assertThat(retries).hasValue(0);
    }

    @Test
    void testFailedRequestRetriesEveryBucket() throws Exception {
        try (IndexSender sender = sender(1024, 1024)) {
            publish(2);
            sender.start();
            Call call = gateway.next();
            assertThat(call.request.getBucketsReqsCount()).isEqualTo(2);
            call.response.completeExceptionally(new IllegalStateException("failed request"));
            assertThat(ackRetriedBuckets(2)).containsExactlyInAnyOrder(0, 1);
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(128);
        }
        assertThat(retries).hasValue(2);
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testMissingAndFailedBucketsRetriedIndependently() throws Exception {
        try (IndexSender sender = sender(1024, 1024)) {
            publish(3);
            sender.start();
            Call call = gateway.next();
            PutIndexResponse partial = new PutIndexResponse();
            partial.addBucketsResp().setIndexBucketId(0);
            partial.addBucketsResp().setIndexBucketId(1).setErrorCode(1);
            call.response.complete(partial);
            assertThat(ackRetriedBuckets(2)).containsExactlyInAnyOrder(1, 2);
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(192);
        }
        assertThat(retries).hasValue(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFatalRpcFailureReleasesClaimWithoutRetry(boolean synchronous) throws Exception {
        InternalError failure = new InternalError("test");
        if (synchronous) {
            gateway.failure = new CompletionException(failure);
        }
        try (IndexSender sender = sender(1024, 1024)) {
            sender.start();
            publish(1);
            if (!synchronous) {
                gateway.next().response.completeExceptionally(new CompletionException(failure));
            }
            assertThat(fatal.get(5, TimeUnit.SECONDS)).isSameAs(failure);
            assertThat(retries).hasValue(0);
            assertThat(buffer.reservedBytes()).isZero();
            assertThat(completed).isNotDone();
        }
    }

    private List<Integer> ackRetriedBuckets(int count) throws InterruptedException {
        List<Integer> retried = new ArrayList<>();
        while (retried.size() < count) {
            Call retry = gateway.next();
            retry.request
                    .getBucketsReqsList()
                    .forEach(bucket -> retried.add(bucket.getIndexBucketId()));
            retry.ack();
        }
        return retried;
    }

    private long twoBatchFrameBytes() {
        IndexBatch batch =
                new IndexBatch(
                        new TableBucket(2L, 0),
                        new MemorySegmentBytesView(MemorySegment.allocateHeapMemory(64), 0, 64),
                        64,
                        createWindow(SOURCE, 2, (owner, bytes) -> {}));
        return PutIndexRequestFactory.emptyRequestFrameBytes(2, 1, REQUEST_TIMEOUT_MS)
                + 2 * PutIndexRequestFactory.bucketFieldBytes(batch);
    }

    private IndexSender sender(long soft, long hard) {
        return new IndexSender(
                buffer,
                (table, bucket) -> OptionalInt.of(1),
                server -> gateway,
                retries::incrementAndGet,
                fatal::complete,
                1,
                soft,
                hard,
                REQUEST_TIMEOUT_MS);
    }

    private IndexReplicationWindow publish(int count) {
        IndexReplicationWindow window =
                createWindow(
                        SOURCE, 2, source.group(), (owner, bytes) -> completed.complete(bytes));
        publish(count, window, 0);
        return window;
    }

    private void publish(int count, IndexReplicationWindow window, int firstBucket) {
        List<IndexBatch> batches = new ArrayList<>();
        try (IndexSendBuffer.Reservation reservation = buffer.newReservation()) {
            for (int bucket = 0; bucket < count; bucket++) {
                TableBucket target = new TableBucket(2L, firstBucket + bucket);
                MemorySegmentBytesView records =
                        new MemorySegmentBytesView(reservation.allocatePage(64), 0, 64);
                batches.add(new IndexBatch(target, records, 64, window));
            }
            buffer.publishWindow(batches, reservation);
        }
    }

    private static final class Call {

        private final PutIndexRequest request;
        private final CompletableFuture<PutIndexResponse> response = new CompletableFuture<>();

        private Call(PutIndexRequest request) {
            this.request = request;
        }

        private void ack() {
            PutIndexResponse result = new PutIndexResponse();
            request.getBucketsReqsList()
                    .forEach(
                            bucket ->
                                    result.addBucketsResp()
                                            .setIndexBucketId(bucket.getIndexBucketId()));
            response.complete(result);
        }
    }

    private static final class Gateway extends TestTabletServerGateway {
        private final BlockingQueue<Call> calls = new LinkedBlockingQueue<>();
        private RuntimeException failure;

        private Gateway() {
            super(false, Collections.emptySet());
        }

        @Override
        public CompletableFuture<PutIndexResponse> putIndex(PutIndexRequest request) {
            if (failure != null) {
                RuntimeException first = failure;
                failure = null;
                throw first;
            }
            Call call = new Call(request);
            calls.add(call);
            return call.response;
        }

        private Call next() throws InterruptedException {
            Call call = calls.poll(5, TimeUnit.SECONDS);
            assertThat(call).isNotNull();
            return call;
        }
    }
}
