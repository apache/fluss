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
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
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
import java.util.function.IntFunction;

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
    private final AtomicInteger leader = new AtomicInteger(1);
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

    @Test
    void testLateAckDoesNotCountAgainstRecreatedGroup() throws Exception {
        Histogram previous = latency(source);
        try (IndexSender sender = sender(1024, 1024)) {
            sender.start();
            IndexReplicationWindow window = publish(1);
            Call hung = gateway.next();
            buffer.retireWindows(Collections.singleton(window));
            table.removeIndexReplicationSource(source);
            IndexReplicationMetricGroup.Source replacement = addSource(table);
            CompletableFuture<Long> ack = new CompletableFuture<>();
            publish(
                    1,
                    createWindow(
                            SOURCE, 3, replacement.group(), (owner, bytes) -> ack.complete(bytes)),
                    0);
            Call next = gateway.next();
            hung.ack();
            assertThat(latency(replacement).getCount()).isZero();
            next.ack();
            assertThat(ack.get(5, TimeUnit.SECONDS)).isEqualTo(64L);
            assertThat(latency(replacement).getCount()).isOne();
        }
        assertThat(previous.getCount()).isZero();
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
            leader.incrementAndGet();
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
    @ValueSource(strings = {"exception", "timeout"})
    void testFailedRpcRetriesPromptly(String failure) throws Exception {
        IndexSender sender =
                sender(1, 1024, 1024, failure.equals("timeout") ? 100 : REQUEST_TIMEOUT_MS);
        try {
            sender.start();
            publish(1);
            Call first = gateway.next();
            if (failure.equals("exception")) {
                first.response.completeExceptionally(new IllegalStateException());
            }
            Call retry = gateway.calls.poll(1, TimeUnit.SECONDS);
            assertThat(retry).isNotNull();
            retry.ack();
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(64L);
        } finally {
            CompletableFuture.runAsync(sender::close).get(2, TimeUnit.SECONDS);
        }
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

    @Test
    void testEmptyRoutingSnapshot() {
        assertThat(
                        IndexSender.leaderResolver(new TabletServerMetadataCache(null))
                                .resolveLeader(2, 0))
                .isEmpty();
    }

    @Test
    void testAllClaimsResolvedBeforeWindowCallbacks() throws Exception {
        BlockingQueue<Long> pending = new LinkedBlockingQueue<>();
        try (IndexSender sender = sender(1024, 1024)) {
            for (int bucket = 0; bucket < 2; bucket++) {
                TableBucket source = new TableBucket(1L, bucket);
                IndexReplicationWindow window =
                        createWindow(
                                source, 2, (owner, bytes) -> pending.add(buffer.reservedBytes()));
                publish(1, window, bucket);
            }
            sender.start();
            gateway.next().ack();
            assertThat(pending.poll(5, TimeUnit.SECONDS)).isZero();
            assertThat(pending.poll(5, TimeUnit.SECONDS)).isZero();
        }
    }

    @Test
    void testSynchronousFailureMeasured() throws Exception {
        gateway.failure = new IllegalStateException("Synchronous RPC failure");
        try (IndexSender sender = sender(1024, 1024)) {
            sender.start();
            IndexReplicationWindow window = publish(1);
            Call retry = gateway.next();
            assertThat(window.hasWindowFailure()).isTrue();
            assertThat(latency(source).getCount()).isOne();
            assertThat(latency(source).getStatistics().getMin()).isNotNegative();
            assertThat(retry.request.getIndexTableId()).isEqualTo(2L);
            retry.ack();
            completed.get(5, TimeUnit.SECONDS);
        }
        assertThat(retries).hasValue(1);
        assertThat(latency(source).getCount()).isEqualTo(2);
    }

    @Test
    void testFifo() throws Exception {
        IndexReplicationWindow first =
                createWindow(
                        SOURCE, 2, source.group(), (owner, bytes) -> completed.complete(bytes));
        CompletableFuture<Long> second = new CompletableFuture<>();
        try (IndexSender sender = sender(1024, 1024)) {
            sender.start();
            publish(1, first, 0);
            publish(1, createWindow(SOURCE, 3, (owner, bytes) -> second.complete(bytes)), 0);
            Call call = gateway.next();
            assertThat(call.request.getBucketsReqAt(0).getWindowEndOffset()).isEqualTo(2);
            assertThat(buffer.tryClaimHead(new TableBucket(2L, 0))).isNull();
            call.ack();
            Call next = gateway.next();
            assertThat(next.request.getBucketsReqAt(0).getWindowEndOffset()).isEqualTo(3);
            next.ack();
            assertThat(second.get(5, TimeUnit.SECONDS)).isEqualTo(64);
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(64);
        }
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testRouteAndGatewayRecovery() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        IndexSender.LeaderResolver resolver =
                (table, bucket) -> {
                    int attempt = attempts.incrementAndGet();
                    if (attempt == 2) {
                        throw new IllegalStateException("metadata unavailable");
                    }
                    return attempt == 1 ? OptionalInt.empty() : OptionalInt.of(1);
                };
        IntFunction<TabletServerGateway> provider =
                server -> {
                    if (attempts.get() == 3) {
                        throw new IllegalStateException("TabletServer unavailable");
                    }
                    return gateway;
                };
        try (IndexSender sender =
                new IndexSender(
                        buffer,
                        resolver,
                        provider,
                        retries::incrementAndGet,
                        fatal::complete,
                        1,
                        1024,
                        1024,
                        30000)) {
            sender.start();
            publish(1);
            gateway.next().ack();
            completed.get(5, TimeUnit.SECONDS);
            assertThat(retries).hasValue(3);
        }
        assertThat(latency(source).getCount()).isOne();
    }

    @Test
    void testTwoShardsSendIndependently() throws Exception {
        try (IndexSender sender = sender(2, 1024, 1024, REQUEST_TIMEOUT_MS)) {
            sender.start();
            publish(2);
            Call first = gateway.next();
            Call second = gateway.next();
            assertThat(first.worker).isNotSameAs(second.worker);
            first.ack();
            second.ack();
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(128);
        }
    }

    @Test
    void testCloseDoesNotWaitForHungRpc() throws Exception {
        IndexSender sender = sender(1024, 1024);
        publish(2);
        sender.start();
        Call hung = gateway.next();

        try {
            CompletableFuture.allOf(
                            CompletableFuture.runAsync(sender::close),
                            CompletableFuture.runAsync(sender::close))
                    .get(2, TimeUnit.SECONDS);
        } finally {
            hung.ack();
        }
        assertThat(buffer.reservedBytes()).isZero();
        assertThat(buffer.tryClaimHead(new TableBucket(2L, 0))).isNull();
        assertThat(buffer.tryClaimHead(new TableBucket(2L, 1))).isNull();
        assertThat(completed).isNotDone();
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
        return IndexRequestFactory.baseFramedBytes(2, 1, REQUEST_TIMEOUT_MS)
                + 2 * IndexRequestFactory.bucketWireBytes(batch);
    }

    private IndexSender sender(long soft, long hard) {
        return sender(1, soft, hard, REQUEST_TIMEOUT_MS);
    }

    private IndexSender sender(int workers, long soft, long hard, long timeout) {
        IndexSender.LeaderResolver resolver = (table, bucket) -> OptionalInt.of(leader.get());
        IntFunction<TabletServerGateway> provider = server -> gateway;
        return new IndexSender(
                buffer,
                resolver,
                provider,
                retries::incrementAndGet,
                fatal::complete,
                workers,
                soft,
                hard,
                timeout);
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
        private final Thread worker = Thread.currentThread();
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
