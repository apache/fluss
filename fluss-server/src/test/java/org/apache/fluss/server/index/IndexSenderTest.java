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

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ApiVersionsRequest;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.PbPutIndexReqForBucket;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.netty.client.NettyClient;
import org.apache.fluss.rpc.netty.server.NettyServer;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.ref.WeakReference;
import java.time.Duration;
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
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Asynchronous delivery and claim fencing. */
class IndexSenderTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private static final TableBucket TARGET = new TableBucket(2L, 0);
    private static final int REQUEST_TIMEOUT_MS = 30000;
    private final IndexSendBuffer buffer = new IndexSendBuffer(4096);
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testShutdownTimeoutPreservesClaim(boolean blockRpc) throws Exception {
        CompletableFuture<Thread> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        Runnable block =
                () -> {
                    entered.complete(Thread.currentThread());
                    release.join();
                };
        if (blockRpc) {
            gateway.beforeSend = block;
        }
        try (IndexSender sender =
                new IndexSender(
                        buffer,
                        (table, bucket) -> {
                            if (!blockRpc) {
                                block.run();
                            }
                            return OptionalInt.of(1);
                        },
                        server -> gateway,
                        ignored -> retries.incrementAndGet(),
                        fatal::complete,
                        1,
                        1024,
                        1024,
                        REQUEST_TIMEOUT_MS,
                        100)) {
            sender.start();
            publish(1);
            Thread worker = entered.get(5, TimeUnit.SECONDS);
            try {
                long start = System.nanoTime();
                CompletableFuture<Boolean> closing =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    Thread.currentThread().interrupt();
                                    sender.close();
                                    return Thread.interrupted();
                                });
                assertThat(closing.get(1, TimeUnit.SECONDS)).isTrue();
                assertThat(System.nanoTime() - start)
                        .isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(100));
                assertThat(buffer.budget().reservedBytes()).isEqualTo(64);
            } finally {
                release.complete(null);
            }
            worker.join(5000);
            assertThat(worker.isAlive()).isFalse();
            if (blockRpc) {
                assertThat(gateway.next().response).isCancelled();
            }
            assertThat(buffer.budget().reservedBytes()).isZero();
        }
    }

    @Test
    void testTimeoutBeforeHandshakeReleasesPageAndSkipsExpiredRequest() throws Exception {
        CompletableFuture<Void> checking = new CompletableFuture<>();
        CompletableFuture<Void> ready = new CompletableFuture<>();
        CompletableFuture<PutIndexResponse> reply = new CompletableFuture<>();
        BlockingQueue<Integer> received = new LinkedBlockingQueue<>();
        TestingTabletGatewayService service =
                new TestingTabletGatewayService() {
                    @Override
                    public CompletableFuture<ApiVersionsResponse> apiVersions(
                            ApiVersionsRequest request) {
                        checking.complete(null);
                        return ready.thenCompose(v -> super.apiVersions(request));
                    }

                    @Override
                    public CompletableFuture<PutIndexResponse> putIndex(PutIndexRequest request) {
                        received.add(request.getBucketsReqAt(0).getSourceBucketId());
                        return reply;
                    }
                };
        Configuration conf = new Configuration();
        MetricGroup metrics = NOPMetricsGroup.newInstance();
        try (NettyServer server =
                        new NettyServer(
                                conf,
                                Collections.singleton(new Endpoint("localhost", 0, "INTERNAL")),
                                service,
                                metrics,
                                RequestsMetrics.createTabletServerRequestMetrics(metrics));
                NettyClient client =
                        new NettyClient(conf, TestingClientMetricGroup.newInstance())) {
            server.start();
            int port = server.getBindEndpoints().get(0).getPort();
            ServerNode node = new ServerNode(1, "localhost", port, ServerType.TABLET_SERVER);
            TabletServerGateway remote =
                    GatewayClientProxy.createGatewayProxy(
                            () -> node, client, TabletServerGateway.class);
            BlockingQueue<WeakReference<PutIndexRequest>> sent = new LinkedBlockingQueue<>();
            TabletServerGateway forwarding =
                    new TestTabletServerGateway(false, Collections.emptySet()) {
                        @Override
                        public CompletableFuture<PutIndexResponse> putIndex(
                                PutIndexRequest request) {
                            CompletableFuture<PutIndexResponse> response = remote.putIndex(request);
                            sent.add(new WeakReference<>(request));
                            return response;
                        }
                    };
            try (IndexSender sender = sender(forwarding, 65536, 65536, 2000)) {
                sender.start();
                IndexReplicationWindow old = publishPage(SOURCE);
                WeakReference<PutIndexRequest> queued = sent.poll(5, TimeUnit.SECONDS);
                checking.get(5, TimeUnit.SECONDS);
                assertThat(old.tryRetire()).isTrue();
                buffer.removeWindowBatches(Collections.singleton(old));
                assertThat(buffer.budget().reservedBytes()).isEqualTo(4096);
                waitUntil(
                        () -> buffer.budget().reservedBytes() == 0,
                        Duration.ofSeconds(5),
                        "Page still reserved");
                awaitRelease(queued);
                publishPage(new TableBucket(1L, 1));
                WeakReference<PutIndexRequest> encoded = sent.poll(5, TimeUnit.SECONDS);
                ready.complete(null);
                assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
                awaitRelease(encoded);
                PutIndexResponse response = new PutIndexResponse();
                response.addBucketsResp().setIndexBucketId(0);
                reply.complete(response);
                assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(4096L);
                assertThat(received).isEmpty();
                assertThat(retries).hasValue(0);
            }
        }
    }

    private IndexReplicationWindow publishPage(TableBucket bucket) {
        IndexReplicationWindow window =
                createWindow(bucket, 1, (owner, bytes) -> completed.complete(bytes));
        try (IndexBufferBudget.Reservation reservation = buffer.budget().newReservation()) {
            MemorySegmentBytesView page =
                    new MemorySegmentBytesView(reservation.allocatePage(4096), 0, 4096);
            buffer.publishWindow(
                    Collections.singletonList(new IndexBatch(TARGET, page, 4096, window)),
                    reservation);
        }
        return window;
    }

    private static void awaitRelease(WeakReference<PutIndexRequest> request) throws Exception {
        waitUntil(
                () -> {
                    System.gc();
                    return request.get() == null;
                },
                Duration.ofSeconds(5),
                "RPC retained the original request");
    }

    @Test
    void testRetirementUnblocksHungBucketAndFencesLateAck() throws Exception {
        try (IndexSender sender = sender(1024, 1024)) {
            sender.start();
            IndexReplicationWindow retired = publish(1);
            Call hung = gateway.next();

            CompletableFuture<Long> healthy = new CompletableFuture<>();
            IndexReplicationMetricGroup.Source sibling = addSource(table);
            IndexReplicationTestUtils.publish(
                    buffer,
                    1,
                    createWindow(
                            new TableBucket(1L, 1),
                            3,
                            sibling.group(),
                            (w, bytes) -> healthy.complete(bytes)));
            assertThat(retired.tryRetire()).isTrue();
            buffer.removeWindowBatches(Collections.singleton(retired));
            table.removeIndexReplicationSource(source);
            assertThat(table.getIndexReplicationMetricGroup("sync")).isSameAs(sibling.group());
            assertThat(buffer.budget().reservedBytes()).isEqualTo(128);
            Call next = gateway.next();
            assertThat(next.request.getBucketsReqAt(0).getWindowEndOffset()).isEqualTo(3);
            hung.ack();
            assertThat(buffer.budget().reservedBytes()).isEqualTo(64);
            next.ack();
            assertThat(healthy.get(5, TimeUnit.SECONDS)).isEqualTo(64L);
            assertThat(latency(sibling).getCount()).isEqualTo(2);
            assertThat(buffer.budget().reservedBytes()).isZero();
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
        assertThat(buffer.budget().reservedBytes()).isZero();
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
        assertThat(buffer.budget().reservedBytes()).isZero();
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
            assertThat(buffer.budget().reservedBytes()).isZero();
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
                        TARGET,
                        new MemorySegmentBytesView(MemorySegment.allocateHeapMemory(64), 0, 64),
                        64,
                        createWindow(SOURCE, 2, (owner, bytes) -> {}));
        return PutIndexRequestFactory.emptyRequestFrameBytes(2, 1, REQUEST_TIMEOUT_MS)
                + 2 * PutIndexRequestFactory.bucketFieldBytes(batch);
    }

    private IndexSender sender(long soft, long hard) {
        return sender(gateway, soft, hard, REQUEST_TIMEOUT_MS);
    }

    private IndexSender sender(TabletServerGateway target, long soft, long hard, int timeoutMs) {
        return new IndexSender(
                buffer,
                (table, bucket) -> OptionalInt.of(1),
                server -> target,
                ignored -> retries.incrementAndGet(),
                fatal::complete,
                1,
                soft,
                hard,
                timeoutMs);
    }

    private IndexReplicationWindow publish(int count) {
        IndexReplicationWindow window =
                createWindow(
                        SOURCE, 2, source.group(), (owner, bytes) -> completed.complete(bytes));
        IndexReplicationTestUtils.publish(buffer, count, window);
        return window;
    }

    private static final class Call {

        private final PutIndexRequest request;
        private final CompletableFuture<PutIndexResponse> response = new CompletableFuture<>();

        private Call(PutIndexRequest request) {
            this.request = request;
        }

        private void ack() {
            PutIndexResponse result = new PutIndexResponse();
            for (PbPutIndexReqForBucket bucket : request.getBucketsReqsList()) {
                result.addBucketsResp().setIndexBucketId(bucket.getIndexBucketId());
            }
            response.complete(result);
        }
    }

    private static final class Gateway extends TestTabletServerGateway {
        private final BlockingQueue<Call> calls = new LinkedBlockingQueue<>();
        private Runnable beforeSend = () -> {};
        private RuntimeException failure;

        private Gateway() {
            super(false, Collections.emptySet());
        }

        @Override
        public CompletableFuture<PutIndexResponse> putIndex(PutIndexRequest request) {
            beforeSend.run();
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
