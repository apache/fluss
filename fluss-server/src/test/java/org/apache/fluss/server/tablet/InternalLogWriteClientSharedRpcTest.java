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

package org.apache.fluss.server.tablet;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ApiVersionsRequest;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.netty.client.NettyClient;
import org.apache.fluss.rpc.netty.server.NettyServer;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real transport tests for forwarding alongside native traffic on a shared RPC client. */
class InternalLogWriteClientSharedRpcTest {

    private static final long SHORT_DEADLINE = TimeUnit.MINUTES.toNanos(1);
    private static final long LONG_DEADLINE = TimeUnit.MINUTES.toNanos(10);

    private final ManualClock clock = new ManualClock();
    private final ControlledTabletGateway service = new ControlledTabletGateway();
    private NettyServer server;
    private NettyClient rpcClient;
    private InternalLogWriteClient forwarding;
    private ServerNode node;

    @BeforeEach
    void setup() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.NETTY_SERVER_NUM_WORKER_THREADS, 1);
        conf.set(ConfigOptions.NETTY_SERVER_NUM_NETWORK_THREADS, 1);
        conf.set(ConfigOptions.NETTY_CLIENT_NUM_NETWORK_THREADS, 1);
        MetricGroup metrics = NOPMetricsGroup.newInstance();
        server =
                new NettyServer(
                        conf,
                        Collections.singleton(new Endpoint("localhost", 0, "INTERNAL")),
                        service,
                        metrics,
                        RequestsMetrics.createTabletServerRequestMetrics(metrics));
        server.start();
        Endpoint bound = server.getBindEndpoints().get(0);
        node = new ServerNode(1, bound.getHost(), bound.getPort(), ServerType.TABLET_SERVER);
        rpcClient = new NettyClient(conf, TestingClientMetricGroup.newInstance());
        forwarding =
                new InternalLogWriteClient(
                        rpcClient, new InternalLogWriteConfig(conf), clock::nanoseconds);
    }

    @AfterEach
    void cleanup() throws Exception {
        // The shared transport owner terminates raw requests before the adapter drains payloads.
        IOUtils.closeAll(rpcClient, forwarding, server);
    }

    @Test
    void testProduceTimeoutKeepsSiblingProduceAndNativeFetchOnSameConnection() throws Exception {
        OwnedPayload xPayload = new OwnedPayload(1);
        CompletableFuture<ProduceLogResponse> x =
                forwarding.produceLog(node, xPayload.request, SHORT_DEADLINE, xPayload::release);
        ProduceCall xCall = service.nextProduce();
        assertThat(xCall.bucketId).isEqualTo(1);
        assertThat(xCall.bytes).containsExactly((byte) 1, (byte) 42);

        OwnedPayload yPayload = new OwnedPayload(2);
        CompletableFuture<ProduceLogResponse> y =
                forwarding.produceLog(node, yPayload.request, LONG_DEADLINE, yPayload::release);
        ProduceCall yCall = service.nextProduce();
        assertThat(yCall.bucketId).isEqualTo(2);
        CompletableFuture<ApiMessage> z =
                rpcClient.sendRequest(node, ApiKeys.FETCH_LOG, fetchRequest());
        CompletableFuture<FetchLogResponse> zResponse = service.nextFetch();
        assertOnePhysicalConnection();

        // All three requests have crossed the real transport before only X's deadline expires.
        clock.advanceTime(Duration.ofMinutes(1));
        forwarding.checkTimeouts().get(10, TimeUnit.SECONDS);
        assertTimedOut(x);
        assertThat(xPayload.releases).hasValue(0);
        assertThat(xPayload.segment.isFreed()).isFalse();
        assertThat(y).isNotDone();
        assertThat(z).isNotDone();

        yCall.complete(20L);
        zResponse.complete(fetchResponse(30L));
        assertThat(y.get(10, TimeUnit.SECONDS).getBucketsRespAt(0).getBaseOffset()).isEqualTo(20L);
        assertFetchResult(z, 30L);
        assertThat(yPayload.releases).hasValue(1);
        assertThat(xPayload.releases).hasValue(0);
        assertOnePhysicalConnection();

        forwarding.stop();
        OwnedPayload rejected = new OwnedPayload(3);
        assertThatThrownBy(
                        () ->
                                forwarding
                                        .produceLog(
                                                node,
                                                rejected.request,
                                                LONG_DEADLINE,
                                                rejected::release)
                                        .get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(RejectedExecutionException.class);
        assertThat(rejected.releases).hasValue(1);
        assertThat(xPayload.releases).hasValue(0);

        // Stopping the borrower must leave both the connection and native users operational.
        CompletableFuture<ApiMessage> afterStop =
                rpcClient.sendRequest(node, ApiKeys.FETCH_LOG, fetchRequest());
        service.nextFetch().complete(fetchResponse(40L));
        assertFetchResult(afterStop, 40L);
        assertOnePhysicalConnection();

        xCall.complete(10L);
        xPayload.released.get(10, TimeUnit.SECONDS);
        forwarding.close();
        assertTimedOut(x);
        assertThat(xPayload.releases).hasValue(1);
        assertThat(xPayload.segment.isFreed()).isTrue();
        assertThat(forwarding.arePayloadsReleased()).isTrue();
        assertOnePhysicalConnection();
    }

    @Test
    void testBusinessTimeoutDuringHandshakeKeepsPendingPayloadAliveForLateSend() throws Exception {
        CompletableFuture<Void> handshakeGate = new CompletableFuture<>();
        service.handshakeGate = handshakeGate;
        OwnedPayload payload = new OwnedPayload(7);
        CompletableFuture<ProduceLogResponse> result =
                forwarding.produceLog(node, payload.request, SHORT_DEADLINE, payload::release);
        try {
            service.handshakeReceived.get(10, TimeUnit.SECONDS);
            assertThat(rpcClient.isReady(node)).isFalse();
            assertThat(service.handshakes).hasValue(1);
            assertThat(service.produces).isEmpty();

            // The native client has accepted the source but cannot encode Produce until the
            // connection handshake finishes. A business timeout must preserve that pending source.
            clock.advanceTime(Duration.ofMinutes(1));
            forwarding.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(result);
            assertThat(payload.releases).hasValue(0);
            assertThat(payload.segment.isFreed()).isFalse();
            assertThat(forwarding.admittedRequests()).isEqualTo(1);
            assertThat(forwarding.arePayloadsReleased()).isFalse();
            assertThat(service.produces).isEmpty();

            handshakeGate.complete(null);
            ProduceCall lateCall = service.nextProduce();
            assertThat(lateCall.bucketId).isEqualTo(7);
            assertThat(lateCall.bytes).containsExactly((byte) 7, (byte) 42);
            assertTimedOut(result);
            assertThat(payload.releases).hasValue(0);
            assertOnePhysicalConnection();

            lateCall.complete(70L);
            payload.released.get(10, TimeUnit.SECONDS);
            forwarding.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(result);
            assertThat(payload.releases).hasValue(1);
            assertThat(payload.segment.isFreed()).isTrue();
            assertThat(forwarding.admittedRequests()).isZero();
            assertThat(forwarding.arePayloadsReleased()).isTrue();
            assertOnePhysicalConnection();
        } finally {
            handshakeGate.complete(null);
        }
    }

    @Test
    void testSharedClientOwnerCloseReleasesPendingPayloadBeforeAdapterClose() throws Exception {
        OwnedPayload payload = new OwnedPayload(1);
        CompletableFuture<ProduceLogResponse> pending =
                forwarding.produceLog(node, payload.request, LONG_DEADLINE, payload::release);
        ProduceCall call = service.nextProduce();
        forwarding.stop();
        assertThat(payload.releases).hasValue(0);
        assertThat(call.response).isNotDone();

        rpcClient.close();
        forwarding.close();

        assertThat(pending).isCompletedExceptionally().isNotCancelled();
        assertThat(payload.releases).hasValue(1);
        assertThat(payload.segment.isFreed()).isTrue();
        assertThat(forwarding.arePayloadsReleased()).isTrue();
        assertThat(call.response).isNotDone();
    }

    private void assertOnePhysicalConnection() {
        assertThat(rpcClient.isReady(node)).isTrue();
        // Netty performs API_VERSIONS once on every newly established physical connection.
        assertThat(service.handshakes).hasValue(1);
    }

    private static void assertTimedOut(CompletableFuture<?> result) {
        assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
    }

    private static void assertFetchResult(CompletableFuture<ApiMessage> result, long watermark)
            throws Exception {
        ApiMessage message = result.get(10, TimeUnit.SECONDS);
        assertThat(message).isInstanceOf(FetchLogResponse.class);
        FetchLogResponse response = (FetchLogResponse) message;
        try {
            assertThat(response.getTablesRespAt(0).getBucketsRespAt(0).getHighWatermark())
                    .isEqualTo(watermark);
        } finally {
            response.getParsedByteBuf().release();
        }
    }

    private static FetchLogRequest fetchRequest() {
        FetchLogRequest request = new FetchLogRequest().setFollowerServerId(0).setMaxBytes(1024);
        request.addTablesReq()
                .setTableId(42L)
                .setProjectionPushdownEnabled(false)
                .addBucketsReq()
                .setPartitionId(101L)
                .setBucketId(1)
                .setFetchOffset(0L)
                .setMaxFetchBytes(1024);
        return request;
    }

    private static FetchLogResponse fetchResponse(long watermark) {
        FetchLogResponse response = new FetchLogResponse();
        response.addTablesResp()
                .setTableId(42L)
                .addBucketsResp()
                .setPartitionId(101L)
                .setBucketId(1)
                .setHighWatermark(watermark);
        return response;
    }

    private static final class OwnedPayload {
        private final MemorySegment segment;
        private final ProduceLogRequest request;
        private final AtomicInteger releases = new AtomicInteger();
        private final CompletableFuture<Void> released = new CompletableFuture<>();

        private OwnedPayload(int bucketId) {
            segment = MemorySegment.wrap(new byte[] {(byte) bucketId, 42});
            request = new ProduceLogRequest().setTableId(42L).setAcks(-1).setTimeoutMs(60000);
            request.addBucketsReq()
                    .setPartitionId(101L)
                    .setBucketId(bucketId)
                    .setRecordsBytesView(new MemorySegmentBytesView(segment, 0, segment.size()));
        }

        private void release() {
            releases.incrementAndGet();
            segment.free();
            released.complete(null);
        }
    }

    private static final class ProduceCall {
        private final int bucketId;
        private final byte[] bytes;
        private final CompletableFuture<ProduceLogResponse> response = new CompletableFuture<>();

        private ProduceCall(ProduceLogRequest request) {
            bucketId = request.getBucketsReqAt(0).getBucketId();
            bytes = request.getBucketsReqAt(0).getRecords();
        }

        private void complete(long offset) {
            ProduceLogResponse value = new ProduceLogResponse();
            value.addBucketsResp().setPartitionId(101L).setBucketId(bucketId).setBaseOffset(offset);
            response.complete(value);
        }
    }

    private static final class ControlledTabletGateway extends TestingTabletGatewayService {
        private final AtomicInteger handshakes = new AtomicInteger();
        private final CompletableFuture<Void> handshakeReceived = new CompletableFuture<>();
        private final BlockingQueue<ProduceCall> produces = new LinkedBlockingQueue<>();
        private final BlockingQueue<CompletableFuture<FetchLogResponse>> fetches =
                new LinkedBlockingQueue<>();
        private volatile CompletableFuture<Void> handshakeGate;

        @Override
        public CompletableFuture<ApiVersionsResponse> apiVersions(ApiVersionsRequest request) {
            handshakes.incrementAndGet();
            CompletableFuture<ApiVersionsResponse> response = super.apiVersions(request);
            CompletableFuture<Void> gate = handshakeGate;
            handshakeReceived.complete(null);
            return gate == null ? response : gate.thenCompose(ignored -> response);
        }

        @Override
        public CompletableFuture<ProduceLogResponse> produceLog(ProduceLogRequest request) {
            ProduceCall call = new ProduceCall(request);
            produces.add(call);
            return call.response;
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            CompletableFuture<FetchLogResponse> response = new CompletableFuture<>();
            fetches.add(response);
            return response;
        }

        private ProduceCall nextProduce() throws InterruptedException {
            ProduceCall call = produces.poll(10, TimeUnit.SECONDS);
            assertThat(call).as("Produce reached the real RPC server").isNotNull();
            return call;
        }

        private CompletableFuture<FetchLogResponse> nextFetch() throws InterruptedException {
            CompletableFuture<FetchLogResponse> response = fetches.poll(10, TimeUnit.SECONDS);
            assertThat(response).as("Fetch reached the real RPC server").isNotNull();
            return response;
        }
    }
}
