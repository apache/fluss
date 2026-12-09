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
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.messages.ApiMessage;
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
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests forwarding and source-data ownership on the TabletServer's shared connection. */
class InternalLogWriteClientTest {

    private static final long LONG_DEADLINE = TimeUnit.MINUTES.toNanos(10);

    private final ControlledTabletGateway service = new ControlledTabletGateway();
    private final ManualClock clock = new ManualClock();
    private final ScheduledThreadPoolExecutor control = new ScheduledThreadPoolExecutor(1);
    private NettyServer server;
    private NettyClient rpcClient;
    private ServerNode node;
    private InternalLogWriteClient forwarding;

    @BeforeEach
    void setup() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.NETTY_SERVER_NUM_WORKER_THREADS, 1);
        conf.set(ConfigOptions.NETTY_SERVER_NUM_NETWORK_THREADS, 1);
        conf.set(ConfigOptions.NETTY_CLIENT_NUM_NETWORK_THREADS, 1);
        conf.set(InternalLogWriteConfig.MAX_REQUESTS, 2);
        conf.set(InternalLogWriteConfig.MAX_UNCONFIRMED_NETWORK_BYTES, new MemorySize(1));
        conf.set(InternalLogWriteConfig.UNCONFIRMED_NETWORK_BYTES_TTL, Duration.ofDays(1));
        conf.set(InternalLogWriteConfig.CLOSE_TIMEOUT, Duration.ofSeconds(1));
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
                        rpcClient, new InternalLogWriteConfig(conf), clock::nanoseconds, control);
    }

    @AfterEach
    void cleanup() throws Exception {
        IOUtils.closeAll(rpcClient, forwarding, server);
    }

    @Test
    void testTimeoutRetainsPayloadAndWindowWithoutInterruptingSharedConnection() throws Exception {
        MemorySegment payload = MemorySegment.wrap(new byte[] {42});
        CompletableFuture<ProduceLogResponse> expired =
                produce(payload, TimeUnit.MINUTES.toNanos(1));
        CompletableFuture<ProduceLogResponse> delayedResponse = service.nextProduce();
        CompletableFuture<ProduceLogResponse> sibling = produce();
        CompletableFuture<ProduceLogResponse> siblingResponse = service.nextProduce();
        CompletableFuture<ApiMessage> fetch =
                rpcClient.sendRequest(
                        node,
                        ApiKeys.FETCH_LOG,
                        new FetchLogRequest().setFollowerServerId(0).setMaxBytes(1024));
        service.fetchStarted.get(10, TimeUnit.SECONDS);

        clock.advanceTime(Duration.ofMinutes(1));
        forwarding.checkTimeouts().get(10, TimeUnit.SECONDS);
        assertThatThrownBy(() -> expired.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertProduceRejected();

        siblingResponse.complete(new ProduceLogResponse());
        sibling.get(10, TimeUnit.SECONDS);
        assertThatThrownBy(forwarding::close).isInstanceOf(TimeoutException.class);
        assertThat(payload.isFreed()).isFalse();
        service.fetchResponse.complete(new FetchLogResponse());
        fetch.get(10, TimeUnit.SECONDS).getParsedByteBuf().release();

        rpcClient.close();
        forwarding.close();
        assertThat(payload.isFreed()).isTrue();
        delayedResponse.complete(new ProduceLogResponse());
    }

    @Test
    void testDisconnectedWritesBlockNewRequestsUntilTheirChargesExpire() throws Exception {
        CompletableFuture<ProduceLogResponse> first = produce();
        CompletableFuture<ProduceLogResponse> firstResponse = service.nextProduce();
        CompletableFuture<ProduceLogResponse> second = produce();
        CompletableFuture<ProduceLogResponse> secondResponse = service.nextProduce();

        rpcClient.disconnect(node).get(10, TimeUnit.SECONDS);
        firstResponse.complete(new ProduceLogResponse());
        secondResponse.complete(new ProduceLogResponse());
        assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(NetworkException.class);
        assertThatThrownBy(() -> second.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(NetworkException.class);

        triggerNextExpiration();
        assertProduceRejected();
        triggerNextExpiration();
        CompletableFuture<ProduceLogResponse> next = produce();
        service.nextProduce().complete(new ProduceLogResponse());
        next.get(10, TimeUnit.SECONDS);
    }

    private CompletableFuture<ProduceLogResponse> produce() {
        return produce(MemorySegment.wrap(new byte[] {42}), LONG_DEADLINE);
    }

    private CompletableFuture<ProduceLogResponse> produce(MemorySegment payload, long deadline) {
        ProduceLogRequest request =
                new ProduceLogRequest().setTableId(42L).setAcks(-1).setTimeoutMs(1);
        request.addBucketsReq()
                .setPartitionId(101L)
                .setBucketId(0)
                .setRecordsBytesView(new MemorySegmentBytesView(payload, 0, payload.size()));
        return forwarding.produceLog(node, request, deadline, payload::free);
    }

    private void assertProduceRejected() {
        MemorySegment rejected = MemorySegment.wrap(new byte[] {42});
        assertThatThrownBy(() -> produce(rejected, LONG_DEADLINE).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(RejectedExecutionException.class);
        assertThat(rejected.isFreed()).isTrue();
    }

    private void triggerNextExpiration() throws Exception {
        // The requests have finished. Only their independent one-day retention timers remain.
        RunnableScheduledFuture<?> expiration =
                (RunnableScheduledFuture<?>) control.getQueue().element();
        assertThat(expiration.getDelay(TimeUnit.HOURS)).isBetween(23L, 24L);
        assertThat(control.remove(expiration)).isTrue();
        control.execute(expiration);
        expiration.get(10, TimeUnit.SECONDS);
    }

    private static final class ControlledTabletGateway extends TestingTabletGatewayService {
        private final BlockingQueue<CompletableFuture<ProduceLogResponse>> produces =
                new LinkedBlockingQueue<>();
        private final CompletableFuture<Void> fetchStarted = new CompletableFuture<>();
        private final CompletableFuture<FetchLogResponse> fetchResponse = new CompletableFuture<>();

        @Override
        public CompletableFuture<ProduceLogResponse> produceLog(ProduceLogRequest request) {
            CompletableFuture<ProduceLogResponse> response = new CompletableFuture<>();
            produces.add(response);
            return response;
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            fetchStarted.complete(null);
            return fetchResponse;
        }

        private CompletableFuture<ProduceLogResponse> nextProduce() throws InterruptedException {
            CompletableFuture<ProduceLogResponse> response = produces.poll(10, TimeUnit.SECONDS);
            assertThat(response).as("Produce reached the server").isNotNull();
            return response;
        }
    }
}
