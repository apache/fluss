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

package org.apache.fluss.rpc.netty.server;

import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.GenericMetricGroup;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.RequestType;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;
import org.apache.fluss.shaded.netty4.io.netty.channel.embedded.EmbeddedChannel;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.rpc.netty.server.RequestsMetrics.KAFKA_PRODUCE_REQUEST_NAME;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the synchronous request processor time independently of asynchronous response completion.
 */
class RequestProcessorMetricsTest {

    @Test
    void recordsWorkerTimeByRequestTypeBeforeResponseCompletesAndOnFailure() throws Exception {
        RequestsMetricsTest.RecordingMetricRegistry registry =
                new RequestsMetricsTest.RecordingMetricRegistry();
        RequestsMetrics requestsMetrics =
                RequestsMetrics.createTabletServerRequestMetrics(
                        new GenericMetricGroup(registry, null, "tabletserver"));
        requestsMetrics.registerKafkaRequestMetrics();
        RequestChannel channel = new RequestChannel(10);
        ManualClock clock = new ManualClock();
        RequestHandler<?>[] handlers = new RequestHandler<?>[RequestType.values().length - 1];
        handlers[RequestType.FLUSS.id] =
                new RequestHandler<FlussRequest>() {
                    @Override
                    public RequestType requestType() {
                        return RequestType.FLUSS;
                    }

                    @Override
                    public void processRequest(FlussRequest request) {
                        if (request.getApiKey() == ApiKeys.PREFIX_LOOKUP.id) {
                            clock.advanceTime(2500, TimeUnit.NANOSECONDS);
                            request.fail(new IllegalStateException("test failure"));
                        } else if (request.getApiKey() == ApiKeys.LOOKUP.id) {
                            clock.advanceTime(3000, TimeUnit.NANOSECONDS);
                            throw new IllegalStateException("handler failure");
                        } else {
                            clock.advanceTime(1200, TimeUnit.NANOSECONDS);
                        }
                    }
                };
        handlers[RequestType.KAFKA.id] =
                new RequestHandler<TestingKafkaRequest>() {
                    @Override
                    public RequestType requestType() {
                        return RequestType.KAFKA;
                    }

                    @Override
                    public void processRequest(TestingKafkaRequest request) {
                        clock.advanceTime(4000, TimeUnit.NANOSECONDS);
                    }
                };
        RequestProcessor processor =
                new RequestProcessor(
                        0, channel, new TestingTabletGatewayService(), handlers, clock);
        CompletableFuture<ApiMessage> pendingResponse = new CompletableFuture<>();
        CompletableFuture<ApiMessage> failedResponse = new CompletableFuture<>();
        EmbeddedChannel transport = new EmbeddedChannel();
        RequestChannel.Connection connection = channel.newConnection(transport);
        submit(
                connection,
                newRequest(
                        requestsMetrics,
                        ApiKeys.GET_METADATA,
                        new MetadataRequest(),
                        pendingResponse));
        submit(
                connection,
                newRequest(
                        requestsMetrics,
                        ApiKeys.PREFIX_LOOKUP,
                        new PrefixLookupRequest(),
                        failedResponse));
        submit(
                connection,
                newRequest(
                        requestsMetrics,
                        ApiKeys.LOOKUP,
                        new LookupRequest(),
                        new CompletableFuture<>()));
        submit(
                connection,
                new TestingKafkaRequest(
                        requestsMetrics.getMetrics(KAFKA_PRODUCE_REQUEST_NAME).get()));
        channel.group.close();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> processorTask = executor.submit(processor);
            processor.getShutdownFuture().get(5, TimeUnit.SECONDS);
            processorTask.get(5, TimeUnit.SECONDS);

            assertThat(pendingResponse).isNotDone();
            assertThat(failedResponse).isCompletedExceptionally();
            assertRecordedTime(registry, "metadata", 1L);
            assertRecordedTime(registry, "prefixLookup", 2L);
            assertRecordedTime(registry, "lookup", 3L);
            assertRecordedTime(registry, KAFKA_PRODUCE_REQUEST_NAME, 4L);
        } finally {
            executor.shutdownNow();
            transport.finishAndReleaseAll();
        }
    }

    private static void submit(RequestChannel.Connection connection, RpcRequest request) {
        assertThat(connection.enqueue(request)).isTrue();
    }

    private static FlussRequest newRequest(
            RequestsMetrics requestsMetrics,
            ApiKeys apiKey,
            ApiMessage message,
            CompletableFuture<ApiMessage> response) {
        FlussRequest request =
                new FlussRequest(
                        apiKey.id,
                        (short) 0,
                        1,
                        null,
                        message,
                        Unpooled.EMPTY_BUFFER,
                        "FLUSS",
                        true,
                        null,
                        null,
                        response);
        request.setMetrics(requestsMetrics.getMetrics(request).orElse(null));
        return request;
    }

    private static void assertRecordedTime(
            RequestsMetricsTest.RecordingMetricRegistry registry,
            String requestType,
            long expectedTimeUs) {
        Histogram histogram =
                (Histogram)
                        registry.metrics(MetricNames.REQUEST_SYNC_PROCESS_TIME_US, requestType)
                                .get(0)
                                .metric;
        Counter sum =
                (Counter)
                        registry.metrics(MetricNames.REQUEST_SYNC_PROCESS_TIME_US_SUM, requestType)
                                .get(0)
                                .metric;
        assertThat(histogram.getCount()).isEqualTo(1);
        assertThat(histogram.getStatistics().getValues()).containsExactly(expectedTimeUs);
        assertThat(sum.getCount()).isEqualTo(expectedTimeUs);
    }

    /** A non-Fluss request that carries its metrics, as Kafka requests do. */
    private static class TestingKafkaRequest implements RpcRequest {
        private final RequestsMetrics.Metrics metrics;

        private TestingKafkaRequest(RequestsMetrics.Metrics metrics) {
            this.metrics = metrics;
        }

        @Override
        public RequestType getRequestType() {
            return RequestType.KAFKA;
        }

        @Override
        public void releaseBuffer() {}

        @Nullable
        @Override
        public RequestsMetrics.Metrics getMetrics() {
            return metrics;
        }
    }
}
