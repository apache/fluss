/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.kafka;

import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.rpc.netty.server.FlussRequest;
import org.apache.fluss.rpc.netty.server.NettyServerHandler;
import org.apache.fluss.rpc.netty.server.RequestChannel;
import org.apache.fluss.rpc.protocol.ApiManager;
import org.apache.fluss.rpc.protocol.MessageCodec;
import org.apache.fluss.security.auth.PlainTextAuthenticationPlugin;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelHandlerContext;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelOutboundHandlerAdapter;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelPromise;
import org.apache.fluss.shaded.netty4.io.netty.channel.embedded.EmbeddedChannel;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.RequestUtils;
import org.apache.kafka.common.requests.ResponseHeader;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.rpc.netty.server.KafkaMetricsTestUtils.createRequestMetrics;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests response ordering and ownership in {@link KafkaCommandDecoder}. */
class KafkaCommandDecoderTest {

    @Test
    public void testUnsupportedApiVersionsRequestReturnsVersionZeroErrorResponse()
            throws Exception {
        RequestChannel requestChannel = new RequestChannel(1);
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        new KafkaCommandDecoder(
                                requestChannel, "KAFKA_EXTERNAL", null, createRequestMetrics()));
        short unsupportedVersion = (short) (ApiKeys.API_VERSIONS.latestVersion() + 1);
        RequestHeader header =
                new RequestHeader(ApiKeys.API_VERSIONS, unsupportedVersion, "client", 42);
        // The unsupported request body must not be decoded. A version-zero body is empty.
        ByteBuf requestBuffer =
                serialize(header, new ApiVersionsRequest.Builder().build((short) 0));
        KafkaRequest request = null;
        ByteBuf responseBuffer = null;
        try (KafkaRequestHandler handler =
                new KafkaRequestHandler(
                        new KafkaTopicMapper(new Configuration()),
                        query -> {
                            throw new AssertionError("Unexpected metadata lookup");
                        },
                        command -> {
                            throw new AssertionError("Unexpected produce request");
                        })) {
            channel.writeInbound(requestBuffer);
            request = (KafkaRequest) requestChannel.pollRequest(1000);
            assertThat(request).isNotNull();
            assertThat(request.apiVersion()).isEqualTo(unsupportedVersion);
            assertThat(request.listenerName()).isEqualTo("KAFKA_EXTERNAL");
            ApiVersionsRequest parsedRequest = request.request();
            assertThat(parsedRequest.hasUnsupportedRequestVersion()).isTrue();
            assertThat(parsedRequest.version()).isZero();

            handler.processRequest(request);
            request.releaseBuffer();
            channel.runPendingTasks();

            responseBuffer = channel.readOutbound();
            assertThat(responseBuffer).isNotNull();
            ByteBuffer responseBytes = responseBuffer.nioBuffer();
            assertThat(ResponseHeader.parse(responseBytes, (short) 0).correlationId())
                    .isEqualTo(42);
            ApiVersionsResponse response = ApiVersionsResponse.parse(responseBytes, (short) 0);
            assertThat(response.data().errorCode()).isEqualTo(Errors.UNSUPPORTED_VERSION.code());
            assertThat(responseBytes.hasRemaining()).isFalse();
            assertThat(requestBuffer.refCnt()).isZero();
            assertThat(channel.isActive()).isTrue();
        } finally {
            if (responseBuffer != null) {
                responseBuffer.release();
            }
            if (request != null) {
                request.releaseBuffer();
            }
            channel.finishAndReleaseAll();
            if (requestBuffer.refCnt() > 0) {
                requestBuffer.release();
            }
        }
    }

    @Test
    void testDisconnectKeepsProduceRecordsReadableUntilWorkerRelease() {
        RequestChannel requestChannel = new RequestChannel(100);
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        new KafkaCommandDecoder(
                                requestChannel, "KAFKA", null, createRequestMetrics()));
        short produceVersion = ApiKeys.PRODUCE.latestVersion();
        byte[] value = {1, 2, 3};
        MemoryRecords records =
                MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(value));
        ProduceRequestData data = new ProduceRequestData().setAcks((short) 1).setTimeoutMs(1000);
        data.topicData()
                .add(
                        new ProduceRequestData.TopicProduceData()
                                .setName("topic")
                                .setPartitionData(
                                        Collections.singletonList(
                                                new ProduceRequestData.PartitionProduceData()
                                                        .setIndex(0)
                                                        .setRecords(records))));
        ProduceRequest produceRequest = new ProduceRequest(data, produceVersion);
        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, produceVersion, "client", 1);
        ByteBuf requestBuffer = serialize(header, produceRequest);

        try {
            channel.writeInbound(requestBuffer);
            KafkaRequest queuedRequest = (KafkaRequest) requestChannel.pollRequest(1000);
            assertThat(queuedRequest).isNotNull();
            assertThat(requestBuffer.refCnt()).isOne();

            channel.close();
            channel.runPendingTasks();

            assertThat(queuedRequest.cancelled()).isTrue();
            try {
                assertThat(requestBuffer.refCnt()).isPositive();
                ProduceRequest parsed = queuedRequest.request();
                MemoryRecords input =
                        (MemoryRecords)
                                parsed.data()
                                        .topicData()
                                        .iterator()
                                        .next()
                                        .partitionData()
                                        .get(0)
                                        .records();
                assertThat(input.records().iterator().next().value())
                        .isEqualTo(ByteBuffer.wrap(value));
            } finally {
                queuedRequest.releaseBuffer();
                requestChannel.requestFinished();
            }
            assertThat(requestBuffer.refCnt()).isZero();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    public void testAcksZeroSuppressesResponseAndUnblocksFollowingResponse() {
        RequestChannel requestChannel = new RequestChannel(100);
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        new KafkaCommandDecoder(
                                requestChannel, "KAFKA", null, createRequestMetrics()));
        short produceVersion = ApiKeys.PRODUCE.latestVersion();
        ProduceRequest produceRequest =
                new ProduceRequest(
                        new ProduceRequestData().setAcks((short) 0).setTimeoutMs(1000),
                        produceVersion);
        RequestHeader produceHeader =
                new RequestHeader(ApiKeys.PRODUCE, produceVersion, "client", 1);
        ByteBuf produceBuffer = serialize(produceHeader, produceRequest);

        short apiVersionsVersion = ApiKeys.API_VERSIONS.latestVersion();
        ApiVersionsRequest apiVersionsRequest =
                new ApiVersionsRequest.Builder(
                                new ApiVersionsRequestData(),
                                apiVersionsVersion,
                                apiVersionsVersion)
                        .build();
        RequestHeader apiVersionsHeader =
                new RequestHeader(ApiKeys.API_VERSIONS, apiVersionsVersion, "client", 2);
        ByteBuf apiVersionsBuffer = serialize(apiVersionsHeader, apiVersionsRequest);

        try {
            channel.writeInbound(produceBuffer);
            channel.writeInbound(apiVersionsBuffer);
            KafkaRequest first = (KafkaRequest) requestChannel.pollRequest(1000);
            requestChannel.requestFinished();
            KafkaRequest second = (KafkaRequest) requestChannel.pollRequest(1000);
            assertThat(first).isNotNull();
            assertThat(second).isNotNull();

            // Simulate the worker releasing input after synchronous conversion, before either
            // asynchronous response is complete.
            first.releaseBuffer();
            second.releaseBuffer();

            second.complete(new ApiVersionsResponse(new ApiVersionsResponseData()));
            channel.runPendingTasks();
            Object blockedResponse = channel.readOutbound();
            assertThat(blockedResponse).isNull();

            first.complete(new ProduceResponse(new ProduceResponseData()));
            channel.runPendingTasks();

            ByteBuf response = channel.readOutbound();
            try {
                assertThat(response).isNotNull();
                ResponseHeader responseHeader =
                        ResponseHeader.parse(
                                response.nioBuffer(),
                                apiVersionsHeader.toResponseHeader().headerVersion());
                assertThat(responseHeader.correlationId()).isEqualTo(2);
                Object additionalResponse = channel.readOutbound();
                assertThat(additionalResponse).isNull();
            } finally {
                if (response != null) {
                    response.release();
                }
            }

            assertThat(produceBuffer.refCnt()).isZero();
            assertThat(apiVersionsBuffer.refCnt()).isZero();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void testFlussAndKafkaShareBackpressureAndDrainDisconnectedRequests() {
        RequestChannel worker = new RequestChannel(2);
        EmbeddedChannel fluss =
                new EmbeddedChannel(
                        new NettyServerHandler(
                                worker,
                                new ApiManager(ServerType.TABLET_SERVER),
                                "FLUSS",
                                false,
                                createRequestMetrics(),
                                new PlainTextAuthenticationPlugin.PlainTextServerAuthenticator())) {
                    @Override
                    protected SocketAddress remoteAddress0() {
                        return new InetSocketAddress("127.0.0.1", 8000);
                    }
                };
        EmbeddedChannel firstKafka = kafkaConnection(worker);
        EmbeddedChannel secondKafka = kafkaConnection(worker);
        org.apache.fluss.rpc.protocol.ApiKeys versions =
                org.apache.fluss.rpc.protocol.ApiKeys.API_VERSIONS;
        ByteBuf firstKafkaFrame = kafkaVersionsFrame(1);
        try {
            fluss.writeInbound(
                    MessageCodec.encodeRequest(
                            fluss.alloc(),
                            versions.id,
                            versions.highestSupportedVersion,
                            1,
                            new org.apache.fluss.rpc.messages.ApiVersionsRequest()
                                    .setClientSoftwareName("backpressure-test")
                                    .setClientSoftwareVersion("1")));
            firstKafka.writeInbound(firstKafkaFrame);
            assertThat(fluss.config().isAutoRead()).isTrue();
            assertThat(firstKafka.config().isAutoRead()).isFalse();
            secondKafka.writeInbound(kafkaVersionsFrame(2));
            assertThat(worker.requestsCount()).isEqualTo(3);
            assertThat(secondKafka.config().isAutoRead()).isFalse();

            firstKafka.close();
            assertThat(firstKafkaFrame.refCnt()).isOne();

            FlussRequest first = (FlussRequest) worker.pollRequest(0);
            assertThat(first).isNotNull();
            first.releaseBuffer();
            secondKafka.runPendingTasks();
            assertThat(secondKafka.config().isAutoRead()).isFalse();
            worker.requestFinished();

            KafkaRequest disconnected = (KafkaRequest) worker.pollRequest(0);
            assertThat(disconnected.cancelled()).isTrue();
            disconnected.releaseBuffer();
            assertThat(firstKafkaFrame.refCnt()).isZero();
            secondKafka.runPendingTasks();
            assertThat(secondKafka.config().isAutoRead()).isTrue();
            worker.requestFinished();

            KafkaRequest second = (KafkaRequest) worker.pollRequest(0);
            assertThat(second).isNotNull();
            assertThat(second.header().correlationId()).isEqualTo(2);
            second.releaseBuffer();
            worker.requestFinished();
            secondKafka.runPendingTasks();
            assertThat(secondKafka.config().isAutoRead()).isTrue();
        } finally {
            fluss.finishAndReleaseAll();
            firstKafka.finishAndReleaseAll();
            secondKafka.finishAndReleaseAll();
        }
    }

    @Test
    void testClosedConnectionRejectsDecodedKafkaRequest() {
        AtomicReference<RequestChannel.Connection> connection = new AtomicReference<>();
        RequestChannel worker =
                new RequestChannel(1) {
                    @Override
                    public Connection newConnection(Runnable onResume) {
                        connection.set(super.newConnection(onResume));
                        return connection.get();
                    }
                };
        EmbeddedChannel channel = kafkaConnection(worker);
        connection.get().close();
        ByteBuf frame = kafkaVersionsFrame(1);
        try {
            channel.writeInbound(frame);
            assertThat(channel.isActive()).isFalse();
            assertThat(worker.requestsCount()).isZero();
            assertThat(frame.refCnt()).isZero();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void testStaleResumeAndDecodedFramesAfterLogicalClose() {
        RequestChannel worker = new RequestChannel(1);
        EmbeddedChannel channel = kafkaConnection(worker);
        ChannelOutboundHandlerAdapter deferClose =
                new ChannelOutboundHandlerAdapter() {
                    @Override
                    public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
                        promise.setSuccess();
                    }
                };
        channel.pipeline().addFirst(deferClose);
        ByteBuf malformed = Unpooled.buffer(1).writeByte(0);
        ByteBuf next = kafkaVersionsFrame(2);
        try {
            channel.writeInbound(kafkaVersionsFrame(1));
            assertThat(channel.config().isAutoRead()).isFalse();
            KafkaRequest first = (KafkaRequest) worker.pollRequest(0);
            first.releaseBuffer();
            worker.requestFinished();
            channel.pipeline().fireChannelRead(malformed);
            channel.pipeline().fireChannelRead(next);
            assertThat(first.cancelled()).isTrue();
            channel.runPendingTasks();
            assertThat(channel.isActive()).isTrue();
            assertThat(channel.config().isAutoRead()).isFalse();
            assertThat(worker.requestsCount()).isZero();
            assertThat(malformed.refCnt()).isZero();
            assertThat(next.refCnt()).isZero();
        } finally {
            channel.pipeline().remove(deferClose);
            channel.finishAndReleaseAll();
        }
    }

    private static EmbeddedChannel kafkaConnection(RequestChannel worker) {
        return new EmbeddedChannel(
                new KafkaCommandDecoder(worker, "KAFKA", null, createRequestMetrics()));
    }

    private static ByteBuf kafkaVersionsFrame(int correlationId) {
        ApiVersionsRequest request = new ApiVersionsRequest.Builder().build((short) 0);
        return serialize(
                new RequestHeader(ApiKeys.API_VERSIONS, (short) 0, "client", correlationId),
                request);
    }

    private static ByteBuf serialize(RequestHeader header, AbstractRequest request) {
        ByteBuffer serialized =
                RequestUtils.serialize(
                        header.data(), header.headerVersion(), request.data(), request.version());
        return Unpooled.wrappedBuffer(serialized);
    }
}
