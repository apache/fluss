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

package org.apache.fluss.kafka;

import org.apache.fluss.kafka.security.KafkaSaslConnection;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.rpc.netty.server.RpcRequest;
import org.apache.fluss.rpc.protocol.RequestType;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelHandlerContext;
import org.apache.fluss.shaded.netty4.io.netty.util.ReferenceCountUtil;

import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Represents a request received from Kafka protocol channel. */
public class KafkaRequest implements RpcRequest {
    private static final AtomicLong ID_GENERATOR = new AtomicLong(0);

    private final ApiKeys apiKey;
    private final short apiVersion;
    private final long requestId = ID_GENERATOR.getAndIncrement();
    private final RequestHeader header;
    private final AbstractRequest request;
    private final String listenerName;
    private final KafkaSaslConnection saslConnection;
    private final FlussPrincipal principal;
    private final ByteBuf buffer;
    private final ChannelHandlerContext ctx;
    private final long startTimeMs;
    private final int requestBytes;
    private volatile long requestDequeTimeMs;
    private volatile long requestCompletedTimeMs;
    private final CompletableFuture<AbstractResponse> future;
    private final AtomicBoolean bufferReleased = new AtomicBoolean();
    private volatile boolean cancelled = false;
    private volatile boolean closeConnectionAfterResponse;
    // Set once by the decoder before the request is published through the queue.
    @Nullable private RequestsMetrics.Metrics metrics;

    /** Creates a request that snapshots identity from the supplied connection security state. */
    protected KafkaRequest(
            ApiKeys apiKey,
            short apiVersion,
            RequestHeader header,
            AbstractRequest request,
            String listenerName,
            KafkaSaslConnection saslConnection,
            ByteBuf buffer,
            ChannelHandlerContext ctx,
            CompletableFuture<AbstractResponse> future) {
        this.apiKey = apiKey;
        this.apiVersion = apiVersion;
        this.header = header;
        this.request = request;
        this.listenerName = listenerName;
        this.saslConnection = saslConnection;
        this.principal = saslConnection.principal();
        this.buffer = buffer.retain();
        this.ctx = ctx;
        this.startTimeMs = System.currentTimeMillis();
        this.requestBytes = buffer.readableBytes();
        this.future = future;
    }

    @Override
    public RequestType getRequestType() {
        return RequestType.KAFKA;
    }

    @Override
    public void releaseBuffer() {
        if (bufferReleased.compareAndSet(false, true)) {
            ReferenceCountUtil.safeRelease(buffer);
        }
    }

    @Nullable
    @Override
    public RequestsMetrics.Metrics getMetrics() {
        return metrics;
    }

    void setMetrics(@Nullable RequestsMetrics.Metrics metrics) {
        this.metrics = metrics;
    }

    public ApiKeys apiKey() {
        return apiKey;
    }

    public short apiVersion() {
        return apiVersion;
    }

    public long requestId() {
        return requestId;
    }

    public RequestHeader header() {
        return header;
    }

    public <T> T request() {
        return (T) request;
    }

    public String listenerName() {
        return listenerName;
    }

    /** Returns the connection-level SASL state associated with this request. */
    public KafkaSaslConnection saslConnection() {
        return saslConnection;
    }

    /** Returns the principal captured when this request was parsed. */
    public FlussPrincipal principal() {
        return principal;
    }

    public ChannelHandlerContext ctx() {
        return ctx;
    }

    public long startTimeMs() {
        return startTimeMs;
    }

    public CompletableFuture<AbstractResponse> future() {
        return future;
    }

    public void complete(AbstractResponse response) {
        requestCompletedTimeMs = System.currentTimeMillis();
        future.complete(response);
    }

    public void fail(Throwable t) {
        future.completeExceptionally(t);
    }

    public void cancel() {
        cancelled = true;
    }

    public boolean cancelled() {
        return cancelled;
    }

    /** Marks this request so the channel closes only after its response has been flushed. */
    public void closeConnectionAfterResponse() {
        closeConnectionAfterResponse = true;
    }

    /** Returns whether the channel must close after this request's response is flushed. */
    public boolean shouldCloseConnectionAfterResponse() {
        return closeConnectionAfterResponse;
    }

    public ByteBuf responseBuffer() {
        try {
            AbstractResponse response = future.join();
            return serialize(response);
        } catch (Throwable t) {
            AbstractResponse response = request.getErrorResponse(t);
            return serialize(response);
        } finally {
            releaseBuffer();
        }
    }

    int requestBytes() {
        return requestBytes;
    }

    void setRequestDequeTimeMs(long requestDequeTimeMs) {
        this.requestDequeTimeMs = requestDequeTimeMs;
    }

    long requestDequeTimeMs() {
        return requestDequeTimeMs;
    }

    long requestCompletedTimeMs() {
        return requestCompletedTimeMs;
    }

    boolean failed() {
        if (future.isCompletedExceptionally()) {
            return true;
        }
        for (Map.Entry<Errors, Integer> error : future.join().errorCounts().entrySet()) {
            if (error.getKey() != Errors.NONE && error.getValue() > 0) {
                return true;
            }
        }
        return false;
    }

    private ByteBuf serialize(AbstractResponse response) {
        final ObjectSerializationCache cache = new ObjectSerializationCache();
        ResponseHeader responseHeader = header.toResponseHeader();
        short headerVersion = responseHeader.headerVersion();
        short apiVersion = request.version();
        Message headerData = responseHeader.data();
        int headerSize = headerData.size(cache, headerVersion);
        ApiMessage apiMessage = response.data();
        int messageSize = apiMessage.size(cache, apiVersion);
        final ByteBuf responseBuffer = ctx.alloc().buffer(headerSize + messageSize);
        try {
            responseBuffer.writerIndex(headerSize + messageSize);
            final ByteBuffer nioBuffer = responseBuffer.nioBuffer();
            final ByteBufferAccessor writable = new ByteBufferAccessor(nioBuffer);
            headerData.write(writable, cache, headerVersion);
            apiMessage.write(writable, cache, apiVersion);
            return responseBuffer;
        } catch (Throwable t) {
            ReferenceCountUtil.safeRelease(responseBuffer);
            throw t;
        }
    }
}
