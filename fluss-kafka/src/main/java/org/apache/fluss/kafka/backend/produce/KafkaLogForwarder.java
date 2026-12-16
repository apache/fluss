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

package org.apache.fluss.kafka.backend.produce;

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.MessageCodec;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;

import javax.annotation.concurrent.ThreadSafe;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Bounds partitioned Kafka writes sent through the TabletServer's shared RPC client. */
@ThreadSafe
final class KafkaLogForwarder implements AutoCloseable {
    private final RpcClient rpcClient;
    private final long maxInflightBytes;
    private final AtomicLong inflightBytes = new AtomicLong();
    private volatile boolean closed;

    KafkaLogForwarder(Configuration conf, RpcClient rpcClient) {
        this.rpcClient = checkNotNull(rpcClient);
        maxInflightBytes =
                conf.get(ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES).getBytes();
        checkArgument(maxInflightBytes > 0, "The Kafka forwarding byte limit must be positive.");
    }

    static long estimatedFrameBytes(ProduceLogRequest request) {
        // The generated request sums bucket sizes in an int. A large group can wrap positive.
        long bucketBytes = 0;
        for (PbProduceLogReqForBucket bucket : request.getBucketsReqsList()) {
            bucketBytes += Integer.toUnsignedLong(bucket.totalSize());
        }
        int bodyBytes = request.totalSize();
        long frameBytes = Integer.BYTES + MessageCodec.REQUEST_HEADER_LENGTH + (long) bodyBytes;
        if (bodyBytes < bucketBytes || frameBytes > Integer.MAX_VALUE) {
            throw new RecordTooLargeException(
                    "Native forwarding frame exceeds the RPC size limit.");
        }
        return frameBytes;
    }

    /** Admits all leader frames for a Kafka partition batch before any of them are sent. */
    void reserve(long totalBytes) {
        checkArgument(totalBytes > 0, "The Kafka forwarding reservation must be positive.");
        if (totalBytes > maxInflightBytes) {
            throw new RecordTooLargeException(
                    "Native forwarding batch exceeds " + maxInflightBytes + " bytes.");
        }
        long current;
        do {
            current = inflightBytes.get();
            if (closed || totalBytes > maxInflightBytes - current) {
                throw new RejectedExecutionException(
                        "Kafka forwarding is closed or its in-flight budget is exhausted.");
            }
        } while (!inflightBytes.compareAndSet(current, current + totalBytes));
        if (closed) {
            release(totalBytes);
            throw new RejectedExecutionException("Kafka forwarding is closed.");
        }
    }

    /** Takes ownership of the frame's reservation, including when sending fails synchronously. */
    CompletableFuture<ProduceLogResponse> sendReserved(
            ServerNode node, ProduceLogRequest request, long frameBytes) {
        CompletableFuture<ApiMessage> rawFuture;
        try {
            if (closed) {
                throw new RejectedExecutionException("Kafka forwarding is closed.");
            }
            rawFuture = checkNotNull(rpcClient.sendRequest(node, ApiKeys.PRODUCE_LOG, request));
        } catch (Throwable failure) {
            release(frameBytes);
            return FutureUtils.completedExceptionally(failure);
        }
        // Keep the release callback on the raw RPC even if the caller cancels its result.
        return rawFuture
                .whenComplete((response, failure) -> release(frameBytes))
                .thenApply(ProduceLogResponse.class::cast);
    }

    void release(long bytes) {
        inflightBytes.addAndGet(-bytes);
    }

    /** Stops admitting new RPCs. Each outstanding RPC releases its budget on completion. */
    @Override
    public void close() {
        closed = true;
    }
}
