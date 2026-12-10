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

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Bounds partitioned Kafka writes sent through the TabletServer's shared RPC client. */
@ThreadSafe
final class KafkaLogForwarder implements AutoCloseable {
    private final RpcClient rpcClient;
    private final int maxInflightRequests;
    private final long maxInflightBytes;
    private final int maxRequestsPerEndpoint;
    private final Map<InetSocketAddress, Integer> requestsPerEndpoint = new HashMap<>();
    private int inflightRequests;
    private long inflightBytes;
    private boolean closed;

    KafkaLogForwarder(Configuration conf, RpcClient rpcClient) {
        this.rpcClient = checkNotNull(rpcClient);
        maxInflightRequests = conf.get(PartitionedWriteOptions.MAX_INFLIGHT_REQUESTS);
        maxInflightBytes = conf.get(PartitionedWriteOptions.MAX_INFLIGHT_BYTES).getBytes();
        maxRequestsPerEndpoint =
                conf.get(PartitionedWriteOptions.MAX_INFLIGHT_REQUESTS_PER_ENDPOINT);
        checkArgument(
                maxInflightRequests > 0 && maxInflightBytes > 0 && maxRequestsPerEndpoint > 0,
                "Kafka forwarding limits must be positive.");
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

    CompletableFuture<ProduceLogResponse> send(ServerNode node, ProduceLogRequest request) {
        long bytes = estimatedFrameBytes(request);
        InetSocketAddress endpoint = InetSocketAddress.createUnresolved(node.host(), node.port());
        synchronized (this) {
            int endpointRequests = requestsPerEndpoint.getOrDefault(endpoint, 0);
            if (closed
                    || inflightRequests >= maxInflightRequests
                    || bytes > maxInflightBytes - inflightBytes
                    || endpointRequests >= maxRequestsPerEndpoint) {
                return FutureUtils.completedExceptionally(
                        new RejectedExecutionException(
                                "Kafka forwarding is closed or its in-flight budget is exhausted."));
            }
            inflightRequests++;
            inflightBytes += bytes;
            requestsPerEndpoint.put(endpoint, endpointRequests + 1);
        }

        CompletableFuture<ApiMessage> rawFuture;
        try {
            rawFuture = checkNotNull(rpcClient.sendRequest(node, ApiKeys.PRODUCE_LOG, request));
        } catch (Throwable failure) {
            release(endpoint, bytes);
            return FutureUtils.completedExceptionally(failure);
        }
        // Keep the release callback on the raw RPC even if the caller cancels its result.
        return rawFuture
                .whenComplete((response, failure) -> release(endpoint, bytes))
                .thenApply(ProduceLogResponse.class::cast);
    }

    private synchronized void release(InetSocketAddress endpoint, long bytes) {
        inflightRequests--;
        inflightBytes -= bytes;
        requestsPerEndpoint.compute(endpoint, (key, count) -> count == 1 ? null : count - 1);
    }

    /** Stops admitting new RPCs. Each outstanding RPC releases its budget on completion. */
    @Override
    public synchronized void close() {
        closed = true;
    }
}
