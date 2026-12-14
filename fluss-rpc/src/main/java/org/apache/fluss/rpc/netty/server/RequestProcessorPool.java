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

import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.rpc.RpcGatewayService;
import org.apache.fluss.rpc.protocol.NetworkProtocolPlugin;
import org.apache.fluss.rpc.protocol.RequestType;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.apache.fluss.utils.Preconditions.checkState;

/** A worker thread pool that contains a fixed number of threads to process incoming requests. */
final class RequestProcessorPool {
    private static final Logger LOG = LoggerFactory.getLogger(RequestProcessorPool.class);

    private static final String PROCESSOR_INDEX = "processor_index";
    // Bounds per-connection prefetch so one hot connection cannot monopolize the group quota while
    // keeping enough pipeline depth (matching default client in-flight pipelining) to avoid idle
    // bubbles between worker claim and EventLoop resume.
    private static final int DEFAULT_MAX_PENDING_REQUESTS_PER_CONNECTION = 5;

    private final RequestChannel[] requestChannels;
    private final RequestProcessor[] processors;
    private final String threadName;

    private ExecutorService workerPool;
    private CompletableFuture<Void> closeFuture;

    public RequestProcessorPool(
            int numProcessors,
            int totalQueueCapacity,
            RpcGatewayService service,
            RequestHandler<?>[] requestHandlers,
            RequestsMetrics requestsMetrics,
            int processorIndexOffset,
            String threadName) {
        this.processors = new RequestProcessor[numProcessors];
        this.requestChannels =
                RequestChannel.forGroup(
                        numProcessors,
                        totalQueueCapacity,
                        DEFAULT_MAX_PENDING_REQUESTS_PER_CONNECTION);
        this.threadName = threadName;

        for (int i = 0; i < numProcessors; i++) {
            RequestChannel requestChannel = requestChannels[i];
            int processorIndex = processorIndexOffset + i;
            processors[i] =
                    new RequestProcessor(processorIndex, requestChannel, service, requestHandlers);
            requestsMetrics.gauge(
                    PROCESSOR_INDEX,
                    String.valueOf(processorIndex),
                    MetricNames.REQUEST_QUEUE_SIZE,
                    requestChannel::requestsCount);
        }
    }

    public int getRequestQueueSize() {
        return Arrays.stream(requestChannels).mapToInt(RequestChannel::requestsCount).sum();
    }

    public RequestChannel[] getRequestChannels() {
        return requestChannels;
    }

    public synchronized void start() {
        checkState(closeFuture == null, "Request processor pool has already been closed.");
        this.workerPool =
                Executors.newFixedThreadPool(
                        processors.length, new ExecutorThreadFactory(threadName));
        for (RequestProcessor processor : processors) {
            workerPool.execute(processor);
        }
    }

    public synchronized CompletableFuture<Void> closeAsync() {
        if (closeFuture != null) {
            return closeFuture;
        }
        LOG.info("Shutting down Fluss request processor pool.");
        List<CompletableFuture<Void>> shutdownFutures = new ArrayList<>();
        if (workerPool != null) {
            for (RequestProcessor processor : processors) {
                processor.initiateShutdown();
                shutdownFutures.add(processor.getShutdownFuture());
            }
        }
        closeFuture =
                FutureUtils.runAfterwards(
                        FutureUtils.completeAll(shutdownFutures),
                        () -> {
                            if (workerPool != null) {
                                workerPool.shutdown();
                            }
                        });
        return closeFuture;
        // service and requestChannel shutdown is handled outside.
    }

    static RequestHandler<?>[] createRequestHandlers(
            List<NetworkProtocolPlugin> protocolPlugins, RpcGatewayService service) {
        int maxRequestTypeId =
                Arrays.stream(RequestType.values())
                        .mapToInt(type -> type.id)
                        .max()
                        .orElseThrow(() -> new IllegalStateException("No response type found."));
        RequestHandler<?>[] requestHandlers = new RequestHandler[maxRequestTypeId + 1];
        for (NetworkProtocolPlugin protocol : protocolPlugins) {
            RequestHandler<?> requestHandler = protocol.createRequestHandler(service);
            int id = requestHandler.requestType().id;
            if (requestHandlers[id] != null) {
                throw new IllegalStateException(
                        "Duplicate protocol found for request type id " + id + ".");
            }
            requestHandlers[id] = requestHandler;
        }
        return requestHandlers;
    }
}
