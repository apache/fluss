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

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.testutils.common.CommonTestUtils;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Contract tests for forwarding through a borrowed RPC client. */
class InternalLogWriteClientTest {

    private static final ServerNode FIRST =
            new ServerNode(1, "localhost", 1001, ServerType.TABLET_SERVER);
    private static final ServerNode SECOND =
            new ServerNode(2, "localhost", 1002, ServerType.TABLET_SERVER);
    private static final long SHORT_DEADLINE = TimeUnit.MINUTES.toNanos(1);
    private static final long LONG_DEADLINE = TimeUnit.MINUTES.toNanos(10);

    @Test
    void testCancellingBusinessFutureDoesNotCancelNativeOrReleaseSource() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock())) {
            CompletableFuture<ProduceLogResponse> result =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            CompletableFuture<ApiMessage> call = rpc.nextCall();
            result.cancel(false);
            assertThat(call).isNotDone();
            assertThat(released).hasValue(0);
            call.complete(new ProduceLogResponse());
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertThat(released).hasValue(1);
            assertThat(call).isNotCancelled();
        }
    }

    @Test
    void testFailedAttemptsReleaseTheirNetworkBudgetAfterTtl() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(InternalLogWriteConfig.MAX_UNCONFIRMED_NETWORK_BYTES, new MemorySize(1));
        configuration.set(InternalLogWriteConfig.UNCONFIRMED_NETWORK_BYTES_TTL, Duration.ofDays(1));
        TestingRpcClient rpc = new TestingRpcClient();
        ScheduledThreadPoolExecutor control = new ScheduledThreadPoolExecutor(1);
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client =
                new InternalLogWriteClient(
                        rpc, new InternalLogWriteConfig(configuration), () -> 0L, control)) {
            CompletableFuture<ProduceLogResponse> first =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            CompletableFuture<ApiMessage> firstCall = rpc.nextCall();
            CompletableFuture<ProduceLogResponse> second =
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet);
            CompletableFuture<ApiMessage> secondCall = rpc.nextCall();
            firstCall.completeExceptionally(new IOException("first connection lost"));
            assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IOException.class);
            long charge = client.retainedNetworkBytes();
            assertThat(charge).isPositive();
            secondCall.completeExceptionally(new IOException("second connection lost"));
            assertThatThrownBy(() -> second.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IOException.class);
            assertThat(client.admittedRequests()).isZero();
            assertThat(client.retainedNetworkBytes()).isEqualTo(2 * charge);
            assertRejected(
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet));

            triggerNextExpiration(control);
            assertThat(client.retainedNetworkBytes()).isEqualTo(charge);
            assertRejected(
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet));
            assertThat(rpc.calls).isEmpty();
            triggerNextExpiration(control);
            assertThat(client.retainedNetworkBytes()).isZero();
            CompletableFuture<ProduceLogResponse> next =
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet);
            ProduceLogResponse response = new ProduceLogResponse();
            response.addBucketsResp()
                    .setBucketId(0)
                    .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code());
            rpc.nextCall().complete(response);
            assertThat(next.get(10, TimeUnit.SECONDS)).isSameAs(response);
            assertThat(client.retainedNetworkBytes()).isZero();
            assertThat(released).hasValue(5);
        }
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testCloseCancelsPendingNetworkByteExpiration() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(InternalLogWriteConfig.UNCONFIRMED_NETWORK_BYTES_TTL, Duration.ofDays(1));
        TestingRpcClient rpc = new TestingRpcClient();
        ScheduledThreadPoolExecutor control = new ScheduledThreadPoolExecutor(1);
        RunnableScheduledFuture<?> expiration;
        try (InternalLogWriteClient client =
                new InternalLogWriteClient(
                        rpc, new InternalLogWriteConfig(configuration), () -> 0L, control)) {
            CompletableFuture<ProduceLogResponse> result =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, () -> {});
            rpc.nextCall().completeExceptionally(new IOException("connection lost"));
            assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IOException.class);
            expiration = (RunnableScheduledFuture<?>) control.getQueue().element();
            assertThat(expiration.isDone()).isFalse();
        }
        assertThat(expiration.isCancelled()).isTrue();
        assertThat(control.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        rpc.assertNotClosedOrDisconnected();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTimeoutKeepsRequestWindowUntilNativeCompletion(boolean globalLimit) throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(
                globalLimit
                        ? InternalLogWriteConfig.MAX_REQUESTS
                        : InternalLogWriteConfig.MAX_REQUESTS_PER_ENDPOINT,
                1);
        ServerNode competingNode = globalLimit ? SECOND : FIRST;
        TestingRpcClient rpc = new TestingRpcClient();
        ManualClock clock = new ManualClock();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, configuration, clock)) {
            CompletableFuture<ProduceLogResponse> first =
                    client.produceLog(FIRST, request(), SHORT_DEADLINE, released::incrementAndGet);
            CompletableFuture<ApiMessage> firstCall = rpc.nextCall();
            clock.advanceTime(Duration.ofMinutes(1));
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(first);
            assertRejected(
                    client.produceLog(
                            competingNode, request(), LONG_DEADLINE, released::incrementAndGet));
            assertThat(released).hasValue(1);
            assertThat(client.admittedRequests()).isEqualTo(1);
            assertThat(rpc.calls).isEmpty();
            firstCall.complete(new ProduceLogResponse());
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            CompletableFuture<ProduceLogResponse> next =
                    client.produceLog(
                            competingNode, request(), LONG_DEADLINE, released::incrementAndGet);
            rpc.nextCall().complete(new ProduceLogResponse());
            next.get(10, TimeUnit.SECONDS);
            assertThat(released).hasValue(3);
        }
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testExpiredBeforeSubmissionNeverReachesNativeClient() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock())) {
            assertTimedOut(client.produceLog(FIRST, request(), 0, released::incrementAndGet));
            assertThat(rpc.calls).isEmpty();
            assertThat(released).hasValue(1);
        }
    }

    @Test
    void testCloseTimeoutKeepsCallbacksAliveAndCanBeAwaitedAgain() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(InternalLogWriteConfig.CLOSE_TIMEOUT, Duration.ofMillis(10));
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        InternalLogWriteClient client = client(rpc, configuration, new ManualClock());
        CompletableFuture<ProduceLogResponse> result =
                client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
        CompletableFuture<ApiMessage> call = rpc.nextCall();
        try {
            assertThatThrownBy(client::close).isInstanceOf(TimeoutException.class);
            assertThatThrownBy(client::close).isInstanceOf(TimeoutException.class);
            assertRejected(result);
            assertThat(call).isNotDone();
            assertThat(released).hasValue(0);
            assertThat(client.arePayloadsReleased()).isFalse();
            assertThat(client.admittedRequests()).isEqualTo(1);
            rpc.assertNotClosedOrDisconnected();
        } finally {
            call.complete(new ProduceLogResponse());
            CommonTestUtils.retry(
                    Duration.ofSeconds(10),
                    () -> assertThatCode(client::close).doesNotThrowAnyException());
        }
        client.close();
        assertThat(call).isNotCancelled();
        assertThat(released).hasValue(1);
        assertThat(client.arePayloadsReleased()).isTrue();
        assertThat(client.admittedRequests()).isZero();
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testPayloadReleaseFailurePreventsAdmissionAndSuccessfulClose() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger releaseCalls = new AtomicInteger();
        AtomicInteger rejectedReleaseCalls = new AtomicInteger();
        RuntimeException releaseFailure = new IllegalStateException("source cleanup failed");
        InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock());
        CompletableFuture<ProduceLogResponse> result =
                client.produceLog(
                        FIRST,
                        request(),
                        LONG_DEADLINE,
                        () -> {
                            releaseCalls.incrementAndGet();
                            throw releaseFailure;
                        });
        CompletableFuture<ApiMessage> call = rpc.nextCall();
        ProduceLogResponse response = new ProduceLogResponse();
        try {
            call.complete(response);
            assertThat(result.get(10, TimeUnit.SECONDS)).isSameAs(response);
            assertThat(releaseCalls).hasValue(1);
            assertThat(client.arePayloadsReleased()).isFalse();
            assertRejected(
                    client.produceLog(
                            SECOND,
                            request(),
                            LONG_DEADLINE,
                            rejectedReleaseCalls::incrementAndGet));
            assertThat(rejectedReleaseCalls).hasValue(1);
            assertThat(rpc.calls).isEmpty();
            assertThatThrownBy(client::close)
                    .isInstanceOf(ExecutionException.class)
                    .hasCause(releaseFailure);
            assertThatThrownBy(client::close)
                    .isInstanceOf(ExecutionException.class)
                    .hasCause(releaseFailure);
            assertThat(client.arePayloadsReleased()).isFalse();
            assertThat(releaseCalls).hasValue(1);
            rpc.assertNotClosedOrDisconnected();
        } finally {
            call.complete(response);
            try {
                client.close();
            } catch (ExecutionException failure) {
                assertThat(failure).hasCause(releaseFailure);
            }
        }
    }

    @Test
    void testByteBudgetRejectsWithoutSubmitting() throws Exception {
        for (boolean endpointLimit : new boolean[] {false, true}) {
            Configuration configuration = new Configuration();
            configuration.set(
                    endpointLimit
                            ? InternalLogWriteConfig.MAX_BYTES_PER_ENDPOINT
                            : InternalLogWriteConfig.MAX_BYTES,
                    new MemorySize(1));
            TestingRpcClient rpc = new TestingRpcClient();
            AtomicInteger released = new AtomicInteger();
            try (InternalLogWriteClient client = client(rpc, configuration, new ManualClock())) {
                assertRejected(
                        client.produceLog(
                                FIRST, request(), LONG_DEADLINE, released::incrementAndGet));
                assertThat(rpc.calls).isEmpty();
                assertThat(client.admittedRequests()).isZero();
                assertThat(client.retainedNetworkBytes()).isZero();
                assertThat(released).hasValue(1);
            }
            rpc.assertNotClosedOrDisconnected();
        }
    }

    private static void triggerNextExpiration(ScheduledThreadPoolExecutor control)
            throws Exception {
        // The native requests have finished. Run the next one-day TTL task on the control thread.
        RunnableScheduledFuture<?> expiration =
                (RunnableScheduledFuture<?>) control.getQueue().element();
        assertThat(expiration.getDelay(TimeUnit.HOURS)).isBetween(23L, 24L);
        assertThat(control.remove(expiration)).isTrue();
        control.execute(expiration);
        expiration.get(10, TimeUnit.SECONDS);
    }

    private static InternalLogWriteClient client(
            TestingRpcClient rpc, Configuration configuration, ManualClock clock) {
        return new InternalLogWriteClient(
                rpc, new InternalLogWriteConfig(configuration), clock::nanoseconds);
    }

    private static ProduceLogRequest request() {
        return new ProduceLogRequest().setTableId(42).setAcks(-1).setTimeoutMs(1);
    }

    private static void assertTimedOut(CompletableFuture<?> result) {
        assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TimeoutException.class);
    }

    private static void assertRejected(CompletableFuture<?> result) {
        assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RejectedExecutionException.class);
    }

    private static final class TestingRpcClient implements RpcClient {
        private final BlockingQueue<CompletableFuture<ApiMessage>> calls =
                new LinkedBlockingQueue<>();
        private final AtomicInteger disconnectCount = new AtomicInteger();
        private final AtomicInteger closeCount = new AtomicInteger();

        @Override
        public boolean connect(ServerNode node) {
            return true;
        }

        @Override
        public CompletableFuture<Void> disconnect(ServerNode node) {
            disconnectCount.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> disconnect(String serverUid) {
            disconnectCount.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean isReady(ServerNode node) {
            return true;
        }

        @Override
        public CompletableFuture<ApiMessage> sendRequest(
                ServerNode node, ApiKeys apiKey, ApiMessage request) {
            CompletableFuture<ApiMessage> result = new CompletableFuture<>();
            calls.add(result);
            return result;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }

        private CompletableFuture<ApiMessage> nextCall() throws InterruptedException {
            CompletableFuture<ApiMessage> call = calls.poll(10, TimeUnit.SECONDS);
            assertThat(call).isNotNull();
            return call;
        }

        private void assertNotClosedOrDisconnected() {
            assertThat(disconnectCount).hasValue(0);
            assertThat(closeCount).hasValue(0);
        }
    }
}
