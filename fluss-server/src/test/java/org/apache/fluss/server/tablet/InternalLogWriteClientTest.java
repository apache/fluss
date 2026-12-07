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
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.testutils.common.CommonTestUtils;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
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
    void testSuccessKeepsSourceAliveUntilNativeCompletion() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock())) {
            CompletableFuture<ProduceLogResponse> result =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            Call call = rpc.nextCall();
            assertThat(((ProduceLogRequest) call.request).getTimeoutMs())
                    .isEqualTo(TimeUnit.MINUTES.toMillis(10));
            assertThat(released).hasValue(0);
            ProduceLogResponse response = new ProduceLogResponse();
            call.result.complete(response);
            assertThat(result.get(10, TimeUnit.SECONDS)).isSameAs(response);
            assertThat(released).hasValue(1);
            assertThat(client.admittedRequests()).isZero();
            assertThat(client.retainedNetworkBytes()).isZero();
        }
        assertThat(released).hasValue(1);
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testBucketErrorResponseDoesNotRetainUnconfirmedNetworkBytes() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock())) {
            CompletableFuture<ProduceLogResponse> result =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            ProduceLogResponse response = new ProduceLogResponse();
            response.addBucketsResp()
                    .setBucketId(0)
                    .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code());
            rpc.nextCall().result.complete(response);
            assertThat(result.get(10, TimeUnit.SECONDS)).isSameAs(response);
            assertThat(client.retainedNetworkBytes()).isZero();
            assertThat(client.admittedRequests()).isZero();
            assertThat(released).hasValue(1);
        }
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testCancellingBusinessFutureDoesNotCancelNativeOrReleaseSource() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock())) {
            CompletableFuture<ProduceLogResponse> result =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            Call call = rpc.nextCall();
            result.cancel(false);
            assertThat(call.result).isNotDone();
            assertThat(released).hasValue(0);
            call.result.complete(new ProduceLogResponse());
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertThat(released).hasValue(1);
            assertThat(call.result).isNotCancelled();
        }
    }

    @Test
    void testSoftTimeoutLeavesSharedEndpointRequestsRunning() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        ManualClock clock = new ManualClock();
        AtomicInteger firstReleased = new AtomicInteger();
        AtomicInteger siblingReleased = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), clock)) {
            CompletableFuture<ProduceLogResponse> first =
                    client.produceLog(
                            FIRST, request(), SHORT_DEADLINE, firstReleased::incrementAndGet);
            Call firstCall = rpc.nextCall();
            CompletableFuture<ProduceLogResponse> sibling =
                    client.produceLog(
                            FIRST, request(), LONG_DEADLINE, siblingReleased::incrementAndGet);
            Call siblingCall = rpc.nextCall();
            CompletableFuture<ApiMessage> replicaFetch =
                    rpc.sendRequest(FIRST, ApiKeys.FETCH_LOG, new FetchLogRequest());
            Call fetchCall = rpc.nextCall();
            try {
                clock.advanceTime(Duration.ofMinutes(1));
                client.checkTimeouts().get(10, TimeUnit.SECONDS);
                assertTimedOut(first);
                assertThat(sibling).isNotDone();
                assertThat(replicaFetch).isNotDone();
                assertThat(firstCall.result).isNotDone();
                assertThat(firstReleased).hasValue(0);
                assertThat(siblingReleased).hasValue(0);
                assertThat(client.admittedRequests()).isEqualTo(2);
                rpc.assertNotClosedOrDisconnected();

                ProduceLogResponse siblingResponse = new ProduceLogResponse();
                siblingCall.result.complete(siblingResponse);
                FetchLogResponse fetchResponse = new FetchLogResponse();
                fetchCall.result.complete(fetchResponse);
                assertThat(sibling.get(10, TimeUnit.SECONDS)).isSameAs(siblingResponse);
                assertThat(replicaFetch.get(10, TimeUnit.SECONDS)).isSameAs(fetchResponse);
                assertThat(siblingReleased).hasValue(1);
                assertThat(firstReleased).hasValue(0);
                firstCall.result.complete(new ProduceLogResponse());
                client.checkTimeouts().get(10, TimeUnit.SECONDS);
                assertTimedOut(first);
                assertThat(firstReleased).hasValue(1);
                assertThat(client.admittedRequests()).isZero();
                assertThat(client.retainedNetworkBytes()).isZero();
                assertThat(firstCall.result.complete(new ProduceLogResponse())).isFalse();
                client.checkTimeouts().get(10, TimeUnit.SECONDS);
                assertThat(firstReleased).hasValue(1);
                assertThat(rpc.calls).isEmpty();
            } finally {
                firstCall.result.complete(new ProduceLogResponse());
                siblingCall.result.complete(new ProduceLogResponse());
                fetchCall.result.complete(new FetchLogResponse());
            }
        }
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testRawFailureRetainsNetworkBudgetAndDoesNotReplay() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(InternalLogWriteConfig.MAX_UNCONFIRMED_NETWORK_BYTES, new MemorySize(1));
        TestingRpcClient rpc = new TestingRpcClient();
        ManualClock clock = new ManualClock();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, configuration, clock)) {
            CompletableFuture<ProduceLogResponse> result =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            rpc.nextCall().result.completeExceptionally(new IOException("connection lost"));
            assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IOException.class);
            assertThat(released).hasValue(1);
            assertThat(client.admittedRequests()).isZero();
            long retained = client.retainedNetworkBytes();
            assertThat(retained).isPositive();
            clock.advanceTime(Duration.ofMinutes(1));
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertRejected(
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet));
            assertThat(client.retainedNetworkBytes()).isEqualTo(retained);
            assertThat(rpc.calls).isEmpty();
            assertThat(released).hasValue(2);
        }
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testTimedOutRequestKeepsEndpointWindowUntilNativeCompletion() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(InternalLogWriteConfig.MAX_REQUESTS_PER_ENDPOINT, 1);
        TestingRpcClient rpc = new TestingRpcClient();
        ManualClock clock = new ManualClock();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, configuration, clock)) {
            CompletableFuture<ProduceLogResponse> first =
                    client.produceLog(FIRST, request(), SHORT_DEADLINE, released::incrementAndGet);
            Call firstCall = rpc.nextCall();
            clock.advanceTime(Duration.ofMinutes(1));
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(first);
            assertRejected(
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet));
            assertThat(released).hasValue(1);
            assertThat(client.admittedRequests()).isEqualTo(1);
            assertThat(rpc.calls).isEmpty();
            CompletableFuture<ProduceLogResponse> other =
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet);
            rpc.nextCall().result.complete(new ProduceLogResponse());
            other.get(10, TimeUnit.SECONDS);
            firstCall.result.complete(new ProduceLogResponse());
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            CompletableFuture<ProduceLogResponse> next =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            rpc.nextCall().result.complete(new ProduceLogResponse());
            next.get(10, TimeUnit.SECONDS);
            assertThat(released).hasValue(4);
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
    void testNativeErrorDoesNotDisconnectSharedEndpoint() throws Exception {
        assertFailureDoesNotDisconnect(false);
    }

    @Test
    void testUnexpectedResponseDoesNotDisconnectSharedEndpoint() throws Exception {
        assertFailureDoesNotDisconnect(true);
    }

    @Test
    void testLateCompletionCannotFinishNewAttempt() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        ManualClock clock = new ManualClock();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), clock)) {
            CompletableFuture<ProduceLogResponse> old =
                    client.produceLog(FIRST, request(), SHORT_DEADLINE, released::incrementAndGet);
            Call oldCall = rpc.nextCall();
            clock.advanceTime(Duration.ofMinutes(1));
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(old);
            CompletableFuture<ProduceLogResponse> next =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            Call nextCall = rpc.nextCall();
            oldCall.result.complete(new ProduceLogResponse());
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(old);
            assertThat(next).isNotDone();
            assertThat(nextCall.result).isNotDone();
            assertThat(released).hasValue(1);
            assertThat(client.admittedRequests()).isEqualTo(1);
            nextCall.result.complete(new ProduceLogResponse());
            next.get(10, TimeUnit.SECONDS);
            assertThat(released).hasValue(2);
        }
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testStopRejectsAdmissionWithoutClosingOrCompletingNativeRequests() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock());
        CompletableFuture<ProduceLogResponse> result =
                client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
        Call call = rpc.nextCall();
        try {
            client.stop();
            client.stop();
            assertRejected(result);
            assertThat(call.result).isNotDone();
            assertThat(released).hasValue(0);
            assertThat(client.arePayloadsReleased()).isFalse();
            assertThat(client.admittedRequests()).isEqualTo(1);
            assertRejected(
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet));
            assertThat(released).hasValue(1);
            assertThat(rpc.calls).isEmpty();
            rpc.assertNotClosedOrDisconnected();
        } finally {
            call.result.complete(new ProduceLogResponse());
            client.close();
        }
        client.close();
        assertThat(released).hasValue(2);
        assertThat(client.arePayloadsReleased()).isTrue();
        rpc.assertNotClosedOrDisconnected();
    }

    @Test
    void testTimedOutRequestKeepsGlobalWindowAcrossEndpoints() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(InternalLogWriteConfig.MAX_REQUESTS, 1);
        TestingRpcClient rpc = new TestingRpcClient();
        ManualClock clock = new ManualClock();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, configuration, clock)) {
            CompletableFuture<ProduceLogResponse> first =
                    client.produceLog(FIRST, request(), SHORT_DEADLINE, released::incrementAndGet);
            Call firstCall = rpc.nextCall();
            clock.advanceTime(Duration.ofMinutes(1));
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            assertTimedOut(first);
            assertRejected(
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet));
            assertThat(rpc.calls).isEmpty();
            assertThat(client.admittedRequests()).isEqualTo(1);
            assertThat(released).hasValue(1);
            firstCall.result.complete(new ProduceLogResponse());
            client.checkTimeouts().get(10, TimeUnit.SECONDS);
            CompletableFuture<ProduceLogResponse> next =
                    client.produceLog(SECOND, request(), LONG_DEADLINE, released::incrementAndGet);
            rpc.nextCall().result.complete(new ProduceLogResponse());
            next.get(10, TimeUnit.SECONDS);
            assertThat(released).hasValue(3);
        }
        rpc.assertNotClosedOrDisconnected();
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
        Call call = rpc.nextCall();
        try {
            assertThatThrownBy(client::close).isInstanceOf(TimeoutException.class);
            assertThatThrownBy(client::close).isInstanceOf(TimeoutException.class);
            assertRejected(result);
            assertThat(call.result).isNotDone();
            assertThat(released).hasValue(0);
            assertThat(client.arePayloadsReleased()).isFalse();
            assertThat(client.admittedRequests()).isEqualTo(1);
            rpc.assertNotClosedOrDisconnected();
        } finally {
            call.result.complete(new ProduceLogResponse());
            CommonTestUtils.retry(
                    Duration.ofSeconds(10),
                    () -> assertThatCode(client::close).doesNotThrowAnyException());
        }
        client.close();
        assertThat(call.result).isNotCancelled();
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
        Call call = rpc.nextCall();
        ProduceLogResponse response = new ProduceLogResponse();
        try {
            call.result.complete(response);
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
            call.result.complete(response);
            try {
                client.close();
            } catch (ExecutionException failure) {
                assertThat(failure).hasCause(releaseFailure);
            }
        }
    }

    @Test
    void testOwnerClosesSharedClientBeforeWaitingForForwardingDrain() throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock());
        CompletableFuture<ProduceLogResponse> result =
                client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
        Call call = rpc.nextCall();
        CompletableFuture<ApiMessage> replicaFetch =
                rpc.sendRequest(FIRST, ApiKeys.FETCH_LOG, new FetchLogRequest());
        rpc.nextCall();
        client.stop();
        assertRejected(result);
        assertThat(call.result).isNotDone();
        assertThat(replicaFetch).isNotDone();
        rpc.assertNotClosedOrDisconnected();
        rpc.close();
        client.close();
        client.close();
        assertThat(call.result).isCompletedExceptionally().isNotCancelled();
        assertThat(replicaFetch).isCompletedExceptionally();
        assertThat(released).hasValue(1);
        assertThat(client.arePayloadsReleased()).isTrue();
        assertThat(rpc.closeCount).hasValue(1);
        assertThat(rpc.disconnectCount).hasValue(0);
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

    private static void assertFailureDoesNotDisconnect(boolean unexpectedResponse)
            throws Exception {
        TestingRpcClient rpc = new TestingRpcClient();
        AtomicInteger released = new AtomicInteger();
        try (InternalLogWriteClient client = client(rpc, new Configuration(), new ManualClock())) {
            CompletableFuture<ProduceLogResponse> first =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            Call firstCall = rpc.nextCall();
            CompletableFuture<ProduceLogResponse> sibling =
                    client.produceLog(FIRST, request(), LONG_DEADLINE, released::incrementAndGet);
            Call siblingCall = rpc.nextCall();
            try {
                if (unexpectedResponse) {
                    firstCall.result.complete(new ApiVersionsResponse());
                    assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(IllegalStateException.class);
                } else {
                    firstCall.result.completeExceptionally(
                            new NotLeaderOrFollowerException("native request failed"));
                    assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(NotLeaderOrFollowerException.class);
                }
                assertThat(sibling).isNotDone();
                assertThat(siblingCall.result).isNotDone();
                assertThat(released).hasValue(1);
                rpc.assertNotClosedOrDisconnected();
                siblingCall.result.complete(new ProduceLogResponse());
                sibling.get(10, TimeUnit.SECONDS);
                assertThat(released).hasValue(2);
                assertThat(rpc.calls).isEmpty();
            } finally {
                firstCall.result.complete(new ProduceLogResponse());
                siblingCall.result.complete(new ProduceLogResponse());
            }
        }
        rpc.assertNotClosedOrDisconnected();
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

    private static final class Call {
        private final ServerNode node;
        private final ApiMessage request;
        private final CompletableFuture<ApiMessage> result = new CompletableFuture<>();

        private Call(ServerNode node, ApiMessage request) {
            this.node = node;
            this.request = request;
        }
    }

    private static final class TestingRpcClient implements RpcClient {
        private final BlockingQueue<Call> calls = new LinkedBlockingQueue<>();
        private final List<Call> allCalls = new CopyOnWriteArrayList<>();
        private final AtomicInteger disconnectCount = new AtomicInteger();
        private final AtomicInteger closeCount = new AtomicInteger();

        @Override
        public boolean connect(ServerNode node) {
            return true;
        }

        @Override
        public CompletableFuture<Void> disconnect(ServerNode node) {
            disconnectCount.incrementAndGet();
            for (Call call : allCalls) {
                if (call.node.equals(node)) {
                    call.result.completeExceptionally(new IOException("connection disconnected"));
                }
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> disconnect(String serverUid) {
            disconnectCount.incrementAndGet();
            for (Call call : allCalls) {
                if (call.node.uid().equals(serverUid)) {
                    call.result.completeExceptionally(new IOException("server disconnected"));
                }
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean isReady(ServerNode node) {
            return true;
        }

        @Override
        public CompletableFuture<ApiMessage> sendRequest(
                ServerNode node, ApiKeys apiKey, ApiMessage request) {
            Call call = new Call(node, request);
            allCalls.add(call);
            calls.add(call);
            return call.result;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
            for (Call call : allCalls) {
                call.result.completeExceptionally(new IOException("client closed"));
            }
        }

        private Call nextCall() throws InterruptedException {
            Call call = calls.poll(10, TimeUnit.SECONDS);
            assertThat(call).isNotNull();
            return call;
        }

        private void assertNotClosedOrDisconnected() {
            assertThat(disconnectCount).hasValue(0);
            assertThat(closeCount).hasValue(0);
        }
    }
}
