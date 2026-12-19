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

import org.apache.fluss.rpc.protocol.RequestType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

class RequestChannelTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLocalLimitResumesAfterClaim(boolean bufferedFrame) {
        RequestChannel worker = RequestChannel.forGroup(1, 1, 1).workers[0];
        FutureTask<Void> resume = new FutureTask<>(() -> null);
        RequestChannel.Connection connection = worker.newConnection(resume);
        RpcRequest request = new TestRequest();
        assertThat(connection.tryAcquireSlot()).isTrue();
        assertThat(connection.enqueue(request))
                .isEqualTo(RequestChannel.EnqueueResult.CONNECTION_LIMIT_REACHED);
        assertThat(connection.hasLocalCapacity()).isFalse();
        if (bufferedFrame) {
            assertThat(connection.tryAcquireSlot()).isFalse();
        }
        assertThat(resume.isDone()).isFalse();
        assertThat(worker.pollRequest(0)).isSameAs(request);
        assertThat(resume.isDone()).isTrue();
        assertThat(connection.hasLocalCapacity()).isTrue();
        RequestChannel.Connection newcomer = worker.newConnection(() -> {});
        assertThat(newcomer.tryAcquireSlot()).isEqualTo(!bufferedFrame);
        newcomer.close();
        assertThat(connection.tryAcquireSlot()).isTrue();
        connection.releaseSlot();
        worker.requestFinished();
    }

    @Test
    void testRejectedResumeGrantsSlotToNextWaiter() {
        RequestChannel worker = new RequestChannel(1);
        RequestChannel.Connection rejected =
                worker.newConnection(
                        () -> {
                            throw new RejectedExecutionException();
                        });
        FutureTask<Void> resume = new FutureTask<>(() -> null);
        RequestChannel.Connection next = worker.newConnection(resume);
        RpcRequest request = new TestRequest();
        submit(worker.newConnection(() -> {}), request);
        assertThat(rejected.tryAcquireSlot()).isFalse();
        assertThat(next.tryAcquireSlot()).isFalse();
        assertThat(worker.pollRequest(0)).isSameAs(request);
        assertThat(rejected.hasLocalCapacity()).isFalse();
        assertThat(resume.isDone()).isTrue();
        assertThat(worker.newConnection(() -> {}).tryAcquireSlot()).isFalse();
        assertThat(next.tryAcquireSlot()).isTrue();
        next.releaseSlot();
        worker.requestFinished();
    }

    @Test
    void testShutdownBetweenReadAndEnqueue() {
        RequestChannel worker = new RequestChannel(1);
        RequestChannel.Connection connection = worker.newConnection(() -> {});
        assertThat(connection.tryAcquireSlot()).isTrue();
        worker.group.close();
        assertThat(connection.enqueue(new TestRequest()))
                .isEqualTo(RequestChannel.EnqueueResult.CLOSED);
        assertThat(worker.requestsCount()).isZero();
        assertThat(worker.pollRequest(0)).isSameAs(ShutdownRequest.INSTANCE);
    }

    @Test
    void testConnectionOrderSurvivesShutdownDrain() {
        RequestChannel channel = new RequestChannel(10);
        RequestChannel.Connection connection = channel.newConnection(() -> {});
        RpcRequest first = new TestRequest();
        RpcRequest second = new TestRequest();
        submit(connection, first);
        submit(connection, second);
        channel.group.close();

        assertThat(channel.pollRequest(0)).isSameAs(first);
        channel.requestFinished();
        assertThat(channel.pollRequest(0)).isSameAs(second);
        channel.requestFinished();
        assertThat(channel.pollRequest(0)).isSameAs(ShutdownRequest.INSTANCE);
    }

    @Test
    void testIdleWorkerTakesConnectionAndKeepsItsNextRequests() {
        RequestChannel.ChannelGroup group = RequestChannel.forGroup(2, 16, 5);
        RequestChannel firstWorker = group.workers[0];
        RequestChannel secondWorker = group.workers[1];
        RequestChannel.Connection busy = firstWorker.newConnection(() -> {});
        RequestChannel.Connection transferable = firstWorker.newConnection(() -> {});
        RpcRequest first = new TestRequest();
        RpcRequest second = new TestRequest();
        RpcRequest third = new TestRequest();

        submit(busy, first);
        assertThat(firstWorker.pollRequest(0)).isSameAs(first);
        submit(transferable, second);
        submit(transferable, third);
        assertThat(secondWorker.pollRequest(0)).isSameAs(second);
        assertThat(group.requestsCount()).isOne();
        assertThat(firstWorker.requestsCount()).isZero();
        assertThat(secondWorker.requestsCount()).isOne();

        firstWorker.requestFinished();
        assertThat(firstWorker.pollRequest(0)).isNull();
        secondWorker.requestFinished();
        assertThat(secondWorker.pollRequest(0)).isSameAs(third);
        secondWorker.requestFinished();

        RpcRequest next = new TestRequest();
        submit(transferable, next);
        assertThat(firstWorker.pollRequest(0)).isNull();
        assertThat(secondWorker.pollRequest(0)).isSameAs(next);
        secondWorker.requestFinished();
    }

    @Test
    void testStealsOldestEligibleHeadAcrossWorkers() {
        RequestChannel[] workers = RequestChannel.forGroup(3, 16, 3).workers;
        RequestChannel busy = workers[0];
        RequestChannel donor = workers[1];
        RequestChannel idle = workers[2];
        RpcRequest running = new TestRequest();
        RpcRequest reserved = new TestRequest();
        RpcRequest oldestEligible = new TestRequest();
        RpcRequest newer = new TestRequest();

        submit(busy.newConnection(() -> {}), running);
        assertThat(busy.pollRequest(0)).isSameAs(running);
        submit(donor.newConnection(() -> {}), reserved);
        submit(donor.newConnection(() -> {}), oldestEligible);
        submit(busy.newConnection(() -> {}), newer);

        assertThat(idle.pollRequest(0)).isSameAs(oldestEligible);
        idle.requestFinished();
        assertThat(donor.pollRequest(0)).isSameAs(reserved);
        donor.requestFinished();
        busy.requestFinished();
        assertThat(busy.pollRequest(0)).isSameAs(newer);
        busy.requestFinished();
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 66})
    void testRunnableHeadWakesAnIdleWorker(int workerCount) throws Exception {
        RequestChannel[] workers = RequestChannel.forGroup(workerCount, 16, 3).workers;
        RequestChannel busyWorker = workers[workerCount - 2];
        RequestChannel waitingWorker = workers[workerCount - 1];
        RequestChannel.Connection busy = busyWorker.newConnection(() -> {});
        RequestChannel.Connection next = busyWorker.newConnection(() -> {});
        RpcRequest first = new TestRequest();
        RpcRequest second = new TestRequest();
        submit(busy, first);
        assertThat(busyWorker.pollRequest(0)).isSameAs(first);
        FutureTask<RpcRequest> waiting = new FutureTask<>(() -> waitingWorker.pollRequest(30_000));
        Thread worker = new Thread(waiting);
        worker.start();
        try {
            waitUntil(
                    () -> worker.getState() == Thread.State.TIMED_WAITING,
                    Duration.ofSeconds(5),
                    "Worker did not wait for a runnable connection");
            submit(next, second);
            assertThat(waiting.get(5, TimeUnit.SECONDS)).isSameAs(second);
            waitingWorker.requestFinished();
        } finally {
            worker.interrupt();
            worker.join();
            busyWorker.requestFinished();
        }
    }

    @Test
    void testLocalClaimByWokenThiefWakesRemainingWorker() throws Exception {
        RequestChannel[] workers = RequestChannel.forGroup(3, 3, 1).workers;
        RequestChannel donor = workers[0];
        RequestChannel thief = workers[1];
        RequestChannel idle = workers[2];
        RpcRequest running = new TestRequest();
        RpcRequest shared = new TestRequest();
        RpcRequest local = new TestRequest();
        Runnable submitBothBeforeUnlock =
                () -> {
                    submit(donor.newConnection(() -> {}), shared);
                    submit(thief.newConnection(() -> {}), local);
                };
        FutureTask<RpcRequest> first = new FutureTask<>(() -> thief.pollRequest(30_000));
        FutureTask<RpcRequest> second = new FutureTask<>(() -> idle.pollRequest(30_000));
        Thread firstWorker = new Thread(first);
        Thread secondWorker = new Thread(second);
        firstWorker.start();
        secondWorker.start();
        try {
            waitUntil(
                    () ->
                            firstWorker.getState() == Thread.State.TIMED_WAITING
                                    && secondWorker.getState() == Thread.State.TIMED_WAITING,
                    Duration.ofSeconds(5),
                    "Both workers must be idle");
            submit(donor.newConnection(submitBothBeforeUnlock), running);
            assertThat(donor.pollRequest(0)).isSameAs(running);
            assertThat(first.get(5, TimeUnit.SECONDS)).isSameAs(local);
            assertThat(second.get(5, TimeUnit.SECONDS)).isSameAs(shared);
            thief.requestFinished();
            idle.requestFinished();
            donor.requestFinished();
        } finally {
            donor.group.close();
            firstWorker.join();
            secondWorker.join();
        }
    }

    @Test
    void testDisconnectReturnsReservationToNextGroupWaiter() {
        RequestChannel worker = new RequestChannel(1);
        RequestChannel.Connection leader = worker.newConnection(() -> {});
        FutureTask<Void> firstWakeup = new FutureTask<>(() -> null);
        FutureTask<Void> secondWakeup = new FutureTask<>(() -> null);
        RequestChannel.Connection first = worker.newConnection(firstWakeup);
        RequestChannel.Connection second = worker.newConnection(secondWakeup);
        RequestChannel.Connection arriving = worker.newConnection(() -> {});
        RpcRequest running = new TestRequest();
        submit(leader, running);
        assertThat(first.tryAcquireSlot()).isFalse();
        assertThat(second.tryAcquireSlot()).isFalse();

        assertThat(worker.pollRequest(0)).isSameAs(running);
        assertThat(firstWakeup.isDone()).isTrue();
        assertThat(secondWakeup.isDone()).isFalse();
        assertThat(arriving.tryAcquireSlot()).isFalse();

        first.close();
        assertThat(secondWakeup.isDone()).isTrue();
        assertThat(second.tryAcquireSlot()).isTrue();
        assertThat(arriving.tryAcquireSlot()).isFalse();
        second.close();
        assertThat(arriving.tryAcquireSlot()).isTrue();
        arriving.releaseSlot();
        worker.requestFinished();
    }

    private static void submit(RequestChannel.Connection connection, RpcRequest request) {
        assertThat(connection.tryAcquireSlot()).isTrue();
        connection.enqueue(request);
    }

    private static final class TestRequest implements RpcRequest {
        @Override
        public RequestType getRequestType() {
            return RequestType.FLUSS;
        }

        @Override
        public void releaseBuffer() {}
    }
}
