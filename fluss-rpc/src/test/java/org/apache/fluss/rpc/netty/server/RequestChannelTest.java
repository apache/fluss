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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

class RequestChannelTest {
    @Test
    void testDequeueDuringPauseRegistration() throws Exception {
        RequestChannel worker = RequestChannel.forGroup(1, 2, 5).workers[0];
        RpcRequest first = new TestRequest();
        submit(worker.newConnection(() -> {}), first);
        AtomicInteger resumes = new AtomicInteger();
        RequestChannel.Connection connection = worker.newConnection(resumes::incrementAndGet);
        FutureTask<RequestChannel.EnqueueResult> enqueue =
                new FutureTask<>(() -> connection.enqueue(new TestRequest()));
        FutureTask<RpcRequest> claim = new FutureTask<>(() -> worker.pollRequest(0));
        Thread enqueueThread = new Thread(enqueue);
        Thread claimThread = new Thread(claim);
        try {
            worker.group.pauseLock.lock();
            try {
                enqueueThread.start();
                waitUntil(
                        worker.group.pauseLock::hasQueuedThreads,
                        Duration.ofSeconds(5),
                        "Registration did not start");
                claimThread.start();
                waitUntil(
                        () -> worker.group.requestsCount() == 1,
                        Duration.ofSeconds(5),
                        "Claim blocked by registration");
            } finally {
                worker.group.pauseLock.unlock();
            }
            assertThat(enqueue.get(5, TimeUnit.SECONDS))
                    .isEqualTo(RequestChannel.EnqueueResult.ACCEPTED);
            assertThat(claim.get(5, TimeUnit.SECONDS)).isSameAs(first);
        } finally {
            enqueueThread.interrupt();
            claimThread.interrupt();
            enqueueThread.join();
            claimThread.join();
        }
        assertThat(connection.canResumeReads()).isTrue();
        assertThat(resumes.get()).isZero();
        worker.requestFinished();
    }

    @Test
    void testRejectedResumeDoesNotLoseClaimOrBlockOtherWaiters() {
        RequestChannel worker = RequestChannel.forGroup(1, 1, 5).workers[0];
        RequestChannel.Connection rejected =
                worker.newConnection(
                        () -> {
                            throw new RejectedExecutionException();
                        });
        FutureTask<Void> resume = new FutureTask<>(() -> null);
        RequestChannel.Connection next = worker.newConnection(resume);
        RpcRequest request = new TestRequest();
        submit(rejected, new TestRequest());
        submit(next, request);
        assertThat(worker.pollRequest(0)).isNotNull();
        worker.requestFinished();
        assertThat(worker.pollRequest(0)).isSameAs(request);
        assertThat(rejected.enqueue(new TestRequest()))
                .isEqualTo(RequestChannel.EnqueueResult.CLOSED);
        assertThat(resume.isDone()).isTrue();
        worker.requestFinished();
    }

    @Test
    void testRefillBeforeResumeStillWakesOldestPausedConnection() throws Exception {
        RequestChannel worker = RequestChannel.forGroup(1, 2, 10).workers[0];
        AtomicInteger resumes = new AtomicInteger();
        RequestChannel.Connection active = worker.newConnection(() -> {});
        submit(active, new TestRequest());
        List<RequestChannel.Connection> paused = new ArrayList<>();
        for (int index = 0; index < 3; index++) {
            RequestChannel.Connection older = worker.newConnection(resumes::incrementAndGet);
            paused.add(older);
            assertThat(older.enqueue(new TestRequest()))
                    .isEqualTo(RequestChannel.EnqueueResult.ACCEPTED_AND_PAUSE);
        }
        while (worker.group.requestsCount() > 2) {
            assertThat(worker.pollRequest(0)).isNotNull();
            worker.requestFinished();
        }
        for (int index = 0; index < paused.size(); index++) {
            FutureTask<RpcRequest> claim = new FutureTask<>(() -> worker.pollRequest(0));
            Thread claimThread = new Thread(claim);
            try {
                worker.group.pauseLock.lock();
                try {
                    claimThread.start();
                    waitUntil(
                            worker.group.pauseLock::hasQueuedThreads,
                            Duration.ofSeconds(5),
                            "Resume did not start");
                    submit(active, new TestRequest());
                } finally {
                    worker.group.pauseLock.unlock();
                }
                assertThat(claim.get(5, TimeUnit.SECONDS)).isNotNull();
            } finally {
                claimThread.interrupt();
                claimThread.join();
            }
            assertThat(worker.group.requestsCount()).isEqualTo(2);
            assertThat(resumes.get()).isEqualTo(index + 1);
            assertThat(paused.get(index).canResumeReads()).isTrue();
            worker.requestFinished();
        }
    }

    @Test
    void testShutdownBetweenReadAndEnqueue() {
        RequestChannel worker = new RequestChannel(1);
        RequestChannel.Connection connection = worker.newConnection(() -> {});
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
        assertThat(firstWorker.pollRequest(0))
                .as("third must remain queued until second finishes")
                .isNull();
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

    @Test
    void testRunnableHeadWakesAnIdleWorker() throws Exception {
        RequestChannel[] workers = RequestChannel.forGroup(2, 16, 3).workers;
        RequestChannel busyWorker = workers[0];
        RequestChannel waitingWorker = workers[1];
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
        RequestChannel thief = workers[0];
        RequestChannel donor = workers[1];
        RequestChannel idle = workers[2];
        RpcRequest running = new TestRequest();
        RpcRequest shared = new TestRequest();
        RpcRequest local = new TestRequest();
        submit(donor.newConnection(() -> {}), running);
        assertThat(donor.pollRequest(0)).isSameAs(running);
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
            // Make local work available before the thief can act on the steal wakeup.
            thief.lock.lock();
            try {
                submit(donor.newConnection(() -> {}), shared);
                submit(thief.newConnection(() -> {}), local);
            } finally {
                thief.lock.unlock();
            }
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

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testOneWakeupPerDequeueUntilDrain(int capacity) {
        RequestChannel worker = RequestChannel.forGroup(1, capacity, 5).workers[0];
        AtomicInteger resumes = new AtomicInteger();
        int requests = 10;
        for (int index = 0; index < requests; index++) {
            submit(worker.newConnection(resumes::incrementAndGet), new TestRequest());
        }
        for (int remaining = requests - 1; remaining >= 0; remaining--) {
            assertThat(worker.pollRequest(0)).isNotNull();
            assertThat(resumes.get())
                    .isEqualTo(
                            remaining == 0
                                    ? requests - capacity + 1
                                    : Math.max(0, capacity - remaining));
            worker.requestFinished();
        }
    }

    @Test
    void testConcurrentStealingWithBackpressureAndDisconnects() throws Exception {
        int capacity = 4;
        int producers = 8;
        int requests = 200;
        RequestChannel.ChannelGroup group = RequestChannel.forGroup(4, capacity, 2);
        RequestChannel home = group.workers[0];
        ExecutorService pool = Executors.newFixedThreadPool(producers + group.workers.length);
        AtomicIntegerArray next = new AtomicIntegerArray(producers);
        AtomicIntegerArray inFlight = new AtomicIntegerArray(producers);
        CountDownLatch stolen = new CountDownLatch(1);
        AtomicInteger remaining = new AtomicInteger(producers * requests + producers);
        CompletableFuture<Void> drained = new CompletableFuture<>();
        Runnable finishRequestOrWriter =
                () -> {
                    if (remaining.decrementAndGet() == 0) {
                        drained.complete(null);
                    }
                };
        List<Future<?>> readers = new ArrayList<>();
        try {
            for (int i = 0; i < producers; i++) {
                int id = i;
                Semaphore resume = new Semaphore(0);
                RequestChannel.Connection connection = home.newConnection(resume::release);
                submit(connection, new SequencedRequest(id, 0));
                submitTask(
                        pool,
                        drained,
                        () -> {
                            assertThat(stolen.await(5, TimeUnit.SECONDS)).isTrue();
                            for (int sequence = 1; sequence < requests; sequence++) {
                                while (!connection.canResumeReads()) {
                                    assertThat(resume.tryAcquire(5, TimeUnit.SECONDS)).isTrue();
                                }
                                assertThat(connection.enqueue(new SequencedRequest(id, sequence)))
                                        .isNotEqualTo(RequestChannel.EnqueueResult.CLOSED);
                            }
                            connection.close();
                            assertThat(connection.canResumeReads()).isFalse();
                            finishRequestOrWriter.run();
                            return null;
                        });
            }
            for (RequestChannel worker : group.workers) {
                readers.add(
                        submitTask(
                                pool,
                                drained,
                                () -> {
                                    if (worker == home) {
                                        assertThat(stolen.await(5, TimeUnit.SECONDS)).isTrue();
                                    }
                                    while (true) {
                                        RpcRequest request = worker.pollRequest(10_000);
                                        assertThat(request).isNotNull();
                                        if (request == ShutdownRequest.INSTANCE) {
                                            return null;
                                        }
                                        stolen.countDown();
                                        SequencedRequest item = (SequencedRequest) request;
                                        assertThat(inFlight.compareAndSet(item.id, 0, 1)).isTrue();
                                        assertThat(next.getAndIncrement(item.id))
                                                .isEqualTo(item.sequence);
                                        inFlight.set(item.id, 0);
                                        worker.requestFinished();
                                        finishRequestOrWriter.run();
                                    }
                                }));
            }
            drained.get(10, TimeUnit.SECONDS);
            assertThat(group.requestsCount()).isZero();
            for (int i = 0; i < producers; i++) {
                assertThat(next.get(i)).isEqualTo(requests);
            }
            group.close();
            for (Future<?> reader : readers) {
                reader.get(5, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static Future<?> submitTask(
            ExecutorService pool, CompletableFuture<Void> drained, Callable<Void> task) {
        return pool.submit(
                () -> {
                    try {
                        return task.call();
                    } catch (Throwable failure) {
                        drained.completeExceptionally(failure);
                        throw failure;
                    }
                });
    }

    private static void submit(RequestChannel.Connection connection, RpcRequest request) {
        assertThat(connection.enqueue(request)).isNotEqualTo(RequestChannel.EnqueueResult.CLOSED);
    }

    private static final class SequencedRequest extends TestRequest {
        private final int id;
        private final int sequence;

        private SequencedRequest(int id, int sequence) {
            this.id = id;
            this.sequence = sequence;
        }
    }

    private static class TestRequest implements RpcRequest {
        @Override
        public RequestType getRequestType() {
            return RequestType.FLUSS;
        }

        @Override
        public void releaseBuffer() {}
    }
}
