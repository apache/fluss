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

package org.apache.fluss.server.replica;

import org.apache.fluss.exception.LogStorageException;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests per-directory concurrency and temporary recovery pool completion barriers. */
class FollowerRecoveryExecutorTest {
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testIndependentDirectoryCapsAndTotalConcurrency(int threadsPerDirectory) throws Exception {
        FollowerRecoveryExecutor recovery = new FollowerRecoveryExecutor(true, threadsPerDirectory);
        CountDownLatch started = new CountDownLatch(2 * threadsPerDirectory);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger totalActive = new AtomicInteger();
        AtomicInteger maxTotal = new AtomicInteger();
        List<AtomicInteger> perDirectoryMax = new ArrayList<>();
        List<Thread> workers = new CopyOnWriteArrayList<>();
        Map<File, List<Runnable>> tasks = new LinkedHashMap<>();
        for (int directory = 0; directory < 2; directory++) {
            AtomicInteger active = new AtomicInteger();
            AtomicInteger max = new AtomicInteger();
            perDirectoryMax.add(max);
            for (int replica = 0; replica < 3; replica++) {
                add(
                        tasks,
                        "dir-" + directory,
                        () -> {
                            workers.add(Thread.currentThread());
                            max.accumulateAndGet(active.incrementAndGet(), Math::max);
                            maxTotal.accumulateAndGet(totalActive.incrementAndGet(), Math::max);
                            started.countDown();
                            await(release);
                            totalActive.decrementAndGet();
                            active.decrementAndGet();
                        });
            }
        }
        CompletableFuture<Void> result =
                CompletableFuture.runAsync(() -> recovery.recoverDirectories(tasks));
        try {
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(totalActive.get()).isEqualTo(2 * threadsPerDirectory);
            assertThat(result).isNotDone();
            release.countDown();
            result.get(10, TimeUnit.SECONDS);
            assertThat(maxTotal.get()).isEqualTo(2 * threadsPerDirectory);
            assertThat(perDirectoryMax)
                    .allSatisfy(max -> assertThat(max.get()).isEqualTo(threadsPerDirectory));
            for (Thread worker : workers) {
                worker.join(10000);
                assertThat(worker.isAlive()).isFalse();
            }
        } finally {
            release.countDown();
            result.get(10, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testFailureDrainsAcceptedTasks(int threadsPerDirectory) throws Exception {
        FollowerRecoveryExecutor recovery = new FollowerRecoveryExecutor(true, threadsPerDirectory);
        CountDownLatch started = new CountDownLatch(3);
        CountDownLatch release = new CountDownLatch(1);
        LogStorageException first = new LogStorageException("first failure");
        RuntimeException second = new RuntimeException("second failure");
        Map<File, List<Runnable>> tasks = new LinkedHashMap<>();
        add(
                tasks,
                "a",
                () -> {
                    started.countDown();
                    throw first;
                });
        add(
                tasks,
                "a",
                () -> {
                    started.countDown();
                    throw second;
                });
        add(
                tasks,
                "b",
                () -> {
                    started.countDown();
                    await(release);
                });
        CompletableFuture<Void> result =
                CompletableFuture.runAsync(() -> recovery.recoverDirectories(tasks));
        try {
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(result).isNotDone();
        } finally {
            release.countDown();
        }
        assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS)).hasCause(first);
        assertThat(first.getSuppressed()).containsExactly(second);
    }

    private static void add(Map<File, List<Runnable>> tasks, String directory, Runnable task) {
        tasks.computeIfAbsent(new File(directory), ignored -> new ArrayList<>()).add(task);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
