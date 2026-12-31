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

package org.apache.fluss.utils.concurrent;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link org.apache.fluss.utils.concurrent.ShutdownableThread} . */
class ShutdownableThreadTest {

    @Test
    void testShutdownAfterStartThread() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        ShutdownableThread thread =
                new ShutdownableThread("shutdownable-thread-test") {
                    @Override
                    public void doWork() {
                        latch.countDown();
                    }
                };
        thread.start();
        assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();

        thread.shutdown();
        assertThat(thread.isRunning()).isFalse();
    }

    @Test
    void testSharedShutdownDeadlineReportsOnlyBlockedThreads() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ShutdownableThread blocked =
                new ShutdownableThread("blocked", false) {
                    @Override
                    public void doWork() throws InterruptedException {
                        entered.countDown();
                        release.await();
                    }
                };
        ShutdownableThread stopped =
                new ShutdownableThread("stopped") {
                    @Override
                    public void doWork() throws InterruptedException {
                        release.await();
                    }
                };
        stopped.start();
        stopped.shutdown();
        stopped.join(5000);
        blocked.start();
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            blocked.initiateShutdown();
            assertThat(blocked.awaitShutdown(1, TimeUnit.MILLISECONDS)).isFalse();
            assertThat(
                            ShutdownableThread.awaitShutdown(
                                    new ShutdownableThread[] {blocked, stopped},
                                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(10)))
                    .containsExactly("blocked");
        } finally {
            release.countDown();
            blocked.shutdown();
        }
        assertThat(blocked.awaitShutdown(0, TimeUnit.NANOSECONDS)).isTrue();
    }
}
