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

package org.apache.fluss.client.lookup;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.config.ConfigOptions.CLIENT_LOOKUP_BATCH_TIMEOUT;
import static org.apache.fluss.config.ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE;
import static org.apache.fluss.config.ConfigOptions.CLIENT_LOOKUP_QUEUE_SIZE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link LookupQueue}. */
class LookupQueueTest {

    @Test
    void testDrainMaxBatchSize() throws Exception {
        Configuration conf = new Configuration();
        conf.set(CLIENT_LOOKUP_MAX_BATCH_SIZE, 10);
        conf.setString(CLIENT_LOOKUP_BATCH_TIMEOUT.key(), "1ms");
        LookupQueue queue = new LookupQueue(conf);

        // drain empty
        assertThat(queue.drain()).hasSize(0);

        appendLookups(queue, 1);
        assertThat(queue.drain()).hasSize(1);
        assertThat(queue.hasUnDrained()).isFalse();

        appendLookups(queue, 9);
        assertThat(queue.drain()).hasSize(9);
        assertThat(queue.hasUnDrained()).isFalse();

        appendLookups(queue, 10);
        assertThat(queue.drain()).hasSize(10);
        assertThat(queue.hasUnDrained()).isFalse();

        appendLookups(queue, 20);
        assertThat(queue.drain()).hasSize(10);
        assertThat(queue.hasUnDrained()).isTrue();
        assertThat(queue.drainAll()).hasSize(10);
        assertThat(queue.hasUnDrained()).isFalse();
    }

    @Test
    void testAppendLookupBlocksWhenQueueIsFull() throws Exception {
        Configuration conf = new Configuration();
        conf.set(CLIENT_LOOKUP_QUEUE_SIZE, 5);
        LookupQueue queue = new LookupQueue(conf);

        appendLookups(queue, 5);
        assertThat(queue.getLookupQueue()).hasSize(5);

        CompletableFuture<Void> future =
                CompletableFuture.runAsync(
                        () -> {
                            appendLookups(queue, 1); // will be blocked.
                        });

        // appendLookup should block and not complete immediately.
        assertThat(future.isDone()).isFalse();

        Thread.sleep(100);
        // Still blocked after 100ms.
        assertThat(future.isDone()).isFalse();

        queue.drain();
        future.get(1, TimeUnit.SECONDS);
        assertThat(future.isDone()).isTrue();
    }

    @Test
    void testReEnqueueNotBlock() throws Exception {
        Configuration conf = new Configuration();
        conf.set(CLIENT_LOOKUP_QUEUE_SIZE, 5);
        conf.set(CLIENT_LOOKUP_MAX_BATCH_SIZE, 5);
        LookupQueue queue = new LookupQueue(conf);

        appendLookups(queue, 5);
        assertThat(queue.getLookupQueue()).hasSize(5);
        assertThat(queue.getReEnqueuedLookupQueue()).hasSize(0);

        queue.reEnqueue(
                new LookupQuery(DATA1_TABLE_PATH_PK, new TableBucket(1, 1), new byte[] {0}));
        assertThat(queue.getLookupQueue()).hasSize(5);
        // This batch will be put into re-enqueued lookup queue.
        assertThat(queue.getReEnqueuedLookupQueue()).hasSize(1);
        assertThat(queue.hasUnDrained()).isTrue();

        assertThat(queue.drain()).hasSize(5);
        // drain re-enqueued lookup first.
        assertThat(queue.getReEnqueuedLookupQueue().isEmpty()).isTrue();
        assertThat(queue.getLookupQueue()).hasSize(1);
        assertThat(queue.hasUnDrained()).isTrue();

        assertThat(queue.drain()).hasSize(1);
        assertThat(queue.hasUnDrained()).isFalse();
    }

    @Test
    void testDrainHoldsReEnqueuedLookupUntilItsRetryTime() throws Exception {
        Configuration conf = new Configuration();
        conf.setString(CLIENT_LOOKUP_BATCH_TIMEOUT.key(), "1ms");
        ManualClock clock = new ManualClock(1_000);
        LookupQueue queue = new LookupQueue(conf, clock);

        LookupQuery lookup =
                new LookupQuery(DATA1_TABLE_PATH_PK, new TableBucket(1, 1), new byte[] {0});
        lookup.setNextRetryTimeMs(1_100);
        queue.reEnqueue(lookup);

        // The retry time is checked against the queue's clock, not the wall clock.
        clock.advanceTime(99, TimeUnit.MILLISECONDS);
        assertThat(queue.drain()).isEmpty();
        assertThat(queue.getReEnqueuedLookupQueue()).containsExactly(lookup);

        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        assertThat(queue.drain()).containsExactly(lookup);
        assertThat(queue.hasUnDrained()).isFalse();
    }

    @Test
    void testAppendOnDrainingThreadDoesNotWaitForSpace() throws Exception {
        Configuration conf = new Configuration();
        conf.set(CLIENT_LOOKUP_QUEUE_SIZE, 2);
        conf.setString(CLIENT_LOOKUP_BATCH_TIMEOUT.key(), "1ms");
        LookupQueue queue = new LookupQueue(conf);

        // Draining makes this thread the draining thread, like the sender thread. Its lookups,
        // e.g. from completion callbacks, don't wait for space, as only it drains the queue.
        assertThat(queue.drain()).isEmpty();
        appendLookups(queue, 3);
        assertThat(queue.getLookupQueue()).hasSize(2);
        assertThat(queue.getReEnqueuedLookupQueue()).hasSize(1);
        assertThat(queue.drainAll()).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testZeroBatchTimeoutDrainsUpToMaxBatchSize(boolean reEnqueued) throws Exception {
        LookupQueue queue = zeroBatchTimeoutQueue();
        if (reEnqueued) {
            for (int i = 0; i < 3; i++) {
                queue.reEnqueue(
                        new LookupQuery(
                                DATA1_TABLE_PATH_PK, new TableBucket(1, 1), new byte[] {0}));
            }
        } else {
            appendLookups(queue, 3);
        }

        assertThat(queue.drain()).hasSize(2);
        assertThat(queue.hasUnDrained()).isTrue();
        assertThat(queue.drain()).hasSize(1);
        assertThat(queue.hasUnDrained()).isFalse();
    }

    @Test
    void testZeroBatchTimeoutDrainWaitsForLookupWhenQueueIsEmpty() throws Exception {
        LookupQueue queue = zeroBatchTimeoutQueue();
        LookupQuery lookup =
                new LookupQuery(DATA1_TABLE_PATH_PK, new TableBucket(1, 1), new byte[] {0});
        // Drains in a loop like the sender, as a drain may stop waiting before the lookup arrives.
        FutureTask<List<AbstractLookupQuery<?>>> drain =
                new FutureTask<>(
                        () -> {
                            List<AbstractLookupQuery<?>> batch;
                            do {
                                batch = queue.drain();
                            } while (batch.isEmpty() && !Thread.currentThread().isInterrupted());
                            return batch;
                        });
        Thread drainThread = new Thread(drain);
        drainThread.start();
        try {
            // The thread can wait only in drain(), so drain() blocks instead of returning at once.
            waitUntil(
                    () -> drainThread.getState() == Thread.State.TIMED_WAITING,
                    Duration.ofSeconds(10),
                    "drain to wait for a lookup");
            queue.appendLookup(lookup);

            drainThread.join(10_000);
            assertThat(drainThread.isAlive()).isFalse();
            assertThat(drain.get()).containsExactly(lookup);
        } finally {
            drainThread.interrupt();
        }
    }

    @Test
    void testZeroBatchTimeoutDrainReturnsWithoutLookup() throws Exception {
        LookupQueue queue = zeroBatchTimeoutQueue();

        // The wait for a lookup is bounded, so that the sender regains control.
        assertThat(queue.drain()).isEmpty();
    }

    private static LookupQueue zeroBatchTimeoutQueue() {
        Configuration conf = new Configuration();
        conf.set(CLIENT_LOOKUP_MAX_BATCH_SIZE, 2);
        conf.setString(CLIENT_LOOKUP_BATCH_TIMEOUT.key(), "0ms");
        return new LookupQueue(conf);
    }

    private static void appendLookups(LookupQueue queue, int count) {
        for (int i = 0; i < count; i++) {
            queue.appendLookup(
                    new LookupQuery(DATA1_TABLE_PATH_PK, new TableBucket(1, 1), new byte[] {0}));
        }
    }
}
