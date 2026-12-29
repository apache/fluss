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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.tablet.consumer.group.ConsumerGroupCoordinator.Bucket;
import org.apache.fluss.shaded.guava32.com.google.common.util.concurrent.Uninterruptibles;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;

/** Serializes events for each offsets bucket on a fixed set of single-threaded FIFO queues. */
final class ConsumerGroupEventProcessor implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConsumerGroupEventProcessor.class);

    private final Shard[] shards;

    ConsumerGroupEventProcessor(int numShards) {
        shards = new Shard[numShards];
        ExecutorThreadFactory factory = new ExecutorThreadFactory("consumer-group-event");
        for (int i = 0; i < numShards; i++) {
            shards[i] = new Shard(factory);
        }
    }

    /** Returns false if shutdown has already stopped the shard from accepting events. */
    boolean enqueue(TableBucket key, Runnable event) {
        try {
            executor(key).execute(() -> runEvent(key, event));
            return true;
        } catch (RejectedExecutionException closed) {
            // Late I/O completions and timer expirations can race with shutdown.
            return false;
        }
    }

    Executor executor(TableBucket key) {
        return shard(key).executor;
    }

    /** Only the event thread for this key may access the returned map. */
    Map<TableBucket, Bucket> buckets(TableBucket key) {
        return shard(key).buckets;
    }

    /** Enqueues an action on each shard without waiting for any shard to run it. */
    void broadcast(Consumer<Collection<Bucket>> action) {
        for (Shard shard : shards) {
            try {
                shard.executor.execute(
                        () -> {
                            try {
                                action.accept(shard.buckets.values());
                            } catch (Exception e) {
                                LOG.error("Failed processing consumer group broadcast.", e);
                            }
                        });
            } catch (RejectedExecutionException closed) {
                // A notification already in progress can race with shutdown.
            }
        }
    }

    /** Takes a detached snapshot on each shard, in order with leadership and membership events. */
    <T> CompletableFuture<Collection<T>> mapShards(Function<Collection<Bucket>, T> snapshot) {
        List<CompletableFuture<T>> results = new ArrayList<>(shards.length);
        for (Shard shard : shards) {
            results.add(
                    CompletableFuture.supplyAsync(
                            () -> snapshot.apply(shard.buckets.values()), shard.executor));
        }
        return FutureUtils.combineAll(results);
    }

    /** Drains admitted events and unloads every bucket on its own thread before returning. */
    @Override
    public void close() {
        for (Shard shard : shards) {
            shard.executor.execute(
                    () -> {
                        shard.buckets.values().forEach(Bucket::unload);
                        shard.buckets.clear();
                    });
            shard.executor.shutdown();
        }
        for (Shard shard : shards) {
            Uninterruptibles.awaitTerminationUninterruptibly(shard.executor);
        }
    }

    private Shard shard(TableBucket key) {
        return shards[Math.floorMod(key.getBucket(), shards.length)];
    }

    private static void runEvent(TableBucket key, Runnable event) {
        try {
            event.run();
        } catch (Exception e) {
            LOG.error("Failed processing consumer group event for {}.", key, e);
        }
    }

    private static final class Shard {
        final ExecutorService executor;
        final Map<TableBucket, Bucket> buckets = new HashMap<>();

        Shard(ExecutorThreadFactory factory) {
            executor = Executors.newSingleThreadExecutor(factory);
        }
    }
}
