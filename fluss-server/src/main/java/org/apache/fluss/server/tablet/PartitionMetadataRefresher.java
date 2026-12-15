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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.shaded.guava32.com.google.common.cache.Cache;
import org.apache.fluss.shaded.guava32.com.google.common.cache.CacheBuilder;
import org.apache.fluss.utils.ExecutorUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.ThreadSafe;

import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Best-effort partition refreshes for writes that cannot wait for ZooKeeper. */
@ThreadSafe
final class PartitionMetadataRefresher implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(PartitionMetadataRefresher.class);
    private static final long COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final Consumer<PhysicalTablePath> refresh;
    private final Clock clock;
    private final ThreadPoolExecutor executor;
    private final Set<PhysicalTablePath> inFlight = ConcurrentHashMap.newKeySet();
    private final Cache<PhysicalTablePath, Long> lastCompletion =
            CacheBuilder.newBuilder().maximumSize(4096).build();

    PartitionMetadataRefresher(Consumer<PhysicalTablePath> refresh) {
        this(refresh, SystemClock.getInstance(), 1024);
    }

    @VisibleForTesting
    PartitionMetadataRefresher(Consumer<PhysicalTablePath> refresh, Clock clock, int capacity) {
        this.refresh = refresh;
        this.clock = clock;
        this.executor =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(capacity),
                        new ExecutorThreadFactory(
                                "partition-metadata-refresh",
                                (thread, error) ->
                                        LOG.error(
                                                "Partition metadata refresh worker failed.",
                                                error)));
    }

    boolean refreshAsync(PhysicalTablePath path) {
        if (executor.isShutdown()
                || executor.getQueue().remainingCapacity() == 0
                || !inFlight.add(path)) {
            return false;
        }
        Long last = lastCompletion.getIfPresent(path);
        if (last != null && clock.nanoseconds() - last < COOLDOWN_NANOS) {
            inFlight.remove(path);
            return false;
        }
        try {
            executor.execute(() -> refreshPartition(path));
            return true;
        } catch (RejectedExecutionException ignored) {
            // Another submitter may have taken the last slot. A producer retry can try again.
            inFlight.remove(path);
            return false;
        }
    }

    /** Discards queued refreshes and stops the worker before its ZooKeeper client is closed. */
    @Override
    public void close() {
        executor.shutdownNow();
        ExecutorUtils.gracefulShutdown(5, TimeUnit.SECONDS, executor);
        inFlight.clear();
    }

    private void refreshPartition(PhysicalTablePath path) {
        try {
            refresh.accept(path);
        } catch (PartitionNotExistException | TableNotExistException e) {
            LOG.debug("Partition {} does not exist during metadata refresh.", path);
        } catch (Exception e) {
            LOG.debug("Failed to refresh metadata for partition {}.", path, e);
        } finally {
            // Cool down failed lookups too, including repeated writes to nonexistent partitions.
            lastCompletion.put(path, clock.nanoseconds());
            inFlight.remove(path);
        }
    }
}
