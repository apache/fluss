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

package org.apache.fluss.server.kv.snapshot;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.fs.FileSystemSafetyNet;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.MathUtils;
import org.apache.fluss.utils.concurrent.Executors;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/* This file is based on source code of Apache Flink Project (https://flink.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * Stateless snapshot manager which will trigger snapshot periodically. It'll use a {@link
 * ScheduledExecutorService} to schedule the snapshot initialization and a {@link ExecutorService}
 * to complete async phase of snapshot.
 */
public class PeriodicSnapshotManager implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(PeriodicSnapshotManager.class);

    // Serialize synchronous snapshot initialization on the non-thread-safe target outside
    // guardedExecutor (whose shared flushedViewLock read lock allows concurrent triggers). Keep
    // this separate from SnapshotSchedule so close() (called under Replica's leaderIsrUpdateLock
    // write lock) and async scheduleNextSnapshot() never block behind an in-flight
    // triggerSnapshot().
    private final Object syncSnapshotPhaseLock = new Object();

    /** Prevents concurrent changes to the flushed KV view during snapshot initialization. */
    private final Executor guardedExecutor;

    private final SnapshotSchedule schedule;

    /** Async thread pool, to complete async phase of snapshot. */
    private final ExecutorService asyncOperationsThreadPool;

    /**
     * A supplier to get the current snapshot delay. This allows dynamic reconfiguration of the
     * snapshot interval at runtime.
     */
    private final LongSupplier snapshotIntervalSupplier;

    /** Number of consecutive snapshot failures. */
    private final AtomicInteger numberOfConsecutiveFailures;

    /** The target on which the snapshot will be done. */
    private final SnapshotTarget target;

    private final long initialDelay;
    /** The table bucket that the snapshot manager is for. */
    private final TableBucket tableBucket;

    @VisibleForTesting
    protected PeriodicSnapshotManager(
            TableBucket tableBucket,
            SnapshotTarget target,
            long periodicSnapshotDelay,
            ExecutorService asyncOperationsThreadPool,
            ScheduledExecutorService periodicExecutor) {
        this(
                tableBucket,
                target,
                () -> periodicSnapshotDelay,
                asyncOperationsThreadPool,
                periodicExecutor,
                Executors.directExecutor());
    }

    @VisibleForTesting
    protected PeriodicSnapshotManager(
            TableBucket tableBucket,
            SnapshotTarget target,
            LongSupplier snapshotIntervalSupplier,
            ExecutorService asyncOperationsThreadPool,
            ScheduledExecutorService periodicExecutor) {
        this(
                tableBucket,
                target,
                snapshotIntervalSupplier,
                asyncOperationsThreadPool,
                periodicExecutor,
                Executors.directExecutor());
    }

    @VisibleForTesting
    PeriodicSnapshotManager(
            TableBucket tableBucket,
            SnapshotTarget target,
            LongSupplier snapshotIntervalSupplier,
            ExecutorService asyncOperationsThreadPool,
            ScheduledExecutorService periodicExecutor,
            Executor guardedExecutor) {
        this.tableBucket = tableBucket;
        this.target = target;
        this.snapshotIntervalSupplier = snapshotIntervalSupplier;

        this.numberOfConsecutiveFailures = new AtomicInteger(0);
        this.schedule = new SnapshotSchedule(periodicExecutor, tableBucket);
        this.guardedExecutor = guardedExecutor;
        this.asyncOperationsThreadPool = asyncOperationsThreadPool;
        long periodicSnapshotDelay = snapshotIntervalSupplier.getAsLong();
        this.initialDelay =
                periodicSnapshotDelay > 0
                        ? MathUtils.murmurHash(tableBucket.hashCode()) % periodicSnapshotDelay
                        : 0;
    }

    public static PeriodicSnapshotManager create(
            TableBucket tableBucket,
            SnapshotTarget target,
            SnapshotContext snapshotContext,
            Executor guardedExecutor) {
        return new PeriodicSnapshotManager(
                tableBucket,
                target,
                snapshotContext::getSnapshotIntervalMs,
                snapshotContext.getAsyncOperationsThreadPool(),
                snapshotContext.getSnapshotScheduler(),
                guardedExecutor);
    }

    public void start() {
        if (!schedule.isActive() && snapshotIntervalSupplier.getAsLong() > 0) {
            schedule.start(Math.max(initialDelay, 1), this::triggerSnapshot);
        }
    }

    public long getSnapshotSize() {
        return target.getSnapshotSize();
    }

    @VisibleForTesting
    public long currentSnapshotId() {
        return target.currentSnapshotId();
    }

    public void triggerSnapshot() {
        synchronized (syncSnapshotPhaseLock) {
            guardedExecutor.execute(
                    () -> {
                        if (schedule.isActive()) {
                            LOG.debug("TableBucket {} triggers snapshot.", tableBucket);
                            long triggerTime = System.currentTimeMillis();

                            Optional<SnapshotRunnable> snapshotRunnableOptional;
                            try {
                                snapshotRunnableOptional = target.initSnapshot();
                            } catch (Exception e) {
                                LOG.error("Fail to init snapshot during triggering snapshot.", e);
                                return;
                            }
                            if (snapshotRunnableOptional.isPresent()) {
                                SnapshotRunnable runnable = snapshotRunnableOptional.get();
                                asyncOperationsThreadPool.execute(
                                        () ->
                                                asyncSnapshotPhase(
                                                        triggerTime,
                                                        runnable.getSnapshotId(),
                                                        runnable.getCoordinatorEpoch(),
                                                        runnable.getBucketLeaderEpoch(),
                                                        runnable.getSnapshotLocation(),
                                                        runnable.getSnapshotRunnable()));
                            } else {
                                scheduleNextSnapshot();
                                LOG.debug(
                                        "TableBucket {} has no data updates since last snapshot, "
                                                + "skip this one and schedule the next one in {} seconds",
                                        tableBucket,
                                        snapshotIntervalSupplier.getAsLong() / 1000);
                            }
                        }
                    });
        }
    }

    private void asyncSnapshotPhase(
            long triggerTime,
            long snapshotId,
            int coordinatorEpoch,
            int bucketLeaderEpoch,
            SnapshotLocation snapshotLocation,
            RunnableFuture<SnapshotResult> snapshotedRunnableFuture) {
        uploadSnapshot(snapshotedRunnableFuture)
                .whenComplete(
                        (snapshotResult, throwable) -> {
                            // if succeed
                            if (throwable == null) {
                                numberOfConsecutiveFailures.set(0);

                                try {
                                    target.handleSnapshotResult(
                                            snapshotId,
                                            coordinatorEpoch,
                                            bucketLeaderEpoch,
                                            snapshotLocation,
                                            snapshotResult);
                                    LOG.info(
                                            "TableBucket {} snapshot {} finished successfully, full size: {}, incremental size: {}, cost: {} ms.",
                                            tableBucket,
                                            snapshotId,
                                            snapshotResult.getSnapshotSize(),
                                            snapshotResult.getIncrementalSize(),
                                            System.currentTimeMillis() - triggerTime);
                                } catch (Throwable t) {
                                    LOG.warn(
                                            "Fail to handle snapshot result during snapshot of TableBucket {}",
                                            tableBucket,
                                            t);
                                }
                                scheduleNextSnapshot();
                            } else {
                                // if failed
                                notifyFailureOrCancellation(
                                        snapshotId, snapshotLocation, throwable);
                                int retryTime = numberOfConsecutiveFailures.incrementAndGet();
                                LOG.info(
                                        "TableBucket {} asynchronous part of snapshot is not completed for the {} time.",
                                        tableBucket,
                                        retryTime,
                                        throwable);

                                scheduleNextSnapshot();
                            }
                        });
    }

    private void notifyFailureOrCancellation(
            long snapshot, SnapshotLocation snapshotLocation, Throwable cause) {
        LOG.warn("TableBucket {} snapshot {} failed.", tableBucket, snapshot, cause);
        target.handleSnapshotFailure(snapshot, snapshotLocation, cause);
    }

    private CompletableFuture<SnapshotResult> uploadSnapshot(
            RunnableFuture<SnapshotResult> snapshotedRunnableFuture) {

        FileSystemSafetyNet.initializeSafetyNetForThread();
        CompletableFuture<SnapshotResult> result = new CompletableFuture<>();
        try {
            FutureUtils.runIfNotDoneAndGet(snapshotedRunnableFuture);

            LOG.debug("TableBucket {} finishes asynchronous part of snapshot.", tableBucket);

            result.complete(snapshotedRunnableFuture.get());
        } catch (Exception e) {
            result.completeExceptionally(e);
            discardFailedUploads(snapshotedRunnableFuture);
        } finally {
            FileSystemSafetyNet.closeSafetyNetAndGuardedResourcesForThread();
        }

        return result;
    }

    private void discardFailedUploads(RunnableFuture<SnapshotResult> snapshotedRunnableFuture) {
        LOG.info("TableBucket {} cleanup asynchronous runnable for snapshot.", tableBucket);

        if (snapshotedRunnableFuture != null) {
            // snapshot has started
            if (!snapshotedRunnableFuture.cancel(true)) {
                try {
                    SnapshotResult snapshotResult = snapshotedRunnableFuture.get();
                    if (snapshotResult != null) {
                        snapshotResult.getKvSnapshotHandle().discard();
                        FsPath remoteSnapshotPath = snapshotResult.getSnapshotPath();
                        remoteSnapshotPath.getFileSystem().delete(remoteSnapshotPath, true);
                    }
                } catch (Exception ex) {
                    LOG.debug(
                            "TableBucket {} cancelled execution of snapshot future runnable. Cancellation produced the following exception, which is expected and can be ignored.",
                            tableBucket,
                            ex);
                }
            }
        }
    }

    private void scheduleNextSnapshot() {
        schedule.scheduleNext(snapshotIntervalSupplier.getAsLong(), this::triggerSnapshot);
    }

    /** {@link SnapshotRunnable} provider and consumer. */
    @NotThreadSafe
    public interface SnapshotTarget {

        /** Gets current snapshot id. */
        long currentSnapshotId();

        /**
         * Initialize kv snapshot.
         *
         * @return a tuple of - future snapshot result from the underlying KV.
         */
        Optional<SnapshotRunnable> initSnapshot() throws Exception;

        /**
         * Implementations should not trigger snapshot until the previous one has been confirmed or
         * failed.
         *
         * @param snapshotId the snapshot id
         * @param coordinatorEpoch the coordinator epoch
         * @param bucketLeaderEpoch the leader epoch of the bucket when the snapshot is triggered
         * @param snapshotLocation the location where the snapshot files stores
         * @param snapshotResult the snapshot result
         */
        void handleSnapshotResult(
                long snapshotId,
                int coordinatorEpoch,
                int bucketLeaderEpoch,
                SnapshotLocation snapshotLocation,
                SnapshotResult snapshotResult)
                throws Throwable;

        /** Called when the snapshot is fail. */
        void handleSnapshotFailure(
                long snapshotId, SnapshotLocation snapshotLocation, Throwable cause);

        /** Get the total size of the snapshot. */
        long getSnapshotSize();
    }

    @Override
    public void close() {
        schedule.cancel();
    }

    @ThreadSafe
    private static final class SnapshotSchedule {
        private final ScheduledExecutorService periodicExecutor;
        private final TableBucket tableBucket;

        @GuardedBy("this")
        private volatile boolean started;

        @GuardedBy("this")
        private ScheduledFuture<?> scheduledTask;

        SnapshotSchedule(ScheduledExecutorService periodicExecutor, TableBucket tableBucket) {
            this.periodicExecutor = periodicExecutor;
            this.tableBucket = tableBucket;
        }

        boolean isActive() {
            return started;
        }

        synchronized void start(long initialDelayMs, Runnable triggerAction) {
            if (!started) {
                started = true;
                LOG.info("TableBucket {} starts periodic snapshot", tableBucket);
                scheduleNext(initialDelayMs, triggerAction);
            }
        }

        synchronized void scheduleNext(long delayMs, Runnable triggerAction) {
            if (started && !periodicExecutor.isShutdown()) {
                LOG.debug(
                        "TableBucket {} schedules the next snapshot in {} seconds",
                        tableBucket,
                        delayMs / 1000);
                scheduledTask =
                        periodicExecutor.schedule(triggerAction, delayMs, TimeUnit.MILLISECONDS);
            }
        }

        synchronized void cancel() {
            started = false;
            if (scheduledTask != null && !scheduledTask.isDone()) {
                scheduledTask.cancel(true);
            }
        }
    }

    /** A {@link Runnable} representing the snapshot and the associated metadata. */
    public static class SnapshotRunnable {
        private final RunnableFuture<SnapshotResult> snapshotRunnable;

        private final long snapshotId;
        private final int coordinatorEpoch;
        private final int bucketLeaderEpoch;
        private final SnapshotLocation snapshotLocation;

        public SnapshotRunnable(
                RunnableFuture<SnapshotResult> snapshotRunnable,
                long snapshotId,
                int coordinatorEpoch,
                int bucketLeaderEpoch,
                SnapshotLocation snapshotLocation) {
            this.snapshotRunnable = snapshotRunnable;
            this.snapshotId = snapshotId;
            this.coordinatorEpoch = coordinatorEpoch;
            this.bucketLeaderEpoch = bucketLeaderEpoch;
            this.snapshotLocation = snapshotLocation;
        }

        RunnableFuture<SnapshotResult> getSnapshotRunnable() {
            return snapshotRunnable;
        }

        public long getSnapshotId() {
            return snapshotId;
        }

        public SnapshotLocation getSnapshotLocation() {
            return snapshotLocation;
        }

        public int getCoordinatorEpoch() {
            return coordinatorEpoch;
        }

        public int getBucketLeaderEpoch() {
            return bucketLeaderEpoch;
        }
    }
}
