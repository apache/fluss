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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.concurrent.Scheduler;
import org.apache.fluss.utils.function.ThrowingRunnable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs the background tasks of the {@link DeletionVectorManager}s on one tablet server. */
@Internal
public final class DeletionVectorScheduler implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(DeletionVectorScheduler.class);

    private static final int APPLY_THREADS = 4;
    // more than the others, since loads mostly wait for small remote reads
    private static final int LOAD_THREADS = 16;
    private static final int CHECKPOINT_THREADS = 2;

    @VisibleForTesting static final long APPLY_RETRY_DELAY_MS = 1_000;

    // doesn't grow, since acks wait
    private static final ExponentialBackoff APPLY_RETRY_BACKOFF =
            new ExponentialBackoff(APPLY_RETRY_DELAY_MS, 1, APPLY_RETRY_DELAY_MS, 0);
    private static final ExponentialBackoff RETRY_BACKOFF =
            new ExponentialBackoff(1_000, 2, 30_000, 0.2);

    // apart from the others, since acks wait for its tasks
    private final Scheduler applyScheduler;
    private final Scheduler loadScheduler;
    // apart from the loads, which a long rebuild or checkpoint must not hold up
    private final Scheduler rebuildScheduler;
    private final Scheduler checkpointScheduler;
    private volatile boolean closed;

    public DeletionVectorScheduler(int rebuildThreads) {
        this(
                new FlussScheduler(APPLY_THREADS, true, "deletion-vectors-"),
                new FlussScheduler(LOAD_THREADS, true, "position-index-loads-"),
                new FlussScheduler(rebuildThreads, true, "pending-deletes-rebuilds-"),
                new FlussScheduler(CHECKPOINT_THREADS, true, "position-index-checkpoints-"));
    }

    @VisibleForTesting
    DeletionVectorScheduler(
            Scheduler applyScheduler,
            Scheduler loadScheduler,
            Scheduler rebuildScheduler,
            Scheduler checkpointScheduler) {
        this.applyScheduler = applyScheduler;
        this.loadScheduler = loadScheduler;
        this.rebuildScheduler = rebuildScheduler;
        this.checkpointScheduler = checkpointScheduler;
        applyScheduler.startup();
        loadScheduler.startup();
        rebuildScheduler.startup();
        checkpointScheduler.startup();
    }

    void scheduleApplyPendingDeletes(DeletionVectorManager manager) {
        scheduleWithRetries(
                applyScheduler,
                "apply-pending-deletes",
                manager,
                manager::applyCommittedDeletes,
                APPLY_RETRY_BACKOFF,
                0);
    }

    void scheduleLoadLakeSnapshot(DeletionVectorManager manager) {
        scheduleWithRetries(
                loadScheduler,
                "load-lake-snapshot",
                manager,
                manager::loadLatestSnapshot,
                RETRY_BACKOFF,
                0);
    }

    void scheduleRebuildPendingDeletes(DeletionVectorManager manager) {
        scheduleWithRetries(
                rebuildScheduler,
                "rebuild-pending-deletes",
                manager,
                manager::rebuildPendingDeletes,
                RETRY_BACKOFF,
                0);
    }

    /** Runs once, as the next lake snapshot retries a failed checkpoint. */
    void schedulePositionIndexCheckpoint(DeletionVectorManager manager) {
        checkpointScheduler.scheduleOnce(
                "write-position-index-checkpoint", manager::writeCheckpoint);
    }

    /** Not on the checkpoint threads, as a long upload would delay it. */
    void scheduleRetireCheckpoint(DeletionVectorManager manager, IndexCheckpoint checkpoint) {
        loadScheduler.scheduleOnce(
                "retire-position-index-checkpoint",
                () -> {
                    // shutdown() still runs the queued tasks, but a stopping server shouldn't wait
                    // for a remote write of each bucket
                    if (!closed) {
                        manager.retireCheckpoint(checkpoint);
                    }
                });
    }

    /** Runs the task now, and again after a delay while it fails, until the bucket is closed. */
    private static void scheduleWithRetries(
            Scheduler scheduler,
            String taskName,
            DeletionVectorManager manager,
            ThrowingRunnable<Exception> task,
            ExponentialBackoff retryBackoff,
            int failedAttempts) {
        long delayMs = failedAttempts == 0 ? 0 : retryBackoff.backoff(failedAttempts - 1);
        scheduler.scheduleOnce(
                taskName,
                () -> {
                    try {
                        task.run();
                    } catch (Throwable t) {
                        if (manager.isClosed()) {
                            return;
                        }
                        LOG.warn(
                                "Task {} of {} failed, retrying.",
                                taskName,
                                manager.tableBucket(),
                                t);
                        scheduleWithRetries(
                                scheduler,
                                taskName,
                                manager,
                                task,
                                retryBackoff,
                                failedAttempts + 1);
                    }
                },
                delayMs);
    }

    /** Waits for the running tasks. */
    @Override
    public void close() throws InterruptedException {
        closed = true;
        applyScheduler.shutdown();
        loadScheduler.shutdown();
        rebuildScheduler.shutdown();
        checkpointScheduler.shutdown();
    }
}
