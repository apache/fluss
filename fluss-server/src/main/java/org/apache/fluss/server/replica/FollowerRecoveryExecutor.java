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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.shaded.guava32.com.google.common.util.concurrent.Uninterruptibles;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;

/** Runs follower recovery in temporary pools owned by a single recovery batch. */
final class FollowerRecoveryExecutor {
    private final boolean enabled;
    private final int threadsPerDataDir;

    FollowerRecoveryExecutor(boolean enabled, int threadsPerDataDir) {
        this.enabled = enabled;
        this.threadsPerDataDir = threadsPerDataDir;
    }

    /** Returns whether the caller needs to restore an interrupt after registering fetchers. */
    boolean recover(List<Replica> replicas, Consumer<Replica> recovery) {
        if (!enabled) {
            replicas.forEach(recovery);
            return false;
        }
        if (replicas.size() <= 1) {
            replicas.forEach(recovery);
        } else {
            Map<File, List<Runnable>> directoryTasks = new LinkedHashMap<>();
            for (Replica replica : replicas) {
                directoryTasks
                        .computeIfAbsent(
                                replica.getLogTablet().getDataDir(), ignored -> new ArrayList<>())
                        .add(() -> recovery.accept(replica));
            }
            recoverDirectories(directoryTasks);
        }
        // Uninterruptibles restores the flag even on failure. Defer it only on success.
        return Thread.interrupted();
    }

    @VisibleForTesting
    void recoverDirectories(Map<File, List<Runnable>> directoryTasks) {
        if (directoryTasks.size() == 1 && threadsPerDataDir == 1) {
            // Match parallel recovery by attempting the whole batch before propagating failures.
            Throwable failure = null;
            for (Runnable task : directoryTasks.values().iterator().next()) {
                try {
                    task.run();
                } catch (Throwable t) {
                    failure = ExceptionUtils.firstOrSuppressed(t, failure);
                }
            }
            if (failure != null) {
                ExceptionUtils.rethrow(failure);
            }
            return;
        }

        List<ExecutorService> pools = new ArrayList<>();
        List<Future<?>> tasks = new ArrayList<>();
        Throwable submissionFailure = null;
        try {
            for (Map.Entry<File, List<Runnable>> directory : directoryTasks.entrySet()) {
                ExecutorService pool =
                        Executors.newFixedThreadPool(
                                Math.min(threadsPerDataDir, directory.getValue().size()),
                                new ExecutorThreadFactory(
                                        "follower-recovery-"
                                                + directory.getKey().getAbsolutePath()));
                pools.add(pool);
                for (Runnable task : directory.getValue()) {
                    tasks.add(pool.submit(task));
                }
            }
        } catch (Throwable t) {
            submissionFailure = t;
        } finally {
            // Keep the replica state change lock until all accepted work has stopped using logs.
            pools.forEach(ExecutorService::shutdown);
            pools.forEach(Uninterruptibles::awaitTerminationUninterruptibly);
        }

        Throwable failure = null;
        for (Future<?> task : tasks) {
            try {
                Uninterruptibles.getUninterruptibly(task);
            } catch (ExecutionException e) {
                failure =
                        ExceptionUtils.firstOrSuppressed(
                                ExceptionUtils.stripExecutionException(e), failure);
            }
        }
        if (submissionFailure != null) {
            failure = ExceptionUtils.firstOrSuppressed(submissionFailure, failure);
        }
        if (failure != null) {
            ExceptionUtils.rethrow(failure);
        }
    }
}
