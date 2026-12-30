/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.replica.delay;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.server.utils.timer.DefaultTimer;
import org.apache.fluss.server.utils.timer.Timer;
import org.apache.fluss.server.utils.timer.TimerTask;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.ShutdownableThread;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.concurrent.RejectedExecutionException;

/**
 * Dedicated timer for partial-data follower fetch linger tasks.
 *
 * <p>Linger tasks are kept off {@link DelayedOperationManager}'s timeout timer so the manager's
 * pending count stays one-to-one with watched delayed fetches. The production timer uses {@link
 * SystemClock} to avoid depending on injected test clocks.
 */
@ThreadSafe
public class DelayedFetchLingerTimer {
    private static final long REAPER_ADVANCE_MS = 200L;

    private final Timer timer;
    private final Clock clock;
    @Nullable private final ShutdownableThread reaper;
    private volatile boolean closed;

    public DelayedFetchLingerTimer(int serverId) {
        this(
                new DefaultTimer("delay-fetch-linger", 1, 20, SystemClock.getInstance()),
                SystemClock.getInstance(),
                true,
                serverId);
    }

    @VisibleForTesting
    public DelayedFetchLingerTimer(Timer timer, Clock clock, boolean startReaper) {
        this(timer, clock, startReaper, 0);
    }

    private DelayedFetchLingerTimer(Timer timer, Clock clock, boolean startReaper, int serverId) {
        this.timer = timer;
        this.clock = clock;
        if (startReaper) {
            this.reaper = new LingerReaper("DelayedFetchLingerReaper-" + serverId, timer);
            this.reaper.start();
        } else {
            this.reaper = null;
        }
    }

    /**
     * Schedules a linger task. Tasks submitted after shutdown are ignored.
     *
     * @param task the task to schedule
     */
    public void schedule(TimerTask task) {
        if (closed) {
            return;
        }
        try {
            timer.add(task);
        } catch (RejectedExecutionException e) {
            if (!closed) {
                throw e;
            }
        }
    }

    /** Returns the clock backing the underlying timer. */
    public Clock clock() {
        return timer instanceof DefaultTimer ? ((DefaultTimer) timer).clock() : clock;
    }

    /** Returns the number of pending linger tasks. */
    public int numPendingTasks() {
        return timer.numOfTimerTasks();
    }

    /** Shuts down the reaper and underlying timer. */
    public void shutdown() {
        closed = true;
        if (reaper != null) {
            reaper.initiateShutdown();
            try {
                timer.add(
                        new TimerTask(0) {
                            @Override
                            public void run() {}
                        });
            } catch (RejectedExecutionException e) {
                // The timer is already shutting down.
            }
            try {
                reaper.awaitShutdown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new FlussRuntimeException(
                        "Error while shutdown delayed fetch linger timer", e);
            }
        }
        timer.shutdown();
    }

    /** Background thread that advances the timing wheel. */
    private static final class LingerReaper extends ShutdownableThread {
        private final Timer timer;

        private LingerReaper(String name, Timer timer) {
            super(name, false);
            this.timer = timer;
        }

        @Override
        public void doWork() throws Exception {
            timer.advanceClock(REAPER_ADVANCE_MS);
        }
    }
}
