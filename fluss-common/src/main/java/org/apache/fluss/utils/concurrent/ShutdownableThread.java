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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** An abstract thread that is shutdownable . */
public abstract class ShutdownableThread extends Thread {

    protected final Logger log;

    private final boolean isInterruptible;

    private final CountDownLatch shutdownInitiated = new CountDownLatch(1);
    private final CountDownLatch shutdownComplete = new CountDownLatch(1);

    private volatile boolean isStarted = false;

    public ShutdownableThread(String name) {
        this(name, true);
    }

    public ShutdownableThread(String name, boolean isInterruptible) {
        super(name);
        this.isInterruptible = isInterruptible;
        log = LoggerFactory.getLogger(this.getClass());
        this.setDaemon(false);
    }

    public void shutdown() throws InterruptedException {
        initiateShutdown();
        awaitShutdown();
    }

    public boolean isShutdownInitiated() {
        return shutdownInitiated.getCount() == 0;
    }

    public boolean initiateShutdown() {
        synchronized (this) {
            if (isRunning()) {
                log.info("Shutting down");
                shutdownInitiated.countDown();
                if (isInterruptible) {
                    interrupt();
                }
                return true;
            } else {
                return false;
            }
        }
    }

    /** After calling initiateShutdown(), use this API to wait until the shutdown is complete. */
    public void awaitShutdown() throws InterruptedException {
        if (!isShutdownInitiated()) {
            throw new IllegalStateException(
                    "initiateShutdown() was not called before awaitShutdown()");
        } else {
            if (isStarted) {
                shutdownComplete.await();
            }
            log.info("Shutdown completed");
        }
    }

    /** Waits up to the given timeout for an initiated shutdown to complete. */
    public boolean awaitShutdown(long timeout, TimeUnit unit) throws InterruptedException {
        if (!isShutdownInitiated()) {
            throw new IllegalStateException(
                    "initiateShutdown() was not called before awaitShutdown()");
        }
        boolean completed = !isStarted || shutdownComplete.await(timeout, unit);
        if (completed) {
            log.info("Shutdown completed");
        }
        return completed;
    }

    /** Waits for all threads to shut down before restoring the caller's interrupt status. */
    public static void awaitShutdown(ShutdownableThread[] threads) {
        boolean interrupted = false;
        for (ShutdownableThread thread : threads) {
            while (true) {
                try {
                    thread.awaitShutdown();
                    break;
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Returns the threads still running at the shared {@link System#nanoTime()} deadline. */
    public static List<String> awaitShutdown(ShutdownableThread[] threads, long deadlineNanos) {
        List<String> stillRunning = new ArrayList<>();
        boolean interrupted = false;
        for (ShutdownableThread thread : threads) {
            while (true) {
                long remainingNanos = Math.max(0L, deadlineNanos - System.nanoTime());
                try {
                    if (!thread.awaitShutdown(remainingNanos, TimeUnit.NANOSECONDS)) {
                        stillRunning.add(thread.getName());
                    }
                    break;
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        return stillRunning;
    }

    /**
     * This method is repeatedly invoked until the thread shuts down or this method throws an
     * exception.
     */
    public abstract void doWork() throws Exception;

    public void run() {
        isStarted = true;
        log.info("Starting");
        try {
            while (isRunning()) {
                doWork();
            }
        } catch (Error e) {
            shutdownInitiated.countDown();
            shutdownComplete.countDown();
            log.info("Stopped");
            System.exit(-1);
        } catch (Throwable e) {
            if (isRunning()) {
                log.error("Error due to", e);
            }
        } finally {
            shutdownComplete.countDown();
        }
        log.info("Stopped");
    }

    /**
     * Causes the current thread to wait until the shutdown is initiated, or the specified waiting
     * time elapses.
     */
    protected void pause(long timeout, TimeUnit unit) throws InterruptedException {
        if (shutdownInitiated.await(timeout, unit)) {
            log.trace("shutdownInitiated latch count reached zero. Shutdown called.");
        }
    }

    public boolean isRunning() {
        return !isShutdownInitiated();
    }
}
