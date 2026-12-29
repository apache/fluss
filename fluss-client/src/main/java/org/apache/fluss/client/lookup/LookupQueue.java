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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;

import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * A queue that buffers the pending lookup operations and provides a list of {@link LookupQuery}
 * when call method {@link #drain()}.
 */
@ThreadSafe
@Internal
class LookupQueue {

    // How long drain() waits on an empty queue when the batch timeout is zero. The wait is bounded,
    // as the sender also has to get to re-enqueued lookups and to lookups waiting for a leader.
    private static final long IDLE_WAIT_NANOS =
            ConfigOptions.CLIENT_LOOKUP_BATCH_TIMEOUT.defaultValue().toNanos();

    private volatile boolean closed;
    // buffering both the Lookup and PrefixLookup.
    // TODO This queue could be refactored into a memory-managed queue similar to
    // RecordAccumulator, which would significantly improve the efficiency of lookup batching. Trace
    // by https://github.com/apache/fluss/issues/2124
    private final ArrayBlockingQueue<AbstractLookupQuery<?>> lookupQueue;
    private final BlockingQueue<AbstractLookupQuery<?>> reEnqueuedLookupQueue;
    private final int maxBatchSize;
    private final long batchTimeoutNanos;
    // Retry times are checked against this clock. The sender takes it from here to set them.
    private final Clock clock;
    // The thread that drains the queue, i.e. the sender thread.
    private volatile Thread drainingThread;

    LookupQueue(Configuration conf) {
        this(conf, SystemClock.getInstance());
    }

    @VisibleForTesting
    LookupQueue(Configuration conf, Clock clock) {
        this.lookupQueue =
                new ArrayBlockingQueue<>(conf.get(ConfigOptions.CLIENT_LOOKUP_QUEUE_SIZE));
        this.reEnqueuedLookupQueue = new LinkedBlockingQueue<>();
        this.maxBatchSize = conf.get(ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE);
        this.batchTimeoutNanos = conf.get(ConfigOptions.CLIENT_LOOKUP_BATCH_TIMEOUT).toNanos();
        this.clock = clock;
        this.closed = false;
    }

    void appendLookup(AbstractLookupQuery<?> lookup) {
        if (closed) {
            throw new IllegalStateException(
                    "Can not append lookup operation since the LookupQueue is closed.");
        }

        if (Thread.currentThread() == drainingThread) {
            // A completion callback on the sender thread, e.g. a lookuper rerouting a lookup of a
            // dropped partition, must not wait for space in the queue, as only this thread drains
            // it.
            if (!lookupQueue.offer(lookup)) {
                reEnqueuedLookupQueue.add(lookup);
            }
            return;
        }
        try {
            lookupQueue.put(lookup);
        } catch (InterruptedException e) {
            lookup.future().completeExceptionally(e);
        }
    }

    void reEnqueue(AbstractLookupQuery<?> lookup) {
        if (closed) {
            throw new IllegalStateException(
                    "Can not re-enqueue lookup operation since the LookupQueue is closed.");
        }

        try {
            reEnqueuedLookupQueue.put(lookup);
        } catch (InterruptedException e) {
            lookup.future().completeExceptionally(e);
        }
    }

    /**
     * Re-enqueues the lookup unless the queue is closed. Only for the draining thread: a lookup
     * that it adds just as the queue gets closed is still drained by its final {@link #drainAll()}.
     *
     * @return false if the queue is closed and the lookup was not re-enqueued
     */
    boolean tryReEnqueue(AbstractLookupQuery<?> lookup) {
        if (closed) {
            return false;
        }
        reEnqueuedLookupQueue.add(lookup);
        return true;
    }

    /** Returns the clock that the retry times of re-enqueued lookups are checked against. */
    Clock clock() {
        return clock;
    }

    boolean hasUnDrained() {
        return !lookupQueue.isEmpty() || !reEnqueuedLookupQueue.isEmpty();
    }

    /** Drain a batch of {@link LookupQuery}s from the lookup queue. */
    List<AbstractLookupQuery<?>> drain() throws Exception {
        drainingThread = Thread.currentThread();
        final long startNanos = System.nanoTime();
        List<AbstractLookupQuery<?>> lookupOperations = new ArrayList<>(maxBatchSize);
        int count = 0;
        while (true) {
            long waitNanos = batchTimeoutNanos - (System.nanoTime() - startNanos);

            long nextRetryDelayNanos = Long.MAX_VALUE;
            int reEnqueuedToCheck = reEnqueuedLookupQueue.size();
            while (reEnqueuedToCheck > 0 && count < maxBatchSize) {
                AbstractLookupQuery<?> lookup = reEnqueuedLookupQueue.poll();
                if (lookup == null) {
                    break;
                }
                long retryDelayMs = lookup.nextRetryTimeMs() - clock.milliseconds();
                if (retryDelayMs <= 0) {
                    lookupOperations.add(lookup);
                    count++;
                } else {
                    nextRetryDelayNanos =
                            Math.min(
                                    nextRetryDelayNanos,
                                    TimeUnit.MILLISECONDS.toNanos(retryDelayMs));
                    reEnqueuedLookupQueue.add(lookup);
                }
                reEnqueuedToCheck--;
            }

            long lookupWaitNanos = waitNanos;
            if (batchTimeoutNanos == 0 && count == 0) {
                // Without a batch timeout, an empty queue waits for a lookup, so that the sender
                // does not spin.
                lookupWaitNanos = IDLE_WAIT_NANOS;
            }
            if (count == 0 && nextRetryDelayNanos != Long.MAX_VALUE) {
                lookupWaitNanos = Math.min(lookupWaitNanos, Math.max(1L, nextRetryDelayNanos));
            }
            AbstractLookupQuery<?> lookup = lookupQueue.poll(lookupWaitNanos, TimeUnit.NANOSECONDS);
            if (lookup == null) {
                break;
            }
            lookupOperations.add(lookup);
            count++;
            int transferred = lookupQueue.drainTo(lookupOperations, maxBatchSize - count);
            count += transferred;
            // The timeout ends the batch here, so that even a zero timeout reads the queues once.
            if (count >= maxBatchSize || System.nanoTime() - startNanos >= batchTimeoutNanos) {
                break;
            }
        }
        return lookupOperations;
    }

    /** Drain all the {@link LookupQuery}s from the lookup queue. */
    List<AbstractLookupQuery<?>> drainAll() {
        drainingThread = Thread.currentThread();
        List<AbstractLookupQuery<?>> lookupOperations = new ArrayList<>(lookupQueue.size());
        lookupQueue.drainTo(lookupOperations);
        reEnqueuedLookupQueue.drainTo(lookupOperations);
        return lookupOperations;
    }

    public void close() {
        closed = true;
    }

    @VisibleForTesting
    ArrayBlockingQueue<AbstractLookupQuery<?>> getLookupQueue() {
        return lookupQueue;
    }

    @VisibleForTesting
    BlockingQueue<AbstractLookupQuery<?>> getReEnqueuedLookupQueue() {
        return reEnqueuedLookupQueue;
    }
}
