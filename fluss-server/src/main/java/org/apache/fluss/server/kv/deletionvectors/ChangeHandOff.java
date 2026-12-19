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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.metadata.TableBucket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The hand-off of a bucket's key changes from its write path to its deletion vector state. It has
 * one producer, since the KV lock serializes a bucket's writes, and one consumer. A write never
 * waits for the consumer.
 *
 * <p>A batch is queued before {@link #queuedEnd} moves past it, and a drain reads {@link
 * #queuedEnd} before it polls. So every batch below the end a drain returns has been drained, or
 * reported by a failure or overflow marker drained with it. A drain may also take batches above
 * that end.
 *
 * <p>Once too many changes are queued, the hand-off overflows: it queues one overflow marker and
 * drops all later batches. After a failure or an overflow marker, the consumer reads the changes
 * from the log instead, from the end of what it applied.
 */
@ThreadSafe
final class ChangeHandOff {

    private static final Logger LOG = LoggerFactory.getLogger(ChangeHandOff.class);

    // the number of queued changes past which the hand-off overflows
    static final long OVERFLOW_THRESHOLD = 100_000;

    /**
     * The changes of one appended batch, a failure to hand them over, or the marker of an overflow,
     * after which every batch is dropped.
     */
    static final class Batch {
        final List<KeyChange> changes;
        @Nullable final Throwable failure;
        final boolean overflow;

        private Batch(List<KeyChange> changes, @Nullable Throwable failure, boolean overflow) {
            this.changes = changes;
            this.failure = failure;
            this.overflow = overflow;
        }
    }

    private final TableBucket tableBucket;
    private final long overflowThreshold;
    private final ConcurrentLinkedQueue<Batch> queue = new ConcurrentLinkedQueue<>();
    private final AtomicLong queuedChanges = new AtomicLong();
    // the log end after the last batch queued, or -1; dropped batches do not move it
    private volatile long queuedEnd = -1;
    // set once the hand-off overflowed
    private volatile boolean dropping;

    @Nullable private Runnable beforeAdd;

    @Nullable private Runnable afterEmptyPoll;

    ChangeHandOff(TableBucket tableBucket, long overflowThreshold) {
        this.tableBucket = tableBucket;
        this.overflowThreshold = overflowThreshold;
    }

    /**
     * Queues the changes of an appended batch that moved the log end to {@code logEnd}. The caller
     * must not change the list afterwards. After an overflow, the changes are dropped.
     */
    void add(List<KeyChange> changes, long logEnd) {
        if (!dropping && queuedChanges.get() > overflowThreshold) {
            dropping = true;
            LOG.warn(
                    "The deletion vectors of {} fell behind with {} changes queued; later changes"
                            + " are dropped and read from the log.",
                    tableBucket,
                    queuedChanges.get());
            queue.add(new Batch(Collections.emptyList(), null, true));
        }
        if (dropping) {
            return;
        }
        if (!changes.isEmpty()) {
            if (beforeAdd != null) {
                beforeAdd.run();
            }
            queue.add(new Batch(changes, null, false));
            queuedChanges.addAndGet(changes.size());
        }
        if (logEnd > queuedEnd) {
            queuedEnd = logEnd;
        }
    }

    /** Queues a failure to hand over the changes of an appended batch. */
    void fail(Throwable cause) {
        queue.add(new Batch(Collections.emptyList(), cause, false));
    }

    /**
     * Drains the queue into {@code sink}. Only the consumer calls it. Returns the log end below
     * which every batch has been drained or reported by a marker, or -1 if no batch was ever
     * queued.
     */
    long drain(Consumer<Batch> sink) {
        // read before polling, so every batch below it is already queued
        long end = queuedEnd;
        Batch batch;
        while ((batch = queue.poll()) != null) {
            queuedChanges.addAndGet(-batch.changes.size());
            sink.accept(batch);
        }
        if (afterEmptyPoll != null) {
            afterEmptyPoll.run();
        }
        return end;
    }

    @VisibleForTesting
    void setBeforeAdd(@Nullable Runnable beforeAdd) {
        this.beforeAdd = beforeAdd;
    }

    @VisibleForTesting
    void setAfterEmptyPoll(@Nullable Runnable afterEmptyPoll) {
        this.afterEmptyPoll = afterEmptyPoll;
    }
}
