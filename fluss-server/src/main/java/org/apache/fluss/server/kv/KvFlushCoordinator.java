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

package org.apache.fluss.server.kv;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.server.kv.KvTablet.FlushState;
import org.apache.fluss.server.utils.FatalErrorHandler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Coordinates flush ownership and retries for one tablet. The monitor is a leaf lock: never acquire
 * tablet locks, perform I/O, dispatch work or invoke callbacks while holding it.
 */
@ThreadSafe
final class KvFlushCoordinator {
    private static final Logger LOG = LoggerFactory.getLogger(KvFlushCoordinator.class);
    private static final long MIN_FLUSH_RETRY_DELAY_MS = 100L;
    private static final long MAX_FLUSH_RETRY_DELAY_MS = 1_000L;
    // Cap the backoff shift so MIN_FLUSH_RETRY_DELAY_MS << shift cannot overflow.
    private static final int MAX_FLUSH_RETRY_BACKOFF_SHIFT =
            64 - Long.numberOfLeadingZeros(MAX_FLUSH_RETRY_DELAY_MS / MIN_FLUSH_RETRY_DELAY_MS);

    private final KvTablet tablet;
    private final KvFlushScheduler scheduler;
    private final Object lock = new Object();

    @GuardedBy("lock")
    private FlushState state = FlushState.IDLE;

    @GuardedBy("lock")
    private long requestedFlushOffset;

    @GuardedBy("lock")
    private int flushRetryAttempts;

    @GuardedBy("lock")
    @Nullable
    private FatalErrorHandler asyncFatalErrorHandler;

    KvFlushCoordinator(KvTablet tablet, KvFlushScheduler scheduler) {
        this.tablet = tablet;
        this.scheduler = scheduler;
    }

    void requestFlush(long exclusiveUpToLogOffset, FatalErrorHandler fatalErrorHandler) {
        synchronized (lock) {
            asyncFatalErrorHandler = fatalErrorHandler;
            if (!requestFlushInternal(exclusiveUpToLogOffset)) {
                return;
            }
        }
        scheduler.enqueue(tablet);
    }

    void requestFlushOnBackpressure(long highWatermark) {
        synchronized (lock) {
            if (!requestFlushInternal(Math.max(requestedFlushOffset, highWatermark))) {
                return;
            }
        }
        scheduler.enqueue(tablet);
    }

    @GuardedBy("lock")
    private boolean requestFlushInternal(long target) {
        if (tablet.isClosed() || target <= tablet.getFlushedLogOffset()) {
            return false;
        }
        requestedFlushOffset = Math.max(requestedFlushOffset, target);
        if (state != FlushState.IDLE) {
            return false;
        }
        transition(FlushState.IDLE, FlushState.QUEUED);
        return true;
    }

    void requestRetry() {
        synchronized (lock) {
            if (tablet.isClosed() || state != FlushState.STORAGE_BLOCKED) {
                return;
            }
            transition(FlushState.STORAGE_BLOCKED, FlushState.QUEUED);
        }
        scheduler.enqueue(tablet);
    }

    boolean tryStartRun() {
        synchronized (lock) {
            if (tablet.isClosed() || state != FlushState.QUEUED) {
                return false;
            }
            transition(FlushState.QUEUED, FlushState.RUNNING);
            return true;
        }
    }

    long captureTargetOrFinishIdle(long flushedLogOffset) {
        synchronized (lock) {
            if (tablet.isClosed()) {
                return -1L;
            }
            if (requestedFlushOffset <= flushedLogOffset) {
                transition(FlushState.RUNNING, FlushState.IDLE);
                return -1L;
            }
            return requestedFlushOffset;
        }
    }

    PostFlushAction markOrphanedPreparedForRetry() {
        synchronized (lock) {
            if (tablet.isClosed()) {
                return PostFlushAction.NONE;
            }
            transition(FlushState.RUNNING, FlushState.STORAGE_BLOCKED);
            return PostFlushAction.RETRY_LATER;
        }
    }

    PostFlushAction finishRun(long flushedLogOffset) {
        synchronized (lock) {
            if (tablet.isClosed()) {
                return PostFlushAction.NONE;
            }
            if (requestedFlushOffset <= flushedLogOffset) {
                transition(FlushState.RUNNING, FlushState.IDLE);
                return PostFlushAction.NONE;
            }
            transition(FlushState.RUNNING, FlushState.QUEUED);
            return PostFlushAction.ENQUEUE;
        }
    }

    void dispatchPostFlushAction(PostFlushAction action) {
        if (action == PostFlushAction.ENQUEUE) {
            scheduler.enqueue(tablet);
        } else if (action == PostFlushAction.RETRY_LATER) {
            scheduler.retryLater(tablet);
        }
    }

    void delayAfterBackpressure(StorageBackpressureException e) {
        LOG.debug("KV flush for {} delayed by RocksDB backpressure.", tablet.getTableBucket(), e);
        long delayMs;
        synchronized (lock) {
            if (tablet.isClosed()) {
                return;
            }
            transition(FlushState.RUNNING, FlushState.STORAGE_BLOCKED);
            delayMs = nextFlushRetryDelayMs();
        }
        scheduler.retryLater(tablet, delayMs);
    }

    /** Cap the delay, not the retry count: giving up would stall the high watermark. */
    @GuardedBy("lock")
    private long nextFlushRetryDelayMs() {
        int shift = Math.min(flushRetryAttempts, MAX_FLUSH_RETRY_BACKOFF_SHIFT);
        if (flushRetryAttempts < MAX_FLUSH_RETRY_BACKOFF_SHIFT) {
            flushRetryAttempts++;
        }
        return Math.min(MIN_FLUSH_RETRY_DELAY_MS << shift, MAX_FLUSH_RETRY_DELAY_MS);
    }

    void resetBackoff() {
        synchronized (lock) {
            flushRetryAttempts = 0;
        }
    }

    void failRun(Throwable t) {
        FatalErrorHandler fatalErrorHandler;
        synchronized (lock) {
            state = FlushState.IDLE;
            fatalErrorHandler = asyncFatalErrorHandler;
        }
        if (fatalErrorHandler != null) {
            fatalErrorHandler.onFatalError(
                    new KvStorageException("Failed to flush kv pre-write buffer.", t));
        } else {
            LOG.error("Failed to flush kv pre-write buffer for {}.", tablet.getTableBucket(), t);
        }
    }

    void stop() {
        synchronized (lock) {
            state = FlushState.IDLE;
        }
    }

    @VisibleForTesting
    FlushState getState() {
        synchronized (lock) {
            return state;
        }
    }

    @VisibleForTesting
    void setState(FlushState state) {
        synchronized (lock) {
            this.state = state;
        }
    }

    @GuardedBy("lock")
    private void transition(FlushState expected, FlushState target) {
        checkState(
                state == expected,
                "Invalid flush state transition for %s: expected %s but was %s (target %s).",
                tablet.getTableBucket(),
                expected,
                state,
                target);
        state = target;
    }

    enum PostFlushAction {
        NONE,
        ENQUEUE,
        RETRY_LATER
    }
}
