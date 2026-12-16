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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Charges whole pages until batch removal or window retirement. Retirement immediately releases
 * accounted pages and unblocks the target bucket even with an RPC in flight. Claim identity and
 * window retirement fence late completions. Callbacks run outside the lock.
 */
@Internal
@ThreadSafe
final class IndexSendBuffer {
    static final int PAGE_SIZE = 4096;

    @FunctionalInterface
    interface BucketScheduler {
        void scheduleBucket(TableBucket bucket, long delayNanos);
    }

    private final long maxBufferBytes;
    private final Object bufferLock = new Object();

    @GuardedBy("bufferLock")
    private final Map<TableBucket, BucketQueue> queues = new HashMap<>();

    @GuardedBy("bufferLock")
    private long reservedBytes;

    @GuardedBy("bufferLock")
    private boolean waitingForCapacity;

    private volatile BucketScheduler bucketScheduler = (bucket, delay) -> {};
    private volatile Runnable capacityListener = () -> {};

    IndexSendBuffer(long maxBufferBytes) {
        this.maxBufferBytes = maxBufferBytes;
    }

    void setBucketScheduler(BucketScheduler scheduler) {
        bucketScheduler = checkNotNull(scheduler, "scheduler");
    }

    void setCapacityListener(Runnable listener) {
        capacityListener = checkNotNull(listener, "listener");
    }

    long capacityBytes() {
        return maxBufferBytes;
    }

    long reservedBytes() {
        synchronized (bufferLock) {
            return reservedBytes;
        }
    }

    boolean requestCapacityWakeupIfInsufficient(long requiredFreeBytes) {
        checkArgument(requiredFreeBytes > 0, "Required bytes must be positive");
        synchronized (bufferLock) {
            if (reservedBytes <= maxBufferBytes - requiredFreeBytes) {
                return false;
            }
            waitingForCapacity = true;
            return true;
        }
    }

    Reservation newReservation() {
        return new Reservation();
    }

    /** Transfers ownership once, before notifying any sender of the admitted window. */
    void publishWindow(List<IndexBatch> batches, Reservation reservation) {
        checkArgument(!batches.isEmpty(), "Missing window batches");
        IndexReplicationWindow window = batches.get(0).window;
        Set<TableBucket> targets = new HashSet<>();
        long retainedBytes = 0;
        long payloadBytes = 0;
        for (IndexBatch batch : batches) {
            checkArgument(
                    batch.window == window && targets.add(batch.targetBucket),
                    "Expected distinct targets of one window");
            retainedBytes += batch.retainedBytes;
            payloadBytes += batch.records.getBytesLength();
        }
        reservation.checkTransfer(this, retainedBytes);
        window.admit(payloadBytes, targets);
        List<TableBucket> newHeads = null;
        synchronized (bufferLock) {
            for (IndexBatch batch : batches) {
                BucketQueue queue =
                        queues.computeIfAbsent(batch.targetBucket, ignored -> new BucketQueue());
                if (queue.batches.isEmpty()) {
                    if (newHeads == null) {
                        newHeads = new ArrayList<>();
                    }
                    newHeads.add(batch.targetBucket);
                }
                queue.batches.addLast(batch);
            }
            reservation.markTransferred();
        }
        if (newHeads != null) {
            newHeads.forEach(this::scheduleNow);
        }
    }

    private void scheduleNow(TableBucket bucket) {
        bucketScheduler.scheduleBucket(bucket, 0L);
    }

    @Nullable
    IndexBatch tryClaimHead(TableBucket bucket) {
        long delay;
        synchronized (bufferLock) {
            BucketQueue queue = queues.get(bucket);
            if (queue == null || queue.claimed != null) {
                return null;
            }
            IndexBatch head = queue.batches.getFirst();
            delay = head.window.remainingRetryDelayNanos();
            if (delay == 0) {
                queue.claimed = head;
                return head;
            }
        }
        bucketScheduler.scheduleBucket(bucket, delay);
        return null;
    }

    boolean removeClaimedBatch(IndexBatch batch) {
        TableBucket bucket = batch.targetBucket;
        boolean more;
        synchronized (bufferLock) {
            BucketQueue queue = queues.get(bucket);
            if (queue == null || queue.claimed != batch) {
                return false;
            }
            queue.claimed = null;
            queue.batches.removeFirst();
            more = !queue.batches.isEmpty();
            if (!more) {
                queues.remove(bucket);
            }
        }
        release(batch.retainedBytes);
        if (more) {
            scheduleNow(bucket);
        }
        return true;
    }

    /** Returns true if the batch remains queued for retry. */
    boolean scheduleRetry(IndexBatch batch) {
        TableBucket bucket = batch.targetBucket;
        boolean active;
        synchronized (bufferLock) {
            BucketQueue queue = queues.get(bucket);
            if (queue == null || queue.claimed != batch) {
                return false;
            }
            active = batch.window.recordFailure();
            if (active) {
                queue.claimed = null;
            }
        }
        if (!active) {
            removeClaimedBatch(batch);
            return false;
        }
        bucketScheduler.scheduleBucket(bucket, batch.window.remainingRetryDelayNanos());
        return true;
    }

    void retireWindows(Collection<IndexReplicationWindow> windows) {
        Set<TableBucket> ready = new HashSet<>();
        long released = 0;
        for (IndexReplicationWindow window : windows) {
            window.tryRetire();
            synchronized (bufferLock) {
                for (TableBucket bucket : window.targetBuckets()) {
                    released += removeWindowBatch(bucket, window, ready);
                }
            }
        }
        release(released);
        ready.forEach(this::scheduleNow);
    }

    @GuardedBy("bufferLock")
    private long removeWindowBatch(
            TableBucket bucket, IndexReplicationWindow window, Set<TableBucket> ready) {
        BucketQueue queue = queues.get(bucket);
        if (queue == null) {
            return 0;
        }
        for (Iterator<IndexBatch> iterator = queue.batches.iterator(); iterator.hasNext(); ) {
            IndexBatch batch = iterator.next();
            if (batch.window != window) {
                continue;
            }
            boolean wasHead = batch == queue.batches.getFirst();
            if (batch == queue.claimed) {
                queue.claimed = null;
            }
            iterator.remove();
            if (queue.batches.isEmpty()) {
                queues.remove(bucket);
                ready.remove(bucket);
            } else if (wasHead) {
                ready.add(bucket);
            }
            return batch.retainedBytes;
        }
        return 0;
    }

    void discardClaims() {
        List<IndexBatch> claims = new ArrayList<>();
        synchronized (bufferLock) {
            for (BucketQueue queue : queues.values()) {
                if (queue.claimed != null) {
                    claims.add(queue.claimed);
                }
            }
        }
        claims.forEach(this::removeClaimedBatch);
    }

    private void release(long bytes) {
        if (bytes == 0) {
            return;
        }
        synchronized (bufferLock) {
            checkState(reservedBytes >= bytes, "Reserved bytes underflow");
            reservedBytes -= bytes;
            if (!waitingForCapacity) {
                return;
            }
            waitingForCapacity = false;
        }
        capacityListener.run();
    }

    /** Owned by a single builder until publication or close. */
    final class Reservation implements AutoCloseable {
        private long windowBytes;
        private boolean closed;

        long retainedBytes() {
            return windowBytes;
        }

        MemorySegment allocatePage(int pageSize) {
            checkState(!closed, "Closed reservation");
            checkArgument(pageSize > 0, "Page size must be positive");
            if (windowBytes > maxBufferBytes - pageSize) {
                throw new RecordTooLargeException(
                        "Index window exceeds budget of " + maxBufferBytes + " bytes");
            }
            synchronized (bufferLock) {
                if (reservedBytes > maxBufferBytes - pageSize) {
                    waitingForCapacity = true;
                    throw new BufferFullException(windowBytes + pageSize);
                }
                reservedBytes += pageSize;
            }
            try {
                MemorySegment page = MemorySegment.allocateHeapMemory(pageSize);
                windowBytes += pageSize;
                return page;
            } catch (RuntimeException | Error failure) {
                release(pageSize);
                throw failure;
            }
        }

        private void checkTransfer(IndexSendBuffer owner, long retainedBytes) {
            checkState(
                    !closed && owner == IndexSendBuffer.this && windowBytes == retainedBytes,
                    "Reservation does not own the window pages");
        }

        private void markTransferred() {
            closed = true;
        }

        /** Releases only pages not already transferred to the queue. */
        @Override
        public void close() {
            if (!closed) {
                closed = true;
                release(windowBytes);
            }
        }
    }

    static final class BufferFullException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        final long requiredFreeBytes;

        private BufferFullException(long requiredFreeBytes) {
            this.requiredFreeBytes = requiredFreeBytes;
        }

        /** Capacity contention is normal flow control. */
        @Override
        public Throwable fillInStackTrace() {
            return this;
        }
    }

    private static final class BucketQueue {
        private final Deque<IndexBatch> batches = new ArrayDeque<>();
        @Nullable private IndexBatch claimed;
    }
}
