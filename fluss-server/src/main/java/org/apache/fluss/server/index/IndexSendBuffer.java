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
 * Retirement unblocks the target bucket immediately. Unclaimed batches return their pages on
 * removal. Claimed batches remain charged until the sender finishes with them.
 */
@Internal
@ThreadSafe
final class IndexSendBuffer {
    @FunctionalInterface
    interface BucketScheduler {
        void scheduleBucket(TableBucket bucket, long delayNanos);
    }

    private final IndexBufferBudget budget;
    private final Object bufferLock = new Object();

    @GuardedBy("bufferLock")
    private final Map<TableBucket, BucketQueue> queues = new HashMap<>();

    private volatile BucketScheduler bucketScheduler = (bucket, delay) -> {};

    IndexSendBuffer(long maxBufferBytes) {
        this(new IndexBufferBudget(maxBufferBytes));
    }

    IndexSendBuffer(IndexBufferBudget budget) {
        this.budget = budget;
    }

    IndexBufferBudget budget() {
        return budget;
    }

    void setBucketScheduler(BucketScheduler scheduler) {
        bucketScheduler = checkNotNull(scheduler, "scheduler");
    }

    /** Transfers ownership once, before notifying any sender of the admitted window. */
    void publishWindow(List<IndexBatch> batches, IndexBufferBudget.Reservation reservation) {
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
        reservation.checkTransfer(budget, retainedBytes);
        window.admit(payloadBytes, targets);
        List<TableBucket> newHeads = null;
        synchronized (bufferLock) {
            for (IndexBatch batch : batches) {
                BucketQueue queue =
                        queues.computeIfAbsent(batch.targetBucket, ignored -> new BucketQueue());
                if (queue.enqueue(batch)) {
                    if (newHeads == null) {
                        newHeads = new ArrayList<>();
                    }
                    newHeads.add(batch.targetBucket);
                }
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
            if (queue == null || queue.hasClaimed()) {
                return null;
            }
            delay = queue.headRetryDelayNanos();
            if (delay == 0) {
                return queue.tryClaimHead();
            }
        }
        bucketScheduler.scheduleBucket(bucket, delay);
        return null;
    }

    // Retirement may have detached the batch (wasClaimed == false). The sender still owns
    // the reservation and must release it even when there is no queue entry to complete.
    boolean completeClaimedBatch(IndexBatch batch) {
        TableBucket bucket = batch.targetBucket;
        boolean wasClaimed;
        boolean more;
        synchronized (bufferLock) {
            BucketQueue queue = queues.get(bucket);
            wasClaimed = queue != null && queue.complete(batch);
            more = wasClaimed && !queue.isEmpty();
            if (wasClaimed && !more) {
                queues.remove(bucket);
            }
        }
        budget.release(batch.takeRetainedBytesForRelease());
        if (more) {
            scheduleNow(bucket);
        }
        return wasClaimed;
    }

    /** Returns true if the batch remains queued for retry. */
    boolean scheduleRetry(IndexBatch batch) {
        TableBucket bucket = batch.targetBucket;
        boolean claimed;
        boolean active;
        long delayNanos = 0;
        synchronized (bufferLock) {
            BucketQueue queue = queues.get(bucket);
            claimed = queue != null && queue.isClaimed(batch);
            active = claimed && batch.window.recordFailure();
            if (active) {
                delayNanos = batch.recordRetryFailure();
                queue.retry(batch);
            }
        }
        if (!claimed) {
            budget.release(batch.takeRetainedBytesForRelease());
            return false;
        }
        if (!active) {
            completeClaimedBatch(batch);
            return false;
        }
        bucketScheduler.scheduleBucket(bucket, delayNanos);
        return true;
    }

    void removeWindowBatches(Collection<IndexReplicationWindow> windows) {
        Set<TableBucket> ready = new HashSet<>();
        long released = 0;
        for (IndexReplicationWindow window : windows) {
            checkState(!window.isActive(), "Window must be retired before removing batches");
            synchronized (bufferLock) {
                for (TableBucket bucket : window.targetBuckets()) {
                    released += removeWindowBatch(bucket, window, ready);
                }
            }
        }
        budget.release(released);
        ready.forEach(this::scheduleNow);
    }

    // Retirement releases only unclaimed batches. The sender releases a detached claim
    // in completeClaimedBatch or when scheduleRetry finds that the claim is gone.
    @GuardedBy("bufferLock")
    private long removeWindowBatch(
            TableBucket bucket, IndexReplicationWindow window, Set<TableBucket> ready) {
        BucketQueue queue = queues.get(bucket);
        if (queue == null) {
            return 0;
        }
        RemovedBatch removed = queue.removeWindow(window);
        if (removed == null) {
            return 0;
        }
        if (queue.isEmpty()) {
            queues.remove(bucket);
            ready.remove(bucket);
        } else if (removed.wasHead) {
            ready.add(bucket);
        }
        return removed.wasClaimed ? 0L : removed.batch.takeRetainedBytesForRelease();
    }

    void discardClaims() {
        List<IndexBatch> claims = new ArrayList<>();
        synchronized (bufferLock) {
            for (BucketQueue queue : queues.values()) {
                IndexBatch claim = queue.claimed();
                if (claim != null) {
                    claims.add(claim);
                }
            }
        }
        claims.forEach(this::completeClaimedBatch);
    }

    /** All queue operations are guarded by the enclosing buffer lock. */
    private static final class BucketQueue {
        private final Deque<IndexBatch> batches = new ArrayDeque<>();
        @Nullable private IndexBatch claimed;

        boolean enqueue(IndexBatch batch) {
            boolean becameHead = batches.isEmpty();
            batches.addLast(batch);
            return becameHead;
        }

        boolean hasClaimed() {
            return claimed != null;
        }

        boolean isClaimed(IndexBatch batch) {
            return claimed == batch;
        }

        boolean isEmpty() {
            return batches.isEmpty();
        }

        @Nullable
        IndexBatch claimed() {
            return claimed;
        }

        long headRetryDelayNanos() {
            return batches.getFirst().remainingRetryDelayNanos();
        }

        @Nullable
        IndexBatch tryClaimHead() {
            if (claimed != null || batches.isEmpty()) {
                return null;
            }
            claimed = batches.getFirst();
            return claimed;
        }

        boolean complete(IndexBatch batch) {
            if (claimed != batch) {
                return false;
            }
            claimed = null;
            IndexBatch head = batches.removeFirst();
            checkState(head == batch, "Claimed batch must be queue head");
            return true;
        }

        boolean retry(IndexBatch batch) {
            if (claimed != batch) {
                return false;
            }
            claimed = null;
            return true;
        }

        @Nullable
        RemovedBatch removeWindow(IndexReplicationWindow window) {
            for (Iterator<IndexBatch> iterator = batches.iterator(); iterator.hasNext(); ) {
                IndexBatch batch = iterator.next();
                if (batch.window == window) {
                    boolean wasHead = batch == batches.getFirst();
                    boolean wasClaimed = batch == claimed;
                    if (wasClaimed) {
                        claimed = null;
                    }
                    iterator.remove();
                    return new RemovedBatch(batch, wasHead, wasClaimed);
                }
            }
            return null;
        }
    }

    private static final class RemovedBatch {
        private final IndexBatch batch;
        private final boolean wasHead;
        private final boolean wasClaimed;

        private RemovedBatch(IndexBatch batch, boolean wasHead, boolean wasClaimed) {
            this.batch = batch;
            this.wasHead = wasHead;
            this.wasClaimed = wasClaimed;
        }
    }
}
