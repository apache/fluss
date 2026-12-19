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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * A bucket's planned round, as the tiering reader reads it. The reader first fetches the leader's
 * answer for the round's snapshot, then subscribes the bucket. The answer's log end is the round's
 * end. The round completes only when the scanner has consumed it up to its end and every record
 * came once, in increasing order. Otherwise, or on a mismatch, the answer is fetched again and the
 * round is read again.
 */
final class PlannedRound {

    // the most heap a mask takes per 64K offsets of its round: an 8 KB container plus its key
    private static final long MASK_BYTES_PER_CHUNK = 8 * 1024 + 128;
    // the wait before retrying a fetch that failed for now; it grows with each failure in a row
    private static final ExponentialBackoff FETCH_AGAIN_BACKOFF =
            new ExponentialBackoff(200, 2, 5_000, 0.2);
    private static final long NOT_FETCHED_AGAIN = Long.MIN_VALUE;

    // the planned split until the answer is taken, then the split ending at the answer's end
    private TieringLogSplit split;
    private int attempt = 1;
    // the answer's fetch in this attempt, or null if not started or once its answer is taken
    @Nullable private CompletableFuture<GetDeletionVectorsResponse> fetched;
    // how many fetches in a row failed for now, and when the failed one may start again
    private int failedFetches;
    private long fetchAgainAtMs = NOT_FETCHED_AGAIN;
    private boolean taken;
    private boolean subscribed;
    @Nullable private RoundMask mask;
    // the round's deletes, until they are fed to this attempt's lake writer
    private Map<String, byte[]> deletes = Collections.emptyMap();
    private long deletesBytes;
    private boolean deletesFed;
    @Nullable private Exception feedFailure;
    // the offset of the last record read in this attempt, and whether a record came twice or out of
    // order
    private long lastRecordOffset;
    private boolean outOfOrder;
    // how far the scanner consumed the round's log in this attempt
    private long consumedUpTo;
    // the last time the round's fetch started, its answer was taken, or the scanner consumed more
    private long lastProgressMs;

    PlannedRound(TieringLogSplit split, long nowMs) {
        this.split = split;
        this.lastProgressMs = nowMs;
        this.lastRecordOffset = split.getStartingOffset() - 1;
        this.consumedUpTo = split.getStartingOffset();
    }

    /** Returns the round's split; it ends at the round's end once the answer is taken. */
    TieringLogSplit split() {
        return split;
    }

    boolean subscribed() {
        return subscribed;
    }

    void subscribed(boolean subscribed) {
        this.subscribed = subscribed;
    }

    /** Returns whether the round is waiting for the reader to start fetching its answer. */
    boolean waitsToFetch() {
        return fetched == null && !taken;
    }

    void startFetch(CompletableFuture<GetDeletionVectorsResponse> fetched, long nowMs) {
        this.fetched = fetched;
        this.lastProgressMs = nowMs;
    }

    /**
     * Returns the heap the round's answer takes. Once the answer is taken, it is the mask plus the
     * deletes not fed yet. While the answer is being fetched, it is the most the mask may take.
     * Before the fetch starts or after the round is released, it is 0.
     */
    long maskBytes() {
        if (taken) {
            return mask == null ? 0 : mask.bytes() + deletesBytes;
        }
        return fetched == null ? 0 : maxMaskBytes(split);
    }

    /**
     * Returns the most heap the mask of a round takes: at most one bit per offset of the round.
     * This reservation doesn't cover the round's deletes, or an answer that ends past the planned
     * end; both are counted once the answer is taken.
     */
    static long maxMaskBytes(TieringLogSplit split) {
        long offsets = split.getStoppingOffset() - split.getStartingOffset();
        return (offsets / (1 << 16) + 2) * MASK_BYTES_PER_CHUNK;
    }

    /**
     * Takes the round's answer once it has arrived, and ends the round at the answer's end. Returns
     * false while the fetch is waiting or running, or if it failed ({@link #failure()}).
     *
     * @throws DeletionVectorsMismatchException if the answer is for a different round
     */
    boolean tryTakeMask(long nowMs) throws DeletionVectorsMismatchException {
        if (taken) {
            return true;
        }
        if (fetched == null
                || !fetched.isDone()
                || fetched.isCompletedExceptionally()
                || fetched.isCancelled()) {
            return false;
        }
        RoundView view = RoundView.of(split, fetched.join());
        split = split.withStoppingOffset(view.end);
        mask = new RoundMask(split.getTableBucket(), view.mask);
        deletes = view.deletes;
        deletesBytes = view.deletesBytes();
        // the mask and the deletes hold what the round needs, so the answer itself is dropped
        fetched = null;
        taken = true;
        lastProgressMs = nowMs;
        return true;
    }

    /** Returns why the fetch of the round's answer failed, or null. */
    @Nullable
    Throwable failure() {
        if (fetched == null || !fetched.isCompletedExceptionally()) {
            return null;
        }
        try {
            fetched.join();
            return null;
        } catch (Exception e) {
            return ExceptionUtils.stripCompletionException(e);
        }
    }

    /** Returns the fetch of the round's answer, or null if not started. */
    @Nullable
    CompletableFuture<GetDeletionVectorsResponse> fetch() {
        return fetched;
    }

    /**
     * Returns whether the failed fetch may start again. An immediate retry could get the same
     * failure, for example from a leader whose metadata lags a new partition, so the first call
     * after a failure starts the backoff.
     */
    boolean mayFetchAgain(long nowMs) {
        if (fetchAgainAtMs == NOT_FETCHED_AGAIN) {
            fetchAgainAtMs = nowMs + FETCH_AGAIN_BACKOFF.backoff(failedFetches++);
        }
        return nowMs >= fetchAgainAtMs;
    }

    /**
     * Returns when the failed fetch may start again, or {@link Long#MAX_VALUE} if no fetch is
     * waiting.
     */
    long fetchAgainAtMs() {
        return fetchAgainAtMs == NOT_FETCHED_AGAIN ? Long.MAX_VALUE : fetchAgainAtMs;
    }

    /** Restarts the fetch of the round's answer after a failed fetch. */
    void fetchAgain(CompletableFuture<GetDeletionVectorsResponse> fetched) {
        this.fetched = fetched;
        this.fetchAgainAtMs = NOT_FETCHED_AGAIN;
    }

    /** Returns the mask the round is read through, or null until it is taken. */
    @Nullable
    RoundMask mask() {
        return mask;
    }

    /** Returns the number of the current attempt to read the round, starting at 1. */
    int attempt() {
        return attempt;
    }

    /** Records that a record of the round was read at {@code offset}. */
    void read(long offset, long nowMs) {
        if (offset <= lastRecordOffset) {
            outOfOrder = true;
        }
        lastRecordOffset = offset;
        lastProgressMs = nowMs;
    }

    /**
     * Records that the scanner consumed the round's log up to {@code offset}, whether or not there
     * were records.
     */
    void consumed(long offset, long nowMs) {
        if (offset > consumedUpTo) {
            consumedUpTo = offset;
            lastProgressMs = nowMs;
        }
    }

    long lastProgressMs() {
        return lastProgressMs;
    }

    /** Returns whether the round's records came once each, in increasing order. */
    boolean readInOrder() {
        return !outOfOrder;
    }

    /**
     * Starts the round's next attempt and returns its number. The answer is fetched again, so the
     * round may end at a different offset.
     */
    int attemptAgain(long nowMs) {
        if (fetched != null) {
            fetched.cancel(false);
        }
        fetched = null;
        failedFetches = 0;
        fetchAgainAtMs = NOT_FETCHED_AGAIN;
        taken = false;
        subscribed = false;
        mask = null;
        dropDeletes();
        deletesFed = false;
        feedFailure = null;
        lastRecordOffset = split.getStartingOffset() - 1;
        outOfOrder = false;
        consumedUpTo = split.getStartingOffset();
        lastProgressMs = nowMs;
        return ++attempt;
    }

    /** Returns whether this attempt's lake writer was fed the round's deletes. */
    boolean deletesFed() {
        return deletesFed;
    }

    /** Returns whether the round has deletes not yet fed to this attempt's lake writer. */
    boolean hasDeletesToFeed() {
        return !deletesFed && !deletes.isEmpty();
    }

    /**
     * Takes the round's deletes to feed this attempt's lake writer. Only the first call gets them:
     * the round then drops them, because the writer holds them from then on.
     */
    Map<String, byte[]> takeDeletes() {
        Map<String, byte[]> takenDeletes = deletes;
        dropDeletes();
        deletesFed = true;
        return takenDeletes;
    }

    /** Returns why feeding the deletes to this attempt's lake writer failed, or null. */
    @Nullable
    Exception feedFailure() {
        return feedFailure;
    }

    void feedFailed(Exception failure) {
        this.feedFailure = failure;
    }

    /** Drops the round's answer once the round has ended, and cancels its fetch. */
    void release() {
        mask = null;
        taken = true;
        dropDeletes();
        if (fetched != null) {
            fetched.cancel(false);
            fetched = null;
        }
    }

    private void dropDeletes() {
        deletes = Collections.emptyMap();
        deletesBytes = 0;
    }
}
