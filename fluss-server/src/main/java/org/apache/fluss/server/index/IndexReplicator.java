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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.server.index.IndexBufferBudget.BufferFullException;
import org.apache.fluss.server.index.IndexSourceReader.ReadResult;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableList;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * One reader selects and decodes reads for a leader term. Sender callbacks enqueue ACKs in {@code
 * completedWindows} and wake the reader without taking {@code lifecycleLock}. Only {@link
 * #poll(boolean)} applies ACKs and advances {@code ackedOffset}.
 */
@Internal
@ThreadSafe
public final class IndexReplicator implements AutoCloseable {
    /** Receives exclusive synchronous and all-index progress boundaries. */
    @FunctionalInterface
    public interface IndexProgressListener {
        /** Publishes progress for the current leader run. */
        void onProgress(long sync, long all);
    }

    private static final Logger LOG = LoggerFactory.getLogger(IndexReplicator.class);
    private static final long NO_SOURCE_FAILURE_OFFSET = -1L;
    private static final long PAYLOAD_RETENTION_TARGET_NS = TimeUnit.SECONDS.toNanos(10);
    static final long REQUEST_TIMEOUT_MS = 30000L;
    private final IndexSourceReader sourceReader;
    private final IndexSendBuffer sendBuffer;
    private final LogRecordReadContext readContext;
    private final int sourceReadTargetBytes;
    private final long maxTransportRequestBytes;
    private final IndexProgressListener progressListener;
    private final IndexReplicationCoordinator coordinator;
    private final Runnable wakeup;
    private final Runnable onRetry;
    private final Runnable onClose;
    private final Consumer<IndexReplicationMetricGroup.Source> onIndexRemoved;
    private final Object lifecycleLock = new Object();
    private final ConcurrentLinkedQueue<CompletedWindow> completedWindows =
            new ConcurrentLinkedQueue<>();
    private volatile ImmutableList<IndexReplicationState> indexes;
    final IndexReplicationRetryState sourceRetry;
    private long sourceFailureOffset = NO_SOURCE_FAILURE_OFFSET;

    private boolean asyncTurnOwed;
    // A waiting replicator may be granted a slot before its next poll.
    private boolean readRequested;
    private volatile boolean closed;

    @Nullable private PendingRead pendingRead;

    IndexReplicator(
            IndexSourceReader reader,
            List<IndexReplicationEncoder> encoders,
            Map<String, IndexReplicationMetricGroup.Source> metrics,
            IndexSendBuffer sendBuffer,
            LogRecordReadContext readContext,
            long startOffset,
            int readTargetBytes,
            IndexProgressListener listener,
            IndexReplicationCoordinator coordinator,
            Runnable wakeup,
            ExponentialBackoff backoff,
            Clock clock,
            Runnable onRetry,
            long maxTransportRequestBytes,
            Consumer<IndexReplicationMetricGroup.Source> onIndexRemoved,
            Runnable onClose) {
        sourceReader = reader;
        this.sendBuffer = sendBuffer;
        this.readContext = readContext;
        sourceReadTargetBytes = readTargetBytes;
        progressListener = listener;
        this.coordinator = coordinator;
        this.wakeup = wakeup;
        this.onRetry = onRetry;
        this.onClose = onClose;
        this.onIndexRemoved = onIndexRemoved;
        this.maxTransportRequestBytes = maxTransportRequestBytes;
        sourceRetry = new IndexReplicationRetryState(backoff, clock);
        ImmutableList.Builder<IndexReplicationState> states = ImmutableList.builder();
        for (IndexReplicationEncoder encoder : encoders) {
            states.add(
                    new IndexReplicationState(
                            encoder,
                            startOffset,
                            new IndexReplicationRetryState(backoff, clock),
                            metrics.get(encoder.indexTable.getIndexName())));
        }
        indexes = states.build();
    }

    /** Wakes the reader for newly committed WAL. */
    public void onHighWatermarkAdvanced() {
        if (!closed) {
            for (IndexReplicationState state : indexes) {
                state.metrics.onHighWatermarkAdvanced();
            }
            wakeup();
        }
    }

    /** Reports indexes with sustained lag. */
    public void logIfStalled() {
        if (closed) {
            return;
        }
        for (IndexReplicationState state : indexes) {
            long elapsed = state.metrics.noProgressMs();
            if (elapsed >= 60000L) {
                LOG.warn(
                        "Index replication stalled for {} index {}: HW={}, acknowledged={}, no-progress time={} ms",
                        sourceBucket(),
                        state.encoder.indexTable.getIndexName(),
                        state.metrics.highWatermark(),
                        state.metrics.acknowledgedOffset(),
                        elapsed);
            }
        }
    }

    /**
     * Setting {@code closed} under {@code lifecycleLock} excludes concurrent polling, so late ACKs
     * cannot advance progress. Unregistration runs outside the lock.
     */
    @Override
    public void close() {
        boolean unregister = false;
        try {
            synchronized (lifecycleLock) {
                if (closed) {
                    return;
                }
                closed = true;
                unregister = true;
                closeResources();
            }
        } finally {
            // Unregister outside the lifecycle lock, even if resource cleanup failed.
            if (unregister) {
                onClose.run();
            }
        }
    }

    /** Removes dropped indexes without interrupting replication of the remaining indexes. */
    public RetirementResult retireIndexes(Set<String> droppedIndexNames) {
        List<IndexReplicationState> removed = new ArrayList<>();
        RetirementResult result;
        try {
            synchronized (lifecycleLock) {
                if (closed) {
                    return new RetirementResult(true, -1L, -1L);
                }
                List<IndexReplicationState> kept = new ArrayList<>();
                for (IndexReplicationState state : indexes) {
                    if (droppedIndexNames.contains(state.encoder.indexTable.getIndexName())) {
                        state.retired = true;
                        removed.add(state);
                    } else {
                        kept.add(state);
                    }
                }
                if (!removed.isEmpty()) {
                    indexes = ImmutableList.copyOf(kept);
                    if (sourceFailureOffset != NO_SOURCE_FAILURE_OFFSET
                            && (indexes.isEmpty()
                                    || getAllIndexAckedOffset() > sourceFailureOffset)) {
                        sourceFailureOffset = NO_SOURCE_FAILURE_OFFSET;
                        sourceRetry.reset();
                    }
                    retireWindows(removed);
                    prunePendingRead();
                }
                result =
                        new RetirementResult(
                                indexes.isEmpty(),
                                getSyncIndexAckedOffset(),
                                getAllIndexAckedOffset());
            }
        } finally {
            for (IndexReplicationState state : removed) {
                onIndexRemoved.accept(state.metrics);
            }
        }
        if (!removed.isEmpty() && !result.isEmpty()) {
            wakeup();
        }
        return result;
    }

    private void prunePendingRead() {
        PendingRead pending = pendingRead;
        if (pending == null) {
            return;
        }
        if (pending.blocked != null) {
            pending.blocked.keySet().removeIf(state -> state.retired);
        }
        ReadPlan plan = pending.plan;
        List<IndexReplicationState> active =
                plan.indexes.stream().filter(state -> !state.retired).collect(Collectors.toList());
        if (active.isEmpty()) {
            coordinator.removeReplicatorWaits(this);
            releaseReadSlot();
        } else if (pending.blocked != null && pending.blocked.isEmpty()) {
            pending.blocked = null;
            coordinator.finishCapacityTurn(this, false);
            releaseReadSlot();
        } else if (active.size() != plan.indexes.size()) {
            pending.plan = new ReadPlan(plan.startOffset, plan.endOffset, active, plan.isRetry);
        }
    }

    private void closeResources() {
        completedWindows.clear();
        coordinator.removeReplicatorWaits(this);
        releaseReadSlot();
        retireWindows(indexes);
        try {
            sourceReader.close();
        } finally {
            readContext.close();
        }
    }

    private void retireWindows(List<IndexReplicationState> states) {
        List<IndexReplicationWindow> retiring = new ArrayList<>();
        for (IndexReplicationState state : states) {
            IndexReplicationWindow window = state.inFlightWindow;
            if (window != null) {
                state.inFlightWindow = null;
                if (window.tryRetire()) {
                    retiring.add(window);
                }
            }
        }
        if (!retiring.isEmpty()) {
            sendBuffer.removeWindowBatches(retiring);
        }
    }

    @VisibleForTesting
    IndexReplicationRetryState indexRetry(int position) {
        return indexes.get(position).retry;
    }

    TableBucket sourceBucket() {
        return sourceReader.tableBucket();
    }

    void wakeup() {
        wakeup.run();
    }

    long getSyncIndexAckedOffset() {
        return minimumOffset(true);
    }

    long getAllIndexAckedOffset() {
        return minimumOffset(false);
    }

    boolean isClosed() {
        return closed;
    }

    // Only a successful read can enter the capacity queue. It stays pinned until all waits end.
    boolean canResumeBuild() {
        return !closed && sourceRetry.remainingDelayNanos() == 0;
    }

    /**
     * Only RETRY_STARTED consumes retryTurnOwed. RETRY_RESUMED continues the same read.
     * HEALTHY_WITH_DEFERRED_RETRY adds the replicator to deferredRetryReplicators.
     */
    enum PollResult {
        IDLE,
        RETRY_DEFERRED,
        HEALTHY,
        HEALTHY_WITH_DEFERRED_RETRY,
        RETRY_STARTED,
        RETRY_RESUMED
    }

    PollResult poll(boolean preferRetry) {
        synchronized (lifecycleLock) {
            if (closed) {
                return PollResult.IDLE;
            }
            drainCompletedWindows();
            boolean released = releaseStalledWindows();
            PendingRead pending = pendingRead;
            if (pending != null && pending.future.isCompletedExceptionally()) {
                consumePendingRead(pending);
                return PollResult.IDLE;
            }
            if (released || sourceRetry.remainingDelayNanos() > 0) {
                return PollResult.IDLE;
            }
            if (pending != null) {
                if (!consumePendingRead(pending)) {
                    return PollResult.IDLE;
                }
                return pending.plan.isRetry ? PollResult.RETRY_RESUMED : PollResult.HEALTHY;
            }
            if (sendBuffer.budget().requestCapacityWakeupIfInsufficient(1)) {
                return PollResult.IDLE;
            }
            long highWatermark = sourceReader.highWatermark();
            ReadPlan plan = planRead(highWatermark, preferRetry);
            if (plan == null && preferRetry) {
                plan = planRead(highWatermark, false);
            }
            boolean retryDeferred =
                    !preferRetry
                            && (plan == null || plan.indexes.size() < indexes.size())
                            && hasAnyFailure()
                            && hasEligibleRetry(highWatermark);
            if (plan == null) {
                if (readRequested && !retryDeferred) {
                    releaseReadSlot();
                }
                return retryDeferred ? PollResult.RETRY_DEFERRED : PollResult.IDLE;
            }
            readRequested = true;
            if (!coordinator.tryAcquireReadSlot(this)) {
                return retryDeferred ? PollResult.RETRY_DEFERRED : PollResult.IDLE;
            }
            startRead(plan);
            if (plan.isRetry) {
                return PollResult.RETRY_STARTED;
            }
            return retryDeferred ? PollResult.HEALTHY_WITH_DEFERRED_RETRY : PollResult.HEALTHY;
        }
    }

    private boolean isAlignedSyncRead(ReadPlan plan) {
        if (plan.isRetry || !plan.isSync()) {
            return false;
        }
        int syncCount = 0;
        for (IndexReplicationState index : indexes) {
            if (index.encoder.isSync()) {
                syncCount++;
            }
        }
        return syncCount == plan.indexes.size();
    }

    @Nullable
    private ReadPlan planRead(long highWatermark, boolean isRetry) {
        // The slowest SYNC indexes bound SYNC starts. ASYNC reads stop at the least SYNC coverage.
        // Healthy windows extend coverage, but only ACKs count toward recovery, so all-index
        // progress cannot pass the slowest SYNC acknowledgement.
        long syncStartLimit = syncStartLimit();
        long asyncEndLimit = asyncEndLimit(highWatermark);

        long syncStart = Long.MAX_VALUE;
        long asyncStart = Long.MAX_VALUE;
        for (IndexReplicationState index : indexes) {
            if (!isEligibleForRead(index, highWatermark, isRetry)
                    || !isWithinReadLimits(index, syncStartLimit, asyncEndLimit)) {
                continue;
            }
            if (index.encoder.isSync()) {
                syncStart = Math.min(syncStart, index.ackedOffset);
            } else {
                asyncStart = Math.min(asyncStart, index.ackedOffset);
            }
        }
        boolean readSync =
                syncStart != Long.MAX_VALUE && (!asyncTurnOwed || asyncStart == Long.MAX_VALUE);
        long start = readSync ? syncStart : asyncStart;
        if (start == Long.MAX_VALUE) {
            return null;
        }
        // A readable SYNC index at start bounds ASYNC reads to end at or before start.
        long end = readSync ? highWatermark : asyncEndLimit;
        List<IndexReplicationState> selectedIndexes = new ArrayList<>();
        for (IndexReplicationState index : indexes) {
            if (index.encoder.isSync() == readSync
                    && index.ackedOffset == start
                    && isEligibleForRead(index, highWatermark, isRetry)) {
                end = Math.min(end, index.retryWindowEndOffset);
                selectedIndexes.add(index);
            }
        }
        return end > start ? new ReadPlan(start, end, selectedIndexes, isRetry) : null;
    }

    private boolean hasEligibleRetry(long highWatermark) {
        long syncLimit = syncStartLimit();
        long asyncLimit = asyncEndLimit(highWatermark);
        for (int i = 0; i < indexes.size(); i++) {
            IndexReplicationState index = indexes.get(i);
            if (isEligibleForRead(index, highWatermark, true)
                    && isWithinReadLimits(index, syncLimit, asyncLimit)) {
                return true;
            }
        }
        return false;
    }

    private boolean isWithinReadLimits(
            IndexReplicationState index, long syncStartLimit, long asyncEndLimit) {
        return index.encoder.isSync()
                ? index.ackedOffset <= syncStartLimit
                : index.ackedOffset < asyncEndLimit;
    }

    private long syncStartLimit() {
        long minimum = getSyncIndexAckedOffset();
        long covered = Long.MAX_VALUE;
        for (int i = 0; i < indexes.size(); i++) {
            IndexReplicationState index = indexes.get(i);
            if (index.encoder.isSync() && index.ackedOffset == minimum) {
                long windowEnd = index.healthyWindowEnd();
                if (windowEnd < 0) {
                    return minimum;
                }
                covered = Math.min(covered, windowEnd);
            }
        }
        return covered;
    }

    private long asyncEndLimit(long highWatermark) {
        long limit = highWatermark;
        for (int i = 0; i < indexes.size(); i++) {
            IndexReplicationState index = indexes.get(i);
            if (index.encoder.isSync()) {
                long windowEnd = index.healthyWindowEnd();
                limit = Math.min(limit, windowEnd >= 0 ? windowEnd : index.ackedOffset);
            }
        }
        return limit;
    }

    private boolean isEligibleForRead(
            IndexReplicationState index, long highWatermark, boolean isRetry) {
        return index.canRead(highWatermark)
                && (sourceRetry.hasFailure() || index.retry.hasFailure()) == isRetry;
    }

    boolean hasAnyFailure() {
        if (sourceRetry.hasFailure()) {
            return true;
        }
        for (IndexReplicationState index : indexes) {
            if (index.retry.hasFailure()) {
                return true;
            }
        }
        return false;
    }

    /** Selects optional ASYNC work only after the original SYNC windows have been published. */
    private List<IndexReplicationState> selectAlignedAsyncIndexes(
            ReadPlan syncPlan, ReadResult result) {
        if (coordinator.isCapacityContended() || !isAlignedSyncRead(syncPlan)) {
            return Collections.emptyList();
        }
        List<IndexReplicationState> selected = new ArrayList<>();
        for (IndexReplicationState index : indexes) {
            if (!index.encoder.isSync()
                    && !index.retry.hasFailure()
                    && index.ackedOffset == syncPlan.startOffset
                    && index.canRead(result.nextOffset())
                    && index.canReuse(result)) {
                selected.add(index);
            }
        }
        return selected;
    }

    private void startRead(ReadPlan plan) {
        int readTargetBytes = sourceReadTargetBytes;
        for (IndexReplicationState state : plan.indexes) {
            readTargetBytes = Math.min(readTargetBytes, state.adaptiveReadTargetBytes);
        }
        CompletableFuture<ReadResult> future =
                sourceReader.read(plan.startOffset, plan.endOffset, readTargetBytes);
        pendingRead = new PendingRead(plan, future, readTargetBytes);
        if (!future.isDone()) {
            future.whenComplete((ignored, failure) -> wakeup());
        }
        consumePendingRead(pendingRead);
    }

    private boolean consumePendingRead(PendingRead pending) {
        if (!pending.future.isDone()) {
            return false;
        }
        try {
            ReadResult result = pending.future.join();
            if (!coordinator.tryAcquireBuild(this)) {
                return false;
            }
            List<IndexReplicationState> selected = pending.plan.indexes;
            if (pending.blocked != null) {
                Map.Entry<IndexReplicationState, Long> head =
                        pending.blocked.entrySet().iterator().next();
                if (sendBuffer.budget().requestCapacityWakeupIfInsufficient(head.getValue())) {
                    return false;
                }
                selected = Collections.singletonList(head.getKey());
            }
            buildIndexWindows(selected, result, pending);
            if (coversRead(pending.plan, result.nextOffset())) {
                List<IndexReplicationState> alignedAsyncIndexes =
                        selectAlignedAsyncIndexes(pending.plan, result);
                if (!alignedAsyncIndexes.isEmpty()) {
                    buildIndexWindows(alignedAsyncIndexes, result, null);
                }
            }
            if (pending.plan.startOffset <= sourceFailureOffset
                    && result.nextOffset() > sourceFailureOffset) {
                sourceFailureOffset = NO_SOURCE_FAILURE_OFFSET;
                sourceRetry.reset();
            }
            if (pending.blocked == null || pending.blocked.isEmpty()) {
                releaseReadSlot();
            }
            return true;
        } catch (RuntimeException failure) {
            failSource(pending.plan, failure);
            ExceptionUtils.rethrowIfFatalErrorOrOOM(ExceptionUtils.stripFutureException(failure));
            return false;
        }
    }

    private boolean coversRead(ReadPlan plan, long endOffset) {
        for (IndexReplicationState index : plan.indexes) {
            if (index.ackedOffset < endOffset && index.healthyWindowEnd() < endOffset) {
                return false;
            }
        }
        return true;
    }

    private boolean releaseStalledWindows() {
        boolean released = false;
        for (IndexReplicationState state : indexes) {
            IndexReplicationWindow window = state.inFlightWindow;
            if (window != null
                    && window.hasWindowFailure()
                    && state.retry.shouldYieldPayload(PAYLOAD_RETENTION_TARGET_NS)
                    && window.tryRetire()) {
                LOG.warn(
                        "Yielding stalled index {} window for {} at [{}, {}) after sustained failures",
                        state.encoder.indexTable.getIndexName(),
                        sourceBucket(),
                        state.ackedOffset,
                        window.windowEndOffset);
                state.retryWindowEndOffset = window.windowEndOffset;
                state.inFlightWindow = null;
                state.retry.deferRetryAfterYield();
                sendBuffer.removeWindowBatches(Collections.singletonList(window));
                released = true;
            }
        }
        return released;
    }

    private long minimumOffset(boolean syncOnly) {
        long minimum = Long.MAX_VALUE;
        ImmutableList<IndexReplicationState> snapshot = indexes;
        for (int i = 0; i < snapshot.size(); i++) {
            IndexReplicationState state = snapshot.get(i);
            if (!syncOnly || state.encoder.isSync()) {
                minimum = Math.min(minimum, state.ackedOffset);
            }
        }
        return minimum == Long.MAX_VALUE ? -1L : minimum;
    }

    private void failSource(ReadPlan plan, RuntimeException failure) {
        if (!plan.isSync()) {
            asyncTurnOwed = false;
        }
        sourceFailureOffset = Math.max(plan.startOffset, sourceFailureOffset);
        sourceRetry.onFailure();
        coordinator.removeReplicatorWaits(this);
        onRetry.run();
        releaseReadSlot();
        LOG.warn(
                "Failed to read or decode {} at offset {}",
                sourceBucket(),
                plan.startOffset,
                failure);
    }

    private void releaseReadSlot() {
        pendingRead = null;
        readRequested = false;
        coordinator.releaseReadSlot(this);
    }

    /**
     * A null primaryRead denotes opportunistic ASYNC reuse. These windows neither wait for capacity
     * nor retain the input for a retry.
     */
    private void buildIndexWindows(
            List<IndexReplicationState> selected,
            ReadResult input,
            @Nullable PendingRead primaryRead) {
        Map<IndexReplicationState, IndexWindowBuilder> builders = new LinkedHashMap<>();
        for (IndexReplicationState state : selected) {
            IndexReplicationWindow window =
                    new IndexReplicationWindow(
                            sourceBucket(),
                            input.nextOffset(),
                            state.retry,
                            state.metrics.group(),
                            (owner, bytes) -> onWindowComplete(state, owner, bytes));
            builders.put(
                    state,
                    new IndexWindowBuilder(
                            state.encoder,
                            window,
                            sendBuffer.budget(),
                            IndexBufferBudget.PAGE_SIZE,
                            maxTransportRequestBytes));
        }
        IndexWindowBuilder.build(
                sourceBucket(), readContext, input, builders.values(), REQUEST_TIMEOUT_MS);
        try {
            for (Map.Entry<IndexReplicationState, IndexWindowBuilder> entry : builders.entrySet()) {
                IndexReplicationState state = entry.getKey();
                IndexWindowBuilder result = entry.getValue();
                if (result.failure instanceof BufferFullException) {
                    if (primaryRead != null) {
                        long required = ((BufferFullException) result.failure).requiredFreeBytes;
                        if (primaryRead.blocked == null) {
                            primaryRead.blocked = new LinkedHashMap<>();
                        }
                        primaryRead.blocked.merge(state, required, Math::max);
                        coordinator.onCapacityBlocked(this);
                        sendBuffer.budget().requestCapacityWakeupIfInsufficient(required);
                    }
                    continue;
                }
                if (primaryRead != null
                        && primaryRead.blocked != null
                        && primaryRead.blocked.remove(state) != null) {
                    coordinator.finishCapacityTurn(this, !primaryRead.blocked.isEmpty());
                }
                if (result.failure != null) {
                    onBuildFailure(state, input, result.failure);
                    continue;
                }
                if (primaryRead != null
                        && (input.isByteLimited() || input.hasMoreInRange())
                        && state.adaptiveReadTargetBytes == primaryRead.readTargetBytes
                        && result.largestFrameBytes <= maxTransportRequestBytes / 2
                        && result.reservation.retainedBytes()
                                <= sendBuffer.budget().capacityBytes() / 2) {
                    state.adaptiveReadTargetBytes =
                            (int) Math.min(sourceReadTargetBytes, 2L * primaryRead.readTargetBytes);
                }
                publish(state, result);
            }
        } finally {
            builders.values().forEach(IndexWindowBuilder::close);
        }
    }

    private static int smallerReadBytes(List<LogRecordBatch> batches) {
        int bytes = 0;
        for (int position = 0; position < batches.size() / 2; position++) {
            bytes += batches.get(position).sizeInBytes();
        }
        return bytes;
    }

    private void publish(IndexReplicationState state, IndexWindowBuilder result) {
        if (!result.batches.isEmpty()) {
            sendBuffer.publishWindow(result.batches, result.reservation);
            state.inFlightWindow = result.window;
        } else {
            // Empty windows already complete on the reader.
            applyWindowCompletion(state, result.window, 0L);
        }
    }

    private void onBuildFailure(IndexReplicationState state, ReadResult input, Throwable failure) {
        if (failure instanceof RecordTooLargeException) {
            int smaller = smallerReadBytes(input.batches());
            if (smaller > 0) {
                state.adaptiveReadTargetBytes = smaller;
                return;
            }
            LOG.error(
                    "Single WAL batch for {} index {} at {} exceeds hard limit",
                    sourceBucket(),
                    state.encoder.indexTable.getIndexName(),
                    state.ackedOffset,
                    failure);
        } else {
            LOG.warn(
                    "Failed to encode {} index {} at {}",
                    sourceBucket(),
                    state.encoder.indexTable.getIndexName(),
                    state.ackedOffset,
                    failure);
        }
        state.onBuildFailure(input.nextOffset());
        onRetry.run();
    }

    private void onWindowComplete(
            IndexReplicationState state, IndexReplicationWindow window, long bytes) {
        if (closed) {
            return;
        }
        completedWindows.add(new CompletedWindow(state, window, bytes));
        wakeup();
    }

    private void drainCompletedWindows() {
        CompletedWindow completed;
        while ((completed = completedWindows.poll()) != null) {
            IndexReplicationState state = completed.state;
            if (!state.retired && state.inFlightWindow == completed.window) {
                applyWindowCompletion(state, completed.window, completed.bytes);
            }
        }
    }

    private void applyWindowCompletion(
            IndexReplicationState state, IndexReplicationWindow window, long bytes) {
        state.markWindowAcked(window.windowEndOffset);
        asyncTurnOwed = state.encoder.isSync();
        state.metrics.onProgress(state.ackedOffset, bytes);
        progressListener.onProgress(getSyncIndexAckedOffset(), getAllIndexAckedOffset());
    }

    private static final class CompletedWindow {
        final IndexReplicationState state;
        final IndexReplicationWindow window;
        final long bytes;

        CompletedWindow(IndexReplicationState state, IndexReplicationWindow window, long bytes) {
            this.state = state;
            this.window = window;
            this.bytes = bytes;
        }
    }

    /** Acknowledgement boundaries of the indexes left after retirement. */
    public static final class RetirementResult {
        private final boolean empty;
        private final long syncAckedOffset;
        private final long allAckedOffset;

        private RetirementResult(boolean empty, long syncAckedOffset, long allAckedOffset) {
            this.empty = empty;
            this.syncAckedOffset = syncAckedOffset;
            this.allAckedOffset = allAckedOffset;
        }

        /** Returns whether no active indexes remain. */
        public boolean isEmpty() {
            return empty;
        }

        /** Returns the minimum SYNC offset, or -1 if none remain. */
        public long syncAckedOffset() {
            return syncAckedOffset;
        }

        /** Returns the minimum active offset, or -1 if none remain. */
        public long allAckedOffset() {
            return allAckedOffset;
        }
    }

    private final class IndexReplicationState {
        boolean retired;
        final IndexReplicationEncoder encoder;
        final IndexReplicationRetryState retry;
        volatile long ackedOffset;
        long retryWindowEndOffset = Long.MAX_VALUE;
        int adaptiveReadTargetBytes = sourceReadTargetBytes;
        @Nullable IndexReplicationWindow inFlightWindow;
        final IndexReplicationMetricGroup.Source metrics;

        private IndexReplicationState(
                IndexReplicationEncoder encoder,
                long startOffset,
                IndexReplicationRetryState retry,
                IndexReplicationMetricGroup.Source metrics) {
            this.encoder = encoder;
            ackedOffset = startOffset;
            this.retry = retry;
            this.metrics = metrics;
        }

        void markWindowAcked(long endOffset) {
            ackedOffset = endOffset;
            inFlightWindow = null;
            if (ackedOffset >= retryWindowEndOffset) {
                retryWindowEndOffset = Long.MAX_VALUE;
            }
            retry.reset();
        }

        void onBuildFailure(long endOffset) {
            retryWindowEndOffset = endOffset;
            retry.onFailure();
        }

        boolean canReuse(ReadResult input) {
            return input.nextOffset() <= retryWindowEndOffset
                    && (input.bytes() <= adaptiveReadTargetBytes
                            || (input.batches().size() == 1
                                    && adaptiveReadTargetBytes == sourceReadTargetBytes));
        }

        boolean canRead(long highWatermark) {
            return inFlightWindow == null
                    && retry.remainingDelayNanos() == 0
                    && ackedOffset < highWatermark
                    && ackedOffset < retryWindowEndOffset;
        }

        long healthyWindowEnd() {
            IndexReplicationWindow window = inFlightWindow;
            return window != null && !window.hasWindowFailure() ? window.windowEndOffset : -1L;
        }
    }

    private static final class ReadPlan {
        final long startOffset;
        final long endOffset;
        final List<IndexReplicationState> indexes;
        final boolean isRetry;

        ReadPlan(
                long startOffset,
                long endOffset,
                List<IndexReplicationState> indexes,
                boolean isRetry) {
            this.isRetry = isRetry;
            checkArgument(!indexes.isEmpty(), "read plan must contain an index");
            this.startOffset = startOffset;
            this.endOffset = endOffset;
            this.indexes = ImmutableList.copyOf(indexes);
        }

        boolean isSync() {
            // A read plan groups indexes of the same visibility.
            return indexes.get(0).encoder.isSync();
        }
    }

    private static final class PendingRead {
        private ReadPlan plan;
        private final CompletableFuture<ReadResult> future;
        private final int readTargetBytes;
        // Retain the original WAL input and retry blocked indexes in plan order.
        @Nullable private LinkedHashMap<IndexReplicationState, Long> blocked;

        private PendingRead(
                ReadPlan plan, CompletableFuture<ReadResult> future, int readTargetBytes) {
            this.plan = plan;
            this.future = future;
            this.readTargetBytes = readTargetBytes;
        }
    }
}
