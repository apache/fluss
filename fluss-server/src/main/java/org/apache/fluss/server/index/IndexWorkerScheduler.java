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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.index.IndexReplicator.PollResult;
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Owns table and bucket rotation for one reader. Only the reader drains events and polls
 * replicators.
 */
final class IndexWorkerScheduler {
    private static final Logger LOG = LoggerFactory.getLogger(IndexWorkerScheduler.class);
    private final ConcurrentLinkedQueue<PendingOp> pendingOps = new ConcurrentLinkedQueue<>();
    private final Set<IndexReplicator> pendingReady = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean rescanAllOnCapacity = new AtomicBoolean();
    private final Runnable unparkWorker;
    private final IndexReplicationCoordinator coordinator;
    private final Clock clock;
    private final long timerSweepIntervalNanos;

    private final LinkedHashMap<Long, LinkedHashMap<TableBucket, IndexReplicator>> replicators =
            new LinkedHashMap<>();
    private final LinkedHashMap<Long, LinkedHashMap<TableBucket, IndexReplicator>>
            readyReplicators = new LinkedHashMap<>();
    private final Set<IndexReplicator> timedReplicators =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private long lastTimerSweepNanos;

    private final Set<Long> remainingTables = new HashSet<>();
    private final Set<IndexReplicator> deferredRetryReplicators = new LinkedHashSet<>();
    private boolean roundOpen;
    private boolean roundHadHealthyWork;
    private boolean retryTurnOwed;

    IndexWorkerScheduler(
            IndexReplicationCoordinator coordinator,
            Clock clock,
            long timerSweepIntervalNanos,
            Runnable unparkWorker) {
        this.coordinator = coordinator;
        this.clock = clock;
        this.timerSweepIntervalNanos = timerSweepIntervalNanos;
        this.lastTimerSweepNanos = clock.nanoseconds();
        this.unparkWorker = unparkWorker;
    }

    void register(IndexReplicator replicator) {
        pendingOps.add(new PendingOp(replicator, true));
        unparkWorker.run();
    }

    void unregister(IndexReplicator replicator) {
        pendingOps.add(new PendingOp(replicator, false));
        unparkWorker.run();
    }

    void markReady(IndexReplicator replicator) {
        if (pendingReady.add(replicator)) {
            unparkWorker.run();
        }
    }

    void onCapacityAvailable() {
        if (!rescanAllOnCapacity.getAndSet(true)) {
            unparkWorker.run();
        }
    }

    boolean hasPendingEvents() {
        return !pendingOps.isEmpty() || !pendingReady.isEmpty() || rescanAllOnCapacity.get();
    }

    boolean poll() {
        drainPendingEvents();
        maybeCompleteTableRound();
        maybeStartTableRound();
        IndexReplicator preferred = coordinator.selectNextCapacityWaiter();
        if (preferred != null && !isRegistered(preferred)) {
            preferred = null;
        }
        boolean preferRetry = retryTurnOwed;
        if (pollOnce(preferred, preferRetry)) {
            return true;
        }
        return !preferRetry && !deferredRetryReplicators.isEmpty() && pollOnce(preferred, true);
    }

    private void drainPendingEvents() {
        PendingOp op;
        while ((op = pendingOps.poll()) != null) {
            IndexReplicator replicator = op.replicator;
            TableBucket bucket = replicator.sourceBucket();
            long tableId = bucket.getTableId();
            if (op.register) {
                Map<TableBucket, IndexReplicator> table =
                        replicators.computeIfAbsent(tableId, ignored -> new LinkedHashMap<>());
                checkState(
                        table.putIfAbsent(bucket, replicator) == null,
                        "Replicator already registered: %s",
                        bucket);
                enqueueReady(replicator);
            } else {
                Map<TableBucket, IndexReplicator> table = replicators.get(tableId);
                if (table != null && table.remove(bucket, replicator)) {
                    if (table.isEmpty()) {
                        replicators.remove(tableId);
                    }
                    removeReady(replicator);
                    timedReplicators.remove(replicator);
                    deferredRetryReplicators.remove(replicator);
                }
            }
        }
        if (rescanAllOnCapacity.getAndSet(false)) {
            for (Map<TableBucket, IndexReplicator> table : replicators.values()) {
                for (IndexReplicator replicator : table.values()) {
                    if (!replicator.isClosed()) {
                        enqueueReady(replicator);
                    }
                }
            }
        }
        if (!timedReplicators.isEmpty()) {
            long now = clock.nanoseconds();
            if (now - lastTimerSweepNanos >= timerSweepIntervalNanos) {
                for (IndexReplicator replicator : timedReplicators) {
                    if (isRegistered(replicator)) {
                        enqueueReady(replicator);
                    }
                }
                timedReplicators.clear();
                lastTimerSweepNanos = now;
            }
        }
        if (!pendingReady.isEmpty()) {
            for (Iterator<IndexReplicator> it = pendingReady.iterator(); it.hasNext(); ) {
                IndexReplicator replicator = it.next();
                // Remove before polling so a concurrent wakeup can queue the next turn.
                it.remove();
                if (isRegistered(replicator)) {
                    enqueueReady(replicator);
                }
            }
        }
    }

    private boolean isRegistered(IndexReplicator replicator) {
        TableBucket bucket = replicator.sourceBucket();
        Map<TableBucket, IndexReplicator> table = replicators.get(bucket.getTableId());
        return !replicator.isClosed() && table != null && table.get(bucket) == replicator;
    }

    private void enqueueReady(IndexReplicator replicator) {
        TableBucket bucket = replicator.sourceBucket();
        readyReplicators
                .computeIfAbsent(bucket.getTableId(), ignored -> new LinkedHashMap<>())
                .putIfAbsent(bucket, replicator);
    }

    private void removeReady(IndexReplicator replicator) {
        TableBucket bucket = replicator.sourceBucket();
        long id = bucket.getTableId();
        Map<TableBucket, IndexReplicator> table = readyReplicators.get(id);
        if (table != null && table.remove(bucket, replicator) && table.isEmpty()) {
            readyReplicators.remove(id);
            remainingTables.remove(id);
        }
    }

    private boolean pollOnce(@Nullable IndexReplicator preferred, boolean preferRetry) {
        IndexReplicator priority = preferred;
        if (priority == null && preferRetry && !deferredRetryReplicators.isEmpty()) {
            priority = deferredRetryReplicators.iterator().next();
            deferredRetryReplicators.remove(priority);
        }
        if (priority != null) {
            enqueueReady(priority);
            PollResult result = pollSafely(priority, preferRetry);
            if (result == PollResult.IDLE) {
                removeReady(priority);
                maybeCompleteTableRound();
            } else if (result == PollResult.RETRY_DEFERRED) {
                deferredRetryReplicators.add(priority);
            } else {
                recordProgress(priority, result);
                return true;
            }
        }

        IndexReplicator progressed = null;
        PollResult progressedResult = null;
        for (Iterator<Map.Entry<Long, LinkedHashMap<TableBucket, IndexReplicator>>> tableIt =
                        readyReplicators.entrySet().iterator();
                tableIt.hasNext(); ) {
            Map.Entry<Long, LinkedHashMap<TableBucket, IndexReplicator>> table = tableIt.next();
            for (Iterator<IndexReplicator> bucketIt = table.getValue().values().iterator();
                    bucketIt.hasNext(); ) {
                IndexReplicator replicator = bucketIt.next();
                if (replicator == priority) {
                    continue;
                }
                PollResult result = pollSafely(replicator, preferRetry);
                if (result == PollResult.IDLE) {
                    bucketIt.remove();
                } else if (result == PollResult.RETRY_DEFERRED) {
                    deferredRetryReplicators.add(replicator);
                } else {
                    progressed = replicator;
                    progressedResult = result;
                    break;
                }
            }
            if (progressed != null) {
                break;
            }
            if (table.getValue().isEmpty()) {
                tableIt.remove();
            }
            remainingTables.remove(table.getKey());
            maybeCompleteTableRound();
        }
        if (progressed == null) {
            return false;
        }
        recordProgress(progressed, progressedResult);
        return true;
    }

    private PollResult pollSafely(IndexReplicator replicator, boolean preferRetry) {
        if (replicator.isClosed()) {
            deferredRetryReplicators.remove(replicator);
            return PollResult.IDLE;
        }
        try {
            PollResult result = replicator.poll(preferRetry);
            if (result == PollResult.IDLE && replicator.hasAnyFailure()) {
                timedReplicators.add(replicator);
            }
            return result;
        } catch (RuntimeException failure) {
            LOG.error("Error polling index replicator for {}", replicator.sourceBucket(), failure);
            timedReplicators.add(replicator);
            return PollResult.IDLE;
        }
    }

    private void recordProgress(IndexReplicator replicator, PollResult result) {
        TableBucket bucket = replicator.sourceBucket();
        Long tableId = bucket.getTableId();
        moveToEnd(readyReplicators.get(tableId), bucket);
        moveToEnd(readyReplicators, tableId);
        moveToEnd(replicators.get(tableId), bucket);
        moveToEnd(replicators, tableId);
        if (result == PollResult.RETRY_STARTED) {
            deferredRetryReplicators.remove(replicator);
            retryTurnOwed = false;
        } else if (result == PollResult.HEALTHY
                || result == PollResult.HEALTHY_WITH_DEFERRED_RETRY) {
            if (result == PollResult.HEALTHY_WITH_DEFERRED_RETRY) {
                deferredRetryReplicators.add(replicator);
            }
            maybeStartTableRound();
            roundHadHealthyWork = true;
            remainingTables.remove(tableId);
            maybeCompleteTableRound();
        }
    }

    private static <K, V> void moveToEnd(LinkedHashMap<K, V> map, K key) {
        if (map.size() > 1) {
            map.put(key, map.remove(key));
        }
    }

    private void maybeStartTableRound() {
        if (!roundOpen && !readyReplicators.isEmpty()) {
            remainingTables.addAll(readyReplicators.keySet());
            roundHadHealthyWork = false;
            roundOpen = true;
        }
    }

    private void maybeCompleteTableRound() {
        if (roundOpen && remainingTables.isEmpty()) {
            retryTurnOwed |= roundHadHealthyWork;
            roundOpen = false;
        }
    }

    private static final class PendingOp {
        private final IndexReplicator replicator;
        private final boolean register;

        private PendingOp(IndexReplicator replicator, boolean register) {
            this.replicator = replicator;
            this.register = register;
        }
    }
}
