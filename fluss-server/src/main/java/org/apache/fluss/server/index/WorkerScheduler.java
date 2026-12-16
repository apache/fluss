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
 * Owns table and bucket rotation for one reader. Only the reader drains events and polls sources.
 */
final class WorkerScheduler {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerScheduler.class);
    private final ConcurrentLinkedQueue<PendingOp> pendingOps = new ConcurrentLinkedQueue<>();
    private final Set<IndexReplicator> pendingReady = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean rescanAllOnCapacity = new AtomicBoolean();
    private final Runnable unparkWorker;
    private final IndexReplicationScheduler coordinator;
    private final Clock clock;
    private final long timerSweepIntervalNanos;

    private final LinkedHashMap<Long, LinkedHashMap<TableBucket, IndexReplicator>> sources =
            new LinkedHashMap<>();
    private final LinkedHashMap<Long, LinkedHashMap<TableBucket, IndexReplicator>> readySources =
            new LinkedHashMap<>();
    private final Set<IndexReplicator> timedSources =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private long lastTimerSweepNanos;

    private final Set<Long> remainingTables = new HashSet<>();
    private final Set<IndexReplicator> deferredRetrySources = new LinkedHashSet<>();
    private boolean roundOpen;
    private boolean roundHadHealthyWork;
    private boolean retryTurnOwed;

    WorkerScheduler(
            IndexReplicationScheduler coordinator,
            Clock clock,
            long timerSweepIntervalNanos,
            Runnable unparkWorker) {
        this.coordinator = coordinator;
        this.clock = clock;
        this.timerSweepIntervalNanos = timerSweepIntervalNanos;
        this.lastTimerSweepNanos = clock.nanoseconds();
        this.unparkWorker = unparkWorker;
    }

    void register(IndexReplicator source) {
        pendingOps.add(new PendingOp(source, true));
        unparkWorker.run();
    }

    void unregister(IndexReplicator source) {
        pendingOps.add(new PendingOp(source, false));
        unparkWorker.run();
    }

    void markReady(IndexReplicator source) {
        if (pendingReady.add(source)) {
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
        finishRound();
        startRound();
        IndexReplicator preferred = coordinator.refreshCapacityWaiter();
        if (preferred != null && !isRegistered(preferred)) {
            preferred = null;
        }
        boolean preferRetry = retryTurnOwed;
        if (pollOnce(preferred, preferRetry)) {
            return true;
        }
        return !preferRetry && !deferredRetrySources.isEmpty() && pollOnce(preferred, true);
    }

    private void drainPendingEvents() {
        PendingOp op;
        while ((op = pendingOps.poll()) != null) {
            IndexReplicator source = op.source;
            TableBucket bucket = source.sourceBucket();
            long tableId = bucket.getTableId();
            if (op.register) {
                Map<TableBucket, IndexReplicator> table =
                        sources.computeIfAbsent(tableId, ignored -> new LinkedHashMap<>());
                checkState(
                        table.putIfAbsent(bucket, source) == null,
                        "Source already registered: %s",
                        bucket);
                enqueue(source);
            } else {
                Map<TableBucket, IndexReplicator> table = sources.get(tableId);
                if (table != null && table.remove(bucket, source)) {
                    if (table.isEmpty()) {
                        sources.remove(tableId);
                    }
                    removeReady(source);
                    timedSources.remove(source);
                    deferredRetrySources.remove(source);
                }
            }
        }
        if (rescanAllOnCapacity.getAndSet(false)) {
            for (Map<TableBucket, IndexReplicator> table : sources.values()) {
                for (IndexReplicator source : table.values()) {
                    if (!source.isClosed()) {
                        enqueue(source);
                    }
                }
            }
        }
        if (!timedSources.isEmpty()) {
            long now = clock.nanoseconds();
            if (now - lastTimerSweepNanos >= timerSweepIntervalNanos) {
                for (IndexReplicator source : timedSources) {
                    if (isRegistered(source)) {
                        enqueue(source);
                    }
                }
                timedSources.clear();
                lastTimerSweepNanos = now;
            }
        }
        if (!pendingReady.isEmpty()) {
            for (Iterator<IndexReplicator> it = pendingReady.iterator(); it.hasNext(); ) {
                IndexReplicator source = it.next();
                // Remove before polling so a concurrent wakeup can queue the next turn.
                it.remove();
                if (isRegistered(source)) {
                    enqueue(source);
                }
            }
        }
    }

    private boolean isRegistered(IndexReplicator source) {
        TableBucket bucket = source.sourceBucket();
        Map<TableBucket, IndexReplicator> table = sources.get(bucket.getTableId());
        return !source.isClosed() && table != null && table.get(bucket) == source;
    }

    private void enqueue(IndexReplicator source) {
        TableBucket bucket = source.sourceBucket();
        readySources
                .computeIfAbsent(bucket.getTableId(), ignored -> new LinkedHashMap<>())
                .putIfAbsent(bucket, source);
    }

    private void removeReady(IndexReplicator source) {
        TableBucket bucket = source.sourceBucket();
        long id = bucket.getTableId();
        Map<TableBucket, IndexReplicator> table = readySources.get(id);
        if (table != null && table.remove(bucket, source) && table.isEmpty()) {
            readySources.remove(id);
            remainingTables.remove(id);
        }
    }

    private boolean pollOnce(@Nullable IndexReplicator preferred, boolean preferRetry) {
        IndexReplicator priority = preferred;
        if (priority == null && preferRetry && !deferredRetrySources.isEmpty()) {
            priority = deferredRetrySources.iterator().next();
            deferredRetrySources.remove(priority);
        }
        if (priority != null) {
            enqueue(priority);
            PollResult result = pollSafely(priority, preferRetry);
            if (result == PollResult.IDLE) {
                removeReady(priority);
                finishRound();
            } else if (result == PollResult.RETRY_DEFERRED) {
                deferredRetrySources.add(priority);
            } else {
                recordProgress(priority, result);
                return true;
            }
        }

        IndexReplicator progressed = null;
        PollResult progressedResult = null;
        for (Iterator<Map.Entry<Long, LinkedHashMap<TableBucket, IndexReplicator>>> tableIt =
                        readySources.entrySet().iterator();
                tableIt.hasNext(); ) {
            Map.Entry<Long, LinkedHashMap<TableBucket, IndexReplicator>> table = tableIt.next();
            for (Iterator<IndexReplicator> bucketIt = table.getValue().values().iterator();
                    bucketIt.hasNext(); ) {
                IndexReplicator source = bucketIt.next();
                if (source == priority) {
                    continue;
                }
                PollResult result = pollSafely(source, preferRetry);
                if (result == PollResult.IDLE) {
                    bucketIt.remove();
                } else if (result == PollResult.RETRY_DEFERRED) {
                    deferredRetrySources.add(source);
                } else {
                    progressed = source;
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
            finishRound();
        }
        if (progressed == null) {
            return false;
        }
        recordProgress(progressed, progressedResult);
        return true;
    }

    private PollResult pollSafely(IndexReplicator source, boolean preferRetry) {
        if (source.isClosed()) {
            deferredRetrySources.remove(source);
            return PollResult.IDLE;
        }
        try {
            PollResult result = source.poll(preferRetry);
            if (result == PollResult.IDLE && source.hasFailure()) {
                timedSources.add(source);
            }
            return result;
        } catch (RuntimeException failure) {
            LOG.error("Error polling index replicator for {}", source.sourceBucket(), failure);
            timedSources.add(source);
            return PollResult.IDLE;
        }
    }

    private void recordProgress(IndexReplicator source, PollResult result) {
        TableBucket bucket = source.sourceBucket();
        Long tableId = bucket.getTableId();
        moveToEnd(readySources.get(tableId), bucket);
        moveToEnd(readySources, tableId);
        moveToEnd(sources.get(tableId), bucket);
        moveToEnd(sources, tableId);
        if (result == PollResult.RETRY_STARTED) {
            deferredRetrySources.remove(source);
            retryTurnOwed = false;
        } else if (result == PollResult.HEALTHY
                || result == PollResult.HEALTHY_WITH_DEFERRED_RETRY) {
            if (result == PollResult.HEALTHY_WITH_DEFERRED_RETRY) {
                deferredRetrySources.add(source);
            }
            startRound();
            roundHadHealthyWork = true;
            remainingTables.remove(tableId);
            finishRound();
        }
    }

    private static <K, V> void moveToEnd(@Nullable LinkedHashMap<K, V> map, K key) {
        if (map == null || map.size() <= 1) {
            return;
        }
        V value = map.remove(key);
        if (value != null) {
            map.put(key, value);
        }
    }

    private void startRound() {
        if (!roundOpen && !readySources.isEmpty()) {
            remainingTables.addAll(readySources.keySet());
            roundHadHealthyWork = false;
            roundOpen = true;
        }
    }

    private void finishRound() {
        if (roundOpen && remainingTables.isEmpty()) {
            retryTurnOwed |= roundHadHealthyWork;
            roundOpen = false;
        }
    }

    private static final class PendingOp {
        private final IndexReplicator source;
        private final boolean register;

        private PendingOp(IndexReplicator source, boolean register) {
            this.source = source;
            this.register = register;
        }
    }
}
