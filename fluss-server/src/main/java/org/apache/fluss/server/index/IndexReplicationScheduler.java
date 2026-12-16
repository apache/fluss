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
import org.apache.fluss.server.index.IndexReplicator.IndexReplicationState;
import org.apache.fluss.server.index.IndexReplicator.PollResult;

import org.apache.commons.collections4.map.LinkedMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Worker-local rotation with node-wide input admission and contended construction protection.
 *
 * <p>Schedules reader work without owning replication progress or payload resources.
 */
final class IndexReplicationScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(IndexReplicationScheduler.class);

    private final ConcurrentMap<Integer, WorkerState> workers = new ConcurrentHashMap<>();
    private final ConcurrentMap<IndexReplicator, SourceSchedulingState> sources =
            new ConcurrentHashMap<>();

    private final Object capacityLock = new Object();
    private final int maxAdmittedSources;
    private final Set<IndexReplicator> readAdmittedSources =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private final LinkedHashMap<Long, LinkedHashSet<IndexReplicator>> readWaitersByTable =
            new LinkedHashMap<>();

    private final LinkedHashMap<Long, TableWaits> capacityWaitsByTable = new LinkedHashMap<>();
    private final Map<IndexReplicationState, CapacityWait> capacityWaitsByIndex =
            new IdentityHashMap<>();
    @Nullable private CapacityWait nextCapacityWaiter;
    private volatile boolean capacityContended;

    IndexReplicationScheduler(int maxAdmittedSources) {
        checkArgument(maxAdmittedSources > 0, "maxAdmittedSources must be positive");
        this.maxAdmittedSources = maxAdmittedSources;
    }

    void register(int workerId, IndexReplicator source) {
        WorkerState worker = workers.computeIfAbsent(workerId, ignored -> new WorkerState());
        SourceSchedulingState previous;
        synchronized (worker) {
            long tableId = source.sourceBucket().getTableId();
            TableSources table = worker.tables.get(tableId);
            if (table == null) {
                table = new TableSources(tableId);
                worker.tables.put(tableId, table);
            }
            previous = table.sources.get(source.sourceBucket());
            if (previous != null && previous.replicator == source) {
                return;
            }
            if (previous != null) {
                removeTableSource(worker, table, previous);
                sources.remove(previous.replicator);
                worker.sourceCount--;
            }
            SourceSchedulingState state = new SourceSchedulingState(source, table);
            sources.put(source, state);
            table.sources.put(source.sourceBucket(), state);
            worker.sourceCount++;
        }
        if (previous != null) {
            removeSourceWaits(previous.replicator);
            synchronized (capacityLock) {
                removeReadWaitLocked(previous.replicator);
            }
        }
        source.wakeup();
    }

    void unregister(int workerId, IndexReplicator expectedSource) {
        WorkerState worker = workers.get(workerId);
        if (worker == null) {
            return;
        }
        synchronized (worker) {
            TableSources table = worker.tables.get(expectedSource.sourceBucket().getTableId());
            SourceSchedulingState state =
                    table == null ? null : table.sources.get(expectedSource.sourceBucket());
            if (state == null || state.replicator != expectedSource) {
                return;
            }
            removeTableSource(worker, table, state);
            sources.remove(expectedSource);
            worker.sourceCount--;
            if (table.sources.isEmpty()) {
                if (worker.scanTable == table) {
                    advanceTable(worker);
                }
                worker.tables.remove(table.tableId);
                worker.remainingTables.remove(table);
            }
        }
        removeSourceWaits(expectedSource);
        synchronized (capacityLock) {
            removeReadWaitLocked(expectedSource);
        }
    }

    /** Performs a bounded scan, stopping after the first actual read or construction attempt. */
    boolean poll(int workerId) {
        WorkerState worker = workers.get(workerId);
        if (worker == null) {
            return false;
        }
        synchronized (worker) {
            finishRound(worker);
            startRound(worker);
        }
        IndexReplicator preferred = refreshCapacityWaiter();
        boolean preferRetry = worker.retryTurnOwed;
        if (pollOrder(worker, preferred, preferRetry)) {
            return true;
        }
        // If no healthy work can start, retries need not wait for their turn.
        synchronized (worker) {
            if (preferRetry || worker.deferredRetrySources.isEmpty()) {
                return false;
            }
        }
        return pollOrder(worker, preferred, true);
    }

    private boolean pollOrder(
            WorkerState worker, @Nullable IndexReplicator preferred, boolean preferRetry) {
        SourceSchedulingState priority = preferred == null ? null : sources.get(preferred);
        synchronized (worker) {
            worker.scanTable =
                    worker.tables.isEmpty() ? null : worker.tables.get(worker.tables.firstKey());
            worker.lastScannedSource = null;
            worker.scanRemaining = worker.sourceCount;
            if (priority != null && worker.tables.get(priority.table.tableId) != priority.table) {
                priority = null;
            }
            if (priority == null && preferRetry && !worker.deferredRetrySources.isEmpty()) {
                priority = worker.deferredRetrySources.iterator().next();
                worker.deferredRetrySources.remove(priority);
            }
        }
        SourceSchedulingState state = priority == null ? nextSource(worker, null) : priority;
        while (state != null) {
            if (sources.get(state.replicator) == state) {
                try {
                    PollResult result = state.replicator.poll(preferRetry);
                    if (result != PollResult.IDLE && recordPollResult(worker, state, result)) {
                        return true;
                    }
                } catch (RuntimeException failure) {
                    LOG.error(
                            "Error polling index replicator for {}",
                            state.replicator.sourceBucket(),
                            failure);
                }
            }
            state = nextSource(worker, priority);
        }
        return false;
    }

    private boolean recordPollResult(
            WorkerState worker, SourceSchedulingState state, PollResult result) {
        synchronized (worker) {
            if (sources.get(state.replicator) != state) {
                return false;
            }
            if (result == PollResult.RETRY_DEFERRED
                    || result == PollResult.HEALTHY_WITH_DEFERRED_RETRY) {
                worker.deferredRetrySources.add(state);
                if (result == PollResult.RETRY_DEFERRED) {
                    return false;
                }
            }
            TableBucket bucket = state.replicator.sourceBucket();
            state.table.sources.remove(bucket);
            state.table.sources.put(bucket, state);
            worker.tables.remove(state.table.tableId);
            worker.tables.put(state.table.tableId, state.table);
            if (result == PollResult.RETRY_STARTED) {
                worker.deferredRetrySources.remove(state);
                worker.retryTurnOwed = false;
            } else if (result == PollResult.HEALTHY
                    || result == PollResult.HEALTHY_WITH_DEFERRED_RETRY) {
                startRound(worker);
                worker.roundHadHealthyWork = true;
                worker.remainingTables.remove(state.table);
                finishRound(worker);
            }
            return true;
        }
    }

    @Nullable
    private static SourceSchedulingState nextSource(
            WorkerState worker, @Nullable SourceSchedulingState priority) {
        synchronized (worker) {
            while (worker.scanTable != null) {
                TableSources table = worker.scanTable;
                TableBucket bucket =
                        worker.lastScannedSource == null
                                ? table.sources.firstKey()
                                : table.sources.nextKey(worker.lastScannedSource);
                if (bucket == null) {
                    // No ordinary work attempt was available in this table during the bounded scan.
                    worker.remainingTables.remove(table);
                    finishRound(worker);
                    advanceTable(worker);
                    continue;
                }
                if (worker.scanRemaining-- <= 0) {
                    return null;
                }
                worker.lastScannedSource = bucket;
                SourceSchedulingState source = table.sources.get(bucket);
                if (source != priority) {
                    return source;
                }
            }
            return null;
        }
    }

    private static void startRound(WorkerState worker) {
        if (!worker.roundOpen && !worker.tables.isEmpty()) {
            // Capture membership, not readiness: every source is still checked by its real poll.
            worker.remainingTables.addAll(worker.tables.values());
            worker.roundHadHealthyWork = false;
            worker.roundOpen = true;
        }
    }

    private static void finishRound(WorkerState worker) {
        if (worker.roundOpen && worker.remainingTables.isEmpty()) {
            worker.retryTurnOwed |= worker.roundHadHealthyWork;
            worker.roundOpen = false;
        }
    }

    private static void removeTableSource(
            WorkerState worker, TableSources table, SourceSchedulingState source) {
        TableBucket bucket = source.replicator.sourceBucket();
        if (worker.scanTable == table && bucket.equals(worker.lastScannedSource)) {
            // Resume after the predecessor when the last visited source is removed or replaced.
            worker.lastScannedSource = table.sources.previousKey(bucket);
        }
        worker.deferredRetrySources.remove(source);
        table.sources.remove(bucket);
    }

    private static void advanceTable(WorkerState worker) {
        Long next = worker.tables.nextKey(worker.scanTable.tableId);
        worker.scanTable = next == null ? null : worker.tables.get(next);
        worker.lastScannedSource = null;
    }

    boolean tryAcquireReadSlot(IndexReplicator source) {
        List<IndexReplicator> wakeups = new ArrayList<>();
        boolean admitted;
        synchronized (capacityLock) {
            if (!sources.containsKey(source)) {
                return false;
            }
            if (!readAdmittedSources.contains(source)) {
                LinkedHashSet<IndexReplicator> queue =
                        readWaitersByTable.computeIfAbsent(
                                source.sourceBucket().getTableId(),
                                ignored -> new LinkedHashSet<>());
                queue.add(source);
                grantReadSlotsLocked(wakeups);
            }
            admitted = readAdmittedSources.contains(source);
        }
        wakeups.forEach(IndexReplicationScheduler::wake);
        return admitted;
    }

    /** A capacity retry keeps its read slot. */
    void releaseReadSlot(IndexReplicator source) {
        List<IndexReplicator> wakeups = new ArrayList<>();
        synchronized (capacityLock) {
            if (capacityContended && capacityWaitsForSourceLocked(source) != null) {
                return;
            }
            readAdmittedSources.remove(source);
            removeReadWaitLocked(source);
            grantReadSlotsLocked(wakeups);
        }
        wakeups.forEach(IndexReplicationScheduler::wake);
    }

    private void grantReadSlotsLocked(List<IndexReplicator> wakeups) {
        while (readAdmittedSources.size() < maxAdmittedSources && !readWaitersByTable.isEmpty()) {
            Map.Entry<Long, LinkedHashSet<IndexReplicator>> entry =
                    readWaitersByTable.entrySet().iterator().next();
            long tableId = entry.getKey();
            LinkedHashSet<IndexReplicator> queue = entry.getValue();
            IndexReplicator source = queue.iterator().next();
            queue.remove(source);
            readWaitersByTable.remove(tableId);
            if (!queue.isEmpty()) {
                readWaitersByTable.put(tableId, queue);
            }
            if (sources.containsKey(source) && !source.isClosed()) {
                readAdmittedSources.add(source);
                wakeups.add(source);
            }
        }
    }

    private void removeReadWaitLocked(IndexReplicator source) {
        LinkedHashSet<IndexReplicator> queue =
                readWaitersByTable.get(source.sourceBucket().getTableId());
        if (queue != null) {
            queue.remove(source);
            if (queue.isEmpty()) {
                readWaitersByTable.remove(source.sourceBucket().getTableId());
            }
        }
    }

    boolean isCapacityContended() {
        return capacityContended;
    }

    /** A protected waiter retries only its blocked index using the original read. */
    @Nullable
    List<IndexReplicationState> trySelectIndexesForBuild(
            IndexReplicator source, List<IndexReplicationState> indexes) {
        if (!capacityContended) {
            return indexes;
        }
        IndexReplicator wake;
        synchronized (capacityLock) {
            wake = selectCapacityWaiterLocked();
            CapacityWait owner = nextCapacityWaiter;
            if (owner != null && owner.sourceSchedule.replicator == source) {
                owner.protectedForBuild = true;
                return source.requestCapacityWakeupIfInsufficient(owner.requiredBytes)
                        ? null
                        : Collections.singletonList(owner.index);
            }
            // A partial build may already have published siblings from the same read.
            if ((owner != null && owner.protectedForBuild)
                    || capacityWaitsForSourceLocked(source) != null) {
                return null;
            }
        }
        wake(wake);
        return indexes;
    }

    void onCapacityBlocked(
            IndexReplicator source, IndexReplicationState index, long requiredBytes) {
        SourceSchedulingState state = sources.get(source);
        if (state == null || source.isClosed()) {
            return;
        }
        IndexReplicator wake;
        synchronized (capacityLock) {
            CapacityWait wait = capacityWaitsByIndex.get(index);
            if (wait != null && wait.start != index.ackedOffset) {
                removeWaitLocked(wait, false);
                wait = null;
            }
            if (wait == null) {
                wait = new CapacityWait(state, index, index.ackedOffset);
                capacityWaitsByIndex.put(index, wait);
                capacityContended = true;
                capacityWaitsByTable
                        .computeIfAbsent(
                                source.sourceBucket().getTableId(), ignored -> new TableWaits())
                        .sources
                        .computeIfAbsent(source, ignored -> new ArrayDeque<>())
                        .addLast(wait);
            }
            wait.requiredBytes = Math.max(wait.requiredBytes, requiredBytes);
            clearSelectionLocked(wait);
            wake = selectCapacityWaiterLocked();
        }
        wake(wake);
    }

    void releaseCapacityWait(IndexReplicator source, IndexReplicationState index) {
        if (!capacityContended) {
            return;
        }
        IndexReplicator wake;
        synchronized (capacityLock) {
            CapacityWait wait = capacityWaitsByIndex.get(index);
            if (wait != null && wait.sourceSchedule.replicator == source) {
                removeWaitLocked(wait, true);
            }
            wake = selectCapacityWaiterLocked();
        }
        wake(wake);
    }

    void removeSourceWaits(IndexReplicator source) {
        if (!capacityContended) {
            return;
        }
        IndexReplicator wake;
        synchronized (capacityLock) {
            Deque<CapacityWait> waits = capacityWaitsForSourceLocked(source);
            while (waits != null && !waits.isEmpty()) {
                removeWaitLocked(waits.getFirst(), false);
            }
            wake = selectCapacityWaiterLocked();
        }
        wake(wake);
    }

    @Nullable
    private Deque<CapacityWait> capacityWaitsForSourceLocked(IndexReplicator source) {
        TableWaits table = capacityWaitsByTable.get(source.sourceBucket().getTableId());
        return table == null ? null : table.sources.get(source);
    }

    private void removeWaitLocked(CapacityWait wait, boolean rotate) {
        capacityWaitsByIndex.remove(wait.index);
        capacityContended = !capacityWaitsByIndex.isEmpty();
        unlinkCapacityWaitLocked(wait, rotate);
    }

    private void unlinkCapacityWaitLocked(CapacityWait wait, boolean rotate) {
        // Only the protected builder spends the table's turn.
        rotate &= wait.protectedForBuild;
        long tableId = wait.sourceSchedule.table.tableId;
        TableWaits table = capacityWaitsByTable.get(tableId);
        Deque<CapacityWait> source = table.sources.get(wait.sourceSchedule.replicator);
        source.remove(wait);
        if (source.isEmpty() || rotate) {
            table.sources.remove(wait.sourceSchedule.replicator);
            if (!source.isEmpty()) {
                table.sources.put(wait.sourceSchedule.replicator, source);
            }
        }
        if (table.sources.isEmpty() || rotate) {
            capacityWaitsByTable.remove(tableId);
            if (!table.sources.isEmpty()) {
                capacityWaitsByTable.put(tableId, table);
            }
        }
        clearSelectionLocked(wait);
    }

    private void clearSelectionLocked(CapacityWait wait) {
        if (nextCapacityWaiter == wait) {
            nextCapacityWaiter = null;
            wait.protectedForBuild = false;
        }
    }

    @Nullable
    private IndexReplicator refreshCapacityWaiter() {
        if (!capacityContended) {
            return null;
        }
        synchronized (capacityLock) {
            return selectCapacityWaiterLocked();
        }
    }

    @Nullable
    private IndexReplicator selectCapacityWaiterLocked() {
        capacityWaitsByIndex.values().removeIf(this::unlinkStaleWaitLocked);
        capacityContended = !capacityWaitsByIndex.isEmpty();
        if (nextCapacityWaiter != null && hasReadyRead(nextCapacityWaiter)) {
            return nextCapacityWaiter.sourceSchedule.replicator;
        }
        if (nextCapacityWaiter != null) {
            clearSelectionLocked(nextCapacityWaiter);
        }
        for (TableWaits table : capacityWaitsByTable.values()) {
            for (Deque<CapacityWait> source : table.sources.values()) {
                for (CapacityWait wait : source) {
                    if (hasReadyRead(wait)) {
                        nextCapacityWaiter = wait;
                        return wait.sourceSchedule.replicator;
                    }
                }
            }
        }
        return null;
    }

    private boolean unlinkStaleWaitLocked(CapacityWait wait) {
        if (sources.get(wait.sourceSchedule.replicator) == wait.sourceSchedule
                && !wait.sourceSchedule.replicator.isClosed()
                && wait.index.ackedOffset == wait.start) {
            return false;
        }
        unlinkCapacityWaitLocked(wait, false);
        return true;
    }

    private static boolean hasReadyRead(CapacityWait wait) {
        return wait.sourceSchedule.replicator.hasReadyRead(wait.index, wait.start);
    }

    private static void wake(@Nullable IndexReplicator source) {
        if (source != null) {
            source.wakeup();
        }
    }

    private static final class WorkerState {
        private final LinkedMap<Long, TableSources> tables = new LinkedMap<>();
        private final Set<TableSources> remainingTables = new HashSet<>();
        // Healthy service can move a table behind the same failing source every round.
        private final Set<SourceSchedulingState> deferredRetrySources = new LinkedHashSet<>();
        @Nullable private TableSources scanTable;
        @Nullable private TableBucket lastScannedSource;
        private int sourceCount;
        private int scanRemaining;
        private boolean roundOpen;
        private boolean roundHadHealthyWork;
        private boolean retryTurnOwed;
    }

    private static final class TableSources {
        private final long tableId;
        private final LinkedMap<TableBucket, SourceSchedulingState> sources = new LinkedMap<>();

        private TableSources(long tableId) {
            this.tableId = tableId;
        }
    }

    private static final class SourceSchedulingState {
        private final IndexReplicator replicator;
        private final TableSources table;

        private SourceSchedulingState(IndexReplicator source, TableSources table) {
            this.replicator = source;
            this.table = table;
        }
    }

    private static final class TableWaits {
        private final LinkedHashMap<IndexReplicator, Deque<CapacityWait>> sources =
                new LinkedHashMap<>();
    }

    private static final class CapacityWait {
        private final SourceSchedulingState sourceSchedule;
        private final IndexReplicationState index;
        private final long start;
        private long requiredBytes;
        private boolean protectedForBuild;

        private CapacityWait(
                SourceSchedulingState sourceSchedule, IndexReplicationState index, long start) {
            this.sourceSchedule = sourceSchedule;
            this.index = index;
            this.start = start;
        }
    }
}
