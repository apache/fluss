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

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Coordinates read admission and contended buffer capacity across all reader workers. */
final class IndexReplicationCoordinator {
    private final int maxAdmittedReplicators;
    private final Set<IndexReplicator> readAdmittedReplicators =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private final LinkedHashMap<Long, LinkedHashSet<IndexReplicator>> readWaitersByTable =
            new LinkedHashMap<>();

    private final LinkedHashMap<Long, LinkedHashSet<IndexReplicator>> capacityWaitsByTable =
            new LinkedHashMap<>();
    @Nullable private IndexReplicator nextCapacityWaiter;
    private boolean protectedForBuild;
    private volatile boolean capacityContended;

    IndexReplicationCoordinator(int maxAdmittedReplicators) {
        checkArgument(maxAdmittedReplicators > 0, "maxAdmittedReplicators must be positive");
        this.maxAdmittedReplicators = maxAdmittedReplicators;
    }

    synchronized boolean tryAcquireReadSlot(IndexReplicator replicator) {
        if (replicator.isClosed()) {
            return false;
        }
        if (readAdmittedReplicators.contains(replicator)) {
            return true;
        }
        if (readWaitersByTable.isEmpty()
                && readAdmittedReplicators.size() < maxAdmittedReplicators) {
            return readAdmittedReplicators.add(replicator);
        }
        readWaitersByTable
                .computeIfAbsent(
                        replicator.sourceBucket().getTableId(), ignored -> new LinkedHashSet<>())
                .add(replicator);
        return false;
    }

    /** A capacity retry keeps its read slot. */
    void releaseReadSlot(IndexReplicator replicator) {
        IndexReplicator next = null;
        synchronized (this) {
            if (capacityContended && isWaitingLocked(replicator)) {
                return;
            }
            if (!readAdmittedReplicators.remove(replicator)) {
                long id = replicator.sourceBucket().getTableId();
                Set<IndexReplicator> waiting = readWaitersByTable.get(id);
                if (waiting != null && waiting.remove(replicator) && waiting.isEmpty()) {
                    readWaitersByTable.remove(id);
                }
                return;
            }
            while (!readWaitersByTable.isEmpty()) {
                Long tableId = readWaitersByTable.keySet().iterator().next();
                LinkedHashSet<IndexReplicator> queue = readWaitersByTable.remove(tableId);
                IndexReplicator candidate = queue.iterator().next();
                queue.remove(candidate);
                if (!queue.isEmpty()) {
                    readWaitersByTable.put(tableId, queue);
                }
                if (!candidate.isClosed()) {
                    readAdmittedReplicators.add(candidate);
                    next = candidate;
                    break;
                }
            }
        }
        wake(next);
    }

    boolean isCapacityContended() {
        return capacityContended;
    }

    boolean tryAcquireBuild(IndexReplicator replicator) {
        if (!capacityContended) {
            return true;
        }
        IndexReplicator wake;
        synchronized (this) {
            wake = selectCapacityWaiterLocked();
            if (wake == replicator) {
                protectedForBuild = true;
                return true;
            }
            if (protectedForBuild || isWaitingLocked(replicator)) {
                return false;
            }
        }
        wake(wake);
        return true;
    }

    void onCapacityBlocked(IndexReplicator replicator) {
        IndexReplicator wake;
        synchronized (this) {
            if (replicator.isClosed()) {
                return;
            }
            capacityWaitsByTable
                    .computeIfAbsent(
                            replicator.sourceBucket().getTableId(),
                            ignored -> new LinkedHashSet<>())
                    .add(replicator);
            capacityContended = true;
            if (protectedForBuild) {
                clearSelectionLocked(replicator);
            }
            wake = selectCapacityWaiterLocked();
        }
        wake(wake);
    }

    void removeReplicatorWaits(IndexReplicator replicator) {
        completeCapacityWait(replicator, /* turnCompleted= */ false, /* requeue= */ false);
    }

    void finishCapacityTurn(IndexReplicator replicator, boolean hasMoreBlockedWork) {
        completeCapacityWait(replicator, /* turnCompleted= */ true, hasMoreBlockedWork);
    }

    private void completeCapacityWait(
            IndexReplicator replicator, boolean turnCompleted, boolean requeue) {
        if (!capacityContended) {
            return;
        }
        IndexReplicator wake;
        synchronized (this) {
            long id = replicator.sourceBucket().getTableId();
            LinkedHashSet<IndexReplicator> table = capacityWaitsByTable.get(id);
            if (table == null || !table.remove(replicator)) {
                return;
            }
            boolean rotate = turnCompleted && nextCapacityWaiter == replicator && protectedForBuild;
            if (requeue) {
                table.add(replicator);
            }
            if (table.isEmpty()) {
                capacityWaitsByTable.remove(id);
            } else if (rotate) {
                capacityWaitsByTable.put(id, capacityWaitsByTable.remove(id));
            }
            clearSelectionLocked(replicator);
            capacityContended = !capacityWaitsByTable.isEmpty();
            wake = selectCapacityWaiterLocked();
        }
        wake(wake);
    }

    private boolean isWaitingLocked(IndexReplicator replicator) {
        Set<IndexReplicator> table =
                capacityWaitsByTable.get(replicator.sourceBucket().getTableId());
        return table != null && table.contains(replicator);
    }

    private void clearSelectionLocked(IndexReplicator replicator) {
        if (nextCapacityWaiter == replicator) {
            nextCapacityWaiter = null;
            if (protectedForBuild) {
                protectedForBuild = false;
                // Other completed reads may be waiting only for this protected build to end.
                for (IndexReplicator reader : readAdmittedReplicators) {
                    if (reader != replicator) {
                        reader.wakeup();
                    }
                }
            }
        }
    }

    @Nullable
    IndexReplicator selectNextCapacityWaiter() {
        if (!capacityContended) {
            return null;
        }
        synchronized (this) {
            return selectCapacityWaiterLocked();
        }
    }

    @Nullable
    private IndexReplicator selectCapacityWaiterLocked() {
        if (nextCapacityWaiter != null) {
            if (nextCapacityWaiter.canResumeBuild()) {
                return nextCapacityWaiter;
            }
            clearSelectionLocked(nextCapacityWaiter);
        }
        for (Set<IndexReplicator> table : capacityWaitsByTable.values()) {
            for (IndexReplicator replicator : table) {
                if (replicator.canResumeBuild()) {
                    nextCapacityWaiter = replicator;
                    return replicator;
                }
            }
        }
        return null;
    }

    private static void wake(@Nullable IndexReplicator replicator) {
        if (replicator != null) {
            replicator.wakeup();
        }
    }
}
