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

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Coordinates read admission and contended buffer capacity across all reader workers. */
final class IndexReplicationScheduler {
    private final int maxAdmittedSources;
    private final Set<IndexReplicator> readAdmittedSources =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private final LinkedHashMap<Long, LinkedHashSet<IndexReplicator>> readWaitersByTable =
            new LinkedHashMap<>();

    private final LinkedHashMap<Long, LinkedHashSet<IndexReplicator>> capacityWaitsByTable =
            new LinkedHashMap<>();
    @Nullable private IndexReplicator nextCapacityWaiter;
    private boolean protectedForBuild;
    private volatile boolean capacityContended;

    IndexReplicationScheduler(int maxAdmittedSources) {
        checkArgument(maxAdmittedSources > 0, "maxAdmittedSources must be positive");
        this.maxAdmittedSources = maxAdmittedSources;
    }

    synchronized boolean tryAcquireReadSlot(IndexReplicator source) {
        if (source.isClosed()) {
            return false;
        }
        if (readAdmittedSources.contains(source)) {
            return true;
        }
        if (readWaitersByTable.isEmpty() && readAdmittedSources.size() < maxAdmittedSources) {
            return readAdmittedSources.add(source);
        }
        readWaitersByTable
                .computeIfAbsent(
                        source.sourceBucket().getTableId(), ignored -> new LinkedHashSet<>())
                .add(source);
        return false;
    }

    /** A capacity retry keeps its read slot. */
    void releaseReadSlot(IndexReplicator source) {
        IndexReplicator next = null;
        synchronized (this) {
            if (capacityContended && isWaitingLocked(source)) {
                return;
            }
            if (!readAdmittedSources.remove(source)) {
                long id = source.sourceBucket().getTableId();
                Set<IndexReplicator> waiting = readWaitersByTable.get(id);
                if (waiting != null && waiting.remove(source) && waiting.isEmpty()) {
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
                    readAdmittedSources.add(candidate);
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

    boolean tryAcquireBuild(IndexReplicator source) {
        if (!capacityContended) {
            return true;
        }
        IndexReplicator wake = null;
        List<IndexReplicator> extras;
        boolean acquired;
        synchronized (this) {
            extras = selectCapacityWaiterLocked(null);
            if (nextCapacityWaiter == source) {
                protectedForBuild = true;
                acquired = true;
            } else {
                acquired = !protectedForBuild && !isWaitingLocked(source);
                if (acquired) {
                    wake = nextCapacityWaiter;
                }
            }
        }
        wakeAll(wake, extras);
        return acquired;
    }

    void onCapacityBlocked(IndexReplicator wait) {
        IndexReplicator wake;
        List<IndexReplicator> extras;
        synchronized (this) {
            if (wait.isClosed()) {
                return;
            }
            capacityWaitsByTable
                    .computeIfAbsent(
                            wait.sourceBucket().getTableId(), ignored -> new LinkedHashSet<>())
                    .add(wait);
            capacityContended = true;
            extras = selectCapacityWaiterLocked(protectedForBuild ? wait : null);
            wake = nextCapacityWaiter;
        }
        wakeAll(wake, extras);
    }

    void removeSourceWaits(IndexReplicator source) {
        finishCapacityTurn(source, false, false);
    }

    void finishCapacityTurn(IndexReplicator source, boolean more) {
        finishCapacityTurn(source, true, more);
    }

    private void finishCapacityTurn(IndexReplicator source, boolean completed, boolean more) {
        if (!capacityContended) {
            return;
        }
        IndexReplicator wake;
        List<IndexReplicator> extras;
        synchronized (this) {
            long id = source.sourceBucket().getTableId();
            LinkedHashSet<IndexReplicator> table = capacityWaitsByTable.get(id);
            if (table == null || !table.remove(source)) {
                return;
            }
            boolean rotate = completed && nextCapacityWaiter == source && protectedForBuild;
            if (more) {
                table.add(source);
            }
            if (table.isEmpty()) {
                capacityWaitsByTable.remove(id);
            } else if (rotate) {
                capacityWaitsByTable.put(id, capacityWaitsByTable.remove(id));
            }
            capacityContended = !capacityWaitsByTable.isEmpty();
            extras = selectCapacityWaiterLocked(source);
            wake = nextCapacityWaiter;
        }
        wakeAll(wake, extras);
    }

    private boolean isWaitingLocked(IndexReplicator source) {
        Set<IndexReplicator> table = capacityWaitsByTable.get(source.sourceBucket().getTableId());
        return table != null && table.contains(source);
    }

    @Nullable
    IndexReplicator refreshCapacityWaiter() {
        if (!capacityContended) {
            return null;
        }
        IndexReplicator selected;
        List<IndexReplicator> extras;
        synchronized (this) {
            extras = selectCapacityWaiterLocked(null);
            selected = nextCapacityWaiter;
        }
        wakeAll(null, extras);
        return selected;
    }

    /** Updates nextCapacityWaiter and returns other readers released by the previous build. */
    @Nullable
    private List<IndexReplicator> selectCapacityWaiterLocked(@Nullable IndexReplicator released) {
        if (nextCapacityWaiter != null
                && nextCapacityWaiter != released
                && nextCapacityWaiter.canResumeBuild()) {
            return null;
        }
        List<IndexReplicator> extras = null;
        if (protectedForBuild) {
            protectedForBuild = false;
            // Other completed reads may be waiting only for this protected build to end.
            for (IndexReplicator reader : readAdmittedSources) {
                if (reader != nextCapacityWaiter) {
                    if (extras == null) {
                        extras = new ArrayList<>();
                    }
                    extras.add(reader);
                }
            }
        }
        nextCapacityWaiter = null;
        for (Set<IndexReplicator> table : capacityWaitsByTable.values()) {
            for (IndexReplicator source : table) {
                if (source.canResumeBuild()) {
                    nextCapacityWaiter = source;
                    return extras;
                }
            }
        }
        return extras;
    }

    private static void wakeAll(
            @Nullable IndexReplicator primary, @Nullable List<IndexReplicator> extras) {
        wake(primary);
        if (extras != null) {
            for (IndexReplicator reader : extras) {
                if (reader != primary) {
                    wake(reader);
                }
            }
        }
    }

    private static void wake(@Nullable IndexReplicator source) {
        if (source != null) {
            source.wakeup();
        }
    }
}
