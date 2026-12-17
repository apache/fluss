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

package org.apache.fluss.server.kv.rocksdb;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.HyperClockCache;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

/** Owns one TabletServer's managed RocksDB memory for opening and live DB instances. */
public final class RocksDBMemoryManager {

    private static final Logger LOG = LoggerFactory.getLogger(RocksDBMemoryManager.class);

    private final long startupMaxSize;
    private long requestedMaxSize;
    private long defaultBudget;
    private double writeBufferRatio;
    private final Map<Long, TableMemory> tables = new HashMap<>();
    @Nullable private Cache cache;
    @Nullable private WriteBufferManager writeBufferManager;
    private long capacity;
    private long writeBufferCapacity;

    /** Creates a manager with validated startup memory settings. */
    public RocksDBMemoryManager(long maxSize, long defaultBudget, double writeBufferRatio) {
        this.startupMaxSize = maxSize;
        this.requestedMaxSize = maxSize;
        this.defaultBudget = defaultBudget;
        this.writeBufferRatio = writeBufferRatio;
    }

    /** Applies validated server settings in one resize, bounded by the startup maximum. */
    public synchronized void reconfigure(
            long maxSize, long defaultBudget, double writeBufferRatio) {
        if (this.requestedMaxSize != maxSize && maxSize > startupMaxSize) {
            LOG.warn(
                    "Requested managed RocksDB memory maximum {} bytes exceeds the startup maximum; effective maximum is {} bytes.",
                    maxSize,
                    startupMaxSize);
        }
        if (this.requestedMaxSize != maxSize
                || this.defaultBudget != defaultBudget
                || this.writeBufferRatio != writeBufferRatio) {
            this.requestedMaxSize = maxSize;
            this.defaultBudget = defaultBudget;
            this.writeBufferRatio = writeBufferRatio;
            resize();
        }
    }

    /** Acquires a contribution before DB open. A zero override inherits the server budget. */
    public synchronized Lease acquire(long tableId, long budgetOverride) {
        TableMemory table = tables.get(tableId);
        if (table == null) {
            table = new TableMemory(budgetOverride);
            tables.put(tableId, table);
        }
        table.count++;
        try {
            resize();
            return new Lease(tableId);
        } catch (RuntimeException | Error e) {
            release(tableId);
            throw e;
        }
    }

    /** Updates a live table's budget override. A zero override restores inheritance. */
    public synchronized void updateTable(long tableId, long budgetOverride) {
        TableMemory table = tables.get(tableId);
        if (table != null && table.budgetOverride != budgetOverride) {
            table.budgetOverride = budgetOverride;
            resize();
        }
    }

    /** Returns the currently granted cache capacity. */
    public synchronized long getCapacity() {
        return capacity;
    }

    /** Returns the current shared write buffer threshold. */
    public synchronized long getWriteBufferCapacity() {
        return writeBufferCapacity;
    }

    /** Returns the shared cache usage, including write buffer reservations. */
    public synchronized long getCacheUsage() {
        return cache == null ? 0 : cache.getUsage();
    }

    /** Returns the shared cache's pinned usage. */
    public synchronized long getPinnedUsage() {
        return cache == null ? 0 : cache.getPinnedUsage();
    }

    /** Returns the write buffer manager's reservation in the shared cache. */
    public synchronized long getWriteBufferUsage() {
        return writeBufferManager == null ? 0 : writeBufferManager.getReservedCacheBytes();
    }

    /** Returns cache usage excluding reservations already counted by per-DB memtable metrics. */
    public synchronized long getCacheUsageWithoutWriteBuffer() {
        return cache == null
                ? 0
                : Math.max(0, cache.getUsage() - writeBufferManager.getReservedCacheBytes());
    }

    private void resize() {
        long maxSize = Math.min(startupMaxSize, requestedMaxSize);
        long target = 0;
        for (TableMemory table : tables.values()) {
            long perReplica = table.budgetOverride == 0 ? defaultBudget : table.budgetOverride;
            if (perReplica > (maxSize - target) / table.count) {
                target = maxSize;
                break;
            }
            target += perReplica * table.count;
        }
        if (target == 0) {
            if (writeBufferManager != null) {
                writeBufferManager.close();
                writeBufferManager = null;
            }
            if (cache != null) {
                cache.close();
                cache = null;
            }
            capacity = 0;
            writeBufferCapacity = 0;
            return;
        }
        long writeTarget =
                Math.max(
                        1,
                        BigDecimal.valueOf(writeBufferRatio)
                                .multiply(BigDecimal.valueOf(target))
                                .longValue());
        if (cache == null) {
            // Size the native cache table for B once, then grant only the live contributions.
            cache = new HyperClockCache(startupMaxSize, 0, -1, false);
            cache.setCapacity(target);
            writeBufferManager = new WriteBufferManager(writeTarget, cache);
        } else {
            if (target > capacity) {
                cache.setCapacity(target);
            }
            if (writeTarget != writeBufferCapacity) {
                writeBufferManager.setBufferSize(writeTarget);
            }
            if (target < capacity) {
                cache.setCapacity(target);
            }
        }
        capacity = target;
        writeBufferCapacity = writeTarget;
    }

    private void release(long tableId) {
        TableMemory table = tables.get(tableId);
        if (--table.count == 0) {
            tables.remove(tableId);
        }
        resize();
    }

    /** Holds shared native resources until its DB and options have actually closed. */
    public final class Lease implements AutoCloseable {
        private final long tableId;
        private boolean closed;

        private Lease(long tableId) {
            this.tableId = tableId;
        }

        /** Returns the shared cache kept alive by this lease. */
        public Cache getCache() {
            return cache;
        }

        /** Returns the shared write buffer manager kept alive by this lease. */
        public WriteBufferManager getWriteBufferManager() {
            return writeBufferManager;
        }

        @Override
        public void close() {
            synchronized (RocksDBMemoryManager.this) {
                if (!closed) {
                    closed = true;
                    release(tableId);
                }
            }
        }
    }

    private static final class TableMemory {
        private long budgetOverride;
        private long count;

        private TableMemory(long budgetOverride) {
            this.budgetOverride = budgetOverride;
        }
    }
}
