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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.rocksdb.RocksDBOperationUtils;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.server.kv.KvCloseMode;
import org.apache.fluss.server.kv.KvVisibilityFilter;
import org.apache.fluss.server.utils.ResourceGuard;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.UnsignedBytes;
import org.apache.fluss.utils.IOUtils;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.ColumnFamilyHandle;
import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.MutableDBOptions;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.RocksIterator;
import io.github.fluss_contrib.rocksdb.Slice;
import io.github.fluss_contrib.rocksdb.Snapshot;
import io.github.fluss_contrib.rocksdb.Statistics;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import io.github.fluss_contrib.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** A wrapper for the operation of {@link io.github.fluss_contrib.rocksdb.RocksDB}. */
public class RocksDBKv implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RocksDBKv.class);

    /** RocksDB property name for the number of SST files at level 0 (column-family scoped). */
    private static final String NUM_FILES_AT_LEVEL0 = "rocksdb.num-files-at-level0";

    /** RocksDB property name for the total size of SST files in the current LSM tree. */
    private static final String LIVE_SST_FILES_SIZE = "rocksdb.live-sst-files-size";

    private static final float DELAYED_WRITE_PRESSURE_FLOOR = 0.8f;

    private static final long L0_REFRESH_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    /** The container of RocksDB option factory and predefined options. */
    private final RocksDBResourceContainer optionsContainer;

    /**
     * Protects access to RocksDB in other threads, like the checkpointing thread from parallel call
     * that disposes the RocksDB object.
     */
    private final ResourceGuard rocksDBResourceGuard;

    /** The write options to use in the states. We disable write ahead logging. */
    private final WriteOptions writeOptions;

    /**
     * We are not using the default column family for KV ops, but we still need to remember this
     * handle so that we can close it properly when the kv is closed. Note that the one returned by
     * {@link RocksDB#open(String)} is different from that by {@link
     * RocksDB#getDefaultColumnFamily()}, probably it's a bug of RocksDB java API.
     */
    private final ColumnFamilyHandle defaultColumnFamilyHandle;

    /** Our RocksDB database. Currently, one kv tablet, one RocksDB instance. */
    protected final RocksDB db;

    /** RocksDB Statistics for metrics collection. */
    private final @Nullable Statistics statistics;

    /** L0 file count at which RocksDB starts throttling writes. Read from ColumnFamilyOptions. */
    private final int level0SlowdownWritesTrigger;

    /** L0 file count at which RocksDB stops writes. Read from ColumnFamilyOptions. */
    private final int level0StopWritesTrigger;

    /**
     * Maximum number of L0 files that could be produced between a gate check and the actual
     * completion of all pending memtable flushes. Derived from {@code maxWriteBufferNumber}: at
     * most 1 file from the flush triggered by this write, plus up to {@code maxWriteBufferNumber -
     * 1} immutable memtables already queued for flush that have not yet materialized as L0 SSTs.
     * The gate predicate uses this as the headroom to guarantee RocksDB's slowdown trigger is never
     * reached.
     */
    private final int maxPendingFlushL0Files;

    /** RocksDB memtable size in bytes. Used to compute the flush budget for the write path. */
    private final long writeBufferSize;

    /**
     * L0 file count at which Fluss starts emitting proactive backpressure signals (piggybacked on
     * PutKv responses) so clients can throttle before the storage engine blocks writes. Strictly
     * below {@link #level0SlowdownWritesTrigger}; when {@code >=} the RocksDB L0 slowdown trigger,
     * proactive backpressure is treated as misconfigured and disabled.
     */
    private final int flussL0SlowdownTrigger;

    private volatile boolean writeRejected;

    private final AtomicLong nextL0RefreshNanos = new AtomicLong(Long.MIN_VALUE);

    private volatile long cachedL0FileCount;

    // mark whether this kv is already closed and prevent duplicate closing
    private volatile boolean closed = false;

    public RocksDBKv(
            RocksDBResourceContainer optionsContainer,
            RocksDB db,
            ResourceGuard rocksDBResourceGuard,
            ColumnFamilyHandle defaultColumnFamilyHandle,
            @Nullable Statistics statistics,
            int level0SlowdownWritesTrigger,
            int level0StopWritesTrigger,
            int maxWriteBufferNumber,
            long writeBufferSize,
            int flussL0SlowdownTrigger) {
        this.optionsContainer = optionsContainer;
        this.db = db;
        this.rocksDBResourceGuard = rocksDBResourceGuard;
        this.writeOptions = optionsContainer.getWriteOptions();
        this.defaultColumnFamilyHandle = defaultColumnFamilyHandle;
        this.statistics = statistics;
        this.level0SlowdownWritesTrigger = level0SlowdownWritesTrigger;
        this.level0StopWritesTrigger = level0StopWritesTrigger;
        this.maxPendingFlushL0Files = maxWriteBufferNumber;
        this.writeBufferSize = writeBufferSize;
        this.flussL0SlowdownTrigger = flussL0SlowdownTrigger;

        // Validate configuration relationship: Fluss proactive threshold must be strictly below
        // RocksDB's own slowdown trigger, otherwise the ramp-up window is zero and proactive
        // backpressure is silently disabled.
        if (flussL0SlowdownTrigger != Integer.MAX_VALUE
                && level0SlowdownWritesTrigger > 0
                && flussL0SlowdownTrigger >= level0SlowdownWritesTrigger) {
            LOG.warn(
                    "Proactive KV backpressure is effectively disabled: "
                            + "kv.backpressure.l0-slowdown-trigger ({}) >= RocksDB "
                            + "level0_slowdown_writes_trigger ({}). "
                            + "The Fluss threshold must be strictly lower to form a valid "
                            + "throttle ramp-up window.",
                    flussL0SlowdownTrigger,
                    level0SlowdownWritesTrigger);
        }
    }

    public ResourceGuard getResourceGuard() {
        return rocksDBResourceGuard;
    }

    public RocksDBWriteBatchWrapper newWriteBatch(
            long writeBatchSize, Counter flushCount, Histogram flushLatencyHistogram) {
        return new RocksDBWriteBatchWrapper(db, writeBatchSize, flushCount, flushLatencyHistogram);
    }

    /**
     * Creates a write batch that fails fast instead of waiting when RocksDB enters delayed-write or
     * stall state. Implicit flushes are disabled: the caller owns all native write boundaries via
     * explicit {@code flush()} calls, so exactly one prepared segment forms one atomic native
     * write.
     */
    public RocksDBWriteBatchWrapper newNoSlowdownWriteBatch(
            long writeBatchSize, Counter flushCount, Histogram flushLatencyHistogram) {
        return new RocksDBWriteBatchWrapper(
                db,
                writeBatchSize,
                flushCount,
                flushLatencyHistogram,
                true,
                false,
                this::recordWriteRejected);
    }

    public @Nullable byte[] get(byte[] key) throws IOException {
        try {
            return db.get(key);
        } catch (RocksDBException e) {
            throw new IOException("Fail to get key.", e);
        }
    }

    public List<byte[]> multiGet(List<byte[]> keys) throws IOException {
        try {
            return db.multiGetAsList(keys);
        } catch (RocksDBException e) {
            throw new IOException("Fail to get keys.", e);
        }
    }

    /**
     * Fixes a multi-get read view. The caller must serialize creation with tablet mutations and
     * close, and close the returned lookup after use.
     */
    public MultiGetLookup openMultiGet() throws IOException {
        ResourceGuard.Lease lease = rocksDBResourceGuard.acquireResource();
        Snapshot snapshot = null;
        ReadOptions readOptions = null;
        try {
            snapshot = db.getSnapshot();
            readOptions = new ReadOptions();
            readOptions.setSnapshot(snapshot);
            return new MultiGetLookup(db, snapshot, readOptions, lease);
        } catch (Throwable t) {
            try {
                closeMultiGet(db, snapshot, readOptions, lease);
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }
    }

    /** A single-owner multi-get view with a lease on its RocksDB instance. */
    public static class MultiGetLookup implements AutoCloseable {
        private final RocksDB db;
        private final Snapshot snapshot;
        private final ReadOptions readOptions;
        private final ResourceGuard.Lease lease;
        private boolean closed;

        private MultiGetLookup(
                RocksDB db, Snapshot snapshot, ReadOptions readOptions, ResourceGuard.Lease lease) {
            this.db = db;
            this.snapshot = snapshot;
            this.readOptions = readOptions;
            this.lease = lease;
        }

        /** Reads keys in input order from the view fixed when this lookup was opened. */
        public List<byte[]> read(List<byte[]> keys) throws IOException {
            if (closed) {
                throw new IOException("Multi-get lookup is closed.");
            }
            try {
                return db.multiGetAsList(readOptions, keys);
            } catch (RocksDBException e) {
                throw new IOException("Fail to get keys.", e);
            }
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                closeMultiGet(db, snapshot, readOptions, lease);
            }
        }
    }

    private static void closeMultiGet(
            RocksDB db,
            @Nullable Snapshot snapshot,
            @Nullable ReadOptions readOptions,
            ResourceGuard.Lease lease) {
        try {
            IOUtils.closeQuietly(readOptions);
            if (snapshot != null) {
                try {
                    db.releaseSnapshot(snapshot);
                } finally {
                    snapshot.close();
                }
            }
        } finally {
            lease.close();
        }
    }

    /**
     * Fixes a prefix lookup's read view without seeking. The caller must serialize creation with
     * tablet mutations and close, and must close the returned lookup after use.
     */
    public PrefixLookup openPrefixLookup(byte[] prefixKey) throws IOException {
        return openPrefixLookup(prefixKey, null, null, false);
    }

    /** Opens an ordered prefix read in the given direction with a fixed iterator view. */
    public PrefixLookup openPrefixLookup(
            byte[] prefixKey, @Nullable byte[] startKey, @Nullable byte[] endKey, boolean reverse)
            throws IOException {
        ResourceGuard.Lease lease = rocksDBResourceGuard.acquireResource();
        Slice iteratorBoundSlice = null;
        ReadOptions readOptions = null;
        RocksIterator iterator = null;
        try {
            byte[] upperBound = prefixUpperBound(prefixKey);
            if (endKey != null
                    && (upperBound == null
                            || UnsignedBytes.lexicographicalComparator().compare(endKey, upperBound)
                                    < 0)) {
                upperBound = endKey;
            }
            byte[] lowerBound =
                    startKey != null
                                    && UnsignedBytes.lexicographicalComparator()
                                                    .compare(startKey, prefixKey)
                                            > 0
                            ? startKey
                            : prefixKey;
            byte[] bound = reverse ? lowerBound : upperBound;
            if (bound != null) {
                iteratorBoundSlice = new Slice(bound);
            }
            readOptions =
                    new ReadOptions()
                            .setTotalOrderSeek(true)
                            .setPrefixSameAsStart(!reverse && startKey == null);
            if (iteratorBoundSlice != null) {
                if (reverse) {
                    readOptions.setIterateLowerBound(iteratorBoundSlice);
                } else {
                    readOptions.setIterateUpperBound(iteratorBoundSlice);
                }
            }
            iterator = db.newIterator(defaultColumnFamilyHandle, readOptions);
            return new PrefixLookup(
                    lowerBound.clone(),
                    upperBound == null ? null : upperBound.clone(),
                    reverse,
                    iterator,
                    readOptions,
                    iteratorBoundSlice,
                    lease);
        } catch (Throwable t) {
            IOUtils.closeQuietly(iterator);
            IOUtils.closeQuietly(readOptions);
            IOUtils.closeQuietly(iteratorBoundSlice);
            lease.close();
            throw t;
        }
    }

    /**
     * A single-owner prefix read with a fixed iterator view and a lease on its RocksDB instance.
     */
    public static class PrefixLookup implements AutoCloseable {
        private final byte[] startKey;
        @Nullable private final byte[] endKey;
        private final boolean reverse;
        private final RocksIteratorWrapper iterator;
        private final ReadOptions readOptions;
        // The iterator bound must outlive the iterator and read options that reference it.
        @Nullable private final Slice iteratorBoundSlice;
        private final ResourceGuard.Lease lease;
        private boolean closed;

        private PrefixLookup(
                byte[] startKey,
                @Nullable byte[] endKey,
                boolean reverse,
                RocksIterator iterator,
                ReadOptions readOptions,
                @Nullable Slice iteratorBoundSlice,
                ResourceGuard.Lease lease) {
            this.startKey = startKey;
            this.endKey = endKey;
            this.reverse = reverse;
            this.iterator = new RocksIteratorWrapper(iterator);
            this.readOptions = readOptions;
            this.iteratorBoundSlice = iteratorBoundSlice;
            this.lease = lease;
        }

        /** Seeks and collects values from the view fixed when this lookup was opened. */
        public List<byte[]> readAll() throws IOException {
            return readAll(0);
        }

        /**
         * Seeks and collects values from the view fixed when this lookup was opened.
         *
         * @param maxCandidates maximum values per prefix, or 0 for an unbounded lookup
         * @throws IllegalArgumentException if maxCandidates is negative
         * @throws LookupLimitExceededException if another candidate exists beyond the limit
         */
        public List<byte[]> readAll(int maxCandidates) throws IOException {
            List<byte[]> values = new ArrayList<>();
            forEach(maxCandidates, (key, value) -> values.add(value));
            return values;
        }

        /** Visits every matching entry, failing if a nonzero candidate limit is exceeded. */
        public void forEach(int maxCandidates, EntryConsumer consumer) throws IOException {
            forEach(maxCandidates, consumer, null);
        }

        /** Visits matching values accepted by the filter, subject to the candidate limit. */
        public void forEach(
                int maxCandidates,
                EntryConsumer consumer,
                @Nullable KvVisibilityFilter visibilityFilter)
                throws IOException {
            checkArgument(maxCandidates >= 0, "maxCandidates must be nonnegative.");
            iterate(null, maxCandidates, consumer, visibilityFilter);
        }

        /** Visits at most the requested number of entries without advancing past them. */
        public void forEachUpTo(int limit, EntryConsumer consumer) throws IOException {
            forEachUpTo(limit, consumer, null);
        }

        /** Visits at most the requested number of values accepted by the filter. */
        public void forEachUpTo(
                int limit, EntryConsumer consumer, @Nullable KvVisibilityFilter visibilityFilter)
                throws IOException {
            iterate(limit, 0, consumer, visibilityFilter);
        }

        private void advance() {
            if (reverse) {
                iterator.prev();
            } else {
                iterator.next();
            }
        }

        private void iterate(
                @Nullable Integer limit,
                int maxCandidates,
                EntryConsumer consumer,
                @Nullable KvVisibilityFilter visibilityFilter)
                throws IOException {
            if (closed) {
                throw new IOException("Prefix lookup is closed.");
            }
            if (limit != null && limit <= 0) {
                return;
            }
            try {
                if (reverse) {
                    if (endKey == null) {
                        iterator.seekToLast();
                    } else {
                        iterator.seekForPrev(endKey);
                        if (iterator.isValid() && Arrays.equals(iterator.key(), endKey)) {
                            iterator.prev();
                        }
                    }
                } else {
                    iterator.seek(startKey);
                }
                int count = 0;
                Supplier<byte[]> keySupplier = iterator::key;
                while (iterator.isValid() && (limit == null || count < limit)) {
                    byte[] value = null;
                    if (visibilityFilter != null) {
                        value = iterator.value();
                        if (!visibilityFilter.isVisible(value)) {
                            advance();
                            continue;
                        }
                    }
                    if (maxCandidates > 0 && count == maxCandidates) {
                        throw new LookupLimitExceededException(
                                "The lookup candidate limit of "
                                        + maxCandidates
                                        + " was exceeded.");
                    }
                    consumer.accept(keySupplier, value == null ? iterator.value() : value);
                    count++;
                    if (limit == null || count < limit) {
                        advance();
                    }
                }
            } catch (RuntimeException e) {
                if (e.getCause() instanceof RocksDBException) {
                    throw new IOException("Failed to iterate prefix lookup.", e.getCause());
                }
                throw e;
            }
        }

        /** Consumes a stored key and value pair during a prefix lookup. */
        @FunctionalInterface
        public interface EntryConsumer {
            /** Processes the current value; its key supplier is valid only during this callback. */
            void accept(Supplier<byte[]> keySupplier, byte[] value) throws IOException;
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                IOUtils.closeQuietly(iterator);
                IOUtils.closeQuietly(readOptions);
                IOUtils.closeQuietly(iteratorBoundSlice);
                lease.close();
            }
        }
    }

    public void put(byte[] key, byte[] value) throws IOException {
        try {
            db.put(writeOptions, key, value);
        } catch (RocksDBException e) {
            throw new IOException("Fail to put key.", e);
        }
    }

    public void delete(byte[] key) throws IOException {
        try {
            db.delete(key);
        } catch (RocksDBException e) {
            throw new IOException("Fail to delete key.", e);
        }
    }

    public void checkIfRocksDBClosed() {
        if (this.closed) {
            throw new FlussRuntimeException(
                    "The RocksDb for kv in "
                            + optionsContainer.getInstanceRocksDBPath()
                            + " is already closed");
        }
    }

    /** Returns the total size in bytes of the live SST files. */
    public long liveSstFilesSize() {
        return readLongProperty(LIVE_SST_FILES_SIZE);
    }

    @Override
    public void close() throws Exception {
        close(KvCloseMode.PRESERVE_LOCAL_STATE);
    }

    /** Closes this RocksDB KV instance using the provided persistence mode. */
    public void close(KvCloseMode closeMode) throws Exception {
        Objects.requireNonNull(closeMode);

        if (this.closed) {
            return;
        }

        // This call will block until all clients that still acquire access to the RocksDB instance
        // have released it,
        // so that we cannot release the native resources while clients are still working with it in
        // parallel.
        rocksDBResourceGuard.close();

        try {
            if (closeMode == KvCloseMode.DISCARD_UNPERSISTED_STATE) {
                try {
                    setAvoidFlushDuringShutdown();
                } catch (RocksDBException e) {
                    LOG.warn(
                            "Failed to enable avoid_flush_during_shutdown for RocksDB in {}. "
                                    + "Falling back to the default close behavior.",
                            optionsContainer.getInstanceRocksDBPath(),
                            e);
                }
            }
        } finally {
            // IMPORTANT: null reference to signal potential async checkpoint workers that the db
            // was disposed, as working on the disposed object results in SEGFAULTS.
            if (db != null) {

                // RocksDB's native memory management requires that *all* CFs (including default)
                // are closed before the DB is closed. See:
                // https://github.com/facebook/rocksdb/wiki/RocksJava-Basics#opening-a-database-with-column-families
                // Start with default CF ...
                List<ColumnFamilyOptions> columnFamilyOptions = new ArrayList<>();
                RocksDBOperationUtils.addColumnFamilyOptionsToCloseLater(
                        columnFamilyOptions, defaultColumnFamilyHandle);
                IOUtils.closeQuietly(defaultColumnFamilyHandle);

                // ... and finally close the DB instance ...
                IOUtils.closeQuietly(db);

                columnFamilyOptions.forEach(IOUtils::closeQuietly);

                IOUtils.closeQuietly(optionsContainer);
            }
            this.closed = true;
        }
    }

    @VisibleForTesting
    void setAvoidFlushDuringShutdown() throws RocksDBException {
        db.setDBOptions(MutableDBOptions.builder().setAvoidFlushDuringShutdown(true).build());
    }

    public RocksDB getDb() {
        return db;
    }

    @Nullable
    public Statistics getStatistics() {
        return optionsContainer.getStatistics();
    }

    @Nullable
    public Cache getBlockCache() {
        return optionsContainer.getBlockCache();
    }

    /** Returns the write buffer manager the memtables count against, or null if none. */
    @Nullable
    public WriteBufferManager getWriteBufferManager() {
        return optionsContainer.getWriteBufferManager();
    }

    public ColumnFamilyHandle getDefaultColumnFamilyHandle() {
        return defaultColumnFamilyHandle;
    }

    /**
     * Returns whether accepting more writes would exceed RocksDB's safe flush budget. The caller
     * must pass the total estimated bytes after accepting the current request.
     */
    public boolean wouldExceedFlushBudget(long pendingBufferBytes) {
        return hasWriteRejection()
                || reachesL0Slowdown(
                        cachedL0FileCount(),
                        estimateFlushFiles(pendingBufferBytes) + maxPendingFlushL0Files);
    }

    private int estimateFlushFiles(long pendingBufferBytes) {
        if (pendingBufferBytes <= 0 || writeBufferSize <= 0) {
            return 0;
        }
        long flushFiles = (pendingBufferBytes + writeBufferSize - 1) / writeBufferSize;
        return flushFiles >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) flushFiles;
    }

    private boolean reachesL0Slowdown(long l0Files, int extraL0Files) {
        int trigger = effectiveL0SlowdownTrigger();
        return trigger > 0 && l0Files + extraL0Files >= trigger;
    }

    private int effectiveL0SlowdownTrigger() {
        if (level0SlowdownWritesTrigger > 0) {
            return level0SlowdownWritesTrigger;
        }
        return level0StopWritesTrigger;
    }

    private long cachedL0FileCount() {
        if (closed) {
            return 0L;
        }
        refreshL0FileCountIfNeeded();
        return cachedL0FileCount;
    }

    @VisibleForTesting
    void refreshL0FileCount() {
        cachedL0FileCount = sampleL0FileCount();
        nextL0RefreshNanos.set(System.nanoTime() + L0_REFRESH_INTERVAL_NANOS);
    }

    private void refreshL0FileCountIfNeeded() {
        long now = System.nanoTime();
        long nextRefresh = nextL0RefreshNanos.get();
        if (now < nextRefresh
                || !nextL0RefreshNanos.compareAndSet(
                        nextRefresh, now + L0_REFRESH_INTERVAL_NANOS)) {
            return;
        }
        cachedL0FileCount = sampleL0FileCount();
    }

    private long sampleL0FileCount() {
        return readLongProperty(NUM_FILES_AT_LEVEL0);
    }

    /**
     * Latches the no-slowdown rejection state after RocksDB rejects a flush. Invoked by the
     * rejection callback of {@link #newNoSlowdownWriteBatch}, and when the RocksDB of the bucket's
     * pending deletes rejects its part of the flush.
     */
    public void recordWriteRejected() {
        writeRejected = true;
    }

    /** Clears the no-slowdown rejection latch after a later non-empty flush succeeds. */
    public void recordWriteSucceeded() {
        writeRejected = false;
    }

    private boolean hasWriteRejection() {
        return writeRejected;
    }

    private long readLongProperty(String propertyName) {
        if (closed) {
            return 0L;
        }
        try (ResourceGuard.Lease ignored = rocksDBResourceGuard.acquireResource()) {
            String value = db.getProperty(defaultColumnFamilyHandle, propertyName);
            if (value == null || value.isEmpty()) {
                return 0L;
            }
            return Long.parseLong(value);
        } catch (IOException ignored) {
            // RocksDB is already closed or being closed.
            return 0L;
        } catch (RocksDBException | NumberFormatException e) {
            LOG.warn("Failed to query RocksDB property {}", propertyName, e);
            return 0L;
        }
    }

    /**
     * Returns the recent normalized backpressure pressure in {@code [0, 1)} for piggyback on write
     * responses. The signal follows the primary L0 write-stall trend with a small sampling cache
     * and is raised after RocksDB rejects a no-slowdown flush until a later flush succeeds.
     */
    public float currentPressure() {
        if (closed) {
            return 0f;
        }
        float pressure = l0Pressure(cachedL0FileCount());
        if (hasWriteRejection()) {
            pressure = Math.max(pressure, DELAYED_WRITE_PRESSURE_FLOOR);
        }
        return Math.min(pressure, 0.999f);
    }

    private float l0Pressure(long l0Files) {
        if (level0SlowdownWritesTrigger <= flussL0SlowdownTrigger) {
            return 0f;
        }
        if (l0Files < flussL0SlowdownTrigger) {
            return 0f;
        }
        int window = level0SlowdownWritesTrigger - flussL0SlowdownTrigger;
        long offset = Math.min(l0Files - flussL0SlowdownTrigger, (long) window - 1);
        return (float) offset / window;
    }

    /** Returns the exclusive bytewise bound, or null if the prefix has no finite upper bound. */
    @Nullable
    private static byte[] prefixUpperBound(byte[] prefix) {
        for (int i = prefix.length - 1; i >= 0; i--) {
            if ((prefix[i] & 0xff) != 0xff) {
                byte[] upperBound = Arrays.copyOf(prefix, i + 1);
                upperBound[i]++;
                return upperBound;
            }
        }
        // Empty and all-0xff prefixes match every key at or after the seek position.
        return null;
    }
}
