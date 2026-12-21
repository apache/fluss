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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.rocksdb.RocksDBHandle;
import org.apache.fluss.server.kv.rocksdb.RocksDBWriteBatchWrapper;
import org.apache.fluss.server.utils.ResourceGuard;
import org.apache.fluss.utils.FileUtils;

import io.github.fluss_contrib.rocksdb.BlockBasedTableConfig;
import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.ColumnFamilyHandle;
import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.CompressionType;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.LRUCache;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.RocksIterator;
import io.github.fluss_contrib.rocksdb.WriteBatch;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import io.github.fluss_contrib.rocksdb.WriteOptions;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;

/**
 * The pending deletes of a bucket, in a local RocksDB of their own. Each update or delete is keyed
 * by its 8-byte log offset and stores the version offset it superseded and its key. Because the
 * keys are offsets, the pending deletes a newer lake snapshot holds are removed with one range
 * delete. The RocksDB has no WAL and is emptied when opened, since the log has every change.
 *
 * <p>Every RocksDB call, and every open cursor, holds a lease of {@link #guard}, so a close waits
 * for them instead of freeing the RocksDB under them, and later calls fail.
 */
@ThreadSafe
final class PendingDeletesStore implements Closeable {

    private static final int MAX_OPEN_FILES = 64;
    private static final long WRITE_BUFFER_BYTES = 4L << 20;
    private static final long OWN_BLOCK_CACHE_BYTES = 8L << 20;

    private final RocksDBHandle handle;
    private final RocksDB db;
    private final ColumnFamilyHandle cfHandle;
    private final DBOptions dbOptions;
    private final WriteOptions writeOptions;
    // for the writes of a KV flush, which holds the KV lock and must not wait for RocksDB
    private final WriteOptions noSlowdownWriteOptions;
    private final Cache blockCache;
    private final boolean ownsBlockCache;
    private final ResourceGuard guard = new ResourceGuard();
    private boolean closed;

    private PendingDeletesStore(
            RocksDBHandle handle,
            DBOptions dbOptions,
            WriteOptions writeOptions,
            WriteOptions noSlowdownWriteOptions,
            Cache blockCache,
            boolean ownsBlockCache) {
        this.handle = handle;
        this.db = handle.getDb();
        this.cfHandle = handle.getDefaultColumnFamilyHandle();
        this.dbOptions = dbOptions;
        this.writeOptions = writeOptions;
        this.noSlowdownWriteOptions = noSlowdownWriteOptions;
        this.blockCache = blockCache;
        this.ownsBlockCache = ownsBlockCache;
    }

    /**
     * Opens an empty store in {@code dir}. If given, blocks go to {@code blockCache} and memtables
     * count against {@code writeBufferManager}, the ones of the bucket's KV tablet.
     */
    static PendingDeletesStore open(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        FileUtils.deleteDirectoryQuietly(dir);
        Files.createDirectories(dir.toPath());
        DBOptions dbOptions =
                new DBOptions()
                        .setCreateIfMissing(true)
                        .setMaxOpenFiles(MAX_OPEN_FILES)
                        .setKeepLogFileNum(2)
                        .setMaxLogFileSize(1 << 20);
        if (writeBufferManager != null) {
            dbOptions.setWriteBufferManager(writeBufferManager);
        }
        boolean ownsBlockCache = blockCache == null;
        Cache cache = ownsBlockCache ? new LRUCache(OWN_BLOCK_CACHE_BYTES) : blockCache;
        // read only by offset ranges, so no bloom filter; LZ4 as in the KV
        ColumnFamilyOptions cfOptions =
                new ColumnFamilyOptions()
                        .setWriteBufferSize(WRITE_BUFFER_BYTES)
                        .setMaxWriteBufferNumber(2)
                        .setCompressionType(CompressionType.LZ4_COMPRESSION)
                        .setTableFormatConfig(
                                new BlockBasedTableConfig()
                                        .setBlockCache(cache)
                                        .setCacheIndexAndFilterBlocks(true)
                                        .setCacheIndexAndFilterBlocksWithHighPriority(true));
        WriteOptions writeOptions = new WriteOptions().setDisableWAL(true);
        WriteOptions noSlowdownWriteOptions =
                new WriteOptions().setDisableWAL(true).setNoSlowdown(true);
        RocksDBHandle handle = new RocksDBHandle(dir, dbOptions, cfOptions);
        try {
            handle.openDB();
            return new PendingDeletesStore(
                    handle, dbOptions, writeOptions, noSlowdownWriteOptions, cache, ownsBlockCache);
        } catch (IOException e) {
            handle.close();
            noSlowdownWriteOptions.close();
            writeOptions.close();
            dbOptions.close();
            if (ownsBlockCache) {
                cache.close();
            }
            throw new IOException("Failed to open the pending deletes at " + dir, e);
        }
    }

    /**
     * Writes the pending deletes of a KV flush in one batch.
     *
     * @throws StorageBackpressureException if RocksDB would delay or stall the write; nothing is
     *     written
     */
    void write(List<PendingDeletes.PendingDelete> pendingDeletes) throws IOException {
        if (pendingDeletes.isEmpty()) {
            return;
        }
        try (ResourceGuard.Lease lease = guard.acquireResource();
                WriteBatch batch = new WriteBatch()) {
            for (PendingDeletes.PendingDelete pendingDelete : pendingDeletes) {
                batch.put(cfHandle, key(pendingDelete.offset), value(pendingDelete));
            }
            db.write(noSlowdownWriteOptions, batch);
        } catch (RocksDBException e) {
            if (RocksDBWriteBatchWrapper.isNoSlowdownRejection(e)) {
                throw new StorageBackpressureException(
                        "RocksDB rejected the pending deletes of a KV flush because writes are"
                                + " delayed or stalled.");
            }
            throw new IOException("Failed to write pending deletes", e);
        }
    }

    void deleteBelow(long offset) throws IOException {
        removeRange(0, offset);
    }

    /** Removes every pending delete. */
    void reset() throws IOException {
        removeRange(0, Long.MAX_VALUE);
    }

    private void removeRange(long from, long to) throws IOException {
        if (from >= to) {
            return;
        }
        try (ResourceGuard.Lease lease = guard.acquireResource()) {
            db.deleteRange(cfHandle, writeOptions, key(from), key(to));
        } catch (RocksDBException e) {
            throw new IOException("Failed to remove pending deletes", e);
        }
    }

    /**
     * Returns a cursor over the pending deletes at offsets in [{@code fromOffset}, {@code
     * toOffset}). The caller closes it; a close of the store waits for that.
     */
    Cursor cursor(long fromOffset, long toOffset) throws IOException {
        return new Cursor(guard.acquireResource(), fromOffset, toOffset);
    }

    /** Receives pending deletes in offset order. */
    interface PendingDeleteSink {
        void accept(long offset, long supersededVersionOffset, byte[] key) throws IOException;
    }

    /** Reads the pending deletes a chunk at a time. */
    final class Cursor implements Closeable {
        private final ResourceGuard.Lease lease;
        private final long toOffset;
        private final ReadOptions readOptions = new ReadOptions();
        private final RocksIterator it;

        private Cursor(ResourceGuard.Lease lease, long fromOffset, long toOffset) {
            this.lease = lease;
            this.toOffset = toOffset;
            this.it = db.newIterator(cfHandle, readOptions);
            it.seek(key(Math.max(0, fromOffset)));
        }

        /**
         * Reads the next at most {@code max} pending deletes in offset order. Returns false once
         * there are none left.
         */
        boolean next(int max, PendingDeleteSink sink) throws IOException {
            int read = 0;
            while (read < max && it.isValid()) {
                // offsets are not negative, so their big-endian keys sort as the offsets do
                long offset = ByteBuffer.wrap(it.key()).getLong();
                if (offset >= toOffset) {
                    break;
                }
                byte[] value = it.value();
                sink.accept(
                        offset,
                        ByteBuffer.wrap(value).getLong(),
                        Arrays.copyOfRange(value, Long.BYTES, value.length));
                read++;
                it.next();
            }
            try {
                it.status();
            } catch (RocksDBException e) {
                throw new IOException("Failed to iterate pending deletes", e);
            }
            return read > 0;
        }

        @Override
        public void close() {
            it.close();
            readOptions.close();
            lease.close();
        }
    }

    /**
     * Closes the RocksDB once the calls in flight and the open cursors are done; repeated calls do
     * nothing.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        guard.close();
        handle.close();
        noSlowdownWriteOptions.close();
        writeOptions.close();
        dbOptions.close();
        if (ownsBlockCache) {
            blockCache.close();
        }
    }

    @VisibleForTesting
    RocksDB db() {
        return db;
    }

    @VisibleForTesting
    Cache blockCache() {
        return blockCache;
    }

    private static byte[] key(long offset) {
        return ByteBuffer.allocate(Long.BYTES).putLong(offset).array();
    }

    private static byte[] value(PendingDeletes.PendingDelete pendingDelete) {
        return ByteBuffer.allocate(Long.BYTES + pendingDelete.key.length)
                .putLong(pendingDelete.supersededVersionOffset)
                .put(pendingDelete.key)
                .array();
    }
}
