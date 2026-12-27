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
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.server.kv.rocksdb.RocksDBWriteBatchWrapper;
import org.apache.fluss.server.utils.ResourceGuard;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.ColumnFamilyHandle;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.WriteBatch;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import io.github.fluss_contrib.rocksdb.WriteOptions;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * The pending deletes of a bucket, in a local RocksDB of their own. The log offset of an update or
 * delete maps to the version offset it supersedes and its key, so one range delete removes those a
 * newer lake snapshot holds. There is no WAL and the store opens empty, since the log has every
 * change.
 *
 * <p>Each call holds a lease of {@link #guard}: a close waits for them, and later calls fail.
 */
@ThreadSafe
final class PendingDeletesStore implements Closeable {

    private final RocksDBInstance rocksDB;
    private final RocksDB db;
    private final ColumnFamilyHandle cfHandle;
    private final WriteOptions writeOptions = new WriteOptions().setDisableWAL(true);
    // for the writes of a KV flush, which holds the KV lock and must not wait for RocksDB
    private final WriteOptions noSlowdownWriteOptions =
            new WriteOptions().setDisableWAL(true).setNoSlowdown(true);
    private final ResourceGuard guard = new ResourceGuard();
    private boolean closed;

    private PendingDeletesStore(RocksDBInstance rocksDB) {
        this.rocksDB = rocksDB;
        this.db = rocksDB.db();
        this.cfHandle = rocksDB.cfHandle();
    }

    /** Opens an empty store in {@code dir}; see {@link RocksDBInstance#openEmpty}. */
    static PendingDeletesStore open(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        return new PendingDeletesStore(
                RocksDBInstance.openEmpty(dir, blockCache, writeBufferManager));
    }

    /**
     * Writes the pending deletes of a KV flush in one batch.
     *
     * @throws StorageBackpressureException if RocksDB would delay or stall the write; nothing is
     *     written
     */
    void write(List<PendingDeletes.PendingDelete> pendingDeletes) throws IOException {
        write(pendingDeletes, noSlowdownWriteOptions);
    }

    /** Writes rebuilt pending deletes in one batch. It waits if RocksDB delays or stalls it. */
    void writeRebuilt(List<PendingDeletes.PendingDelete> pendingDeletes) throws IOException {
        write(pendingDeletes, writeOptions);
    }

    private void write(List<PendingDeletes.PendingDelete> pendingDeletes, WriteOptions writeOptions)
            throws IOException {
        if (pendingDeletes.isEmpty()) {
            return;
        }
        try (ResourceGuard.Lease lease = guard.acquireResource();
                WriteBatch batch = new WriteBatch()) {
            for (PendingDeletes.PendingDelete pendingDelete : pendingDeletes) {
                batch.put(cfHandle, key(pendingDelete.offset), value(pendingDelete));
            }
            db.write(writeOptions, batch);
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
        if (offset <= 0) {
            return;
        }
        try (ResourceGuard.Lease lease = guard.acquireResource()) {
            db.deleteRange(cfHandle, writeOptions, key(0), key(offset));
        } catch (RocksDBException e) {
            throw new IOException("Failed to remove pending deletes", e);
        }
    }

    /** Receives pending deletes in offset order; {@code key} is positioned at the key. */
    interface PendingDeleteSink {
        void accept(long offset, long supersededVersionOffset, ByteBuffer key) throws IOException;
    }

    /**
     * Reads pending deletes in [{@code fromOffset}, {@code toOffset}). Returns whether it stopped
     * at {@code max}, so that there may be more.
     */
    boolean read(long fromOffset, long toOffset, int max, PendingDeleteSink sink)
            throws IOException {
        int read = 0;
        try (ResourceGuard.Lease lease = guard.acquireResource();
                RocksIteratorWrapper it = new RocksIteratorWrapper(db.newIterator(cfHandle))) {
            it.seek(key(fromOffset));
            while (it.isValid() && read < max) {
                // offsets are not negative, so their big-endian keys sort as the offsets do
                long offset = ByteBuffer.wrap(it.key()).getLong();
                if (offset >= toOffset) {
                    break;
                }
                ByteBuffer value = ByteBuffer.wrap(it.value());
                long supersededVersionOffset = value.getLong();
                sink.accept(offset, supersededVersionOffset, value);
                read++;
                it.next();
            }
        } catch (RuntimeException e) {
            if (e.getCause() instanceof RocksDBException) {
                throw new IOException("Failed to read pending deletes", e.getCause());
            }
            throw e;
        }
        return read == max;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        guard.close();
        rocksDB.close();
        noSlowdownWriteOptions.close();
        writeOptions.close();
    }

    @VisibleForTesting
    RocksDB db() {
        return db;
    }

    @VisibleForTesting
    Cache blockCache() {
        return rocksDB.blockCache();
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
