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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.server.kv.deletionvectors.PendingDeletes.PendingDelete;

import io.github.fluss_contrib.rocksdb.WriteOptions;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Rebuilds the pending deletes of changes that an earlier leader flushed. The log does not name the
 * version a change supersedes, so a temporary RocksDB sorts the changes by key and offset.
 */
@Internal
public final class PendingDeletesRebuilder implements Closeable {

    /** Reads the changes of a bucket from its log. */
    @FunctionalInterface
    public interface ChangeReader {
        /**
         * Passes the changes in [{@code startOffset}, {@code endOffset}) to {@code consumer}.
         *
         * @param tempDir where to download remote log segments
         */
        void read(long startOffset, long endOffset, File tempDir, ChangeConsumer consumer)
                throws Exception;
    }

    /** Receives changes in offset order, without the UPDATE_BEFORE ones. */
    @FunctionalInterface
    public interface ChangeConsumer {
        void accept(ChangeType changeType, byte[] key, long offset) throws Exception;
    }

    private final PendingDeletesStore store;
    private volatile boolean closed;

    PendingDeletesRebuilder(PendingDeletesStore store) {
        this.store = store;
    }

    /**
     * Writes the pending deletes of the changes in [{@code startOffset}, {@code endOffset}), and
     * returns how many there are. The changes before {@code startOffset} must be in the lake.
     */
    long rebuild(ChangeReader changeReader, long startOffset, long endOffset, File tempDir)
            throws Exception {
        // without the KV tablet's block cache, which can be closed meanwhile
        try (RocksDBInstance changes =
                        RocksDBInstance.openEmpty(new File(tempDir, "changes"), null, null);
                WriteOptions writeOptions = new WriteOptions().setDisableWAL(true)) {
            changeReader.read(
                    startOffset,
                    endOffset,
                    tempDir,
                    (changeType, key, offset) -> {
                        checkNotClosed();
                        changes.db()
                                .put(
                                        changes.cfHandle(),
                                        writeOptions,
                                        sortKey(key, offset),
                                        new byte[] {changeType.toByteValue()});
                    });
            return writePendingDeletes(changes, startOffset);
        }
    }

    private long writePendingDeletes(RocksDBInstance changes, long startOffset) throws IOException {
        long count = 0;
        List<PendingDelete> batch = new ArrayList<>();
        byte[] previousKey = null;
        long versionOffset = 0;
        try (RocksIteratorWrapper it =
                new RocksIteratorWrapper(changes.db().newIterator(changes.cfHandle()))) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                checkNotClosed();
                ByteBuffer sortKey = ByteBuffer.wrap(it.key());
                byte[] key = new byte[sortKey.getInt()];
                sortKey.get(key);
                long offset = sortKey.getLong();
                if (!Arrays.equals(key, previousKey)) {
                    // the version is in the lake, where its exact offset doesn't matter
                    versionOffset = startOffset - 1;
                    previousKey = key;
                }
                if (ChangeType.fromByteValue(it.value()[0]) != ChangeType.INSERT) {
                    batch.add(new PendingDelete(offset, versionOffset, key));
                    count++;
                }
                versionOffset = offset;
                if (batch.size() == PendingDeletes.BATCH_SIZE) {
                    store.writeRebuilt(batch);
                    batch.clear();
                }
            }
        }
        store.writeRebuilt(batch);
        return count;
    }

    private void checkNotClosed() {
        checkState(!closed, "The bucket is closed.");
    }

    /** Stops a running rebuild. */
    @Override
    public void close() {
        closed = true;
    }

    /** The length comes first, so that the changes of a key are next to each other. */
    private static byte[] sortKey(byte[] key, long offset) {
        return ByteBuffer.allocate(Integer.BYTES + key.length + Long.BYTES)
                .putInt(key.length)
                .put(key)
                .putLong(offset)
                .array();
    }
}
