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
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.kv.KvLogReader;
import org.apache.fluss.server.kv.deletionvectors.PendingDeletes.PendingDelete;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.utils.CloseableIterator;

import io.github.fluss_contrib.rocksdb.RocksDBException;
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

    private final KvLogReader logReader;
    private final int schemaId;
    private final KeyEncoder keyEncoder;
    private volatile boolean closed;

    public PendingDeletesRebuilder(KvLogReader logReader, TableInfo tableInfo) {
        this.logReader = logReader;
        this.schemaId = tableInfo.getSchemaId();
        this.keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
    }

    /**
     * Writes the pending deletes of the changes in [{@code startOffset}, {@code endOffset}) to
     * {@code store}, and returns how many there are. The changes before {@code startOffset} must be
     * in the lake.
     */
    long rebuild(PendingDeletesStore store, long startOffset, long endOffset, File tempDir)
            throws Exception {
        // without the KV tablet's block cache, which can be closed meanwhile
        try (RocksDBInstance changes =
                RocksDBInstance.openEmpty(new File(tempDir, "changes"), null, null)) {
            readChanges(changes, startOffset, endOffset, tempDir);
            return writePendingDeletes(changes, store, startOffset);
        }
    }

    private void readChanges(
            RocksDBInstance changes, long startOffset, long endOffset, File tempDir)
            throws Exception {
        try (WriteOptions writeOptions = new WriteOptions().setDisableWAL(true);
                LogRecordReadContext readContext = logReader.createReadContext(schemaId)) {
            long readEndOffset =
                    logReader.readBatches(
                            startOffset,
                            endOffset,
                            FetchIsolation.HIGH_WATERMARK,
                            tempDir,
                            batch -> {
                                try (CloseableIterator<LogRecord> records =
                                        batch.records(readContext)) {
                                    while (records.hasNext()) {
                                        checkNotClosed();
                                        LogRecord record = records.next();
                                        // the batches can reach beyond the range
                                        if (record.logOffset() >= startOffset
                                                && record.logOffset() < endOffset) {
                                            writeChange(changes, writeOptions, record);
                                        }
                                    }
                                }
                            });
            checkState(
                    readEndOffset >= endOffset,
                    "The log ends at offset %s, before %s.",
                    readEndOffset,
                    endOffset);
        }
    }

    private void writeChange(RocksDBInstance changes, WriteOptions writeOptions, LogRecord record)
            throws RocksDBException {
        ChangeType changeType = record.getChangeType();
        if (changeType != ChangeType.UPDATE_BEFORE) {
            changes.db()
                    .put(
                            changes.cfHandle(),
                            writeOptions,
                            encodeChangeKey(
                                    keyEncoder.encodeKey(record.getRow()), record.logOffset()),
                            new byte[] {changeType.toByteValue()});
        }
    }

    private long writePendingDeletes(
            RocksDBInstance changes, PendingDeletesStore store, long lakeSnapshotEndOffset)
            throws IOException {
        long count = 0;
        List<PendingDelete> batch = new ArrayList<>();
        byte[] previousKey = null;
        long previousOffset = -1L;
        try (RocksIteratorWrapper it =
                new RocksIteratorWrapper(changes.db().newIterator(changes.cfHandle()))) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                checkNotClosed();
                ByteBuffer changeKey = ByteBuffer.wrap(it.key());
                byte[] primaryKey = new byte[changeKey.getInt()];
                changeKey.get(primaryKey);
                long offset = changeKey.getLong();
                if (ChangeType.fromByteValue(it.value()[0]) != ChangeType.INSERT) {
                    // Changes are grouped by primary key and ordered by offset within each key.
                    // If the first change for a key in the replay range is an update or delete,
                    // it supersedes a version in the lake. We only need an offset below the
                    // replay range to trigger a position index lookup by key.
                    long supersededVersionOffset =
                            Arrays.equals(primaryKey, previousKey)
                                    ? previousOffset
                                    : lakeSnapshotEndOffset - 1;
                    batch.add(new PendingDelete(offset, supersededVersionOffset, primaryKey));
                    count++;
                }
                previousKey = primaryKey;
                previousOffset = offset;
                if (batch.size() == PendingDeletes.BATCH_SIZE) {
                    // waits if RocksDB stalls, as a rejected write would repeat the whole rebuild
                    store.write(batch);
                    batch.clear();
                }
            }
        }
        store.write(batch);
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

    /** The length comes first, so that the changes of a primary key are next to each other. */
    private static byte[] encodeChangeKey(byte[] primaryKey, long offset) {
        return ByteBuffer.allocate(Integer.BYTES + primaryKey.length + Long.BYTES)
                .putInt(primaryKey.length)
                .put(primaryKey)
                .putLong(offset)
                .array();
    }
}
