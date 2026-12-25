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
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.utils.BytesUtils;

import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The updates and deletes of a bucket since a lake snapshot's readable offset, with the versions
 * they supersede.
 *
 * <p>A superseded version at or after the readable offset is still in the log, so the log deletion
 * vector hides it. An earlier one is in the lake: its key is looked up in the position index, and
 * its position goes into the lake deletion vector.
 *
 * <p>The pending deletes stay in the {@link PendingDeletesStore} until a newer lake snapshot holds
 * them. Only the log deletion vector is on the heap.
 */
@NotThreadSafe
final class PendingDeletes {

    private static final Logger LOG = LoggerFactory.getLogger(PendingDeletes.class);

    /** An update or delete, with the version offset of the value it supersedes. */
    static final class PendingDelete {
        final long offset;
        final long supersededVersionOffset;
        final byte[] key;

        PendingDelete(long offset, long supersededVersionOffset, byte[] key) {
            this.offset = offset;
            this.supersededVersionOffset = supersededVersionOffset;
            this.key = key;
        }
    }

    /**
     * Consecutive pending deletes, split by whether the versions they supersede are in the log or
     * in the lake.
     */
    static final class Batch {
        final Roaring64Bitmap offsetsInLog = new Roaring64Bitmap();
        final List<byte[]> keysInLake = new ArrayList<>();
        long endOffset;
    }

    static final int BATCH_SIZE = 4096;

    // the log offsets of the superseded versions at or after the readable offset
    private final Roaring64Bitmap logDeletionVector = new Roaring64Bitmap();
    private final PendingDeletesStore store;
    // the lake snapshot holds the changes before it
    private long readableOffset = 0;
    // the next log offset to scan for pending deletes
    private long nextOffsetToApply = 0;

    PendingDeletes(PendingDeletesStore store) {
        this.store = store;
    }

    /** See {@link DeletionVectorManager#writePendingDeletes}. */
    void write(List<KvEntry> entries) throws IOException {
        List<PendingDelete> pendingDeletes = new ArrayList<>();
        for (KvEntry entry : entries) {
            long supersededVersionOffset = entry.getSupersededVersionOffset();
            if (supersededVersionOffset != KvPreWriteBuffer.NO_SUPERSEDED_VERSION) {
                pendingDeletes.add(
                        new PendingDelete(
                                entry.getLogSequenceNumber(),
                                supersededVersionOffset,
                                entry.getKey().get()));
            }
        }
        store.write(pendingDeletes);
    }

    /** Reads the next pending deletes below {@code highWatermark} that are not applied yet. */
    Batch readNextBatch(long highWatermark) throws IOException {
        Batch batch = new Batch();
        boolean full =
                store.read(
                        nextOffsetToApply,
                        highWatermark,
                        BATCH_SIZE,
                        (offset, supersededVersionOffset, key) -> {
                            if (supersededVersionOffset >= readableOffset) {
                                batch.offsetsInLog.addLong(supersededVersionOffset);
                            } else {
                                batch.keysInLake.add(BytesUtils.toArray(key));
                            }
                            batch.endOffset = offset + 1;
                        });
        if (!full) {
            batch.endOffset = Math.max(nextOffsetToApply, highWatermark);
        }
        return batch;
    }

    void apply(Batch batch) {
        logDeletionVector.or(batch.offsetsInLog);
        nextOffsetToApply = batch.endOffset;
    }

    /**
     * Moves to a newer lake snapshot's readable offset. The pending deletes from there on are
     * applied again, since more of the versions they supersede are in the lake now. The earlier
     * ones are not read anymore, so it is fine if removing them fails.
     */
    void advanceReadableOffset(long readableOffset) {
        this.readableOffset = readableOffset;
        logDeletionVector.clear();
        nextOffsetToApply = readableOffset;
        try {
            store.deleteBelow(readableOffset);
        } catch (IOException e) {
            LOG.warn(
                    "Failed to clean up pending deletes below offset {}. Will retry on the next"
                            + " snapshot switch.",
                    readableOffset,
                    e);
        }
    }

    /** Clears the pending deletes, so they can be built again from the log. */
    void reset() throws IOException {
        logDeletionVector.clear();
        nextOffsetToApply = readableOffset;
        store.reset();
    }

    long nextOffsetToApply() {
        return nextOffsetToApply;
    }

    @VisibleForTesting
    long[] logDeletionVector() {
        return logDeletionVector.toArray();
    }
}
