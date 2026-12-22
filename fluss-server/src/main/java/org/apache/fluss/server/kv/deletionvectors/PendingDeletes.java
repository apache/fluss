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

import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.nio.ByteBuffer;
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

    // pending deletes read from the store at a time
    static final int READ_BATCH = 4096;

    // the log offsets of the superseded versions at or after the readable offset
    private final Roaring64Bitmap logDeletionVector = new Roaring64Bitmap();
    private final PendingDeletesStore store;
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

    /**
     * Applies the pending deletes below {@code highWatermark} that are not applied yet. Returns the
     * keys whose superseded versions are in the lake, to look up in the position index.
     */
    List<ByteBuffer> applyCommittedDeletes(long highWatermark, long readableOffset)
            throws IOException {
        List<ByteBuffer> keysInLake = new ArrayList<>();
        // the lake snapshot already holds the pending deletes before its readable offset
        long from = Math.max(nextOffsetToApply, readableOffset);
        if (from < highWatermark) {
            PendingDeletesStore.PendingDeleteSink apply =
                    (offset, supersededVersionOffset, key) -> {
                        if (supersededVersionOffset >= readableOffset) {
                            logDeletionVector.addLong(supersededVersionOffset);
                        } else {
                            keysInLake.add(key.slice());
                        }
                    };
            try (PendingDeletesStore.Cursor cursor = store.cursor(from, highWatermark)) {
                boolean more;
                do {
                    more = cursor.next(READ_BATCH, apply);
                } while (more);
            }
        }
        nextOffsetToApply = Math.max(nextOffsetToApply, highWatermark);
        return keysInLake;
    }

    /**
     * Removes the pending deletes and the log deletion vector's offsets before a newer lake
     * snapshot's readable offset. The snapshot holds them.
     */
    void cleanupBefore(long readableOffset) throws IOException {
        store.deleteBelow(readableOffset);
        if (!logDeletionVector.isEmpty() && logDeletionVector.first() < readableOffset) {
            // starts at the first offset, to keep the range small
            Roaring64Bitmap below = new Roaring64Bitmap();
            below.addRange(logDeletionVector.first(), readableOffset);
            logDeletionVector.andNot(below);
        }
    }

    /** Clears the pending deletes, so they can be built again from the log. */
    void reset() throws IOException {
        logDeletionVector.clear();
        nextOffsetToApply = 0;
        store.reset();
    }

    @VisibleForTesting
    long[] logDeletionVector() {
        return logDeletionVector.toArray();
    }
}
