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

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The pending deletes of a bucket since a lake snapshot's readable offset: the updates and deletes
 * each KV flush wrote, with the versions they superseded.
 *
 * <p>If a change supersedes a version at or after the readable offset, that version is still in the
 * log, and the log deletion vector hides it. If the superseded version is before the readable
 * offset, it is in the lake, and the change records its key; the key's position in the position
 * index goes into the lake deletion vector.
 *
 * <p>The pending deletes stay in log order in the bucket's RocksDB ({@link PendingDeletesStore})
 * until a newer lake snapshot holds them. Only the log deletion vector stays on the heap.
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
    // the offset below which every pending delete is applied
    private long appliedEnd = 0;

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
     * Applies the pending deletes below {@code highWatermark}. A superseded version at or after
     * {@code readableOffset} goes into the log deletion vector. An earlier one is in the lake, so
     * the change's key goes to {@code keysToDeleteFromLake}. Pending deletes before {@code
     * readableOffset} are in the lake snapshot already, and those below the end of the last apply
     * were applied already; both are skipped.
     */
    void applyUpTo(
            long highWatermark,
            long readableOffset,
            @Nullable Collection<ByteBuffer> keysToDeleteFromLake)
            throws IOException {
        long from = Math.max(appliedEnd, readableOffset);
        if (from < highWatermark) {
            PendingDeletesStore.PendingDeleteSink apply =
                    (offset, supersededVersionOffset, key) -> {
                        if (supersededVersionOffset >= readableOffset) {
                            logDeletionVector.addLong(supersededVersionOffset);
                        } else if (keysToDeleteFromLake != null) {
                            keysToDeleteFromLake.add(ByteBuffer.wrap(key));
                        }
                    };
            try (PendingDeletesStore.Cursor cursor = store.cursor(from, highWatermark)) {
                boolean more;
                do {
                    more = cursor.next(READ_BATCH, apply);
                } while (more);
            }
        }
        appliedEnd = Math.max(appliedEnd, highWatermark);
    }

    /**
     * Removes the pending deletes, and the offsets of the log deletion vector, before {@code
     * offset}, which a newer lake snapshot holds.
     */
    void retainFrom(long offset) throws IOException {
        store.deleteBelow(offset);
        if (!logDeletionVector.isEmpty() && logDeletionVector.first() < offset) {
            // from the first offset, so the range covers only offsets the lake snapshot moved over
            Roaring64Bitmap below = new Roaring64Bitmap();
            below.addRange(logDeletionVector.first(), offset);
            logDeletionVector.andNot(below);
        }
    }

    /** Drops the list, in the store and on the heap. It can then be built again from the log. */
    void drop() throws IOException {
        logDeletionVector.clear();
        appliedEnd = 0;
        store.reset();
    }

    @VisibleForTesting
    long[] logDeletionVector() {
        return logDeletionVector.toArray();
    }
}
