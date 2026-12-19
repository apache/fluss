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

import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The pending deletes of a bucket since a lake snapshot's readable offset: the changes still
 * waiting for the high watermark, and the updates and deletes below it, with the versions they
 * superseded.
 *
 * <p>If a change supersedes a version at or after the readable offset, that version is dead and the
 * log mask hides it. If the superseded version is before the readable offset, it is in the lake,
 * and the change records its key; the key's position in the index masks the lake row. So applying a
 * change reads nothing.
 *
 * <p>The applied updates and deletes stay in log order in the bucket's RocksDB ({@link
 * PendingDeletesStore}) until a newer lake snapshot holds them. Only the waiting changes and the
 * dead versions stay on the heap. A bucket has one list, which owns its store.
 */
@NotThreadSafe
final class PendingDeletes {

    /** An applied update or delete, with the version it supersedes. */
    static final class Pending {
        final long offset;
        // the superseded version, or -1 if there is none or it is unknown
        final long superseded;
        final byte[] key;

        Pending(long offset, long superseded, byte[] key) {
            this.offset = offset;
            this.superseded = superseded;
            this.key = key;
        }
    }

    // pending changes per RocksDB write batch
    static final int WRITE_BATCH = 4096;

    // the superseded versions at or after the readable offset
    private final Roaring64Bitmap deadVersions = new Roaring64Bitmap();
    private final ArrayDeque<KeyChange> waiting = new ArrayDeque<>();
    private final PendingDeletesStore store;
    // the record offset of the last change applied; changes arrive in log order
    private long lastApplied = -1;

    PendingDeletes(PendingDeletesStore store) {
        this.store = store;
    }

    /** Adds changes handed over by the write path, in log order, to wait for the high watermark. */
    void enqueue(List<KeyChange> changes) {
        waiting.addAll(changes);
    }

    /**
     * Applies the waiting changes below {@code hw}. A superseded version at or after {@code
     * readableOffset} becomes dead. An earlier one is in the lake, so the change's key goes to
     * {@code lakeKeys}. Changes before {@code readableOffset} are already in the lake snapshot, and
     * changes at or before the last applied one were applied already; both are skipped.
     */
    void applyUpTo(long hw, long readableOffset, @Nullable Collection<ByteBuffer> lakeKeys)
            throws IOException {
        List<Pending> run = new ArrayList<>();
        while (!waiting.isEmpty() && waiting.peekFirst().getRecordOffset() < hw) {
            KeyChange change = waiting.pollFirst();
            long offset = change.getRecordOffset();
            if (offset < readableOffset || offset <= lastApplied) {
                continue;
            }
            lastApplied = offset;
            if (change.isInsert()) {
                continue;
            }
            long superseded = change.getSupersededVersionOffset();
            run.add(new Pending(offset, superseded, change.getKey()));
            if (run.size() >= WRITE_BATCH) {
                write(run);
                run.clear();
            }
            if (superseded >= readableOffset) {
                deadVersions.addLong(superseded);
            } else if (lakeKeys != null) {
                lakeKeys.add(ByteBuffer.wrap(change.getKey()));
            }
        }
        write(run);
    }

    private void write(List<Pending> run) throws IOException {
        if (!run.isEmpty()) {
            store.write(run);
        }
    }

    /**
     * Removes the pending changes and dead versions before {@code offset}, which a newer lake
     * snapshot holds.
     */
    void retainFrom(long offset) throws IOException {
        store.deleteBelow(offset);
        if (!deadVersions.isEmpty() && deadVersions.first() < offset) {
            // The range starts at the first dead version, which is at or after the readable
            // offset, so its size follows the offsets the lake snapshot moved over, not their
            // value.
            Roaring64Bitmap below = new Roaring64Bitmap();
            below.addRange(deadVersions.first(), offset);
            deadVersions.andNot(below);
        }
    }

    /** Drops the list, in the store and on the heap. It can then be built again from the log. */
    void drop() throws IOException {
        waiting.clear();
        deadVersions.clear();
        lastApplied = -1;
        store.reset();
    }

    @VisibleForTesting
    long[] deadVersions() {
        return deadVersions.toArray();
    }
}
