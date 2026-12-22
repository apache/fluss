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

package org.apache.fluss.server.kv;

import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.entity.PutKvResultForBucket.RowResults;
import org.apache.fluss.rpc.protocol.ReturnMode;
import org.apache.fluss.rpc.protocol.WriteStatus;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Collects one outcome per user mutation, snapshotting reusable rows in input order. */
final class KvRowResultCollector {
    private static final ValueEncoder PLAIN_ENCODER = ValueEncoder.forLayout(KvValueLayout.PLAIN);

    private final int[] statuses;
    private final @Nullable byte[][] oldRows;
    private final @Nullable byte[][] newRows;
    private int size;

    private KvRowResultCollector(ReturnMode mode, int count) {
        checkArgument(count >= 0, "KV record count must be non-negative, but was %s", count);
        statuses = new int[count];
        oldRows = mode.includesOldRow() ? new byte[count][] : null;
        newRows = mode.includesNewRow() ? new byte[count][] : null;
    }

    /** Allocates only the requested data. */
    static @Nullable KvRowResultCollector create(ReturnMode mode, int count) {
        return mode == ReturnMode.NONE ? null : new KvRowResultCollector(mode, count);
    }

    boolean requiresRow() {
        return oldRows != null || newRows != null;
    }

    /** Records the status and snapshots the requested row images in plain layout. */
    void add(WriteStatus status, @Nullable BinaryValue before, @Nullable BinaryValue after) {
        add(status, before, after, null);
    }

    /** Reuses the encoded after image if it contains the full row in plain layout. */
    void add(
            WriteStatus status,
            @Nullable BinaryValue before,
            @Nullable BinaryValue after,
            @Nullable byte[] encodedAfter) {
        statuses[size] = checkNotNull(status, "status must not be null").value();
        if (oldRows != null && before != null) {
            oldRows[size] = PLAIN_ENCODER.encodeValue(before);
        }
        if (newRows != null) {
            if (encodedAfter != null) {
                newRows[size] = encodedAfter;
            } else if (after != null) {
                newRows[size] = PLAIN_ENCODER.encodeValue(after);
            }
        }
        size++;
    }

    /** Discards speculative outcomes when the WAL identifies a duplicate retry. */
    void discard() {
        size = 0;
    }

    /** Transfers array ownership to the result, or returns null for empty or duplicate writes. */
    @Nullable
    RowResults toRowResults() {
        if (size == 0) {
            return null;
        }
        checkState(
                size == statuses.length,
                "Expected %s row results, but collected %s",
                statuses.length,
                size);
        return new RowResults(statuses, oldRows, newRows);
    }
}
