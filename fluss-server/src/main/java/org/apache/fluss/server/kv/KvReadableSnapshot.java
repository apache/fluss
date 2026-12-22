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

import org.apache.fluss.server.kv.rocksdb.RocksDBKv;

import javax.annotation.concurrent.ThreadSafe;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * A fixed RocksDB read point shared by the flush writer, the committed owner and active readers.
 */
@ThreadSafe
final class KvReadableSnapshot {
    private final long offset;
    private final long rowCount;
    private final RocksDBKv.ReadView readView;
    private final AtomicInteger references = new AtomicInteger(1);

    KvReadableSnapshot(long offset, long rowCount, RocksDBKv.ReadView readView) {
        this.offset = offset;
        this.rowCount = rowCount;
        this.readView = readView;
    }

    /** Exclusive changelog offset represented by this snapshot. */
    long offset() {
        return offset;
    }

    /** Borrow the view while retained. Call release() instead of closing the view directly. */
    RocksDBKv.ReadView view() {
        return readView;
    }

    /** Once the last reference is released, a reader cannot acquire the snapshot again. */
    boolean tryRetain() {
        int count;
        do {
            count = references.get();
            if (count == 0) {
                return false;
            }
        } while (!references.compareAndSet(count, count + 1));
        return true;
    }

    /** Only the last owner closes the native snapshot and its database lease. */
    void release() {
        if (references.decrementAndGet() == 0) {
            readView.close();
        }
    }

    long rowCount() {
        return rowCount;
    }
}
