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
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 * The deletion vector state of a primary key bucket on its leader: the pending deletes that each KV
 * flush writes to a local RocksDB. The RocksDB lives in the KV tablet's directory, shares the KV
 * tablet's block cache and write buffer manager, and closes with the tablet.
 */
@Internal
public final class DeletionVectorManager implements Closeable {

    // the directory of the bucket's deletion vector state in its KV tablet's directory
    private static final String DIR_NAME = "deletion-vectors";

    private final PendingDeletesStore pendingDeletesStore;
    private final PendingDeletes pendingDeletes;

    private DeletionVectorManager(PendingDeletesStore pendingDeletesStore) {
        this.pendingDeletesStore = pendingDeletesStore;
        this.pendingDeletes = new PendingDeletes(pendingDeletesStore);
    }

    /**
     * Opens the deletion vector state of a bucket in its KV tablet's directory, using the KV
     * tablet's block cache and write buffer manager if given.
     */
    public static DeletionVectorManager open(
            File kvTabletDir,
            @Nullable Cache blockCache,
            @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        File dir = new File(kvTabletDir, DIR_NAME);
        return new DeletionVectorManager(
                PendingDeletesStore.open(
                        new File(dir, "pending-deletes"), blockCache, writeBufferManager));
    }

    /**
     * Writes the updates and deletes among {@code entries}, which a KV flush is about to write, to
     * the pending deletes, with the versions they supersede. Entries whose superseded version is
     * not tracked, such as inserts, are left out. Writing the same entries again, as a retried
     * flush does, changes nothing.
     *
     * @throws StorageBackpressureException if RocksDB would delay or stall the write; nothing is
     *     written, and the flush is retried
     */
    public void writePendingDeletes(List<KvEntry> entries) throws IOException {
        pendingDeletes.write(entries);
    }

    PendingDeletes pendingDeletes() {
        return pendingDeletes;
    }

    PendingDeletesStore pendingDeletesStore() {
        return pendingDeletesStore;
    }

    /** Closes the RocksDB; repeated calls do nothing. */
    @Override
    public void close() {
        pendingDeletesStore.close();
    }
}
