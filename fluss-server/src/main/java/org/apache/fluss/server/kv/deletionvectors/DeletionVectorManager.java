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
import org.apache.fluss.metadata.TableBucket;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 * The deletion vector state of a primary key bucket on its leader: the key changes handed over by
 * its write path, and its one list of pending deletes, kept in a local RocksDB. The RocksDB lives
 * in the KV tablet's directory, shares the KV tablet's block cache and write buffer manager, and
 * closes with the tablet.
 */
@Internal
public final class DeletionVectorManager implements Closeable {

    // the directory of the bucket's deletion vector state in its KV tablet's directory
    private static final String DIR_NAME = "deletion-vectors";

    private final ChangeHandOff handOff;
    private final PendingDeletesStore pendingDeletesStore;
    private final PendingDeletes pendingDeletes;

    private DeletionVectorManager(ChangeHandOff handOff, PendingDeletesStore pendingDeletesStore) {
        this.handOff = handOff;
        this.pendingDeletesStore = pendingDeletesStore;
        this.pendingDeletes = new PendingDeletes(pendingDeletesStore);
    }

    /**
     * Opens the deletion vector state of {@code tableBucket} in its KV tablet's directory, using
     * the KV tablet's block cache and write buffer manager if given.
     */
    public static DeletionVectorManager open(
            File kvTabletDir,
            TableBucket tableBucket,
            @Nullable Cache blockCache,
            @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        File dir = new File(kvTabletDir, DIR_NAME);
        PendingDeletesStore pendingDeletesStore =
                PendingDeletesStore.open(
                        new File(dir, "pending-deletes"), blockCache, writeBufferManager);
        return new DeletionVectorManager(
                new ChangeHandOff(tableBucket, ChangeHandOff.OVERFLOW_THRESHOLD),
                pendingDeletesStore);
    }

    /**
     * Hands over the key changes of a KV batch appended to the log, which moved the log end to
     * {@code logEnd}. {@code changes} may be empty. Never waits.
     *
     * @param changes the batch's changes in log order; the caller must not change the list
     *     afterwards
     */
    public void handOver(List<KeyChange> changes, long logEnd) {
        handOff.add(changes, logEnd);
    }

    /**
     * Reports that the changes of a batch appended to the log could not be handed over. They are
     * read from the log instead.
     */
    public void handOffFailed(Throwable cause) {
        handOff.fail(cause);
    }

    ChangeHandOff handOff() {
        return handOff;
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
