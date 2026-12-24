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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.Scheduler;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * The deletion vectors of a primary key bucket on its leader. They hide the rows of a lake snapshot
 * and of the log after it that later changes supersede.
 *
 * <p>KV flushes write the pending deletes. Once the high watermark passes them, a background task
 * applies them to the deletion vectors. The local RocksDBs are in the KV tablet's directory and
 * close with the tablet.
 *
 * <p>TODO: a new leader's deletion vectors miss the changes before it, until #5303 rebuilds them.
 */
@Internal
@ThreadSafe
public final class DeletionVectorManager implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(DeletionVectorManager.class);

    // in the KV tablet's directory
    private static final String DIR_NAME = "deletion-vectors";

    @VisibleForTesting static final long RETRY_DELAY_MS = 1_000;

    private final TableBucket tableBucket;
    private final LongSupplier highWatermark;
    private final Scheduler scheduler;
    private final AtomicBoolean taskScheduled = new AtomicBoolean();

    private final PendingDeletesStore pendingDeletesStore;

    // KV flushes only write to its store, and don't take the lock
    private final PendingDeletes pendingDeletes;

    @GuardedBy("this")
    private final PositionIndex positionIndex;

    // the superseded rows of the lake snapshot, by data file
    @GuardedBy("this")
    private final Map<String, Roaring64Bitmap> lakeDeletionVectors = new HashMap<>();

    @GuardedBy("this")
    private boolean closed;

    private DeletionVectorManager(
            TableBucket tableBucket,
            PendingDeletesStore pendingDeletesStore,
            PositionIndex positionIndex,
            LongSupplier highWatermark,
            Scheduler scheduler) {
        this.tableBucket = tableBucket;
        this.pendingDeletesStore = pendingDeletesStore;
        this.pendingDeletes = new PendingDeletes(pendingDeletesStore);
        this.positionIndex = positionIndex;
        this.highWatermark = highWatermark;
        this.scheduler = scheduler;
    }

    /**
     * Opens the deletion vectors of a bucket on an empty lake, using the KV tablet's block cache
     * and write buffer manager if given.
     */
    public static DeletionVectorManager open(
            TableBucket tableBucket,
            File kvTabletDir,
            @Nullable Cache blockCache,
            @Nullable WriteBufferManager writeBufferManager,
            LongSupplier highWatermark,
            Scheduler scheduler)
            throws IOException {
        File dir = new File(kvTabletDir, DIR_NAME);
        PendingDeletesStore pendingDeletesStore =
                PendingDeletesStore.open(
                        new File(dir, "pending-deletes"), blockCache, writeBufferManager);
        try {
            return new DeletionVectorManager(
                    tableBucket,
                    pendingDeletesStore,
                    PositionIndex.open(
                            new File(dir, "position-index"), blockCache, writeBufferManager),
                    highWatermark,
                    scheduler);
        } catch (Throwable t) {
            IOUtils.closeQuietly(pendingDeletesStore);
            throw t;
        }
    }

    /**
     * Writes the pending deletes of the entries that a KV flush is about to write. Entries that
     * supersede no version, such as inserts, have none. A retried flush can write them again.
     *
     * @throws StorageBackpressureException if RocksDB would delay or stall the write; nothing is
     *     written
     */
    public void writePendingDeletes(List<KvEntry> entries) throws IOException {
        pendingDeletes.write(entries);
    }

    /** Schedules a task that applies the committed pending deletes, if none is scheduled yet. */
    public void requestApplyCommittedDeletes() {
        if (taskScheduled.compareAndSet(false, true)) {
            scheduleApplyTask(0);
        }
    }

    private void scheduleApplyTask(long delayMs) {
        scheduler.scheduleOnce("apply-committed-deletes", this::applyCommittedDeletes, delayMs);
    }

    private void applyCommittedDeletes() {
        try {
            applyNextBatch();
        } catch (Throwable t) {
            LOG.warn("Failed to apply pending deletes of {}, retrying.", tableBucket, t);
            // still scheduled, so that new commits don't retry it earlier
            scheduleApplyTask(RETRY_DELAY_MS);
            return;
        }
        // Reset before the check: a request that came until now scheduled no task, so the check
        // must see its change. A later one schedules a task itself.
        taskScheduled.set(false);
        // a task applies one batch, so that a bucket far behind shares the threads
        if (shouldApplyCommittedDeletes()) {
            requestApplyCommittedDeletes();
        }
    }

    private synchronized boolean shouldApplyCommittedDeletes() {
        return !closed && pendingDeletes.nextOffsetToApply() < highWatermark.getAsLong();
    }

    private synchronized void applyNextBatch() throws IOException {
        if (closed) {
            return;
        }
        PendingDeletes.Batch batch = pendingDeletes.readNextBatch(highWatermark.getAsLong());
        // the lookup can fail, so it comes before any change
        Map<String, Roaring64Bitmap> rowsInLake = positionIndex.lookup(batch.keysInLake);
        rowsInLake.forEach(
                (dataFile, rows) ->
                        lakeDeletionVectors
                                .computeIfAbsent(dataFile, file -> new Roaring64Bitmap())
                                .or(rows));
        // last, since it moves on to the next batch
        pendingDeletes.apply(batch);
    }

    /** Moves to the next lake snapshot and builds the deletion vectors again for it. */
    public synchronized void switchToSnapshot(long readableOffset, LocalBucketDelta indexDelta)
            throws IOException {
        if (closed) {
            return;
        }
        positionIndex.ingest(indexDelta);
        lakeDeletionVectors.clear();
        pendingDeletes.advanceReadableOffset(readableOffset);
        requestApplyCommittedDeletes();
    }

    @VisibleForTesting
    PendingDeletes pendingDeletes() {
        return pendingDeletes;
    }

    @VisibleForTesting
    PendingDeletesStore pendingDeletesStore() {
        return pendingDeletesStore;
    }

    @VisibleForTesting
    synchronized PositionIndex positionIndex() {
        return positionIndex;
    }

    @VisibleForTesting
    synchronized long[] logDeletionVector() {
        return pendingDeletes.logDeletionVector();
    }

    @VisibleForTesting
    synchronized Map<String, Roaring64Bitmap> lakeDeletionVectors() {
        return new HashMap<>(lakeDeletionVectors);
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        pendingDeletesStore.close();
        positionIndex.close();
    }
}
