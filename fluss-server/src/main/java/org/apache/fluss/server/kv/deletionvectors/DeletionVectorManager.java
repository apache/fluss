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
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.deletionvectors.PendingDeletesRebuilder.ChangeReader;
import org.apache.fluss.server.kv.deletionvectors.PositionIndex.CheckpointWriter;
import org.apache.fluss.server.kv.deletionvectors.PositionIndexLoader.LoadedSnapshot;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.Scheduler;
import org.apache.fluss.utils.function.ThrowingRunnable;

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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The deletion vectors of a primary key bucket on its leader. They hide the rows of a lake snapshot
 * and of the log after it that later changes supersede.
 *
 * <p>KV flushes write the pending deletes. Once the high watermark passes them, a background task
 * applies them to the deletion vectors. Other tasks load each new lake snapshot, write checkpoints
 * of the position index for the next leader, and rebuild the pending deletes from the log after a
 * leader change. The local RocksDBs are in the KV tablet's directory and close with the tablet.
 */
@Internal
@ThreadSafe
public final class DeletionVectorManager implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(DeletionVectorManager.class);

    // in the KV tablet's directory
    private static final String DIR_NAME = "deletion-vectors";

    @VisibleForTesting static final long RETRY_DELAY_MS = 1_000;

    // of loads and rebuilds
    private static final ExponentialBackoff RETRY_BACKOFF =
            new ExponentialBackoff(1_000, 2, 30_000, 0.2);

    private final TableBucket tableBucket;
    private final LongSupplier highWatermark;
    private final DeletionVectorSchedulers schedulers;
    private final AtomicBoolean applyScheduled = new AtomicBoolean();

    private final PositionIndexLoader positionIndexLoader;
    private final File kvTabletDir;
    // the requests since the last load; a load task is scheduled or running unless it's 0
    private final AtomicInteger loadRequests = new AtomicInteger();

    private final PendingDeletesStore pendingDeletesStore;

    // KV flushes only write to its store, and don't take the lock
    private final PendingDeletes pendingDeletes;
    private final PendingDeletesRebuilder pendingDeletesRebuilder;

    @GuardedBy("this")
    private final PositionIndex positionIndex;

    // the superseded rows of the lake snapshot, by data file
    @GuardedBy("this")
    private final Map<String, Roaring64Bitmap> lakeDeletionVectors = new HashMap<>();

    // -1 for the empty lake
    @GuardedBy("this")
    private long lakeSnapshotId = -1;

    // the registered lake snapshots before the current one
    @GuardedBy("this")
    private Set<Long> olderSnapshotIds = Collections.emptySet();

    // of the lake snapshot, null for the empty lake
    @GuardedBy("this")
    @Nullable
    private RegisteredIndexDelta registeredDelta;

    @GuardedBy("this")
    private boolean checkpointScheduled;

    // the furthest end offset the deletion vectors have reached
    @GuardedBy("this")
    private volatile long publishedEndOffset;

    // the end of the log when this leader took over, which reads must reach
    @GuardedBy("this")
    private long readBarrierOffset;

    private volatile Runnable batchAppliedListener = () -> {};

    private volatile ChangeReader changeReader;

    // the changes before it have no pending deletes until they are rebuilt; 0 if all have
    @GuardedBy("this")
    private long rebuildEndOffset;

    @GuardedBy("this")
    private boolean rebuildScheduled;

    @GuardedBy("this")
    private boolean closed;

    private DeletionVectorManager(
            TableBucket tableBucket,
            PendingDeletesStore pendingDeletesStore,
            PositionIndex positionIndex,
            LongSupplier highWatermark,
            DeletionVectorSchedulers schedulers,
            PositionIndexLoader positionIndexLoader,
            File kvTabletDir) {
        this.tableBucket = tableBucket;
        this.pendingDeletesStore = pendingDeletesStore;
        this.pendingDeletes = new PendingDeletes(pendingDeletesStore);
        this.pendingDeletesRebuilder = new PendingDeletesRebuilder(pendingDeletesStore);
        this.positionIndex = positionIndex;
        this.highWatermark = highWatermark;
        this.schedulers = schedulers;
        this.positionIndexLoader = positionIndexLoader;
        this.kvTabletDir = kvTabletDir;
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
            DeletionVectorSchedulers schedulers,
            PositionIndexLoader positionIndexLoader)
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
                    schedulers,
                    positionIndexLoader,
                    kvTabletDir);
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
        if (applyScheduled.compareAndSet(false, true)) {
            scheduleApplyTask(0);
        }
    }

    private void scheduleApplyTask(long delayMs) {
        schedulers.applyScheduler.scheduleOnce(
                "apply-committed-deletes", this::applyCommittedDeletes, delayMs);
    }

    private void applyCommittedDeletes() {
        try {
            applyNextBatch();
            batchAppliedListener.run();
        } catch (Throwable t) {
            LOG.warn("Failed to apply pending deletes of {}, retrying.", tableBucket, t);
            // still scheduled, so that new commits don't retry it earlier
            scheduleApplyTask(RETRY_DELAY_MS);
            return;
        }
        // Reset before the check: a request that came until now scheduled no task, so the check
        // must see its change. A later one schedules a task itself.
        applyScheduled.set(false);
        // a task applies one batch, so that a bucket far behind shares the threads
        if (shouldApplyCommittedDeletes()) {
            requestApplyCommittedDeletes();
        }
    }

    private synchronized boolean shouldApplyCommittedDeletes() {
        return !closed
                && !needsRebuild()
                && pendingDeletes.nextOffsetToApply() < highWatermark.getAsLong();
    }

    private synchronized void applyNextBatch() throws IOException {
        if (closed || needsRebuild()) {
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
        publishedEndOffset = Math.max(publishedEndOffset, pendingDeletes.nextOffsetToApply());
    }

    /** Schedules a task that loads the latest lake snapshot, if none is scheduled yet. */
    public void requestLoadLatestSnapshot() {
        if (loadRequests.getAndIncrement() == 0) {
            scheduleLoadTask();
        }
    }

    private void scheduleLoadTask() {
        scheduleWithRetries(
                schedulers.loadScheduler, "load-latest-snapshot", this::loadLatestSnapshot, 0, 0);
    }

    private void loadLatestSnapshot() throws Exception {
        int requests = loadRequests.get();
        loadAndSwitchToLatestSnapshot();
        requestRebuildPendingDeletes();
        // the load can have missed the snapshot of a request that came meanwhile
        if (!loadRequests.compareAndSet(requests, 0)) {
            scheduleLoadTask();
        }
    }

    private void loadAndSwitchToLatestSnapshot() throws Exception {
        long currentSnapshotId;
        synchronized (this) {
            if (closed) {
                return;
            }
            currentSnapshotId = lakeSnapshotId;
        }
        File tempDir = newTempDir();
        try {
            // reads remote files, so without the lock
            LoadedSnapshot latest =
                    positionIndexLoader.loadLatestSnapshot(currentSnapshotId, tempDir);
            if (latest != null) {
                switchToSnapshot(latest);
            }
        } finally {
            FileUtils.deleteDirectoryQuietly(tempDir);
        }
    }

    /** Moves to a later lake snapshot and builds the deletion vectors again for it. */
    private synchronized void switchToSnapshot(LoadedSnapshot snapshot) throws IOException {
        if (closed) {
            return;
        }
        // ZooKeeper can return an earlier snapshot, whose pending deletes are gone
        checkState(
                snapshot.readableOffset >= pendingDeletes.readableOffset(),
                "Lake snapshot %s ends at offset %s, before the current one at %s.",
                snapshot.registeredDelta.getSnapshotId(),
                snapshot.readableOffset,
                pendingDeletes.readableOffset());
        positionIndex.ingest(snapshot.checkpoint, snapshot.deltas);
        registeredDelta = snapshot.registeredDelta;
        lakeSnapshotId = registeredDelta.getSnapshotId();
        olderSnapshotIds = snapshot.olderSnapshotIds;
        lakeDeletionVectors.clear();
        pendingDeletes.advanceReadableOffset(snapshot.readableOffset);
        requestApplyCommittedDeletes();
        if (!checkpointScheduled && positionIndex.needsCheckpoint()) {
            checkpointScheduled = true;
            schedulers.checkpointScheduler.scheduleOnce("write-checkpoint", this::writeCheckpoint);
        }
    }

    private void writeCheckpoint() {
        File tempDir = newTempDir();
        try {
            writeCheckpointOfCurrentSnapshot(tempDir);
        } catch (Throwable t) {
            if (!isClosed()) {
                LOG.warn(
                        "Failed to write a checkpoint of the position index of {}, retrying after"
                                + " the next lake snapshot.",
                        tableBucket,
                        t);
            }
        } finally {
            FileUtils.deleteDirectoryQuietly(tempDir);
            synchronized (this) {
                checkpointScheduled = false;
            }
        }
    }

    private void writeCheckpointOfCurrentSnapshot(File tempDir) throws IOException {
        long startTimeMs = System.currentTimeMillis();
        RegisteredIndexDelta checkpointedDelta;
        CheckpointWriter writer;
        synchronized (this) {
            if (closed) {
                return;
            }
            checkpointedDelta = registeredDelta;
            writer = positionIndex.newCheckpointWriter();
        }
        File localIndexSst;
        try {
            localIndexSst = writer.writeSst(tempDir);
        } finally {
            // before the upload, which a close of the bucket must not wait for
            writer.close();
        }
        positionIndexLoader
                .store()
                .writeCheckpoint(
                        checkpointedDelta, tableBucket, localIndexSst, writer.dataFileNamesById);
        synchronized (this) {
            positionIndex.completeCheckpoint(writer);
        }
        LOG.info(
                "Wrote a checkpoint of the position index of {} at lake snapshot {} in {} ms.",
                tableBucket,
                checkpointedDelta.getSnapshotId(),
                System.currentTimeMillis() - startTimeMs);
    }

    /**
     * Returns a temporary directory next to the KV tablet's, so that a running task doesn't fail
     * the deletion of the tablet. After a crash, the restart finds it by the shared name prefix.
     */
    private File newTempDir() {
        return new File(kvTabletDir.getPath() + "." + UUID.randomUUID());
    }

    /** Sets the reader of the log for a rebuild. Must be called before the first load. */
    public void setChangeReader(ChangeReader changeReader) {
        this.changeReader = changeReader;
    }

    /**
     * Marks that the changes before {@code endOffset} have no pending deletes yet. Nothing is
     * applied until they are rebuilt, which starts after the next load, as only the changes after
     * the latest lake snapshot need them.
     */
    public synchronized void markNeedsRebuild(long endOffset) {
        rebuildEndOffset = endOffset;
    }

    @GuardedBy("this")
    private boolean needsRebuild() {
        return pendingDeletes.readableOffset() < rebuildEndOffset;
    }

    private synchronized void requestRebuildPendingDeletes() {
        if (!closed && !rebuildScheduled && needsRebuild()) {
            rebuildScheduled = true;
            scheduleWithRetries(
                    schedulers.rebuildScheduler,
                    "rebuild-pending-deletes",
                    this::rebuildPendingDeletes,
                    0,
                    0);
        }
    }

    private void rebuildPendingDeletes() throws Exception {
        long startOffset;
        long endOffset;
        synchronized (this) {
            if (closed || !needsRebuild()) {
                return;
            }
            startOffset = pendingDeletes.readableOffset();
            endOffset = rebuildEndOffset;
        }
        long startTimeMs = System.currentTimeMillis();
        long rebuilt;
        File tempDir = newTempDir();
        try {
            // without the lock, so a load can move on to a newer lake snapshot meanwhile
            rebuilt =
                    pendingDeletesRebuilder.rebuild(changeReader, startOffset, endOffset, tempDir);
        } finally {
            FileUtils.deleteDirectoryQuietly(tempDir);
        }
        LOG.info(
                "Rebuilt {} pending deletes of {} from log offsets [{}, {}) in {} ms.",
                rebuilt,
                tableBucket,
                startOffset,
                endOffset,
                System.currentTimeMillis() - startTimeMs);
        synchronized (this) {
            rebuildEndOffset = 0;
        }
        requestApplyCommittedDeletes();
    }

    /** Runs the task after {@code delayMs}, and again after a growing delay while it fails. */
    private void scheduleWithRetries(
            Scheduler scheduler,
            String taskName,
            ThrowingRunnable<Exception> task,
            int failedAttempts,
            long delayMs) {
        scheduler.scheduleOnce(
                taskName,
                () -> {
                    try {
                        task.run();
                    } catch (Throwable t) {
                        if (isClosed()) {
                            return;
                        }
                        long retryDelayMs = RETRY_BACKOFF.backoff(failedAttempts);
                        LOG.warn(
                                "Task {} of {} failed, retrying in {} ms.",
                                taskName,
                                tableBucket,
                                retryDelayMs,
                                t);
                        scheduleWithRetries(
                                scheduler, taskName, task, failedAttempts + 1, retryDelayMs);
                    }
                },
                delayMs);
    }

    /** Refuses reads until they cover the changes before {@code readBarrierOffset}. */
    public synchronized void setReadBarrierOffset(long readBarrierOffset) {
        this.readBarrierOffset = readBarrierOffset;
    }

    /** Returns whether an acks=all write that ends at {@code requiredOffset} is in every read. */
    public boolean canAcknowledge(long requiredOffset) {
        // without the lock, which a batch holds during its lookups
        return publishedEndOffset >= requiredOffset;
    }

    public void setBatchAppliedListener(Runnable batchAppliedListener) {
        this.batchAppliedListener = batchAppliedListener;
    }

    /**
     * Returns a copy of the deletion vectors up to the last applied change.
     *
     * @param requestedSnapshotId the lake snapshot they must be on, or null for any
     * @throws DeletionVectorsNotReadyException if they can't be read yet
     * @throws StaleSnapshotException if they are on a newer lake snapshot
     */
    public synchronized BucketDeletionVectors getDeletionVectors(
            @Nullable Long requestedSnapshotId) {
        if (closed) {
            throw new NotLeaderOrFollowerException(
                    String.format("Bucket %s is no longer led by this server.", tableBucket));
        }
        if (requestedSnapshotId != null && requestedSnapshotId != lakeSnapshotId) {
            if (requestedSnapshotId == -1 || olderSnapshotIds.contains(requestedSnapshotId)) {
                throw new StaleSnapshotException(
                        String.format(
                                "The deletion vectors of bucket %s are on lake snapshot %s, which is"
                                        + " newer than the requested %s.",
                                tableBucket, lakeSnapshotId, requestedSnapshotId));
            }
            requestLoadLatestSnapshot();
            throw new DeletionVectorsNotReadyException(
                    String.format(
                            "The deletion vectors of bucket %s are on lake snapshot %s, not on %s.",
                            tableBucket, lakeSnapshotId, requestedSnapshotId));
        }
        long appliedEndOffset = pendingDeletes.nextOffsetToApply();
        long requiredEndOffset = Math.max(readBarrierOffset, publishedEndOffset);
        if (appliedEndOffset < requiredEndOffset) {
            throw new DeletionVectorsNotReadyException(
                    String.format(
                            "The deletion vectors of bucket %s on lake snapshot %s are at offset %s,"
                                    + " but reads must reach %s.",
                            tableBucket, lakeSnapshotId, appliedEndOffset, requiredEndOffset));
        }
        Map<String, Roaring64Bitmap> copiedLakeDeletionVectors = new HashMap<>();
        lakeDeletionVectors.forEach(
                (dataFile, rows) -> copiedLakeDeletionVectors.put(dataFile, rows.clone()));
        return new BucketDeletionVectors(
                lakeSnapshotId,
                pendingDeletes.readableOffset(),
                appliedEndOffset,
                pendingDeletes.logDeletionVector().clone(),
                copiedLakeDeletionVectors);
    }

    private synchronized boolean isClosed() {
        return closed;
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

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        pendingDeletesRebuilder.close();
        pendingDeletesStore.close();
        positionIndex.close();
    }
}
