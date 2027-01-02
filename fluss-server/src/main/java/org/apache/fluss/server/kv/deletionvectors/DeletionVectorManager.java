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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.deletionvectors.PositionIndex.PendingCheckpoint;
import org.apache.fluss.server.kv.deletionvectors.PositionIndexLoader.LoadedSnapshot;
import org.apache.fluss.server.kv.deletionvectors.PositionIndexLoader.SnapshotMetadata;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.roaringbitmap.longlong.Roaring64NavigableMap;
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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The deletion vectors of a primary key bucket on its leader. They hide the rows of a lake snapshot
 * and of the log after it that later changes supersede.
 *
 * <p>KV flushes write the pending deletes. Once the high watermark passes them, a background task
 * applies them to the deletion vectors. Other tasks load new lake snapshots, write checkpoints of
 * the position index and rebuild the pending deletes after a leader change. The local RocksDBs are
 * in the KV tablet's directory and close with the tablet.
 */
@Internal
@ThreadSafe
public final class DeletionVectorManager implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(DeletionVectorManager.class);

    // in the KV tablet's directory
    private static final String DIR_NAME = "deletion-vectors";

    private final TableBucket tableBucket;
    private final LongSupplier highWatermark;
    private final DeletionVectorScheduler scheduler;
    private final AtomicBoolean applyScheduled = new AtomicBoolean();

    private final PositionIndexLoader positionIndexLoader;
    private final File kvTabletDir;
    // a load is scheduled or running unless it's 0
    private final AtomicInteger pendingLoadRequests = new AtomicInteger();

    private final PendingDeletesStore pendingDeletesStore;

    // KV flushes only write to its store, and don't take the lock
    private final PendingDeletes pendingDeletes;
    private final PendingDeletesRebuilder pendingDeletesRebuilder;

    @GuardedBy("this")
    private final PositionIndex positionIndex;

    // the committed pending deletes are applied to it; a snapshot switch starts a new one
    @GuardedBy("this")
    private DeletionVectorState workingState = new DeletionVectorState(EMPTY_LAKE, 0);

    // what reads get: the working state, or the previous one until a new one has caught up
    @GuardedBy("this")
    private DeletionVectorState publishedState = workingState;

    @GuardedBy("this")
    private volatile long publishedEndOffset;

    // of the working state, null for the empty lake
    @GuardedBy("this")
    @Nullable
    private SnapshotMetadata currentSnapshot;

    @GuardedBy("this")
    private boolean checkpointScheduled;

    // the end of the log when this leader took over, which reads must reach
    @GuardedBy("this")
    private long readBarrierOffset;

    private volatile Runnable batchAppliedListener = () -> {};

    // 0 if there is nothing to rebuild
    @GuardedBy("this")
    private long rebuildEndOffset;

    // Each manager initiates at most one rebuild during its lifetime. Failed attempts are retried
    // by the scheduler.
    @GuardedBy("this")
    private boolean rebuildStarted;

    @GuardedBy("this")
    private boolean closed;

    private DeletionVectorManager(
            TableBucket tableBucket,
            PendingDeletesStore pendingDeletesStore,
            PositionIndex positionIndex,
            LongSupplier highWatermark,
            DeletionVectorScheduler scheduler,
            PositionIndexLoader positionIndexLoader,
            PendingDeletesRebuilder pendingDeletesRebuilder,
            File kvTabletDir) {
        this.tableBucket = tableBucket;
        this.pendingDeletesStore = pendingDeletesStore;
        this.pendingDeletes = new PendingDeletes(pendingDeletesStore);
        this.positionIndex = positionIndex;
        this.highWatermark = highWatermark;
        this.scheduler = scheduler;
        this.positionIndexLoader = positionIndexLoader;
        this.pendingDeletesRebuilder = pendingDeletesRebuilder;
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
            DeletionVectorScheduler scheduler,
            PositionIndexLoader positionIndexLoader,
            PendingDeletesRebuilder pendingDeletesRebuilder)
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
                    scheduler,
                    positionIndexLoader,
                    pendingDeletesRebuilder,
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
            scheduler.scheduleApplyPendingDeletes(this);
        }
    }

    /** Applies one batch, so that a bucket far behind shares the threads. */
    void applyCommittedDeletes() throws IOException {
        // stays scheduled if it fails, so that new commits don't retry it earlier
        applyNextBatch();
        batchAppliedListener.run();
        // Reset before the check: a request that came until now scheduled no task, so the check
        // must see its change. A later one schedules a task itself.
        applyScheduled.set(false);
        if (shouldApplyCommittedDeletes()) {
            requestApplyCommittedDeletes();
        }
    }

    private synchronized boolean shouldApplyCommittedDeletes() {
        return !closed && !needsRebuild() && workingState.endOffset < highWatermark.getAsLong();
    }

    @VisibleForTesting
    synchronized void applyNextBatch() throws IOException {
        if (closed || needsRebuild()) {
            return;
        }
        PendingDeletes.Batch batch =
                pendingDeletes.readBatch(
                        workingState.endOffset,
                        highWatermark.getAsLong(),
                        workingState.readableOffset);
        // the lookup can fail, so it comes before any change
        Map<String, Roaring64NavigableMap> rowsInLake = positionIndex.lookup(batch.keysInLake);
        workingState.apply(batch, rowsInLake);
        maybePublishWorkingState();
    }

    /** Publishes the working state, unless reads already cover more changes. */
    @GuardedBy("this")
    private void maybePublishWorkingState() {
        if (workingState.endOffset >= publishedState.endOffset) {
            publishedState = workingState;
            publishedEndOffset = publishedState.endOffset;
        }
    }

    /** Schedules a task that loads the latest lake snapshot, if none is scheduled yet. */
    public void requestLoadLatestSnapshot() {
        if (pendingLoadRequests.getAndIncrement() == 0) {
            scheduler.scheduleLoadLakeSnapshot(this);
        }
    }

    void loadLatestSnapshot() throws Exception {
        int requestsToProcess = pendingLoadRequests.get();
        loadAndSwitchToLatestSnapshot();
        requestRebuildPendingDeletes();
        // a request that came during the load can be for a later snapshot
        if (pendingLoadRequests.addAndGet(-requestsToProcess) > 0) {
            scheduler.scheduleLoadLakeSnapshot(this);
        }
    }

    private void loadAndSwitchToLatestSnapshot() throws Exception {
        long currentSnapshotId;
        synchronized (this) {
            if (closed) {
                return;
            }
            currentSnapshotId = workingState.lakeSnapshotId;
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
        validateSnapshot(snapshot);
        if (snapshot.initial) {
            positionIndex.initialize(snapshot.checkpoint, snapshot.deltas);
        } else {
            positionIndex.ingest(snapshot.deltas);
        }
        currentSnapshot = snapshot.metadata;
        workingState =
                new DeletionVectorState(
                        currentSnapshot.registeredDelta.getSnapshotId(),
                        snapshot.lakeSnapshotEndOffset);
        maybePublishWorkingState();
        pendingDeletes.cleanupBefore(snapshot.lakeSnapshotEndOffset);
        requestApplyCommittedDeletes();
        maybeScheduleCheckpoint();
    }

    /** ZooKeeper can return an earlier snapshot, whose pending deletes are gone. */
    @GuardedBy("this")
    private void validateSnapshot(LoadedSnapshot snapshot) {
        checkState(
                snapshot.lakeSnapshotEndOffset >= workingState.readableOffset,
                "Lake snapshot %s ends at offset %s, before the current one at %s.",
                snapshot.metadata.registeredDelta.getSnapshotId(),
                snapshot.lakeSnapshotEndOffset,
                workingState.readableOffset);
    }

    @GuardedBy("this")
    private void maybeScheduleCheckpoint() {
        if (!checkpointScheduled && positionIndex.needsCheckpoint()) {
            checkpointScheduled = true;
            scheduler.schedulePositionIndexCheckpoint(this);
        }
    }

    void writeCheckpoint() {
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
        PendingCheckpoint checkpoint;
        IndexCheckpoint previousCheckpoint;
        synchronized (this) {
            if (closed) {
                return;
            }
            checkpointedDelta = currentSnapshot.registeredDelta;
            checkpoint = positionIndex.createCheckpoint(tempDir);
            // Cleared even if this checkpoint fails, as it can still have been stored and use these
            // SSTs.
            previousCheckpoint = positionIndex.getAndClearPreviousCheckpoint();
        }
        // writes remote files, so without the lock
        IndexCheckpoint storedCheckpoint =
                positionIndexLoader
                        .store()
                        .writeCheckpoint(
                                checkpointedDelta,
                                tableBucket,
                                checkpoint.localCheckpoint,
                                previousCheckpoint);
        if (storedCheckpoint == null) {
            // It can be incomplete, so the next lake snapshot writes another one.
            LOG.info(
                    "There is already a checkpoint of the position index of {} at lake snapshot {}.",
                    tableBucket,
                    checkpointedDelta.getSnapshotId());
            return;
        }
        synchronized (this) {
            if (closed) {
                // stored too late for close() to retire it
                scheduler.scheduleRetireCheckpoint(this, storedCheckpoint);
            } else {
                positionIndex.completeCheckpoint(checkpoint, storedCheckpoint);
            }
        }
        LOG.info(
                "Wrote a checkpoint of the position index of {} at lake snapshot {} in {} ms.",
                tableBucket,
                checkpointedDelta.getSnapshotId(),
                System.currentTimeMillis() - startTimeMs);
    }

    void retireCheckpoint(IndexCheckpoint checkpoint) {
        positionIndexLoader.store().retireCheckpoint(checkpoint);
    }

    /**
     * Returns a directory next to the KV tablet's, so that a running task doesn't fail the deletion
     * of the tablet. A restart after a crash finds it by the shared name prefix.
     */
    private File newTempDir() {
        return new File(kvTabletDir.getPath() + "." + UUID.randomUUID());
    }

    /**
     * Marks that the changes before {@code endOffset} have no pending deletes yet. They are rebuilt
     * after the next load, for the changes that the lake snapshot misses. Until then, nothing is
     * applied.
     */
    public synchronized void markNeedsRebuild(long endOffset) {
        rebuildEndOffset = endOffset;
    }

    @GuardedBy("this")
    private boolean needsRebuild() {
        return workingState.readableOffset < rebuildEndOffset;
    }

    private synchronized void requestRebuildPendingDeletes() {
        if (!closed && !rebuildStarted && needsRebuild()) {
            rebuildStarted = true;
            scheduler.scheduleRebuildPendingDeletes(this);
        }
    }

    void rebuildPendingDeletes() throws Exception {
        long startOffset;
        long endOffset;
        synchronized (this) {
            if (closed || !needsRebuild()) {
                return;
            }
            startOffset = workingState.readableOffset;
            endOffset = rebuildEndOffset;
        }
        long startTimeMs = System.currentTimeMillis();
        long rebuilt;
        File tempDir = newTempDir();
        try {
            // without the lock, so a load can move on to a newer lake snapshot meanwhile
            rebuilt =
                    pendingDeletesRebuilder.rebuild(
                            pendingDeletesStore, startOffset, endOffset, tempDir);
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
     * Returns a copy of the published deletion vectors. During a snapshot switch, these are the
     * previous ones until the new ones have caught up.
     *
     * @param requestedSnapshotId the lake snapshot they must be on, or null for any
     * @throws DeletionVectorsNotReadyException if they can't be read yet
     * @throws StaleSnapshotException if a newer lake snapshot has replaced the requested one
     */
    public synchronized BucketDeletionVectors getDeletionVectors(
            @Nullable Long requestedSnapshotId) {
        if (closed) {
            throw new NotLeaderOrFollowerException(
                    String.format("Bucket %s is no longer led by this server.", tableBucket));
        }
        if (requestedSnapshotId != null) {
            validateRequestedSnapshot(requestedSnapshotId);
        }
        if (publishedState.endOffset < readBarrierOffset) {
            throw new DeletionVectorsNotReadyException(
                    String.format(
                            "The deletion vectors of bucket %s on lake snapshot %s are at offset %s,"
                                    + " but reads must reach %s.",
                            tableBucket,
                            publishedState.lakeSnapshotId,
                            publishedState.endOffset,
                            readBarrierOffset));
        }
        return publishedState.copy();
    }

    @GuardedBy("this")
    private void validateRequestedSnapshot(long requestedSnapshotId) {
        if (requestedSnapshotId == publishedState.lakeSnapshotId) {
            return;
        }
        if (currentSnapshot != null && currentSnapshot.isKnownOlderSnapshot(requestedSnapshotId)) {
            throw new StaleSnapshotException(
                    String.format(
                            "The leader of bucket %s is on lake snapshot %s, which is newer than the"
                                    + " requested %s.",
                            tableBucket, workingState.lakeSnapshotId, requestedSnapshotId));
        }
        if (requestedSnapshotId != workingState.lakeSnapshotId) {
            requestLoadLatestSnapshot();
        }
        throw new DeletionVectorsNotReadyException(
                String.format(
                        "The deletion vectors of bucket %s are on lake snapshot %s, not on %s.",
                        tableBucket, publishedState.lakeSnapshotId, requestedSnapshotId));
    }

    synchronized boolean isClosed() {
        return closed;
    }

    TableBucket tableBucket() {
        return tableBucket;
    }

    @VisibleForTesting
    synchronized long appliedEndOffset() {
        return workingState.endOffset;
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
        IndexCheckpoint previousCheckpoint = positionIndex.getAndClearPreviousCheckpoint();
        if (previousCheckpoint != null) {
            // no later checkpoint reuses its SSTs
            scheduler.scheduleRetireCheckpoint(this, previousCheckpoint);
        }
        IOUtils.closeQuietly(pendingDeletesRebuilder);
        pendingDeletesStore.close();
        positionIndex.close();
    }

    /** Opens the deletion vectors of a bucket while its KV tablet is created. */
    @FunctionalInterface
    public interface Factory {

        /** See {@link DeletionVectorManager#open}. */
        DeletionVectorManager create(
                @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
                throws IOException;
    }

    /** The deletion vectors on one lake snapshot. */
    private static final class DeletionVectorState {
        private final long lakeSnapshotId;
        // the lake snapshot holds the changes before it
        private final long readableOffset;
        // the superseded rows of the lake snapshot, by data file
        private final Map<String, Roaring64NavigableMap> lakeDeletionVectors = new HashMap<>();
        // the log offsets of the superseded versions at or after the readable offset
        private final Roaring64NavigableMap logDeletionVector = new Roaring64NavigableMap();
        // the pending deletes before it are applied
        private long endOffset;

        private DeletionVectorState(long lakeSnapshotId, long readableOffset) {
            this.lakeSnapshotId = lakeSnapshotId;
            this.readableOffset = readableOffset;
            this.endOffset = readableOffset;
        }

        private void apply(
                PendingDeletes.Batch batch, Map<String, Roaring64NavigableMap> rowsInLake) {
            rowsInLake.forEach(
                    (dataFile, rows) ->
                            lakeDeletionVectors
                                    .computeIfAbsent(dataFile, file -> new Roaring64NavigableMap())
                                    .or(rows));
            logDeletionVector.or(batch.offsetsInLog);
            endOffset = batch.endOffset;
        }

        private BucketDeletionVectors copy() {
            Map<String, Roaring64NavigableMap> copiedLakeDeletionVectors = new HashMap<>();
            lakeDeletionVectors.forEach(
                    (dataFile, rows) -> copiedLakeDeletionVectors.put(dataFile, copyOf(rows)));
            return new BucketDeletionVectors(
                    lakeSnapshotId,
                    readableOffset,
                    endOffset,
                    copyOf(logDeletionVector),
                    copiedLakeDeletionVectors);
        }

        private static Roaring64NavigableMap copyOf(Roaring64NavigableMap bitmap) {
            Roaring64NavigableMap copy = new Roaring64NavigableMap();
            copy.or(bitmap);
            return copy;
        }
    }
}
