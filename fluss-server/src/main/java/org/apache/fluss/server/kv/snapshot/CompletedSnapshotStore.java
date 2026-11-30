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

package org.apache.fluss.server.kv.snapshot;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/* This file is based on source code of Apache Flink Project (https://flink.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * A store containing a bounded LIFO-queue of {@link CompletedSnapshot} instances. It's designed for
 * managing the completed snapshots including store/subsume/get completed snapshots for single one
 * table bucket.
 */
@ThreadSafe
public class CompletedSnapshotStore {

    private static final Logger LOG = LoggerFactory.getLogger(CompletedSnapshotStore.class);

    /** The maximum number of snapshots to retain (at least 1). */
    private final int maxNumberOfSnapshotsToRetain;

    /** Completed snapshots state kv store. */
    private final CompletedSnapshotHandleStore completedSnapshotHandleStore;

    private final SharedKvFileRegistry sharedKvFileRegistry;

    private final Executor ioExecutor;
    private final SnapshotsCleaner snapshotsCleaner;
    private final SnapshotInUseChecker snapshotLeaseChecker;

    private final ReentrantLock lock = new ReentrantLock();

    @Nullable private Long recoverySnapshotId;

    /**
     * Local copy of the completed snapshots in snapshot store. This is restored from snapshot
     * handel store when recovering.
     */
    private final ArrayDeque<CompletedSnapshot> completedSnapshots;

    /**
     * Snapshots that are still in use by a lease but have been moved out of the standard retention
     * window. These snapshots are protected from deletion (both metadata and SST files) until their
     * lease expires.
     *
     * <p>When a snapshot should be subsumed (beyond the retention window) but cannot be (because
     * it's leased), it is moved here instead of staying in {@link #completedSnapshots}. This
     * ensures the effective {@code lowestSnapshotID} is computed from retained snapshots only,
     * allowing SST files from non-leased subsumed snapshots to be cleaned up properly.
     */
    @VisibleForTesting final Map<Long, CompletedSnapshot> stillInUseSnapshots = new HashMap<>();

    public CompletedSnapshotStore(
            int maxNumberOfSnapshotsToRetain,
            SharedKvFileRegistry sharedKvFileRegistry,
            Collection<CompletedSnapshot> completedSnapshots,
            CompletedSnapshotHandleStore completedSnapshotHandleStore,
            Executor executor,
            SnapshotInUseChecker snapshotLeaseChecker)
            throws Exception {
        this.maxNumberOfSnapshotsToRetain = maxNumberOfSnapshotsToRetain;
        this.sharedKvFileRegistry = sharedKvFileRegistry;
        this.completedSnapshots = new ArrayDeque<>();
        this.completedSnapshots.addAll(completedSnapshots);
        this.completedSnapshotHandleStore = completedSnapshotHandleStore;
        this.snapshotLeaseChecker = snapshotLeaseChecker;
        this.ioExecutor = executor;
        this.snapshotsCleaner = new SnapshotsCleaner();
        if (!completedSnapshots.isEmpty()) {
            recoverySnapshotId =
                    completedSnapshotHandleStore
                            .getRecoverySnapshot(
                                    completedSnapshots.iterator().next().getTableBucket())
                            .map(CompletedSnapshotHandle::getSnapshotId)
                            .orElse(null);
        }
    }

    /** Commits using the original KV target's leader epoch and returns its WAL retention bound. */
    public long add(
            CompletedSnapshot snapshot,
            @Nullable Long previousRecoverySnapshotId,
            int expectedLeaderEpoch)
            throws Exception {
        return inLock(
                lock,
                () ->
                        snapshot.getSyncIndexPushedOffset() == null
                                ? registerSnapshot(
                                        snapshot, previousRecoverySnapshotId, expectedLeaderEpoch)
                                : registerSyncSnapshot(
                                        snapshot,
                                        checkNotNull(previousRecoverySnapshotId),
                                        expectedLeaderEpoch));
    }

    /** Adopts the durable import without replacing a recovery point selected since publication. */
    public void registerImportedSnapshot(CompletedSnapshot snapshot) throws Exception {
        inLock(
                lock,
                () -> {
                    long id = snapshot.getSnapshotID();
                    TableBucket bucket = snapshot.getTableBucket();
                    if (!holdsSnapshot(id)) {
                        // Delayed verification can find an import already retired by retention.
                        if (!completedSnapshotHandleStore.get(bucket, id).isPresent()) {
                            return;
                        }
                        trackSnapshot(snapshot);
                    }
                    Optional<CompletedSnapshotHandle> selected =
                            completedSnapshotHandleStore.getRecoverySnapshot(bucket);
                    if (selected.isPresent()) {
                        recoverySnapshotId = selected.get().getSnapshotId();
                        // An import allocated earlier can retire ordinary snapshots with higher
                        // IDs.
                        retainSnapshots(
                                Long.MAX_VALUE,
                                selected.get().getSyncReadableSnapshotId(),
                                selected.get().getSyncReaderStartOffset() != null,
                                null);
                    }
                });
    }

    public long getPhysicalStorageRemoteKvSize() {
        return sharedKvFileRegistry.getFileSize();
    }

    public long getNumSnapshots() {
        return inLock(lock, completedSnapshots::size);
    }

    /**
     * Returns the union of every snapshot still held by this store and the snapshots recorded as
     * still-in-use. Any snapshot whose ZK handle has not yet been pruned is potentially active
     * (lease, in-flight RPC, recovery, etc.), so the orphan cleaner must keep its files. Orphan
     * cleanup is conservative by design — a slightly broader active set is harmless, while
     * excluding a still-referenced snapshot is not.
     */
    public Set<Long> getActiveSnapshotIds() {
        return inLock(
                lock,
                () -> {
                    Set<Long> ids =
                            new HashSet<>(completedSnapshots.size() + stillInUseSnapshots.size());
                    for (CompletedSnapshot snapshot : completedSnapshots) {
                        ids.add(snapshot.getSnapshotID());
                    }
                    ids.addAll(stillInUseSnapshots.keySet());
                    return ids;
                });
    }

    private long registerSyncSnapshot(
            CompletedSnapshot snapshot, long previousRecoverySnapshotId, int expectedLeaderEpoch)
            throws Exception {
        CompletedSnapshotHandle handle = store(snapshot);
        CompletedSnapshotHandle anchor =
                selectSyncReadableSnapshot(
                        handle, snapshot.getTableBucket(), previousRecoverySnapshotId);
        long readerStart = anchor == null ? 0L : anchor.getLogOffset();
        Long anchorId = anchor == null ? null : anchor.getSnapshotId();
        CompletedSnapshotHandle committed =
                new CompletedSnapshotHandle(
                        handle.getSnapshotId(),
                        handle.getMetadataFilePath(),
                        handle.getLogOffset(),
                        handle.getSyncIndexPushedOffset(),
                        anchorId,
                        readerStart);
        TableBucket bucket = snapshot.getTableBucket();
        try {
            completedSnapshotHandleStore.commitSyncSnapshot(
                    bucket, committed, previousRecoverySnapshotId, expectedLeaderEpoch);
        } catch (Exception updateFailure) {
            Optional<CompletedSnapshotHandle> selected;
            try {
                selected = completedSnapshotHandleStore.getRecoverySnapshot(bucket);
            } catch (Exception readFailure) {
                updateFailure.addSuppressed(readFailure);
                throw updateFailure;
            }
            if (!selected.isPresent() || selected.get().getSnapshotId() != handle.getSnapshotId()) {
                throw updateFailure;
            }
            readerStart = checkNotNull(selected.get().getSyncReaderStartOffset());
            anchorId = selected.get().getSyncReadableSnapshotId();
            if (recoverySnapshotId != null && recoverySnapshotId == handle.getSnapshotId()) {
                return Math.min(snapshot.getMinRetainLogOffset(), readerStart);
            }
        }
        trackSnapshot(snapshot);
        recoverySnapshotId = snapshot.getSnapshotID();
        retainSnapshots(snapshot.getSnapshotID() + 1, anchorId, true, null);
        return Math.min(snapshot.getMinRetainLogOffset(), readerStart);
    }

    @Nullable
    private CompletedSnapshotHandle selectSyncReadableSnapshot(
            CompletedSnapshotHandle current, TableBucket bucket, long previousRecoverySnapshotId)
            throws Exception {
        long visibleOffset = checkNotNull(current.getSyncIndexPushedOffset());
        if (current.getLogOffset() <= visibleOffset) {
            return current;
        }
        Optional<CompletedSnapshotHandle> selected =
                completedSnapshotHandleStore.getRecoverySnapshot(bucket);
        Long previousAnchor =
                selected.map(CompletedSnapshotHandle::getSyncReadableSnapshotId).orElse(null);
        if (selected.isPresent()
                && selected.get().getSnapshotId() == previousRecoverySnapshotId
                && selected.get().getSyncReaderStartOffset() != null
                && current.getSyncIndexPushedOffset()
                        .equals(selected.get().getSyncIndexPushedOffset())) {
            // No retained snapshot can have become eligible while the confirmed bound was
            // unchanged.
            return previousAnchor == null
                    ? null
                    : completedSnapshotHandleStore
                            .get(bucket, previousAnchor)
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "Committed SYNC snapshot anchor is missing."));
        }
        List<CompletedSnapshotHandle> retained =
                completedSnapshotHandleStore.getAllCompletedSnapshotHandles(bucket);
        for (int i = retained.size() - 1; i >= 0; i--) {
            CompletedSnapshotHandle candidate = retained.get(i);
            long id = candidate.getSnapshotId();
            if (id <= previousRecoverySnapshotId
                    && candidate.getLogOffset() <= visibleOffset
                    && (candidate.getSyncReaderStartOffset() != null
                            || id == previousRecoverySnapshotId
                            || (previousAnchor != null && id == previousAnchor))) {
                return candidate;
            }
        }
        return null;
    }

    private long registerSnapshot(
            CompletedSnapshot snapshot,
            @Nullable Long previousRecoverySnapshotId,
            int expectedLeaderEpoch)
            throws Exception {
        CompletedSnapshotHandle completedSnapshotHandle = store(snapshot);
        completedSnapshotHandleStore.add(
                snapshot.getTableBucket(), snapshot.getSnapshotID(), completedSnapshotHandle);
        trackSnapshot(snapshot);
        Exception selectionFailure = null;
        try {
            completedSnapshotHandleStore.updateRecoverySnapshot(
                    snapshot.getTableBucket(),
                    snapshot.getSnapshotID(),
                    previousRecoverySnapshotId,
                    expectedLeaderEpoch);
            recoverySnapshotId = snapshot.getSnapshotID();
        } catch (Exception updateFailure) {
            try {
                recoverySnapshotId =
                        completedSnapshotHandleStore
                                .getRecoverySnapshot(snapshot.getTableBucket())
                                .map(CompletedSnapshotHandle::getSnapshotId)
                                .orElse(null);
            } catch (Exception readFailure) {
                updateFailure.addSuppressed(readFailure);
                if (previousRecoverySnapshotId != null) {
                    throw updateFailure;
                }
                LOG.warn("Snapshot registered but recovery selection is unknown.", updateFailure);
                return snapshot.getMinRetainLogOffset();
            }
            if (previousRecoverySnapshotId != null
                    && (recoverySnapshotId == null
                            || recoverySnapshotId != snapshot.getSnapshotID())) {
                selectionFailure = updateFailure;
            }
            LOG.warn(
                    "Recovery selection update failed after snapshot registration.", updateFailure);
        }
        retainSnapshots(snapshot.getSnapshotID() + 1, null, false, selectionFailure);
        if (selectionFailure != null) {
            throw selectionFailure;
        }
        return snapshot.getMinRetainLogOffset();
    }

    private boolean holdsSnapshot(long id) {
        if (stillInUseSnapshots.containsKey(id)) {
            return true;
        }
        Iterator<CompletedSnapshot> snapshots = completedSnapshots.descendingIterator();
        while (snapshots.hasNext()) {
            if (snapshots.next().getSnapshotID() == id) {
                return true;
            }
        }
        return false;
    }

    private void trackSnapshot(CompletedSnapshot snapshot) {
        snapshot.registerSharedKvFilesAfterRestored(sharedKvFileRegistry);
        completedSnapshots.addLast(snapshot);
    }

    private void retainSnapshots(
            long cleanupBeforeSnapshotId,
            @Nullable Long anchorId,
            boolean syncSnapshot,
            @Nullable Exception selectionFailure) {
        try {
            subsumeOldSnapshots(cleanupBeforeSnapshotId, anchorId, syncSnapshot);
        } catch (Exception cleanupFailure) {
            if (selectionFailure != null) {
                selectionFailure.addSuppressed(cleanupFailure);
            } else {
                LOG.warn("Snapshot committed but retention failed.", cleanupFailure);
            }
        }
    }

    private void subsumeOldSnapshots(
            long cleanupBeforeSnapshotId, @Nullable Long anchorId, boolean syncSnapshot)
            throws Exception {
        CompletedSnapshot latest = completedSnapshots.peekLast();
        Iterator<CompletedSnapshot> iterator = completedSnapshots.iterator();
        int excess = completedSnapshots.size() - maxNumberOfSnapshotsToRetain;
        while (excess > 0 && iterator.hasNext()) {
            CompletedSnapshot candidate = iterator.next();
            if (recoverySnapshotId != null
                    ? candidate.getSnapshotID() == recoverySnapshotId
                    : candidate == latest) {
                continue;
            }
            // Leave the normal retention window intact when the reader anchor is older.
            excess--;
            if (anchorId != null && candidate.getSnapshotID() == anchorId) {
                continue;
            }
            if (snapshotLeaseChecker.isInUse(candidate)) {
                LOG.debug("Snapshot {} is leased, defer deletion", candidate.getSnapshotID());
                stillInUseSnapshots.put(candidate.getSnapshotID(), candidate);
            } else {
                remove(candidate, syncSnapshot);
                snapshotsCleaner.addSubsumedSnapshot(candidate);
            }
            iterator.remove();
        }

        // Check if any previously still-in-use snapshots can now be released
        // (lease expired).
        removeUnusedSnapshots(anchorId, syncSnapshot);

        // SST file cleanup: compute effective lowest from retained (non-leased)
        // snapshots only, and protect files referenced by still-in-use snapshots.
        Set<Long> stillInUseIds = new HashSet<>(stillInUseSnapshots.keySet());
        findLowest(completedSnapshots)
                .ifPresent(id -> sharedKvFileRegistry.unregisterUnusedKvFile(id, stillInUseIds));

        // Clean retired private files independently of lower, leased snapshots.
        // KvSnapshotHandle.discard() only deletes private files and
        // metadata, not shared SST files registered in SharedKvFileRegistry.
        snapshotsCleaner.cleanSubsumedSnapshots(
                cleanupBeforeSnapshotId, stillInUseIds, () -> {}, ioExecutor);
    }

    private void removeUnusedSnapshots(@Nullable Long anchorId, boolean syncSnapshot)
            throws Exception {
        Iterator<Map.Entry<Long, CompletedSnapshot>> stillInUseIter =
                stillInUseSnapshots.entrySet().iterator();
        while (stillInUseIter.hasNext()) {
            Map.Entry<Long, CompletedSnapshot> entry = stillInUseIter.next();
            CompletedSnapshot snapshot = entry.getValue();
            if ((anchorId == null || snapshot.getSnapshotID() != anchorId)
                    && !snapshotLeaseChecker.isInUse(snapshot)) {
                remove(snapshot, syncSnapshot);
                stillInUseIter.remove();
                snapshotsCleaner.addSubsumedSnapshot(snapshot);
                LOG.debug(
                        "Released snapshot {} from stillInUseSnapshots (lease expired)",
                        snapshot.getSnapshotID());
            }
        }
    }

    /**
     * Returns a list of all the completed snapshots in this store. Note this doesn't include the
     * snapshots that are still in use but have been moved out of the standard retention window,
     * which can be obtained from {@link #stillInUseSnapshots}.
     */
    @VisibleForTesting
    public List<CompletedSnapshot> getAllSnapshots() {
        return inLock(lock, () -> new ArrayList<>(completedSnapshots));
    }

    /** A function to check whether a snapshot still in use. */
    @FunctionalInterface
    public interface SnapshotInUseChecker {
        boolean isInUse(CompletedSnapshot snapshot);
    }

    private void remove(CompletedSnapshot snapshot, boolean syncSnapshot) throws Exception {
        if (syncSnapshot) {
            completedSnapshotHandleStore.removeIfRecoverySelected(
                    snapshot.getTableBucket(),
                    snapshot.getSnapshotID(),
                    checkNotNull(recoverySnapshotId));
        } else {
            completedSnapshotHandleStore.remove(
                    snapshot.getTableBucket(), snapshot.getSnapshotID());
        }
    }

    protected static Optional<Long> findLowest(Deque<CompletedSnapshot> unSubsumedSnapshots) {
        return unSubsumedSnapshots.stream()
                .map(CompletedSnapshot::getSnapshotID)
                .min(Long::compare);
    }

    /**
     * Returns the latest {@link CompletedSnapshot} instance or <code>empty</code> if none was
     * added.
     */
    public Optional<CompletedSnapshot> getLatestSnapshot() {
        return inLock(lock, () -> Optional.ofNullable(completedSnapshots.peekLast()));
    }

    /**
     * Serialize the completed snapshot to a metadata file, and return the handle wrapping the
     * metadata file path.
     */
    private CompletedSnapshotHandle store(CompletedSnapshot snapshot) throws Exception {
        // Flink use another path 'high-availability.storageDir' to store the snapshot meta info,
        // and save the path to zk to keep the zk store less data;
        // we just reuse the snapshot dir to store the snapshot info to avoid another path
        // config
        Exception latestException = null;
        FsPath filePath = snapshot.getMetadataFilePath();
        FileSystem fs = filePath.getFileSystem();
        byte[] jsonBytes = CompletedSnapshotJsonSerde.toJson(snapshot);
        for (int attempt = 0; attempt < 10; attempt++) {
            try (FSDataOutputStream outStream =
                    fs.create(filePath, FileSystem.WriteMode.OVERWRITE)) {
                outStream.write(jsonBytes);
                return new CompletedSnapshotHandle(
                        snapshot.getSnapshotID(),
                        filePath,
                        snapshot.getLogOffset(),
                        snapshot.getSyncIndexPushedOffset());
            } catch (Exception e) {
                latestException = e;
            }
        }
        throw new Exception(
                "Could not open output stream for storing kv to a retrievable kv handle.",
                latestException);
    }
}
