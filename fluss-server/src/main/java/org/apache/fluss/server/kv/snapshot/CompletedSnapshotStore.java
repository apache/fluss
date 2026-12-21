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
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.RecoverySnapshot;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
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
import java.util.stream.Stream;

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
    @Nullable private Long snapshotIdForSIWReads;
    private int selectionVersion = -1;

    /**
     * Local copy of the completed snapshots in snapshot store. This is restored from snapshot
     * handel store when recovering.
     */
    private final ArrayDeque<CompletedSnapshot> completedSnapshots;

    /**
     * Snapshots retained by a lease or the SYNC selection outside the standard retention window.
     * These snapshots are protected from deletion (both metadata and SST files) until their last
     * reference is released.
     *
     * <p>Keeping them outside {@link #completedSnapshots} allows cleanup to advance for unrelated
     * SST files.
     */
    @VisibleForTesting final Map<Long, CompletedSnapshot> stillInUseSnapshots = new HashMap<>();

    private final Set<Long> rejectedSnapshotIds = new HashSet<>();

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
            restoreSelection(this.completedSnapshots.getFirst().getTableBucket());
        }
    }

    /** Commits using the leader epoch captured when the original KV target was created. */
    public void add(
            CompletedSnapshot snapshot,
            @Nullable Long previousRecoverySnapshotId,
            int expectedLeaderEpoch)
            throws Exception {
        inLock(
                lock,
                () ->
                        registerSnapshot(
                                snapshot, previousRecoverySnapshotId, expectedLeaderEpoch, null));
    }

    /** Selects a retained startup snapshot and returns the earliest WAL offset still needed. */
    public long addSyncIndexSnapshot(
            CompletedSnapshot snapshot,
            @Nullable Long previousId,
            int leaderEpoch,
            long syncIndexAckedOffset)
            throws Exception {
        return inLock(
                lock,
                () -> registerSnapshot(snapshot, previousId, leaderEpoch, syncIndexAckedOffset));
    }

    /** Adopts the durable import without replacing a recovery point selected since publication. */
    public void registerImportedSnapshot(CompletedSnapshot snapshot) throws Exception {
        inLock(
                lock,
                () -> {
                    long id = snapshot.getSnapshotID();
                    TableBucket bucket = snapshot.getTableBucket();
                    if (findSnapshot(id) == null) {
                        // Delayed verification can find an import already retired by retention.
                        if (!completedSnapshotHandleStore.get(bucket, id).isPresent()) {
                            return;
                        }
                        trackSnapshot(snapshot);
                    }
                    restoreSelection(bucket);
                    if (recoverySnapshotId != null) {
                        // An import allocated earlier can retire ordinary snapshots with higher
                        // IDs.
                        retainSnapshots(Long.MAX_VALUE, null);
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

    private void restoreSelection(TableBucket bucket) throws Exception {
        Optional<VersionedData<RecoverySnapshot>> selection =
                completedSnapshotHandleStore.getRecoverySnapshotSelection(bucket);
        recoverySnapshotId = selection.map(value -> value.data().snapshotId()).orElse(null);
        snapshotIdForSIWReads =
                selection.map(value -> value.data().snapshotIdForSIWReads()).orElse(null);
        selectionVersion = selection.map(VersionedData::zkVersion).orElse(-1);
    }

    private long registerSnapshot(
            CompletedSnapshot snapshot,
            @Nullable Long previousRecoverySnapshotId,
            int expectedLeaderEpoch,
            @Nullable Long syncIndexAckedOffset)
            throws Exception {
        CompletedSnapshot selected = null;
        if (syncIndexAckedOffset != null) {
            CompletedSnapshot current =
                    snapshotIdForSIWReads == null ? null : findSnapshot(snapshotIdForSIWReads);
            long threshold =
                    current == null
                            ? syncIndexAckedOffset
                            : Math.max(syncIndexAckedOffset, current.getLogOffset());
            selected =
                    Stream.concat(
                                    Stream.of(snapshot),
                                    Stream.concat(
                                            completedSnapshots.stream(),
                                            stillInUseSnapshots.values().stream()))
                            .filter(
                                    candidate ->
                                            !rejectedSnapshotIds.contains(
                                                    candidate.getSnapshotID()))
                            .filter(candidate -> candidate.getLogOffset() <= threshold)
                            .max(
                                    Comparator.comparingLong(CompletedSnapshot::getLogOffset)
                                            .thenComparingLong(CompletedSnapshot::getSnapshotID))
                            .orElse(null);
        }
        Long nextSIWId = selected == null ? null : selected.getSnapshotID();
        TableBucket bucket = snapshot.getTableBucket();
        completedSnapshotHandleStore.add(bucket, snapshot.getSnapshotID(), store(snapshot));
        trackSnapshot(snapshot);
        Exception selectionFailure = null;
        try {
            int newVersion =
                    completedSnapshotHandleStore.updateRecoverySnapshot(
                            bucket,
                            snapshot.getSnapshotID(),
                            nextSIWId,
                            previousRecoverySnapshotId,
                            expectedLeaderEpoch);
            recoverySnapshotId = snapshot.getSnapshotID();
            snapshotIdForSIWReads = nextSIWId;
            selectionVersion = newVersion;
        } catch (Exception updateFailure) {
            try {
                restoreSelection(bucket);
            } catch (Exception readFailure) {
                updateFailure.addSuppressed(readFailure);
                if (previousRecoverySnapshotId != null || syncIndexAckedOffset != null) {
                    throw updateFailure;
                }
                LOG.warn("Snapshot registered but recovery selection is unknown.", updateFailure);
                return 0L;
            }
            if ((previousRecoverySnapshotId != null || syncIndexAckedOffset != null)
                    && (recoverySnapshotId == null
                            || recoverySnapshotId != snapshot.getSnapshotID())) {
                selectionFailure = updateFailure;
                completedSnapshots.removeLast();
                rejectedSnapshotIds.add(snapshot.getSnapshotID());
                stillInUseSnapshots.put(snapshot.getSnapshotID(), snapshot);
            }
            LOG.warn(
                    "Recovery selection update failed after snapshot registration.", updateFailure);
        }
        retainSnapshots(snapshot.getSnapshotID() + 1, selectionFailure);
        if (selectionFailure != null) {
            throw selectionFailure;
        }
        CompletedSnapshot committedSiw =
                snapshotIdForSIWReads == null ? null : findSnapshot(snapshotIdForSIWReads);
        return committedSiw == null
                ? 0L
                : Math.min(snapshot.getLogOffset(), committedSiw.getLogOffset());
    }

    @Nullable
    private CompletedSnapshot findSnapshot(long id) {
        CompletedSnapshot retained = stillInUseSnapshots.get(id);
        if (retained != null) {
            return retained;
        }
        Iterator<CompletedSnapshot> snapshots = completedSnapshots.descendingIterator();
        while (snapshots.hasNext()) {
            CompletedSnapshot snapshot = snapshots.next();
            if (snapshot.getSnapshotID() == id) {
                return snapshot;
            }
        }
        return null;
    }

    private void trackSnapshot(CompletedSnapshot snapshot) {
        snapshot.registerSharedKvFilesAfterRestored(sharedKvFileRegistry);
        completedSnapshots.addLast(snapshot);
    }

    private void retainSnapshots(
            long cleanupBeforeSnapshotId, @Nullable Exception selectionFailure) {
        try {
            try {
                subsumeOldSnapshots();
            } finally {
                cleanSubsumedSnapshots(cleanupBeforeSnapshotId);
            }
        } catch (Exception cleanupFailure) {
            if (selectionFailure != null) {
                selectionFailure.addSuppressed(cleanupFailure);
            } else {
                LOG.warn("Snapshot committed but retention failed.", cleanupFailure);
            }
        }
    }

    private void subsumeOldSnapshots() throws Exception {

        CompletedSnapshot latest = completedSnapshots.peekLast();
        Iterator<CompletedSnapshot> iterator = completedSnapshots.iterator();
        while (completedSnapshots.size() > maxNumberOfSnapshotsToRetain && iterator.hasNext()) {
            CompletedSnapshot candidate = iterator.next();
            if (recoverySnapshotId != null
                    ? candidate.getSnapshotID() == recoverySnapshotId
                    : candidate == latest) {
                continue;
            }
            if (isInUse(candidate)) {
                LOG.debug("Snapshot {} is still in use, defer deletion", candidate.getSnapshotID());
                stillInUseSnapshots.put(candidate.getSnapshotID(), candidate);
            } else {
                remove(candidate.getTableBucket(), candidate.getSnapshotID());
                snapshotsCleaner.addSubsumedSnapshot(candidate);
            }
            iterator.remove();
        }

        removeUnusedSnapshots();
    }

    private void cleanSubsumedSnapshots(long cleanupBeforeSnapshotId) {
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

    private boolean isInUse(CompletedSnapshot snapshot) {
        return (snapshotIdForSIWReads != null && snapshot.getSnapshotID() == snapshotIdForSIWReads)
                || snapshotLeaseChecker.isInUse(snapshot);
    }

    private void removeUnusedSnapshots() throws Exception {
        Iterator<Map.Entry<Long, CompletedSnapshot>> stillInUseIter =
                stillInUseSnapshots.entrySet().iterator();
        while (stillInUseIter.hasNext()) {
            Map.Entry<Long, CompletedSnapshot> entry = stillInUseIter.next();
            CompletedSnapshot snapshot = entry.getValue();
            if (!isInUse(snapshot) && !entry.getKey().equals(recoverySnapshotId)) {
                remove(snapshot.getTableBucket(), snapshot.getSnapshotID());
                rejectedSnapshotIds.remove(entry.getKey());
                stillInUseIter.remove();
                snapshotsCleaner.addSubsumedSnapshot(snapshot);
                LOG.debug(
                        "Released snapshot {} from stillInUseSnapshots", snapshot.getSnapshotID());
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

    /**
     * Tries to remove the snapshot identified by the given snapshot id.
     *
     * @param snapshotId identifying the snapshot to remove
     */
    private void remove(TableBucket tableBucket, long snapshotId) throws Exception {
        if (selectionVersion >= 0) {
            try {
                completedSnapshotHandleStore.remove(tableBucket, snapshotId, selectionVersion);
            } catch (KeeperException.BadVersionException conflict) {
                try {
                    restoreSelection(tableBucket);
                } catch (Exception readFailure) {
                    conflict.addSuppressed(readFailure);
                }
                throw conflict;
            }
        } else {
            completedSnapshotHandleStore.remove(tableBucket, snapshotId);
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
                        snapshot.getSnapshotID(), filePath, snapshot.getLogOffset());
            } catch (Exception e) {
                latestException = e;
            }
        }
        throw new Exception(
                "Could not open output stream for storing kv to a retrievable kv handle.",
                latestException);
    }
}
