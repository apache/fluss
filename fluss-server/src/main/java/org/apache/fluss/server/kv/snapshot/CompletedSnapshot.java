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
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.kv.autoinc.AutoIncIDRange;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.utils.concurrent.FutureUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/* This file is based on source code of Apache Flink Project (https://flink.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * A CompletedSnapshot describes a snapshot after the snapshot files has been uploaded to remote
 * storage and that is considered successful. The CompletedSnapshot class contains all the metadata
 * of the snapshot, i.e., snapshot ID, and the handles to all kv files that are part of the
 * snapshot.
 *
 * <h2>Size the CompletedSnapshot Instances</h2>
 *
 * <p>In most cases, the CompletedSnapshot objects are very small, because the handles to the
 * snapshot kv are only pointers (such as file paths).
 *
 * <h2>Metadata Persistence</h2>
 *
 * <p>The metadata of the CompletedSnapshot is also persisted in the snapshot directory with the
 * name {@link #SNAPSHOT_METADATA_FILE_NAME}.
 */
@NotThreadSafe
public class CompletedSnapshot {

    private static final String SNAPSHOT_METADATA_FILE_NAME = "_METADATA";

    /** The table bucket that this snapshot belongs to. */
    private final TableBucket tableBucket;

    /** The ID (logical timestamp) of the snapshot. */
    private final long snapshotID;

    /** The handle for the kv that belongs to this snapshot. */
    private final KvSnapshotHandle kvSnapshotHandle;

    /** The next log offset when the snapshot is triggered. */
    private final long logOffset;

    /**
     * The row count of the snapshot, null for legacy tables that doesn't support row count
     * statistics.
     */
    @Nullable private final Long rowCount;

    @Nullable private final Long allIndexPushedOffset;

    @Nullable private final Long syncIndexPushedOffset;

    /**
     * The auto-increment ID ranges of the snapshot, null for legacy tables that doesn't support or
     * doesn't have auto-increment columns.
     */
    @Nullable private final List<AutoIncIDRange> autoIncIDRanges;

    /** The location where the snapshot is stored. */
    private final FsPath snapshotLocation;

    public static final String SNAPSHOT_DATA_NOT_EXISTS_ERROR_MESSAGE = "No such file or directory";

    private static final String HADOOP_SNAPSHOT_DATA_NOT_EXISTS_ERROR_MESSAGE =
            "File does not exist";

    public CompletedSnapshot(
            TableBucket tableBucket,
            long snapshotID,
            FsPath snapshotLocation,
            KvSnapshotHandle kvSnapshotHandle,
            long logOffset,
            @Nullable Long rowCount,
            @Nullable List<AutoIncIDRange> autoIncIDRanges) {
        this(
                tableBucket,
                snapshotID,
                snapshotLocation,
                kvSnapshotHandle,
                logOffset,
                rowCount,
                null,
                null,
                autoIncIDRanges);
    }

    public CompletedSnapshot(
            TableBucket tableBucket,
            long snapshotID,
            FsPath snapshotLocation,
            KvSnapshotHandle kvSnapshotHandle,
            long logOffset,
            @Nullable Long rowCount,
            @Nullable Long allIndexPushedOffset,
            @Nullable Long syncIndexPushedOffset,
            @Nullable List<AutoIncIDRange> autoIncIDRanges) {
        this.tableBucket = tableBucket;
        this.snapshotID = snapshotID;
        this.snapshotLocation = snapshotLocation;
        this.kvSnapshotHandle = kvSnapshotHandle;
        this.logOffset = logOffset;
        this.rowCount = rowCount;
        this.allIndexPushedOffset = allIndexPushedOffset;
        this.syncIndexPushedOffset = syncIndexPushedOffset;
        this.autoIncIDRanges = autoIncIDRanges;
    }

    @VisibleForTesting
    CompletedSnapshot(
            TableBucket tableBucket,
            long snapshotID,
            FsPath snapshotLocation,
            KvSnapshotHandle kvSnapshotHandle) {
        this(
                tableBucket,
                snapshotID,
                snapshotLocation,
                kvSnapshotHandle,
                0,
                null,
                null,
                null,
                null);
    }

    public long getSnapshotID() {
        return snapshotID;
    }

    public KvSnapshotHandle getKvSnapshotHandle() {
        return kvSnapshotHandle;
    }

    public TableBucket getTableBucket() {
        return tableBucket;
    }

    public long getLogOffset() {
        return logOffset;
    }

    /**
     * Returns the lowest WAL offset that must be retained to recover all state represented by this
     * completed snapshot. Data recovery starts from {@link #getLogOffset()}, but secondary index
     * recovery may need to replay from an earlier index-pushed watermark.
     */
    public long getMinRetainLogOffset() {
        return allIndexPushedOffset == null ? logOffset : Math.min(logOffset, allIndexPushedOffset);
    }

    /** Applies the reader anchor recorded in the already selected recovery reference. */
    public long getMinRetainLogOffset(@Nullable BucketSnapshot selected) {
        return syncIndexPushedOffset == null
                ? getMinRetainLogOffset()
                : Math.min(getMinRetainLogOffset(), getSyncReaderStartOffset(selected));
    }

    /** Uses only the recovery snapshot itself as an anchor when its reference predates the pin. */
    public long getSyncReaderStartOffset(@Nullable BucketSnapshot selected) {
        if (selected == null) {
            return 0L;
        }
        if (selected.getSyncReaderStartOffset() != null) {
            return selected.getSyncReaderStartOffset();
        }
        Long visibleOffset = getSyncIndexPushedOffsetOrAll();
        return visibleOffset != null && logOffset <= visibleOffset ? logOffset : 0L;
    }

    @Nullable
    public Long getRowCount() {
        return rowCount;
    }

    /**
     * Returns the minimum exclusive next WAL offset across all indexes, including ASYNC indexes,
     * captured for replay and WAL retention. Null when index progress is not applicable.
     */
    @Nullable
    public Long getAllIndexPushedOffset() {
        return allIndexPushedOffset;
    }

    /** Validates the progress needed to recover an indexed main table from this snapshot. */
    public void validateIndexProgress(boolean hasSyncIndexes) {
        if (allIndexPushedOffset == null || allIndexPushedOffset < 0) {
            throw new KvStorageException(
                    String.format(
                            "KV Snapshot %s for main table bucket %s with secondary indexes "
                                    + "must contain a non-negative indexPushedOffset, but was %s",
                            snapshotID, tableBucket, allIndexPushedOffset));
        }
        if (hasSyncIndexes
                && syncIndexPushedOffset != null
                && syncIndexPushedOffset < allIndexPushedOffset) {
            throw new KvStorageException(
                    String.format(
                            "KV snapshot %s for %s has invalid SYNC index progress: %s",
                            snapshotID, tableBucket, syncIndexPushedOffset));
        }
    }

    /** Returns the confirmed SYNC index prefix recorded before snapshot commit. */
    @Nullable
    public Long getSyncIndexPushedOffset() {
        return syncIndexPushedOffset;
    }

    /** Older snapshots confirm at least the prefix already pushed to every index. */
    @Nullable
    public Long getSyncIndexPushedOffsetOrAll() {
        return syncIndexPushedOffset != null ? syncIndexPushedOffset : allIndexPushedOffset;
    }

    @Nullable
    public List<AutoIncIDRange> getAutoIncIDRanges() {
        return autoIncIDRanges;
    }

    @Nullable
    public AutoIncIDRange getFirstAutoIncIDRange() {
        if (autoIncIDRanges == null || autoIncIDRanges.isEmpty()) {
            return null;
        }
        return autoIncIDRanges.get(0);
    }

    public long getSnapshotSize() {
        return kvSnapshotHandle.getSnapshotSize();
    }

    /**
     * Register all shared kv files in the given registry. This method is called before the snapshot
     * is added into the store.
     *
     * @param sharedKvFileRegistry The registry where shared kv files are registered
     */
    public void registerSharedKvFilesAfterRestored(SharedKvFileRegistry sharedKvFileRegistry) {
        sharedKvFileRegistry.registerAllAfterRestored(this);
    }

    public CompletableFuture<Void> discardAsync(Executor ioExecutor) {
        // Always discard private files. Shared files are discarded directly only when the handle
        // represents a newly created snapshot that has not been registered.
        CompletableFuture<Void> discardKvFuture =
                FutureUtils.runAsync(kvSnapshotHandle::discard, ioExecutor);

        CompletableFuture<Void> discardMetaFileFuture =
                FutureUtils.runAsync(this::disposeMetadata, ioExecutor);

        return FutureUtils.runAfterwards(
                FutureUtils.completeAll(Arrays.asList(discardKvFuture, discardMetaFileFuture)),
                this::disposeSnapshotStorage);
    }

    private void disposeSnapshotStorage() throws IOException {
        if (snapshotLocation != null) {
            FileSystem fileSystem = snapshotLocation.getFileSystem();
            fileSystem.delete(snapshotLocation, false);
        }
    }

    /**
     * Return the metadata file path that stores all the information that describes the snapshot.
     */
    public FsPath getMetadataFilePath() {
        return new FsPath(snapshotLocation, SNAPSHOT_METADATA_FILE_NAME);
    }

    public static FsPath getMetadataFilePath(FsPath snapshotLocation) {
        return new FsPath(snapshotLocation, SNAPSHOT_METADATA_FILE_NAME);
    }

    /**
     * Returns whether the throwable or any of its causes indicates that snapshot data no longer
     * exists in remote storage.
     */
    public static boolean isSnapshotDataNotExists(Throwable throwable) {
        Throwable cause = throwable;
        while (cause != null) {
            if (cause instanceof FileNotFoundException || cause instanceof NoSuchFileException) {
                return true;
            }
            String message = cause.getMessage();
            if (message != null
                    && (message.contains(SNAPSHOT_DATA_NOT_EXISTS_ERROR_MESSAGE)
                            || message.contains(HADOOP_SNAPSHOT_DATA_NOT_EXISTS_ERROR_MESSAGE))) {
                return true;
            }
            cause = cause.getCause();
        }
        return false;
    }

    /**
     * Returns whether the throwable indicates missing snapshot data and the given path is confirmed
     * to be absent from remote storage.
     *
     * <p>If checking the path fails, this method conservatively returns {@code false} so callers do
     * not perform destructive cleanup. The verification failure is attached to the original
     * throwable as a suppressed exception for diagnostics.
     */
    public static boolean isSnapshotDataNotExists(Throwable throwable, FsPath dataPath) {
        if (!isSnapshotDataNotExists(throwable)) {
            return false;
        }

        try {
            return !dataPath.getFileSystem().exists(dataPath);
        } catch (Exception verificationException) {
            throwable.addSuppressed(verificationException);
            return false;
        }
    }

    /** Confirms that a failed download is missing at least one file belonging to this snapshot. */
    public boolean isSnapshotFileMissing(Throwable throwable) {
        if (!isSnapshotDataNotExists(throwable)) {
            return false;
        }

        List<KvFileHandleAndLocalPath> fileHandles =
                new ArrayList<>(kvSnapshotHandle.getSharedKvFileHandles());
        fileHandles.addAll(kvSnapshotHandle.getPrivateFileHandles());

        for (KvFileHandleAndLocalPath fileHandle : fileHandles) {
            FsPath filePath = new FsPath(fileHandle.getKvFileHandle().getFilePath());
            if (isSnapshotDataNotExists(throwable, filePath)) {
                return true;
            }
        }
        return false;
    }

    private void disposeMetadata() throws IOException {
        FsPath metadataFilePath = getMetadataFilePath();
        FileSystem fileSystem = metadataFilePath.getFileSystem();
        fileSystem.delete(metadataFilePath, false);
    }

    public FsPath getSnapshotLocation() {
        return snapshotLocation;
    }

    @Override
    public String toString() {
        return String.format(
                "CompletedSnapshot %d for %s located at %s",
                snapshotID, tableBucket, snapshotLocation);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        CompletedSnapshot that = (CompletedSnapshot) o;
        return snapshotID == that.snapshotID
                && logOffset == that.logOffset
                && Objects.equals(tableBucket, that.tableBucket)
                && Objects.equals(kvSnapshotHandle, that.kvSnapshotHandle)
                && Objects.equals(rowCount, that.rowCount)
                && Objects.equals(allIndexPushedOffset, that.allIndexPushedOffset)
                && Objects.equals(syncIndexPushedOffset, that.syncIndexPushedOffset)
                && Objects.equals(autoIncIDRanges, that.autoIncIDRanges)
                && Objects.equals(snapshotLocation, that.snapshotLocation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                tableBucket,
                snapshotID,
                kvSnapshotHandle,
                logOffset,
                rowCount,
                allIndexPushedOffset,
                syncIndexPushedOffset,
                autoIncIDRanges,
                snapshotLocation);
    }
}
