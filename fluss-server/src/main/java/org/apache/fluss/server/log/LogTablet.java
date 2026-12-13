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

package org.apache.fluss.server.log;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.DuplicateSequenceException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidTimestampException;
import org.apache.fluss.exception.LogOffsetOutOfRangeException;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.server.log.LocalLog.SegmentDeletionReason;
import org.apache.fluss.server.metrics.group.BucketMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.Scheduler;
import org.apache.fluss.utils.crc.Crc32C;
import org.apache.fluss.utils.function.ThrowingRunnable;
import org.apache.fluss.utils.types.Either;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.record.LogRecordBatchFormat.HEADER_SIZE_UP_TO_MAGIC;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * A LogTablet which presents a unified view of local and tiered log segments.
 *
 * <p>LogTablet is a physical entity that is responsible for managing the log segments for a
 * particular table bucket.
 */
@ThreadSafe
public final class LogTablet {

    private static final Logger LOG = LoggerFactory.getLogger(LogTablet.class);

    // Configured local storage root that owns this tablet, for example /data-0.
    private final File dataDir;
    // Logical table/partition identity of this tablet.
    private final PhysicalTablePath physicalPath;

    // Concrete log tablet directory under dataDir, for example /data-0/db/table/log-0.
    @GuardedBy("lock")
    private final LocalLog localLog;

    private final int maxSegmentFileSize;
    private final long logFlushIntervalMessages;
    // A lock that guards all modifications to the localLog.
    private final Object lock = new Object();

    @GuardedBy("lock")
    private final WriterStateManager writerStateManager;

    private final Scheduler scheduler;
    private final ScheduledFuture<?> writerExpireCheck;
    private final LogFormat logFormat;
    // Mutable values derived from the latest table configuration.
    private volatile int tieredLogLocalSegments;
    private volatile long effectiveLocalLogTtlMs;
    private volatile boolean isDataLakeEnabled;
    @Nullable private volatile DataLakeFormat dataLakeFormat;
    private final Clock clock;
    private final boolean isChangeLog;

    private final AtomicBoolean rollExpiredActiveSegmentEnabled;
    private final boolean remoteLogEnabled;

    @GuardedBy("lock")
    private volatile LogOffsetMetadata highWatermarkMetadata;

    /** The leader end offset snapshot when become leader. */
    private volatile long leaderEndOffsetSnapshot = -1L;

    // The earliest WAL offset needed for KV recovery and secondary index replay.
    // Historical partitions use the lake log end offset.
    private final AtomicLong minRetainOffset;
    // tracking the log start offset in remote storage
    private volatile long remoteLogStartOffset = Long.MAX_VALUE;
    // tracking the log end offset in remote storage
    private volatile long remoteLogEndOffset = -1L;
    // tracking the highest exclusive offset successfully copied to remote storage
    private volatile long highestCopiedEndOffset = -1L;
    // tracking the log size in remote storage
    private volatile long remoteLogSize = 0;

    // tracking the log start/end offset in lakehouse storage
    private volatile long lakeTableSnapshotId = -1;
    // note: currently, for primary key table, the log start offset nerve be updated
    private volatile long lakeLogStartOffset = Long.MAX_VALUE;
    private volatile long lakeLogEndOffset = -1L;
    private volatile long lakeMaxTimestamp = -1;
    // Best-effort estimate under concurrent high-watermark and lake-progress updates.
    // Metric reads are allowed to observe transient intermediate states.
    private volatile long estimatedPendingStartTimeMs = -1L;

    private LogTablet(
            File dataDir,
            PhysicalTablePath physicalPath,
            LocalLog localLog,
            Configuration conf,
            AtomicBoolean rollExpiredActiveSegmentEnabled,
            Scheduler scheduler,
            WriterStateManager writerStateManager,
            TableConfig tableConfig,
            boolean isChangelog,
            Clock clock) {
        this.dataDir = dataDir;
        this.physicalPath = physicalPath;
        this.localLog = localLog;
        this.maxSegmentFileSize = (int) conf.get(ConfigOptions.LOG_SEGMENT_FILE_SIZE).getBytes();
        this.logFlushIntervalMessages = conf.get(ConfigOptions.LOG_FLUSH_INTERVAL_MESSAGES);
        int writerExpirationCheckIntervalMs =
                (int) conf.get(ConfigOptions.WRITER_ID_EXPIRATION_CHECK_INTERVAL).toMillis();
        this.writerStateManager = writerStateManager;
        this.highWatermarkMetadata = new LogOffsetMetadata(0L);
        this.rollExpiredActiveSegmentEnabled =
                checkNotNull(
                        rollExpiredActiveSegmentEnabled,
                        "rollExpiredActiveSegmentEnabled must not be null");
        this.remoteLogEnabled =
                conf.get(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION).toMillis() > 0L;
        applyTableConfig(tableConfig);
        this.logFormat = tableConfig.getLogFormat();

        this.scheduler = scheduler;
        this.clock = clock;
        // scheduler the writer expiration interval check.
        writerExpireCheck =
                scheduler.schedule(
                        "PeriodicWriterIdExpirationCheck",
                        () -> removeExpiredWriter(clock.milliseconds()),
                        writerExpirationCheckIntervalMs,
                        writerExpirationCheckIntervalMs);
        this.isChangeLog = isChangelog;
        // Default value to 0L for changelog to avoid cleaning up any segments in case of not
        // updating this value in time. Default value to Long.MAX_VALUE for normal log table,
        // as we don't need to retain logs for kv recovery.
        this.minRetainOffset = new AtomicLong(isChangelog ? 0L : Long.MAX_VALUE);
    }

    public PhysicalTablePath getPhysicalTablePath() {
        return physicalPath;
    }

    public TablePath getTablePath() {
        return physicalPath.getTablePath();
    }

    @Nullable
    public String getPartitionName() {
        return physicalPath.getPartitionName();
    }

    public boolean canFetchFromLakeLog(long fetchOffset) {
        // currently, if is change log, we can't fetch log from lakehouse as
        // since currently, we don't support client read changelog directly
        // todo: should support to read from changelog directly, so that
        // we can read changelog directly
        if (isChangeLog) {
            return false;
        }
        return lakeLogStartOffset <= fetchOffset && fetchOffset < lakeLogEndOffset;
    }

    public boolean canFetchFromRemoteLog(long fetchOffset) {
        return remoteLogStartOffset <= fetchOffset && fetchOffset < remoteLogEndOffset;
    }

    /** Returns the earliest start offset across local log, remote log, and lake storage. */
    public long logStartOffset() {
        return Math.min(Math.min(localLogStartOffset(), remoteLogStartOffset), lakeLogStartOffset);
    }

    /**
     * Returns the earliest start offset across local and remote logs, excluding lake storage. If
     * the local log is empty and a remote log is available, returns the remote start offset.
     */
    public long logStartOffsetExcludingLake() {
        long localStart = localLogStartOffset();
        long remoteStart = remoteLogStartOffset;
        if (remoteStart != Long.MAX_VALUE && localStart == localLogEndOffset()) {
            return remoteStart;
        }
        return Math.min(localStart, remoteStart);
    }

    public long localLogStartOffset() {
        return localLog.getLocalLogStartOffset();
    }

    public long localLogEndOffset() {
        return localLog.getLocalLogEndOffset();
    }

    public long localMaxTimestamp() {
        return localLog.getLocalMaxTimestamp();
    }

    public LogSegment activeLogSegment() {
        synchronized (lock) {
            return localLog.getSegments().activeSegment();
        }
    }

    /** Returns the configured local data directory that owns this tablet. */
    public File getDataDir() {
        return dataDir;
    }

    /** Returns the concrete log tablet directory under the owning local data directory. */
    public File getLogDir() {
        return localLog.getLogTabletDir();
    }

    public long getRecoveryPoint() {
        return localLog.getRecoveryPoint();
    }

    public TableBucket getTableBucket() {
        return localLog.getTableBucket();
    }

    public long getRowCount() {
        return getHighWatermark() - logStartOffset();
    }

    public long getHighWatermark() {
        return highWatermarkMetadata.getMessageOffset();
    }

    public LogOffsetMetadata getLocalEndOffsetMetadata() {
        return localLog.getLocalLogEndOffsetMetadata();
    }

    public boolean isDataLakeEnabled() {
        return isDataLakeEnabled;
    }

    public long getLakeTableSnapshotId() {
        return lakeTableSnapshotId;
    }

    public long getLakeLogStartOffset() {
        return lakeLogStartOffset;
    }

    public long getLakeLogEndOffset() {
        return lakeLogEndOffset;
    }

    public long getLakeMaxTimestamp() {
        return lakeMaxTimestamp;
    }

    /**
     * Returns the timestamp lag between the latest local log record and the latest tiered lake log
     * record.
     */
    public long getTimestampLag() {
        return lakeMaxTimestamp < 0L ? -1L : localMaxTimestamp() - lakeMaxTimestamp;
    }

    /**
     * Returns the elapsed time, in milliseconds, since the oldest committed record in this bucket
     * became pending for lake tiering.
     *
     * <p>Returns 0 when there are no committed records pending lake tiering or when the pending
     * start time estimate is not initialized yet.
     */
    public long getPendingRecordsLag(long currentTimeMs) {
        if (estimatedPendingStartTimeMs < 0L || !hasPendingLakeTieringRecords()) {
            return 0L;
        }
        return Math.max(0L, currentTimeMs - estimatedPendingStartTimeMs);
    }

    /** Returns the estimated start time of the current pending lake-tiering backlog for tests. */
    @VisibleForTesting
    public long getEstimatedPendingStartTimeMs() {
        return estimatedPendingStartTimeMs;
    }

    public int getWriterIdCount() {
        return writerStateManager.writerIdCount();
    }

    public Map<Long, WriterStateEntry> activeWriters() {
        return writerStateManager.activeWriters();
    }

    public ScheduledFuture<?> writerExpireCheck() {
        return writerExpireCheck;
    }

    public LogFormat getLogFormat() {
        return logFormat;
    }

    /** Applies the mutable runtime configuration values used by this log tablet. */
    public void applyTableConfig(TableConfig tableConfig) {
        TableConfig newTableConfig = checkNotNull(tableConfig, "tableConfig");
        int tieredLogLocalSegments = newTableConfig.getTieredLogLocalSegments();
        checkArgument(
                tieredLogLocalSegments > 0,
                "log segments to retain in local must be greater than 0");
        long effectiveLocalLogTtlMs =
                remoteLogEnabled ? newTableConfig.getLocalLogTTLMs() : newTableConfig.getLogTTLMs();
        boolean isDataLakeEnabled = newTableConfig.isDataLakeEnabled();

        this.tieredLogLocalSegments = tieredLogLocalSegments;
        this.effectiveLocalLogTtlMs = effectiveLocalLogTtlMs;
        this.isDataLakeEnabled = isDataLakeEnabled;
        this.dataLakeFormat = newTableConfig.getDataLakeFormat().orElse(null);
    }

    public long getLeaderEndOffsetSnapshot() {
        return leaderEndOffsetSnapshot;
    }

    @VisibleForTesting
    public WriterStateManager writerStateManager() {
        return writerStateManager;
    }

    /**
     * Looks up an already committed writer batch under the tablet lock.
     *
     * <p>Intended only for cold-path duplicate recovery when a batch fails before reaching {@link
     * #appendAsLeader}; do not call this as a pre-append check on the normal write path.
     */
    public Optional<LogAppendInfo> findDuplicateBatch(long writerId, int batchSequence) {
        if (writerId == NO_WRITER_ID || batchSequence == NO_BATCH_SEQUENCE) {
            return Optional.empty();
        }
        synchronized (lock) {
            localLog.checkIfMemoryMappedBufferClosed();
            return writerStateManager
                    .lastEntry(writerId)
                    .flatMap(entry -> entry.findDuplicateBatch(batchSequence))
                    .map(
                            batch ->
                                    LogAppendInfo.duplicated(
                                            batch.firstOffset(),
                                            batch.lastOffset,
                                            batch.timestamp));
        }
    }

    public static LogTablet create(
            File dataDir,
            PhysicalTablePath tablePath,
            File tabletDir,
            Configuration conf,
            AtomicBoolean rollExpiredActiveSegmentEnabled,
            TabletServerMetricGroup serverMetricGroup,
            long recoveryPoint,
            Scheduler scheduler,
            TableConfig tableConfig,
            boolean isChangelog,
            Clock clock,
            boolean isCleanShutdown)
            throws Exception {
        checkNotNull(tableConfig, "tableConfig");
        LogFormat logFormat = tableConfig.getLogFormat();

        // create the log directory if it doesn't exist
        Files.createDirectories(tabletDir.toPath());

        TableBucket tableBucket = FlussPaths.parseTabletDir(tabletDir).f1;
        LogSegments segments = new LogSegments(tableBucket);

        // writerStateManager to store and manager the writer id.
        WriterStateManager writerStateManager =
                new WriterStateManager(
                        tableBucket,
                        tabletDir,
                        (int) conf.get(ConfigOptions.WRITER_ID_EXPIRATION_TIME).toMillis());

        LoadedLogOffsets offsets =
                new LogLoader(
                                tabletDir,
                                conf,
                                segments,
                                recoveryPoint,
                                logFormat,
                                writerStateManager,
                                isCleanShutdown,
                                clock)
                        .load();

        LocalLog log =
                new LocalLog(
                        tabletDir,
                        conf,
                        serverMetricGroup,
                        segments,
                        recoveryPoint,
                        offsets.getNextOffsetMetadata(),
                        tableBucket,
                        logFormat);

        return new LogTablet(
                dataDir,
                tablePath,
                log,
                conf,
                rollExpiredActiveSegmentEnabled,
                scheduler,
                writerStateManager,
                tableConfig,
                isChangelog,
                clock);
    }

    @VisibleForTesting
    public static LogTablet create(
            File dataDir,
            PhysicalTablePath tablePath,
            File tabletDir,
            Configuration conf,
            AtomicBoolean rollExpiredActiveSegmentEnabled,
            TabletServerMetricGroup serverMetricGroup,
            long recoveryPoint,
            Scheduler scheduler,
            LogFormat logFormat,
            int tieredLogLocalSegments,
            boolean isChangelog,
            Clock clock,
            boolean isCleanShutdown)
            throws Exception {
        Configuration tableProperties = new Configuration();
        tableProperties.set(ConfigOptions.TABLE_LOG_FORMAT, logFormat);
        tableProperties.set(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS, tieredLogLocalSegments);
        return create(
                dataDir,
                tablePath,
                tabletDir,
                conf,
                rollExpiredActiveSegmentEnabled,
                serverMetricGroup,
                recoveryPoint,
                scheduler,
                new TableConfig(tableProperties),
                isChangelog,
                clock,
                isCleanShutdown);
    }

    /** Register metrics for this log tablet in the metric group. */
    public void registerMetrics(BucketMetricGroup bucketMetricGroup) {
        MetricGroup metricGroup = bucketMetricGroup.addGroup("log");
        metricGroup.gauge(
                MetricNames.LOG_NUM_SEGMENTS, () -> localLog.getSegments().numberOfSegments());
        metricGroup.gauge(MetricNames.LOG_START_OFFSET, localLog::getLocalLogStartOffset);
        metricGroup.gauge(MetricNames.LOG_END_OFFSET, localLog::getLocalLogEndOffset);
    }

    public long logSize() {
        return localLog.getSegments().sizeInBytes();
    }

    public long logicalStorageSize() {
        if (remoteLogEndOffset <= 0L) {
            return localLog.getSegments().sizeInBytes();
        } else {
            return localLog.getSegments().higherSegments(remoteLogEndOffset).stream()
                    .mapToLong(LogSegment::getSizeInBytes)
                    .reduce(remoteLogSize, Long::sum);
        }
    }

    public void updateLeaderEndOffsetSnapshot() {
        synchronized (lock) {
            LOG.info(
                    "Update leaderEndOffsetSnapshot to {} for tb {} while become leader",
                    localLogEndOffset(),
                    localLog.getTableBucket());
            leaderEndOffsetSnapshot = localLog.getLocalLogEndOffset();
        }
    }

    /**
     * Append this message set to the active segment of the local log, assigning offsets and Bucket
     * Leader Epochs.
     */
    public LogAppendInfo appendAsLeader(MemoryLogRecords records) throws Exception {
        return append(records, true);
    }

    /**
     * Appends a single complete batch backed by memory segments. The first segment must contain the
     * entire writable header. The caller must keep all borrowed segments valid until this
     * synchronous call returns.
     */
    public LogAppendInfo appendAsLeader(MultiBytesView bytesView) throws Exception {
        DefaultLogRecordBatch headerBatch = validateSingleBatchBytesView(bytesView);
        LogAppendInfo appendInfo =
                new LogAppendInfo(
                        headerBatch.baseLogOffset(),
                        headerBatch.lastLogOffset(),
                        headerBatch.commitTimestamp(),
                        headerBatch.baseLogOffset(),
                        1,
                        bytesView.getBytesLength(),
                        true);
        return appendValidated(
                appendInfo,
                Collections.singletonList(headerBatch),
                bytesView.getBytesLength(),
                true,
                () ->
                        localLog.append(
                                appendInfo.lastOffset(),
                                appendInfo.maxTimestamp(),
                                appendInfo.startOffsetOfMaxTimestamp(),
                                bytesView));
    }

    /** Append this message set to the active segment of the local log without assigning offsets. */
    public LogAppendInfo appendAsFollower(MemoryLogRecords records) throws Exception {
        return append(records, false);
    }

    /** Read messages from the local log without projection or filter. */
    public FetchDataInfo read(
            long readOffset, int maxLength, FetchIsolation fetchIsolation, boolean minOneMessage)
            throws IOException {
        return read(readOffset, maxLength, fetchIsolation, minOneMessage, null, null);
    }

    /** Read messages from the local log with projection but without filter. */
    public FetchDataInfo read(
            long readOffset,
            int maxLength,
            FetchIsolation fetchIsolation,
            boolean minOneMessage,
            @Nullable FileLogProjection projection)
            throws IOException {
        return read(readOffset, maxLength, fetchIsolation, minOneMessage, projection, null);
    }

    /**
     * Read messages from the local log.
     *
     * @param readOffset the offset to start reading from
     * @param maxLength the maximum number of bytes to read
     * @param fetchIsolation the fetch isolation level
     * @param minOneMessage if true, at least one message is returned even if it exceeds maxLength
     * @param projection the column projection to apply, or null for no projection
     * @param filterContext the filter context for server-side filter pushdown, or null for no
     *     filtering
     */
    public FetchDataInfo read(
            long readOffset,
            int maxLength,
            FetchIsolation fetchIsolation,
            boolean minOneMessage,
            @Nullable FileLogProjection projection,
            @Nullable FilterContext filterContext)
            throws IOException {
        return read(
                readOffset,
                maxLength,
                fetchIsolation,
                minOneMessage,
                projection,
                filterContext,
                Long.MAX_VALUE);
    }

    public FetchDataInfo read(
            long readOffset,
            int maxLength,
            FetchIsolation fetchIsolation,
            boolean minOneMessage,
            @Nullable FileLogProjection projection,
            @Nullable FilterContext filterContext,
            long endOffset)
            throws IOException {
        LogOffsetMetadata maxOffsetMetadata =
                fetchIsolation == FetchIsolation.LOG_END
                        ? localLog.getLocalLogEndOffsetMetadata()
                        : fetchEndMetadata(endOffset);

        return localLog.read(
                readOffset, maxLength, minOneMessage, maxOffsetMetadata, projection, filterContext);
    }

    /**
     * Update the high watermark to a new offset. The new high watermark will be lowed bounded by
     * the log end offset.
     *
     * <p>This is intended to be called by the leader when initializing the high watermark.
     *
     * @param highWatermark the suggested new value for the high watermark.
     */
    public void updateHighWatermark(long highWatermark) {
        LogOffsetMetadata highWatermarkMetadata = new LogOffsetMetadata(highWatermark);
        LogOffsetMetadata endOffsetMetadata = localLog.getLocalLogEndOffsetMetadata();
        LogOffsetMetadata newHighWatermarkMetadata;
        if (highWatermarkMetadata.getMessageOffset() >= endOffsetMetadata.getMessageOffset()) {
            newHighWatermarkMetadata = endOffsetMetadata;
        } else {
            newHighWatermarkMetadata = highWatermarkMetadata;
        }
        updateHighWatermarkMetadata(newHighWatermarkMetadata);
    }

    private void updateHighWatermarkMetadata(LogOffsetMetadata newHighWatermark) {
        if (newHighWatermark.getMessageOffset() < 0) {
            throw new IllegalArgumentException("High watermark offset should be non-negative");
        }
        long previousHighWatermark = highWatermarkMetadata.getMessageOffset();
        synchronized (lock) {
            if (newHighWatermark.getMessageOffset() < highWatermarkMetadata.getMessageOffset()) {
                LOG.warn(
                        "Non-monotonic update of high watermark from {} to {} for bucket {}",
                        highWatermarkMetadata,
                        newHighWatermark,
                        localLog.getTableBucket());
            }
            highWatermarkMetadata = newHighWatermark;
            // TODO log offset listener to update log offset.
        }
        onHighWatermarkUpdated(previousHighWatermark, newHighWatermark.getMessageOffset());
        LOG.trace(
                "Setting high watermark {} for bucket {}",
                newHighWatermark,
                localLog.getTableBucket());
    }

    /**
     * Update the highWatermark to a new value if and only if it is larger than the old value. It is
     * an error to update to a value which is larger than the log end offset.
     *
     * <p>This method is intended to be used by the leader to update the highWatermark after
     * follower fetch offsets have been updated.
     */
    public Optional<LogOffsetMetadata> maybeIncrementHighWatermark(
            LogOffsetMetadata newHighWatermark) throws IOException {
        if (newHighWatermark.getMessageOffset() > localLogEndOffset()) {
            throw new IllegalArgumentException(
                    String.format(
                            "HighWatermark %s update exceeds current log end offset %s",
                            newHighWatermark, localLog.getLocalLogEndOffsetMetadata()));
        }
        synchronized (lock) {
            LogOffsetMetadata oldHighWatermark = fetchHighWatermarkMetadata();
            // Ensure that the highWatermark increases monotonically. We also update the
            // highWatermark when the new offset metadata is on a newer segment, which occurs
            // whenever the log is rolled to a new segment.
            if (oldHighWatermark.getMessageOffset() < newHighWatermark.getMessageOffset()
                    || (oldHighWatermark.getMessageOffset() == newHighWatermark.getMessageOffset()
                            && oldHighWatermark.onOlderSegment(newHighWatermark))) {
                updateHighWatermarkMetadata(newHighWatermark);
                return Optional.of(oldHighWatermark);
            } else {
                return Optional.empty();
            }
        }
    }

    public long lookupOffsetForTimestamp(long startTimestamp) throws IOException {
        long findOffset = localLog.lookupOffsetForTimestamp(startTimestamp);
        if (findOffset == -1L) {
            throw new InvalidTimestampException(
                    String.format(
                            "Lookup offset error for table bucket %s, "
                                    + "the fetch timestamp %s is larger than the max timestamp %s",
                            getTableBucket(), startTimestamp, localLog.getLocalMaxTimestamp()));
        }
        return findOffset;
    }

    private void updateRemoteLogStartOffset(long remoteLogStartOffset) {
        long prev = this.remoteLogStartOffset;
        if (prev == Long.MAX_VALUE || remoteLogStartOffset > prev) {
            this.remoteLogStartOffset = remoteLogStartOffset;
        }
    }

    /** Updates the size of the log segments currently retained in remote storage. */
    public void updateRemoteLogSize(long remoteLogSize) {
        this.remoteLogSize = remoteLogSize;
    }

    /**
     * Updates the remote log offsets from one committed manifest.
     *
     * <p>The remote-readable start and end offsets are published before advancing the copied
     * watermark and deleting local segments. This prevents fetches from observing locally deleted
     * offsets before the corresponding remote range becomes readable. Local segments are cleaned up
     * at most once.
     */
    public void updateRemoteLogOffsets(
            long newRemoteLogStartOffset, long remoteLogEndOffset, long highestCopiedEndOffset) {
        updateRemoteLogStartOffset(newRemoteLogStartOffset);

        boolean shouldCleanup = false;
        if ((remoteLogEndOffset == -1L && this.remoteLogEndOffset != -1L)
                || remoteLogEndOffset > this.remoteLogEndOffset) {
            this.remoteLogEndOffset = remoteLogEndOffset;
            shouldCleanup = true;
        }
        if (highestCopiedEndOffset > this.highestCopiedEndOffset) {
            this.highestCopiedEndOffset = highestCopiedEndOffset;
            shouldCleanup = true;
        }
        // The remote-readable end offset should never trail the copied watermark unless the
        // manifest is empty (remoteLogEndOffset == -1). A non-empty manifest with a readable end
        // behind the copied watermark means local segments could be cleaned up beyond the range
        // that is actually readable from remote, which risks an unreadable offset gap.
        if (this.remoteLogEndOffset != -1L
                && this.remoteLogEndOffset < this.highestCopiedEndOffset) {
            LOG.warn(
                    "Remote readable end offset {} is behind copied watermark {} for bucket {}; "
                            + "local cleanup will be bounded by the readable end offset.",
                    this.remoteLogEndOffset,
                    this.highestCopiedEndOffset,
                    getTableBucket());
        }
        if (shouldCleanup) {
            deleteSegmentsAlreadyExistsInRemote();
        }
    }

    /**
     * Advances the minimum retain offset monotonically.
     *
     * <p>Updates may arrive concurrently from replica recovery, coordinator snapshot notifications,
     * and follower fetch processing, while log cleanup reads the value from a different thread.
     * {@link AtomicLong} provides cross-thread visibility and makes the check-and-update atomic.
     * The CAS loop implements a monotonic maximum: if another updater changes the value after it
     * was read, the loop reloads the latest value and retries only when this update is still
     * larger. This prevents a delayed, smaller offset from overwriting a newer retention boundary.
     */
    public void updateMinRetainOffset(long minRetainOffset) {
        long currentMinRetainOffset = this.minRetainOffset.get();
        while (minRetainOffset > currentMinRetainOffset) {
            if (this.minRetainOffset.compareAndSet(currentMinRetainOffset, minRetainOffset)) {
                // try to delete the old segments that are not needed.
                deleteSegmentsAlreadyExistsInRemote();
                return;
            }
            currentMinRetainOffset = this.minRetainOffset.get();
        }
    }

    @VisibleForTesting
    boolean isRollExpiredActiveSegmentEnabled() {
        return rollExpiredActiveSegmentEnabled.get();
    }

    public int getTieredLogLocalSegments() {
        return tieredLogLocalSegments;
    }

    /** Returns the effective TTL used by local log segment cleanup, in milliseconds. */
    public long getEffectiveLocalLogTtlMs() {
        return effectiveLocalLogTtlMs;
    }

    /** Records the last observed snapshot ID for Iceberg and the highest ID for other formats. */
    public void updateLakeTableSnapshotId(long snapshotId) {
        if (dataLakeFormat == DataLakeFormat.ICEBERG) {
            // A newer Iceberg snapshot can have a smaller ID. A late notification may leave
            // this ID stale, but it cannot roll back the independently tracked lake offsets.
            this.lakeTableSnapshotId = snapshotId;
        } else if (snapshotId > this.lakeTableSnapshotId) {
            this.lakeTableSnapshotId = snapshotId;
        }
    }

    public void updateLakeLogStartOffset(long lakeHouseLogStartOffset) {
        long prev = this.lakeLogStartOffset;
        if (prev == Long.MAX_VALUE || lakeHouseLogStartOffset > prev) {
            this.lakeLogStartOffset = lakeHouseLogStartOffset;
        }
    }

    public void updateLakeLogEndOffset(long lakeLogEndOffset) {
        if (lakeLogEndOffset > this.lakeLogEndOffset) {
            this.lakeLogEndOffset = lakeLogEndOffset;
            if (HISTORICAL_PARTITION_VALUE.equals(physicalPath.getPartitionName())) {
                // Historical replicas recover from lake progress and do not create KV snapshots
                // that would otherwise advance the WAL retention boundary.
                updateMinRetainOffset(lakeLogEndOffset);
            }
            // Lake-tiering progress advanced via the end offset; re-estimate the pending start
            // time so the lag is corrected (and cleared once caught up) even when the lake max
            // timestamp is not updated in the same notification.
            onLakeProgressUpdated();
        }
    }

    public void updateLakeMaxTimestamp(long lakeMaxTimestamp) {
        if (lakeMaxTimestamp > this.lakeMaxTimestamp) {
            this.lakeMaxTimestamp = lakeMaxTimestamp;
            onLakeProgressUpdated();
        }
    }

    private void onHighWatermarkUpdated(long previousHighWatermark, long currentHighWatermark) {
        if (!isDataLakeEnabled) {
            return;
        }
        long firstPendingOffset = Math.max(lakeLogEndOffset, localLogStartOffset());
        boolean hadPendingBeforeUpdate = firstPendingOffset < previousHighWatermark;
        boolean hasPendingAfterUpdate = firstPendingOffset < currentHighWatermark;
        if (!hasPendingAfterUpdate) {
            clearPendingStartTime();
        } else if (!hadPendingBeforeUpdate) {
            markPendingStartTimeNow();
        }
    }

    private void onLakeProgressUpdated() {
        if (!hasPendingLakeTieringRecords()) {
            clearPendingStartTime();
            return;
        }
        long timestampLag = getTimestampLag();
        if (timestampLag < 0L) {
            return;
        }
        long candidatePendingStartTimeMs = Math.max(0L, clock.milliseconds() - timestampLag);
        advancePendingStartTime(candidatePendingStartTimeMs);
    }

    private boolean hasPendingLakeTieringRecords() {
        return Math.max(lakeLogEndOffset, localLogStartOffset()) < getHighWatermark();
    }

    private void clearPendingStartTime() {
        estimatedPendingStartTimeMs = -1L;
    }

    private void markPendingStartTimeNow() {
        estimatedPendingStartTimeMs = clock.milliseconds();
    }

    private void advancePendingStartTime(long candidatePendingStartTimeMs) {
        estimatedPendingStartTimeMs =
                Math.max(estimatedPendingStartTimeMs, candidatePendingStartTimeMs);
    }

    public void loadWriterSnapshot(long lastOffset) throws IOException {
        synchronized (lock) {
            rebuildWriterState(lastOffset, writerStateManager);
            updateHighWatermark(localLog.getLocalLogEndOffsetMetadata().getMessageOffset());
        }
    }

    /**
     * Deletes eligible local segments that have already been copied to remote storage.
     *
     * <p>For a non-empty manifest, cleanup never advances past the remote-readable end offset. An
     * empty manifest keeps using the copied watermark so retention can continue after all remote
     * segments have expired.
     */
    public void deleteSegmentsAlreadyExistsInRemote() {
        long cleanupToOffset =
                remoteLogEndOffset == -1L
                        ? highestCopiedEndOffset
                        : Math.min(remoteLogEndOffset, highestCopiedEndOffset);
        cleanupSegments(cleanupToOffset, this::cleanupTieredSegments);
    }

    /**
     * Deletes inactive local segments and rolls eligible active segments that have expired
     * according to the local log TTL.
     *
     * <p>When remote log tiering is enabled, segment deletion is bounded by the highest offset
     * copied to remote storage. Otherwise, segment deletion is bounded by the high watermark.
     * Active-segment rolling does not require previous uploads.
     */
    public void deleteExpiredSegments() {
        long cleanupToOffset = remoteLogEnabled ? highestCopiedEndOffset : getHighWatermark();
        cleanupSegments(cleanupToOffset, this::cleanupExpiredSegments);
    }

    private LogOffsetMetadata fetchEndMetadata(long endOffset) throws IOException {
        LogOffsetMetadata hw = fetchHighWatermarkMetadata();
        if (endOffset >= hw.getMessageOffset()) {
            return hw;
        }
        return convertToOffsetMetadataOrThrow(Math.max(localLogStartOffset(), endOffset));
    }

    /**
     * Fully materialize and return an offset snapshot including segment position info. This method
     * will update the LogOffsetMetadata for the high watermark if they are message-only. Throws an
     * offset out of range error if the segment info cannot be loaded.
     */
    public LogOffsetSnapshot fetchOffsetSnapshot(long endOffset) throws IOException {
        LogOffsetMetadata highWatermark = fetchEndMetadata(endOffset);
        return new LogOffsetSnapshot(
                logStartOffset(),
                localLogStartOffset(),
                localLog.getLocalLogEndOffsetMetadata(),
                highWatermark);
    }

    private void cleanupSegments(
            long requestedCleanupToOffset, SegmentCleanupAction cleanupAction) {
        if (requestedCleanupToOffset > getHighWatermark()) {
            LOG.warn(
                    "Ignore the delete segments action for bucket {} while the input cleanUpToOffset {} "
                            + "is larger than the current highWatermark {}",
                    getTableBucket(),
                    requestedCleanupToOffset,
                    getHighWatermark());
            return;
        }

        try {
            // Cleanup actions enforce the deletion boundary per segment. Even when it is below
            // the local start offset, TTL cleanup must be able to roll the first segment for
            // upload.
            // shouldn't clean up segments that will be used by kv recovery.
            long effectiveCleanupToOffset =
                    Math.min(minRetainOffset.get(), requestedCleanupToOffset);
            cleanupAction.cleanup(effectiveCleanupToOffset);
        } catch (IOException e) {
            LOG.error(
                    "Failed to delete the local log segments to cleanUpToOffset {} for table-bucket {}.",
                    requestedCleanupToOffset,
                    getTableBucket(),
                    e);
            // do not re-throw exception as it is not critical.
        }
    }

    /**
     * Get the offset and metadata for the current high watermark. If offset metadata is not known,
     * this will do a lookup in the index and cache the result.
     */
    LogOffsetMetadata fetchHighWatermarkMetadata() throws IOException {
        localLog.checkIfMemoryMappedBufferClosed();
        LogOffsetMetadata offsetMetadata = highWatermarkMetadata;
        if (offsetMetadata.messageOffsetOnly()) {
            synchronized (lock) {
                LogOffsetMetadata fullOffset = convertToOffsetMetadataOrThrow(getHighWatermark());
                updateHighWatermarkMetadata(fullOffset);
                return fullOffset;
            }
        } else {
            return offsetMetadata;
        }
    }

    /**
     * Given a message offset, find its corresponding offset metadata in the log. If the message
     * offset is out of range, throw an {@link LogOffsetOutOfRangeException}
     */
    private LogOffsetMetadata convertToOffsetMetadataOrThrow(long offset) throws IOException {
        return localLog.convertToOffsetMetadataOrThrow(offset);
    }

    private DefaultLogRecordBatch validateSingleBatchBytesView(MultiBytesView bytesView) {
        BytesView[] views = checkNotNull(bytesView, "bytesView").getBytesViews();
        if (views.length == 0) {
            throw new CorruptRecordException("Empty record batch");
        }
        List<MemorySegmentBytesView> segments = new ArrayList<>(views.length);
        long totalSize = 0L;
        for (BytesView view : views) {
            if (!(view instanceof MemorySegmentBytesView)) {
                throw new CorruptRecordException("Expected a memory-backed record batch");
            }
            MemorySegmentBytesView part = (MemorySegmentBytesView) view;
            MemorySegment segment = part.getMemorySegment();
            int pos = part.getPosition();
            int len = part.getBytesLength();
            if (pos < 0 || len < 0 || pos > segment.size() - len) {
                throw new CorruptRecordException("Invalid record batch segment range");
            }
            segments.add(part);
            totalSize += len;
        }
        if (totalSize <= 0
                || totalSize > Integer.MAX_VALUE
                || totalSize != bytesView.getBytesLength()) {
            throw new CorruptRecordException("Invalid record batch size: " + totalSize);
        }
        MemorySegmentBytesView first = segments.get(0);
        if (first.getBytesLength() < HEADER_SIZE_UP_TO_MAGIC) {
            throw new CorruptRecordException("Missing record batch magic");
        }
        byte magic = first.getMemorySegment().get(first.getPosition() + MAGIC_OFFSET);
        int headerSize;
        try {
            headerSize = recordBatchHeaderSize(magic);
        } catch (IllegalArgumentException e) {
            throw new CorruptRecordException("Invalid record batch magic: " + magic, e);
        }
        if (first.getBytesLength() < headerSize) {
            throw new CorruptRecordException("Truncated record batch header");
        }
        // Like FileLogInputStream#loadBatchHeader(), use this batch only for fixed-header
        // metadata. Validation, iteration, equality, hashing and toString require contiguous data.
        DefaultLogRecordBatch headerBatch = new DefaultLogRecordBatch();
        headerBatch.pointTo(first.getMemorySegment(), first.getPosition());
        if (headerBatch.sizeInBytes() != (int) totalSize) {
            throw new CorruptRecordException("Record batch length does not match view size");
        }
        if (headerBatch.checksum() != Crc32C.compute(segments, schemaIdOffset(magic))) {
            throw new CorruptRecordException("Invalid record batch checksum");
        }
        return headerBatch;
    }

    /**
     * Append this message set to the active segment of the local log, rolling over to a fresh
     * segment if necessary.
     *
     * <p>This method will generally be responsible for assigning offsets to the messages, however
     * if the appendAsLeader=false flag is passed we will only check that the existing offsets are
     * valid.
     */
    private LogAppendInfo append(MemoryLogRecords records, boolean appendAsLeader)
            throws Exception {
        LogAppendInfo appendInfo = analyzeAndValidateRecords(records);

        // return if we have no valid records.
        if (appendInfo.shallowCount() == 0) {
            return appendInfo;
        }

        // trim any invalid bytes or partial messages before appending it to the on-disk log.
        MemoryLogRecords validRecords = trimInvalidBytes(records, appendInfo);
        return appendValidated(
                appendInfo,
                validRecords.batches(),
                validRecords.sizeInBytes(),
                appendAsLeader,
                () ->
                        localLog.append(
                                appendInfo.lastOffset(),
                                appendInfo.maxTimestamp(),
                                appendInfo.startOffsetOfMaxTimestamp(),
                                validRecords));
    }

    private LogAppendInfo appendValidated(
            LogAppendInfo appendInfo,
            Iterable<LogRecordBatch> batches,
            int sizeInBytes,
            boolean appendAsLeader,
            ThrowingRunnable<IOException> appender)
            throws Exception {
        synchronized (lock) {
            localLog.checkIfMemoryMappedBufferClosed();
            if (appendAsLeader) {
                long offset = localLog.getLocalLogEndOffset();
                // assign offsets to the message set.
                appendInfo.setFirstOffset(offset);

                AssignResult result =
                        assignOffsetAndTimestamp(
                                batches,
                                offset,
                                Math.max(localLog.getLocalMaxTimestamp(), clock.milliseconds()));
                appendInfo.setLastOffset(result.lastOffset);
                appendInfo.setMaxTimestamp(result.maxTimestamp);
                appendInfo.setStartOffsetOfMaxTimestamp(result.startOffsetOfMaxTimestampMs);
            } else {
                if (!appendInfo.offsetsMonotonic()) {
                    throw new FlussRuntimeException("Out of order offsets found.");
                }
            }

            // maybe roll the log if this segment is full.
            maybeRoll(sizeInBytes, appendInfo);

            // now that we have valid records, offsets assigned, we need to validate the idempotent
            // state of the writers and collect some metadata.
            Either<WriterStateEntry.BatchMetadata, Collection<WriterAppendInfo>> validateResult =
                    analyzeAndValidateWriterState(batches, appendAsLeader);

            if (validateResult.isLeft()) {
                // have duplicated batch metadata, skip the append and update append info.
                WriterStateEntry.BatchMetadata duplicatedBatch = validateResult.left();
                long startOffset = duplicatedBatch.firstOffset();
                if (appendAsLeader) {
                    appendInfo.setFirstOffset(startOffset);
                    appendInfo.setLastOffset(duplicatedBatch.lastOffset);
                    appendInfo.setMaxTimestamp(duplicatedBatch.timestamp);
                    appendInfo.setStartOffsetOfMaxTimestamp(startOffset);
                    appendInfo.setDuplicated(true);
                } else {
                    String errorMsg =
                            String.format(
                                    "Found duplicated batch for table bucket %s, duplicated offset is %s, "
                                            + "writer id is %s and batch sequence is: %s",
                                    getTableBucket(),
                                    duplicatedBatch.lastOffset,
                                    duplicatedBatch.writerId,
                                    duplicatedBatch.batchSequence);
                    LOG.error(errorMsg);
                    throw new DuplicateSequenceException(errorMsg);
                }
            } else {
                // Append the records, and increment the local log end offset immediately after
                // append because write to the transaction index below may fail, and we want to
                // ensure that the offsets of future appends still grow monotonically.
                appender.run();
                updateHighWatermarkWithLogEndOffset();

                // update the writer state.
                Collection<WriterAppendInfo> updatedWriters = validateResult.right();
                updatedWriters.forEach(writerStateManager::update);

                // always update the last writer id map offset so that the snapshot reflects
                // the current offset even if there isn't any idempotent data being written.
                writerStateManager.updateMapEndOffset(appendInfo.lastOffset() + 1);

                // todo update the first unstable offset (which is used to compute lso)

                LOG.trace(
                        "Appended message set with last offset: {}, first offset {}, next offset: {} "
                                + "and size {} bytes for bucket {}",
                        appendInfo.lastOffset(),
                        appendInfo.firstOffset(),
                        localLog.getLocalLogEndOffset(),
                        sizeInBytes,
                        getTableBucket());

                if (localLog.unflushedMessages() >= logFlushIntervalMessages) {
                    flush(false);
                }
            }
            return appendInfo;
        }
    }

    private void updateHighWatermarkWithLogEndOffset() {
        // Update the high watermark in case it has gotten ahead of the log end offset following a
        // truncation or if a new segment has been rolled and the offset metadata needs to be
        // updated.
        if (getHighWatermark() >= localLog.getLocalLogEndOffset()) {
            updateHighWatermarkMetadata(localLog.getLocalLogEndOffsetMetadata());
        }
    }

    private AssignResult assignOffsetAndTimestamp(
            Iterable<LogRecordBatch> batches, long baseLogOffset, long commitTimestamp) {
        long initialOffset = baseLogOffset;
        for (LogRecordBatch batch : batches) {
            if (batch instanceof DefaultLogRecordBatch) {
                DefaultLogRecordBatch defaultLogRecordBatch = (DefaultLogRecordBatch) batch;
                defaultLogRecordBatch.setBaseLogOffset(initialOffset);
                defaultLogRecordBatch.setCommitTimestamp(commitTimestamp);
            } else {
                throw new FlussRuntimeException(
                        "Currently, we only support DefaultLogRecordBatch.");
            }

            initialOffset = batch.nextLogOffset();
        }

        return new AssignResult(initialOffset - 1, commitTimestamp, baseLogOffset);
    }

    /** Flush all local log segments. */
    public void flush(boolean forceFlushActiveSegment) throws IOException {
        flush(localLog.getLocalLogEndOffset(), forceFlushActiveSegment);
    }

    /**
     * Flush local log segments for all offsets up to offset - 1.
     *
     * @param offset The offset to flush up to (non-inclusive); the new recovery point
     */
    void flushUptoOffsetExclusive(long offset) {
        try {
            flush(offset, false);
        } catch (IOException e) {
            throw new LogStorageException(e);
        }
    }

    /**
     * Flush local log segments for all offsets up to offset-1 if includingOffset=false; up to
     * offset if includingOffset=true. The recovery point is set to offset.
     */
    private void flush(long offset, boolean includingOffset) throws IOException {
        long flushOffset = includingOffset ? offset + 1 : offset;
        String includingOffsetStr = includingOffset ? "inclusive" : "exclusive";

        if (flushOffset > localLog.getRecoveryPoint()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug(
                        "Flushing log up to offset {} ({}) with recovery point {}, unflushed: {}, for bucket {}",
                        offset,
                        includingOffsetStr,
                        flushOffset,
                        localLog.unflushedMessages(),
                        getTableBucket());
            }

            localLog.flush(flushOffset);

            synchronized (lock) {
                localLog.markFlushed(offset);
            }
        }
    }

    private void maybeRoll(int messageSize, LogAppendInfo appendInfo) throws Exception {
        synchronized (lock) {
            LogSegment segment = localLog.getSegments().activeSegment();

            if (segment.shouldRoll(
                    new RollParams(maxSegmentFileSize, appendInfo.lastOffset(), messageSize))) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug(
                            "Rolling new log segment for bucket {} (log_size = {}/{}), offset_index_size = {}/{}, "
                                    + "time_index_size = {}/{}",
                            getTableBucket(),
                            segment.getSizeInBytes(),
                            maxSegmentFileSize,
                            segment.offsetIndex().entries(),
                            segment.offsetIndex().maxEntries(),
                            segment.timeIndex().entries(),
                            segment.timeIndex().maxEntries());
                }

                roll(Optional.of(appendInfo.firstOffset()));
            }
        }
    }

    /**
     * Roll the local log over to a new active segment starting with the expectedNextOffset (when
     * provided), or localLog.logEndOffset otherwise. This will trim the index to the exact size of
     * the number of entries it currently contains.
     */
    @VisibleForTesting
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    public void roll(Optional<Long> expectedNextOffset) throws IOException {
        synchronized (lock) {
            LogSegment segment = localLog.roll(expectedNextOffset);
            // Take a snapshot of the writer state to facilitate recovery. It is useful to have
            // the snapshot offset align with the new segment offset since this ensures we can
            // recover the segment by beginning with the corresponding snapshot file and scanning
            // the segment data. Because the segment base offset may actually be ahead of the
            // current writer state end offset (which corresponds to the log end offset),
            // we manually override the state offset here prior to taking the snapshot.
            writerStateManager.updateMapEndOffset(segment.getBaseOffset());
            writerStateManager.takeSnapshot();
            updateHighWatermarkWithLogEndOffset();

            scheduler.scheduleOnce(
                    "flush-log",
                    () -> {
                        flushUptoOffsetExclusive(segment.getBaseOffset());
                    });
        }
    }

    /** Truncate this log so that it ends with the greatest offset < targetOffset. */
    boolean truncateTo(long targetOffset) throws LogStorageException {
        if (targetOffset < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "Cannot truncate bucket %s to a negative offset %s",
                            getTableBucket(), targetOffset));
        }

        if (targetOffset >= localLog.getLocalLogEndOffset()) {
            LOG.info(
                    "Truncate to {} for bucket {} has no effect as the largest offset in the log is {}.",
                    targetOffset,
                    getTableBucket(),
                    localLog.getLocalLogEndOffset() - 1);
            return false;
        } else {
            LOG.info("Truncating to offset {} for bucket {}", targetOffset, getTableBucket());
            synchronized (lock) {
                try {
                    localLog.checkIfMemoryMappedBufferClosed();
                    if (localLog.getSegments()
                            .firstSegmentBaseOffset()
                            .filter(offset -> offset > targetOffset)
                            .isPresent()) {
                        truncateFullyAndStartAt(targetOffset);
                    } else {
                        List<LogSegment> deletedSegments = localLog.truncateTo(targetOffset);

                        deleteWriterSnapshots(deletedSegments, writerStateManager);
                        rebuildWriterState(targetOffset, writerStateManager);

                        if (getHighWatermark() >= localLog.getLocalLogEndOffset()) {
                            updateHighWatermark(localLog.getLocalLogEndOffset());
                        }
                    }

                    return true;
                } catch (IOException e) {
                    throw new LogStorageException(
                            String.format(
                                    "Error while truncating log for bucket %s to offset %s.",
                                    getTableBucket(), targetOffset),
                            e);
                }
            }
        }
    }

    /** Initializes an unused local log, or accepts a retry at the same empty boundary. */
    void initializeEmptyLocalTail(long endOffset) {
        synchronized (lock) {
            checkArgument(endOffset >= 0L, "Invalid initial log offset %s.", endOffset);
            long startOffset = localLogStartOffset();
            long currentEndOffset = localLogEndOffset();
            checkState(
                    startOffset == currentEndOffset
                            && getHighWatermark() == currentEndOffset
                            && (currentEndOffset == 0L || currentEndOffset == endOffset),
                    "Cannot initialize nonempty or conflicting local log for %s at offset %s.",
                    getTableBucket(),
                    endOffset);
            if (currentEndOffset != endOffset) {
                truncateFullyAndStartAt(endOffset);
            }
        }
    }

    /** Delete all data in the log and start at the new offset. */
    void truncateFullyAndStartAt(long newOffset) throws LogStorageException {
        LOG.debug("Truncate and start at offset {} for bucket {}", newOffset, getTableBucket());
        synchronized (lock) {
            try {
                localLog.truncateFullyAndStartAt(newOffset);
                writerStateManager.truncateFullyAndStartAt(newOffset);
                rebuildWriterState(newOffset, writerStateManager);
                updateHighWatermark(localLog.getLocalLogEndOffset());
            } catch (IOException e) {
                throw new LogStorageException(
                        String.format(
                                "Error while truncating log for bucket %s to offset %s.",
                                getTableBucket(), newOffset),
                        e);
            }
        }
    }

    /**
     * Completely delete the local log directory and all contents form the file system with no
     * delay.
     */
    void drop() {
        synchronized (lock) {
            try {
                localLog.checkIfMemoryMappedBufferClosed();
                writerExpireCheck.cancel(true);
                localLog.deleteAllSegments();
                localLog.deleteEmptyDir();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    public List<LogSegment> logSegments(long from, long to) {
        synchronized (lock) {
            return localLog.getSegments().values(from, to);
        }
    }

    /** All the log segments in this log ordered from oldest to newest. */
    public List<LogSegment> logSegments() {
        synchronized (lock) {
            return localLog.getSegments().values();
        }
    }

    public void close() {
        LOG.debug("close log tablet for bucket {}", getTableBucket());
        synchronized (lock) {
            localLog.checkIfMemoryMappedBufferClosed();
            writerExpireCheck.cancel(true);
            try {
                writerStateManager.takeSnapshot();
            } catch (IOException e) {
                LOG.error("Error while taking writer snapshot for bucket {}.", getTableBucket(), e);
            }
            localLog.close();
        }
    }

    private MemoryLogRecords trimInvalidBytes(MemoryLogRecords records, LogAppendInfo info) {
        int validBytes = info.validBytes();
        if (validBytes < 0) {
            throw new CorruptRecordException(
                    String.format(
                            "Cannot append record batch with illegal length %s to log "
                                    + "for %s. A possible cause is a corrupted produce request.",
                            validBytes, localLog.getTableBucket()));
        }

        if (validBytes == records.sizeInBytes()) {
            return records;
        } else {
            // trim invalid bytes.
            return MemoryLogRecords.readableRecords(records, validBytes);
        }
    }

    private LogAppendInfo analyzeAndValidateRecords(MemoryLogRecords records) {
        int shallowMessageCount = 0;
        int validBytesCount = 0;
        long firstOffset = -1L;
        long lastOffset = -1L;
        long maxTimestamp = -1L;
        long startOffsetOfMaxTimestamp = -1L;
        boolean monotonic = true;
        boolean readFirstMessage = false;

        for (LogRecordBatch batch : records.batches()) {
            try {
                batch.ensureValid();
            } catch (CorruptMessageException | IllegalArgumentException e) {
                throw new CorruptRecordException(
                        String.format(
                                "Record is corrupt in table bucket %s: %s",
                                localLog.getTableBucket(), e.getMessage()),
                        e);
            }
            if (!readFirstMessage) {
                firstOffset = batch.baseLogOffset();
                readFirstMessage = true;
            }

            if (lastOffset >= batch.lastLogOffset()) {
                monotonic = false;
            }

            lastOffset = batch.lastLogOffset();

            int batchSize = batch.sizeInBytes();
            long batchAppendTimestamp = batch.commitTimestamp();
            if (batchAppendTimestamp > maxTimestamp) {
                maxTimestamp = batchAppendTimestamp;
                startOffsetOfMaxTimestamp = batch.baseLogOffset();
            }

            shallowMessageCount += 1;
            validBytesCount += batchSize;
        }

        return new LogAppendInfo(
                firstOffset,
                lastOffset,
                maxTimestamp,
                startOffsetOfMaxTimestamp,
                shallowMessageCount,
                validBytesCount,
                monotonic);
    }

    /** Returns either the duplicated batch metadata (left) or the updated writers (right). */
    private Either<WriterStateEntry.BatchMetadata, Collection<WriterAppendInfo>>
            analyzeAndValidateWriterState(
                    Iterable<LogRecordBatch> batches, boolean isAppendAsLeader) {
        Map<Long, WriterAppendInfo> updatedWriters = new HashMap<>();

        for (LogRecordBatch batch : batches) {
            if (batch.hasWriterId()) {
                // if this is a write request, there will be up to 5 batches which could
                // have been duplicated. If we find a duplicate, we return the metadata of the
                // appended batch to the writer.
                Optional<WriterStateEntry> maybeLastEntry =
                        writerStateManager.lastEntry(batch.writerId());
                Optional<WriterStateEntry.BatchMetadata> duplicateBatch =
                        maybeLastEntry.flatMap(entry -> entry.findDuplicateBatch(batch));
                if (duplicateBatch.isPresent()) {
                    return Either.left(duplicateBatch.get());
                }

                // update write append info.
                updateWriterAppendInfo(
                        writerStateManager,
                        batch,
                        updatedWriters,
                        isAppendAsLeader,
                        WriterAppendInfo.SequenceValidation.ENFORCE,
                        clock.milliseconds());
            }
        }

        return Either.right(updatedWriters.values());
    }

    @VisibleForTesting
    public void removeExpiredWriter(long currentTimeMs) {
        synchronized (lock) {
            writerStateManager.removeExpiredWriters(currentTimeMs);
        }
    }

    /**
     * Rebuild writer state until lastOffset. This method may be called from the recovery code path,
     * and thus must be free of all side effects, i.e. it must not update any log-specific state.
     */
    private void rebuildWriterState(long lastOffset, WriterStateManager writerStateManager)
            throws IOException {
        synchronized (lock) {
            localLog.checkIfMemoryMappedBufferClosed();
            // TODO, Here, we use 0 as the logStartOffset passed into rebuildWriterState. The reason
            // is that the current implementation of logStartOffset in Fluss is not yet fully
            // refined, and there may be cases where logStartOffset is not updated. As a result,
            // logStartOffset is not yet reliable. Once the issue with correctly updating
            // logStartOffset is resolved in issue https://github.com/apache/fluss/issues/744, we
            // can use logStartOffset here.
            // Additionally, using 0 versus using logStartOffset does not affect correctness—they
            // both can restore the complete WriterState. The only difference is that using
            // logStartOffset can potentially skip over more segments.
            rebuildWriterState(
                    writerStateManager,
                    localLog.getSegments(),
                    0,
                    lastOffset,
                    false,
                    clock.milliseconds());
        }
    }

    private void cleanupTieredSegments(long endOffset) throws IOException {
        synchronized (lock) {
            List<LogSegment> deletableSegments = deletableTieredSegments(endOffset);
            if (!deletableSegments.isEmpty()) {
                deleteSegments(deletableSegments, SegmentDeletionReason.LOG_MOVE_TO_REMOTE);
            }
        }
    }

    private void cleanupExpiredSegments(long endOffset) throws IOException {
        synchronized (lock) {
            List<LogSegment> logSegments = localLog.getSegments().values();
            if (logSegments.isEmpty()) {
                return;
            }

            long now = clock.milliseconds();
            // TTL can be hot-updated, we need a snapshot of the TTL to ensure consistent
            long ttlMs = effectiveLocalLogTtlMs;
            List<LogSegment> deletableSegments =
                    deletableExpiredSegments(endOffset, now, logSegments, ttlMs);

            if (deletableSegments.size() == logSegments.size() - 1
                    && shouldRollExpiredActiveSegment(
                            now, logSegments.get(logSegments.size() - 1), ttlMs)) {
                roll(Optional.empty());
            }

            if (!deletableSegments.isEmpty()) {
                deleteSegments(deletableSegments, SegmentDeletionReason.LOG_RETENTION);
            }
        }
    }

    /** Returns uploaded segments that exceed the configured local segment retention count. */
    private List<LogSegment> deletableTieredSegments(long endOffset) {
        if (localLog.getSegments().isEmpty()) {
            return Collections.emptyList();
        }

        // TODO introduce the read reference count to avoid deleting segments while there are
        // readers is in progress.
        List<LogSegment> deletableSegments = new ArrayList<>();
        List<LogSegment> logSegments = localLog.getSegments().values();
        int tieredLogLocalSegments = getTieredLogLocalSegments();

        // ignore the segments configured to be retained
        for (int i = 0; i < logSegments.size() - tieredLogLocalSegments; i++) {
            if (logSegments.get(i + 1).getBaseOffset() <= endOffset) {
                deletableSegments.add(logSegments.get(i));
            } else {
                break;
            }
        }
        return deletableSegments;
    }

    /** Returns the contiguous prefix of expired inactive segments eligible for deletion. */
    private List<LogSegment> deletableExpiredSegments(
            long endOffset, long now, List<LogSegment> logSegments, long ttlMs) throws IOException {
        List<LogSegment> deletableSegments = new ArrayList<>();
        for (int i = 0; i < logSegments.size() - 1; i++) {
            if (logSegments.get(i + 1).getBaseOffset() > endOffset
                    || !isSegmentExpired(now, logSegments.get(i), ttlMs)) {
                break;
            }
            deletableSegments.add(logSegments.get(i));
        }
        return deletableSegments;
    }

    /** Returns whether the active segment is non-empty, expired, and fully committed. */
    private boolean shouldRollExpiredActiveSegment(long now, LogSegment activeSegment, long ttlMs)
            throws IOException {
        return rollExpiredActiveSegmentEnabled.get()
                && activeSegment.getSizeInBytes() > 0
                && isSegmentExpired(now, activeSegment, ttlMs)
                && getHighWatermark() >= localLogEndOffset();
    }

    @FunctionalInterface
    private interface SegmentCleanupAction {
        void cleanup(long endOffset) throws IOException;
    }

    private boolean isSegmentExpired(long now, LogSegment segment, long ttlMs) throws IOException {
        if (ttlMs <= 0L) {
            return false;
        }
        return now - segment.maxTimestampSoFar() > ttlMs;
    }

    private void deleteSegments(List<LogSegment> deletableSegments, SegmentDeletionReason reason)
            throws IOException {
        localLog.checkIfMemoryMappedBufferClosed();
        localLog.removeAndDeleteSegments(deletableSegments, reason);
        deleteWriterSnapshots(deletableSegments, writerStateManager);
    }

    private static void updateWriterAppendInfo(
            WriterStateManager writerStateManager,
            LogRecordBatch batch,
            Map<Long, WriterAppendInfo> writers,
            boolean isAppendAsLeader,
            WriterAppendInfo.SequenceValidation sequenceValidation,
            long currentTimeMs) {
        long writerId = batch.writerId();
        // update writers.
        WriterAppendInfo appendInfo =
                writers.computeIfAbsent(writerId, id -> writerStateManager.prepareUpdate(writerId));
        appendInfo.append(
                batch,
                writerStateManager.isWriterInBatchExpired(currentTimeMs, batch),
                isAppendAsLeader,
                sequenceValidation);
    }

    static void rebuildWriterState(
            WriterStateManager writerStateManager,
            LogSegments segments,
            long logStartOffset,
            long lastOffset,
            boolean reloadFromCleanShutdown,
            long currentTimeMs)
            throws IOException {
        List<Optional<Long>> offsetsToSnapshot = new ArrayList<>();
        if (!segments.isEmpty()) {
            long lastSegmentBaseOffset = segments.lastSegment().get().getBaseOffset();
            Optional<Long> nextLatestSegmentBaseOffset =
                    segments.lowerSegment(lastSegmentBaseOffset).map(LogSegment::getBaseOffset);
            offsetsToSnapshot.add(nextLatestSegmentBaseOffset);
            offsetsToSnapshot.add(Optional.of(lastSegmentBaseOffset));
            offsetsToSnapshot.add(Optional.of(lastOffset));
        } else {
            offsetsToSnapshot.add(Optional.of(lastOffset));
        }
        LOG.info(
                "Loading writer state for bucket {} till offset {}",
                segments.getTableBucket(),
                lastOffset);
        // We want to avoid unnecessary scanning of the log to build the writer state when the
        // tablet server is being upgraded. The basic idea is to use the absence of writer
        // snapshot files to detect the upgrade case, but we have to be careful not to assume too
        // much in the presence of tablet server failures. The most common upgrade cases in
        // which we expect to find no snapshots are the following:
        //
        // 1. The tablet server has been upgraded, the table is on the new message format, and we
        // had a clean shutdown.
        //
        // If we hit either of these cases, we skip writer state loading and write a new
        // snapshot at the log end offset (see below). The next time the log is reloaded, we will
        // load writer state using this snapshot (or later snapshots). Otherwise, if there is
        // no snapshot file, then we have to rebuild writer state from the first segment.
        if (!writerStateManager.latestSnapshotOffset().isPresent() && reloadFromCleanShutdown) {
            // To avoid an expensive scan through all the segments, we take empty snapshots from
            // the start of the last two segments and the last offset. This should avoid the full
            // scan in the case that the log needs truncation.
            for (Optional<Long> offset : offsetsToSnapshot) {
                if (offset.isPresent()) {
                    writerStateManager.updateMapEndOffset(offset.get());
                    writerStateManager.takeSnapshot();
                }
            }
        } else {
            LOG.info(
                    "Reloading from writer snapshot and rebuilding writer state for bucket {} from offset {}",
                    segments.getTableBucket(),
                    lastOffset);
            boolean isEmptyBeforeTruncation =
                    writerStateManager.isEmpty() && writerStateManager.mapEndOffset() >= lastOffset;
            long writerStateLoadStart = System.currentTimeMillis();
            writerStateManager.truncateAndReload(logStartOffset, lastOffset, currentTimeMs);
            long segmentRecoveryStart = System.currentTimeMillis();

            // Only do the potentially expensive reloading if the last snapshot offset is lower than
            // the log end offset (which would be the case on first startup) and there were active
            // writers prior to truncation (which could be the case if truncating after initial
            // loading). If there weren't, then truncating shouldn't change that fact (although it
            // could cause a writer id to expire earlier than expected), and we can skip the
            // loading. This is an optimization for users which are not yet using idempotent
            // features yet.
            if (lastOffset > writerStateManager.mapEndOffset() && !isEmptyBeforeTruncation) {
                Optional<LogSegment> segmentOfLastOffset = segments.floorSegment(lastOffset);

                List<LogSegment> segmentsList =
                        segments.values(writerStateManager.mapEndOffset(), lastOffset);
                for (LogSegment segment : segmentsList) {
                    long startOffset =
                            Math.max(
                                    Math.max(
                                            segment.getBaseOffset(),
                                            writerStateManager.mapEndOffset()),
                                    logStartOffset);
                    writerStateManager.updateMapEndOffset(startOffset);

                    if (offsetsToSnapshot.contains(Optional.of(segment.getBaseOffset()))) {
                        writerStateManager.takeSnapshot();
                    }

                    int maxPosition = segment.getSizeInBytes();
                    if (segmentOfLastOffset.isPresent() && segmentOfLastOffset.get() == segment) {
                        FileLogRecords.LogOffsetPosition logOffsetPosition =
                                segment.translateOffset(lastOffset);
                        if (logOffsetPosition != null) {
                            maxPosition = logOffsetPosition.position;
                        }
                    }

                    FetchDataInfo fetchDataInfo =
                            segment.read(startOffset, Integer.MAX_VALUE, maxPosition, false);
                    if (fetchDataInfo != null) {
                        loadWritersFromRecords(
                                writerStateManager, fetchDataInfo.getRecords(), currentTimeMs);
                    }
                }
            }

            writerStateManager.updateMapEndOffset(lastOffset);
            writerStateManager.takeSnapshot();
            LOG.info(
                    "Writer state recovery took {} ms for snapshot load and {} ms for segment recovery for bucket {} from offset {}",
                    segmentRecoveryStart - writerStateLoadStart,
                    System.currentTimeMillis() - segmentRecoveryStart,
                    segments.getTableBucket(),
                    lastOffset);
        }
    }

    private static void loadWritersFromRecords(
            WriterStateManager writerStateManager, LogRecords records, long currentTimeMs) {
        Map<Long, WriterAppendInfo> loadedWriters = new HashMap<>();
        for (LogRecordBatch batch : records.batches()) {
            if (batch.hasWriterId()) {
                // The records have already been accepted and persisted. Recovery rebuilds writer
                // state without applying online client sequence validation.
                updateWriterAppendInfo(
                        writerStateManager,
                        batch,
                        loadedWriters,
                        false,
                        WriterAppendInfo.SequenceValidation.WARN_AND_ACCEPT,
                        currentTimeMs);
            }
        }
        loadedWriters.values().forEach(writerStateManager::update);
    }

    public static void deleteWriterSnapshots(
            List<LogSegment> segments, WriterStateManager writerStateManager) throws IOException {
        for (LogSegment segment : segments) {
            writerStateManager.removeAndDeleteSnapshot(segment.getBaseOffset());
        }
    }

    private static class AssignResult {
        private final long lastOffset;
        private final long maxTimestamp;
        private final long startOffsetOfMaxTimestampMs;

        private AssignResult(long lastOffset, long maxTimestamp, long startOffsetOfMaxTimestampMs) {
            this.lastOffset = lastOffset;
            this.maxTimestamp = maxTimestamp;
            this.startOffsetOfMaxTimestampMs = startOffsetOfMaxTimestampMs;
        }
    }

    @VisibleForTesting
    public List<LogSegment> getSegments() {
        return localLog.getSegments().values();
    }

    /** Returns the minimum log offset that local and remote cleanup must retain. */
    public long getMinRetainOffset() {
        return minRetainOffset.get();
    }
}
