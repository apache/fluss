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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.ScannerMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.VariantFieldProjection;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.WakeupException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.Projection;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.function.BiPredicate;

/**
 * The default impl of {@link LogScanner}.
 *
 * <p>The {@link LogScannerImpl} is NOT thread-safe. It is the responsibility of the user to ensure
 * that multithreaded access is properly synchronized. Un-synchronized access will result in {@link
 * ConcurrentModificationException}.
 *
 * @since 0.1
 */
@PublicEvolving
public class LogScannerImpl extends AbstractLogScanner<ScanRecords> implements LogScanner {

    private final TablePath tablePath;
    private final MetadataUpdater metadataUpdater;
    private final long tableId;
    private final boolean isPartitionedTable;
    private final boolean isArrowLogFormat;
    private final boolean isLogTable;
    private final boolean hasProjection;

    private final TableScanSpec scanSpec;
    private final SchemaGetter schemaGetter;
    @Nullable private final VariantFieldProjection variantProjection;

    /** Creates a log scanner with optional top-level Variant field extraction. */
    @Internal
    public LogScannerImpl(
            Configuration conf,
            TableInfo tableInfo,
            MetadataUpdater metadataUpdater,
            ClientMetricGroup clientMetricGroup,
            RemoteFileDownloader remoteFileDownloader,
            @Nullable int[] projectedFields,
            SchemaGetter schemaGetter,
            @Nullable Predicate recordBatchFilter,
            @Nullable VariantFieldProjection variantProjection) {
        this(
                conf,
                tableInfo,
                metadataUpdater,
                clientMetricGroup,
                remoteFileDownloader,
                projectedFields,
                schemaGetter,
                recordBatchFilter,
                variantProjection,
                ReadMode.HIGH_WATERMARK);
    }

    @Internal
    public LogScannerImpl(
            Configuration conf,
            TableInfo tableInfo,
            MetadataUpdater metadataUpdater,
            ClientMetricGroup clientMetricGroup,
            RemoteFileDownloader remoteFileDownloader,
            @Nullable int[] projectedFields,
            SchemaGetter schemaGetter,
            @Nullable Predicate recordBatchFilter,
            @Nullable VariantFieldProjection variantProjection,
            ReadMode readMode) {
        this(
                conf,
                tableInfo,
                metadataUpdater,
                new LogScannerStatus(),
                new ScannerMetricGroup(clientMetricGroup, tableInfo.getTablePath()),
                remoteFileDownloader,
                projectedFields,
                schemaGetter,
                recordBatchFilter,
                variantProjection,
                readMode);
    }

    private LogScannerImpl(
            Configuration conf,
            TableInfo tableInfo,
            MetadataUpdater metadataUpdater,
            LogScannerStatus logScannerStatus,
            ScannerMetricGroup scannerMetricGroup,
            RemoteFileDownloader remoteFileDownloader,
            @Nullable int[] projectedFields,
            SchemaGetter schemaGetter,
            @Nullable Predicate recordBatchFilter,
            @Nullable VariantFieldProjection variantProjection,
            ReadMode readMode) {
        super(
                tableInfo.getTablePath().toString(),
                logScannerStatus,
                new LogFetcher(
                        tableInfo.getTablePath().toString(),
                        logScannerStatus,
                        conf,
                        metadataUpdater,
                        scannerMetricGroup,
                        remoteFileDownloader,
                        LogRecordReadContext.SchemaResolution.TARGET,
                        readMode),
                scannerMetricGroup,
                conf,
                metadataUpdater);
        this.tablePath = tableInfo.getTablePath();
        this.tableId = tableInfo.getTableId();
        this.isPartitionedTable = tableInfo.isPartitioned();
        this.isArrowLogFormat = tableInfo.getTableConfig().getLogFormat() == LogFormat.ARROW;
        this.isLogTable = !tableInfo.hasPrimaryKey();
        this.hasProjection = projectedFields != null;
        // add this table to metadata updater.
        metadataUpdater.checkAndUpdateTableMetadata(Collections.singleton(tablePath));
        this.metadataUpdater = metadataUpdater;
        this.scanSpec =
                new TableScanSpec(
                        tableInfo,
                        sanityProjection(projectedFields, tableInfo),
                        recordBatchFilter,
                        variantProjection == null
                                ? Collections.emptyMap()
                                : variantProjection.getFieldNames());
        this.schemaGetter = schemaGetter;
        this.variantProjection = variantProjection;
    }

    /**
     * Check if the projected fields are valid and returns {@link Projection} if the projection is
     * not null.
     */
    @Nullable
    private static Projection sanityProjection(
            @Nullable int[] projectedFields, TableInfo tableInfo) {
        RowType tableRowType = tableInfo.getRowType();
        if (projectedFields != null) {
            for (int projectedField : projectedFields) {
                if (projectedField < 0 || projectedField >= tableRowType.getFieldCount()) {
                    throw new IllegalArgumentException(
                            "Projected field index "
                                    + projectedField
                                    + " is out of bound for schema "
                                    + tableRowType);
                }
            }
            return Projection.of(projectedFields);
        } else {
            return null;
        }
    }

    @Override
    protected ScanRecords emptyResult() {
        return ScanRecords.EMPTY;
    }

    @Override
    protected ScanRecords toResult(ScanRecords scanRecords) {
        return variantProjection == null ? scanRecords : variantProjection.project(scanRecords);
    }

    @Override
    protected String notSubscribedMessage() {
        return "LogScanner is not subscribed any buckets.";
    }

    /**
     * Polls records after filtering their borrowed rows, before copying selected rows. The filter
     * must not retain a record or its row. Returned records own their row values as in normal
     * polls. Consumed offsets include filtered records. Only unprojected scanners support this
     * operation.
     */
    @Internal
    public ScanRecords pollFiltered(
            Duration timeout, BiPredicate<TableBucket, LogRecord> recordFilter) {
        if (hasProjection) {
            throw new UnsupportedOperationException(
                    "Filtered polling requires an unprojected scanner.");
        }
        acquireAndEnsureOpen();
        try {
            logFetcher.setRecordFilter(recordFilter);
            return poll(timeout);
        } finally {
            logFetcher.setRecordFilter(null);
            release();
        }
    }

    /**
     * Polls Arrow record batches for internal callers, applying the scan's projection and target
     * schema to each batch.
     *
     * <p>This method is intentionally kept off the public {@link Scan} API surface for now.
     */
    @Internal
    public ArrowScanRecords pollRecordBatch(Duration timeout) {
        if (variantProjection != null) {
            throw new UnsupportedOperationException(
                    "Variant field projection requires row polling.");
        }
        if (!isArrowLogFormat) {
            throw new UnsupportedOperationException(
                    "Arrow record batch polling is only supported for tables whose log format is ARROW.");
        }
        if (!isLogTable) {
            throw new UnsupportedOperationException(
                    "Arrow record batch polling is only supported for log tables. CDC scanning is not supported.");
        }

        acquireAndEnsureOpen();
        try {
            long startNanos = System.nanoTime();
            long timeoutNanos = timeout.toNanos();
            if (!logScannerStatus.prepareToPoll()) {
                throw new IllegalStateException("LogScanner is not subscribed any buckets.");
            }

            if (!initializeCommittedOffsets(startNanos, timeoutNanos)) {
                return ArrowScanRecords.EMPTY;
            }
            maybeAutoCommit();
            invokeCompletedOffsetCommitCallbacks();

            scannerMetricGroup.recordPollStart(System.currentTimeMillis());
            do {
                logFetcher.resetPositionsIfNeeded();
                ArrowScanRecords scanRecords = pollForRecordBatches();
                if (scanRecords.isEmpty()) {
                    try {
                        if (!logFetcher.awaitNotEmpty(startNanos + timeoutNanos)) {
                            return scanRecords;
                        }
                    } catch (WakeupException e) {
                        return scanRecords;
                    }
                } else {
                    logFetcher.sendFetches();
                    return scanRecords;
                }
            } while (System.nanoTime() - startNanos < timeoutNanos);

            return ArrowScanRecords.EMPTY;
        } finally {
            release();
            scannerMetricGroup.recordPollEnd(System.currentTimeMillis());
        }
    }

    private ArrowScanRecords pollForRecordBatches() {
        ArrowScanRecords scanRecords = logFetcher.collectArrowFetch();
        if (!scanRecords.isEmpty()) {
            return scanRecords;
        }

        // send any new fetches (won't resend pending fetches).
        logFetcher.sendFetches();
        return logFetcher.collectArrowFetch();
    }

    @Override
    public void subscribe(int bucket, long offset) {
        if (isPartitionedTable) {
            throw new IllegalStateException(
                    "The table is a partitioned table, please use "
                            + "\"subscribe(long partitionId, int bucket, long offset)\" to "
                            + "subscribe a partitioned bucket instead.");
        }
        acquireAndEnsureOpen();
        try {
            TableBucket tableBucket = new TableBucket(tableId, bucket);
            this.logFetcher.registerTable(scanSpec, schemaGetter);
            this.metadataUpdater.checkAndUpdateTableMetadata(Collections.singleton(tablePath));
            this.logScannerStatus.assignScanBuckets(Collections.singletonMap(tableBucket, offset));
        } finally {
            release();
        }
    }

    @Override
    public void subscribeFromCommittedOffset(int bucket) {
        if (isPartitionedTable) {
            throw new IllegalStateException("The table is partitioned; provide a partition id.");
        }
        acquireAndEnsureOpen();
        try {
            TableBucket tableBucket = new TableBucket(tableId, bucket);
            logFetcher.registerTable(scanSpec, schemaGetter);
            metadataUpdater.checkAndUpdateTableMetadata(Collections.singleton(tablePath));
            subscribeFromCommittedOffset(tableBucket);
        } finally {
            release();
        }
    }

    @Override
    public void subscribe(long partitionId, int bucket, long offset) {
        if (!isPartitionedTable) {
            throw new IllegalStateException(
                    "The table is not a partitioned table, please use "
                            + "\"subscribe(int bucket, long offset)\" to "
                            + "subscribe a non-partitioned bucket instead.");
        }
        acquireAndEnsureOpen();
        try {
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);
            this.logFetcher.registerTable(scanSpec, schemaGetter);
            // we make assumption that the partition id must belong to the current table
            // if we can't find the partition id from the table path, we'll consider the table
            // is not exist
            metadataUpdater.checkAndUpdatePartitionMetadata(
                    tablePath, Collections.singleton(partitionId));
            logScannerStatus.assignScanBuckets(Collections.singletonMap(tableBucket, offset));
        } finally {
            release();
        }
    }

    @Override
    public void subscribeFromCommittedOffset(long partitionId, int bucket) {
        if (!isPartitionedTable) {
            throw new IllegalStateException("The table is not partitioned; omit the partition id.");
        }
        acquireAndEnsureOpen();
        try {
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);
            logFetcher.registerTable(scanSpec, schemaGetter);
            metadataUpdater.checkAndUpdatePartitionMetadata(
                    tablePath, Collections.singleton(partitionId));
            subscribeFromCommittedOffset(tableBucket);
        } finally {
            release();
        }
    }

    @Override
    public void unsubscribe(long partitionId, int bucket) {
        if (!isPartitionedTable) {
            throw new IllegalStateException(
                    "Can't unsubscribe a partition for a non-partitioned table.");
        }
        acquireAndEnsureOpen();
        try {
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);
            logScannerStatus.unassignScanBuckets(Collections.singletonList(tableBucket));
        } finally {
            release();
        }
    }

    @Override
    public void unsubscribe(int bucket) {
        if (isPartitionedTable) {
            throw new IllegalStateException(
                    "The table is a partitioned table, please use "
                            + "\"unsubscribe(long partitionId, int bucket)\" to "
                            + "unsubscribe a partitioned bucket instead.");
        }
        acquireAndEnsureOpen();
        try {
            TableBucket tableBucket = new TableBucket(tableId, bucket);
            logScannerStatus.unassignScanBuckets(Collections.singletonList(tableBucket));
        } finally {
            release();
        }
    }
}
