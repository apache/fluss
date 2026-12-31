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

package org.apache.fluss.flink.source.reader;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.batch.KvSnapshotAndLogBatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.OffsetCommitCallback;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.flink.lake.LakeSplitReaderGenerator;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.metrics.FlinkMetricRegistry;
import org.apache.fluss.flink.source.metrics.FlinkSourceReaderMetrics;
import org.apache.fluss.flink.source.split.HybridSnapshotLogSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SnapshotSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.VariantType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.function.BiPredicate;

import static org.apache.fluss.flink.FlinkConnectorOptions.SCAN_FILTER_UNCHANGED_ROW_ENABLED;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * An implementation of {@link SplitReader} for reading splits into {@link RecordAndPos}.
 *
 * <p>It'll first read the {@link SnapshotSplit}s if any and then switch to read {@link LogSplit}s .
 */
public class FlinkSourceSplitReader implements SplitReader<RecordAndPos, SourceSplitBase> {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(10000L);

    private static final Logger LOG = LoggerFactory.getLogger(FlinkSourceSplitReader.class);
    private final RowType sourceOutputType;

    // boundedSplits, kv snapshot split or lake snapshot split
    private final Queue<SourceSplitBase> boundedSplits;

    // map from subscribed table bucket to split id
    private final Map<TableBucket, String> subscribedBuckets;

    // map from table bucket paused for watermark alignment to split id; unsubscribed from the
    // scanner
    private final Map<TableBucket, String> pausedBuckets = new HashMap<>();

    // next log offset to read per subscribed or paused bucket, where a resumed bucket continues
    private final Map<TableBucket, Long> nextLogOffsets = new HashMap<>();

    // set by wakeUp() so a fetch waiting while every bucket is paused returns to the fetcher
    private final Object pausedWakeUp = new Object();
    private boolean wakeUpPending;

    @Nullable private final int[] projectedFields;
    @Nullable private final BiPredicate<InternalRow, InternalRow> projectedRowEquals;

    private final FlinkSourceReaderMetrics flinkSourceReaderMetrics;
    private final Gauge<Long> recordsLagMetric;

    @Nullable private BoundedSplitReader currentBoundedSplitReader;
    @Nullable private SourceSplitBase currentBoundedSplit;

    private final LogScanner logScanner;

    private final Connection connection;
    private final Table table;
    private final FlinkMetricRegistry flinkMetricRegistry;

    @Nullable private final LakeSource<LakeSplit> lakeSource;

    private final Long tableId;

    private final Map<TableBucket, Long> stoppingOffsets;
    private LakeSplitReaderGenerator lakeSplitReaderGenerator;

    private final Set<String> emptyLogSplits;
    // track split IDs corresponding to removed partitions
    private final Set<String> removedSplits = new HashSet<>();
    // Set to collect table buckets that are unsubscribed.
    private Set<TableBucket> unsubscribedTableBuckets = new HashSet<>();

    public FlinkSourceSplitReader(
            Configuration flussConf,
            TablePath tablePath,
            ReadMode readMode,
            RowType sourceOutputType,
            @Nullable int[] projectedFields,
            @Nullable ScanProjection[] variantProjections,
            @Nullable Predicate logRecordBatchFilter,
            @Nullable LakeSource<LakeSplit> lakeSource,
            FlinkSourceReaderMetrics flinkSourceReaderMetrics) {
        this.flinkMetricRegistry =
                new FlinkMetricRegistry(
                        flinkSourceReaderMetrics.getSourceReaderMetricGroup(),
                        Collections.singleton(MetricNames.SCANNER_RECORDS_LAG));
        this.connection = ConnectionFactory.createConnection(flussConf, flinkMetricRegistry);
        this.table = connection.getTable(tablePath);
        this.tableId = table.getTableInfo().getTableId();
        this.sourceOutputType = sourceOutputType;
        this.boundedSplits = new ArrayDeque<>();
        this.subscribedBuckets = new HashMap<>();
        this.projectedFields = projectedFields;
        this.projectedRowEquals =
                org.apache.flink.configuration.Configuration.fromMap(flussConf.toMap())
                                        .get(SCAN_FILTER_UNCHANGED_ROW_ENABLED)
                                && table.getTableInfo().hasPrimaryKey()
                        ? ProjectedRowEquality.create(sourceOutputType)
                        : null;

        this.flinkSourceReaderMetrics = flinkSourceReaderMetrics;
        Scan scan = table.newScan();
        RowType tableRowType = table.getTableInfo().getRowType();
        if (variantProjections == null) {
            sanityCheck(tableRowType, projectedFields);
            if (projectedRowEquals != null
                    && projectedFields == null
                    && tableRowType.getFieldCount() > sourceOutputType.getFieldCount()) {
                // Columns added after SELECT * was planned must not affect update comparisons.
                scan = scan.project(sourceOutputType.getFieldNames());
            } else {
                scan = scan.project(projectedFields);
            }
        } else {
            checkArgument(
                    projectedFields == null
                            && lakeSource == null
                            && !table.getTableInfo().hasPrimaryKey(),
                    "Variant field projection only supports log scans without lake union reads.");
            validateVariantProjection(tableRowType, sourceOutputType, variantProjections);
            scan = scan.projectFields(variantProjections);
        }
        this.logScanner = scan.filter(logRecordBatchFilter).createLogScanner(readMode);
        this.stoppingOffsets = new HashMap<>();
        this.emptyLogSplits = new HashSet<>();
        this.lakeSource = lakeSource;

        @SuppressWarnings("unchecked")
        Gauge<Long> recordsLagMetric =
                (Gauge<Long>)
                        checkNotNull(
                                flinkMetricRegistry.getFlussMetric(MetricNames.SCANNER_RECORDS_LAG),
                                "The gauge %s should have been registered by the log scanner.",
                                MetricNames.SCANNER_RECORDS_LAG);
        this.recordsLagMetric = recordsLagMetric;
        flinkSourceReaderMetrics.maybeAddRecordsLagMetric(recordsLagMetric);
    }

    @Override
    public RecordsWithSplitIds<RecordAndPos> fetch() throws IOException {
        if (!removedSplits.isEmpty()) {
            FlinkRecordsWithSplitIds records =
                    new FlinkRecordsWithSplitIds(new HashSet<>(removedSplits));
            removedSplits.clear();
            return records;
        }
        checkSnapshotSplitOrStartNext();
        if (currentBoundedSplitReader != null) {
            CloseableIterator<RecordAndPos> recordIterator = currentBoundedSplitReader.readBatch();
            if (recordIterator == null) {
                LOG.info("split {} is finished", currentBoundedSplit.splitId());
                return finishCurrentBoundedSplit();
            } else {
                return forBoundedSplitRecords(currentBoundedSplit, recordIterator);
            }
        } else {
            // may need to finish empty log splits
            if (!emptyLogSplits.isEmpty()) {
                FlinkRecordsWithSplitIds records =
                        new FlinkRecordsWithSplitIds(new HashSet<>(emptyLogSplits));
                emptyLogSplits.clear();
                return records;
            } else {
                // if not subscribe any buckets, just return empty records
                if (subscribedBuckets.isEmpty()) {
                    if (!pausedBuckets.isEmpty()) {
                        awaitWakeUpWhilePaused();
                    }
                    return FlinkRecordsWithSplitIds.emptyRecords();
                }
                ScanRecords scanRecords = logScanner.poll(POLL_TIMEOUT);
                FlinkRecordsWithSplitIds records = forLogRecords(scanRecords);
                removeFinishedSplits(records.finishedSplits());
                return records;
            }
        }
    }

    @Override
    public void handleSplitsChanges(SplitsChange<SourceSplitBase> splitsChanges) {
        if (!(splitsChanges instanceof SplitsAddition)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The SplitChange type of %s is not supported.",
                            splitsChanges.getClass()));
        }
        for (SourceSplitBase sourceSplitBase : splitsChanges.splits()) {
            LOG.info("add split {}", sourceSplitBase.splitId());
            checkArgument(
                    tableId.equals(sourceSplitBase.getTableBucket().getTableId()),
                    "Table ID mismatch: expected %s, but split contains %s for table '%s'. "
                            + "This usually happens when a table with the same name was dropped and recreated "
                            + "between job runs, causing metadata inconsistency. "
                            + "To resolve this, please restart the job **without** using the previous savepoint or checkpoint.",
                    tableId,
                    sourceSplitBase.getTableBucket().getTableId(),
                    table.getTableInfo().getTablePath());

            if (sourceSplitBase.isHybridSnapshotLogSplit()) {
                HybridSnapshotLogSplit hybridSnapshotLogSplit =
                        sourceSplitBase.asHybridSnapshotLogSplit();

                if (hybridSnapshotLogSplit.isBatch()) {
                    boundedSplits.add(sourceSplitBase);
                } else {
                    // if snapshot is not finished, add to pending snapshot splits
                    if (!hybridSnapshotLogSplit.isSnapshotFinished()) {
                        boundedSplits.add(sourceSplitBase);
                    }
                    // still need to subscribe log
                    subscribeLog(sourceSplitBase, hybridSnapshotLogSplit.getLogStartingOffset());
                }
            } else if (sourceSplitBase.isLogSplit()) {
                subscribeLog(sourceSplitBase, sourceSplitBase.asLogSplit().getStartingOffset());
            } else if (sourceSplitBase.isKvBatchSplit()) {
                boundedSplits.add(sourceSplitBase);
            } else if (sourceSplitBase.isLakeSplit()) {
                getLakeSplitReader().addSplit(sourceSplitBase, boundedSplits);
                if (sourceSplitBase instanceof LakeSnapshotAndFlussLogSplit) {
                    LakeSnapshotAndFlussLogSplit lakeSnapshotAndFlussLogSplit =
                            (LakeSnapshotAndFlussLogSplit) sourceSplitBase;
                    if (lakeSnapshotAndFlussLogSplit.isStreaming()) {
                        // is streaming split which has no stopping offset, we need also subscribe
                        // change log
                        subscribeLog(
                                lakeSnapshotAndFlussLogSplit,
                                lakeSnapshotAndFlussLogSplit.getStartingOffset());
                    }
                }
            } else {
                throw new UnsupportedOperationException(
                        String.format(
                                "The split type of %s is not supported.",
                                sourceSplitBase.getClass()));
            }
        }
    }

    private LakeSplitReaderGenerator getLakeSplitReader() {
        if (lakeSplitReaderGenerator == null) {
            lakeSplitReaderGenerator =
                    new LakeSplitReaderGenerator(table, projectedFields, checkNotNull(lakeSource));
        }
        return lakeSplitReaderGenerator;
    }

    private void subscribeLog(SourceSplitBase split, long startingOffset) {
        // assign bucket offset dynamically
        TableBucket tableBucket = split.getTableBucket();
        boolean isEmptyLogSplit = false;
        if (split instanceof LogSplit) {
            LogSplit logSplit = split.asLogSplit();
            Optional<Long> stoppingOffsetOpt = logSplit.getStoppingOffset();
            if (stoppingOffsetOpt.isPresent()) {
                Long stoppingOffset = stoppingOffsetOpt.get();
                if (startingOffset >= stoppingOffset || stoppingOffset == 0) {
                    // is empty log splits as no log record can be fetched
                    emptyLogSplits.add(split.splitId());
                    isEmptyLogSplit = true;
                } else if (stoppingOffset >= 0) {
                    stoppingOffsets.put(tableBucket, stoppingOffset);
                } else {
                    // This should not happen.
                    throw new FlinkRuntimeException(
                            String.format(
                                    "Invalid stopping offset %d for bucket %s",
                                    stoppingOffset, tableBucket));
                }
            }
        }

        if (isEmptyLogSplit) {
            LOG.info(
                    "Skip to read log for split {} since the split is empty with starting offset {}, stopping offset {}.",
                    split.splitId(),
                    startingOffset,
                    split.asLogSplit().getStoppingOffset().get());
        } else {
            Long partitionId = tableBucket.getPartitionId();
            int bucket = tableBucket.getBucket();
            if (partitionId != null) {
                // Try to subscribe using the partition id.
                try {
                    logScanner.subscribe(partitionId, bucket, startingOffset);
                } catch (Exception e) {
                    // the PartitionNotExistException may still happens when partition is removed
                    // but Flink source reader failover before aware of it
                    // Traverse the exception chain to check for PartitionNotExistException.
                    boolean partitionNotExist =
                            ExceptionUtils.findThrowable(e, PartitionNotExistException.class)
                                    .isPresent();
                    if (partitionNotExist) {
                        // mark the not exist partition to be removed
                        removedSplits.add(split.splitId());
                        // mark the table bucket to be unsubscribed
                        unsubscribedTableBuckets.add(tableBucket);
                        LOG.warn(
                                "Partition {} does not exist when subscribing to log for split {}. Skipping subscription.",
                                partitionId,
                                split.splitId());
                        return;
                    }
                }
            } else {
                // If no partition id, subscribe by bucket only.
                logScanner.subscribe(bucket, startingOffset);
            }

            LOG.info(
                    "Subscribe to read log for split {} from offset {}.",
                    split.splitId(),
                    startingOffset);
            subscribedBuckets.put(tableBucket, split.splitId());
            nextLogOffsets.put(tableBucket, startingOffset);
        }
    }

    /**
     * Pauses and resumes splits for watermark alignment.
     *
     * <p>A paused split's log bucket is unsubscribed from the scanner, so nothing more is fetched
     * for it, and is subscribed again at the next unread offset on resume. Fetches the scanner had
     * buffered for the bucket are discarded on unsubscribe, so a resumed split neither skips nor
     * repeats records. Only log reading is paused: a bounded phase (KV snapshot, lake snapshot or
     * KV batch) is finite and is read to its end regardless.
     */
    @Override
    public void pauseOrResumeSplits(
            Collection<SourceSplitBase> splitsToPause, Collection<SourceSplitBase> splitsToResume) {
        for (SourceSplitBase split : splitsToPause) {
            TableBucket tableBucket = split.getTableBucket();
            String splitId = subscribedBuckets.remove(tableBucket);
            if (splitId != null) {
                unsubscribeLog(tableBucket);
                pausedBuckets.put(tableBucket, splitId);
                LOG.debug(
                        "Pause log of split {} at offset {}.",
                        splitId,
                        nextLogOffsets.get(tableBucket));
            }
        }

        for (SourceSplitBase split : splitsToResume) {
            TableBucket tableBucket = split.getTableBucket();
            if (pausedBuckets.remove(tableBucket) != null) {
                subscribeLog(split, nextLogOffsets.get(tableBucket));
            }
        }
    }

    /**
     * Blocks while every log bucket of this reader is paused, until {@link #wakeUp()} or the poll
     * timeout, so the fetcher does not spin on empty fetches.
     */
    private void awaitWakeUpWhilePaused() throws IOException {
        synchronized (pausedWakeUp) {
            try {
                if (!wakeUpPending) {
                    pausedWakeUp.wait(POLL_TIMEOUT.toMillis());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(
                        "Interrupted while waiting for paused splits " + pausedBuckets.values(), e);
            }
            wakeUpPending = false;
        }
    }

    private void unsubscribeLog(TableBucket tableBucket) {
        if (tableBucket.getPartitionId() == null) {
            logScanner.unsubscribe(tableBucket.getBucket());
        } else {
            logScanner.unsubscribe(tableBucket.getPartitionId(), tableBucket.getBucket());
        }
    }

    /** Commits the given offsets to the consumer group backing the log scanner. */
    public void notifyCheckpointComplete(
            Map<TableBucket, OffsetMetadata> offsetsToCommit, OffsetCommitCallback callback) {
        logScanner.commitAsync(offsetsToCommit, callback);
    }

    public Set<TableBucket> removePartitions(Map<Long, String> removedPartitions) {
        // First, if the current active bounded split belongs to a removed partition and is not
        // LakeSnapshotSplit, finish it so it will not be restored.
        // Splits contains lake splits cannot be terminated even if its corresponding partition has
        // expired in Fluss; otherwise, union reads will fail to correctly read partitions that
        // exist in the lake but have already expired in Fluss.
        if (currentBoundedSplit != null && !currentBoundedSplit.isLakeSplit()) {
            TableBucket currentBucket = currentBoundedSplit.getTableBucket();
            if (removedPartitions.containsKey(currentBucket.getPartitionId())) {
                try {
                    // Mark the current split as finished.
                    removedSplits.add(currentBoundedSplit.splitId());
                    closeCurrentBoundedSplit();
                    unsubscribedTableBuckets.add(currentBucket);
                    LOG.info(
                            "Mark current bounded split {} as finished for removed partition {}.",
                            currentBucket,
                            removedPartitions.get(currentBucket.getPartitionId()));
                } catch (IOException e) {
                    LOG.warn(
                            "Failed to close current bounded split for removed partition {}.",
                            removedPartitions.get(currentBucket.getPartitionId()),
                            e);
                }
            }
        }

        // Remove pending snapshot splits whose table buckets belong to removed partitions.
        Iterator<SourceSplitBase> snapshotSplitIterator = boundedSplits.iterator();
        while (snapshotSplitIterator.hasNext()) {
            SourceSplitBase split = snapshotSplitIterator.next();
            TableBucket tableBucket = split.getTableBucket();
            // Splits contains lake splits cannot be terminated even if its corresponding partition
            // has expired in Fluss; otherwise, union reads will fail to correctly read partitions
            // that exist in the lake but have already expired in Fluss.
            if (removedPartitions.containsKey(tableBucket.getPartitionId())
                    && !split.isLakeSplit()) {
                removedSplits.add(split.splitId());
                snapshotSplitIterator.remove();
                unsubscribedTableBuckets.add(tableBucket);
                LOG.info(
                        "Cancel reading snapshot split {} for removed partition {}.",
                        split.splitId(),
                        removedPartitions.get(tableBucket.getPartitionId()));
            }
        }

        // unsubscribe from log scanner
        Iterator<Map.Entry<TableBucket, String>> subscribeTableBucketIterator =
                subscribedBuckets.entrySet().iterator();
        while (subscribeTableBucketIterator.hasNext()) {
            Map.Entry<TableBucket, String> tableBucketAndSplit =
                    subscribeTableBucketIterator.next();
            TableBucket tableBucket = tableBucketAndSplit.getKey();
            if (removedPartitions.containsKey(tableBucket.getPartitionId())) {
                logScanner.unsubscribe(
                        checkNotNull(tableBucket.getPartitionId(), "partition id must be not null"),
                        tableBucket.getBucket());
                removedSplits.add(tableBucketAndSplit.getValue());
                subscribeTableBucketIterator.remove();
                unsubscribedTableBuckets.add(tableBucket);
                nextLogOffsets.remove(tableBucket);
                LOG.info(
                        "Unsubscribe to read log of split {} for non-existed partition {}.",
                        tableBucketAndSplit.getValue(),
                        removedPartitions.get(tableBucket.getPartitionId()));
            }
        }

        // paused buckets are already unsubscribed from the log scanner
        Iterator<Map.Entry<TableBucket, String>> pausedIterator =
                pausedBuckets.entrySet().iterator();
        while (pausedIterator.hasNext()) {
            Map.Entry<TableBucket, String> tableBucketAndSplit = pausedIterator.next();
            TableBucket tableBucket = tableBucketAndSplit.getKey();
            if (removedPartitions.containsKey(tableBucket.getPartitionId())) {
                removedSplits.add(tableBucketAndSplit.getValue());
                pausedIterator.remove();
                unsubscribedTableBuckets.add(tableBucket);
                nextLogOffsets.remove(tableBucket);
                LOG.info(
                        "Drop paused log split {} for non-existed partition {}.",
                        tableBucketAndSplit.getValue(),
                        removedPartitions.get(tableBucket.getPartitionId()));
            }
        }

        Set<TableBucket> currentUnsubscribedTableBuckets = this.unsubscribedTableBuckets;
        this.unsubscribedTableBuckets = new HashSet<>();
        return currentUnsubscribedTableBuckets;
    }

    private void checkSnapshotSplitOrStartNext() throws IOException {
        if (currentBoundedSplitReader != null) {
            return;
        }

        SourceSplitBase nextSplit = boundedSplits.poll();
        if (nextSplit == null) {
            return;
        }

        // start to read next snapshot split
        currentBoundedSplit = nextSplit;
        if (currentBoundedSplit.isHybridSnapshotLogSplit()) {
            HybridSnapshotLogSplit hybridSnapshotLogSplit =
                    currentBoundedSplit.asHybridSnapshotLogSplit();
            if (hybridSnapshotLogSplit.isBatch()) {
                BatchScanner batchScanner =
                        new KvSnapshotAndLogBatchScanner(
                                table,
                                hybridSnapshotLogSplit.getTableBucket(),
                                hybridSnapshotLogSplit.getSnapshotId(),
                                hybridSnapshotLogSplit.getLogStartingOffset(),
                                hybridSnapshotLogSplit
                                        .getLogStoppingOffset()
                                        .orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "Batch hybrid snapshot log split "
                                                                        + "must have a stopping "
                                                                        + "offset.")),
                                projectedFields);
                currentBoundedSplitReader =
                        new BoundedSplitReader(
                                batchScanner, hybridSnapshotLogSplit.recordsToSkip());
            } else {
                SnapshotSplit snapshotSplit = currentBoundedSplit.asHybridSnapshotLogSplit();
                BatchScanner batchScanner =
                        table.newScan()
                                .project(projectedFields)
                                .createBatchScanner(
                                        snapshotSplit.getTableBucket(),
                                        snapshotSplit.getSnapshotId());
                currentBoundedSplitReader =
                        new BoundedSplitReader(batchScanner, snapshotSplit.recordsToSkip());
            }
        } else if (currentBoundedSplit.isKvBatchSplit()) {
            BatchScanner batchScanner =
                    table.newScan()
                            .project(projectedFields)
                            .createBatchScanner(currentBoundedSplit.getTableBucket());
            currentBoundedSplitReader = new BoundedSplitReader(batchScanner, 0);
        } else if (currentBoundedSplit.isLakeSplit()) {
            currentBoundedSplitReader =
                    getLakeSplitReader().getBoundedSplitScanner(currentBoundedSplit);
        } else {
            throw new UnsupportedOperationException(
                    String.format(
                            "The split type of %s is not supported.",
                            currentBoundedSplit.getClass()));
        }
    }

    private FlinkRecordsWithSplitIds forLogRecords(ScanRecords scanRecords) {
        // For calculating the currentFetchEventTimeLag
        long fetchTimestamp = System.currentTimeMillis();
        long maxConsumerRecordTimestampInFetch = -1;

        Map<String, CloseableIterator<RecordAndPos>> splitRecords = new HashMap<>();
        Map<TableBucket, Long> stoppingOffsets = new HashMap<>();
        Set<String> finishedSplits = new HashSet<>();
        Map<TableBucket, String> splitIdByTableBucket = new HashMap<>();
        List<TableBucket> tableScanBuckets = new ArrayList<>(scanRecords.buckets().size());
        for (TableBucket scanBucket : scanRecords.buckets()) {
            long stoppingOffset = getStoppingOffset(scanBucket);
            String splitId = subscribedBuckets.get(scanBucket);
            // can't find the split id for the bucket, the bucket should be unsubscribed
            if (splitId == null) {
                continue;
            }
            splitIdByTableBucket.put(scanBucket, splitId);
            tableScanBuckets.add(scanBucket);
            List<ScanRecord> bucketScanRecords = scanRecords.records(scanBucket);
            Long consumedUpToOffset = scanRecords.consumedUpToOffset(scanBucket);
            if (consumedUpToOffset != null && consumedUpToOffset >= stoppingOffset) {
                stoppingOffsets.put(scanBucket, stoppingOffset);
                finishedSplits.add(splitId);
            }
            if (consumedUpToOffset != null) {
                nextLogOffsets.merge(scanBucket, consumedUpToOffset, Math::max);
            }
            if (!bucketScanRecords.isEmpty()) {
                final ScanRecord lastRecord = bucketScanRecords.get(bucketScanRecords.size() - 1);
                nextLogOffsets.merge(scanBucket, lastRecord.logOffset() + 1, Math::max);
                // We keep the maximum message timestamp in the fetch for calculating lags
                maxConsumerRecordTimestampInFetch =
                        Math.max(maxConsumerRecordTimestampInFetch, lastRecord.timestamp());

                // After processing a record with offset of "stoppingOffset - 1", the split reader
                // should not continue fetching because the record with stoppingOffset may not
                // exist. Keep polling will just block forever
                if (lastRecord.logOffset() >= stoppingOffset - 1) {
                    stoppingOffsets.put(scanBucket, stoppingOffset);
                    finishedSplits.add(splitId);
                }
            }
            splitRecords.put(
                    splitId, toRecordAndPos(bucketScanRecords, stoppingOffset, projectedRowEquals));
        }
        Iterator<TableBucket> buckets = tableScanBuckets.iterator();
        Iterator<String> splitIterator =
                new Iterator<String>() {

                    @Override
                    public boolean hasNext() {
                        return buckets.hasNext();
                    }

                    @Override
                    public String next() {
                        return splitIdByTableBucket.get(buckets.next());
                    }
                };

        // We use the timestamp on ScanRecord as the event time to calculate the
        // currentFetchEventTimeLag. This is not totally accurate as the event time could be
        // overridden by user's custom TimestampAssigner configured in source operator.
        if (maxConsumerRecordTimestampInFetch > 0) {
            flinkSourceReaderMetrics.reportRecordEventTime(
                    fetchTimestamp - maxConsumerRecordTimestampInFetch);
        }

        FlinkRecordsWithSplitIds recordsWithSplitIds =
                new FlinkRecordsWithSplitIds(
                        splitRecords, splitIterator, tableScanBuckets.iterator(), finishedSplits);
        stoppingOffsets.forEach(recordsWithSplitIds::setTableBucketStoppingOffset);
        return recordsWithSplitIds;
    }

    /**
     * Retire log buckets after building the corresponding finished result.
     *
     * @param finishedSplitIds split IDs that were reported as finished
     */
    private void removeFinishedSplits(Set<String> finishedSplitIds) {
        Iterator<Map.Entry<TableBucket, String>> iterator = subscribedBuckets.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<TableBucket, String> entry = iterator.next();
            if (finishedSplitIds.contains(entry.getValue())) {
                TableBucket tableBucket = entry.getKey();
                unsubscribeLog(tableBucket);
                stoppingOffsets.remove(tableBucket);
                nextLogOffsets.remove(tableBucket);
                iterator.remove();
            }
        }
    }

    @VisibleForTesting
    static CloseableIterator<RecordAndPos> toRecordAndPos(
            List<ScanRecord> records,
            long stoppingOffset,
            @Nullable BiPredicate<InternalRow, InternalRow> projectedRowEquals) {
        ListIterator<ScanRecord> iterator = records.listIterator();
        return new CloseableIterator<RecordAndPos>() {

            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public RecordAndPos next() {
                ScanRecord record = iterator.next();
                if (projectedRowEquals != null
                        && record.getChangeType() == ChangeType.UPDATE_BEFORE
                        && iterator.hasNext()) {
                    ScanRecord next = records.get(iterator.nextIndex());
                    if (next.getChangeType() == ChangeType.UPDATE_AFTER
                            && next.logOffset() == record.logOffset() + 1
                            && next.logOffset() < stoppingOffset
                            && projectedRowEquals.test(record.getRow(), next.getRow())) {
                        // One marker makes filtering the pair and checkpointing its offset atomic.
                        return RecordAndPos.filteredUpdate(iterator.next());
                    }
                }
                return new RecordAndPos(record);
            }

            @Override
            public void close() {}
        };
    }

    private FlinkRecordsWithSplitIds forBoundedSplitRecords(
            final SourceSplitBase snapshotSplit,
            final CloseableIterator<RecordAndPos> recordsForSplit) {
        return new FlinkRecordsWithSplitIds(
                snapshotSplit.splitId(), snapshotSplit.getTableBucket(), recordsForSplit);
    }

    private long getStoppingOffset(TableBucket tableBucket) {
        return stoppingOffsets.getOrDefault(tableBucket, Long.MAX_VALUE);
    }

    private FlinkRecordsWithSplitIds finishCurrentBoundedSplit() throws IOException {
        boolean isStreamingHybridSplit =
                currentBoundedSplit instanceof HybridSnapshotLogSplit
                        && !((HybridSnapshotLogSplit) currentBoundedSplit).isBatch();
        boolean isStreamingLakeSplit =
                currentBoundedSplit instanceof LakeSnapshotAndFlussLogSplit
                        && ((LakeSnapshotAndFlussLogSplit) currentBoundedSplit).isStreaming();
        final FlinkRecordsWithSplitIds finishRecords;
        if (isStreamingHybridSplit || isStreamingLakeSplit) {
            // is hybrid split, or is lakeAndFlussLog split in streaming mode, send an internal
            // record
            // to set snapshot phase finished in split state
            finishRecords =
                    forBoundedSplitRecords(
                            currentBoundedSplit,
                            CloseableIterator.wrap(
                                    Collections.singleton(RecordAndPos.snapshotPhaseFinished())
                                            .iterator()));
        } else {
            finishRecords =
                    new FlinkRecordsWithSplitIds(
                            Collections.singleton(currentBoundedSplit.splitId()));
        }
        closeCurrentBoundedSplit();
        return finishRecords;
    }

    private void closeCurrentBoundedSplit() throws IOException {
        try {
            currentBoundedSplitReader.close();
        } catch (Exception e) {
            throw new IOException("Fail to close current snapshot split.", e);
        }
        currentBoundedSplitReader = null;
        currentBoundedSplit = null;
    }

    @Override
    public void wakeUp() {
        // TODO: we should wakeup snapshot reader as well when it supports.
        if (logScanner != null) {
            logScanner.wakeup();
        }
        synchronized (pausedWakeUp) {
            wakeUpPending = true;
            pausedWakeUp.notifyAll();
        }
    }

    @Override
    public void close() throws Exception {
        flinkSourceReaderMetrics.removeRecordsLagMetric(recordsLagMetric);
        if (currentBoundedSplitReader != null) {
            currentBoundedSplitReader.close();
        }
        if (logScanner != null) {
            logScanner.close();
        }
        table.close();
        connection.close();
        flinkMetricRegistry.close();
    }

    @VisibleForTesting
    static void validateVariantProjection(
            RowType tableType, RowType outputType, ScanProjection[] selections) {
        checkArgument(
                selections.length == outputType.getFieldCount(),
                "Projection arity must match the output type.");
        for (int i = 0; i < selections.length; i++) {
            ScanProjection selection = selections[i];
            int column = tableType.getFieldNames().indexOf(selection.getColumnName());
            if (column < 0) {
                throw new ValidationException(
                        "Missing projected column: " + selection.getColumnName());
            }
            DataType actualType = tableType.getTypeAt(column);
            if (selection.getFieldName() != null) {
                if (!(actualType instanceof VariantType)) {
                    throw new ValidationException(
                            "Projected column is no longer VARIANT: " + selection.getColumnName());
                }
                actualType =
                        selection.getTargetType() == null
                                ? DataTypes.VARIANT()
                                : selection.getTargetType();
            }
            if (!actualType.equals(outputType.getTypeAt(i))) {
                throw new ValidationException(
                        "Projected type changed for column: " + selection.getColumnName());
            }
        }
    }

    private void sanityCheck(RowType flussTableRowType, @Nullable int[] projectedFields) {
        RowType tableRowType =
                projectedFields != null
                        ? flussTableRowType.project(projectedFields)
                        // only read the output fields from source
                        : flussTableRowType.project(sourceOutputType.getFieldNames());
        if (!sourceOutputType.copy(false).equals(tableRowType.copy(false))) {
            // The default nullability of Flink row type and Fluss row type might be not the same,
            // thus we need to compare the row type without nullability here.

            final String flussSchemaMsg;
            if (projectedFields == null) {
                flussSchemaMsg = "\nFluss table schema: " + tableRowType;
            } else {
                flussSchemaMsg =
                        "\nFluss table schema: "
                                + tableRowType
                                + " (projection "
                                + Arrays.toString(projectedFields)
                                + ")";
            }
            // Throw exception if the schema is the not same, this should rarely happen because we
            // only allow fluss tables derived from fluss catalog. But this can happen if an ALTER
            // TABLE command executed on the fluss table, after the job is submitted but before the
            // SinkFunction is opened.
            throw new ValidationException(
                    "The Flink query schema is not matched to Fluss table schema. "
                            + "\nFlink query schema: "
                            + sourceOutputType
                            + flussSchemaMsg);
        }
    }

    @VisibleForTesting
    int[] getProjectedFields() {
        return projectedFields;
    }
}
