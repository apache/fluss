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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.ArrowScanRecords;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.tiering.LakeFileChangeSplit;
import org.apache.fluss.client.tiering.PositionIndexDeltaBuilder;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringWriterInitContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.flink.source.reader.BoundedSplitReader;
import org.apache.fluss.flink.source.reader.RecordAndPos;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.lake.batch.ArrowRecordBatch;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.SupportsRecordBatchWrite;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.function.FunctionWithException;
import org.apache.fluss.utils.function.SupplierWithException;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.apache.fluss.client.tiering.TableBucketWriteResult.UNKNOWN_BUCKET_OFFSET;
import static org.apache.fluss.client.tiering.TableBucketWriteResult.UNKNOWN_BUCKET_TIMESTAMP;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** The {@link SplitReader} implementation which will read Fluss and write to lake. */
public class TieringSplitReader<WriteResult>
        implements SplitReader<TableBucketWriteResult<WriteResult>, FlinkTieringSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(TieringSplitReader.class);

    public static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(10_000L);

    // the heap the lake writers of a table with deletion vectors share
    @VisibleForTesting static final long DELETION_VECTORS_MEMORY_BYTES = 128L << 20;

    private final LakeTieringFactory<WriteResult, ?> lakeTieringFactory;

    private final Duration pollTimeout;

    // the id for the pending tables to be tiered
    private final Queue<Long> pendingTieringTables;
    // the table_id to the pending splits
    private final Map<Long, Set<TieringSplit>> pendingTieringSplits;

    private final Set<Long> reachTieringMaxDurationTables;

    private final Map<TableBucket, LakeWriter<WriteResult>> lakeWriters;
    private final Connection connection;

    @Nullable private Long currentTableId;
    @Nullable private TablePath currentTablePath;
    @Nullable private LogScanner currentLogScanner;
    @Nullable private Table currentTable;

    private final Queue<TieringSnapshotSplit> currentPendingSnapshotSplits;
    @Nullable private BoundedSplitReader currentSnapshotSplitReader;
    @Nullable private TieringSnapshotSplit currentSnapshotSplit;
    // the splits of a table with deletion vectors are read one at a time, like snapshot splits
    private final Queue<TieringLogSplit> currentPendingDeletionVectorSplits;
    @Nullable private DeletionVectorSplitHandler currentDeletionVectorSplitHandler;
    private final Queue<LakeFileChangeSplit> pendingLakeFileChangeSplits = new ArrayDeque<>();
    @Nullable private LakeFileChangeSplit currentLakeFileChangeSplit;
    // whether the current table uses the Arrow record batch path for tiering
    @Nullable private Boolean currentTableUseRecordBatchPath;

    // map from table bucket to split id
    private final Map<TableBucket, TieringSplit> currentTableSplitsByBucket;
    private final Map<TableBucket, Long> currentTableStoppingOffsets;

    // partition id -> actual bucket count for the current table's partitions
    private final Map<Long, Integer> currentTablePartitionBucketCounts = new HashMap<>();

    private final Map<TableBucket, LogOffsetAndTimestamp> currentTableTieredOffsetAndTimestamp;

    private final Set<TieringSplit> currentEmptySplits;

    private final TieringMetrics tieringMetrics;
    private final boolean unshadedArrowAvailable;
    @Nullable private final String[] ioTmpDirs;
    @Nullable private final LakeStorage lakeStorage;
    private final WriterMemoryPool writerMemoryPool =
            new WriterMemoryPool(DELETION_VECTORS_MEMORY_BYTES);

    public TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            TieringMetrics tieringMetrics) {
        this(
                connection,
                lakeTieringFactory,
                userClassLoader,
                DEFAULT_POLL_TIMEOUT,
                tieringMetrics,
                null,
                null);
    }

    @VisibleForTesting
    protected TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            Duration pollTimeout,
            TieringMetrics tieringMetrics) {
        this(
                connection,
                lakeTieringFactory,
                userClassLoader,
                pollTimeout,
                tieringMetrics,
                null,
                null);
    }

    @VisibleForTesting
    protected TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            Duration pollTimeout,
            TieringMetrics tieringMetrics,
            @Nullable String[] ioTmpDirs,
            @Nullable LakeStorage lakeStorage) {
        this.lakeStorage = lakeStorage;
        this.lakeTieringFactory = lakeTieringFactory;
        // owned by TieringSourceReader
        this.connection = connection;
        this.pendingTieringTables = new ArrayDeque<>();
        this.pendingTieringSplits = new HashMap<>();
        this.currentTableStoppingOffsets = new HashMap<>();
        this.currentTableTieredOffsetAndTimestamp = new HashMap<>();
        this.currentEmptySplits = new HashSet<>();
        this.currentTableSplitsByBucket = new HashMap<>();
        this.lakeWriters = new HashMap<>();
        this.currentPendingSnapshotSplits = new ArrayDeque<>();
        this.currentPendingDeletionVectorSplits = new ArrayDeque<>();
        this.reachTieringMaxDurationTables = new HashSet<>();
        this.pollTimeout = pollTimeout;
        this.tieringMetrics = tieringMetrics;
        this.unshadedArrowAvailable = checkUnshadedArrowAvailable(userClassLoader);
        this.ioTmpDirs = ioTmpDirs;
    }

    @Override
    public RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> fetch() throws IOException {
        // check empty splits
        if (!currentEmptySplits.isEmpty()) {
            LOG.info("Empty split(s) {} finished.", currentEmptySplits);
            TableBucketWriteResultWithSplitIds records = forEmptySplits(currentEmptySplits);
            currentEmptySplits.forEach(
                    split -> currentTableSplitsByBucket.remove(split.getTableBucket()));
            mayFinishCurrentTable();
            currentEmptySplits.clear();
            return records;
        }
        checkSplitOrStartNext();

        if (currentLakeFileChangeSplit != null) {
            return fetchLakeFileChangeSplit(currentLakeFileChangeSplit);
        }
        // may read snapshot firstly
        if (currentSnapshotSplitReader != null) {
            return fetchSnapshotSplit();
        }
        if (currentDeletionVectorSplitHandler != null) {
            return fetchDeletionVectorSplit();
        }
        if (currentLogScanner != null) {
            return fetchLogSplits();
        }
        return emptyTableBucketWriteResultWithSplitIds();
    }

    private TableBucketWriteResultWithSplitIds fetchLakeFileChangeSplit(LakeFileChangeSplit split)
            throws IOException {
        long startNanos = System.nanoTime();
        TableBucketWriteResult<WriteResult> result;
        try {
            if (split.isEmpty()) {
                result = TableBucketWriteResult.empty(split);
            } else {
                StagedBucketDelta delta =
                        PositionIndexDeltaBuilder.buildFromFileChanges(
                                writerContext(split),
                                lakeStorage,
                                split.getAddedFileSplits(),
                                split.getRemovedFileNames());
                result = TableBucketWriteResult.completed(split, delta);
                LOG.info(
                        "Split {} of table {} indexed {} files and removed {} files from the position index in {} ms.",
                        split.splitId(),
                        split.getTablePath(),
                        delta.getFiles().size(),
                        delta.getRemovedFiles().size(),
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
            }
        } catch (Exception failure) {
            LOG.warn(
                    "Failed to build the position index for split {} of table {} after {} ms.",
                    split.splitId(),
                    split.getTablePath(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos),
                    failure);
            result = TableBucketWriteResult.failed(split, failure);
        }
        currentLakeFileChangeSplit = null;
        return finishSplit(result);
    }

    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> fetchSnapshotSplit()
            throws IOException {
        // for snapshot split, we don't force to complete it
        // since we rely on the log offset for the snapshot to
        // do next tiering, if force to complete, we can't get the log offset
        CloseableIterator<RecordAndPos> recordIterator = currentSnapshotSplitReader.readBatch();
        if (recordIterator == null) {
            LOG.info("Split {} is finished", currentSnapshotSplit.splitId());
            return finishCurrentSnapshotSplit();
        } else {
            return forSnapshotSplitRecords(recordIterator);
        }
    }

    /**
     * Reads the current split of a table with deletion vectors. Like a snapshot split, it is not
     * forced to complete, since its log deletion vector holds only at the split's end. A failure is
     * passed on in the write result instead of failing the reader, and the table is tiered again.
     */
    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> fetchDeletionVectorSplit()
            throws IOException {
        TieringLogSplit split = checkNotNull(currentDeletionVectorSplitHandler).split();
        TableBucketWriteResult<WriteResult> writeResult;
        try {
            writeResult = tryProcessDeletionVectorSplit(currentDeletionVectorSplitHandler);
        } catch (IOException | RuntimeException e) {
            if (Thread.currentThread().isInterrupted()) {
                // the reader is closing
                throw e;
            }
            LOG.warn(
                    "Split {} failed, table {} will be tiered again.",
                    split.splitId(),
                    split.getTablePath(),
                    e);
            IOUtils.closeQuietly(
                    lakeWriters.remove(split.getTableBucket()),
                    "lake writer for bucket " + split.getTableBucket());
            writeResult = TableBucketWriteResult.failed(split, e);
        }
        return writeResult == null
                ? emptyTableBucketWriteResultWithSplitIds()
                : finishCurrentDeletionVectorSplit(writeResult);
    }

    /** Returns the split's write result, or null if the split is not read to its end yet. */
    @Nullable
    private TableBucketWriteResult<WriteResult> tryProcessDeletionVectorSplit(
            DeletionVectorSplitHandler handler) throws IOException {
        TieringLogSplit split = handler.split();
        TableBucket bucket = split.getTableBucket();
        if (!currentTableStoppingOffsets.containsKey(bucket)) {
            if (!handler.tryLoadDeletionVectors(pollTimeout)) {
                return null;
            }
            if (handler.isLogRangeEmpty()) {
                return TableBucketWriteResult.empty(split);
            }
            handler.writePositionDeletes(() -> getOrCreateLakeWriter(split));
            subscribeLog(split, handler.startingOffset(), handler.stoppingOffset());
        }

        ScanRecords scanRecords = checkNotNull(currentLogScanner).poll(pollTimeout);
        if (!scanRecords.buckets().contains(bucket)) {
            return null;
        }
        long stoppingOffset = handler.stoppingOffset();
        boolean finished =
                processBucketRecords(
                        bucket,
                        scanRecords.records(bucket),
                        (records, lakeWriterSupplier, endOffset) ->
                                writeLogRecords(
                                        records,
                                        handler::shouldWrite,
                                        lakeWriterSupplier,
                                        endOffset),
                        scanRecords.consumedUpToOffset(bucket),
                        stoppingOffset);
        if (!finished) {
            return null;
        }
        handler.finish();
        return completeLakeWriter(
                split, stoppingOffset, currentTableTieredOffsetAndTimestamp.get(bucket).timestamp);
    }

    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> fetchLogSplits()
            throws IOException {
        // force to complete records
        if (reachTieringMaxDurationTables.contains(currentTableId)) {
            return forceCompleteTieringLogRecords();
        }
        if (useRecordBatchPath()) {
            try (ArrowScanRecords arrowScanRecords =
                    ((LogScannerImpl) currentLogScanner).pollRecordBatch(pollTimeout)) {
                return processLogRecords(
                        arrowScanRecords.buckets(),
                        arrowScanRecords::records,
                        this::handleArrowBatchRecords,
                        arrowScanRecords::consumedUpToOffset);
            }
        } else {
            ScanRecords scanRecords = currentLogScanner.poll(pollTimeout);
            return processLogRecords(
                    scanRecords.buckets(),
                    scanRecords::records,
                    this::handleLogRecords,
                    scanRecords::consumedUpToOffset);
        }
    }

    @Override
    public void handleSplitsChanges(SplitsChange<FlinkTieringSplit> splitsChange) {
        if (!(splitsChange instanceof SplitsAddition)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The SplitChange type of %s is not supported.",
                            splitsChange.getClass()));
        }
        for (FlinkTieringSplit flinkSplit : splitsChange.splits()) {
            TieringSplit split = flinkSplit.unwrap();
            LOG.info("add split {}", split.splitId());
            if (split.shouldSkipCurrentRound()) {
                // if the split is forced to ignore,
                // mark it as empty
                LOG.info(
                        "ignore split {} since the split is set to skip the current round of tiering.",
                        split.splitId());
                currentEmptySplits.add(split);
                continue;
            }
            long tableId = split.getTableBucket().getTableId();
            // the split belongs to the current table
            if (currentTableId != null && currentTableId == tableId) {
                addSplitToCurrentTable(split);
            } else {
                Set<TieringSplit> alreadyPendingSplits = pendingTieringSplits.get(tableId);
                if (alreadyPendingSplits != null) {
                    // add to the already pending splits
                    alreadyPendingSplits.add(split);
                } else {
                    Set<TieringSplit> pendingSplits = new HashSet<>();
                    pendingSplits.add(split);
                    pendingTieringSplits.put(tableId, pendingSplits);
                    pendingTieringTables.add(tableId);
                }
            }
        }
    }

    private void addSplitToCurrentTable(TieringSplit split) {
        this.currentTableSplitsByBucket.put(split.getTableBucket(), split);
        if (split instanceof LakeFileChangeSplit) {
            pendingLakeFileChangeSplits.add((LakeFileChangeSplit) split);
        } else if (split.isTieringSnapshotSplit()) {
            this.currentPendingSnapshotSplits.add((TieringSnapshotSplit) split);
        } else if (split.isTieringLogSplit()) {
            TieringLogSplit logSplit = (TieringLogSplit) split;
            if (checkNotNull(currentTable)
                    .getTableInfo()
                    .getTableConfig()
                    .isDeletionVectorsEnabled()) {
                this.currentPendingDeletionVectorSplits.add(logSplit);
            } else {
                subscribeLog(logSplit, logSplit.getStartingOffset(), logSplit.getStoppingOffset());
            }
        }
    }

    private void checkSplitOrStartNext() {
        if (currentSnapshotSplitReader != null || currentDeletionVectorSplitHandler != null) {
            return;
        }

        // may poll next snapshot split to read
        TieringSnapshotSplit nextSnapshotSplit = currentPendingSnapshotSplits.poll();
        if (nextSnapshotSplit != null) {
            Table table = getOrMoveToTable(nextSnapshotSplit);
            currentSnapshotSplit = nextSnapshotSplit;
            currentSnapshotSplitReader =
                    new BoundedSplitReader(
                            table.newScan()
                                    .createBatchScanner(
                                            currentSnapshotSplit.getTableBucket(),
                                            currentSnapshotSplit.getSnapshotId()),
                            0);
            return;
        }

        // may read the next split of a table with deletion vectors
        TieringLogSplit nextDeletionVectorSplit = currentPendingDeletionVectorSplits.poll();
        if (nextDeletionVectorSplit != null) {
            currentDeletionVectorSplitHandler =
                    DeletionVectorSplitHandler.fetchDeletionVectors(
                            nextDeletionVectorSplit,
                            connection.getAdmin(),
                            connection
                                    .getConfiguration()
                                    .get(ConfigOptions.CLIENT_REQUEST_TIMEOUT));
            return;
        }

        // File change splits use the current table's metadata without opening a log scanner.
        // Finish them before switching to the next table.
        if (currentTable == null) {
            Long pendingTableId = pendingTieringTables.poll();
            if (pendingTableId == null) {
                return;
            }
            for (TieringSplit split : pendingTieringSplits.remove(pendingTableId)) {
                getOrMoveToTable(split);
                addSplitToCurrentTable(split);
            }
        }
        currentLakeFileChangeSplit = pendingLakeFileChangeSplits.poll();
    }

    private Table getOrMoveToTable(TieringSplit split) {
        if (currentTable == null) {
            TablePath tablePath = split.getTablePath();
            currentTable = connection.getTable(tablePath);
            currentTablePath = tablePath;
            currentTableId = split.getTableBucket().getTableId();
            TableInfo currentTableInfo = checkNotNull(currentTable).getTableInfo();
            // check currentTable's id for the table path is same with table id of the tiering
            // split, if not, it means the tiering split is for a previous dropped table. let's fail
            // directly
            // todo: we should skip and notify enumerator that the table id is not tiering now
            // instead of fail directly
            checkArgument(
                    currentTableInfo.getTableId() == split.getTableBucket().getTableId(),
                    "The current table id %s for table path %s is different from the table id %s in TieringSplit split.",
                    currentTableInfo.getTableId(),
                    tablePath,
                    split.getTableBucket().getTableId());
            // Snapshot each partition's actual bucket count so lake writers can stamp per-partition
            // bucket layouts correctly after an ALTER bucket.num.
            if (currentTableInfo.isPartitioned()) {
                try {
                    // the admin is a shared per-connection instance, so it must not be closed here
                    Admin admin = connection.getAdmin();
                    for (PartitionInfo partitionInfo :
                            admin.listPartitionInfos(tablePath, true).get()) {
                        currentTablePartitionBucketCounts.put(
                                partitionInfo.getPartitionId(), partitionInfo.getBucketCount());
                    }
                } catch (Exception e) {
                    throw new FlussRuntimeException(
                            "Failed to list partition infos for table " + tablePath, e);
                }
            }
            LOG.info("Start to tier table {} with table id {}.", currentTablePath, currentTableId);
        }
        return currentTable;
    }

    private void mayCreateLogScanner() {
        if (currentLogScanner == null) {
            currentLogScanner = checkNotNull(currentTable).newScan().createLogScanner();
        }
    }

    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>>
            forceCompleteTieringLogRecords() throws IOException {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();

        // force finish all splits
        Iterator<Map.Entry<TableBucket, TieringSplit>> currentTieringSplitsIterator =
                currentTableSplitsByBucket.entrySet().iterator();
        while (currentTieringSplitsIterator.hasNext()) {
            Map.Entry<TableBucket, TieringSplit> entry = currentTieringSplitsIterator.next();
            TableBucket bucket = entry.getKey();
            TieringSplit split = entry.getValue();
            if (split != null && split.isTieringLogSplit()) {
                // get the current offset, timestamp that tiered so far
                LogOffsetAndTimestamp logOffsetAndTimestamp =
                        currentTableTieredOffsetAndTimestamp.get(bucket);
                long logEndOffset =
                        logOffsetAndTimestamp == null
                                ? UNKNOWN_BUCKET_OFFSET
                                // logEndOffset is equal to offset tiered + 1
                                : logOffsetAndTimestamp.logOffset + 1;
                long timestamp =
                        logOffsetAndTimestamp == null
                                ? UNKNOWN_BUCKET_TIMESTAMP
                                : logOffsetAndTimestamp.timestamp;
                TableBucketWriteResult<WriteResult> bucketWriteResult =
                        completeLakeWriter(split, logEndOffset, timestamp);

                if (logEndOffset == UNKNOWN_BUCKET_OFFSET) {
                    // when the log end offset is unknown, the write result must be
                    // null, otherwise, we should throw exception directly to avoid data
                    // inconsistent
                    checkState(
                            bucketWriteResult.writeResult() == null,
                            "bucketWriteResult must be null when log end offset is unknown when tiering "
                                    + split);
                }

                writeResults.put(bucket, bucketWriteResult);
                finishedSplitIds.put(bucket, split.splitId());
                LOG.info(
                        "Split {} is forced to be finished due to tiering reach max duration, "
                                + "write result {}, logEndOffset {}, timestamp {}",
                        split.splitId(),
                        bucketWriteResult,
                        logEndOffset,
                        timestamp);
                currentTieringSplitsIterator.remove();
            }
        }
        reachTieringMaxDurationTables.remove(this.currentTableId);
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * Uses Arrow batches for append-only Paimon tables unless the schema contains VARIANT. The
     * Fluss row reader reconstructs shredded values and handles nested VARIANT fields before
     * passing them to Paimon.
     */
    private boolean useRecordBatchPath() {
        if (currentTableUseRecordBatchPath != null) {
            return currentTableUseRecordBatchPath;
        }
        TableInfo tableInfo = checkNotNull(currentTable).getTableInfo();

        currentTableUseRecordBatchPath =
                unshadedArrowAvailable
                        && !tableInfo.hasPrimaryKey()
                        && tableInfo.getTableConfig().getLogFormat() == LogFormat.ARROW
                        && tableInfo.getTableConfig().getDataLakeFormat().orElse(null)
                                == DataLakeFormat.PAIMON
                        && !containsVariant(tableInfo.getRowType());
        return currentTableUseRecordBatchPath;
    }

    private static boolean containsVariant(DataType type) {
        return type.is(DataTypeRoot.VARIANT)
                || type.getChildren().stream().anyMatch(TieringSplitReader::containsVariant);
    }

    /**
     * Generic template method for processing tiering log records. Encapsulates the shared workflow
     * of bucket traversal, stopping offset checks, LakeWriter management, offset/timestamp
     * tracking, split completion, and table completion.
     *
     * @param buckets the set of buckets that have records
     * @param recordsExtractor function to extract records for a given bucket
     * @param handler callback for processing records within a single bucket
     * @param consumedUpToOffsetExtractor function to extract the consumed-up-to offset for a given
     *     bucket. The offset is used for progress tracking and split completion even when records
     *     are empty.
     * @param <R> the record type
     * @return the write results and finished split IDs
     * @throws IOException if an I/O error occurs during processing
     */
    private <R> RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> processLogRecords(
            Set<TableBucket> buckets,
            Function<TableBucket, List<R>> recordsExtractor,
            BucketRecordsHandler<R> handler,
            Function<TableBucket, Long> consumedUpToOffsetExtractor)
            throws IOException {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();

        // Iterate every polled bucket, including those that only advanced their offset.
        for (TableBucket bucket : buckets) {
            Long stoppingOffset = currentTableStoppingOffsets.get(bucket);
            if (stoppingOffset == null) {
                continue;
            }

            boolean finished =
                    processBucketRecords(
                            bucket,
                            recordsExtractor.apply(bucket),
                            handler,
                            consumedUpToOffsetExtractor.apply(bucket),
                            stoppingOffset);
            if (!finished) {
                continue;
            }

            // Split completion: unsubscribe, remove split, complete lake writer.
            currentTableStoppingOffsets.remove(bucket);
            if (bucket.getPartitionId() != null) {
                currentLogScanner.unsubscribe(bucket.getPartitionId(), bucket.getBucket());
            } else {
                // todo: should unsubscribe the log split if unsubscribe bucket for
                // un-partitioned table is supported
            }
            TieringSplit currentTieringSplit = currentTableSplitsByBucket.remove(bucket);
            String currentSplitId = currentTieringSplit.splitId();
            writeResults.put(
                    bucket,
                    completeLakeWriter(
                            currentTieringSplit,
                            stoppingOffset,
                            currentTableTieredOffsetAndTimestamp.get(bucket).timestamp));
            finishedSplitIds.put(bucket, currentSplitId);
            LOG.info(
                    "Finish tier bucket {} for table {}, split: {}.",
                    bucket,
                    currentTablePath,
                    currentSplitId);
        }

        if (!finishedSplitIds.isEmpty()) {
            mayFinishCurrentTable();
        }

        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * Writes the records polled for a bucket to the lake and tracks the progress of its split.
     *
     * @return whether the split is read up to {@code stoppingOffset}
     */
    private <R> boolean processBucketRecords(
            TableBucket bucket,
            List<R> records,
            BucketRecordsHandler<R> handler,
            @Nullable Long consumedUpToOffset,
            long stoppingOffset)
            throws IOException {
        // consumedUpToOffset is an exclusive upper bound: all offsets before it have been
        // consumed by the scanner in this poll round. It may advance even when records is
        // empty, e.g. when FIRST_ROW filters duplicate upserts into empty WAL batches.
        checkState(
                consumedUpToOffset != null,
                "Missing consumed-up-to offset for polled bucket %s.",
                bucket);

        // Write records to the lake; returns the last written timestamp,
        // or UNKNOWN_BUCKET_TIMESTAMP if no records were actually written.
        long lastWrittenTimestamp =
                handler.handleRecords(
                        records,
                        () -> getOrCreateLakeWriter(currentTableSplitsByBucket.get(bucket)),
                        stoppingOffset);

        // The split owns offsets before stoppingOffset only. If the scanner consumed past
        // the split boundary, cap the tiered progress at stoppingOffset so the next split
        // still owns later data.
        long tieredLogEndOffset = Math.min(consumedUpToOffset, stoppingOffset);
        long tieredTimestamp;
        if (lastWrittenTimestamp >= 0) {
            tieredTimestamp = lastWrittenTimestamp;
        } else {
            LogOffsetAndTimestamp latest = currentTableTieredOffsetAndTimestamp.get(bucket);
            tieredTimestamp = latest != null ? latest.timestamp : UNKNOWN_BUCKET_TIMESTAMP;
        }
        currentTableTieredOffsetAndTimestamp.put(
                bucket, new LogOffsetAndTimestamp(tieredLogEndOffset - 1, tieredTimestamp));

        // The split owns offsets below stoppingOffset. If the scanner has not consumed up
        // to that exclusive bound yet, keep the split active.
        return consumedUpToOffset >= stoppingOffset;
    }

    /**
     * Handles row-based ScanRecord writing for the log path.
     *
     * @return the timestamp of the last written record, or -1 if no records were written
     */
    private long handleLogRecords(
            List<ScanRecord> records,
            SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
            long stoppingOffset)
            throws IOException {
        return writeLogRecords(records, record -> true, lakeWriterSupplier, stoppingOffset);
    }

    /**
     * Writes the records {@code filter} accepts. A record it rejects is tiered too: the split's log
     * end offset covers it.
     *
     * @return the timestamp of the last tiered record, or -1 if there was none
     */
    private long writeLogRecords(
            List<ScanRecord> records,
            FunctionWithException<ScanRecord, Boolean, IOException> filter,
            SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
            long stoppingOffset)
            throws IOException {
        long lastWrittenTimestamp = UNKNOWN_BUCKET_TIMESTAMP;
        LakeWriter<?> lakeWriter = null;
        for (ScanRecord record : records) {
            if (record.logOffset() < stoppingOffset) {
                if (filter.apply(record)) {
                    if (lakeWriter == null) {
                        lakeWriter = lakeWriterSupplier.get();
                    }
                    lakeWriter.write(record);
                }
                lastWrittenTimestamp = record.timestamp();
                if (record.getSizeInBytes() > 0) {
                    tieringMetrics.recordBytesRead(record.getSizeInBytes());
                }
            }
        }
        return lastWrittenTimestamp;
    }

    /**
     * Handles Arrow batch writing for the record batch path.
     *
     * @return the timestamp of the last written batch, or -1 if no batches were written
     */
    private long handleArrowBatchRecords(
            List<ArrowBatchData> batches,
            SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
            long stoppingOffset)
            throws IOException {
        SupportsRecordBatchWrite batchWriter = null;
        long lastWrittenTimestamp = UNKNOWN_BUCKET_TIMESTAMP;
        for (ArrowBatchData batch : batches) {
            long batchBaseOffset = batch.getBaseLogOffset();
            long batchRecordCount = batch.getRecordCount();
            long batchTimestamp = batch.getTimestamp();
            if (batchBaseOffset >= stoppingOffset) {
                batch.close();
                continue;
            }

            long writableRowCount = stoppingOffset - batchBaseOffset;
            int writableRows = (int) Math.min(batchRecordCount, writableRowCount);
            if (writableRows <= 0) {
                batch.close();
                continue;
            }

            if (batchWriter == null) {
                LakeWriter<?> lakeWriter = lakeWriterSupplier.get();
                if (!(lakeWriter instanceof SupportsRecordBatchWrite)) {
                    throw new IOException(
                            "LakeWriter does not support RecordBatch writes: "
                                    + lakeWriter.getClass().getName());
                }
                batchWriter = (SupportsRecordBatchWrite) lakeWriter;
            }

            ArrowBatchData batchToWrite = batch;
            if (writableRows < batchRecordCount) {
                batchToWrite = batch.truncateAndTransferOwnership(writableRows);
            }
            long batchSizeInBytes = batchToWrite.getSizeInBytes();
            try (ArrowRecordBatch arrowRecordBatch = new ArrowRecordBatch(batchToWrite)) {
                batchWriter.write(arrowRecordBatch);
            }
            if (batchSizeInBytes > 0) {
                tieringMetrics.recordBytesRead(batchSizeInBytes);
            }
            lastWrittenTimestamp = batchTimestamp;
        }
        return lastWrittenTimestamp;
    }

    private LakeWriter<WriteResult> getOrCreateLakeWriter(TieringSplit split) throws IOException {
        TableBucket bucket = split.getTableBucket();
        LakeWriter<WriteResult> lakeWriter = lakeWriters.get(bucket);
        if (lakeWriter == null) {
            lakeWriter = lakeTieringFactory.createLakeWriter(writerContext(split));
            lakeWriters.put(bucket, lakeWriter);
        }
        return lakeWriter;
    }

    private TieringWriterInitContext writerContext(TieringSplit split) {
        TableBucket bucket = split.getTableBucket();
        Integer count =
                bucket.getPartitionId() == null
                        ? null
                        : currentTablePartitionBucketCounts.get(bucket.getPartitionId());
        TableInfo table = checkNotNull(currentTable).getTableInfo();
        boolean withIndex =
                split instanceof LakeFileChangeSplit || currentDeletionVectorSplitHandler != null;
        return new TieringWriterInitContext(
                currentTablePath,
                bucket,
                split.getPartitionName(),
                table,
                split.getSplitIndex(),
                split.getTieringRoundTimestamp(),
                count,
                ioTmpDirs,
                split.getBaseLakeSnapshotId(),
                withIndex
                        ? FlussPaths.remoteLakeTableSnapshotDir(
                                table, connection.getConfiguration())
                        : null,
                withIndex ? writerMemoryPool : null);
    }

    private TableBucketWriteResult<WriteResult> completeLakeWriter(
            TieringSplit split, long logEndOffset, long maxTimestamp) throws IOException {
        TableBucket bucket = split.getTableBucket();
        LakeWriter<WriteResult> lakeWriter = lakeWriters.remove(bucket);
        WriteResult writeResult = null;
        if (lakeWriter != null) {
            try {
                writeResult = lakeWriter.complete();
            } catch (Exception e) {
                // make sure the lake writer is always closed to release resources
                // when complete fails, otherwise resources like arrow buffers leak
                IOUtils.closeQuietly(lakeWriter, "lake writer for bucket " + bucket);
                throw e;
            }
            lakeWriter.close();
        }
        return TableBucketWriteResult.completed(split, writeResult, logEndOffset, maxTimestamp);
    }

    private TableBucketWriteResultWithSplitIds forEmptySplits(Set<TieringSplit> emptySplits) {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        for (TieringSplit tieringSplit : emptySplits) {
            TableBucket tableBucket = tieringSplit.getTableBucket();
            finishedSplitIds.put(tableBucket, tieringSplit.splitId());
            writeResults.put(tableBucket, TableBucketWriteResult.empty(tieringSplit));
        }
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    private void mayFinishCurrentTable() throws IOException {
        // no any pending splits for the table, just finish the table
        if (currentTableSplitsByBucket.isEmpty()) {
            finishCurrentTable();
        }
    }

    private TableBucketWriteResultWithSplitIds finishCurrentSnapshotSplit() throws IOException {
        TableBucketWriteResult<WriteResult> writeResult =
                completeLakeWriter(
                        currentSnapshotSplit,
                        currentSnapshotSplit.getLogOffsetOfSnapshot(),
                        UNKNOWN_BUCKET_TIMESTAMP);
        closeCurrentSnapshotSplit();
        return finishSplit(writeResult);
    }

    private TableBucketWriteResultWithSplitIds finishCurrentDeletionVectorSplit(
            TableBucketWriteResult<WriteResult> writeResult) throws IOException {
        TableBucket tableBucket = writeResult.tableBucket();
        currentDeletionVectorSplitHandler = null;
        if (currentTableStoppingOffsets.remove(tableBucket) != null) {
            // the table's next split is read with the same scanner
            if (tableBucket.getPartitionId() != null) {
                currentLogScanner.unsubscribe(
                        tableBucket.getPartitionId(), tableBucket.getBucket());
            } else {
                currentLogScanner.unsubscribe(tableBucket.getBucket());
            }
        }
        return finishSplit(writeResult);
    }

    private TableBucketWriteResultWithSplitIds finishSplit(
            TableBucketWriteResult<WriteResult> writeResult) throws IOException {
        TableBucket tableBucket = writeResult.tableBucket();
        String splitId = currentTableSplitsByBucket.remove(tableBucket).splitId();
        if (writeResult.failureReason() == null && !writeResult.isLakeFileChange()) {
            LOG.info(
                    "Finish tier bucket {} for table {}, split: {}.",
                    tableBucket,
                    currentTablePath,
                    splitId);
        }
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(
                Collections.singletonMap(tableBucket, writeResult),
                Collections.singletonMap(tableBucket, splitId));
    }

    private TableBucketWriteResultWithSplitIds forSnapshotSplitRecords(
            CloseableIterator<RecordAndPos> recordIterator) throws IOException {
        LakeWriter<WriteResult> lakeWriter = null;
        while (recordIterator.hasNext()) {
            ScanRecord scanRecord = recordIterator.next().record();
            if (lakeWriter == null) {
                lakeWriter = getOrCreateLakeWriter(checkNotNull(currentSnapshotSplit));
            }
            lakeWriter.write(scanRecord);
            if (scanRecord.getSizeInBytes() > 0) {
                tieringMetrics.recordBytesRead(scanRecord.getSizeInBytes());
            }
        }
        recordIterator.close();
        return emptyTableBucketWriteResultWithSplitIds();
    }

    private TableBucketWriteResultWithSplitIds emptyTableBucketWriteResultWithSplitIds() {
        return new TableBucketWriteResultWithSplitIds();
    }

    private void closeCurrentSnapshotSplit() throws IOException {
        try {
            currentSnapshotSplitReader.close();
        } catch (Exception e) {
            throw new IOException("Fail to close current snapshot split reader.", e);
        }
        currentSnapshotSplitReader = null;
        currentSnapshotSplit = null;
    }

    private void finishCurrentTable() throws IOException {
        // defensive cleanup: lake writers should have been completed and closed when
        // their splits finished, close any residual writers before closing the log
        // scanner since their resources may be allocated from the scanner
        closeAllLakeWriters();
        try {
            if (currentLogScanner != null) {
                currentLogScanner.close();
                currentLogScanner = null;
            }

            if (currentSnapshotSplitReader != null) {
                currentSnapshotSplitReader.close();
                currentSnapshotSplitReader = null;
            }

            if (currentTable != null) {
                currentTable.close();
                currentTable = null;
            }
        } catch (Exception e) {
            throw new IOException("Fail to finish current table.", e);
        }
        reachTieringMaxDurationTables.remove(currentTableId);
        // before switch to a new table, mark all as empty or null
        currentTableId = null;
        currentTablePath = null;
        currentTableUseRecordBatchPath = null;
        currentPendingSnapshotSplits.clear();
        currentPendingDeletionVectorSplits.clear();
        pendingLakeFileChangeSplits.clear();
        currentTableStoppingOffsets.clear();
        currentTableTieredOffsetAndTimestamp.clear();
        currentTableSplitsByBucket.clear();
        currentTablePartitionBucketCounts.clear();
    }

    /**
     * Handle a table reach max tiering duration. This will mark the current table as reaching max
     * duration, and it will be force completed in the next fetch cycle.
     */
    public void handleTableReachTieringMaxDuration(long tableId) {
        LOG.info(
                "handleTableReachTieringMaxDuration, currentTableId: {}, pendingTieringSplits: {}",
                currentTableId,
                pendingTieringSplits);
        if ((currentTableId != null && currentTableId.equals(tableId))
                || pendingTieringSplits.containsKey(tableId)) {
            LOG.info("Table {} reach tiering max duration, will force to complete.", tableId);
            reachTieringMaxDurationTables.add(tableId);
        }
    }

    @Override
    public void wakeUp() {
        if (currentLogScanner != null) {
            currentLogScanner.wakeup();
        }
    }

    @Override
    public void close() throws Exception {
        // lake writers must be closed before the log scanner since their resources
        // (e.g. arrow buffers) may be allocated from the scanner;
        // the connection is owned and closed by TieringSourceReader
        List<AutoCloseable> closeables = new ArrayList<>(lakeWriters.values());
        closeables.add(currentSnapshotSplitReader);
        closeables.add(currentLogScanner);
        closeables.add(currentTable);

        // clear the fields to make close() idempotent
        lakeWriters.clear();
        currentSnapshotSplitReader = null;
        currentLogScanner = null;
        currentTable = null;

        IOUtils.closeAll(closeables);
    }

    private void closeAllLakeWriters() {
        if (lakeWriters.isEmpty()) {
            return;
        }
        LOG.warn(
                "{} lake writer(s) of table {} are still in-flight, closing them.",
                lakeWriters.size(),
                currentTablePath);
        for (Map.Entry<TableBucket, LakeWriter<WriteResult>> entry : lakeWriters.entrySet()) {
            IOUtils.closeQuietly(entry.getValue(), "lake writer for bucket " + entry.getKey());
        }
        lakeWriters.clear();

        // don't need to close connection, will be closed by TieringSourceReader
    }

    private void subscribeLog(TieringLogSplit logSplit, long startingOffset, long stoppingOffset) {
        // assign bucket offset dynamically
        TableBucket tableBucket = logSplit.getTableBucket();
        if (startingOffset >= stoppingOffset || stoppingOffset <= 0) {
            currentEmptySplits.add(logSplit);
            return;
        }

        mayCreateLogScanner();
        Long partitionId = tableBucket.getPartitionId();
        int bucket = tableBucket.getBucket();
        checkNotNull(currentLogScanner, "current log scanner shouldn't be null.");
        if (partitionId != null) {
            currentLogScanner.subscribe(partitionId, bucket, startingOffset);
        } else {
            // If no partition id, subscribe by bucket only.
            currentLogScanner.subscribe(bucket, startingOffset);
        }
        currentTableStoppingOffsets.put(tableBucket, stoppingOffset);
        LOG.info(
                "Subscribe to read log for split {} from starting offset {} to end offset {}.",
                logSplit.splitId(),
                startingOffset,
                stoppingOffset);
    }

    private class TableBucketWriteResultWithSplitIds
            implements RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> {

        private final Iterator<TableBucket> bucketIterator;

        private final Map<TableBucket, TableBucketWriteResult<WriteResult>> bucketWriteResults;
        private final Map<TableBucket, String> bucketSplits;

        @Nullable private TableBucketWriteResult<WriteResult> writeResultForCurrentSplit;

        public TableBucketWriteResultWithSplitIds() {
            this(Collections.emptyMap(), Collections.emptyMap());
        }

        public TableBucketWriteResultWithSplitIds(
                Map<TableBucket, TableBucketWriteResult<WriteResult>> bucketWriteResults,
                Map<TableBucket, String> bucketSplits) {
            this.bucketIterator = bucketWriteResults.keySet().iterator();
            this.bucketWriteResults = bucketWriteResults;
            this.bucketSplits = bucketSplits;
        }

        @Nullable
        @Override
        public String nextSplit() {
            if (bucketIterator.hasNext()) {
                TableBucket currentBucket = bucketIterator.next();
                writeResultForCurrentSplit = bucketWriteResults.get(currentBucket);
                return bucketSplits.get(currentBucket);
            } else {
                writeResultForCurrentSplit = null;
                return null;
            }
        }

        @Nullable
        @Override
        public TableBucketWriteResult<WriteResult> nextRecordFromSplit() {
            if (writeResultForCurrentSplit != null) {
                TableBucketWriteResult<WriteResult> bucketWriteResult = writeResultForCurrentSplit;
                writeResultForCurrentSplit = null;
                return bucketWriteResult;
            } else {
                return null;
            }
        }

        @Override
        public Set<String> finishedSplits() {
            return new HashSet<>(bucketSplits.values());
        }
    }

    /**
     * Callback interface for processing records within a single bucket. Encapsulates the
     * differences in write strategy between the row-based (ScanRecord) and Arrow batch
     * (ArrowBatchData) paths.
     *
     * @param <R> the record type (ScanRecord or ArrowBatchData)
     */
    @FunctionalInterface
    private interface BucketRecordsHandler<R> {

        /**
         * Processes the records for a bucket and writes them to the lake.
         *
         * @param records the records for this bucket
         * @param lakeWriterSupplier supplier for lazily creating the lake writer
         * @param stoppingOffset the stopping offset for this bucket
         * @return the timestamp of the last written record, or -1 if no records were written
         * @throws IOException if an I/O error occurs during writing
         */
        long handleRecords(
                List<R> records,
                SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
                long stoppingOffset)
                throws IOException;
    }

    private static boolean checkUnshadedArrowAvailable(ClassLoader classLoader) {
        try {
            Class.forName("org.apache.arrow.vector.VectorSchemaRoot", false, classLoader);
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private static final class LogOffsetAndTimestamp {

        private final long logOffset;
        private final long timestamp;

        public LogOffsetAndTimestamp(long logOffset, long timestamp) {
            this.logOffset = logOffset;
            this.timestamp = timestamp;
        }
    }
}
