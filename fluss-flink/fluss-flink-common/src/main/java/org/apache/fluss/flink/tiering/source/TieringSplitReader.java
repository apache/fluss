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
import org.apache.fluss.client.admin.DeletionVectorAdmin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.ArrowScanRecords;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringWriterInitContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.flink.source.reader.BoundedSplitReader;
import org.apache.fluss.flink.source.reader.RecordAndPos;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.batch.ArrowRecordBatch;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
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
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.function.SupplierWithException;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import java.util.function.Function;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The {@link SplitReader} implementation which will read Fluss and write to lake.
 *
 * <p>A planned round of a table with deletion vectors ({@link TieringLogSplit#isPlannedRound()}) is
 * read through its bucket leader's answer for the round's lake snapshot. The answer's log end is
 * the round's end, the reader skips the versions the answer's log mask names, and the lake writer
 * gets the answer's deletes. A round is written exactly up to its end. If an answer doesn't match
 * the round, the round is read again, up to {@link #MAX_ROUND_ATTEMPTS} times. A round's own
 * failure fails only its table's round, through a failed write result ({@link
 * TableBucketWriteResult#failureReason()}).
 */
public class TieringSplitReader<WriteResult>
        implements SplitReader<TableBucketWriteResult<WriteResult>, FlinkTieringSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(TieringSplitReader.class);

    public static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(10_000L);

    // unknown bucket timestamp for empty split or snapshot split
    private static final long UNKNOWN_BUCKET_TIMESTAMP = -1;

    // unknown bucket offset for empty split or snapshot split
    private static final long UNKNOWN_BUCKET_OFFSET = -1;

    private static final long OVERDUE_ROUNDS_CHECK_INTERVAL_MS = 1_000;
    // past the time limit, a planned round that made no progress for this long ends without writing
    @VisibleForTesting static final long STALLED_ROUND_TIMEOUT_MS = 120_000;
    // a persistent mismatch fails the table's round instead of committing an unchecked one
    @VisibleForTesting static final int MAX_ROUND_ATTEMPTS = 3;
    // The heap shared by the reader's lake writers, and the heap for the leaders' answers on top of
    // it. A round waits to fetch its answer while the answer might not fit.
    @VisibleForTesting static final long DELETION_VECTORS_MEMORY_BYTES = 128L << 20;
    private static final int MAX_FAILURE_REASON_LENGTH = 8192;

    private final LakeTieringFactory<WriteResult, ?> lakeTieringFactory;

    private final Duration pollTimeout;

    // the id for the pending tables to be tiered
    private final Queue<Long> pendingTieringTables;
    // the table_id to the pending splits
    private final Map<Long, Set<TieringSplit>> pendingTieringSplits;

    private final Set<Long> reachTieringMaxDurationTables;
    private long nextOverdueRoundsCheckMs;

    private final Map<TableBucket, LakeWriter<WriteResult>> lakeWriters;
    private final Connection connection;

    @Nullable private Long currentTableId;
    @Nullable private TablePath currentTablePath;
    @Nullable private LogScanner currentLogScanner;
    @Nullable private Table currentTable;

    private final Queue<TieringSnapshotSplit> currentPendingSnapshotSplits;
    @Nullable private BoundedSplitReader currentSnapshotSplitReader;
    @Nullable private TieringSnapshotSplit currentSnapshotSplit;
    @Nullable private Integer currentTableNumberOfSplits;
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
    private final Clock clock;
    // sends a planned round's request for deletion vectors to its bucket's leader
    private final BiFunction<
                    TablePath,
                    GetDeletionVectorsRequest,
                    CompletableFuture<GetDeletionVectorsResponse>>
            deletionVectorsFetcher;

    // shared by the lake writers of tables with deletion vectors
    private final WriterMemoryPool writerMemoryPool =
            new WriterMemoryPool(DELETION_VECTORS_MEMORY_BYTES);
    // the current table's planned rounds, in arrival order
    private final Map<TableBucket, PlannedRound> plannedRounds = new LinkedHashMap<>();
    // results of planned rounds that ended early, emitted by the next fetch
    private final Map<TableBucket, TableBucketWriteResult<WriteResult>> endedRounds =
            new HashMap<>();
    // the buckets the log scanner reads
    private final Set<TableBucket> subscribedBuckets = new HashSet<>();
    // completed by wakeUp() to end a wait for the leaders' answers
    private volatile CompletableFuture<Void> wokenUp = new CompletableFuture<>();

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
                SystemClock.getInstance());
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
                SystemClock.getInstance());
    }

    @VisibleForTesting
    protected TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            Duration pollTimeout,
            TieringMetrics tieringMetrics,
            @Nullable String[] ioTmpDirs,
            Clock clock) {
        this(
                connection,
                lakeTieringFactory,
                userClassLoader,
                pollTimeout,
                tieringMetrics,
                ioTmpDirs,
                clock,
                (tablePath, request) ->
                        DeletionVectorAdmin.of(connection.getAdmin())
                                .getDeletionVectors(tablePath, request));
    }

    @VisibleForTesting
    protected TieringSplitReader(
            Connection connection,
            LakeTieringFactory<WriteResult, ?> lakeTieringFactory,
            ClassLoader userClassLoader,
            Duration pollTimeout,
            TieringMetrics tieringMetrics,
            @Nullable String[] ioTmpDirs,
            Clock clock,
            BiFunction<
                            TablePath,
                            GetDeletionVectorsRequest,
                            CompletableFuture<GetDeletionVectorsResponse>>
                    deletionVectorsFetcher) {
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
        this.reachTieringMaxDurationTables = new HashSet<>();
        this.pollTimeout = pollTimeout;
        this.tieringMetrics = tieringMetrics;
        this.unshadedArrowAvailable = checkUnshadedArrowAvailable(userClassLoader);
        this.ioTmpDirs = ioTmpDirs;
        this.clock = clock;
        this.deletionVectorsFetcher = deletionVectorsFetcher;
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

        // may read snapshot firstly
        if (currentSnapshotSplitReader != null) {
            // for snapshot split, we don't force to complete it
            // since we rely on the log offset for the snapshot to
            // do next tiering, if force to complete, we can't get the log offset
            CloseableIterator<RecordAndPos> recordIterator = currentSnapshotSplitReader.readBatch();
            if (recordIterator == null) {
                LOG.info("Split {} is finished", currentSnapshotSplit.splitId());
                return finishCurrentSnapshotSplit();
            } else {
                return forSnapshotSplitRecords(
                        currentSnapshotSplit.getTableBucket(), recordIterator);
            }
        } else {
            if (currentLogScanner != null) {
                subscribeRoundsWithAnswers();
                if (!endedRounds.isEmpty()) {
                    return emitEndedRounds();
                }
                // force to complete records
                if (reachTieringMaxDurationTables.contains(currentTableId)
                        && clock.milliseconds() >= nextOverdueRoundsCheckMs) {
                    return forceCompleteTieringLogRecords();
                }
                if (subscribedBuckets.isEmpty()) {
                    // every round of the table waits for its leader's answer: nothing to read yet
                    if (currentEmptySplits.isEmpty()) {
                        waitForAnswers();
                    }
                    return emptyTableBucketWriteResultWithSplitIds();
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
                    ScanRecords scanRecords;
                    try {
                        scanRecords = currentLogScanner.poll(roundsPollTimeout());
                    } catch (FetchException e) {
                        if (plannedRounds.isEmpty() || readerClosing(e)) {
                            throw e;
                        }
                        failPlannedRounds(e);
                        return emitEndedRounds();
                    }
                    return processLogRecords(
                            scanRecords.buckets(),
                            scanRecords::records,
                            this::handleLogRecords,
                            scanRecords::consumedUpToOffset);
                }
            } else {
                return emptyTableBucketWriteResultWithSplitIds();
            }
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
        if (split.isTieringSnapshotSplit()) {
            this.currentPendingSnapshotSplits.add((TieringSnapshotSplit) split);
        } else if (split.isTieringLogSplit()) {
            subscribeLog((TieringLogSplit) split);
        }
    }

    private void checkSplitOrStartNext() throws IOException {
        if (currentSnapshotSplitReader != null) {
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

        // use current log scanner to read
        if (currentLogScanner != null) {
            return;
        }

        // may poll next table to read
        Long pendingTableId = pendingTieringTables.poll();
        if (pendingTableId == null) {
            return;
        }

        Set<TieringSplit> pendingSplits = pendingTieringSplits.remove(pendingTableId);
        TieringSplit first = pendingSplits.iterator().next();
        try {
            getOrMoveToTable(first);
        } catch (RuntimeException e) {
            // Like a table dropped, or created again, since its round was planned: the committer
            // fails the round, as the table is gone or has another id. After an error for now,
            // the round commits nothing and the table is tiered again in its next round.
            LOG.warn(
                    "Could not start tiering table {} (id {}); its {} splits end without tiering.",
                    first.getTablePath(),
                    pendingTableId,
                    pendingSplits.size(),
                    e);
            finishCurrentTable();
            currentEmptySplits.addAll(pendingSplits);
            return;
        }
        for (TieringSplit split : pendingSplits) {
            addSplitToCurrentTable(split);
        }
    }

    private Table getOrMoveToTable(TieringSplit split) {
        if (currentTable == null) {
            TablePath tablePath = split.getTablePath();
            currentTable = connection.getTable(tablePath);
            currentTablePath = tablePath;
            currentTableId = split.getTableBucket().getTableId();
            currentTableNumberOfSplits = split.getNumberOfSplits();
            TableInfo currentTableInfo = checkNotNull(currentTable).getTableInfo();
            // check currentTable's id for the table path is same with table id of the tiering
            // split, if not, it means the tiering split is for a previous dropped table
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

        // Force finish all splits except planned rounds: a round's mask only holds at its end, so a
        // round can end early only without writing anything.
        Map<TableBucket, String> roundsToEnd = plannedRoundsToEnd();
        boolean plannedRoundsLeft = false;
        Iterator<Map.Entry<TableBucket, TieringSplit>> currentTieringSplitsIterator =
                currentTableSplitsByBucket.entrySet().iterator();
        while (currentTieringSplitsIterator.hasNext()) {
            Map.Entry<TableBucket, TieringSplit> entry = currentTieringSplitsIterator.next();
            TableBucket bucket = entry.getKey();
            TieringSplit split = entry.getValue();
            String why = roundsToEnd.get(bucket);
            if (why != null) {
                writeResults.put(
                        bucket,
                        endRoundWithoutWriting(
                                split.asTieringLogSplit(), "it is past the time limit and " + why));
                finishedSplitIds.put(bucket, split.splitId());
                currentTieringSplitsIterator.remove();
                continue;
            }
            if (isPlannedRound(split)) {
                plannedRoundsLeft = true;
                continue;
            }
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
                        completeLakeWriter(
                                bucket, split.getPartitionName(), logEndOffset, timestamp);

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
                // records polled for this bucket from now on, while planned rounds continue, belong
                // to no split
                currentTableStoppingOffsets.remove(bucket);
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
        if (plannedRoundsLeft) {
            nextOverdueRoundsCheckMs = clock.milliseconds() + OVERDUE_ROUNDS_CHECK_INTERVAL_MS;
        } else {
            reachTieringMaxDurationTables.remove(this.currentTableId);
        }
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    private static boolean isPlannedRound(@Nullable TieringSplit split) {
        return split != null
                && split.isTieringLogSplit()
                && split.asTieringLogSplit().isPlannedRound();
    }

    /**
     * Returns the planned rounds that should end without writing once past the time limit, with the
     * reason: their leader is unreachable or idle, or their partition was dropped. A partition
     * whose existence can't be checked is treated as existing.
     */
    private Map<TableBucket, String> plannedRoundsToEnd() {
        Map<TableBucket, String> roundsToEnd = new HashMap<>();
        long now = clock.milliseconds();
        for (Map.Entry<TableBucket, PlannedRound> entry : plannedRounds.entrySet()) {
            PlannedRound round = entry.getValue();
            if (round.waitsToFetch()) {
                // a round still waiting for memory for its answer is not stalled: it waits for
                // running rounds to end
                continue;
            }
            Throwable failure = round.failure();
            if (failure != null) {
                roundsToEnd.put(
                        entry.getKey(),
                        "its leader's deletion vectors could not be fetched: "
                                + failure.getMessage());
            } else if (now - round.lastProgressMs() >= STALLED_ROUND_TIMEOUT_MS) {
                roundsToEnd.put(
                        entry.getKey(),
                        String.format(
                                "it read nothing for %d ms; its bucket may have no leader",
                                now - round.lastProgressMs()));
            }
        }
        if (plannedRounds.isEmpty() || currentTablePath == null) {
            return roundsToEnd;
        }
        Set<Long> partitions = existingPartitions();
        if (partitions != null) {
            for (TableBucket bucket : plannedRounds.keySet()) {
                if (bucket.getPartitionId() != null
                        && !partitions.contains(bucket.getPartitionId())) {
                    roundsToEnd.put(bucket, "its partition was dropped");
                }
            }
        }
        return roundsToEnd;
    }

    /**
     * Returns the ids of the current table's partitions, or null if the table isn't partitioned or
     * they can't be listed now.
     */
    @Nullable
    private Set<Long> existingPartitions() {
        if (!checkNotNull(currentTable).getTableInfo().isPartitioned()) {
            return null;
        }
        try {
            Set<Long> partitions = new HashSet<>();
            for (PartitionInfo partition :
                    connection
                            .getAdmin()
                            .listPartitionInfos(currentTablePath, true)
                            .get(requestTimeoutMs(), TimeUnit.MILLISECONDS)) {
                partitions.add(partition.getPartitionId());
            }
            return partitions;
        } catch (Exception e) {
            LOG.info(
                    "Could not list the partitions of {} to check its planned rounds; checking"
                            + " again later.",
                    currentTablePath,
                    e);
            return null;
        }
    }

    /** Ends a planned round without writing: closing its writer drops its files. */
    private TableBucketWriteResult<WriteResult> endRoundWithoutWriting(
            TieringLogSplit split, String why) {
        TableBucket bucket = split.getTableBucket();
        PlannedRound round = plannedRounds.remove(bucket);
        if (round != null) {
            round.release();
        }
        IOUtils.closeQuietly(lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
        currentTableStoppingOffsets.remove(bucket);
        currentTableTieredOffsetAndTimestamp.remove(bucket);
        unsubscribe(bucket);
        LOG.warn(
                "The round of bucket {} of {} up to offset {} ends without writing, as {}; split {}"
                        + " tiers nothing.",
                bucket,
                split.getTablePath(),
                split.getStoppingOffset(),
                why,
                split.splitId());
        return toTableBucketWriteResult(
                split.getTablePath(),
                bucket,
                split.getPartitionName(),
                null,
                UNKNOWN_BUCKET_OFFSET,
                UNKNOWN_BUCKET_TIMESTAMP,
                split.getNumberOfSplits());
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
        boolean splitsEnded = false;

        // Iterate every polled bucket, including those that only advanced their offset.
        for (TableBucket bucket : buckets) {
            Long stoppingOffset = currentTableStoppingOffsets.get(bucket);
            if (stoppingOffset == null) {
                continue;
            }

            List<R> records = recordsExtractor.apply(bucket);

            // consumedUpToOffset is an exclusive upper bound: all offsets before it have been
            // consumed by the scanner in this poll round. It may advance even when records is
            // empty, e.g. when FIRST_ROW filters duplicate upserts into empty WAL batches.
            Long consumedUpToOffset = consumedUpToOffsetExtractor.apply(bucket);
            checkState(
                    consumedUpToOffset != null,
                    "Missing consumed-up-to offset for polled bucket %s.",
                    bucket);

            // Write records to the lake; returns the last written timestamp,
            // or UNKNOWN_BUCKET_TIMESTAMP if no records were actually written.
            long lastWrittenTimestamp;
            try {
                lastWrittenTimestamp =
                        handler.handleRecords(
                                bucket,
                                records,
                                () -> {
                                    TieringSplit split =
                                            checkNotNull(currentTableSplitsByBucket.get(bucket));
                                    return getOrCreateLakeWriter(
                                            bucket,
                                            split.getPartitionName(),
                                            split.getSplitIndex(),
                                            split.getTieringRoundTimestamp());
                                },
                                stoppingOffset);
            } catch (DeletionVectorsMismatchException e) {
                attemptAgain(bucket, e);
                continue;
            } catch (IOException | RuntimeException e) {
                PlannedRound round = plannedRounds.get(bucket);
                if (round == null || readerClosing(e)) {
                    throw e;
                }
                // e.g. a lake catalog error while creating the writer, or a full spill disk
                failRound(round, e);
                continue;
            }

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

            PlannedRound round = plannedRounds.get(bucket);
            if (round != null) {
                round.consumed(consumedUpToOffset, clock.milliseconds());
                // the writer may start loading what the deletes need while the round is read
                feedDeletes(bucket, round);
            }
            // The split owns offsets below stoppingOffset. If the scanner has not consumed up
            // to that exclusive bound yet, keep the split active.
            if (consumedUpToOffset < stoppingOffset) {
                continue;
            }

            TieringSplit currentTieringSplit = checkNotNull(currentTableSplitsByBucket.get(bucket));
            TableBucketWriteResult<WriteResult> writeResult;
            if (round != null) {
                // an attempt that read a record twice, or read through a mismatching mask, commits
                // nothing
                try {
                    if (!round.readInOrder()) {
                        throw new DeletionVectorsMismatchException(
                                String.format(
                                        "The round of bucket %s read a record twice or out of"
                                                + " order.",
                                        bucket));
                    }
                    checkNotNull(round.mask()).finish();
                    writeResult =
                            completeRound(
                                    round, currentTieringSplit, stoppingOffset, tieredTimestamp);
                } catch (DeletionVectorsMismatchException e) {
                    attemptAgain(bucket, e);
                    continue;
                }
            } else {
                writeResult =
                        completeLakeWriter(
                                bucket,
                                currentTieringSplit.getPartitionName(),
                                stoppingOffset,
                                tieredTimestamp);
            }

            // Split completion: unsubscribe, remove split, complete lake writer.
            currentTableStoppingOffsets.remove(bucket);
            if (bucket.getPartitionId() != null || round != null) {
                unsubscribe(bucket);
            } else {
                // a bucket of an unpartitioned table without planned rounds stays subscribed
                // until the table's scanner closes, as before deletion vectors
            }
            currentTableSplitsByBucket.remove(bucket);
            String currentSplitId = currentTieringSplit.splitId();
            splitsEnded = true;
            writeResults.put(bucket, writeResult);
            finishedSplitIds.put(bucket, currentSplitId);
            LOG.info(
                    "Finish tier bucket {} for table {}, split: {}.",
                    bucket,
                    currentTablePath,
                    currentSplitId);
        }

        if (splitsEnded) {
            mayFinishCurrentTable();
        }

        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * Handles row-based ScanRecord writing for the log path.
     *
     * @return the timestamp of the last written record, or -1 if no records were written
     */
    private long handleLogRecords(
            TableBucket bucket,
            List<ScanRecord> records,
            SupplierWithException<LakeWriter<?>, IOException> lakeWriterSupplier,
            long stoppingOffset)
            throws IOException {
        long lastWrittenTimestamp = UNKNOWN_BUCKET_TIMESTAMP;
        LakeWriter<?> lakeWriter = null;
        PlannedRound round = plannedRounds.get(bucket);
        RoundMask mask = round == null ? null : round.mask();
        long now = clock.milliseconds();
        for (ScanRecord record : records) {
            if (record.logOffset() < stoppingOffset) {
                if (round != null) {
                    round.read(record.logOffset(), now);
                }
                if (mask != null && !mask.pass(record.logOffset(), record.getChangeType())) {
                    // still counts as tiered: the round's end covers it
                    lastWrittenTimestamp = record.timestamp();
                    if (record.getSizeInBytes() > 0) {
                        tieringMetrics.recordBytesRead(record.getSizeInBytes());
                    }
                    continue;
                }
                if (lakeWriter == null) {
                    lakeWriter = lakeWriterSupplier.get();
                }
                lakeWriter.write(record);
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
            TableBucket bucket,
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

    private LakeWriter<WriteResult> getOrCreateLakeWriter(
            TableBucket bucket,
            @Nullable String partitionName,
            int splitIndex,
            long tieringRoundTimestamp)
            throws IOException {
        LakeWriter<WriteResult> lakeWriter = lakeWriters.get(bucket);
        if (lakeWriter == null) {
            Integer partitionBucketCount =
                    bucket.getPartitionId() != null
                            ? currentTablePartitionBucketCounts.get(bucket.getPartitionId())
                            : null;
            TableInfo tableInfo = checkNotNull(currentTable).getTableInfo();
            boolean deletionVectors = tableInfo.getTableConfig().isDeletionVectorsEnabled();
            TieringWriterInitContext context =
                    new TieringWriterInitContext(
                            currentTablePath,
                            bucket,
                            partitionName,
                            tableInfo,
                            splitIndex,
                            tieringRoundTimestamp,
                            partitionBucketCount,
                            ioTmpDirs,
                            deletionVectors ? baseSnapshotId(bucket) : -1L,
                            deletionVectors ? positionIndexDir(tableInfo) : null,
                            deletionVectors ? writerMemoryPool : null);
            lakeWriter = lakeTieringFactory.createLakeWriter(context);
            lakeWriters.put(bucket, lakeWriter);
        }
        return lakeWriter;
    }

    /** Returns the position index directory, resolved the same way as the tablet servers do. */
    private FsPath positionIndexDir(TableInfo tableInfo) throws IOException {
        try {
            return PositionIndexStore.lakeTableDirOf(
                    tableInfo,
                    () -> FlussConfigUtils.getDefaultRemoteDataDir(connection.getConfiguration()));
        } catch (RuntimeException e) {
            throw new IOException(
                    String.format(
                            "Cannot resolve the position index directory of %s, so its lake"
                                    + " writers cannot be created.",
                            tableInfo.getTablePath()),
                    e);
        }
    }

    /**
     * Returns the lake snapshot the bucket's planned round is based on, or -1. It is also -1 for a
     * round from offset 0, because files under its partition name in that snapshot belong to an
     * earlier partition with the same name.
     */
    private long baseSnapshotId(TableBucket bucket) {
        PlannedRound round = plannedRounds.get(bucket);
        return round == null || round.split().getStartingOffset() == 0
                ? -1L
                : round.split().getRoundSnapshotId();
    }

    private TableBucketWriteResult<WriteResult> completeLakeWriter(
            TableBucket bucket,
            @Nullable String partitionName,
            long logEndOffset,
            long maxTimestamp)
            throws IOException {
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
        return toTableBucketWriteResult(
                currentTablePath,
                bucket,
                partitionName,
                writeResult,
                logEndOffset,
                maxTimestamp,
                checkNotNull(currentTableNumberOfSplits));
    }

    private TableBucketWriteResultWithSplitIds forEmptySplits(Set<TieringSplit> emptySplits) {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults = new HashMap<>();
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        for (TieringSplit tieringSplit : emptySplits) {
            TableBucket tableBucket = tieringSplit.getTableBucket();
            finishedSplitIds.put(tableBucket, tieringSplit.splitId());
            writeResults.put(
                    tableBucket,
                    toTableBucketWriteResult(
                            tieringSplit.getTablePath(),
                            tableBucket,
                            tieringSplit.getPartitionName(),
                            null,
                            UNKNOWN_BUCKET_OFFSET,
                            UNKNOWN_BUCKET_TIMESTAMP,
                            tieringSplit.getNumberOfSplits()));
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
        TableBucket tableBucket = currentSnapshotSplit.getTableBucket();
        long logEndOffset = currentSnapshotSplit.getLogOffsetOfSnapshot();
        String splitId = currentTableSplitsByBucket.remove(tableBucket).splitId();
        TableBucketWriteResult<WriteResult> writeResult =
                completeLakeWriter(
                        tableBucket,
                        currentSnapshotSplit.getPartitionName(),
                        logEndOffset,
                        UNKNOWN_BUCKET_TIMESTAMP);
        LOG.info(
                "Finish tier bucket {} for table {}, split: {}.",
                tableBucket,
                currentTablePath,
                splitId);
        closeCurrentSnapshotSplit();
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(
                Collections.singletonMap(tableBucket, writeResult),
                Collections.singletonMap(tableBucket, splitId));
    }

    private TableBucketWriteResultWithSplitIds forSnapshotSplitRecords(
            TableBucket bucket, CloseableIterator<RecordAndPos> recordIterator) throws IOException {
        LakeWriter<WriteResult> lakeWriter = null;
        while (recordIterator.hasNext()) {
            ScanRecord scanRecord = recordIterator.next().record();
            if (lakeWriter == null) {
                lakeWriter =
                        getOrCreateLakeWriter(
                                bucket,
                                checkNotNull(currentSnapshotSplit).getPartitionName(),
                                currentSnapshotSplit.getSplitIndex(),
                                currentSnapshotSplit.getTieringRoundTimestamp());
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
        nextOverdueRoundsCheckMs = 0;
        subscribedBuckets.clear();
        // before switch to a new table, mark all as empty or null
        currentTableId = null;
        currentTablePath = null;
        currentTableNumberOfSplits = null;
        currentTableUseRecordBatchPath = null;
        currentPendingSnapshotSplits.clear();
        currentTableStoppingOffsets.clear();
        currentTableTieredOffsetAndTimestamp.clear();
        currentTableSplitsByBucket.clear();
        currentTablePartitionBucketCounts.clear();
        releasePlannedRounds();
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
        wokenUp.complete(null);
        // also called when a leader's answer arrives, possibly while the reader closes the scanner
        LogScanner scanner = currentLogScanner;
        if (scanner != null) {
            scanner.wakeup();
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
        releasePlannedRounds();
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

    private void subscribeLog(TieringLogSplit logSplit) {
        // assign bucket offset dynamically
        TableBucket tableBucket = logSplit.getTableBucket();
        long stoppingOffset = logSplit.getStoppingOffset();
        long startingOffset = logSplit.getStartingOffset();
        if (startingOffset >= stoppingOffset || stoppingOffset <= 0) {
            currentEmptySplits.add(logSplit);
            return;
        }
        mayCreateLogScanner();
        if (logSplit.isPlannedRound()) {
            // the bucket is subscribed once its leader's answer arrives, which sets the round's end
            plannedRounds.put(tableBucket, new PlannedRound(logSplit, clock.milliseconds()));
            return;
        }
        currentTableStoppingOffsets.put(tableBucket, stoppingOffset);
        subscribe(tableBucket, startingOffset);
        LOG.info(
                "Subscribe to read log for split {} from starting offset {} to end offset {}.",
                logSplit.splitId(),
                startingOffset,
                stoppingOffset);
    }

    /**
     * Starts fetching the answers of the rounds that fit in memory, and subscribes the rounds whose
     * answers have arrived. A fetch that failed for now is retried after a backoff, unless past the
     * time limit. Once the backoff is over, a round whose partition was dropped ends without
     * writing. Any other failure, such as a leader already past the round's snapshot, fails the
     * round ({@link #failRound}).
     */
    private void subscribeRoundsWithAnswers() throws IOException {
        long maskBytes = 0;
        for (PlannedRound round : plannedRounds.values()) {
            maskBytes += round.maskBytes();
        }
        long now = clock.milliseconds();
        for (PlannedRound round : new ArrayList<>(plannedRounds.values())) {
            if (round.subscribed()) {
                continue;
            }
            if (round.waitsToFetch()) {
                // an answer that might not fit waits for the rounds before it to end; the first
                // always fits
                long maxBytes = PlannedRound.maxMaskBytes(round.split());
                if (maskBytes > 0 && maskBytes + maxBytes > DELETION_VECTORS_MEMORY_BYTES) {
                    continue;
                }
                maskBytes += maxBytes;
                round.startFetch(fetchAnswer(round.split()), now);
            }
            Throwable failure = round.failure();
            if (failure == null) {
                subscribeRoundWithAnswer(round);
                continue;
            }
            TieringLogSplit split = round.split();
            boolean partitionGone = partitionGone(failure);
            if (!partitionGone && !transientFailure(failure)) {
                failRound(
                        round,
                        new IOException(
                                String.format(
                                        "Failed to get the deletion vectors of the round of bucket"
                                                + " %s of %s from offset %d on lake snapshot %d.",
                                        split.getTableBucket(),
                                        split.getTablePath(),
                                        split.getStartingOffset(),
                                        split.getRoundSnapshotId()),
                                failure));
            } else if (!reachTieringMaxDurationTables.contains(currentTableId)
                    && round.mayFetchAgain(now)) {
                // the partition is checked only once the backoff is over, so a round waiting to
                // fetch again doesn't ask the coordinator on every poll
                if (partitionGone && partitionDropped(split)) {
                    endedRounds.put(
                            split.getTableBucket(),
                            endRoundWithoutWriting(
                                    split, "its partition was dropped: " + failure.getMessage()));
                } else {
                    LOG.info(
                            "The deletion vectors of the round of bucket {} from offset {} are"
                                    + " fetched again: {}",
                            split.getTableBucket(),
                            split.getStartingOffset(),
                            failure.getMessage());
                    round.fetchAgain(fetchAnswer(split));
                }
            }
        }
    }

    /**
     * Subscribes a round whose leader's answer has arrived, up to the answer's end. A round whose
     * answer ends at its start tiers nothing.
     */
    private void subscribeRoundWithAnswer(PlannedRound round) {
        TableBucket bucket = round.split().getTableBucket();
        try {
            if (!round.tryTakeMask(clock.milliseconds())) {
                return;
            }
        } catch (DeletionVectorsMismatchException e) {
            attemptAgain(bucket, e);
            return;
        }
        TieringLogSplit split = round.split();
        // the split ends at the round's end from now on
        currentTableSplitsByBucket.put(bucket, split);
        if (round.hasDeletesToFeed() && baseSnapshotId(bucket) < 0) {
            // neither the empty lake nor a bucket before its first round has rows to delete
            failRound(
                    round,
                    new IllegalStateException(
                            String.format(
                                    "The leader of bucket %s of %s serves deletes of lake files"
                                            + " for the round from offset %d on lake snapshot %d,"
                                            + " which has no rows of the bucket to delete.",
                                    bucket,
                                    split.getTablePath(),
                                    split.getStartingOffset(),
                                    split.getRoundSnapshotId())));
            return;
        }
        if (split.getStoppingOffset() == split.getStartingOffset()) {
            plannedRounds.remove(bucket);
            round.release();
            currentEmptySplits.add(split);
            LOG.info(
                    "The leader of bucket {} answered the round on snapshot {} with nothing past"
                            + " offset {}; split {} tiers nothing.",
                    bucket,
                    split.getRoundSnapshotId(),
                    split.getStartingOffset(),
                    split.splitId());
            return;
        }
        round.subscribed(true);
        currentTableStoppingOffsets.put(bucket, split.getStoppingOffset());
        subscribe(bucket, split.getStartingOffset());
        RoundMask mask = checkNotNull(round.mask());
        LOG.info(
                "Subscribe to read log for split {} from starting offset {} to end offset {},"
                        + " through its leader's log mask of {} offsets in {} bytes, on lake"
                        + " snapshot {}.",
                split.splitId(),
                split.getStartingOffset(),
                split.getStoppingOffset(),
                mask.maskedOffsets(),
                mask.bytes(),
                split.getRoundSnapshotId());
    }

    /** Emits the results of the planned rounds that ended early. */
    private RecordsWithSplitIds<TableBucketWriteResult<WriteResult>> emitEndedRounds()
            throws IOException {
        Map<TableBucket, TableBucketWriteResult<WriteResult>> writeResults =
                new HashMap<>(endedRounds);
        Map<TableBucket, String> finishedSplitIds = new HashMap<>();
        for (TableBucket bucket : endedRounds.keySet()) {
            finishedSplitIds.put(
                    bucket, checkNotNull(currentTableSplitsByBucket.remove(bucket)).splitId());
        }
        endedRounds.clear();
        mayFinishCurrentTable();
        return new TableBucketWriteResultWithSplitIds(writeResults, finishedSplitIds);
    }

    /**
     * Fails the current table's planned rounds when its log could not be read, for example because
     * it expired before it was tiered. The error doesn't name the bucket, and one failed bucket
     * round fails the table's round anyway.
     */
    private void failPlannedRounds(FetchException failure) {
        IOException readFailed =
                new IOException(
                        String.format(
                                "Failed to read the log of %s for its rounds, as when the log"
                                        + " expired before it was tiered.",
                                currentTablePath),
                        failure);
        for (PlannedRound round : new ArrayList<>(plannedRounds.values())) {
            failRound(round, readFailed);
        }
    }

    /**
     * Ends a planned round with its failure, which fails only its table's round. Failing the reader
     * would fail every table's round, and again on every retry.
     */
    private void failRound(PlannedRound round, Throwable failure) {
        TieringLogSplit split = round.split();
        TableBucket bucket = split.getTableBucket();
        plannedRounds.remove(bucket);
        round.release();
        IOUtils.closeQuietly(lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
        currentTableStoppingOffsets.remove(bucket);
        currentTableTieredOffsetAndTimestamp.remove(bucket);
        unsubscribe(bucket);
        endedRounds.put(bucket, roundFailed(split, failure));
    }

    /**
     * Drops a mismatched attempt of a planned round, with its files, and reads the round again from
     * its start with a new answer from its leader. Fails the round after {@link
     * #MAX_ROUND_ATTEMPTS} attempts.
     */
    private void attemptAgain(TableBucket bucket, DeletionVectorsMismatchException mismatch) {
        PlannedRound round = checkNotNull(plannedRounds.get(bucket));
        TieringLogSplit split = round.split();
        IOUtils.closeQuietly(lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
        currentTableTieredOffsetAndTimestamp.remove(bucket);
        unsubscribe(bucket);
        // the next answer sets the round's end
        currentTableStoppingOffsets.remove(bucket);
        if (round.attempt() >= MAX_ROUND_ATTEMPTS) {
            failRound(
                    round,
                    new IOException(
                            String.format(
                                    "The round of bucket %s of %s from offset %d on lake snapshot"
                                            + " %d did not match its leader's deletion vectors in"
                                            + " %d attempts.",
                                    bucket,
                                    split.getTablePath(),
                                    split.getStartingOffset(),
                                    split.getRoundSnapshotId(),
                                    round.attempt()),
                            mismatch));
            return;
        }
        int attempt = round.attemptAgain(clock.milliseconds());
        LOG.warn(
                "{} The round of bucket {} of {} is read again from offset {} with its leader's"
                        + " answer fetched again, attempt {} of {}; nothing of the attempt before"
                        + " is committed.",
                mismatch.getMessage(),
                bucket,
                split.getTablePath(),
                split.getStartingOffset(),
                attempt,
                MAX_ROUND_ATTEMPTS);
    }

    /**
     * Completes a planned round that was read in full: feeds the round's deletes to its lake writer
     * if not done yet, and completes the writer. Returns the round's write result, which is failed
     * if the delete files could not be written.
     *
     * @throws DeletionVectorsMismatchException if the writer got two live rows for one key, which
     *     happens when the mask missed a version
     */
    private TableBucketWriteResult<WriteResult> completeRound(
            PlannedRound round, TieringSplit split, long logEndOffset, long maxTimestamp)
            throws IOException {
        TableBucket bucket = split.getTableBucket();
        TableBucketWriteResult<WriteResult> result;
        try {
            if (round.hasDeletesToFeed()) {
                // no record of the round reached a writer, which then writes only the deletes
                feedDeletes(
                        bucket,
                        round,
                        getOrCreateLakeWriter(
                                bucket,
                                split.getPartitionName(),
                                split.getSplitIndex(),
                                split.getTieringRoundTimestamp()));
            }
            Exception failure = round.feedFailure();
            if (failure != null) {
                IOUtils.closeQuietly(
                        lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
                result = roundFailed(round.split(), failure);
            } else {
                // the writer completes with the round's delete files
                result =
                        completeLakeWriter(
                                bucket, split.getPartitionName(), logEndOffset, maxTimestamp);
            }
        } catch (DuplicatePrimaryKeyException e) {
            throw new DeletionVectorsMismatchException(
                    String.format(
                            "The lake writer of the round of bucket %s got two live rows of one"
                                    + " key: %s",
                            bucket, e.getMessage()),
                    e);
        } catch (IOException | RuntimeException e) {
            if (readerClosing(e)) {
                throw e;
            }
            IOUtils.closeQuietly(lakeWriters.remove(bucket), "lake writer for bucket " + bucket);
            result = roundFailed(round.split(), e);
        }
        plannedRounds.remove(bucket);
        round.release();
        return result;
    }

    /**
     * Feeds the round's deletes to the bucket's lake writer once the writer exists, once per
     * attempt. The writer is created on the round's first record that passes the mask. A failure
     * fails the round when it completes.
     */
    private void feedDeletes(TableBucket bucket, PlannedRound round) {
        LakeWriter<WriteResult> lakeWriter = lakeWriters.get(bucket);
        if (lakeWriter != null && !round.deletesFed()) {
            feedDeletes(bucket, round, lakeWriter);
        }
    }

    private void feedDeletes(
            TableBucket bucket, PlannedRound round, LakeWriter<WriteResult> lakeWriter) {
        // a round without a base has no deletes; subscribing it checked that
        Map<String, byte[]> deletes = round.takeDeletes();
        try {
            for (Map.Entry<String, byte[]> entry : deletes.entrySet()) {
                Roaring64Bitmap positions =
                        RoundView.deserialize(
                                bucket, "deletes of " + entry.getKey(), entry.getValue());
                lakeWriter.writePositionDeletes(entry.getKey(), iterator(positions));
            }
        } catch (Exception e) {
            round.feedFailed(e);
        }
    }

    private static PrimitiveIterator.OfLong iterator(Roaring64Bitmap bitmap) {
        LongIterator it = bitmap.getLongIterator();
        return new PrimitiveIterator.OfLong() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public long nextLong() {
                return it.next();
            }
        };
    }

    /**
     * Returns a failed write result for a round. The committer then fails the table's round, which
     * is tiered again.
     */
    private TableBucketWriteResult<WriteResult> roundFailed(
            TieringLogSplit split, Throwable failure) {
        String reason = describe(failure);
        LOG.warn(
                "The round of bucket {} of {} failed: {} The table's round fails and is tiered"
                        + " again.",
                split.getTableBucket(),
                split.getTablePath(),
                reason);
        return new TableBucketWriteResult<>(
                split.getTablePath(),
                split.getTableBucket(),
                split.getPartitionName(),
                null,
                UNKNOWN_BUCKET_OFFSET,
                UNKNOWN_BUCKET_TIMESTAMP,
                checkNotNull(currentTableNumberOfSplits),
                reason);
    }

    /** Returns the failure with its causes, since a lake writer wraps the original failure. */
    private static String describe(Throwable failure) {
        StringBuilder description = new StringBuilder(failure.toString());
        Throwable cause = failure.getCause();
        for (int depth = 0; cause != null && depth < 8; depth++, cause = cause.getCause()) {
            description.append("; caused by ").append(cause);
        }
        // the write result carries it as a string of at most 64 KB
        return description.length() > MAX_FAILURE_REASON_LENGTH
                ? description.substring(0, MAX_FAILURE_REASON_LENGTH)
                : description.toString();
    }

    /**
     * Returns whether a failure comes from the reader being closed, which fails or cancels the task
     * anyway, rather than from a planned round, which fails only its table's round.
     */
    private static boolean readerClosing(Exception e) {
        return e instanceof InterruptedIOException
                || ExceptionUtils.findThrowable(e, InterruptedException.class).isPresent()
                || Thread.currentThread().isInterrupted();
    }

    /** Returns whether the admin confirms that the split's partition was dropped. */
    private boolean partitionDropped(TieringLogSplit split) {
        Long partitionId = split.getTableBucket().getPartitionId();
        if (partitionId == null) {
            return false;
        }
        Set<Long> partitions = existingPartitions();
        return partitions != null && !partitions.contains(partitionId);
    }

    /** Returns whether a fetch failed because the bucket's partition is gone, or seemed to be. */
    private static boolean partitionGone(Throwable failure) {
        return ExceptionUtils.findThrowable(failure, PartitionNotExistException.class).isPresent()
                || ExceptionUtils.findThrowable(failure, UnknownTableOrBucketException.class)
                        .isPresent();
    }

    /**
     * Returns whether a fetch failed only temporarily: its leader moved, was not ready, or did not
     * answer in time.
     */
    private static boolean transientFailure(Throwable failure) {
        return ExceptionUtils.findThrowable(failure, RetriableException.class).isPresent()
                || ExceptionUtils.findThrowable(failure, TimeoutException.class).isPresent();
    }

    /** Stops reading the bucket, if the log scanner reads it. */
    private void unsubscribe(TableBucket tableBucket) {
        if (!subscribedBuckets.remove(tableBucket)) {
            return;
        }
        Long partitionId = tableBucket.getPartitionId();
        if (partitionId != null) {
            checkNotNull(currentLogScanner).unsubscribe(partitionId, tableBucket.getBucket());
        } else {
            checkNotNull(currentLogScanner).unsubscribe(tableBucket.getBucket());
        }
    }

    private void subscribe(TableBucket tableBucket, long startingOffset) {
        Long partitionId = tableBucket.getPartitionId();
        int bucket = tableBucket.getBucket();
        checkNotNull(currentLogScanner, "current log scanner shouldn't be null.");
        subscribedBuckets.add(tableBucket);
        if (partitionId != null) {
            currentLogScanner.subscribe(partitionId, bucket, startingOffset);
        } else {
            // If no partition id, subscribe by bucket only.
            currentLogScanner.subscribe(bucket, startingOffset);
        }
    }

    /**
     * Fetches the leader's answer for a planned round's snapshot, and wakes the reader when it
     * arrives. The RPC layer doesn't time out requests, so an answer that doesn't arrive within the
     * request timeout fails the fetch for now.
     */
    private CompletableFuture<GetDeletionVectorsResponse> fetchAnswer(TieringLogSplit split) {
        CompletableFuture<GetDeletionVectorsResponse> answer;
        try {
            answer = deletionVectorsFetcher.apply(split.getTablePath(), RoundView.request(split));
        } catch (RuntimeException e) {
            answer = FutureUtils.completedExceptionally(e);
        }
        // a separate future, so the timeout and the round's end don't cancel the request itself
        CompletableFuture<GetDeletionVectorsResponse> fetched =
                answer.thenApply(Function.identity());
        FutureUtils.orTimeout(
                fetched,
                requestTimeoutMs(),
                TimeUnit.MILLISECONDS,
                String.format(
                        "The leader of bucket %s did not answer the request for its deletion"
                                + " vectors in time.",
                        split.getTableBucket()));
        fetched.whenComplete((response, failure) -> wakeUp());
        return fetched;
    }

    private long requestTimeoutMs() {
        return connection.getConfiguration().get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis();
    }

    /**
     * Waits up to one poll timeout for an answer, or until a failed fetch may start again. Past the
     * time limit, or with no fetch running, waits until the next check of the overdue rounds.
     */
    private void waitForAnswers() throws IOException {
        List<CompletableFuture<?>> fetches = new ArrayList<>();
        for (PlannedRound round : plannedRounds.values()) {
            CompletableFuture<?> fetch = round.fetch();
            if (!round.subscribed() && fetch != null && !fetch.isDone()) {
                fetches.add(fetch);
            }
        }
        long maxWaitMs =
                fetches.isEmpty() || reachTieringMaxDurationTables.contains(currentTableId)
                        ? Math.min(pollTimeout.toMillis(), OVERDUE_ROUNDS_CHECK_INTERVAL_MS)
                        : pollTimeout.toMillis();
        maxWaitMs = Math.min(maxWaitMs, untilNextFetchAgainMs());
        CompletableFuture<Void> woken = wokenUp;
        fetches.add(woken);
        try {
            CompletableFuture.anyOf(fetches.toArray(new CompletableFuture<?>[0]))
                    .get(maxWaitMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting for a round's leader.");
        } catch (ExecutionException | CancellationException | TimeoutException e) {
            // the next fetch looks at the answers again
        }
        if (woken.isDone()) {
            wokenUp = new CompletableFuture<>();
        }
    }

    /** Returns the poll timeout, shortened to start a failed fetch again in time. */
    private Duration roundsPollTimeout() {
        long untilFetchAgainMs = untilNextFetchAgainMs();
        return untilFetchAgainMs < pollTimeout.toMillis()
                ? Duration.ofMillis(untilFetchAgainMs)
                : pollTimeout;
    }

    /** Returns the time until a failed fetch may start again, at least 1 ms. */
    private long untilNextFetchAgainMs() {
        if (reachTieringMaxDurationTables.contains(currentTableId)) {
            // past the time limit, no failed fetch is retried
            return Long.MAX_VALUE;
        }
        long next = Long.MAX_VALUE;
        for (PlannedRound round : plannedRounds.values()) {
            next = Math.min(next, round.fetchAgainAtMs());
        }
        return next == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(1, next - clock.milliseconds());
    }

    /** Ends the current table's planned rounds and frees the memory of their answers. */
    private void releasePlannedRounds() {
        for (PlannedRound round : plannedRounds.values()) {
            round.release();
        }
        plannedRounds.clear();
        endedRounds.clear();
    }

    private TableBucketWriteResult<WriteResult> toTableBucketWriteResult(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable WriteResult writeResult,
            long endLogOffset,
            long maxTimestamp,
            int numberOfSplits) {
        return new TableBucketWriteResult<>(
                tablePath,
                tableBucket,
                partitionName,
                writeResult,
                endLogOffset,
                maxTimestamp,
                numberOfSplits,
                null);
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
         * @param bucket the bucket
         * @param records the records for this bucket
         * @param lakeWriterSupplier supplier for lazily creating the lake writer
         * @param stoppingOffset the stopping offset for this bucket
         * @return the timestamp of the last written record, or -1 if no records were written
         * @throws IOException if an I/O error occurs during writing
         */
        long handleRecords(
                TableBucket bucket,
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
