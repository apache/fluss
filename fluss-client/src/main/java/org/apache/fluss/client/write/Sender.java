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

package org.apache.fluss.client.write;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.WriterMetricGroup;
import org.apache.fluss.client.write.RecordAccumulator.ReadyCheckResult;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.HistoricalPartitionThrottledException;
import org.apache.fluss.exception.InvalidMetadataException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.exception.WriteResultUnavailableException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.PbPutKvRespForBucket;
import org.apache.fluss.rpc.messages.PbValue;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.ReturnMode;
import org.apache.fluss.rpc.protocol.WriteStatus;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeProduceLogRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makePutKvRequest;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * This background thread handles the sending of produce requests to the tablet server. This thread
 * makes metadata requests to renew its view of the cluster and then sends produce requests to the
 * appropriate nodes.
 */
public class Sender implements Runnable {
    private static final Logger LOG = LoggerFactory.getLogger(Sender.class);

    /** Minimum time between two coordinator checks of the bucket layout of one table. */
    private static final long BUCKET_LAYOUT_CHECK_INTERVAL_MS = 1000L;

    /** Time after which an unanswered bucket layout check is replaced, as RPCs have no timeout. */
    private static final long BUCKET_LAYOUT_CHECK_TIMEOUT_MS = 30_000L;

    private static final long NO_RECOVERY_DEADLINE = -1L;

    /** the record accumulator that batches records. */
    private final RecordAccumulator accumulator;

    /** the maximum request timeout to attempt to send to the server. */
    private final int maxRequestTimeoutMs;

    /** the maximum request size to attempt to send to the server. */
    private final int maxRequestSize;

    /** the number of acknowledgements to request from the server. */
    private final short acks;

    /** the number of times to retry a failed write batch before giving up. */
    private final int retries;

    /** true while the sender thread is still running. */
    private volatile boolean running;

    /** true when the caller wants to ignore all unsent/inflight messages and force close. */
    private volatile boolean forceClose;

    /** The first fatal error that requires the sender thread to abort all incomplete batches. */
    private final AtomicReference<Throwable> fatalError = new AtomicReference<>();

    private final Object wakeupLock = new Object();
    private boolean wakeup;

    /**
     * A per-bucket queue of batches ordered by creation time for tracking the in-flight batches.
     */
    @GuardedBy("inFlightBatchesLock")
    private final Map<TableBucket, List<ReadyWriteBatch>> inFlightBatches;

    private final Object inFlightBatchesLock = new Object();

    // TODO if we introduce client metadata cache, these parameters need to remove.
    private final MetadataUpdater metadataUpdater;

    /** Table or partition -> its last bucket layout check. Sender thread only. */
    private final Map<PhysicalTablePath, BucketLayoutCheck> bucketLayoutChecks = new HashMap<>();

    /** all the state related to writer, in particular the writer id and batch sequence numbers. */
    private final IdempotenceManager idempotenceManager;

    private final WriterMetricGroup writerMetricGroup;

    private final Clock clock;

    /**
     * The time by which in-flight writes must complete before the writer ID can be recovered, or
     * {@link #NO_RECOVERY_DEADLINE} if no recovery is waiting. Only accessed by the sender thread.
     */
    private long recoveryDeadlineMs = NO_RECOVERY_DEADLINE;

    public Sender(
            RecordAccumulator accumulator,
            int maxRequestTimeoutMs,
            int maxRequestSize,
            short acks,
            int retries,
            MetadataUpdater metadataUpdater,
            IdempotenceManager idempotenceManager,
            WriterMetricGroup writerMetricGroup,
            Clock clock) {
        this.accumulator = accumulator;
        this.maxRequestSize = maxRequestSize;
        this.maxRequestTimeoutMs = maxRequestTimeoutMs;
        this.running = true;
        this.acks = acks;
        this.retries = retries;
        this.inFlightBatches = new HashMap<>();

        this.metadataUpdater = metadataUpdater;
        checkNotNull(metadataUpdater.getCoordinatorServer());

        this.idempotenceManager = idempotenceManager;
        this.writerMetricGroup = writerMetricGroup;
        this.clock = clock;

        // TODO add retry logic while send failed. See FLUSS-56364375
    }

    @VisibleForTesting
    int numOfInFlightBatches(TableBucket tb) {
        synchronized (inFlightBatchesLock) {
            return inFlightBatches.containsKey(tb) ? inFlightBatches.get(tb).size() : 0;
        }
    }

    @Override
    public void run() {
        LOG.debug("Starting Fluss write sender thread.");

        try {
            // main loop, runs until close is called.
            while (running) {
                try {
                    runOnce();
                } catch (Exception e) {
                    LOG.error("Uncaught error in Fluss write sender thread: ", e);
                }
            }

            LOG.debug(
                    "Beginning shutdown of Fluss log record write I/O thread, sending remaining records.");

            // okay we stopped accepting requests but there may still be requests in the accumulator
            // or waiting for acknowledgment, wait until these are completed. Checking incomplete
            // rather than undrained batches keeps sending retries of in-flight batches.
            while (!forceClose && accumulator.hasIncomplete()) {
                try {
                    runOnce();
                } catch (Exception e) {
                    LOG.error("Uncaught error in Fluss write sender I/O thread: ", e);
                }
            }
        } catch (Throwable t) {
            recordFatalError(t);
            ExceptionUtils.rethrow(t);
        } finally {
            try {
                Throwable t = fatalError.get();
                if (t != null) {
                    maybeAbortBatches(t);
                } else if (forceClose) {
                    // Nothing sends or retries after force close, so fail the remaining writes.
                    if (accumulator.hasIncomplete()) {
                        LOG.warn(
                                "Failing incomplete write batches since the writer was force closed.");
                    }
                    abortAllBatches(
                            new FlussRuntimeException(
                                    "Writer was force closed before the write completed."));
                }
            } finally {
                destroyResources();
            }
        }

        LOG.debug("Shutdown of Fluss write sender I/O thread has completed.");
    }

    /** Run a single iteration of sending. */
    public void runOnce() throws Exception {
        if (fatalError.get() != null) {
            maybeAbortBatches(fatalError.get());
            return;
        }
        if (idempotenceManager.idempotenceEnabled()) {
            // may be wait for writer id.
            Set<PhysicalTablePath> targetTables = accumulator.getPhysicalTablePathsInBatches();
            // TODO: only request to init writer_id when we have valid target tables
            try {
                if (idempotenceManager.isRecoveringWriterId()) {
                    if (hasOutstandingWriteAttempts()) {
                        awaitInFlightWritesBeforeRecovery();
                        return;
                    }
                    idempotenceManager.recoverWriterId(targetTables);
                    recoveryDeadlineMs = NO_RECOVERY_DEADLINE;
                } else {
                    idempotenceManager.maybeWaitForWriterId(targetTables);
                }
            } catch (Throwable t) {
                if (t instanceof Error) {
                    throw (Error) t;
                }
                // TODO: If 'only request to init writer_id when we have valid target tables' have
                // been down, this if check can be removed.
                if (idempotenceManager.isRecoveringWriterId()) {
                    recordFatalError(t);
                    maybeAbortBatches(t);
                    return;
                }
                if (!targetTables.isEmpty()) {
                    maybeAbortBatches(t);
                } else {
                    LOG.trace("No target tables, ignore init writer id error", t);
                }
            }
        }

        if (!forceClose) {
            sendWriteData();
        }
    }

    public boolean isRunning() {
        return running;
    }

    @Nullable
    Throwable getFatalError() {
        return fatalError.get();
    }

    private boolean hasOutstandingWriteAttempts() {
        synchronized (inFlightBatchesLock) {
            return !inFlightBatches.isEmpty();
        }
    }

    /**
     * Waits for in-flight writes before switching writer IDs, bounded by a single deadline for the
     * whole recovery attempt rather than a fresh timeout per sender iteration.
     *
     * <p>Recovery stops draining, so the outstanding RPCs were all sent around the time recovery
     * started and should complete within the request timeout. A response that cannot be matched to
     * its batch would otherwise keep that batch in flight forever and stall every bucket. When the
     * deadline expires, the writer and all pending writes fail without switching writer IDs: an
     * unresolved request could still be applied after writes sent under a new writer ID.
     */
    private void awaitInFlightWritesBeforeRecovery() throws InterruptedException {
        long nowMs = clock.milliseconds();
        if (recoveryDeadlineMs == NO_RECOVERY_DEADLINE) {
            recoveryDeadlineMs = nowMs + maxRequestTimeoutMs;
        }
        long remainingMs = recoveryDeadlineMs - nowMs;
        if (remainingMs > 0) {
            awaitNextReadyCheck(remainingMs);
            return;
        }
        TimeoutException timeout =
                new TimeoutException(
                        String.format(
                                "Timed out after %d ms waiting for in-flight writes to complete "
                                        + "before recovering the writer ID.",
                                maxRequestTimeoutMs),
                        idempotenceManager.recoveryCause());
        recordFatalError(timeout);
        maybeAbortBatches(timeout);
    }

    private void addToInflightBatches(Map<Integer, List<ReadyWriteBatch>> batches) {
        synchronized (inFlightBatchesLock) {
            batches.values().forEach(this::addToInflightBatches);
        }
    }

    private void sendWriteData() throws Exception {
        Cluster clusterSnapshot = metadataUpdater.getCluster();

        // Reclaim stale per-bucket throttle state before checking send readiness.
        accumulator.maybeEvictStaleThrottleState(clusterSnapshot);

        // get the list of buckets with data ready to send.
        ReadyCheckResult readyCheckResult = accumulator.ready(clusterSnapshot);

        // if there are any buckets whose leaders are not known yet, force metadata update
        if (!readyCheckResult.unknownLeaderTables.isEmpty()) {
            try {
                metadataUpdater.updatePhysicalTableMetadata(readyCheckResult.unknownLeaderTables);
            } catch (Exception e) {
                // TODO: this try-catch is not needed when we don't update metadata for
                //  unready partitions
                Throwable t = ExceptionUtils.stripExecutionException(e);
                if (t instanceof PartitionNotExistException) {
                    handlePartitionNotExistException(readyCheckResult.unknownLeaderTables);
                } else {
                    throw e;
                }
            }
            LOG.debug(
                    "Client update metadata due to unknown leader tables from the batched records: {}",
                    readyCheckResult.unknownLeaderTables);
        }
        checkBucketLayouts(clusterSnapshot, readyCheckResult.bucketLayoutCheckTables);

        Set<Integer> readyNodes = readyCheckResult.readyNodes;
        if (readyNodes.isEmpty()) {
            // TODO The method sendWriteData is in a busy loop. If there is no data continuously, it
            // will cause the CPU to be occupied.
            // In the future, we need to introduce delay logic to deal with it.
            awaitNextReadyCheck(readyCheckResult.nextReadyCheckDelayMs);
        }

        // get the list of batches prepare to send.
        Map<Integer, List<ReadyWriteBatch>> batches =
                accumulator.drain(clusterSnapshot, readyNodes, maxRequestSize);
        if (!batches.isEmpty()) {
            addToInflightBatches(batches);
            // TODO add logic for batch expire.

            if (fatalError.get() != null) {
                maybeAbortBatches(fatalError.get());
                return;
            }
            sendWriteRequests(batches);

            // move metrics update to the end to make sure the batches has been built.
            updateWriterMetrics(batches);
        }
    }

    private void completeBatch(ReadyWriteBatch readyWriteBatch) {
        completeBatch(readyWriteBatch, null, -1, null);
    }

    /** Complete batch with bucket and log end offset info (for KV batches). */
    private void completeBatch(
            ReadyWriteBatch readyWriteBatch,
            @Nullable TableBucket bucket,
            long logEndOffset,
            @Nullable PbPutKvRespForBucket response) {
        if (fatalError.get() != null || readyWriteBatch.writeBatch().isDone()) {
            return;
        }
        if (idempotenceManager.idempotenceEnabled()) {
            idempotenceManager.handleCompletedBatch(readyWriteBatch);
        }
        WriteBatch batch = readyWriteBatch.writeBatch();
        ReturnMode mode = returnMode(batch);
        boolean completed;
        if (mode == ReturnMode.NONE) {
            completed = batch.complete(bucket, logEndOffset);
        } else if (response == null
                || (response.getRowStatusesCount() == 0 && batch.getRecordCount() > 0)) {
            completed =
                    batch.completeExceptionally(
                            new WriteResultUnavailableException(
                                    "Write committed but original results are unavailable for "
                                            + readyWriteBatch.tableBucket()));
        } else {
            try {
                int count = batch.getRecordCount();
                if (response.getRowStatusesCount() != count
                        || response.getOldRowsCount() != (mode.includesOldRow() ? count : 0)
                        || response.getNewRowsCount() != (mode.includesNewRow() ? count : 0)) {
                    throw new IllegalArgumentException(
                            "Unexpected PutKv result counts for "
                                    + count
                                    + " records in mode "
                                    + mode);
                }
                List<WriteRowResult> results = new ArrayList<>(count);
                for (int index = 0; index < count; index++) {
                    results.add(
                            WriteRowResult.of(
                                    WriteStatus.from(response.getRowStatuseAt(index)),
                                    mode.includesOldRow() ? row(response.getOldRowAt(index)) : null,
                                    mode.includesNewRow()
                                            ? row(response.getNewRowAt(index))
                                            : null));
                }
                completed = batch.complete(bucket, logEndOffset, results);
            } catch (IllegalArgumentException invalid) {
                completed =
                        batch.completeExceptionally(
                                new CorruptMessageException(invalid.getMessage(), invalid));
            }
        }
        if (completed) {
            maybeRemoveAndDeallocateBatch(readyWriteBatch);
        }
    }

    private static @Nullable byte[] row(PbValue value) {
        return value.hasValues() ? value.getValues() : null;
    }

    private static ReturnMode returnMode(WriteBatch batch) {
        return batch instanceof KvWriteBatch
                ? ((KvWriteBatch) batch).getReturnMode()
                : ReturnMode.NONE;
    }

    private void failBatch(
            ReadyWriteBatch batch, Exception exception, boolean adjustBatchSequences) {
        if (batch.writeBatch().completeExceptionally(exception)) {
            if (idempotenceManager.idempotenceEnabled() && fatalError.get() == null) {
                try {
                    // This call can throw an exception in the rare case that there's an invalid
                    // state
                    // transition attempted. Catch these so as not to interfere with the rest of the
                    // logic.
                    idempotenceManager.handleFailedBatch(batch, exception, adjustBatchSequences);
                } catch (Exception e) {
                    LOG.debug(
                            "Encountered error when idempotence manager was handling a failed batch",
                            e);
                }
            }
            maybeRemoveAndDeallocateBatch(batch);
        }
    }

    private void maybeAbortBatches(Throwable t) {
        if (accumulator.hasIncomplete()) {
            LOG.error("Aborting write batches due to fatal error", t);
        }
        abortAllBatches(ExceptionUtils.toException(t));
    }

    private void abortAllBatches(Exception reason) {
        try {
            accumulator.abortAllBatches(reason);
        } finally {
            synchronized (inFlightBatchesLock) {
                inFlightBatches.clear();
            }
        }
    }

    private void reEnqueueBatch(ReadyWriteBatch readyWriteBatch) {
        boolean reEnqueued = accumulator.reEnqueue(readyWriteBatch);
        maybeRemoveFromInflightBatches(readyWriteBatch);

        wakeup();
        if (reEnqueued) {
            // metrics for retry record count.
            writerMetricGroup
                    .recordsRetryTotal()
                    .inc(readyWriteBatch.writeBatch().getRecordCount());
        }
    }

    /**
     * We can retry a round of send if the error is transient and the number of attempts taken is
     * fewer than the maximum allowed. We can also retry {@link OutOfOrderSequenceException}
     * exceptions for future batches, since if the first batch has failed, the future batches are
     * certain to fail with an {@link OutOfOrderSequenceException} exception.
     */
    private boolean canRetry(ReadyWriteBatch readyWriteBatch, Errors error) {
        WriteBatch batch = readyWriteBatch.writeBatch();
        return batch.attempts() < retries
                && !batch.isDone()
                && ((error.exception() instanceof RetriableException)
                        || (idempotenceManager.idempotenceEnabled()
                                && idempotenceManager.canRetry(
                                        batch, readyWriteBatch.tableBucket(), error)));
    }

    private void maybeRemoveAndDeallocateBatch(ReadyWriteBatch readyWriteBatch) {
        maybeRemoveFromInflightBatches(readyWriteBatch);
        accumulator.deallocate(readyWriteBatch.writeBatch());
        // The shutdown loop may be waiting for the next ready check with nothing left to send, so
        // wake it up to exit once the last batch completes instead of after the batch timeout.
        if (!running && !accumulator.hasIncomplete()) {
            wakeup();
        }
    }

    private void maybeRemoveFromInflightBatches(ReadyWriteBatch batch) {
        synchronized (inFlightBatchesLock) {
            List<ReadyWriteBatch> batches = inFlightBatches.get(batch.tableBucket());
            if (batches != null) {
                batches.remove(batch);
                if (batches.isEmpty()) {
                    inFlightBatches.remove(batch.tableBucket());
                    if (inFlightBatches.isEmpty() && idempotenceManager.isRecoveringWriterId()) {
                        wakeup();
                    }
                }
            }
        }
    }

    private void addToInflightBatches(List<ReadyWriteBatch> batches) {
        synchronized (inFlightBatchesLock) {
            batches.forEach(
                    batch ->
                            inFlightBatches
                                    .computeIfAbsent(batch.tableBucket(), k -> new ArrayList<>())
                                    .add(batch));
        }
    }

    /** Transfer the record batches into a list of produce log requests on a per-node basis. */
    private void sendWriteRequests(Map<Integer, List<ReadyWriteBatch>> collated) {
        collated.forEach((leaderId, batches) -> sendWriteRequest(leaderId, acks, batches));
    }

    /**
     * Create a write request from the given record batches. The write request maybe {@link
     * ProduceLogRequest} or {@link PutKvRequest}.
     */
    private void sendWriteRequest(int destination, short acks, List<ReadyWriteBatch> batches) {
        if (batches.isEmpty()) {
            return;
        }

        // Snapshot each idempotent batch's send-time lastAckedBatchSequence, so a later
        // out-of-order response can be recognized as stale (and retried) if the acked sequence
        // has advanced while the batch was in flight.
        if (idempotenceManager.idempotenceEnabled()) {
            for (ReadyWriteBatch batch : batches) {
                if (batch.writeBatch().hasBatchSequence()) {
                    batch.writeBatch()
                            .setLastAckedSequenceAtSend(
                                    idempotenceManager
                                            .lastAckedBatchSequence(batch.tableBucket())
                                            .orElse(
                                                    IdempotenceBucketEntry
                                                            .NO_LAST_ACKED_BATCH_SEQUENCE));
                }
            }
        }

        // group record batch by table id.
        Map<Long, List<ReadyWriteBatch>> writeBatchByTable = new HashMap<>();
        batches.forEach(
                batch ->
                        writeBatchByTable
                                .computeIfAbsent(
                                        batch.tableBucket().getTableId(), k -> new ArrayList<>())
                                .add(batch));

        TabletServerGateway gateway = metadataUpdater.newTabletServerClientForNode(destination);
        if (gateway == null) {
            handleWriteRequestException(
                    new LeaderNotAvailableException(
                            "Server " + destination + " is not found in metadata cache."),
                    batches,
                    FailedAttempt.notSent());
        } else {
            writeBatchByTable.forEach(
                    (tableId, writeBatches) ->
                            sendWriteRequestsForTable(gateway, tableId, acks, writeBatches));
        }
    }

    /**
     * Sends normal and historical batches in separate requests for each return mode.
     *
     * <p>Normal and historical writes cannot share a request. Both write protocols correlate
     * historical responses by {@link TableBucket} and original partition name, so different
     * original partitions targeting the same historical table bucket can remain in one request.
     */
    private void sendWriteRequestsForTable(
            TabletServerGateway gateway,
            long tableId,
            short acks,
            List<ReadyWriteBatch> writeBatches) {
        boolean logBatches = isLogBatches(writeBatches);
        if (!logBatches) {
            ReturnMode firstMode = returnMode(writeBatches.get(0).writeBatch());
            for (ReadyWriteBatch batch : writeBatches) {
                if (returnMode(batch.writeBatch()) != firstMode) {
                    Map<ReturnMode, List<ReadyWriteBatch>> groups = new EnumMap<>(ReturnMode.class);
                    for (ReadyWriteBatch item : writeBatches) {
                        groups.computeIfAbsent(
                                        returnMode(item.writeBatch()), ignored -> new ArrayList<>())
                                .add(item);
                    }
                    for (List<ReadyWriteBatch> group : groups.values()) {
                        sendByPartitionType(gateway, tableId, acks, logBatches, group);
                    }
                    return;
                }
            }
        }
        sendByPartitionType(gateway, tableId, acks, logBatches, writeBatches);
    }

    private void sendByPartitionType(
            TabletServerGateway gateway,
            long tableId,
            short acks,
            boolean logBatches,
            List<ReadyWriteBatch> writeBatches) {
        List<ReadyWriteBatch> normalBatches = new ArrayList<>();
        List<ReadyWriteBatch> historicalBatches = new ArrayList<>();

        for (ReadyWriteBatch readyWriteBatch : writeBatches) {
            if (readyWriteBatch.writeBatch().isHistoricalPartition()) {
                historicalBatches.add(readyWriteBatch);
            } else {
                normalBatches.add(readyWriteBatch);
            }
        }

        sendBatchesInRequest(gateway, tableId, acks, logBatches, normalBatches);
        sendBatchesInRequest(gateway, tableId, acks, logBatches, historicalBatches);
    }

    private void sendBatchesInRequest(
            TabletServerGateway gateway,
            long tableId,
            short acks,
            boolean logBatches,
            List<ReadyWriteBatch> writeBatches) {
        if (writeBatches.isEmpty() || fatalError.get() != null) {
            return;
        }
        try {
            if (logBatches) {
                sendProduceLogRequestAndHandleResponse(
                        gateway,
                        makeProduceLogRequest(tableId, acks, maxRequestTimeoutMs, writeBatches),
                        tableId,
                        writeBatches);
            } else {
                sendPutKvRequestAndHandleResponse(
                        gateway,
                        makePutKvRequest(tableId, acks, maxRequestTimeoutMs, writeBatches),
                        tableId,
                        writeBatches);
            }
        } catch (Exception e) {
            // A synchronous failure belongs only to the batches in this individual RPC.
            handleWriteRequestException(e, writeBatches);
        }
    }

    private static Map<WriteBatchKey, ReadyWriteBatch> toWriteBatchesByKey(
            List<ReadyWriteBatch> writeBatches) {
        Map<WriteBatchKey, ReadyWriteBatch> writeBatchesByKey = new HashMap<>();
        for (ReadyWriteBatch readyWriteBatch : writeBatches) {
            WriteBatch writeBatch = readyWriteBatch.writeBatch();
            WriteBatchKey key =
                    new WriteBatchKey(
                            readyWriteBatch.tableBucket(), writeBatch.getOriginalPartitionName());
            ReadyWriteBatch previous = writeBatchesByKey.put(key, readyWriteBatch);
            checkArgument(
                    previous == null,
                    "A write request contains duplicate table bucket %s and original partition %s.",
                    readyWriteBatch.tableBucket(),
                    writeBatch.getOriginalPartitionName());
        }
        return writeBatchesByKey;
    }

    /**
     * Check whether the given batches are log batches. We assume all the batches are of the same
     * type.
     *
     * @param batches the batches to check, must not be empty.
     * @return true if the given batches are log batches, false if they are kv batches.
     */
    private boolean isLogBatches(List<ReadyWriteBatch> batches) {
        checkArgument(!batches.isEmpty(), "batches must not be empty");
        ReadyWriteBatch batch = batches.get(0);
        return batch.writeBatch().isLogBatch();
    }

    private void sendProduceLogRequestAndHandleResponse(
            TabletServerGateway gateway,
            ProduceLogRequest request,
            long tableId,
            List<ReadyWriteBatch> writeBatches) {
        Map<WriteBatchKey, ReadyWriteBatch> writeBatchesByKey = toWriteBatchesByKey(writeBatches);
        long startTime = System.currentTimeMillis();
        gateway.produceLog(request)
                .whenComplete(
                        (produceLogResponse, e) -> {
                            writerMetricGroup.setSendLatencyInMs(
                                    System.currentTimeMillis() - startTime);
                            if (e != null) {
                                handleWriteRequestException(e, writeBatches);
                            } else {
                                handleProduceLogResponse(
                                        produceLogResponse, tableId, writeBatchesByKey);
                            }
                        });
    }

    private void sendPutKvRequestAndHandleResponse(
            TabletServerGateway gateway,
            PutKvRequest request,
            long tableId,
            List<ReadyWriteBatch> writeBatches) {
        Map<WriteBatchKey, ReadyWriteBatch> writeBatchesByKey = toWriteBatchesByKey(writeBatches);
        long startTime = System.currentTimeMillis();
        gateway.putKv(request)
                .whenComplete(
                        (putKvResponse, e) -> {
                            writerMetricGroup.setSendLatencyInMs(
                                    System.currentTimeMillis() - startTime);
                            if (e != null) {
                                handleWriteRequestException(e, writeBatches);
                            } else {
                                handlePutKvResponse(putKvResponse, tableId, writeBatchesByKey);
                            }
                        });
    }

    private void handleProduceLogResponse(
            ProduceLogResponse response,
            long tableId,
            Map<WriteBatchKey, ReadyWriteBatch> writeBatchesByKey) {
        Set<PhysicalTablePath> invalidMetadataTablesSet = new HashSet<>();
        List<ReadyWriteBatch> batchesToRetry = new ArrayList<>();
        for (PbProduceLogRespForBucket logRespForBucket : response.getBucketsRespsList()) {
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            logRespForBucket.hasPartitionId()
                                    ? logRespForBucket.getPartitionId()
                                    : null,
                            logRespForBucket.getBucketId());
            ReadyWriteBatch writeBatch =
                    writeBatchesByKey.get(
                            new WriteBatchKey(
                                    tb,
                                    logRespForBucket.hasOriginalPartitionName()
                                            ? logRespForBucket.getOriginalPartitionName()
                                            : null));
            if (logRespForBucket.hasErrorCode()) {
                ApiError error = ApiError.fromErrorMessage(logRespForBucket);
                handleWriteBatchException(
                        writeBatch,
                        error,
                        FailedAttempt.bucketError(error.error()),
                        invalidMetadataTablesSet,
                        batchesToRetry);
            } else {
                completeBatch(writeBatch);
            }
        }
        invalidateMetadataAndRetry(invalidMetadataTablesSet, batchesToRetry);
    }

    private void handlePutKvResponse(
            PutKvResponse putKvResponse,
            long tableId,
            Map<WriteBatchKey, ReadyWriteBatch> writeBatchesByKey) {
        Set<PhysicalTablePath> invalidMetadataTablesSet = new HashSet<>();
        List<ReadyWriteBatch> batchesToRetry = new ArrayList<>();
        boolean eligibilityAdvanced = false;
        for (PbPutKvRespForBucket respForBucket : putKvResponse.getBucketsRespsList()) {
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            respForBucket.hasPartitionId() ? respForBucket.getPartitionId() : null,
                            respForBucket.getBucketId());

            // Update backpressure throttle from pressure signal
            if (respForBucket.hasPressure()) {
                eligibilityAdvanced |= accumulator.updateThrottle(tb, respForBucket.getPressure());
            }

            ReadyWriteBatch writeBatch =
                    writeBatchesByKey.get(
                            new WriteBatchKey(
                                    tb,
                                    respForBucket.hasOriginalPartitionName()
                                            ? respForBucket.getOriginalPartitionName()
                                            : null));
            if (writeBatch == null) {
                continue;
            }
            if (respForBucket.hasErrorCode()) {
                ApiError error = ApiError.fromErrorMessage(respForBucket);
                handleWriteBatchException(
                        writeBatch,
                        error,
                        FailedAttempt.bucketError(error.error()),
                        invalidMetadataTablesSet,
                        batchesToRetry);
            } else {
                // Get log end offset (LEO) from response for KV batches
                long logEndOffset =
                        respForBucket.hasLogEndOffset() ? respForBucket.getLogEndOffset() : -1;
                completeBatch(writeBatch, tb, logEndOffset, respForBucket);
            }
        }
        invalidateMetadataAndRetry(invalidMetadataTablesSet, batchesToRetry);
        // A fresher latest-wins KV pressure signal may shorten the effective gate. Wake only after
        // the whole response is applied so the sender observes completed batches and invalidated
        // metadata together with the new deadline.
        if (eligibilityAdvanced) {
            wakeup();
        }
    }

    private void handleWriteRequestException(Throwable t, List<ReadyWriteBatch> writeBatches) {
        handleWriteRequestException(
                t,
                writeBatches,
                FailedAttempt.requestError(ApiError.fromThrowable(t).error(), writeBatches));
    }

    private void handleWriteRequestException(
            Throwable t, List<ReadyWriteBatch> writeBatches, FailedAttempt attempt) {
        Throwable cause = Errors.maybeUnwrapException(t);
        if (cause instanceof Error) {
            recordFatalError(cause);
            return;
        }

        ApiError error = ApiError.fromThrowable(t);

        // if batch failed because of retrievable exception, we need to retry send all those
        // batches.
        Set<PhysicalTablePath> invalidMetadataTablesSet = new HashSet<>();
        List<ReadyWriteBatch> batchesToRetry = new ArrayList<>();
        for (ReadyWriteBatch batch : writeBatches) {
            handleWriteBatchException(
                    batch, error, attempt, invalidMetadataTablesSet, batchesToRetry);
        }

        invalidateMetadataAndRetry(invalidMetadataTablesSet, batchesToRetry);
    }

    private void invalidateMetadataAndRetry(
            Set<PhysicalTablePath> invalidMetadataTables, List<ReadyWriteBatch> batchesToRetry) {
        // Rebuild the cluster snapshot once per response/request, even when several failed
        // batches share a target. Invalidate all targets before publishing any retry, since
        // re-enqueueing wakes the sender and must not expose stale metadata to it.
        metadataUpdater.invalidPhysicalTableBucketMeta(invalidMetadataTables);
        for (ReadyWriteBatch batch : batchesToRetry) {
            reEnqueueBatch(batch);
        }
    }

    /** Stops appends and sending after a fatal write or partition-creation failure. */
    void recordFatalError(Throwable t) {
        // Publish the cause before rejecting appends, so concurrent writes report the original
        // failure. Wait for batch registration before stopping the sender; its final cleanup then
        // also includes batches whose append had already passed the closed check.
        if (fatalError.compareAndSet(null, t)) {
            LOG.error("Fatal error in Fluss write sender:", t);
        }
        accumulator.close();
        running = false;
        forceClose = true;
        wakeup();
    }

    /** Handles an exception, collecting metadata invalidations and deferring retry publication. */
    private void handleWriteBatchException(
            ReadyWriteBatch readyWriteBatch,
            ApiError error,
            FailedAttempt attempt,
            Set<PhysicalTablePath> invalidMetadataTables,
            List<ReadyWriteBatch> batchesToRetry) {
        WriteBatch writeBatch = readyWriteBatch.writeBatch();
        if (writeBatch.isDone() || fatalError.get() != null) {
            return;
        }
        boolean outOfOrder = error.error() == Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION;
        // Historical queues use the original path as their accumulator key, so capture the actual
        // RPC target before any retry handling.
        PhysicalTablePath writeTargetPath = writeBatch.writeTargetPath();
        if (error.exception() instanceof StorageBackpressureException
                || error.exception() instanceof HistoricalPartitionThrottledException) {
            // Hard rejection: the storage engine or historical request queue rejected the
            // write. Map it to full pressure (internal hard-rejection value 1.0f) so the bucket is
            // stalled for the configured max throttle window before the standard retry path
            // re-enqueues the batch.
            accumulator.updateThrottle(readyWriteBatch.tableBucket(), 1.0f);
        }
        if (error.error() == Errors.INVALID_BUCKET_ROUTING) {
            // Tentative assignments are resolved before drain. A rejection after that barrier
            // cannot be recovered by failing one batch: queued and in-flight writes belong to
            // the same ordered stream. Stop accepting/draining writes and fail the writer.
            recordFatalError(error.exception());
            invalidMetadataTables.add(writeBatch.physicalTablePath());
            return;
        }
        if (error.error() == Errors.DUPLICATE_SEQUENCE_EXCEPTION) {
            // If we have received a duplicate batch sequence error, it means that the batch
            // sequence has advanced beyond the sequence of the current batch.
            completeBatch(readyWriteBatch);
        } else if (outOfOrder
                && idempotenceManager.idempotenceEnabled()
                && idempotenceManager.hasCoveringAck(writeBatch, readyWriteBatch.tableBucket())) {
            // After expiry, the leader can ACK a later batch even if this one was never appended.
            if (idempotenceManager.recoveryEnabled()) {
                recordFatalError(error.exception());
                failBatch(readyWriteBatch, error.exception(), false);
                return;
            }
            LOG.warn(
                    "Batch for table-bucket {} with sequence {} received {} after a covering ACK (lastAckedBatchSequence={}).",
                    readyWriteBatch.tableBucket(),
                    writeBatch.batchSequence(),
                    error.error(),
                    idempotenceManager.lastAckedBatchSequence(readyWriteBatch.tableBucket()));
            completeBatch(readyWriteBatch);
        } else if (canRetry(readyWriteBatch, error.error())) {
            // if batch failed because of retrievable exception, we need to retry send all those
            // batches.
            if (error.exception() instanceof InvalidMetadataException) {
                if (error.exception() instanceof UnknownTableOrBucketException) {
                    LOG.warn(
                            "Received unknown table or bucket error in write request on bucket {}. The table-bucket may not exist.",
                            readyWriteBatch.tableBucket());
                } else {
                    LOG.warn(
                            "Received invalid metadata error in write request on bucket {}. "
                                    + "Going to request metadata update.",
                            readyWriteBatch.tableBucket(),
                            error.exception());
                }
                // Historical batches keep their original accumulator path, but metadata
                // invalidation must target the physical partition used by the RPC.
                invalidMetadataTables.add(writeTargetPath);
            }
            if (!idempotenceManager.idempotenceEnabled()) {
                prepareWriteRetry(readyWriteBatch, error);
                batchesToRetry.add(readyWriteBatch);
            } else if (idempotenceManager.hasWriterId(writeBatch.writerId())) {
                // If idempotence is enabled only retry the request if the current writer id is
                // the same as the writer id of the batch.
                LOG.debug(
                        "Retrying batch to table-bucket {}, Batch sequence : {}",
                        readyWriteBatch.tableBucket(),
                        writeBatch.batchSequence());
                if (idempotenceManager.recoveryEnabled() && attempt.mayHaveBeenAppended) {
                    idempotenceManager.recordUncertainAttempt(
                            writeBatch, attempt.requestMayStillArrive);
                }
                prepareWriteRetry(readyWriteBatch, error);
                batchesToRetry.add(readyWriteBatch);
            } else {
                Exception exception =
                        Errors.UNKNOWN_WRITER_ID_EXCEPTION.exception(
                                String.format(
                                        "Attempted to retry sending a batch but the writer id has changed from %s "
                                                + "to %s in the mean time. This batch will be dropped.",
                                        writeBatch.writerId(), idempotenceManager.writerId()));
                failBatch(readyWriteBatch, exception, false);
            }
        } else if (attempt.sequenceRejected
                && writeBatch.attempts() < retries
                && idempotenceManager.requestWriterIdRecovery(readyWriteBatch, error.exception())) {
            batchesToRetry.add(readyWriteBatch);
        } else {
            LOG.warn(
                    "Get error write response on table bucket {}, fail. Error: {}",
                    readyWriteBatch.tableBucket(),
                    error.formatErrMsg());
            if (attempt.rejectedWithoutAppend()
                    && idempotenceManager.recoveryEnabled()
                    && idempotenceManager.tryReclaimRejectedSequence(readyWriteBatch)) {
                if (writeBatch.completeExceptionally(error.exception())) {
                    maybeRemoveAndDeallocateBatch(readyWriteBatch);
                }
                return;
            }
            if (idempotenceManager.recoveryEnabled()
                    && (attempt.requestMayStillArrive
                            || writeBatch.hasUncertainDelivery()
                            || error.exception() instanceof RetriableException
                            || attempt.sequenceRejected)) {
                // Recovery on another bucket could otherwise overtake this write.
                recordFatalError(error.exception());
            }
            failBatch(readyWriteBatch, error.exception(), writeBatch.attempts() < this.retries);
        }
    }

    private void prepareWriteRetry(ReadyWriteBatch batch, ApiError error) {
        long retryBackoffMs = accumulator.backoffAfterRetriableWrite(batch);
        if (error.error() == Errors.DISK_WRITE_LOCKED) {
            long diskBackoffMs = accumulator.backoffAfterDiskWriteLocked(batch);
            LOG.warn(
                    "Get error write response on table bucket {}, disk backoff {} ms and "
                            + "retry backoff {} ms ({} attempts left). Error: {}",
                    batch.tableBucket(),
                    diskBackoffMs,
                    retryBackoffMs,
                    retries - batch.writeBatch().attempts(),
                    error.formatErrMsg());
        } else {
            LOG.warn(
                    "Get error write response on table bucket {}, retrying after {} ms "
                            + "({} attempts left). Error: {}",
                    batch.tableBucket(),
                    retryBackoffMs,
                    retries - batch.writeBatch().attempts(),
                    error.formatErrMsg());
        }
    }

    /**
     * Checks with the coordinator the bucket layout of the tables or partitions whose queued
     * batches target buckets missing from the cached layout. Fails the batches routed with an
     * outdated bucket count only if the coordinator confirms that the buckets do not exist, and
     * keeps waiting for their leaders otherwise. The sender does not wait for the coordinator, so
     * other tables keep being sent to while a check is pending.
     */
    private void checkBucketLayouts(Cluster cluster, Set<PhysicalTablePath> targetPaths) {
        bucketLayoutChecks.keySet().retainAll(targetPaths);
        long now = System.currentTimeMillis();
        for (PhysicalTablePath targetPath : targetPaths) {
            BucketLayoutCheck check = bucketLayoutChecks.get(targetPath);
            if (check == null || check.canBeReplaced(now)) {
                Long tableId = cluster.getTableId(targetPath.getTablePath()).orElse(null);
                Long partitionId =
                        targetPath.getPartitionName() == null
                                ? null
                                : cluster.getPartitionId(targetPath).orElse(null);
                if (tableId == null
                        || (targetPath.getPartitionName() != null && partitionId == null)) {
                    continue;
                }
                CompletableFuture<OptionalInt> bucketCount;
                try {
                    bucketCount =
                            metadataUpdater.getBucketCountFromCoordinator(
                                    targetPath, tableId, partitionId);
                } catch (Exception e) {
                    bucketCount = FutureUtils.completedExceptionally(e);
                }
                check = new BucketLayoutCheck(tableId, now, bucketCount);
                bucketLayoutChecks.put(targetPath, check);
            }
            if (!check.handled && check.bucketCount.isDone()) {
                check.handled = true;
                handleBucketLayoutCheck(targetPath, check);
            }
        }
    }

    private void handleBucketLayoutCheck(PhysicalTablePath targetPath, BucketLayoutCheck check) {
        try {
            OptionalInt bucketCount = check.bucketCount.join();
            if (bucketCount.isPresent()
                    && accumulator.abortBatchesBeyondBucketCount(
                            targetPath, check.tableId, bucketCount.getAsInt())) {
                return;
            }
            // The buckets exist, or the cached table or partition is outdated: refresh the
            // cached layout so that the leaders can be found.
            metadataUpdater.updatePhysicalTableMetadata(Collections.singleton(targetPath));
        } catch (Exception e) {
            Throwable cause = ExceptionUtils.stripCompletionException(e);
            // This repeats every check interval while the coordinator is unavailable, so the
            // stack trace is only logged at debug level.
            LOG.warn(
                    "Failed to check the bucket layout of {} with the coordinator, "
                            + "checking again later: {}",
                    targetPath,
                    cause.toString());
            LOG.debug("Failed to check the bucket layout of {}.", targetPath, cause);
        }
    }

    /**
     * Rechecks unknown-leader partitions after a bulk metadata update reports {@link
     * PartitionNotExistException}, and handles missing partitions for tables with historical
     * partition support.
     */
    private void handlePartitionNotExistException(Set<PhysicalTablePath> unknownLeaderTables) {
        for (PhysicalTablePath targetPath : unknownLeaderTables) {
            if (!accumulator.isHistoricalPartitionEnabled(targetPath.getTablePath())) {
                continue;
            }
            metadataUpdater.invalidPhysicalTableBucketAndPartitionMeta(
                    Collections.singleton(targetPath));
            try {
                metadataUpdater.checkAndUpdatePartitionMetadata(targetPath);
            } catch (Exception e) {
                Throwable t = ExceptionUtils.stripExecutionException(e);
                if (t instanceof PartitionNotExistException) {
                    handleMissingPartition(targetPath, t);
                    continue;
                }
                throw e;
            }
        }
    }

    /**
     * Handles a write target after refreshed metadata confirms that it no longer exists.
     *
     * <p>A missing historical target has no further fallback and is aborted. An original target is
     * rerouted only after all requests to it have left the in-flight set, so no response from the
     * old physical target can race with resetting its queued batches to the historical target.
     */
    private void handleMissingPartition(PhysicalTablePath targetPath, Throwable cause) {
        if (idempotenceManager.isRecoveringWriterId()) {
            return;
        }
        if (HISTORICAL_PARTITION_VALUE.equals(targetPath.getPartitionName())) {
            abortBatches(
                    targetPath,
                    newPartitionNotExistException(
                            "Cannot continue historical writes to "
                                    + targetPath
                                    + " because refreshed metadata confirms that the partition "
                                    + "no longer exists.",
                            cause));
            return;
        }

        if (hasInFlightBatches(targetPath)) {
            // Supporting this case requires waiting for the outstanding responses, detaching the
            // batches from the original TableBucket's idempotence state, preserving their order,
            // and assigning new sequences for the historical TableBucket. Keep this transition
            // simple by failing only the affected target.
            // TODO: If this race occurs frequently in practice, implement the coordinated
            // in-flight handoff instead of aborting the batches.
            abortBatches(
                    targetPath,
                    newPartitionNotExistException(
                            "Cannot safely reroute writes from missing partition "
                                    + targetPath
                                    + " while requests to it are still in flight because rerouting "
                                    + "them to the historical partition could break idempotence.",
                            cause));
            return;
        }

        // TODO: No current in-flight request does not rule out an earlier attempt that was
        // accepted while its response was lost. Rerouting such a batch can duplicate the write;
        // target-scoped abort only exposes the ambiguity and cannot prevent an upper-layer replay
        // from duplicating it. Resolve this with the durable FREEZING/RETIRED handoff; see
        // https://github.com/apache/fluss/issues/4166.
        PhysicalTablePath historicalPath =
                PhysicalTablePath.of(targetPath.getTablePath(), HISTORICAL_PARTITION_VALUE);
        @Nullable Throwable historicalTargetCause = null;
        try {
            if (metadataUpdater.checkAndUpdatePartitionMetadata(historicalPath)) {
                long historicalPartitionId =
                        metadataUpdater.getCluster().getPartitionIdOrElseThrow(historicalPath);
                accumulator.rerouteQueuedWritesToHistorical(
                        targetPath, historicalPath, historicalPartitionId);
                LOG.info(
                        "Rerouted writes from partition {} to historical partition {}.",
                        targetPath,
                        historicalPath);
                return;
            }
        } catch (PartitionNotExistException e) {
            historicalTargetCause = e;
        }

        abortBatches(
                targetPath,
                newPartitionNotExistException(
                        "Cannot reroute writes from "
                                + targetPath
                                + " because historical write target "
                                + historicalPath
                                + " does not exist according to refreshed metadata.",
                        historicalTargetCause));
    }

    /** Returns whether a request to {@code targetPath} is still awaiting a response. */
    private boolean hasInFlightBatches(PhysicalTablePath targetPath) {
        return !getInFlightBatches(targetPath).isEmpty();
    }

    private List<ReadyWriteBatch> getInFlightBatches(PhysicalTablePath targetPath) {
        List<ReadyWriteBatch> matchedBatches = new ArrayList<>();
        synchronized (inFlightBatchesLock) {
            for (List<ReadyWriteBatch> batches : inFlightBatches.values()) {
                for (ReadyWriteBatch batch : batches) {
                    if (batch.writeBatch().writeTargetPath().equals(targetPath)) {
                        matchedBatches.add(batch);
                    }
                }
            }
        }
        return matchedBatches;
    }

    private void abortBatches(PhysicalTablePath targetPath, PartitionNotExistException exception) {
        List<ReadyWriteBatch> matchingInFlightBatches = getInFlightBatches(targetPath);
        // Make the batches terminal before detaching their in-flight bookkeeping.
        accumulator.abortBatches(targetPath, exception);
        for (ReadyWriteBatch batch : matchingInFlightBatches) {
            maybeRemoveFromInflightBatches(batch);
            if (idempotenceManager.idempotenceEnabled()) {
                idempotenceManager.removeInFlightBatch(batch);
            }
        }
    }

    private static PartitionNotExistException newPartitionNotExistException(
            String message, @Nullable Throwable cause) {
        PartitionNotExistException exception = new PartitionNotExistException(message);
        if (cause != null) {
            exception.initCause(cause);
        }
        return exception;
    }

    private void updateWriterMetrics(Map<Integer, List<ReadyWriteBatch>> batches) {
        batches.values()
                .forEach(
                        batchList -> {
                            for (ReadyWriteBatch readyWriteBatch : batchList) {
                                WriteBatch batch = readyWriteBatch.writeBatch();
                                // update table metrics.
                                int recordCount = batch.getRecordCount();
                                writerMetricGroup.recordsSendTotal().inc(recordCount);
                                writerMetricGroup.setBatchQueueTimeMs(batch.getQueueTimeMs());
                                writerMetricGroup
                                        .bytesSendTotal()
                                        .inc(batch.estimatedSizeInBytes());

                                writerMetricGroup.recordPerBatch().update(recordCount);
                                writerMetricGroup
                                        .bytesPerBatch()
                                        .update(batch.estimatedSizeInBytes());
                            }
                        });
    }

    /** Closes the sender without sending out pending messages, failing their writes. */
    public void forceClose() {
        forceClose = true;
        initiateClose();
    }

    /** Start closing the sender (won't actually complete until all pending writes complete). */
    public void initiateClose() {
        // Ensure accumulator is closed first to guarantee that no more appends are accepted after
        // breaking from the sender loop. Otherwise, we may miss some callbacks when shutting down.
        accumulator.close();
        running = false;
        wakeup();
    }

    /** Wake up the sender if it is waiting for the next ready check. */
    public void wakeup() {
        synchronized (wakeupLock) {
            wakeup = true;
            wakeupLock.notifyAll();
        }
    }

    private void awaitNextReadyCheck(long delayMs) throws InterruptedException {
        if (delayMs <= 0) {
            return;
        }
        synchronized (wakeupLock) {
            if (!wakeup) {
                wakeupLock.wait(delayMs);
            }
            wakeup = false;
        }
    }

    /**
     * Releases all resources held by the accumulator (Arrow writer pool, buffer allocator, etc.).
     *
     * <p>In production, this is called at the end of {@link #run()} after both the main loop and
     * the shutdown drain loop have completed, so no further drain operations will touch the Arrow
     * allocator.
     *
     * <p>This method is idempotent: repeated calls are harmless because the underlying {@link
     * RecordAccumulator#destroyResources()} tolerates multiple invocations.
     */
    void destroyResources() {
        accumulator.destroyResources();
    }

    /**
     * What a failed write attempt may have done on the server. The factory methods hold all
     * delivery rules for failed attempts.
     *
     * <p>Two questions are kept separate: whether this attempt could have appended the batch, and
     * whether its RPC can still reach the server. They differ for a multi-batch historical log
     * request rejected at the disk lock: the RPC has completed, but the server checks the lock per
     * batch, so earlier batches may already be appended. Such a batch is uncertain, yet writer ID
     * recovery stays possible once its retries are acknowledged, because no copy of the original
     * request can arrive later.
     */
    private static final class FailedAttempt {
        private static final FailedAttempt REJECTED_BEFORE_APPEND =
                new FailedAttempt(false, false, false);
        private static final FailedAttempt SEQUENCE_REJECTED =
                new FailedAttempt(false, false, true);
        private static final FailedAttempt MAY_HAVE_BEEN_APPENDED =
                new FailedAttempt(true, false, false);
        private static final FailedAttempt OUTCOME_UNKNOWN = new FailedAttempt(true, true, false);

        /** Whether the server may have appended the batch during this attempt. */
        private final boolean mayHaveBeenAppended;

        /** Whether this attempt's RPC may still reach the server after its failure is handled. */
        private final boolean requestMayStillArrive;

        /** Whether the server rejected the batch because of its sequence. */
        private final boolean sequenceRejected;

        private FailedAttempt(
                boolean mayHaveBeenAppended,
                boolean requestMayStillArrive,
                boolean sequenceRejected) {
            this.mayHaveBeenAppended = mayHaveBeenAppended;
            this.requestMayStillArrive = requestMayStillArrive;
            this.sequenceRejected = sequenceRejected;
        }

        /** The request was never handed to a server. */
        static FailedAttempt notSent() {
            return REJECTED_BEFORE_APPEND;
        }

        /** The RPC completed and the server reported {@code error} for this bucket. */
        static FailedAttempt bucketError(Errors error) {
            if (error == Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION) {
                return SEQUENCE_REJECTED;
            }
            return isRejectedBeforeAppend(error) ? REJECTED_BEFORE_APPEND : MAY_HAVE_BEEN_APPENDED;
        }

        /**
         * The whole RPC failed with {@code error}, either with a request-level server error or
         * without any response, e.g. after a timeout or disconnect.
         */
        static FailedAttempt requestError(Errors error, List<ReadyWriteBatch> requestBatches) {
            if (error == Errors.DISK_WRITE_LOCKED && checksDiskLockPerBatch(requestBatches)) {
                return MAY_HAVE_BEEN_APPENDED;
            }
            if (isRejectedBeforeAppend(error)) {
                return REJECTED_BEFORE_APPEND;
            }
            // Without a bucket result the client cannot tell whether the request reached the
            // server, and a transport failure does not stop it from arriving later.
            return OUTCOME_UNKNOWN;
        }

        /** Whether every batch of this attempt was rejected before it could be appended. */
        boolean rejectedWithoutAppend() {
            return !mayHaveBeenAppended && !sequenceRejected;
        }

        /** Errors the server only returns before appending any batch of the request. */
        private static boolean isRejectedBeforeAppend(Errors error) {
            return error == Errors.DISK_WRITE_LOCKED
                    || error == Errors.HISTORICAL_PARTITION_THROTTLED;
        }

        /** Historical log appends check the disk lock per batch, after appending earlier ones. */
        private static boolean checksDiskLockPerBatch(List<ReadyWriteBatch> requestBatches) {
            WriteBatch first = requestBatches.get(0).writeBatch();
            return requestBatches.size() > 1 && first.isLogBatch() && first.isHistoricalPartition();
        }
    }

    private static final class WriteBatchKey {
        private final TableBucket tableBucket;

        // Distinguishes historical writes from different original partitions that share a target
        // bucket. Normal writes have no original partition name.
        private final @Nullable String originalPartitionName;

        private WriteBatchKey(TableBucket tableBucket, @Nullable String originalPartitionName) {
            this.tableBucket = tableBucket;
            this.originalPartitionName = originalPartitionName;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WriteBatchKey)) {
                return false;
            }
            WriteBatchKey that = (WriteBatchKey) o;
            return tableBucket.equals(that.tableBucket)
                    && Objects.equals(originalPartitionName, that.originalPartitionName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(tableBucket, originalPartitionName);
        }
    }

    /** A coordinator check of the bucket layout of one table or partition. */
    private static final class BucketLayoutCheck {
        private final long tableId;
        private final long startMs;
        private final CompletableFuture<OptionalInt> bucketCount;
        private boolean handled;

        private BucketLayoutCheck(
                long tableId, long startMs, CompletableFuture<OptionalInt> bucketCount) {
            this.tableId = tableId;
            this.startMs = startMs;
            this.bucketCount = bucketCount;
        }

        /** A new check may start an interval after this handled one started, or once it is lost. */
        private boolean canBeReplaced(long now) {
            long elapsedMs = now - startMs;
            if (handled) {
                return elapsedMs >= BUCKET_LAYOUT_CHECK_INTERVAL_MS;
            }
            return !bucketCount.isDone() && elapsedMs >= BUCKET_LAYOUT_CHECK_TIMEOUT_MS;
        }
    }
}
