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

package org.apache.fluss.flink.sink.undo;

import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.ByteArrayWrapper;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.function.ThrowingSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.config.ConfigOptions.CLIENT_IO_TMP_DIR;

/**
 * Executes undo recovery for multiple buckets using streaming execution.
 *
 * <p>This executor manages:
 *
 * <ul>
 *   <li>Single LogScanner with multiple bucket subscriptions
 *   <li>Changelog reading with immediate undo operation execution
 *   <li>Async write operations via UpsertWriter
 * </ul>
 *
 * <p>The execution flow (streaming):
 *
 * <ol>
 *   <li>Subscribe all buckets that need recovery
 *   <li>Poll changelog records and execute undo operations immediately
 *   <li>Track acknowledged offsets and failures in write callbacks
 *   <li>Flush once and wait for the callbacks before returning the recovered offsets
 * </ol>
 */
public class UndoRecoveryExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(UndoRecoveryExecutor.class);

    /** Fixed poll timeout in milliseconds. */
    private static final long POLL_TIMEOUT_MS = 10_000;

    /** Default maximum total wait time in milliseconds before failing (1 hour). */
    private static final long DEFAULT_MAX_TOTAL_WAIT_TIME_MS = 60 * 60 * 1000; // 1 hour

    /** Interval for logging progress during long waits (5 minutes). */
    private static final long PROGRESS_LOG_INTERVAL_MS = 5 * 60 * 1000; // 5 minutes

    private final LogScanner scanner;
    private final UpsertWriter writer;
    private final UndoComputer undoComputer;

    // Configurable timeout parameter
    private final long maxTotalWaitTimeMs;
    @Nullable private final ThrowingSupplier<Set<Long>, Exception> livePartitionIdsSupplier;

    UndoRecoveryExecutor(
            LogScanner scanner,
            UpsertWriter writer,
            UndoComputer undoComputer,
            @Nullable ThrowingSupplier<Set<Long>, Exception> livePartitionIdsSupplier) {
        this(
                scanner,
                writer,
                undoComputer,
                DEFAULT_MAX_TOTAL_WAIT_TIME_MS,
                livePartitionIdsSupplier);
    }

    UndoRecoveryExecutor(
            LogScanner scanner,
            UpsertWriter writer,
            UndoComputer undoComputer,
            long maxTotalWaitTimeMs,
            @Nullable ThrowingSupplier<Set<Long>, Exception> livePartitionIdsSupplier) {
        this.livePartitionIdsSupplier = livePartitionIdsSupplier;
        this.scanner = scanner;
        this.writer = writer;
        this.undoComputer = undoComputer;
        this.maxTotalWaitTimeMs = maxTotalWaitTimeMs;
    }

    /**
     * Executes undo recovery for the given bucket contexts.
     *
     * @param contexts the bucket recovery contexts (must have target offsets set)
     * @return safe bucket baselines after all recovery writes have completed
     * @throws Exception if recovery fails
     */
    Map<TableBucket, Long> execute(List<BucketRecoveryContext> contexts) throws Exception {
        return execute(contexts, Paths.get(CLIENT_IO_TMP_DIR.defaultValue()));
    }

    /** Executes undo recovery using a temporary key store under the supplied directory. */
    public Map<TableBucket, Long> execute(List<BucketRecoveryContext> contexts, Path temporaryRoot)
            throws Exception {
        Map<TableBucket, Long> recoveredOffsets = new HashMap<>();
        for (BucketRecoveryContext ctx : contexts) {
            recoveredOffsets.put(ctx.getBucket(), ctx.getLogEndOffset());
        }
        // Filter contexts that need recovery
        List<BucketRecoveryContext> toRecover = filterContextsNeedingRecovery(contexts);
        if (toRecover.isEmpty()) {
            LOG.debug("No buckets need recovery after filtering");
            return recoveredOffsets;
        }

        LOG.debug("Executing undo recovery for {} bucket(s)", toRecover.size());

        RecoveryState state = new RecoveryState(recoveredOffsets);
        try (UndoRecoveryDeduplicationStore deduplicationStore =
                new UndoRecoveryDeduplicationStore(temporaryRoot)) {
            readChangelogAndExecute(toRecover, deduplicationStore, state);
            state.checkAsyncException();
            writer.flush();
            state.awaitCallbacks();
            state.checkAsyncException();
            recoveredOffsets.keySet().removeIf(state::isDeleted);
        }

        return recoveredOffsets;
    }

    private List<BucketRecoveryContext> filterContextsNeedingRecovery(
            List<BucketRecoveryContext> contexts) {
        List<BucketRecoveryContext> result = new ArrayList<>();
        for (BucketRecoveryContext ctx : contexts) {
            if (ctx.needsRecovery()) {
                LOG.debug(
                        "Bucket {} needs recovery: checkpoint={}, logEndOffset={}",
                        ctx.getBucket(),
                        ctx.getCheckpointOffset(),
                        ctx.getLogEndOffset());
                result.add(ctx);
            } else {
                LOG.debug("Bucket {} already up-to-date, no recovery needed", ctx.getBucket());
            }
        }
        return result;
    }

    private void subscribe(BucketRecoveryContext context) {
        TableBucket bucket = context.getBucket();
        if (bucket.getPartitionId() != null) {
            scanner.subscribe(
                    bucket.getPartitionId(), bucket.getBucket(), context.getCheckpointOffset());
        } else {
            scanner.subscribe(bucket.getBucket(), context.getCheckpointOffset());
        }
    }

    private void readChangelogAndExecute(
            List<BucketRecoveryContext> contexts,
            UndoRecoveryDeduplicationStore deduplicationStore,
            RecoveryState state)
            throws Exception {
        long startTimeMs = System.currentTimeMillis();
        long lastProgressLogTime = System.currentTimeMillis();
        Map<TableBucket, BucketRecoveryContext> active = new LinkedHashMap<>();
        for (BucketRecoveryContext context : contexts) {
            TableBucket bucket = context.getBucket();
            if (state.isDeleted(bucket)) {
                continue;
            }
            try {
                subscribe(context);
            } catch (Exception failure) {
                if (bucket.getPartitionId() == null || !isPartitionNotExist(failure)) {
                    throw failure;
                }
                state.markDeleted(bucket.getPartitionId());
                continue;
            }
            active.put(bucket, context);
        }
        unsubscribeDeletedBuckets(active, state);

        while (!active.isEmpty()) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Undo recovery scan interrupted");
            }
            state.checkAsyncException();
            ScanRecords records;
            if (scanner instanceof LogScannerImpl) {
                // Reserve keys only within this poll. Persistent deduplication is updated after
                // the selected rows have been copied and their undo writes have been submitted.
                Map<TableBucket, Map<ByteArrayWrapper, Long>> selectedKeys = new HashMap<>();
                records =
                        ((LogScannerImpl) scanner)
                                .pollFiltered(
                                        Duration.ofMillis(POLL_TIMEOUT_MS),
                                        (bucket, record) -> {
                                            BucketRecoveryContext context = active.get(bucket);
                                            if (context == null
                                                    || state.isDeleted(bucket)
                                                    || record.logOffset()
                                                            >= context.getLogEndOffset()) {
                                                return false;
                                            }
                                            return undoComputer.selectRecord(
                                                    record,
                                                    deduplicationStore,
                                                    selectedKeys.computeIfAbsent(
                                                            bucket, ignored -> new HashMap<>()));
                                        });
            } else {
                records = scanner.poll(Duration.ofMillis(POLL_TIMEOUT_MS));
            }
            state.checkAsyncException();

            if (!records.hasProgress()) {
                checkDeletedPartitions(active.keySet(), contexts, state);
                unsubscribeDeletedBuckets(active, state);
                // Check if we've exceeded the maximum total wait time
                long elapsedMs = System.currentTimeMillis() - startTimeMs;
                if (elapsedMs >= maxTotalWaitTimeMs && !active.isEmpty()) {
                    throw new RuntimeException(
                            String.format(
                                    "Undo recovery timed out: unable to read all changelog records after "
                                            + "%.1f minutes of waiting. %d bucket(s) still incomplete. "
                                            + "The job will restart and retry the recovery.",
                                    elapsedMs / 60000.0, active.size()));
                }

                LOG.debug("Empty poll (total elapsed: {}ms)", elapsedMs);
            }

            // Process records before applying the post-poll progress. A poll may consume the
            // complete recovery range while returning its final records.
            Iterator<BucketRecoveryContext> activeIterator = active.values().iterator();
            while (activeIterator.hasNext()) {
                BucketRecoveryContext ctx = activeIterator.next();
                List<ScanRecord> bucketRecords = records.records(ctx.getBucket());
                if (!bucketRecords.isEmpty()) {
                    processRecords(ctx, bucketRecords, deduplicationStore, state);
                }
                Long consumedUpToOffset = records.consumedUpToOffset(ctx.getBucket());
                if (consumedUpToOffset != null) {
                    ctx.updateScanPosition(consumedUpToOffset);
                }
                if (ctx.isComplete() || state.isDeleted(ctx.getBucket())) {
                    unsubscribeBucket(ctx.getBucket());
                    activeIterator.remove();
                }
            }
            unsubscribeDeletedBuckets(active, state);

            // Log progress periodically (at the end of each loop iteration)
            long now = System.currentTimeMillis();
            if (now - lastProgressLogTime >= PROGRESS_LOG_INTERVAL_MS) {
                long elapsedMs = now - startTimeMs;
                LOG.info(
                        "Undo recovery waiting for changelog records: {} bucket(s) incomplete, "
                                + "waited {} minutes so far (max: {} minutes)",
                        active.size(),
                        String.format("%.1f", elapsedMs / 60000.0),
                        String.format("%.1f", maxTotalWaitTimeMs / 60000.0));
                lastProgressLogTime = now;
            }
        }

        // Log summary
        if (LOG.isDebugEnabled()) {
            for (BucketRecoveryContext ctx : contexts) {
                LOG.debug(
                        "Bucket {} processed {} returned records, executed {} undo operations",
                        ctx.getBucket(),
                        ctx.getTotalRecordsProcessed(),
                        ctx.getTotalUndoOperations());
            }
        }
    }

    private void unsubscribeDeletedBuckets(
            Map<TableBucket, BucketRecoveryContext> active, RecoveryState state) {
        if (!state.hasDeletedPartitions()) {
            return;
        }
        Iterator<TableBucket> subscribed = active.keySet().iterator();
        while (subscribed.hasNext()) {
            TableBucket bucket = subscribed.next();
            if (state.isDeleted(bucket)) {
                unsubscribeBucket(bucket);
                subscribed.remove();
            }
        }
    }

    private void checkDeletedPartitions(
            Set<TableBucket> active, List<BucketRecoveryContext> contexts, RecoveryState state)
            throws Exception {
        if (livePartitionIdsSupplier == null
                || active.stream().noneMatch(bucket -> bucket.getPartitionId() != null)) {
            return;
        }
        Set<Long> live;
        try {
            live = livePartitionIdsSupplier.get();
        } catch (Exception failure) {
            if (ExceptionUtils.findThrowable(failure, RetriableException.class).isPresent()
                    || ExceptionUtils.findThrowable(failure, TimeoutException.class).isPresent()) {
                LOG.warn(
                        "Failed to list live partitions during undo recovery; retrying on the next empty poll",
                        failure);
                return;
            }
            throw failure;
        }
        for (BucketRecoveryContext context : contexts) {
            Long partitionId = context.getBucket().getPartitionId();
            if (partitionId != null && !live.contains(partitionId)) {
                state.markDeleted(partitionId);
            }
        }
    }

    private void unsubscribeBucket(TableBucket bucket) {
        if (bucket.getPartitionId() != null) {
            scanner.unsubscribe(bucket.getPartitionId(), bucket.getBucket());
        } else {
            scanner.unsubscribe(bucket.getBucket());
        }
    }

    private void processRecords(
            BucketRecoveryContext ctx,
            List<ScanRecord> records,
            UndoRecoveryDeduplicationStore deduplicationStore,
            RecoveryState state)
            throws Exception {
        TableBucket bucket = ctx.getBucket();
        for (ScanRecord record : records) {
            state.checkAsyncException();
            if (state.isDeleted(bucket)) {
                return;
            }
            if (record.logOffset() >= ctx.getLogEndOffset()) {
                continue;
            }
            CompletableFuture<Long> future;
            try {
                future = undoComputer.processRecord(record, deduplicationStore);
            } catch (Exception e) {
                if (bucket.getPartitionId() != null && isPartitionNotExist(e)) {
                    state.markDeleted(bucket.getPartitionId());
                    return;
                }
                throw e;
            }
            if (future != null) {
                ctx.recordUndoOperation();
                state.track(bucket, future);
            }
            ctx.recordProcessed();
        }
    }

    private static boolean isPartitionNotExist(Throwable failure) {
        return ExceptionUtils.findThrowable(failure, PartitionNotExistException.class).isPresent();
    }

    /** Tracks callback completion independently of the client's flush bookkeeping. */
    private static final class RecoveryState {
        private final Set<Long> deletedPartitions = ConcurrentHashMap.newKeySet();
        private final Map<TableBucket, Long> recoveredOffsets;
        private long pendingCallbacks;
        private volatile Throwable asyncWriterException;

        private RecoveryState(Map<TableBucket, Long> recoveredOffsets) {
            this.recoveredOffsets = recoveredOffsets;
        }

        private boolean hasDeletedPartitions() {
            return !deletedPartitions.isEmpty();
        }

        private boolean isDeleted(TableBucket bucket) {
            return bucket.getPartitionId() != null
                    && deletedPartitions.contains(bucket.getPartitionId());
        }

        private void markDeleted(long partitionId) {
            if (deletedPartitions.add(partitionId)) {
                LOG.info("Skipping deleted partition {} during undo recovery", partitionId);
            }
        }

        private void track(TableBucket bucket, CompletableFuture<Long> future) {
            synchronized (this) {
                pendingCallbacks++;
            }
            future.whenComplete((offset, failure) -> complete(bucket, offset, failure));
        }

        private synchronized void complete(TableBucket bucket, Long offset, Throwable failure) {
            if (failure == null) {
                recoveredOffsets.merge(bucket, offset, Math::max);
            } else if (bucket.getPartitionId() != null && isPartitionNotExist(failure)) {
                markDeleted(bucket.getPartitionId());
            } else if (asyncWriterException == null) {
                asyncWriterException = ExceptionUtils.stripCompletionException(failure);
            }
            if (--pendingCallbacks == 0) {
                notifyAll();
            }
        }

        private synchronized void awaitCallbacks() throws InterruptedException {
            // Fatal writer cleanup can remove a batch before its result callbacks finish.
            while (pendingCallbacks != 0) {
                wait();
            }
        }

        private void checkAsyncException() throws ExecutionException {
            Throwable failure = asyncWriterException;
            if (failure != null) {
                throw new ExecutionException(failure);
            }
        }
    }
}
