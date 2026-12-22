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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.MemorySegmentPool;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.bytesview.BytesView;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The abstract write batch contains write callback object to wait write request feedback. */
@Internal
public abstract class WriteBatch {
    private static final Logger LOG = LoggerFactory.getLogger(WriteBatch.class);

    private static final ThreadLocal<Boolean> IN_CALLBACK = ThreadLocal.withInitial(() -> false);

    private final long createdMs;
    private final PhysicalTablePath physicalTablePath;
    private final RequestFuture requestFuture;
    private final long tableId;
    private final int schemaId;
    private final WriteFormat writeFormat;
    private final int bucketId;

    // The bucket count used to calculate this batch's bucketId; carried into the request so the
    // TabletServer can validate it against the actual count (INVALID_BUCKET_ROUTING on mismatch).
    private int bucketCount;

    protected final List<WriteCallback> callbacks = new ArrayList<>();
    private final AtomicReference<FinalState> finalState = new AtomicReference<>(null);
    private final AtomicInteger attempts = new AtomicInteger(0);
    // Whether this batch targets the historical partition. When true, the original partition name
    // is derived from physicalTablePath.
    private volatile boolean isHistoricalPartition;

    protected boolean reopened;
    protected int recordCount;
    private long drainedMs;
    // Snapshot of the bucket's lastAckedBatchSequence taken when this attempt was sent, used to
    // tell a stale/reordered OutOfOrderSequence response (state advanced while in flight) apart
    // from a genuine one (no progress since send).
    private int lastAckedSequenceAtSend = IdempotenceBucketEntry.NO_LAST_ACKED_BATCH_SEQUENCE;

    private volatile boolean deliveryUncertain;

    // The bucket whose idempotence state assigned this batch's current sequence. Routing can map
    // the same physical path to another bucket later, e.g. after a partition is re-created.
    @Nullable private volatile TableBucket sequencedBucket;

    public WriteBatch(
            long tableId,
            int bucketId,
            int bucketCount,
            PhysicalTablePath physicalTablePath,
            int schemaId,
            WriteFormat writeFormat,
            boolean isHistoricalPartition,
            long createdMs) {
        this.physicalTablePath = physicalTablePath;
        this.createdMs = createdMs;
        this.tableId = tableId;
        this.schemaId = schemaId;
        this.writeFormat = checkNotNull(writeFormat, "write format must be not null");
        this.isHistoricalPartition = isHistoricalPartition;
        this.bucketId = bucketId;
        this.bucketCount = bucketCount;
        this.requestFuture = new RequestFuture();
        this.recordCount = 0;
    }

    /**
     * Check if the batch is log batch, e.g., ArrowLogBatch or IndexedLogBatch, and should use
     * ProduceLog request. Otherwise, it is a kv batch, and should use PutKv request.
     *
     * @return true if log batch, false if kv batch
     */
    public abstract boolean isLogBatch();

    /**
     * try to append one write record to the record batch.
     *
     * @param writeRecord the record to write
     * @param callback the callback to send back to writer
     * @return true if append success, false if the batch is full or belongs to a different table,
     *     write format or schema.
     */
    public final boolean tryAppend(WriteRecord writeRecord, WriteCallback callback)
            throws Exception {
        checkNotNull(writeRecord, "write record must be not null");
        checkNotNull(callback, "write callback must be not null");
        if (!canAppend(writeRecord)) {
            return false;
        }
        return tryAppendRecord(writeRecord, callback);
    }

    /**
     * Gets the memory segment bytes view of the batch. This includes the latest updated {@link
     * #setWriterState(long, int)} in the bytes view.
     */
    public abstract BytesView build();

    /** close the batch to not append new records. */
    public abstract void close() throws Exception;

    /**
     * check if the batch is closed.
     *
     * @return true if closed, false otherwise
     */
    public abstract boolean isClosed();

    /**
     * Get an estimate of the number of bytes written to the underlying buffer. The returned value
     * is exactly correct if the record set is not compressed or if the batch has been {@link
     * #build()}.
     */
    public abstract int estimatedSizeInBytes();

    /**
     * get pooled memory segments to de-allocate. After produceLog/PutKv acks, the {@link
     * WriteBatch} need to de-allocate the allocated pooled {@link MemorySegment}s back to {@link
     * MemorySegmentPool} for reusing.
     *
     * @return the pooled memory segment this batch allocated
     */
    public abstract List<MemorySegment> pooledMemorySegments();

    public abstract void setWriterState(long writerId, int batchSequence);

    public abstract long writerId();

    public abstract int batchSequence();

    public abstract void abortRecordAppends();

    public boolean hasBatchSequence() {
        return batchSequence() != NO_BATCH_SEQUENCE;
    }

    public void resetWriterState(long writerId, int batchSequence) {
        LOG.info(
                "Resetting batch sequence of batch with current batch sequence {} for table path {} to {}",
                batchSequence(),
                physicalTablePath,
                batchSequence);
        reopened = true;
    }

    /** Abort the batch and complete the future and callbacks. */
    public void abort(Exception exception) {
        if (!trySetAborted()) {
            throw new IllegalStateException(
                    "Batch has already been completed in final stata " + finalState.get());
        }

        completeAbort(exception);
    }

    boolean trySetAborted() {
        return finalState.compareAndSet(null, FinalState.ABORTED);
    }

    /** Complete the abort after the caller has atomically changed the final state. */
    void completeAbort(Exception exception) {
        LOG.trace(
                "Abort batch for table path {} with bucket_id {}",
                physicalTablePath,
                bucketId,
                exception);
        completeFutureAndFireCallbacks(null, -1, exception, null);
    }

    public boolean sequenceHasBeenReset() {
        return reopened;
    }

    public void setLastAckedSequenceAtSend(int lastAckedSequenceAtSend) {
        this.lastAckedSequenceAtSend = lastAckedSequenceAtSend;
    }

    public int lastAckedSequenceAtSend() {
        return lastAckedSequenceAtSend;
    }

    public int bucketId() {
        return bucketId;
    }

    public int getBucketCount() {
        return bucketCount;
    }

    /** Updates the routing count of an unsent batch whose bucket ID remains valid. */
    void setBucketCount(int bucketCount) {
        this.bucketCount = bucketCount;
    }

    public long tableId() {
        return tableId;
    }

    int schemaId() {
        return schemaId;
    }

    public PhysicalTablePath physicalTablePath() {
        return physicalTablePath;
    }

    /** Returns whether this batch targets the historical partition. */
    public boolean isHistoricalPartition() {
        return isHistoricalPartition;
    }

    /** Returns the physical partition path used as the write RPC target. */
    public PhysicalTablePath writeTargetPath() {
        return !isHistoricalPartition
                ? physicalTablePath
                : PhysicalTablePath.of(
                        physicalTablePath.getTablePath(), HISTORICAL_PARTITION_VALUE);
    }

    /** Returns the original partition name for a historical write, or null for a normal write. */
    public @Nullable String getOriginalPartitionName() {
        return isHistoricalPartition ? physicalTablePath.getPartitionName() : null;
    }

    /** Marks this batch as targeting the historical partition. */
    void rerouteToHistoricalPartition() {
        checkNotNull(
                physicalTablePath.getPartitionName(),
                "A historical write batch must have an original partition name.");
        isHistoricalPartition = true;
    }

    public RequestFuture getRequestFuture() {
        return requestFuture;
    }

    public long waitedTimeMs(long nowMs) {
        return Math.max(0, nowMs - createdMs);
    }

    public int getRecordCount() {
        return recordCount;
    }

    public long getQueueTimeMs() {
        return drainedMs - createdMs;
    }

    /** Complete the batch successfully (for log batches without offset tracking). */
    public boolean complete() {
        return done(null, -1, null, null);
    }

    /** Complete the batch successfully with bucket and log end offset info (for KV batches). */
    public boolean complete(@Nullable TableBucket bucket, long logEndOffset) {
        return done(bucket, logEndOffset, null, null);
    }

    boolean complete(TableBucket bucket, long logEndOffset, List<WriteRowResult> rowResults) {
        return done(bucket, logEndOffset, null, rowResults);
    }

    /**
     * Complete the batch exceptionally. The provided exception will be used for each record future
     * contained in the batch.
     */
    public boolean completeExceptionally(Exception exception) {
        checkNotNull(exception);
        return done(null, -1, exception, null);
    }

    private void completeFutureAndFireCallbacks(
            @Nullable TableBucket resultBucket,
            long resultLogEndOffset,
            @Nullable Exception exception,
            @Nullable List<WriteRowResult> rowResults) {
        // execute callbacks with result info (for KV batches that track log end offsets)
        // Callbacks may complete other batches on this thread, which must not clear this marker.
        boolean wasInCallback = IN_CALLBACK.get();
        IN_CALLBACK.set(true);
        try {
            for (int index = 0; index < callbacks.size(); index++) {
                try {
                    callbacks
                            .get(index)
                            .onCompletion(
                                    resultBucket,
                                    resultLogEndOffset,
                                    rowResults == null ? null : rowResults.get(index),
                                    exception);
                } catch (Exception e) {
                    LOG.error(
                            "Error executing user-provided callback on message for table path '{}'",
                            physicalTablePath,
                            e);
                }
            }
        } finally {
            if (!wasInCallback) {
                IN_CALLBACK.remove();
            }
        }
        requestFuture.done();
    }

    /** Returns whether the current thread is running the write callbacks of a batch. */
    static boolean isInCallback() {
        return IN_CALLBACK.get();
    }

    void markDeliveryUncertain() {
        deliveryUncertain = true;
    }

    boolean hasUncertainDelivery() {
        return deliveryUncertain;
    }

    void setSequencedBucket(TableBucket sequencedBucket) {
        this.sequencedBucket = sequencedBucket;
    }

    /**
     * Returns the bucket whose idempotence state assigned the current batch sequence, or null if no
     * sequence has been assigned through the idempotence manager.
     */
    @Nullable
    TableBucket sequencedBucket() {
        return sequencedBucket;
    }

    int attempts() {
        return attempts.get();
    }

    void reEnqueued() {
        attempts.getAndIncrement();
    }

    void drained(long nowMs) {
        this.drainedMs = Math.max(drainedMs, nowMs);
    }

    /**
     * Check if the batch has been completed (either successfully or exceptionally).
     *
     * @return `true` if the batch has been completed, `false` otherwise.
     */
    boolean isDone() {
        return finalState.get() != null;
    }

    abstract boolean tryAppendRecord(WriteRecord writeRecord, WriteCallback callback)
            throws Exception;

    private boolean canAppend(WriteRecord writeRecord) {
        // a schema id mismatch is a batch-compatibility boundary like table id and write format:
        // returning false makes the accumulator close this batch and roll a new one carrying the
        // record's schema id, so a single batch never mixes schemas.
        return tableId == writeRecord.getTableInfo().getTableId()
                && writeFormat == writeRecord.getWriteFormat()
                && schemaId == writeRecord.getSchemaId();
    }

    /**
     * Finalize the state of a batch. Final state, once set, is immutable. This function may be
     * called twice when an inflight batch expires before a response from the tablet server is
     * received. The batch's final state is set to FAILED. But it could succeed on the tablet server
     * and second time around batch.done() may try to set SUCCEEDED final state.
     *
     * @param resultBucket the table bucket of the batch written into
     * @param resultLogEndOffset the log end offset after the batch write
     * @param batchException the exception if the batch write failed, null otherwise
     * @return true if this call set the final state, false if the final state was already set
     */
    private boolean done(
            @Nullable TableBucket resultBucket,
            long resultLogEndOffset,
            @Nullable Exception batchException,
            @Nullable List<WriteRowResult> rowResults) {
        final FinalState tryFinalState =
                (batchException == null) ? FinalState.SUCCEEDED : FinalState.FAILED;
        if (tryFinalState == FinalState.SUCCEEDED) {
            LOG.trace("Successfully produced messages to {}.", physicalTablePath);
        } else {
            LOG.trace("Failed to produce messages to {}.", physicalTablePath, batchException);
        }

        if (finalState.compareAndSet(null, tryFinalState)) {
            completeFutureAndFireCallbacks(
                    resultBucket, resultLogEndOffset, batchException, rowResults);
            return true;
        }

        if (this.finalState.get() != FinalState.SUCCEEDED) {
            if (tryFinalState == FinalState.SUCCEEDED) {
                // Log if a previously unsuccessful batch succeeded later on.
                LOG.debug(
                        "ProduceLogResponse returned {} for {} after batch has already been {}.",
                        tryFinalState,
                        physicalTablePath,
                        finalState.get());
            } else {
                // FAILED --> FAILED transitions are ignored.
                LOG.debug(
                        "Ignore state transition {} -> {} for batch.",
                        this.finalState.get(),
                        tryFinalState);
            }
        } else {
            // A SUCCESSFUL batch must not attempt another state change.
            throw new IllegalStateException(
                    "A "
                            + this.finalState.get()
                            + " batch must not attempt another state change to "
                            + tryFinalState);
        }
        return false;
    }

    private enum FinalState {
        FAILED,
        SUCCEEDED,
        ABORTED
    }

    /** The future for this batch. */
    public static class RequestFuture {
        private final CountDownLatch latch = new CountDownLatch(1);

        /** Mark this request as complete and unblock any threads waiting on its completion. */
        public void done() {
            latch.countDown();
        }

        /** Await the completion of this request. */
        public void await() throws InterruptedException {
            latch.await();
        }
    }
}
