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
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.ScannerMetricGroup;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.AssignmentChangeEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.BackgroundEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.BucketsLostEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.ErrorEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.TableInvalidatedEvent;
import org.apache.fluss.client.table.scanner.log.internals.ConsumerGroupClient;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.ConsumerOffsetReset;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.exception.InvalidConsumerGroupIdException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.exception.WakeupException;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.SystemClock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.utils.ExceptionUtils.rethrow;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Base class that centralizes the shared poll loop, lightweight single-thread guard, wakeup and
 * close lifecycle for log scanners. Concrete scanners supply the result type {@code R} and an
 * enrichment step from raw {@link ScanRecords} to that type.
 *
 * <p>This class is NOT thread-safe. The lightweight guard only detects accidental concurrent use
 * and throws {@link ConcurrentModificationException}; it does not serialize callers.
 */
@Internal
abstract class AbstractLogScanner<R> implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractLogScanner.class);

    private static final long NO_CURRENT_THREAD = -1L;
    private static final long ASSIGNMENT_RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final String MIXED_MODES_MESSAGE =
            "Cannot mix manual subscribe(...) and managed consume(...). "
                    + "Unsubscribe all manual buckets or call stopConsume() before switching modes.";

    protected final String name;
    protected final LogScannerStatus logScannerStatus;
    protected final LogFetcher logFetcher;
    protected final ScannerMetricGroup scannerMetricGroup;
    @Nullable private final ConsumerGroupClient consumerGroupClient;
    private final long defaultApiTimeoutMs;
    private final ConsumerOffsetReset offsetResetPolicy;
    private final Configuration conf;
    private final MetadataUpdater metadataUpdater;
    @Nullable private volatile ConsumerGroupHeartbeatClient heartbeat;
    private boolean groupMetricsRegistered;
    @Nullable private ConsumerRebalanceListener listener;
    @Nullable private AssignmentChangeEvent pendingAssignment;
    private long reconcileStartNanos;
    private long retryAssignmentAtNanos;
    private Set<TablePath> subscription = Collections.emptySet();
    private boolean inCallback;

    private enum Mode {
        NONE,
        MANUAL,
        GROUP_MANAGED
    }

    private volatile boolean closed = false;

    // currentThread holds the threadId of the current thread accessing the scanner
    // and is used to prevent multithreaded access.
    private final AtomicLong currentThread = new AtomicLong(NO_CURRENT_THREAD);
    // refCount is used to allow reentrant access by the thread that has acquired currentThread.
    private final AtomicInteger refCount = new AtomicInteger(0);

    protected AbstractLogScanner(
            String name,
            LogScannerStatus logScannerStatus,
            LogFetcher logFetcher,
            ScannerMetricGroup scannerMetricGroup,
            Configuration conf,
            MetadataUpdater metadataUpdater) {
        this.name = name;
        this.logScannerStatus = logScannerStatus;
        this.logFetcher = logFetcher;
        this.scannerMetricGroup = scannerMetricGroup;
        this.conf = conf;
        this.metadataUpdater = metadataUpdater;
        try {
            this.scannerMetricGroup.registerRecordsLagGauge(logScannerStatus::recordsLag);
            this.defaultApiTimeoutMs = conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis();
            this.offsetResetPolicy = conf.get(ConfigOptions.CLIENT_CONSUMER_AUTO_OFFSET_RESET);
            this.consumerGroupClient =
                    createConsumerGroupClient(conf, metadataUpdater, logScannerStatus);
        } catch (Throwable t) {
            closeFetcherAndMetrics();
            throw t;
        }
    }

    @Nullable
    private static ConsumerGroupClient createConsumerGroupClient(
            Configuration conf,
            MetadataUpdater metadataUpdater,
            LogScannerStatus logScannerStatus) {
        if (conf.getString(ConfigOptions.CLIENT_CONSUMER_GROUP_ID) != null) {
            return new ConsumerGroupClient(conf, metadataUpdater, logScannerStatus);
        }
        if (conf.getBoolean(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED)
                && conf.containsKey(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED.key())) {
            throw new InvalidConfigException(
                    ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED.key()
                            + " cannot be true without "
                            + ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key());
        }
        return null;
    }

    /**
     * Template poll loop shared by all concrete scanners.
     *
     * <ul>
     *   <li>If {@link #pollForFetches()} returns a batch with scanner progress, {@link
     *       #toResult(ScanRecords)} is invoked to produce the concrete result type.
     *   <li>If the batch has no progress, we wait on {@link LogFetcher#awaitNotEmpty(long)} until
     *       either data arrives, the timeout elapses, or {@link #wakeup()} is called.
     *   <li>Any empty/timeout/wakeup path returns {@link #emptyResult()}.
     * </ul>
     */
    public final R poll(Duration timeout) {
        acquireAndEnsureOpen();
        try {
            long startNanos = System.nanoTime();
            long timeoutNanos = timeout.toNanos();
            if (!startPoll(startNanos, timeoutNanos)) {
                return emptyResult();
            }
            do {
                prepareFetch();
                ScanRecords scanRecords = pollForFetches();
                if (!scanRecords.hasProgress()) {
                    try {
                        if (!awaitFetch(startNanos + timeoutNanos)) {
                            // no data in buffer within the timeout
                            return emptyResult();
                        }
                    } catch (WakeupException e) {
                        // wakeup() was called, return empty
                        return emptyResult();
                    }
                } else {
                    // before returning the fetched records, send off the next round of fetches
                    // to enable pipelining while the user is handling the current batch.
                    logFetcher.sendFetches();
                    return toResult(scanRecords);
                }
            } while (System.nanoTime() - startNanos < timeoutNanos);

            return emptyResult();
        } finally {
            release();
            scannerMetricGroup.recordPollEnd(System.currentTimeMillis());
        }
    }

    final boolean startPoll(long startNanos, long timeoutNanos) {
        checkState(!inCallback, "Cannot poll from a rebalance callback.");
        scannerMetricGroup.recordPollStart(System.currentTimeMillis());
        if (heartbeat != null) {
            heartbeat.recordPoll();
            processGroupEvents();
        } else {
            checkState(logScannerStatus.prepareToPoll(), notSubscribedMessage());
            if (!initializeCommittedOffsets(startNanos, timeoutNanos)) {
                return false;
            }
        }
        maybeAutoCommit();
        invokeCompletedOffsetCommitCallbacks();
        return true;
    }

    final void prepareFetch() {
        if (heartbeat != null) {
            processGroupEvents();
            logFetcher.drainCompletions();
        }
        logFetcher.resetPositionsIfNeeded();
    }

    final boolean awaitFetch(long deadlineNanos) {
        // A failed lookup has no outstanding RPC to wake poll. Retry within the caller's budget
        // without delaying data from retained buckets.
        if (pendingAssignment != null
                && retryAssignmentAtNanos != 0
                && retryAssignmentAtNanos - deadlineNanos < 0) {
            logFetcher.awaitNotEmpty(retryAssignmentAtNanos);
            return true;
        }
        return logFetcher.awaitNotEmpty(deadlineNanos);
    }

    private ScanRecords pollForFetches() {
        ScanRecords scanRecords = logFetcher.collectFetch();
        if (scanRecords.hasProgress()) {
            return scanRecords;
        }

        // send any new fetches (won't resend pending fetches).
        logFetcher.sendFetches();

        return logFetcher.collectFetch();
    }

    /** The empty sentinel for the concrete result type. */
    protected abstract R emptyResult();

    /** Convert a non-empty batch of {@link ScanRecords} into the concrete result type. */
    protected abstract R toResult(ScanRecords scanRecords);

    /** Error message for {@link IllegalStateException} when no buckets are subscribed. */
    protected abstract String notSubscribedMessage();

    public final void wakeup() {
        logFetcher.wakeup();
    }

    // A managed subscription stays active even when the group has assigned no buckets.
    private Mode mode() {
        if (heartbeat != null) {
            return Mode.GROUP_MANAGED;
        }
        return logScannerStatus.assignedBucketCount() == 0 ? Mode.NONE : Mode.MANUAL;
    }

    final void requireManualMode() {
        checkState(mode() != Mode.GROUP_MANAGED, MIXED_MODES_MESSAGE);
    }

    final void unsubscribeBucket(TableBucket bucket) {
        Set<TableBucket> removed = Collections.singleton(bucket);
        logScannerStatus.unassignScanBuckets(removed);
        onBucketRemoved(bucket);
        if (mode() == Mode.NONE) {
            // A later group assignment may include the same buckets at different positions.
            logFetcher.discardFetches(removed);
            if (consumerGroupClient != null) {
                consumerGroupClient.discardPendingOffsetFetch();
            }
        }
    }

    final void consume(
            Collection<TablePath> tables,
            @Nullable Long boundTableId,
            @Nullable ConsumerRebalanceListener listener) {
        acquireAndEnsureOpen();
        try {
            checkState(!inCallback, "Cannot call consume(...) from a rebalance callback.");
            checkState(mode() != Mode.MANUAL, MIXED_MODES_MESSAGE);
            requireConsumerGroup();
            GroupId.of(conf.get(ConfigOptions.CLIENT_CONSUMER_GROUP_ID));
            Set<TablePath> snapshot = new HashSet<>(checkNotNull(tables));
            checkArgument(
                    !snapshot.contains(null), "Tables passed to consume(...) cannot contain null.");
            if (snapshot.isEmpty()) {
                stopConsume();
                return;
            }
            if (heartbeat == null) {
                heartbeat =
                        new ConsumerGroupHeartbeatClient(
                                conf,
                                consumerGroupClient,
                                scannerMetricGroup,
                                logFetcher::signalRebalance,
                                SystemClock.getInstance(),
                                boundTableId);
                consumerGroupClient.setOffsetFetchSignal(logFetcher::signalRebalance);
                logFetcher.enableManagedSubscription();
                if (!groupMetricsRegistered) {
                    scannerMetricGroup.registerConsumerGroupMetrics(
                            () -> heartbeat == null ? 0 : logScannerStatus.assignedBucketCount());
                    groupMetricsRegistered = true;
                }
            }
            this.listener = listener;
            subscription = Collections.unmodifiableSet(snapshot);
            heartbeat.consume(subscription);
        } finally {
            release();
        }
    }

    final Set<TablePath> subscribedTables() {
        acquireAndEnsureOpen();
        try {
            return subscription;
        } finally {
            release();
        }
    }

    /** Returns a stable snapshot, including buckets awaiting an offset reset. */
    public final Set<TableBucket> assignment() {
        acquireAndEnsureOpen();
        try {
            return Collections.unmodifiableSet(logScannerStatus.assignment());
        } finally {
            release();
        }
    }

    /** Resolves outstanding committed or sentinel positions without consuming records. */
    public final long position(TableBucket bucket) {
        acquireAndEnsureOpen();
        try {
            requireAssigned(bucket);
            if (logScannerStatus.awaitingCommittedOffset(bucket)) {
                Set<TableBucket> missing = logScannerStatus.missingCommittedOffsets();
                logScannerStatus.resolveCommittedOffsets(committed(missing), offsetResetPolicy);
            }
            Long offset = logScannerStatus.getBucketOffset(bucket);
            if (offset != null && offset >= 0) {
                return offset;
            }
            OffsetSpec spec =
                    offset == null ? new OffsetSpec.LatestSpec() : new OffsetSpec.EarliestSpec();
            Map<TableBucket, Long> resolved =
                    logFetcher.listOffsets(
                            Collections.singleton(bucket), spec, defaultApiTimeoutMs);
            logFetcher.seek(resolved);
            return resolved.get(bucket);
        } finally {
            release();
        }
    }

    /** Fetches the group's stored offsets with the configured request timeout. */
    public final Map<TableBucket, OffsetMetadata> committed(Set<TableBucket> buckets) {
        return committed(buckets, Duration.ofMillis(defaultApiTimeoutMs));
    }

    /** Fetches stored offsets independently of this scanner's assignment. */
    public final Map<TableBucket, OffsetMetadata> committed(
            Set<TableBucket> buckets, Duration timeout) {
        acquireAndEnsureOpen();
        try {
            requireConsumerGroup();
            checkArgument(!timeout.isNegative(), "Timeout must not be negative.");
            Map<TableBucket, OffsetMetadata> offsets =
                    consumerGroupClient.fetchCommittedOffsets(
                            new HashSet<>(buckets), timeout.toMillis());
            if (offsets == null) {
                throw new TimeoutException("Timed out fetching committed offsets");
            }
            return offsets;
        } finally {
            release();
        }
    }

    /** Discards buffered data for this bucket and starts its next fetch at the supplied offset. */
    public final void seek(TableBucket bucket, long offset) {
        acquireAndEnsureOpen();
        try {
            requireAssigned(bucket);
            checkArgument(offset >= 0, "Offset must not be negative.");
            logFetcher.seek(Collections.singletonMap(bucket, offset));
        } finally {
            release();
        }
    }

    /** Seeks selected buckets to the log start. */
    public final void seekToBeginning(Collection<TableBucket> buckets) {
        seekToBoundary(buckets, new OffsetSpec.EarliestSpec());
    }

    /** Seeks selected buckets to the log end. */
    public final void seekToEnd(Collection<TableBucket> buckets) {
        seekToBoundary(buckets, new OffsetSpec.LatestSpec());
    }

    private void seekToBoundary(Collection<TableBucket> buckets, OffsetSpec spec) {
        acquireAndEnsureOpen();
        try {
            Set<TableBucket> selected =
                    buckets.isEmpty() ? logScannerStatus.assignment() : new HashSet<>(buckets);
            selected.forEach(this::requireAssigned);
            logFetcher.seek(logFetcher.listOffsets(selected, spec, defaultApiTimeoutMs));
        } finally {
            release();
        }
    }

    private void requireAssigned(TableBucket bucket) {
        checkState(logScannerStatus.isAssigned(bucket), "Bucket %s is not assigned.", bucket);
    }

    /** Stops managed consumption after the final commit and rebalance callback. */
    public final void stopConsume() {
        acquireAndEnsureOpen();
        try {
            checkState(!inCallback, "Cannot call stopConsume() from a rebalance callback.");
            checkState(mode() != Mode.MANUAL, MIXED_MODES_MESSAGE);
            if (heartbeat != null) {
                leaveGroup(false);
            }
        } finally {
            release();
        }
    }

    private void leaveGroup(boolean lost) {
        Set<TableBucket> owned = logScannerStatus.assignment();
        try {
            if (!owned.isEmpty()) {
                releaseBuckets(owned, lost || consumerGroupClient.isUnjoined(), true);
            }
        } finally {
            heartbeat.close();
            heartbeat = null;
            consumerGroupClient.setOffsetFetchSignal(null);
            consumerGroupClient.discardPendingOffsetFetch();
            subscription = Collections.emptySet();
            listener = null;
            pendingAssignment = null;
            logFetcher.disableManagedSubscription();
        }
    }

    private void processGroupEvents() {
        BackgroundEvent event;
        while ((event = heartbeat.pollEvent()) != null) {
            if (event instanceof AssignmentChangeEvent) {
                consumerGroupClient.discardPendingOffsetFetch();
                pendingAssignment = (AssignmentChangeEvent) event;
                reconcileStartNanos = System.nanoTime();
                retryAssignmentAtNanos = 0;
            } else if (event instanceof BucketsLostEvent) {
                BucketsLostEvent lost = (BucketsLostEvent) event;
                LOG.warn("Lost consumer group assignment for {}", name, lost.reason);
                pendingAssignment = null;
                consumerGroupClient.discardPendingOffsetFetch();
                try {
                    releaseBuckets(logScannerStatus.assignment(), true, true);
                } finally {
                    if (lost.recoverable && !subscription.isEmpty()) {
                        heartbeat.recordPoll();
                        heartbeat.consume(subscription);
                    }
                }
            } else if (event instanceof TableInvalidatedEvent) {
                TablePath path = ((TableInvalidatedEvent) event).tablePath;
                leaveGroup(true);
                throw new InvalidTableException(
                        "Bound table " + path + " was dropped or recreated.");
            } else if (event instanceof ErrorEvent) {
                Throwable error = ((ErrorEvent) event).error;
                leaveGroup(true);
                rethrow(error);
            }
        }
        if (pendingAssignment != null
                && (retryAssignmentAtNanos == 0
                        || System.nanoTime() - retryAssignmentAtNanos >= 0)) {
            retryAssignmentAtNanos = 0;
            reconcile(pendingAssignment);
        }
    }

    private void reconcile(AssignmentChangeEvent change) {
        Set<TableBucket> revoked = logScannerStatus.assignment();
        Set<TableBucket> added = new HashSet<>(change.targetBuckets);
        added.removeAll(revoked);
        revoked.removeAll(change.targetBuckets);
        if (!revoked.isEmpty()) {
            releaseBuckets(revoked, false, false);
            heartbeat.reconciled(change, logScannerStatus.assignment());
        }
        if (!added.isEmpty()) {
            // Never block a retained bucket on a new bucket's offset lookup. Completion signals
            // the poll loop, which can continue draining retained data in the meantime.
            Map<TableBucket, OffsetMetadata> offsets =
                    consumerGroupClient.fetchCommittedOffsets(added, 0);
            if (offsets == null) {
                if (!consumerGroupClient.hasPendingOffsetFetch()) {
                    retryAssignmentAtNanos = System.nanoTime() + ASSIGNMENT_RETRY_NANOS;
                }
                return;
            }
            if (offsetResetPolicy == ConsumerOffsetReset.NONE
                    && !offsets.keySet().containsAll(added)) {
                added.removeAll(offsets.keySet());
                throw new IllegalStateException(
                        "No committed offset for table buckets and the reset policy is none: "
                                + added);
            }
            try {
                if (!registerAssignment(added, change.tablePathsByTableId)) {
                    retryAssignmentAtNanos = System.nanoTime() + ASSIGNMENT_RETRY_NANOS;
                    return;
                }
            } catch (TableNotExistException | PartitionNotExistException stale) {
                // A topology change can overtake this heartbeat. Await the next assignment.
                LOG.debug("Assignment no longer available for {}", name, stale);
                retryAssignmentAtNanos = System.nanoTime() + ASSIGNMENT_RETRY_NANOS;
                return;
            }
            added.forEach(logScannerStatus::assignFromCommittedOffset);
            logScannerStatus.resolveCommittedOffsets(offsets, offsetResetPolicy);
        }
        pendingAssignment = null;
        try {
            if (listener != null && !added.isEmpty()) {
                inCallback = true;
                listener.onBucketsAssigned(Collections.unmodifiableSet(added));
            }
        } finally {
            inCallback = false;
            if (revoked.isEmpty() || !added.isEmpty()) {
                heartbeat.reconciled(change, logScannerStatus.assignment());
            }
            scannerMetricGroup.recordReconcile(System.nanoTime() - reconcileStartNanos);
        }
    }

    boolean registerAssignment(Set<TableBucket> added, Map<Long, TablePath> paths) {
        Map<Long, Set<Long>> partitions = new HashMap<>();
        for (TableBucket bucket : added) {
            Set<Long> ids =
                    partitions.computeIfAbsent(bucket.getTableId(), ignored -> new HashSet<>());
            if (bucket.getPartitionId() != null) {
                ids.add(bucket.getPartitionId());
            }
        }
        for (Map.Entry<Long, Set<Long>> entry : partitions.entrySet()) {
            TablePath path = paths.get(entry.getKey());
            if (!entry.getKey()
                    .equals(metadataUpdater.getCluster().getTableId(path).orElse(null))) {
                metadataUpdater.updateTableOrPartitionMetadata(path, null);
            }
            if (!entry.getValue().isEmpty()) {
                metadataUpdater.checkAndUpdatePartitionMetadata(path, entry.getValue());
            }
        }
        return true;
    }

    private void releaseBuckets(Set<TableBucket> buckets, boolean lost, boolean leaving) {
        if (buckets.isEmpty()) {
            return;
        }
        logFetcher.discardFetches(buckets);
        boolean committed = false;
        try {
            if (heartbeat != null
                    && !lost
                    && conf.get(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED)) {
                Map<TableBucket, OffsetMetadata> offsets = logScannerStatus.allConsumed();
                offsets.keySet().retainAll(buckets);
                commitSyncSnapshot(offsets, Duration.ofMillis(defaultApiTimeoutMs));
            }
            committed = true;
            if (listener != null) {
                inCallback = true;
                if (lost) {
                    listener.onBucketsLost(Collections.unmodifiableSet(buckets));
                } else {
                    listener.onBucketsRevoked(Collections.unmodifiableSet(buckets));
                }
            }
        } finally {
            inCallback = false;
            if (committed || leaving) {
                logScannerStatus.unassignScanBuckets(buckets);
                buckets.forEach(this::onBucketRemoved);
            }
            if (leaving && heartbeat != null) {
                logFetcher.drainCompletions();
            }
        }
    }

    void onBucketRemoved(TableBucket bucket) {}

    protected final void subscribeFromCommittedOffset(TableBucket tableBucket) {
        requireConsumerGroup();
        logScannerStatus.assignFromCommittedOffset(tableBucket);
    }

    /**
     * Initializes pending fetch positions using committed offsets and the configured reset policy.
     * Latest resets are dispatched asynchronously by the fetcher.
     *
     * @param startNanos the value of {@link System#nanoTime()} when the current poll started
     * @param timeoutNanos the total timeout for the current poll, in nanoseconds
     * @return {@code true} if no committed offsets were needed or their lookup finished with time
     *     left to fetch. Returns {@code false} if the lookup exhausted the poll timeout.
     */
    protected final boolean initializeCommittedOffsets(long startNanos, long timeoutNanos) {
        if (consumerGroupClient == null) {
            return true;
        }
        Set<TableBucket> missing = logScannerStatus.missingCommittedOffsets();
        if (missing.isEmpty()) {
            return true;
        }

        long remainingNanos = timeoutNanos - (System.nanoTime() - startNanos);
        Map<TableBucket, OffsetMetadata> committed =
                consumerGroupClient.fetchCommittedOffsets(
                        missing, Math.max(0L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
        if (committed == null) {
            return false;
        }
        logScannerStatus.resolveCommittedOffsets(committed, offsetResetPolicy);

        // Avoid starting a new fetch if offset resolution has already used the poll budget.
        return System.nanoTime() - startNanos < timeoutNanos;
    }

    protected final void maybeAutoCommit() {
        if (consumerGroupClient != null) {
            consumerGroupClient.maybeAutoCommitOffsetsAsync();
        }
    }

    public final void commitSync() {
        commitSync(Duration.ofMillis(defaultApiTimeoutMs));
    }

    public final void commitSync(Duration timeout) {
        acquireAndEnsureOpen();
        try {
            requireConsumerGroup();
            invokeCompletedOffsetCommitCallbacks();
            commitSyncSnapshot(logScannerStatus.allConsumed(), timeout);
        } finally {
            release();
        }
    }

    public final void commitSync(Map<TableBucket, OffsetMetadata> offsets) {
        commitSync(offsets, Duration.ofMillis(defaultApiTimeoutMs));
    }

    public final void commitSync(Map<TableBucket, OffsetMetadata> offsets, Duration timeout) {
        acquireAndEnsureOpen();
        try {
            requireConsumerGroup();
            invokeCompletedOffsetCommitCallbacks();
            commitSyncSnapshot(offsets, timeout);
        } finally {
            release();
        }
    }

    private void commitSyncSnapshot(Map<TableBucket, OffsetMetadata> offsets, Duration timeout) {
        if (!consumerGroupClient.commitOffsetsSync(offsets, timeout.toMillis())) {
            throw new TimeoutException(
                    "Timed out after " + timeout.toMillis() + " ms committing offsets");
        }
    }

    public final void commitAsync() {
        commitAsync(this::logAsyncCommitFailure);
    }

    public final void commitAsync(OffsetCommitCallback callback) {
        acquireAndEnsureOpen();
        try {
            requireConsumerGroup();
            invokeCompletedOffsetCommitCallbacks();
            Map<TableBucket, OffsetMetadata> offsets = logScannerStatus.allConsumed();
            consumerGroupClient.commitOffsetsAsync(
                    Collections.unmodifiableMap(offsets),
                    callback == null ? this::logAsyncCommitFailure : callback);
        } finally {
            release();
        }
    }

    public final void commitAsync(
            Map<TableBucket, OffsetMetadata> offsets, OffsetCommitCallback callback) {
        acquireAndEnsureOpen();
        try {
            requireConsumerGroup();
            invokeCompletedOffsetCommitCallbacks();
            consumerGroupClient.commitOffsetsAsync(
                    offsets, callback == null ? this::logAsyncCommitFailure : callback);
        } finally {
            release();
        }
    }

    void invokeCompletedOffsetCommitCallbacks() {
        if (consumerGroupClient != null) {
            consumerGroupClient.invokeCompletedOffsetCommitCallbacks();
        }
    }

    private void logAsyncCommitFailure(Map<TableBucket, OffsetMetadata> offsets, Exception error) {
        if (error != null) {
            LOG.error("Failed to commit consumer offsets for scanner {}", name, error);
        }
    }

    private void requireConsumerGroup() {
        if (consumerGroupClient == null) {
            throw new InvalidConsumerGroupIdException(
                    "Managed consumption and consumer offset operations require "
                            + ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key());
        }
    }

    /**
     * Acquire the light lock and ensure that the scanner hasn't been closed.
     *
     * @throws IllegalStateException if the scanner has been closed
     */
    protected final void acquireAndEnsureOpen() {
        acquire();
        if (closed) {
            release();
            throw new IllegalStateException("This scanner has already been closed.");
        }
    }

    /**
     * Acquire the light lock protecting this scanner from multithreaded access. Instead of blocking
     * when the lock is not available, we throw an exception (multithreaded usage is not supported).
     *
     * @throws ConcurrentModificationException if another thread already has the lock
     */
    private void acquire() {
        final Thread thread = Thread.currentThread();
        final long threadId = thread.getId();
        if (threadId != currentThread.get()
                && !currentThread.compareAndSet(NO_CURRENT_THREAD, threadId)) {
            throw new ConcurrentModificationException(
                    "Scanner is not safe for multithreaded access. "
                            + "currentThread(name: "
                            + thread.getName()
                            + ", id: "
                            + threadId
                            + ")"
                            + " otherThread(id: "
                            + currentThread.get()
                            + ")");
        }
        refCount.incrementAndGet();
    }

    /** Release the light lock protecting the scanner from multithreaded access. */
    protected final void release() {
        if (refCount.decrementAndGet() == 0) {
            currentThread.set(NO_CURRENT_THREAD);
        }
    }

    @Override
    public final void close() {
        acquire();
        try {
            if (!closed) {
                checkState(!inCallback, "Cannot close from a rebalance callback.");
                try {
                    if (heartbeat != null) {
                        leaveGroup(false);
                    }
                } finally {
                    closed = true;
                    try {
                        if (consumerGroupClient != null) {
                            consumerGroupClient.close();
                        }
                    } finally {
                        closeFetcherAndMetrics();
                    }
                }
            }
            LOG.debug("Log scanner: {} has been closed", name);
        } finally {
            release();
        }
    }

    private void closeFetcherAndMetrics() {
        IOUtils.closeQuietly(scannerMetricGroup::close, "scanner metrics");
        IOUtils.closeQuietly(logFetcher, "log fetcher");
    }
}
