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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.adapter.RuntimeContextAdapter;
import org.apache.fluss.flink.sink.state.WriterState;
import org.apache.fluss.flink.sink.state.WriterStateSerializer;
import org.apache.fluss.flink.sink.undo.UndoRecoveryManager.UndoOffsets;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.config.ConfigOptions.CLIENT_IO_TMP_DIR;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * A Flink stream operator that manages undo recovery state using Union List State.
 *
 * <p>This operator ensures correct state redistribution during scale up/down scenarios by using
 * Union List State instead of the default List State. During recovery, each subtask receives a
 * complete copy of all states from all previous subtasks, then uses {@link RecoveryOffsetManager}
 * to determine the recovery strategy.
 *
 * <p>The operator performs the following functions:
 *
 * <ul>
 *   <li>Manages Union List State for bucket offsets
 *   <li>Uses {@link RecoveryOffsetManager} to determine recovery strategy (checkpoint or producer
 *       offsets)
 *   <li>Executes undo recovery during {@code initializeState()} using {@link UndoRecoveryManager}
 *   <li>Receives offset reports from downstream Writer via {@link ProducerOffsetReporter}
 *   <li>Refreshes idle buckets from committed high watermarks between checkpoints
 *   <li>Snapshots state during checkpoints
 *   <li>Cleans up producer offsets after first checkpoint (Task0 only)
 *   <li>Passes through input elements unchanged
 * </ul>
 *
 * <p><b>Recovery Strategy:</b> The operator uses {@link
 * RecoveryOffsetManager#determineRecoveryStrategy} to decide whether to use checkpoint state or
 * producer offsets for recovery. This handles both normal checkpoint recovery and pre-checkpoint
 * failure scenarios.
 *
 * @param <IN> The type of input elements
 * @see ProducerOffsetReporter
 * @see RecoveryOffsetManager
 */
@Internal
public class UndoRecoveryOperator<IN> extends AbstractStreamOperator<IN>
        implements OneInputStreamOperator<IN, IN>, BoundedOneInput, ProducerOffsetReporter {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(UndoRecoveryOperator.class);

    /** State descriptor name for the Union List State. */
    private static final String UNDO_RECOVERY_STATE_NAME = "undo_recovery_state";

    // ==================== Configuration Fields ====================

    /** The table path for the Fluss table. */
    private final TablePath tablePath;

    /** The Fluss configuration. */
    private final Configuration flussConfig;

    /** The row type of the table. */
    private final RowType tableRowType;

    /** Target column indexes for partial update (null for full row). */
    @Nullable private final int[] targetColumnIndexes;

    /** The number of buckets in the table. */
    private final int numBuckets;

    /** Whether the table is partitioned. */
    private final boolean isPartitioned;

    /**
     * The producer ID used for producer offset snapshot management.
     *
     * <p>This is used by {@link RecoveryOffsetManager} to register and retrieve producer offsets
     * for pre-checkpoint failure recovery. If null at construction time, it will be resolved to the
     * Flink job ID during initialization.
     */
    @Nullable private final String configuredProducerId;

    /**
     * The resolved producer ID (either configured or defaulted to Flink job ID).
     *
     * <p>This is set during {@link #initializeState} and used for all producer offset operations.
     */
    private transient String resolvedProducerId;

    /** The polling interval in milliseconds for producer offsets synchronization. */
    private final long producerOffsetsPollIntervalMs;

    /** The maximum total time in milliseconds to poll for producer offsets before giving up. */
    private final long maxPollTimeoutMs;

    /**
     * The reporter key used to register/remove this operator in the static delegate registry.
     *
     * <p>This key combines the reporter group ID from {@link UndoRecoveryOperatorFactory} with this
     * operator's runtime subtask index. It is used by {@link #close()} to remove this operator from
     * the registry only while this operator still owns the registration.
     */
    private final String reporterKey;

    // ==================== State Fields ====================

    /** Union List State for storing bucket offsets across checkpoints. */
    private transient ListState<WriterState> undoStateList;

    /** Table ID whose complete baseline is held in {@link #bucketOffsets}. */
    @Nullable private transient Long resolvedTableId;

    /**
     * Per-bucket baseline for the next checkpoint. Write callbacks and idle refreshes both use
     * {@link #reportOffset(TableBucket, long)} to merge progress atomically. Each snapshot copies
     * the map before this subtask can submit post-barrier writes.
     */
    private transient ConcurrentHashMap<TableBucket, Long> bucketOffsets;

    @Nullable private transient ScheduledExecutorService refreshExecutor;

    // Confined to the refresh worker. The first observation only starts the idle interval.
    private transient Map<TableBucket, Long> previousOffsets;

    /** Flag indicating whether the producer offsets have been deleted after first checkpoint. */
    private transient boolean producerOffsetsDeleted;

    /**
     * Flag indicating whether this operator was restored from a checkpoint.
     *
     * <p>This is used to determine whether to delete producer offsets after the first checkpoint.
     * Producer offsets should only be deleted when we're recovering from a checkpoint, not when
     * starting fresh. This ensures that if the job fails before the first checkpoint, the producer
     * offsets are still available for recovery on the next restart.
     */
    private transient boolean restoredFromCheckpoint;

    /** The subtask index of this operator instance. */
    private transient int subtaskIndex;

    /** The total parallelism of this operator. */
    private transient int parallelism;

    // ==================== Fluss Connection Fields ====================

    /** Fluss connection, lazily initialized only when undo recovery is needed. */
    @Nullable private transient Connection connection;

    /** Fluss table, lazily initialized only when undo recovery is needed. */
    @Nullable private transient Table table;

    // ==================== Constructor ====================

    /**
     * Creates a new UndoRecoveryOperator with StreamOperatorParameters.
     *
     * <p>This constructor is used by {@link UndoRecoveryOperatorFactory} to create the operator
     * instance. It calls {@link #setup} internally to properly initialize the operator with Flink's
     * runtime context.
     *
     * @param parameters the stream operator parameters from Flink runtime
     * @param tablePath the table path for the Fluss table
     * @param flussConfig the Fluss configuration
     * @param tableRowType the row type of the table
     * @param targetColumnIndexes target column indexes for partial update (null for full row)
     * @param numBuckets the number of buckets in the table
     * @param isPartitioned whether the table is partitioned
     * @param producerId the producer ID for producer offset management (null to use Flink job ID)
     * @param producerOffsetsPollIntervalMs the polling interval for producer offsets
     * @param maxPollTimeoutMs the maximum total time to poll for producer offsets
     * @param reporterGroupId the ID shared by reporter instances created from the same factory
     */
    public UndoRecoveryOperator(
            StreamOperatorParameters<IN> parameters,
            TablePath tablePath,
            Configuration flussConfig,
            RowType tableRowType,
            @Nullable int[] targetColumnIndexes,
            int numBuckets,
            boolean isPartitioned,
            @Nullable String producerId,
            long producerOffsetsPollIntervalMs,
            long maxPollTimeoutMs,
            String reporterGroupId) {
        super();
        this.tablePath = tablePath;
        this.flussConfig = flussConfig;
        this.tableRowType = tableRowType;
        this.targetColumnIndexes = targetColumnIndexes;
        this.numBuckets = numBuckets;
        this.isPartitioned = isPartitioned;
        this.configuredProducerId =
                producerId; // May be null, will be resolved in initializeState()
        this.producerOffsetsPollIntervalMs = producerOffsetsPollIntervalMs;
        this.maxPollTimeoutMs = maxPollTimeoutMs;
        // Call setup internally - this is allowed because we're inside the operator class
        this.setup(
                parameters.getContainingTask(),
                parameters.getStreamConfig(),
                parameters.getOutput());
        this.reporterKey =
                UndoRecoveryOperatorFactory.createReporterKey(
                        reporterGroupId,
                        RuntimeContextAdapter.getIndexOfThisSubtask(getRuntimeContext()));
    }

    // ==================== State Initialization ====================

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);

        // Use RuntimeContextAdapter for Flink version compatibility
        // (getTaskInfo() was added in Flink 1.19, direct methods deprecated in Flink 2.x)
        StreamingRuntimeContext runtimeContext = (StreamingRuntimeContext) getRuntimeContext();
        parallelism = RuntimeContextAdapter.getNumberOfParallelSubtasks(runtimeContext);
        subtaskIndex = RuntimeContextAdapter.getIndexOfThisSubtask(runtimeContext);
        producerOffsetsDeleted = false;
        restoredFromCheckpoint = context.isRestored();
        resolvedTableId = null;

        // Resolve producerId: use configured value or default to Flink job ID
        resolvedProducerId = configuredProducerId;
        if (resolvedProducerId == null) {
            resolvedProducerId = RuntimeContextAdapter.getJobId(getRuntimeContext()).toString();
            LOG.info("Using Flink job ID as producerId: {}", resolvedProducerId);
        }

        LOG.info(
                "Initializing UndoRecoveryOperator for table {} (subtask {}/{}, producerId={})",
                tablePath,
                subtaskIndex,
                parallelism,
                resolvedProducerId);

        // Step 1: Get Union List State
        // Union List State ensures each subtask receives a complete copy of all states during
        // recovery
        undoStateList =
                context.getOperatorStateStore()
                        .getUnionListState(
                                new ListStateDescriptor<>(
                                        UNDO_RECOVERY_STATE_NAME, new WriterStateSerializer()));

        // Step 2: Convert Union List State to Collection for RecoveryOffsetManager
        // Note: context.isRestored() == false means fresh start (no checkpoint exists)
        //       context.isRestored() == true means restored from checkpoint
        Collection<WriterState> recoveredState = null;
        if (context.isRestored()) {
            recoveredState = new ArrayList<>();
            for (WriterState state : undoStateList.get()) {
                recoveredState.add(state);
            }
            LOG.debug(
                    "Restored {} WriterState objects from Union List State for subtask {}",
                    recoveredState.size(),
                    subtaskIndex);
            // Log detailed state content for debugging recovery issues
            for (WriterState state : recoveredState) {
                LOG.debug(
                        "Subtask {} restored WriterState: bucketOffsets={}",
                        subtaskIndex,
                        state.getBucketOffsets());
            }
        }

        // Step 3: Use RecoveryOffsetManager to determine recovery strategy
        // This handles both checkpoint recovery and producer offset recovery
        initializeFlussConnection();
        if (table == null) {
            table = connection.getTable(tablePath);
        }

        TableInfo tableInfo = table.getTableInfo();
        RecoveryOffsetManager offsetManager = createOffsetManager(connection, tableInfo);

        RecoveryOffsetManager.RecoveryDecision decision =
                offsetManager.determineRecoveryStrategy(recoveredState);
        // The recovery decision was built for this table identity and its current live buckets.
        resolvedTableId = tableInfo.getTableId();

        LOG.info("Recovery decision for subtask {}: {}", subtaskIndex, decision);

        // Step 4: Retain the complete positive-offset baseline regardless of whether any bucket
        // currently needs Undo. Missing entries in V2 represent an explicit zero baseline.
        Map<TableBucket, Long> recoveryOffsets = new HashMap<>(decision.getRecoveryOffsets());

        // Step 5: Execute undo recovery if needed.
        if (decision.needsUndoRecovery()) {
            Map<TableBucket, UndoOffsets> undoOffsets = decision.getUndoOffsets();
            LOG.info(
                    "Executing undo recovery for subtask {}: {} buckets",
                    subtaskIndex,
                    undoOffsets.size());
            LOG.debug("Subtask {} undoOffsets details: {}", subtaskIndex, undoOffsets);

            // Recovery writes are durable before their offsets become the next checkpoint baseline.
            // Idle buckets must not keep depending on history that was already compensated.
            recoveryOffsets.putAll(performUndoRecovery(undoOffsets));
        } else {
            LOG.info("No undo recovery needed for subtask {}", subtaskIndex);
        }

        LOG.info(
                "Subtask {} initializing complete baseline with {} positive offsets",
                subtaskIndex,
                recoveryOffsets.size());
        LOG.debug("Subtask {} complete baseline details: {}", subtaskIndex, recoveryOffsets);
        initializeBucketOffsets(recoveryOffsets);

        LOG.info(
                "UndoRecoveryOperator initialized for subtask {} with {} bucket offsets",
                subtaskIndex,
                bucketOffsets.size());
    }

    private RecoveryOffsetManager createOffsetManager(Connection client, TableInfo info) {
        return new RecoveryOffsetManager(
                client.getAdmin(),
                resolvedProducerId,
                subtaskIndex,
                parallelism,
                producerOffsetsPollIntervalMs,
                maxPollTimeoutMs,
                tablePath,
                info);
    }

    @Override
    public void open() throws Exception {
        super.open();
        Duration interval =
                org.apache.flink.configuration.Configuration.fromMap(flussConfig.toMap())
                        .get(FlinkConnectorOptions.SINK_UNDO_OFFSET_REFRESH_INTERVAL);
        if (interval.isZero()) {
            return;
        }
        long delayMs = interval.toMillis();
        checkArgument(delayMs > 0, "Undo offset refresh interval must be zero or at least 1 ms");
        previousOffsets = Collections.emptyMap();
        refreshExecutor =
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("fluss-undo-offset-refresh"));
        refreshExecutor.scheduleWithFixedDelay(
                this::refreshIdleOffsets,
                delayMs / parallelism * subtaskIndex,
                delayMs,
                TimeUnit.MILLISECONDS);
    }

    private void refreshIdleOffsets() {
        // Admin calls can block and the operator's Admin also handles producer offset cleanup.
        try (Connection client = ConnectionFactory.createConnection(flussConfig)) {
            TableInfo info = client.getAdmin().getTableInfo(tablePath).get();
            if (info.getTableId() != resolvedTableId) {
                LOG.warn("Skipping idle offset refresh for recreated table {}", tablePath);
                return;
            }
            // As with write callbacks, merge into this attempt's map only. A snapshot owns its
            // copy, and the task cannot process post-barrier input while making that copy.
            previousOffsets =
                    createOffsetManager(client, info)
                            .refreshIdleOffsets(previousOffsets, bucketOffsets, this);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("Failed to refresh idle offsets for {}", tablePath, e);
        }
    }

    private void stopRefreshing() {
        if (refreshExecutor != null) {
            refreshExecutor.shutdownNow();
            refreshExecutor = null;
        }
    }

    /**
     * Initializes the Fluss connection lazily.
     *
     * <p>The connection is only created when needed (e.g., for fetching partition info or
     * performing undo recovery).
     */
    private void initializeFlussConnection() {
        if (connection == null) {
            connection = ConnectionFactory.createConnection(flussConfig);
            LOG.debug("Created Fluss connection for table {}", tablePath);
        }
    }

    // ==================== Undo Recovery Execution ====================

    /**
     * Performs undo recovery for the given bucket offsets.
     *
     * <p>This method reuses {@link UndoRecoveryManager} for the actual recovery logic. The recovery
     * process reads changelog records from the checkpoint offset to the log end offset and applies
     * inverse operations to restore the bucket state.
     *
     * @param undoOffsets the bucket undo offsets containing checkpoint offset and log end offset
     * @throws Exception if recovery fails
     */
    private Map<TableBucket, Long> performUndoRecovery(Map<TableBucket, UndoOffsets> undoOffsets)
            throws Exception {
        LOG.info(
                "Performing undo recovery for {} buckets on subtask {}/{}",
                undoOffsets.size(),
                subtaskIndex,
                parallelism);

        // Reuse UndoRecoveryManager for actual recovery
        // UndoOffsets already contains both checkpointOffset and logEndOffset,
        // so no additional listOffset call is needed
        UndoRecoveryManager recoveryManager =
                new UndoRecoveryManager(
                        table, targetColumnIndexes, Paths.get(flussConfig.get(CLIENT_IO_TMP_DIR)));
        Map<TableBucket, Long> recoveredOffsets =
                recoveryManager.performUndoRecovery(undoOffsets, subtaskIndex, parallelism);

        LOG.info(
                "Completed undo recovery for {} buckets on subtask {}/{}",
                undoOffsets.size(),
                subtaskIndex,
                parallelism);
        return recoveredOffsets;
    }

    // ==================== State Snapshotting ====================

    /**
     * Snapshots the current state during checkpoint.
     *
     * <p>This method is called by Flink during checkpoint processing. It clears the existing state
     * list and adds exactly one complete V2 {@link WriterState}, including when the baseline map is
     * empty.
     *
     * <p>Note: Producer offset cleanup is NOT done here. It is done in {@link
     * #notifyCheckpointComplete(long)} to ensure the checkpoint is fully committed before deleting
     * the producer offsets. This prevents data loss in case of failure between snapshotState and
     * checkpoint completion.
     *
     * @param context the state snapshot context containing checkpoint information
     * @throws Exception if snapshotting fails
     */
    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);

        checkState(bucketOffsets != null, "bucketOffsets must be initialized before snapshot");
        checkState(resolvedTableId != null, "table ID must be resolved before snapshot");

        undoStateList.clear();
        // Persist one element even for an empty baseline so that V2 completeness survives restore.
        undoStateList.add(WriterState.complete(resolvedTableId, new HashMap<>(bucketOffsets)));

        LOG.info(
                "Subtask {} snapshot complete V2 state at checkpoint {}: tableId={}, {} positive offsets",
                subtaskIndex,
                context.getCheckpointId(),
                resolvedTableId,
                bucketOffsets.size());
        LOG.debug(
                "Subtask {} checkpoint {} complete baseline details: {}",
                subtaskIndex,
                context.getCheckpointId(),
                bucketOffsets);
    }

    /**
     * Called when a checkpoint is completed successfully.
     *
     * <p>This method triggers producer offset cleanup after the first successful checkpoint, but
     * ONLY when the operator was restored from a checkpoint. This is critical for the producer
     * offset recovery scenario:
     *
     * <ul>
     *   <li>If starting fresh (no checkpoint): Do NOT delete producer offsets. They are needed for
     *       recovery if the job fails before the next checkpoint.
     *   <li>If restored from checkpoint: Delete producer offsets after the first successful
     *       checkpoint. The checkpoint state now contains the recovery offsets, so producer offsets
     *       are no longer needed.
     * </ul>
     *
     * @param checkpointId the ID of the completed checkpoint
     * @throws Exception if cleanup fails
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);

        LOG.info(
                "Checkpoint {} completed for subtask {} (restoredFromCheckpoint={}, bucketOffsets={})",
                checkpointId,
                subtaskIndex,
                restoredFromCheckpoint,
                bucketOffsets);

        // Only delete producer offsets if we were restored from a checkpoint.
        // If starting fresh, keep producer offsets for potential recovery on failure.
        if (restoredFromCheckpoint && bucketOffsets != null && !bucketOffsets.isEmpty()) {
            deleteProducerOffsetsIfNeeded();
        }
    }

    /**
     * Deletes producer offsets after first checkpoint (Task0 only).
     *
     * <p>This cleanup is necessary to prevent stale producer offsets from being used in subsequent
     * recovery scenarios. Only Task0 performs the deletion to avoid concurrent cleanup attempts.
     */
    private void deleteProducerOffsetsIfNeeded() {
        if (producerOffsetsDeleted) {
            return;
        }
        producerOffsetsDeleted = true;

        // Only Task0 should delete the offsets
        if (subtaskIndex != 0) {
            return;
        }

        LOG.info("Task0 deleting producer offsets for producerId {}", resolvedProducerId);
        try {
            initializeFlussConnection();
            connection.getAdmin().deleteProducerOffsets(resolvedProducerId).get();
            LOG.info("Successfully deleted producer offsets for producerId {}", resolvedProducerId);
        } catch (Exception e) {
            LOG.warn(
                    "Failed to delete producer offsets for {}: {}",
                    resolvedProducerId,
                    e.getMessage());
        }
    }

    // ==================== OneInputStreamOperator Methods ====================

    /**
     * Processes an input element by passing it through to the output unchanged.
     *
     * <p>This operator does not modify, filter, or buffer any input elements. All elements are
     * emitted to the output immediately in the same order they are received.
     *
     * @param element the input element to process
     * @throws Exception if processing fails
     */
    @Override
    public void processElement(StreamRecord<IN> element) throws Exception {
        // Pass through unchanged
        output.collect(element);
    }

    // ==================== BoundedOneInput Methods ====================

    /**
     * Called when the input is exhausted (for bounded streams).
     *
     * <p>Cleans up producer offsets in ZooKeeper to prevent stale entries from lingering. This is
     * important for bounded jobs where {@link #notifyCheckpointComplete} may never be called (e.g.,
     * checkpointing not enabled, or job finishes before the first checkpoint).
     *
     * <p>The cleanup is idempotent — {@link #deleteProducerOffsetsIfNeeded()} uses the {@code
     * producerOffsetsDeleted} flag and Task0-only guard, so it's safe to call from both here and
     * {@link #notifyCheckpointComplete}.
     *
     * @throws Exception if end input processing fails
     */
    @Override
    public void endInput() throws Exception {
        stopRefreshing();
        deleteProducerOffsetsIfNeeded();
    }

    // ==================== ProducerOffsetReporter Methods ====================

    /**
     * Reports a write offset or a committed high watermark for an idle bucket.
     *
     * <p>Write callbacks and the refresh worker can report concurrently. Thread-safety is provided
     * by the ConcurrentHashMap's atomic {@code merge()} operation.
     *
     * <p>The method updates the offset only if the new offset is greater than the existing one,
     * ensuring monotonically increasing offsets for each bucket.
     *
     * @param bucket the bucket whose baseline may advance
     * @param offset the exclusive offset to merge
     */
    @Override
    public void reportOffset(TableBucket bucket, long offset) {
        TableBucket reportedBucket = checkNotNull(bucket, "Reported bucket must not be null");
        checkArgument(offset >= 0, "Reported offset must be non-negative, but was %s", offset);
        checkState(
                bucketOffsets != null,
                "bucketOffsets must be initialized before reporting offsets");

        bucketOffsets.merge(reportedBucket, offset, Math::max);
        if (LOG.isTraceEnabled()) {
            LOG.trace(
                    "Reported offset {} for bucket {} (current max: {})",
                    offset,
                    reportedBucket,
                    bucketOffsets.get(reportedBucket));
        }
    }

    // ==================== Lifecycle Methods ====================

    /**
     * Closes the operator and releases all resources.
     *
     * <p>This method performs cleanup in the following order:
     *
     * <ol>
     *   <li>Close the Fluss Table instance (if created)
     *   <li>Close the Fluss Connection instance (if created)
     *   <li>Call super.close() to complete operator cleanup
     * </ol>
     *
     * @throws Exception if super.close() fails
     */
    @Override
    public void close() throws Exception {
        stopRefreshing();
        // Remove this operator from the static DELEGATE_REGISTRY to prevent memory leaks.
        // Each runtime subtask registers one entry, and without this cleanup entries accumulate
        // indefinitely in long-running clusters.
        UndoRecoveryOperatorFactory.removeDelegate(reporterKey, this);

        // Close Table instance first (if created)
        if (table != null) {
            try {
                table.close();
                LOG.debug("Closed Fluss table for {}", tablePath);
            } catch (Exception e) {
                LOG.warn("Failed to close Fluss table for {}", tablePath, e);
            } finally {
                table = null;
            }
        }

        // Close Connection instance second (if created)
        if (connection != null) {
            try {
                connection.close();
                LOG.debug("Closed Fluss connection for {}", tablePath);
            } catch (Exception e) {
                LOG.warn("Failed to close Fluss connection for {}", tablePath, e);
            } finally {
                connection = null;
            }
        }

        // Call super.close() at the end
        super.close();
    }

    // ==================== Getters for Testing ====================

    public TablePath getTablePath() {
        return tablePath;
    }

    public Configuration getFlussConfig() {
        return flussConfig;
    }

    public RowType getTableRowType() {
        return tableRowType;
    }

    @Nullable
    public int[] getTargetColumnIndexes() {
        return targetColumnIndexes;
    }

    public int getNumBuckets() {
        return numBuckets;
    }

    public boolean isPartitioned() {
        return isPartitioned;
    }

    public String getProducerId() {
        return resolvedProducerId != null ? resolvedProducerId : configuredProducerId;
    }

    @Nullable
    public String getConfiguredProducerId() {
        return configuredProducerId;
    }

    public long getProducerOffsetsPollIntervalMs() {
        return producerOffsetsPollIntervalMs;
    }

    public long getMaxPollTimeoutMs() {
        return maxPollTimeoutMs;
    }

    @Nullable
    public Map<TableBucket, Long> getBucketOffsets() {
        return bucketOffsets;
    }

    String getReporterKey() {
        return reporterKey;
    }

    /**
     * Initializes the bucket offsets map and its associated lock.
     *
     * @param initialOffsets the initial bucket offsets
     */
    protected void initializeBucketOffsets(Map<TableBucket, Long> initialOffsets) {
        this.bucketOffsets = new ConcurrentHashMap<>();
        this.bucketOffsets.putAll(initialOffsets);
    }
}
