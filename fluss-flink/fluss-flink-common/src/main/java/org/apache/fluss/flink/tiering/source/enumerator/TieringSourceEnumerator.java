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

package org.apache.fluss.flink.tiering.source.enumerator;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.tiering.LakeFileChangeSplit;
import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringSplitGenerator;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.metrics.FlinkMetricRegistry;
import org.apache.fluss.flink.tiering.event.FailedTieringEvent;
import org.apache.fluss.flink.tiering.event.FinishedTieringEvent;
import org.apache.fluss.flink.tiering.event.LakeFileChangesProcessedEvent;
import org.apache.fluss.flink.tiering.event.TieringReachMaxDurationEvent;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.tiering.source.state.TieringSourceEnumeratorState;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.TieringStats;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.TieringTableValidator;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbHeartbeatReqForTable;
import org.apache.fluss.rpc.messages.PbLakeTieringStats;
import org.apache.fluss.rpc.messages.PbLakeTieringTableInfo;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;

import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator.HeartBeatHelper.basicHeartBeat;
import static org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator.HeartBeatHelper.heartBeatWithRequestNewTieringTable;
import static org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator.HeartBeatHelper.tieringTableHeartBeat;
import static org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator.HeartBeatHelper.waitHeartbeatResponse;

/**
 * An implementation of {@link SplitEnumerator} used to request {@link TieringSplit} from Fluss
 * Cluster.
 *
 * <p>The enumerator is responsible for:
 *
 * <ul>
 *   <li>Register the Tiering Service job that the current TieringSourceEnumerator belongs to with
 *       the Fluss Cluster when the Flink Tiering job starts up.
 *   <li>Request Fluss table splits from Fluss Cluster and assigns to SourceReader to tier.
 *   <li>Un-Register the Tiering Service job that the current TieringSourceEnumerator belongs to
 *       with the Fluss Cluster when the Flink Tiering job shutdown as much as possible.
 * </ul>
 */
public class TieringSourceEnumerator
        implements SplitEnumerator<FlinkTieringSplit, TieringSourceEnumeratorState> {

    private static final Logger LOG = LoggerFactory.getLogger(TieringSourceEnumerator.class);

    /** Delay between claims when draining consecutive empty tables, to pace the claim RPC rate. */
    private static final long EMPTY_TABLE_POLL_DELAY_MS = 1000L;

    private final Configuration flussConf;
    private final Configuration lakeTieringConfig;
    private final SplitEnumeratorContext<FlinkTieringSplit> context;
    private final LakeTieringFactory<?, ?> lakeTieringFactory;
    @Nullable private final LakeStorage lakeStorage;
    private final ScheduledExecutorService timerService;
    private final SplitEnumeratorMetricGroup enumeratorMetricGroup;
    private final AutoCloseable tieringMetrics;
    private final long pollTieringTableIntervalMs;
    // Also inspected by asynchronous heartbeat requests.
    private final Deque<TieringSplit> pendingSplits;
    private final Set<Integer> readersAwaitingSplit;

    private final Map<Long, TieringTable> tieringTables = new ConcurrentHashMap<>();
    // table id -> epoch of the coordinator that assigned it; the coordinator fences reports by it
    private final Map<Long, Integer> tableCoordinatorEpochs;
    private final Map<Long, Long> failedTableEpochs;
    private final Map<Long, TieringFinishInfo> finishedTables;

    // lazily instantiated
    private RpcClient rpcClient;
    private CoordinatorGateway coordinatorGateway;
    private Connection connection;
    private Admin flussAdmin;
    private TieringSplitGenerator splitGenerator;
    private int flussCoordinatorEpoch;

    private volatile boolean isFailOvering = false;

    private volatile boolean closed = false;

    /** Tracks a pending delayed poll, but not an in-flight request. */
    private boolean delayedPollScheduled = false;

    public TieringSourceEnumerator(
            Configuration flussConf,
            SplitEnumeratorContext<FlinkTieringSplit> context,
            LakeTieringFactory<?, ?> lakeTieringFactory,
            long pollTieringTableIntervalMs) {
        this(
                flussConf,
                new Configuration(),
                context,
                lakeTieringFactory,
                null,
                pollTieringTableIntervalMs);
    }

    public TieringSourceEnumerator(
            Configuration flussConf,
            Configuration lakeTieringConfig,
            SplitEnumeratorContext<FlinkTieringSplit> context,
            LakeTieringFactory<?, ?> lakeTieringFactory,
            @Nullable LakeStorage lakeStorage,
            long pollTieringTableIntervalMs) {
        this(
                flussConf,
                lakeTieringConfig,
                context,
                lakeTieringFactory,
                lakeStorage,
                pollTieringTableIntervalMs,
                Executors.newSingleThreadScheduledExecutor(
                        r -> new Thread(r, "Tiering-Timer-Thread")));
    }

    @VisibleForTesting
    TieringSourceEnumerator(
            Configuration flussConf,
            Configuration lakeTieringConfig,
            SplitEnumeratorContext<FlinkTieringSplit> context,
            LakeTieringFactory<?, ?> lakeTieringFactory,
            @Nullable LakeStorage lakeStorage,
            long pollTieringTableIntervalMs,
            ScheduledExecutorService timerService) {
        this.flussConf = flussConf;
        this.lakeTieringConfig = lakeTieringConfig;
        this.context = context;
        this.lakeTieringFactory = lakeTieringFactory;
        this.lakeStorage = lakeStorage;
        this.timerService = timerService;
        this.enumeratorMetricGroup = context.metricGroup();
        this.pollTieringTableIntervalMs = pollTieringTableIntervalMs;
        this.pendingSplits = new ConcurrentLinkedDeque<>();
        this.readersAwaitingSplit = Collections.synchronizedSet(new TreeSet<>());
        this.tableCoordinatorEpochs = new ConcurrentHashMap<>();
        this.finishedTables = new ConcurrentHashMap<>();
        this.failedTableEpochs = new ConcurrentHashMap<>();
        this.tieringMetrics =
                TieringMetrics.registerReadersAwaitingSplitRatio(
                        enumeratorMetricGroup,
                        () -> (double) readersAwaitingSplit.size() / context.currentParallelism());
    }

    @Override
    public void start() {
        connection = ConnectionFactory.createConnection(flussConf);
        Admin admin = connection.getAdmin();
        FlinkMetricRegistry metricRegistry = new FlinkMetricRegistry(enumeratorMetricGroup);
        ClientMetricGroup clientMetricGroup =
                new ClientMetricGroup(metricRegistry, "LakeTieringService");
        this.rpcClient = RpcClient.create(flussConf, clientMetricGroup);
        MetadataUpdater metadataUpdater = new MetadataUpdater(flussConf, rpcClient);
        CoordinatorGateway gateway =
                GatewayClientProxy.createGatewayProxy(
                        metadataUpdater::getCoordinatorServer, rpcClient, CoordinatorGateway.class);
        start(gateway, admin, new TieringSplitGenerator(admin));
    }

    @VisibleForTesting
    void start(
            CoordinatorGateway coordinatorGateway,
            Admin flussAdmin,
            TieringSplitGenerator splitGenerator) {
        this.coordinatorGateway = coordinatorGateway;
        this.flussAdmin = flussAdmin;
        this.splitGenerator = splitGenerator;

        LOG.info("Starting register Tiering Service to Fluss Coordinator...");
        try {
            LakeTieringHeartbeatResponse heartbeatResponse =
                    waitHeartbeatResponse(
                            coordinatorGateway.lakeTieringHeartbeat(basicHeartBeat()));
            this.flussCoordinatorEpoch = heartbeatResponse.getCoordinatorEpoch();
            LOG.info(
                    "Register Tiering Service to Fluss Coordinator(epoch={}) success.",
                    flussCoordinatorEpoch);

        } catch (Exception e) {
            LOG.error("Register Tiering Service failed due to ", e);
            throw new FlinkRuntimeException("Register Tiering Service failed due to ", e);
        }
        this.context.callAsync(
                this::requestTieringTableSplitsViaHeartBeat,
                this::generateAndAssignSplits,
                0,
                pollTieringTableIntervalMs);
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        if (!context.registeredReaders().containsKey(subtaskId)) {
            // reader may be failed, skip this request.
            return;
        }
        LOG.info("TieringSourceReader {} requests split.", subtaskId);
        readersAwaitingSplit.add(subtaskId);

        // If pending splits exist, assign them directly to the requesting reader
        if (!pendingSplits.isEmpty()) {
            assignSplits();
        } else {
            // Note: Ideally, only one table should be tiering at a time.
            // Here we block to request a tiering table synchronously to avoid multiple threads
            // requesting tiering tables concurrently, which would cause the enumerator to contain
            // multiple tiering tables simultaneously. This is not optimal for tiering performance.
            TieringTable tieringTable = null;
            Throwable throwable = null;
            try {
                tieringTable = this.requestTieringTableSplitsViaHeartBeat();
            } catch (Throwable t) {
                throwable = t;
            }
            this.generateAndAssignSplits(tieringTable, throwable);
        }
    }

    @Override
    public void addSplitsBack(List<FlinkTieringSplit> splits, int subtaskId) {
        readersAwaitingSplit.add(subtaskId);
        splits.forEach(split -> pendingSplits.addLast(split.unwrap()));
        assignSplits();
    }

    @Override
    public void addReader(int subtaskId) {
        LOG.info("Adding reader: {} to Tiering Source enumerator.", subtaskId);
        Map<Integer, ReaderInfo> readerByAttempt =
                context.registeredReadersOfAttempts().get(subtaskId);
        if (readerByAttempt != null && !readerByAttempt.isEmpty()) {
            readersAwaitingSplit.add(subtaskId);
            int maxAttempt = max(readerByAttempt.keySet());
            if (maxAttempt >= 1) {
                if (isFailOvering) {
                    LOG.warn(
                            "Subtask {} (max attempt {}) registered during ongoing failover.",
                            subtaskId,
                            maxAttempt);
                } else {
                    LOG.warn(
                            "Detected failover: subtask {} has max attempt {} > 0. Triggering global failover handling.",
                            subtaskId,
                            maxAttempt);
                    // should be failover
                    isFailOvering = true;
                    handleSourceReaderFailOver();
                }

                // if registered readers equal to current parallelism, check whether all registered
                // readers have same max attempt
                if (context.registeredReadersOfAttempts().size() == context.currentParallelism()) {
                    // Check if all readers have the same max attempt number
                    Set<Integer> maxAttempts =
                            context.registeredReadersOfAttempts().values().stream()
                                    .map(_readerByAttempt -> max(_readerByAttempt.keySet()))
                                    .collect(Collectors.toSet());
                    int globalMaxAttempt = max(maxAttempts);
                    if (maxAttempts.size() == 1 && globalMaxAttempt >= 1) {
                        LOG.info(
                                "Failover completed. All {} subtasks reached the same attempt number {}. Current registered readers are {}",
                                context.currentParallelism(),
                                globalMaxAttempt,
                                context.registeredReadersOfAttempts());
                        isFailOvering = false;
                    }
                }
            }
        }
    }

    private int coordinatorEpochOfTable(long tableId) {
        return tableCoordinatorEpochs.getOrDefault(tableId, flussCoordinatorEpoch);
    }

    private int max(Set<Integer> integers) {
        return integers.stream().max(Integer::compareTo).orElse(-1);
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (sourceEvent instanceof LakeFileChangesProcessedEvent) {
            LakeFileChangesProcessedEvent event = (LakeFileChangesProcessedEvent) sourceEvent;
            TieringTable table = tieringTables.get(event.getTableId());
            if (!closed
                    && table != null
                    && table.completeFileChanges(event.getTargetLakeSnapshotId())) {
                generateTieringSplits(table);
            }
            return;
        }

        if (sourceEvent instanceof FinishedTieringEvent) {
            FinishedTieringEvent finishedTieringEvent = (FinishedTieringEvent) sourceEvent;
            long finishedTableId = finishedTieringEvent.getTableId();
            TieringTable table = tieringTables.remove(finishedTableId);
            LOG.info("Got FinishedTieringEvent for tiering table {}. ", finishedTableId);
            if (table == null) {
                // shouldn't happen, warn it
                LOG.warn(
                        "The finished table {} is not in tiering table, won't report it to Fluss to mark as finished.",
                        finishedTableId);
            } else {
                finishedTables.put(
                        finishedTableId,
                        TieringFinishInfo.from(
                                table.epoch,
                                table.reachedMaxDuration,
                                finishedTieringEvent.getStats()));
            }
        }

        if (sourceEvent instanceof FailedTieringEvent) {
            FailedTieringEvent failedEvent = (FailedTieringEvent) sourceEvent;
            long failedTableId = failedEvent.getTableId();
            TieringTable table = tieringTables.remove(failedTableId);
            LOG.info(
                    "Tiering table {} is failed, fail reason is {}.",
                    failedTableId,
                    failedEvent.failReason());
            if (table == null) {
                // shouldn't happen, warn it
                LOG.warn(
                        "The failed table {} is not in tiering table, won't report it to Fluss to mark as failed.",
                        failedTableId);
            } else {
                failedTableEpochs.put(failedTableId, table.epoch);
            }
        }

        if (!finishedTables.isEmpty() || !failedTableEpochs.isEmpty()) {
            // call one round of heartbeat to notify table has been finished or failed
            LOG.info("Finished tiering table {}.", finishedTables);
            requestTableAndAssign(0);
        }
    }

    private void handleSourceReaderFailOver() {
        // Any active table may have lost split results when the readers restarted.
        Map<Long, Long> activeTableEpochs = new HashMap<>();
        tieringTables.forEach((id, table) -> activeTableEpochs.put(id, table.epoch));
        LOG.info("Marking table epochs {} as failed on reader failover.", activeTableEpochs);
        failedTableEpochs.putAll(activeTableEpochs);

        // Discard the failed assignments and their splits. Late timers and planning callbacks
        // will no longer match the current assignment.
        tieringTables.clear();
        pendingSplits.clear();
        if (!failedTableEpochs.isEmpty()) {
            // Report failures immediately so the coordinator can reschedule these tables.
            requestTableAndAssign(0);
        }
    }

    private void handleTableTieringReachMaxDuration(TieringTable table) {
        // A timer from an earlier assignment must not force-finish a retry of the same table.
        if (!isCurrentAssignment(table)) {
            return;
        }
        LOG.info("Table {}-{} reached max duration. Force completing.", table.path, table.id);
        table.reachedMaxDuration = true;

        // The committer expects a result for every split. Keep pending splits in the queue
        // so readers can return empty results without reading the data.
        for (TieringSplit split : pendingSplits) {
            if (split.getTableBucket().getTableId() == table.id) {
                split.skipCurrentRound();
            }
        }

        // Broadcast to all readers because we do not track which ones still hold table splits.
        Set<Integer> readers = new HashSet<>(context.registeredReaders().keySet());
        TieringReachMaxDurationEvent event = new TieringReachMaxDurationEvent(table.id);
        for (int reader : readers) {
            LOG.info("Send {} to reader {}", event, reader);
            context.sendEventToSourceReader(reader, event);
        }
    }

    @VisibleForTesting
    void generateAndAssignSplits(@Nullable TieringTable tieringTable, Throwable throwable) {
        if (throwable != null) {
            ExceptionUtils.rethrow(throwable);
        }
        if (tieringTable != null) {
            generateTieringSplits(tieringTable);
        }
        assignSplits();
    }

    private void assignSplits() {
        // we don't assign splits during failover
        if (isFailOvering) {
            return;
        }
        if (!readersAwaitingSplit.isEmpty()) {
            final Integer[] readers = readersAwaitingSplit.toArray(new Integer[0]);
            for (Integer nextAwaitingReader : readers) {
                if (!context.registeredReaders().containsKey(nextAwaitingReader)) {
                    readersAwaitingSplit.remove(nextAwaitingReader);
                    continue;
                }
                TieringSplit tieringSplit = pendingSplits.pollFirst();
                if (tieringSplit != null) {
                    context.assignSplit(new FlinkTieringSplit(tieringSplit), nextAwaitingReader);
                    LOG.info("Assigning split {} to readers {}", tieringSplit, nextAwaitingReader);
                    readersAwaitingSplit.remove(nextAwaitingReader);
                }
            }
        }
    }

    private @Nullable TieringTable requestTieringTableSplitsViaHeartBeat() {
        if (closed) {
            return null;
        }
        Map<Long, TieringFinishInfo> currentFinishedTables = new HashMap<>(this.finishedTables);
        Map<Long, Long> currentFailedTableEpochs = new HashMap<>(this.failedTableEpochs);
        LakeTieringHeartbeatRequest tieringHeartbeatRequest =
                tieringTableHeartBeat(
                        basicHeartBeat(),
                        tieringTables,
                        currentFinishedTables,
                        currentFailedTableEpochs,
                        this::coordinatorEpochOfTable);

        TieringTable lakeTieringInfo = null;
        // report heartbeat with request table to fluss coordinator
        LOG.info(
                "currentFinishedTables: {}, currentFailedTableEpochs: {}, tieringTables: {}",
                currentFinishedTables,
                currentFailedTableEpochs,
                tieringTables.values());

        if (pendingSplits.isEmpty() && !readersAwaitingSplit.isEmpty()) {
            LakeTieringHeartbeatResponse heartbeatResponse =
                    waitHeartbeatResponse(
                            coordinatorGateway.lakeTieringHeartbeat(
                                    heartBeatWithRequestNewTieringTable(tieringHeartbeatRequest)));
            if (heartbeatResponse.hasTieringTable()) {
                PbLakeTieringTableInfo tieringTable = heartbeatResponse.getTieringTable();
                lakeTieringInfo =
                        new TieringTable(
                                tieringTable.getTableId(),
                                tieringTable.getTieringEpoch(),
                                TablePath.of(
                                        tieringTable.getTablePath().getDatabaseName(),
                                        tieringTable.getTablePath().getTableName()));
                tieringTables.put(lakeTieringInfo.id, lakeTieringInfo);
                tableCoordinatorEpochs.put(
                        lakeTieringInfo.id, heartbeatResponse.getCoordinatorEpoch());
                LOG.info("Requested tiering table {}.", lakeTieringInfo);
            } else {
                LOG.info("No available Tiering table found, will poll later.");
            }
        } else {
            // report heartbeat to fluss coordinator
            waitHeartbeatResponse(coordinatorGateway.lakeTieringHeartbeat(tieringHeartbeatRequest));
        }

        // if come to here, we can remove currentFinishedTables/failedTableEpochs to avoid send
        // in next round
        currentFinishedTables.forEach(finishedTables::remove);
        currentFailedTableEpochs.forEach(failedTableEpochs::remove);
        // keep the epoch of a reported table that this heartbeat assigned again
        Stream.concat(
                        currentFinishedTables.keySet().stream(),
                        currentFailedTableEpochs.keySet().stream())
                .filter(tableId -> !tieringTables.containsKey(tableId))
                .forEach(tableCoordinatorEpochs::remove);
        return lakeTieringInfo;
    }

    private boolean isCurrentAssignment(TieringTable table) {
        return !closed && tieringTables.get(table.id) == table;
    }

    private void generateTieringSplits(TieringTable table) {
        long start = System.currentTimeMillis();
        LOG.info("Generating tiering splits for table {}.", table.path);
        try {
            TableInfo info = flussAdmin.getTableInfo(table.path).get();
            if (info.getTableConfig().isDeletionVectorsEnabled() && lakeStorage != null) {
                if (info.getTableId() != table.id) {
                    throw new IllegalStateException("Table was replaced: " + table.path);
                }
                // Reading lake history and planning file scans can block the coordinator thread.
                context.callAsync(
                        () -> planSplitsForDeletionVectorTable(info, lakeStorage),
                        (splits, error) -> {
                            if (!isCurrentAssignment(table)) {
                                return;
                            }
                            if (error != null) {
                                planningFailed(table, error);
                                return;
                            }
                            enqueueSplits(table, info, splits, start);
                            assignSplits();
                        });
            } else {
                enqueueSplits(table, info, planTieringSplits(info), start);
            }
        } catch (Exception e) {
            planningFailed(table, e);
        }
    }

    private void validateTable(TableInfo table) throws IOException {
        if (lakeTieringFactory instanceof TieringTableValidator) {
            ((TieringTableValidator) lakeTieringFactory).validateTable(table);
        }
    }

    private List<TieringSplit> planSplitsForDeletionVectorTable(
            TableInfo table, LakeStorage storage) throws Exception {
        validateTable(table);
        TieringCommitterInitContext initContext =
                new TieringCommitterInitContext(
                        table.getTablePath(), table, lakeTieringConfig, flussConf);
        try (LakeCommitter<?, ?> committer = lakeTieringFactory.createLakeCommitter(initContext)) {
            return splitGenerator.generateSplitsForDeletionVectorTable(table, committer, storage);
        }
    }

    private List<TieringSplit> planTieringSplits(TableInfo table) throws Exception {
        validateTable(table);
        List<TieringSplit> splits = splitGenerator.generateTableSplits(table);
        if (splits.isEmpty()
                && lakeTieringConfig.get(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED)
                && lakeTieringFactory.supportsPartitionMarkDone()
                && table.isPartitioned()) {
            // Let the committer check the lake table options without lake I/O here.
            return Collections.singletonList(
                    new TieringLogSplit(
                            table.getTablePath(),
                            new TableBucket(table.getTableId(), 0),
                            null,
                            0L,
                            0L,
                            1,
                            true));
        }
        return splits;
    }

    private void planningFailed(TieringTable table, Throwable error) {
        LOG.warn("Failed to generate tiering splits for table {}.", table.path, error);
        failedTableEpochs.put(table.id, table.epoch);
        tieringTables.remove(table.id, table);
    }

    private void enqueueSplits(
            TieringTable table, TableInfo info, List<TieringSplit> splits, long start) {
        LOG.info(
                "Generated {} tiering splits for table {} in {} ms.",
                splits.size(),
                table.path,
                System.currentTimeMillis() - start);
        if (splits.isEmpty()) {
            tieringTables.remove(table.id, table);
            finishedTables.put(table.id, TieringFinishInfo.from(table.epoch));
            // An empty round has no split or completion event to drive the next table.
            requestTableAndAssign(EMPTY_TABLE_POLL_DELAY_MS);
            return;
        }

        // Shuffle so a timeout does not always skip the same buckets.
        Collections.shuffle(splits);
        pendingSplits.addAll(populateTieringRoundMetadata(splits));
        if (info.getTableConfig().isDeletionVectorsEnabled()) {
            TieringSplit first = splits.get(0);
            if (first instanceof LakeFileChangeSplit) {
                table.pendingFileChangeSnapshotId =
                        ((LakeFileChangeSplit) first).getTargetLakeSnapshotId();
            }
            // Never force-finish a table with deletion vectors. A rewrite must update all
            // affected buckets, and a log deletion vector is valid only at the split's end offset.
            return;
        }

        timerService.schedule(
                () ->
                        context.runInCoordinatorThread(
                                () -> handleTableTieringReachMaxDuration(table)),
                info.getTableConfig().getDataLakeFreshness().toMillis(),
                TimeUnit.MILLISECONDS);
    }

    /** Requests a tiering table and assigns its splits, immediately or after a delay. */
    private void requestTableAndAssign(long delayMs) {
        if (closed) {
            return;
        }
        if (delayMs == 0) {
            context.callAsync(
                    this::requestTieringTableSplitsViaHeartBeat, this::generateAndAssignSplits);
            return;
        }
        if (delayedPollScheduled) {
            return;
        }
        delayedPollScheduled = true;
        timerService.schedule(
                () ->
                        context.runInCoordinatorThread(
                                () -> {
                                    delayedPollScheduled = false;
                                    if (!isFailOvering) {
                                        requestTableAndAssign(0);
                                    }
                                }),
                delayMs,
                TimeUnit.MILLISECONDS);
    }

    private List<TieringSplit> populateTieringRoundMetadata(List<TieringSplit> tieringSplits) {
        int numberOfSplits = tieringSplits.size();
        long tieringRoundTimestamp = System.currentTimeMillis();
        List<TieringSplit> splitsWithMetadata = new ArrayList<>(numberOfSplits);
        for (int splitIndex = 0; splitIndex < numberOfSplits; splitIndex++) {
            splitsWithMetadata.add(
                    tieringSplits
                            .get(splitIndex)
                            .copy(numberOfSplits, splitIndex, tieringRoundTimestamp));
        }
        return splitsWithMetadata;
    }

    @Override
    public TieringSourceEnumeratorState snapshotState(long checkpointId) throws Exception {
        // do nothing, the downstream lake committer will snapshot the state to Fluss Cluster
        return new TieringSourceEnumeratorState();
    }

    @Override
    public void close() throws IOException {
        // Repeated lifecycle calls are a no-op: the final report is attempted once and the
        // resources are released once.
        if (closed) {
            return;
        }
        closed = true;
        timerService.shutdownNow();
        try {
            if (coordinatorGateway != null) {
                // The finished tables have to be flushed here: a table that produced no splits is
                // removed from the in-flight epochs as soon as it is marked as finished, so it is
                // neither part of tieringTables nor of failedTableEpochs at close time.
                // Without flushing it explicitly, its completion would never reach the coordinator
                // and the table remains in the Tiering state until the tiering service timeout
                // expires. Tables that are still in flight are reported as failed so that the
                // coordinator reschedules them.
                Map<Long, TieringFinishInfo> currentFinishedTables = new HashMap<>(finishedTables);
                Map<Long, Long> currentFailedTableEpochs = new HashMap<>(failedTableEpochs);
                tieringTables.forEach((id, table) -> currentFailedTableEpochs.put(id, table.epoch));
                if (!currentFinishedTables.isEmpty() || !currentFailedTableEpochs.isEmpty()) {
                    waitHeartbeatResponse(
                            coordinatorGateway.lakeTieringHeartbeat(
                                    tieringTableHeartBeat(
                                            basicHeartBeat(),
                                            Collections.emptyMap(),
                                            currentFinishedTables,
                                            currentFailedTableEpochs,
                                            this::coordinatorEpochOfTable)));
                }
            }
        } finally {
            IOUtils.closeQuietly(tieringMetrics, "tiering metrics");
            IOUtils.closeQuietly(rpcClient, "tiering RPC client");
            IOUtils.closeQuietly(flussAdmin, "Fluss admin client");
            IOUtils.closeQuietly(connection, "Fluss connection");
        }
    }

    /** A helper class to build heartbeat request. */
    @VisibleForTesting
    static class HeartBeatHelper {

        static LakeTieringHeartbeatRequest basicHeartBeat() {
            return new LakeTieringHeartbeatRequest();
        }

        static LakeTieringHeartbeatRequest heartBeatWithRequestNewTieringTable(
                LakeTieringHeartbeatRequest heartbeatRequest) {
            heartbeatRequest.setRequestTable(true);
            return heartbeatRequest;
        }

        static LakeTieringHeartbeatRequest tieringTableHeartBeat(
                LakeTieringHeartbeatRequest heartbeatRequest,
                Map<Long, TieringTable> tieringTables,
                Map<Long, TieringFinishInfo> finishedTables,
                Map<Long, Long> failedTableEpochs,
                Function<Long, Integer> coordinatorEpoch) {
            for (TieringTable table : tieringTables.values()) {
                heartbeatRequest
                        .addTieringTable()
                        .setTableId(table.id)
                        .setCoordinatorEpoch(coordinatorEpoch.apply(table.id))
                        .setTieringEpoch(table.epoch);
            }
            if (!finishedTables.isEmpty()) {
                Set<Long> forceFinishedTables = new HashSet<>();
                List<PbHeartbeatReqForTable> finishedTableReqs = new ArrayList<>();
                finishedTables.forEach(
                        (tableId, tieringFinishInfo) -> {
                            if (tieringFinishInfo.isForceFinished) {
                                forceFinishedTables.add(tableId);
                            }
                            PbHeartbeatReqForTable pbHeartbeatReqForTable =
                                    new PbHeartbeatReqForTable()
                                            .setTableId(tableId)
                                            .setCoordinatorEpoch(coordinatorEpoch.apply(tableId))
                                            .setTieringEpoch(tieringFinishInfo.tieringEpoch);
                            TieringStats stats = tieringFinishInfo.stats;
                            if (stats.isAvailableStats()) {
                                PbLakeTieringStats pbLakeTieringStats = new PbLakeTieringStats();
                                if (stats.getFileSize() != null) {
                                    pbLakeTieringStats.setFileSize(stats.getFileSize());
                                }
                                if (stats.getRecordCount() != null) {
                                    pbLakeTieringStats.setRecordCount(stats.getRecordCount());
                                }
                                pbHeartbeatReqForTable.setLakeTieringStats(pbLakeTieringStats);
                            }
                            finishedTableReqs.add(pbHeartbeatReqForTable);
                        });
                heartbeatRequest.addAllFinishedTables(finishedTableReqs);
                for (long forceFinishedTableId : forceFinishedTables) {
                    heartbeatRequest.addForceFinishedTable(forceFinishedTableId);
                }
            }
            // add failed tiering table to heart beat request
            return failedTableHeartBeat(heartbeatRequest, failedTableEpochs, coordinatorEpoch);
        }

        private static Set<PbHeartbeatReqForTable> toPbHeartbeatReqForTable(
                Map<Long, Long> tableEpochs, Function<Long, Integer> coordinatorEpoch) {
            return tableEpochs.entrySet().stream()
                    .map(
                            tieringTableEpoch ->
                                    new PbHeartbeatReqForTable()
                                            .setTableId(tieringTableEpoch.getKey())
                                            .setCoordinatorEpoch(
                                                    coordinatorEpoch.apply(
                                                            tieringTableEpoch.getKey()))
                                            .setTieringEpoch(tieringTableEpoch.getValue()))
                    .collect(Collectors.toSet());
        }

        /**
         * Report failed table to Fluss coordinator via HeartBeat, this method should be called when
         * {@link TieringSourceEnumerator} is closed or receives failed table from downstream lake
         * committer.
         */
        static LakeTieringHeartbeatRequest failedTableHeartBeat(
                LakeTieringHeartbeatRequest lakeTieringHeartbeatRequest,
                Map<Long, Long> failedTieringTableEpochs,
                Function<Long, Integer> coordinatorEpoch) {
            if (!failedTieringTableEpochs.isEmpty()) {
                lakeTieringHeartbeatRequest.addAllFailedTables(
                        toPbHeartbeatReqForTable(failedTieringTableEpochs, coordinatorEpoch));
            }
            return lakeTieringHeartbeatRequest;
        }

        static LakeTieringHeartbeatResponse waitHeartbeatResponse(
                CompletableFuture<LakeTieringHeartbeatResponse> responseCompletableFuture) {
            try {
                return responseCompletableFuture.get(3, TimeUnit.MINUTES);
            } catch (Exception e) {
                LOG.error("Failed to wait heartbeat response due to ", e);
                throw new FlinkRuntimeException("Failed to wait heartbeat response due to ", e);
            }
        }
    }

    /** One assignment, retained across file changes and the subsequent tiering round. */
    static final class TieringTable {
        private final long id;
        private final long epoch;
        private final TablePath path;

        // Consume only the first completion event for the snapshot we are waiting for.
        @Nullable private Long pendingFileChangeSnapshotId;
        private boolean reachedMaxDuration;

        TieringTable(long id, long epoch, TablePath path) {
            this.id = id;
            this.epoch = epoch;
            this.path = path;
        }

        private boolean completeFileChanges(long snapshotId) {
            if (!Objects.equals(pendingFileChangeSnapshotId, snapshotId)) {
                return false;
            }
            pendingFileChangeSnapshotId = null;
            return true;
        }

        @Override
        public String toString() {
            return path + " (tableId=" + id + ", epoch=" + epoch + ")";
        }
    }

    private static class TieringFinishInfo {
        /** The epoch of the tiering operation for this table. */
        final long tieringEpoch;

        /** Whether tiering was cut short because the table reached its maximum tiering duration. */
        final boolean isForceFinished;

        /** Stats collected during this tiering round. */
        final TieringStats stats;

        public static TieringFinishInfo from(long tieringEpoch) {
            return new TieringFinishInfo(tieringEpoch, false, null);
        }

        public static TieringFinishInfo from(
                long tieringEpoch, boolean isForceFinished, @Nullable TieringStats stats) {
            return new TieringFinishInfo(tieringEpoch, isForceFinished, stats);
        }

        private TieringFinishInfo(
                long tieringEpoch, boolean isForceFinished, @Nullable TieringStats stats) {
            this.tieringEpoch = tieringEpoch;
            this.isForceFinished = isForceFinished;
            this.stats = stats != null ? stats : TieringStats.UNKNOWN;
        }
    }
}
