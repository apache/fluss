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
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringSplitGenerator;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.metrics.FlinkMetricRegistry;
import org.apache.fluss.flink.tiering.committer.ConsecutiveCommitFailureCounter;
import org.apache.fluss.flink.tiering.event.FailedTieringEvent;
import org.apache.fluss.flink.tiering.event.FinishedTieringEvent;
import org.apache.fluss.flink.tiering.event.TieringReachMaxDurationEvent;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.tiering.source.state.TieringSourceEnumeratorState;
import org.apache.fluss.lake.committer.TieringStats;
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
import org.apache.flink.api.java.tuple.Tuple3;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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

    /** The wait before the round after a table's second failed round in a row; it then doubles. */
    @VisibleForTesting static final long FIRST_RETRY_DELAY_MS = 1000L;

    /** The longest wait before the next round of a table whose rounds keep failing. */
    @VisibleForTesting static final long MAX_RETRY_DELAY_MS = 10 * 60_000L;

    // the tables whose failed rounds are counted at most; see ConsecutiveCommitFailureCounter
    private static final int MAX_TABLES_WITH_FAILED_ROUNDS = 10_000;

    private final Configuration flussConf;
    private final Configuration lakeTieringConfig;
    private final SplitEnumeratorContext<FlinkTieringSplit> context;
    private final LakeTieringFactory<?, ?> lakeTieringFactory;
    private final ScheduledExecutorService timerService;
    private final SplitEnumeratorMetricGroup enumeratorMetricGroup;
    private final AutoCloseable tieringMetrics;
    private final long pollTieringTableIntervalMs;
    // Also inspected by asynchronous heartbeat requests.
    private final Deque<TieringSplit> pendingSplits;
    private final Set<Integer> readersAwaitingSplit;

    private final Map<Long, Long> tieringTableEpochs;
    // table id -> epoch of the coordinator that assigned it; the coordinator fences reports by it
    private final Map<Long, Integer> tableCoordinatorEpochs;
    private final Map<Long, Long> failedTableEpochs;
    private final Map<Long, TieringFinishInfo> finishedTables;
    private final Set<Long> tieringReachMaxDurationsTables;
    // Counted here since the enumerator outlives the failovers of the readers and the committer.
    // Coordinator thread only, like retryAtMs.
    private final ConsecutiveCommitFailureCounter consecutiveFailedRounds =
            new ConsecutiveCommitFailureCounter(MAX_TABLES_WITH_FAILED_ROUNDS);
    // table id -> when the next round of a table whose rounds failed in a row may be planned
    private final Map<Long, Long> retryAtMs =
            new LinkedHashMap<Long, Long>() {
                private static final long serialVersionUID = 1L;

                @Override
                protected boolean removeEldestEntry(Map.Entry<Long, Long> eldest) {
                    return size() > MAX_TABLES_WITH_FAILED_ROUNDS;
                }
            };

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
                pollTieringTableIntervalMs);
    }

    public TieringSourceEnumerator(
            Configuration flussConf,
            Configuration lakeTieringConfig,
            SplitEnumeratorContext<FlinkTieringSplit> context,
            LakeTieringFactory<?, ?> lakeTieringFactory,
            long pollTieringTableIntervalMs) {
        this(
                flussConf,
                lakeTieringConfig,
                context,
                lakeTieringFactory,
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
            long pollTieringTableIntervalMs,
            ScheduledExecutorService timerService) {
        this.flussConf = flussConf;
        this.lakeTieringConfig = lakeTieringConfig;
        this.context = context;
        this.lakeTieringFactory = lakeTieringFactory;
        this.timerService = timerService;
        this.enumeratorMetricGroup = context.metricGroup();
        this.pollTieringTableIntervalMs = pollTieringTableIntervalMs;
        this.pendingSplits = new ConcurrentLinkedDeque<>();
        this.readersAwaitingSplit = Collections.synchronizedSet(new TreeSet<>());
        this.tieringTableEpochs = new ConcurrentHashMap<>();
        this.tableCoordinatorEpochs = new ConcurrentHashMap<>();
        this.finishedTables = new ConcurrentHashMap<>();
        this.failedTableEpochs = new ConcurrentHashMap<>();
        this.tieringReachMaxDurationsTables = Collections.synchronizedSet(new TreeSet<>());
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
            Tuple3<Long, Long, TablePath> tieringTable = null;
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
        if (sourceEvent instanceof FinishedTieringEvent) {
            FinishedTieringEvent finishedTieringEvent = (FinishedTieringEvent) sourceEvent;
            long finishedTableId = finishedTieringEvent.getTableId();
            Long tieringEpoch = tieringTableEpochs.remove(finishedTableId);
            LOG.info("Got FinishedTieringEvent for tiering table {}. ", finishedTableId);
            if (tieringEpoch == null) {
                // shouldn't happen, warn it
                LOG.warn(
                        "The finished table {} is not in tiering table, won't report it to Fluss to mark as finished.",
                        finishedTableId);
            } else {
                roundFinished(finishedTableId);
                boolean isForceFinished = tieringReachMaxDurationsTables.remove(finishedTableId);
                finishedTables.put(
                        finishedTableId,
                        TieringFinishInfo.from(
                                tieringEpoch, isForceFinished, finishedTieringEvent.getStats()));
            }
        }

        if (sourceEvent instanceof FailedTieringEvent) {
            FailedTieringEvent failedEvent = (FailedTieringEvent) sourceEvent;
            long failedTableId = failedEvent.getTableId();
            Long tieringEpoch = tieringTableEpochs.remove(failedTableId);
            LOG.info(
                    "Tiering table {} is failed, fail reason is {}.",
                    failedTableId,
                    failedEvent.failReason());
            if (tieringEpoch == null) {
                // shouldn't happen, warn it
                LOG.warn(
                        "The failed table {} is not in tiering table, won't report it to Fluss to mark as failed.",
                        failedTableId);
            } else {
                failedTableEpochs.put(failedTableId, tieringEpoch);
                roundFailed(failedTableId);
            }
        }

        if (!finishedTables.isEmpty() || !failedTableEpochs.isEmpty()) {
            // call one round of heartbeat to notify table has been finished or failed
            LOG.info("Finished tiering table {}.", finishedTables);
            requestTableAndAssign(0);
        }
    }

    private void handleSourceReaderFailOver() {
        LOG.info(
                "Handling source reader fail over, mark current tiering table epoch {} as failed.",
                tieringTableEpochs);
        // we need to make all as failed
        failedTableEpochs.putAll(new HashMap<>(tieringTableEpochs));
        tieringTableEpochs.clear();
        tieringReachMaxDurationsTables.clear();
        // also clean all pending splits since we mark all as failed
        pendingSplits.clear();
        if (!failedTableEpochs.isEmpty()) {
            // call one round of heartbeat to notify table has been finished or failed
            requestTableAndAssign(0);
        }
    }

    @VisibleForTesting
    protected void handleTableTieringReachMaxDuration(
            TablePath tablePath, long tableId, long tieringEpoch) {
        Long currentEpoch = tieringTableEpochs.get(tableId);
        if (currentEpoch != null && currentEpoch.equals(tieringEpoch)) {
            LOG.info("Table {}-{} reached max duration. Force completing.", tablePath, tableId);
            tieringReachMaxDurationsTables.add(tableId);

            for (TieringSplit tieringSplit : pendingSplits) {
                if (tieringSplit.getTableBucket().getTableId() == tableId) {
                    // mark this tiering split to skip the current round since the tiering for
                    // this table has timed out, so the tiering source reader can skip them directly
                    tieringSplit.skipCurrentRound();
                }
            }

            // broadcast the tiering reach max duration event to all readers,
            // we broadcast all for simplicity
            Set<Integer> readers = new HashSet<>(context.registeredReaders().keySet());
            for (int reader : readers) {
                TieringReachMaxDurationEvent tieringReachMaxDurationEvent =
                        new TieringReachMaxDurationEvent(tableId);
                LOG.info("Send {} to reader {}", tieringReachMaxDurationEvent, reader);
                context.sendEventToSourceReader(reader, tieringReachMaxDurationEvent);
            }
        }
    }

    @VisibleForTesting
    void generateAndAssignSplits(
            @Nullable Tuple3<Long, Long, TablePath> tieringTable, Throwable throwable) {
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

    private @Nullable Tuple3<Long, Long, TablePath> requestTieringTableSplitsViaHeartBeat() {
        if (closed) {
            return null;
        }
        Map<Long, TieringFinishInfo> currentFinishedTables = new HashMap<>(this.finishedTables);
        Map<Long, Long> currentFailedTableEpochs = new HashMap<>(this.failedTableEpochs);
        LakeTieringHeartbeatRequest tieringHeartbeatRequest =
                tieringTableHeartBeat(
                        basicHeartBeat(),
                        this.tieringTableEpochs,
                        currentFinishedTables,
                        currentFailedTableEpochs,
                        this::coordinatorEpochOfTable);

        Tuple3<Long, Long, TablePath> lakeTieringInfo = null;
        // report heartbeat with request table to fluss coordinator
        LOG.info(
                "currentFinishedTables: {}, currentFailedTableEpochs: {}, tieringTableEpochs: {}",
                currentFinishedTables,
                currentFailedTableEpochs,
                tieringTableEpochs);

        if (pendingSplits.isEmpty() && !readersAwaitingSplit.isEmpty()) {
            LakeTieringHeartbeatResponse heartbeatResponse =
                    waitHeartbeatResponse(
                            coordinatorGateway.lakeTieringHeartbeat(
                                    heartBeatWithRequestNewTieringTable(tieringHeartbeatRequest)));
            if (heartbeatResponse.hasTieringTable()) {
                PbLakeTieringTableInfo tieringTable = heartbeatResponse.getTieringTable();
                lakeTieringInfo =
                        Tuple3.of(
                                tieringTable.getTableId(),
                                tieringTable.getTieringEpoch(),
                                TablePath.of(
                                        tieringTable.getTablePath().getDatabaseName(),
                                        tieringTable.getTablePath().getTableName()));
                tieringTableEpochs.put(lakeTieringInfo.f0, lakeTieringInfo.f1);
                tableCoordinatorEpochs.put(
                        lakeTieringInfo.f0, heartbeatResponse.getCoordinatorEpoch());
                LOG.info("Tiering table {} has been requested.", lakeTieringInfo);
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
                .filter(tableId -> !tieringTableEpochs.containsKey(tableId))
                .forEach(tableCoordinatorEpochs::remove);
        return lakeTieringInfo;
    }

    private void generateTieringSplits(Tuple3<Long, Long, TablePath> tieringTable)
            throws FlinkRuntimeException {
        if (tieringTable == null || waitsToRetry(tieringTable)) {
            return;
        }
        long start = System.currentTimeMillis();
        LOG.info("Generate Tiering splits for table {}.", tieringTable.f2);
        try {
            TablePath tablePath = tieringTable.f2;
            final TableInfo tableInfo = flussAdmin.getTableInfo(tablePath).get();
            if (lakeTieringFactory instanceof TieringTableValidator) {
                ((TieringTableValidator) lakeTieringFactory).validateTable(tableInfo);
            }
            List<TieringSplit> tieringSplits = splitGenerator.generateTableSplits(tableInfo);
            if (tieringSplits.isEmpty()
                    && lakeTieringConfig.get(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED)
                    && lakeTieringFactory.supportsPartitionMarkDone()
                    && tableInfo.isPartitioned()) {
                // Let the committer check the lake table options without lake I/O here.
                tieringSplits = new ArrayList<>();
                tieringSplits.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableInfo.getTableId(), 0),
                                null,
                                0L,
                                0L,
                                1,
                                true));
            }
            // shuffle tiering split to avoid splits tiering skew
            // after introduce tiering max duration
            Collections.shuffle(tieringSplits);
            List<TieringSplit> splitsWithMetadata = populateTieringRoundMetadata(tieringSplits);
            LOG.info(
                    "Generate Tiering {} splits for table {} with cost {}ms.",
                    splitsWithMetadata.size(),
                    tieringTable.f2,
                    System.currentTimeMillis() - start);
            if (splitsWithMetadata.isEmpty()) {
                LOG.info(
                        "Generate Tiering splits for table {} is empty, no need to tier data.",
                        tieringTable.f2.getTableName());
                tieringTableEpochs.remove(tieringTable.f0);
                finishedTables.put(tieringTable.f0, TieringFinishInfo.from(tieringTable.f1));
                // An empty round has no split or completion event to drive the next table.
                requestTableAndAssign(EMPTY_TABLE_POLL_DELAY_MS);
            } else {
                pendingSplits.addAll(splitsWithMetadata);

                timerService.schedule(
                        () ->
                                context.runInCoordinatorThread(
                                        () ->
                                                handleTableTieringReachMaxDuration(
                                                        tablePath,
                                                        tieringTable.f0,
                                                        tieringTable.f1)),

                        // for simplicity, we use the freshness as
                        tableInfo.getTableConfig().getDataLakeFreshness().toMillis(),
                        TimeUnit.MILLISECONDS);
            }
        } catch (Exception e) {
            LOG.warn("Fail to generate Tiering splits for table {}.", tieringTable.f2, e);
            failedTableEpochs.put(tieringTable.f0, tieringTable.f1);
            tieringTableEpochs.remove(tieringTable.f0);
            roundFailed(tieringTable.f0);
        }
    }

    /**
     * Plans the round of a table whose rounds failed in a row only once its retry delay passed, so
     * a round that fails at once does not run again in a loop. Until then the table stays this
     * service's and other tables are tiered.
     */
    private boolean waitsToRetry(Tuple3<Long, Long, TablePath> tieringTable) {
        Long retryAt = retryAtMs.get(tieringTable.f0);
        long waitMs = retryAt == null ? 0 : retryAt - System.currentTimeMillis();
        if (waitMs <= 0) {
            retryAtMs.remove(tieringTable.f0);
            return false;
        }
        LOG.info(
                "The round of table {} is planned in {} ms, as its last {} rounds failed.",
                tieringTable.f2,
                waitMs,
                consecutiveFailedRounds.getFailures(tieringTable.f0));
        timerService.schedule(
                () ->
                        context.runInCoordinatorThread(
                                () -> {
                                    // not after a failover, which failed the round
                                    if (!closed
                                            && tieringTable.f1.equals(
                                                    tieringTableEpochs.get(tieringTable.f0))) {
                                        retryAtMs.remove(tieringTable.f0);
                                        generateTieringSplits(tieringTable);
                                        assignSplits();
                                    }
                                }),
                waitMs,
                TimeUnit.MILLISECONDS);
        requestTableAndAssign(EMPTY_TABLE_POLL_DELAY_MS);
        return true;
    }

    /**
     * Returns the wait before the next round of a table whose last {@code failures} rounds failed.
     */
    @VisibleForTesting
    static long retryDelayMs(int failures) {
        // the first retry runs at once, as after a commit that lost a race with another engine
        if (failures < 2) {
            return 0;
        }
        return Math.min(MAX_RETRY_DELAY_MS, FIRST_RETRY_DELAY_MS << Math.min(failures - 2, 20));
    }

    private void roundFailed(long tableId) {
        long delayMs = retryDelayMs(consecutiveFailedRounds.recordFailure(tableId));
        if (delayMs > 0) {
            retryAtMs.put(tableId, System.currentTimeMillis() + delayMs);
        }
    }

    private void roundFinished(long tableId) {
        consecutiveFailedRounds.recordSuccess(tableId);
        retryAtMs.remove(tableId);
    }

    @VisibleForTesting
    int getConsecutiveFailedRounds(long tableId) {
        return consecutiveFailedRounds.getFailures(tableId);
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
        if (numberOfSplits == 0) {
            return Collections.emptyList();
        }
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
                // neither part of tieringTableEpochs nor of failedTableEpochs at close time.
                // Without flushing it explicitly, its completion would never reach the coordinator
                // and the table remains in the Tiering state until the tiering service timeout
                // expires. Tables that are still in flight are reported as failed so that the
                // coordinator reschedules them.
                Map<Long, TieringFinishInfo> currentFinishedTables = new HashMap<>(finishedTables);
                Map<Long, Long> currentFailedTableEpochs = new HashMap<>(failedTableEpochs);
                currentFailedTableEpochs.putAll(tieringTableEpochs);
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
                Map<Long, Long> tieringTableEpochs,
                Map<Long, TieringFinishInfo> finishedTables,
                Map<Long, Long> failedTableEpochs,
                Function<Long, Integer> coordinatorEpoch) {
            if (!tieringTableEpochs.isEmpty()) {
                heartbeatRequest.addAllTieringTables(
                        toPbHeartbeatReqForTable(tieringTableEpochs, coordinatorEpoch));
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

    private static class TieringFinishInfo {
        /** The epoch of the tiering operation for this table. */
        final long tieringEpoch;

        /**
         * Whether this table was force finished due to reaching the maximum tiering duration. When
         * a table's tiering operation exceeds the max duration (data lake freshness), it will be
         * force finished to prevent it from blocking other tables' tiering operations.
         */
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
