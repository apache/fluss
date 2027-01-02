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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.cluster.rebalance.RebalancePlanForBucket;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FencedLeaderEpochException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.IneligibleReplicaException;
import org.apache.fluss.exception.InvalidCoordinatorException;
import org.apache.fluss.exception.InvalidUpdateVersionException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.RebalanceFailureException;
import org.apache.fluss.exception.ServerNotExistException;
import org.apache.fluss.exception.ServerTagAlreadyExistException;
import org.apache.fluss.exception.ServerTagNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TabletServerNotAvailableException;
import org.apache.fluss.exception.UnknownServerException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.AbortBulkLoadResponse;
import org.apache.fluss.rpc.messages.AddServerTagByRackResponse;
import org.apache.fluss.rpc.messages.AddServerTagResponse;
import org.apache.fluss.rpc.messages.AdjustIsrResponse;
import org.apache.fluss.rpc.messages.BeginBulkLoadResponse;
import org.apache.fluss.rpc.messages.CancelRebalanceResponse;
import org.apache.fluss.rpc.messages.CommitBulkLoadResponse;
import org.apache.fluss.rpc.messages.CommitKvSnapshotResponse;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotResponse;
import org.apache.fluss.rpc.messages.CommitRemoteLogManifestResponse;
import org.apache.fluss.rpc.messages.ControlledShutdownResponse;
import org.apache.fluss.rpc.messages.ListRebalanceProgressResponse;
import org.apache.fluss.rpc.messages.PbCommitLakeTableSnapshotRespForTable;
import org.apache.fluss.rpc.messages.RebalanceResponse;
import org.apache.fluss.rpc.messages.RemoveServerTagByRackResponse;
import org.apache.fluss.rpc.messages.RemoveServerTagResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.coordinator.bulkload.BulkLoadManager;
import org.apache.fluss.server.coordinator.event.AbortBulkLoadEvent;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.coordinator.event.AddServerTagByRackEvent;
import org.apache.fluss.server.coordinator.event.AddServerTagEvent;
import org.apache.fluss.server.coordinator.event.AdjustIsrReceivedEvent;
import org.apache.fluss.server.coordinator.event.BeginBulkLoadEvent;
import org.apache.fluss.server.coordinator.event.CancelRebalanceEvent;
import org.apache.fluss.server.coordinator.event.CheckRebalanceTimeoutEvent;
import org.apache.fluss.server.coordinator.event.CommitBulkLoadBucketEvent;
import org.apache.fluss.server.coordinator.event.CommitBulkLoadEvent;
import org.apache.fluss.server.coordinator.event.CommitKvSnapshotEvent;
import org.apache.fluss.server.coordinator.event.CommitLakeTableSnapshotEvent;
import org.apache.fluss.server.coordinator.event.CommitRemoteLogManifestEvent;
import org.apache.fluss.server.coordinator.event.ControlledShutdownEvent;
import org.apache.fluss.server.coordinator.event.CoordinatorEvent;
import org.apache.fluss.server.coordinator.event.CoordinatorEventManager;
import org.apache.fluss.server.coordinator.event.CreatePartitionEvent;
import org.apache.fluss.server.coordinator.event.CreateTableEvent;
import org.apache.fluss.server.coordinator.event.DeadCoordinatorEvent;
import org.apache.fluss.server.coordinator.event.DeadTabletServerEvent;
import org.apache.fluss.server.coordinator.event.DeleteReplicaResponseReceivedEvent;
import org.apache.fluss.server.coordinator.event.DropPartitionEvent;
import org.apache.fluss.server.coordinator.event.DropTableEvent;
import org.apache.fluss.server.coordinator.event.EventProcessor;
import org.apache.fluss.server.coordinator.event.FencedCoordinatorEvent;
import org.apache.fluss.server.coordinator.event.ListRebalanceProgressEvent;
import org.apache.fluss.server.coordinator.event.NewCoordinatorEvent;
import org.apache.fluss.server.coordinator.event.NewTabletServerEvent;
import org.apache.fluss.server.coordinator.event.NotifyKvSnapshotOffsetEvent;
import org.apache.fluss.server.coordinator.event.NotifyLakeTableOffsetEvent;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrRequestContext;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrResponseReceivedEvent;
import org.apache.fluss.server.coordinator.event.RebalanceEvent;
import org.apache.fluss.server.coordinator.event.ReclaimTableBulkLoadMetadataEvent;
import org.apache.fluss.server.coordinator.event.ReconcileRebalanceTaskEvent;
import org.apache.fluss.server.coordinator.event.RecoverRebalanceEvent;
import org.apache.fluss.server.coordinator.event.RemoveServerTagByRackEvent;
import org.apache.fluss.server.coordinator.event.RemoveServerTagEvent;
import org.apache.fluss.server.coordinator.event.ResumeDropEvent;
import org.apache.fluss.server.coordinator.event.RetryOfflineLeaderEvent;
import org.apache.fluss.server.coordinator.event.SchemaChangeEvent;
import org.apache.fluss.server.coordinator.event.TableRegistrationChangeEvent;
import org.apache.fluss.server.coordinator.event.watcher.CoordinatorChangeWatcher;
import org.apache.fluss.server.coordinator.event.watcher.TableChangeWatcher;
import org.apache.fluss.server.coordinator.event.watcher.TabletServerChangeWatcher;
import org.apache.fluss.server.coordinator.lease.KvSnapshotLeaseManager;
import org.apache.fluss.server.coordinator.rebalance.RebalanceExecutor;
import org.apache.fluss.server.coordinator.rebalance.RebalanceManager;
import org.apache.fluss.server.coordinator.remote.RemoteStorageCleaner;
import org.apache.fluss.server.coordinator.statemachine.ReplicaLeaderElection.ControlledShutdownLeaderElection;
import org.apache.fluss.server.coordinator.statemachine.ReplicaLeaderElection.ReassignmentLeaderElection;
import org.apache.fluss.server.coordinator.statemachine.ReplicaStateMachine;
import org.apache.fluss.server.coordinator.statemachine.TableBucketStateMachine;
import org.apache.fluss.server.entity.AdjustIsrResultForBucket;
import org.apache.fluss.server.entity.CommitLakeTableSnapshotsData;
import org.apache.fluss.server.entity.CommitRemoteLogManifestData;
import org.apache.fluss.server.entity.DeleteReplicaResultForBucket;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshotStore;
import org.apache.fluss.server.metadata.CoordinatorMetadataCache;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metrics.group.CoordinatorMetricGroup;
import org.apache.fluss.server.utils.ServerRpcMessageUtils;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.server.zk.data.CoordinatorAddress;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.RebalanceTask;
import org.apache.fluss.server.zk.data.RemoteLogManifestHandle;
import org.apache.fluss.server.zk.data.ServerTags;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TabletServerRegistration;
import org.apache.fluss.server.zk.data.ZkData.PartitionIdsZNode;
import org.apache.fluss.server.zk.data.ZkData.TableIdsZNode;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadTarget;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadTransaction;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.AutoPartitionStrategy;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.Scheduler;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.stream.Collectors;

import static org.apache.fluss.server.coordinator.statemachine.BucketState.OfflineBucket;
import static org.apache.fluss.server.coordinator.statemachine.BucketState.OnlineBucket;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.NewReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.NonExistentReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.OfflineReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.OnlineReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaDeletionStarted;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaDeletionSuccessful;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaMigrationStarted;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeAdjustIsrResponse;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeListRebalanceProgressResponse;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeRebalanceResponse;
import static org.apache.fluss.shaded.guava32.com.google.common.collect.Sets.intersection;
import static org.apache.fluss.utils.concurrent.FutureUtils.completeFromCallable;

/** An implementation for {@link EventProcessor}. */
@NotThreadSafe
public class CoordinatorEventProcessor implements EventProcessor, RebalanceExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorEventProcessor.class);

    private final ZooKeeperClient zooKeeperClient;
    private final Configuration conf;
    private final ExecutorService ioExecutor;
    private final CoordinatorContext coordinatorContext;
    private final ReplicaCapacityController replicaCapacityController;
    private final ReplicaStateMachine replicaStateMachine;
    private final TableBucketStateMachine tableBucketStateMachine;
    private final CoordinatorEventManager coordinatorEventManager;
    private final MetadataManager metadataManager;
    private final TableManager tableManager;
    private final TableLifecycleThrottler lifecycleThrottler;
    private final AutoPartitionManager autoPartitionManager;
    private final LakeTableTieringManager lakeTableTieringManager;
    private final TableChangeWatcher tableChangeWatcher;
    private final CoordinatorChannelManager coordinatorChannelManager;
    private final CoordinatorChangeWatcher coordinatorChangeWatcher;
    private final TabletServerChangeWatcher tabletServerChangeWatcher;
    private final CoordinatorMetadataCache serverMetadataCache;
    private final CoordinatorRequestBatch coordinatorRequestBatch;
    private final String internalListenerName;
    private final CoordinatorMetricGroup coordinatorMetricGroup;
    private final RebalanceManager rebalanceManager;
    private final Scheduler scheduler;
    private final long zkRetryDelayMs;
    private final long offlineLeaderRetryDelayMs;
    private final CompletedSnapshotStoreManager completedSnapshotStoreManager;
    private final PositionIndexRetentionManager positionIndexRetentionManager;
    private final LakeTableHelper lakeTableHelper;
    // Tracks the exact assignment last confirmed in ZooKeeper for an active rebalance bucket. A
    // write attempt invalidates the entry before it starts.
    private final Map<TableBucket, List<Integer>> assignmentPersistenceByBucket = new HashMap<>();
    private ScheduledFuture<?> offlineLeaderRetryTask;
    private final BulkLoadManager bulkLoadManager;
    private final int bulkLoadMaxTargets;
    private final long bulkLoadResultRetentionMs;

    private final Map<Long, Set<Integer>> pendingTombstoneRetries = new HashMap<>();
    @Nullable private ScheduledFuture<?> tombstoneRetryTask;

    private static final class RetryPartitionTombstones implements CoordinatorEvent {}

    private static final class FailedPartitionTombstones implements CoordinatorEvent {
        private final int serverId;
        private final Set<Long> tableIds;

        private FailedPartitionTombstones(int serverId, Set<Long> tableIds) {
            this.serverId = serverId;
            this.tableIds = tableIds;
        }
    }

    public CoordinatorEventProcessor(
            ZooKeeperClient zooKeeperClient,
            CoordinatorMetadataCache serverMetadataCache,
            CoordinatorChannelManager coordinatorChannelManager,
            CoordinatorContext coordinatorContext,
            ReplicaCapacityController replicaCapacityController,
            AutoPartitionManager autoPartitionManager,
            LakeTableTieringManager lakeTableTieringManager,
            CoordinatorMetricGroup coordinatorMetricGroup,
            Configuration conf,
            ExecutorService ioExecutor,
            MetadataManager metadataManager,
            KvSnapshotLeaseManager kvSnapshotLeaseManager,
            Scheduler scheduler,
            Clock clock) {
        this.zooKeeperClient = zooKeeperClient;
        this.conf = conf;
        this.serverMetadataCache = serverMetadataCache;
        this.coordinatorChannelManager = coordinatorChannelManager;
        this.coordinatorContext = coordinatorContext;
        this.replicaCapacityController = replicaCapacityController;
        this.coordinatorEventManager = new CoordinatorEventManager(this, coordinatorMetricGroup);
        this.rebalanceManager =
                new RebalanceManager(
                        this,
                        zooKeeperClient,
                        coordinatorEventManager,
                        clock,
                        conf,
                        scheduler,
                        ioExecutor);
        CoordinatorRequestBatch replicaRequestBatch =
                new CoordinatorRequestBatch(
                        coordinatorChannelManager,
                        coordinatorEventManager,
                        coordinatorContext,
                        rebalanceManager::getExecutionKey);
        this.replicaStateMachine =
                new ReplicaStateMachine(coordinatorContext, replicaRequestBatch, zooKeeperClient);
        CoordinatorRequestBatch bucketRequestBatch =
                new CoordinatorRequestBatch(
                        coordinatorChannelManager,
                        coordinatorEventManager,
                        coordinatorContext,
                        rebalanceManager::getExecutionKey);
        this.tableBucketStateMachine =
                new TableBucketStateMachine(
                        coordinatorContext, bucketRequestBatch, zooKeeperClient);
        this.metadataManager = metadataManager;

        this.lifecycleThrottler = new TableLifecycleThrottler(coordinatorEventManager, clock, conf);
        this.tableManager =
                new TableManager(
                        metadataManager,
                        coordinatorContext,
                        replicaCapacityController,
                        replicaStateMachine,
                        tableBucketStateMachine,
                        new RemoteStorageCleaner(conf, ioExecutor),
                        ioExecutor,
                        lifecycleThrottler);
        this.coordinatorChangeWatcher =
                new CoordinatorChangeWatcher(zooKeeperClient, coordinatorEventManager);
        this.tableChangeWatcher =
                new TableChangeWatcher(
                        zooKeeperClient, coordinatorEventManager, lifecycleThrottler);
        this.tabletServerChangeWatcher =
                new TabletServerChangeWatcher(zooKeeperClient, coordinatorEventManager);
        this.coordinatorRequestBatch =
                new CoordinatorRequestBatch(
                        coordinatorChannelManager,
                        coordinatorEventManager,
                        coordinatorContext,
                        rebalanceManager::getExecutionKey);

        this.completedSnapshotStoreManager =
                new CompletedSnapshotStoreManager(
                        conf.getInt(ConfigOptions.KV_MAX_RETAINED_SNAPSHOTS),
                        ioExecutor,
                        zooKeeperClient,
                        coordinatorMetricGroup,
                        kvSnapshotLeaseManager::snapshotLeaseExist);
        this.autoPartitionManager = autoPartitionManager;
        this.lakeTableTieringManager = lakeTableTieringManager;
        this.coordinatorMetricGroup = coordinatorMetricGroup;
        this.internalListenerName = conf.getString(ConfigOptions.INTERNAL_LISTENER_NAME);
        this.offlineLeaderRetryDelayMs =
                conf.get(ConfigOptions.COORDINATOR_OFFLINE_LEADER_RETRY_DELAY).toMillis();
        if (offlineLeaderRetryDelayMs <= 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s must be positive, but was %d ms.",
                            ConfigOptions.COORDINATOR_OFFLINE_LEADER_RETRY_DELAY.key(),
                            offlineLeaderRetryDelayMs));
        }
        this.scheduler = scheduler;
        this.bulkLoadManager =
                new BulkLoadManager(
                        zooKeeperClient, coordinatorContext.getCoordinatorZkVersion(), ioExecutor);
        this.bulkLoadMaxTargets = conf.get(ConfigOptions.COORDINATOR_BULKLOAD_MAX_TARGETS);
        this.bulkLoadResultRetentionMs =
                conf.get(ConfigOptions.COORDINATOR_BULKLOAD_RESULT_RETENTION).toMillis();
        this.zkRetryDelayMs = conf.get(ConfigOptions.ZOOKEEPER_RETRY_WAIT).toMillis();
        this.ioExecutor = ioExecutor;
        this.positionIndexRetentionManager =
                new PositionIndexRetentionManager(zooKeeperClient, ioExecutor);
        this.lakeTableHelper = new LakeTableHelper(zooKeeperClient, positionIndexRetentionManager);
    }

    public CoordinatorEventManager getCoordinatorEventManager() {
        return coordinatorEventManager;
    }

    public RebalanceManager getRebalanceManager() {
        return rebalanceManager;
    }

    public CoordinatorContext getCoordinatorContext() {
        return coordinatorContext;
    }

    private BeginBulkLoadResponse processBeginBulkLoad(BeginBulkLoadEvent event) throws Exception {
        long tableId = coordinatorContext.getTableIdByPath(event.tablePath);
        TableInfo table = getActiveBulkLoadTable(tableId);
        if (table == null) {
            throw new TableNotExistException("Table " + event.tablePath + " does not exist.");
        }
        return bulkLoadManager.begin(
                table,
                event.bulkLoadId,
                event.partitionNames,
                bulkLoadMaxTargets,
                name -> getBulkLoadPartitionTarget(table, name));
    }

    private @Nullable BulkLoadTarget getBulkLoadPartitionTarget(TableInfo table, String name) {
        Long partitionId =
                coordinatorContext
                        .getPartitionId(PhysicalTablePath.of(table.getTablePath(), name))
                        .orElse(null);
        if (partitionId == null) {
            return null;
        }
        TablePartition tablePartition = new TablePartition(table.getTableId(), partitionId);
        Integer bucketCount = coordinatorContext.getPartitionBucketCount(tablePartition);
        if (bucketCount == null
                || coordinatorContext.isPartitionQueuedForDeletion(tablePartition)) {
            return null;
        }
        PartitionInfo partition = coordinatorContext.getPartitionInfoById(partitionId);
        return new BulkLoadTarget(
                partitionId, name, bucketCount, partition.getRemoteDataDir(), false);
    }

    private CommitBulkLoadResponse processCommitBulkLoad(CommitBulkLoadEvent event)
            throws Exception {
        return new CommitBulkLoadResponse()
                .setStatus(
                        bulkLoadManager.finishTransaction(
                                event.tableId,
                                event.bulkLoadId,
                                BulkLoadTransaction.COMMITTED,
                                null,
                                getActiveBulkLoadTable(event.tableId),
                                this::isBulkLoadPartitionActive));
    }

    private AbortBulkLoadResponse processAbortBulkLoad(AbortBulkLoadEvent event) throws Exception {
        return new AbortBulkLoadResponse()
                .setStatus(
                        bulkLoadManager.finishTransaction(
                                event.tableId,
                                event.bulkLoadId,
                                BulkLoadTransaction.ABORTED,
                                event.abortMessage,
                                getActiveBulkLoadTable(event.tableId),
                                this::isBulkLoadPartitionActive));
    }

    private void processReclaimTableBulkLoadMetadata(ReclaimTableBulkLoadMetadataEvent event) {
        try {
            bulkLoadManager.reclaimTableBulkLoadMetadata(
                    event.tableId,
                    event.retentionCutoff,
                    getActiveBulkLoadTable(event.tableId) == null,
                    coordinatorContext.hasPendingBulkLoadPublication(event.tableId));
            event.getResultFuture().complete(null);
        } catch (Exception e) {
            event.getResultFuture().completeExceptionally(e);
        }
    }

    private @Nullable TableInfo getActiveBulkLoadTable(long tableId) {
        return coordinatorContext.isTableQueuedForDeletion(tableId)
                ? null
                : coordinatorContext.getTableInfoById(tableId);
    }

    private boolean isBulkLoadPartitionActive(TablePartition partition) {
        return coordinatorContext.containsPartitionId(partition.getPartitionId())
                && !coordinatorContext.isPartitionQueuedForDeletion(partition);
    }

    private void processCommitBulkLoadBucket(CommitBulkLoadBucketEvent event) {
        CompletedSnapshot snapshot = event.snapshot;
        TableBucket bucket = snapshot.getTableBucket();
        try {
            requireVerifiedBulkLoadRole(bucket);
            Optional<LeaderAndIsr> published;
            try {
                published =
                        zooKeeperClient.commitBulkLoadBucket(
                                event.transaction,
                                event.target,
                                bucket,
                                new BucketSnapshot(
                                        snapshot.getSnapshotID(),
                                        snapshot.getLogOffset(),
                                        snapshot.getMetadataFilePath().toString()),
                                event.tableVersion,
                                event.partitionVersion,
                                event.coordinatorEpochVersion);
            } catch (NetworkException unconfirmed) {
                coordinatorContext.setBulkLoadPublicationPending(bucket, true);
                scheduleBulkLoadVerification(event);
                throw unconfirmed;
            }
            if (!published.isPresent()) {
                event.getResultFuture().complete(null);
                return;
            }
            coordinatorContext.putBucketLeaderAndIsr(bucket, published.get());
            notifyOnlineReplicas(bucket);
        } catch (Throwable failure) {
            event.getResultFuture().completeExceptionally(failure);
            return;
        }

        try {
            event.snapshotStore.registerImportedSnapshot(snapshot);
            event.getResultFuture().complete(null);
        } catch (Exception failure) {
            event.getResultFuture()
                    .completeExceptionally(
                            new UnknownServerException(
                                    "BulkLoad snapshot "
                                            + snapshot.getSnapshotID()
                                            + " for "
                                            + bucket
                                            + " was committed, but local registration failed.",
                                    failure));
        }
    }

    private void requireVerifiedBulkLoadRole(TableBucket bucket) {
        if (coordinatorContext.isBulkLoadPublicationPending(bucket)) {
            throw new NetworkException("Verifying BulkLoad publication for " + bucket);
        }
    }

    private void scheduleBulkLoadVerification(CommitBulkLoadBucketEvent commit) {
        scheduler.scheduleOnce(
                "verify-bulk-load-publication",
                () -> ioExecutor.execute(() -> verifyBulkLoadPublication(commit)),
                zkRetryDelayMs);
    }

    private void verifyBulkLoadPublication(CommitBulkLoadBucketEvent commit) {
        TableBucket bucket = commit.snapshot.getTableBucket();
        BulkLoadVerificationResult verification;
        try {
            boolean committed =
                    zooKeeperClient.checkBulkLoadBucketCommitted(commit.transaction.data(), bucket);
            boolean importStillSelected =
                    committed
                            && zooKeeperClient
                                    .getSelectedRecoverySnapshotId(bucket)
                                    .filter(id -> id == commit.snapshot.getSnapshotID())
                                    .isPresent();
            verification =
                    new BulkLoadVerificationResult(
                            commit,
                            committed,
                            importStillSelected,
                            zooKeeperClient.getLeaderAndIsr(bucket).orElse(null),
                            null);
        } catch (Exception failure) {
            verification = BulkLoadVerificationResult.failed(commit, failure);
        }
        coordinatorEventManager.put(verification);
    }

    private void processBulkLoadVerification(BulkLoadVerificationResult verification) {
        CommitBulkLoadBucketEvent commit = verification.commit;
        TableBucket bucket = commit.snapshot.getTableBucket();
        if (coordinatorContext.isToBeDeleted(bucket)
                || coordinatorContext.getAssignment(bucket).isEmpty()) {
            coordinatorContext.setBulkLoadPublicationPending(bucket, false);
            return;
        }
        LeaderAndIsr role = verification.role;
        if (verification.failure != null || role == null) {
            LOG.debug(
                    "BulkLoad publication for {} is still unconfirmed.",
                    bucket,
                    verification.failure);
            scheduleBulkLoadVerification(commit);
            return;
        }
        coordinatorContext.setBulkLoadPublicationPending(bucket, false);
        coordinatorContext.putBucketLeaderAndIsr(bucket, role);
        // Replica and bucket states retain offline transitions even while role writes are paused.
        if (coordinatorContext.shuttingDownTabletServers().contains(role.leader())) {
            tableBucketStateMachine.handleStateChange(
                    Collections.singleton(bucket),
                    OnlineBucket,
                    new ControlledShutdownLeaderElection());
        } else if (coordinatorContext.getBucketState(bucket) == OfflineBucket) {
            tableBucketStateMachine.handleStateChange(Collections.singleton(bucket), OnlineBucket);
            // Finish a deferred election before removing the offline leader from the ISR.
            if (coordinatorContext.getBucketState(bucket) == OfflineBucket
                    && coordinatorContext.getAssignment(bucket).stream()
                            .anyMatch(id -> isTargetReplicaReadyToLead(bucket, role, id))) {
                coordinatorContext.setBulkLoadPublicationPending(bucket, true);
                scheduleBulkLoadVerification(commit);
                return;
            }
        }
        LeaderAndIsr beforeRemoval = coordinatorContext.getBucketLeaderAndIsr(bucket).get();
        List<TableBucketReplica> offline =
                beforeRemoval.isr().stream()
                        .map(id -> new TableBucketReplica(bucket, id))
                        .filter(
                                replica ->
                                        coordinatorContext.getReplicaState(replica)
                                                == OfflineReplica)
                        .collect(Collectors.toList());
        if (!offline.isEmpty()) {
            replicaStateMachine.handleStateChanges(offline, OfflineReplica);
            if (coordinatorContext.getBucketLeaderAndIsr(bucket).get().bucketEpoch()
                    == beforeRemoval.bucketEpoch()) {
                // The state machine updates its cache only after the ISR write succeeds.
                coordinatorContext.setBulkLoadPublicationPending(bucket, true);
                scheduleBulkLoadVerification(commit);
                return;
            }
        }
        if (verification.importStillSelected) {
            notifyOnlineReplicas(bucket);
        }
        if (verification.committed) {
            try {
                commit.snapshotStore.registerImportedSnapshot(commit.snapshot);
            } catch (Exception failure) {
                LOG.warn(
                        "Failed to register committed BulkLoad snapshot {} for {}.",
                        commit.snapshot.getSnapshotID(),
                        bucket,
                        failure);
            }
        }
    }

    private static final class BulkLoadVerificationResult implements CoordinatorEvent {
        final CommitBulkLoadBucketEvent commit;
        final boolean committed;
        final boolean importStillSelected;
        @Nullable final LeaderAndIsr role;
        @Nullable final Exception failure;

        private BulkLoadVerificationResult(
                CommitBulkLoadBucketEvent commit,
                boolean committed,
                boolean importStillSelected,
                @Nullable LeaderAndIsr role,
                @Nullable Exception failure) {
            this.commit = commit;
            this.committed = committed;
            this.importStillSelected = importStillSelected;
            this.role = role;
            this.failure = failure;
        }

        static BulkLoadVerificationResult failed(
                CommitBulkLoadBucketEvent commit, Exception failure) {
            return new BulkLoadVerificationResult(commit, false, false, null, failure);
        }
    }

    private void notifyOnlineReplicas(TableBucket bucket) {
        List<TableBucketReplica> replicas = new ArrayList<>();
        for (int replica : coordinatorContext.getAssignment(bucket)) {
            if (coordinatorContext.isReplicaOnline(replica, bucket)) {
                replicas.add(new TableBucketReplica(bucket, replica));
            }
        }
        replicaStateMachine.handleStateChanges(replicas, OnlineReplica);
    }

    @VisibleForTesting
    TableLifecycleThrottler getLifecycleThrottler() {
        return lifecycleThrottler;
    }

    @VisibleForTesting
    boolean hasOfflineLeaderRetryTaskScheduled() {
        return offlineLeaderRetryTask != null;
    }

    public void startup() {
        CoordinatorAddress coordinatorAddress = getCoordinatorLeaderAddress();
        coordinatorContext.setCoordinatorServerId(coordinatorAddress.getId());
        coordinatorContext.setCoordinatorServerInfo(
                new ServerInfo(
                        0,
                        null, // For coordinatorServer, no rack info
                        coordinatorAddress.getEndpoints(),
                        ServerType.COORDINATOR));
        // start watchers first so that we won't miss node in zk;
        coordinatorChangeWatcher.start();
        tabletServerChangeWatcher.start();
        tableChangeWatcher.start();
        LOG.info("Initializing coordinator context.");
        try {
            initCoordinatorContext();
        } catch (Exception e) {
            throw new FlussRuntimeException("Fail to initialize coordinator context.", e);
        }

        lifecycleThrottler.start();

        // start table manager
        tableManager.startup();

        // start the event manager which will then process the event
        coordinatorEventManager.start();

        // start rebalance manager.
        rebalanceManager.startup();
        bulkLoadManager.startMetadataReclamation(
                scheduler, coordinatorEventManager, bulkLoadResultRetentionMs);
    }

    public void shutdown() {
        bulkLoadManager.stopMetadataReclamation();
        clearOfflineLeaderRetryTask();
        // Cancel periodic event producers before stopping the event loop.
        rebalanceManager.stopTimeoutChecker();
        // close the event manager
        coordinatorEventManager.close();
        clearPartitionTombstoneRetries();
        rebalanceManager.close();
        onShutdown();
        assignmentPersistenceByBucket.clear();
        coordinatorContext.resetContext();
        updateObservedKvLeaderReplicaCount();
    }

    private CoordinatorAddress getCoordinatorLeaderAddress() {
        try {
            return zooKeeperClient
                    .getCoordinatorLeaderAddress()
                    .orElseGet(
                            () -> {
                                LOG.error("Coordinator server address is empty in zookeeper.");
                                throw new FlussRuntimeException(
                                        "Coordinator server address is empty in zookeeper.");
                            });
        } catch (Exception e) {
            throw new FlussRuntimeException("Get coordinator address failed.", e);
        }
    }

    public int getCoordinatorEpoch() {
        return coordinatorContext.getCoordinatorEpoch();
    }

    /** The ZK version of the coordinator epoch znode, used for epoch fencing of ZK mutations. */
    public int getCoordinatorZkVersion() {
        return coordinatorContext.getCoordinatorZkVersion();
    }

    private void initCoordinatorContext() throws Exception {
        clearPartitionTombstoneRetries();
        assignmentPersistenceByBucket.clear();
        long start = System.currentTimeMillis();
        // get all coordinator servers
        List<String> currentCoordinatorServers = zooKeeperClient.getCoordinatorServerList();
        coordinatorContext.setLiveCoordinators(
                zooKeeperClient.getCoordinatorServers(currentCoordinatorServers).values());
        LOG.info("Load coordinator servers success when initializing coordinator context.");

        // get all tablet server's
        int[] currentServers = zooKeeperClient.getSortedTabletServerList();
        List<ServerInfo> tabletServerInfos = new ArrayList<>();
        List<ServerNode> internalServerNodes = new ArrayList<>();

        long start4loadTabletServer = System.currentTimeMillis();
        Map<Integer, TabletServerRegistration> tabletServerRegistrations =
                zooKeeperClient.getTabletServers(currentServers);
        for (int server : currentServers) {
            TabletServerRegistration registration = tabletServerRegistrations.get(server);
            ServerInfo serverInfo = registration.toServerInfo(server);
            // Get internal listener endpoint to send request to tablet server.
            Endpoint internalEndpoint = serverInfo.endpoint(internalListenerName);
            if (internalEndpoint == null) {
                LOG.error(
                        "Can not find endpoint for listener name {} for tablet server {}",
                        internalListenerName,
                        serverInfo);
                continue;
            }
            tabletServerInfos.add(serverInfo);
            internalServerNodes.add(
                    new ServerNode(
                            server,
                            internalEndpoint.getHost(),
                            internalEndpoint.getPort(),
                            ServerType.TABLET_SERVER));
        }

        coordinatorContext.setLiveTabletServers(tabletServerInfos);
        LOG.info(
                "Load tablet servers success in {}ms when initializing coordinator context.",
                System.currentTimeMillis() - start4loadTabletServer);

        // init tablet server channels
        coordinatorChannelManager.startup(internalServerNodes);

        // load server tags.
        zooKeeperClient
                .getServerTags()
                .ifPresent(tags -> coordinatorContext.initSeverTags(tags.getServerTags()));

        // load all tables
        long start4loadTables = System.currentTimeMillis();
        List<TableInfo> autoPartitionTables = new ArrayList<>();
        List<Tuple2<TableInfo, Long>> lakeTables = new ArrayList<>();
        Set<TablePath> tablePathSet = new HashSet<>();
        for (String database : metadataManager.listDatabases()) {
            for (String tableName : metadataManager.listTables(database)) {
                tablePathSet.add(TablePath.of(database, tableName));
            }
        }
        Map<TablePath, TableInfo> tablePath2TableInfoMap = metadataManager.getTables(tablePathSet);
        Map<TablePath, Schema> indexedTableSchemas =
                tablePath2TableInfoMap.values().stream()
                        .filter(info -> !info.getSchema().getIndexes().isEmpty())
                        .collect(Collectors.toMap(TableInfo::getTablePath, TableInfo::getSchema));
        Map<TablePath, Map<String, IndexRegistration>> registrations =
                zooKeeperClient.getIndexRegistrationsForTables(indexedTableSchemas);
        List<TablePath> partitionedTablePathList =
                tablePath2TableInfoMap.entrySet().stream()
                        .filter(entry -> entry.getValue().isPartitioned())
                        .map(Map.Entry::getKey)
                        .collect(Collectors.toList());
        Map<TablePath, Map<String, PartitionRegistration>> tablePathMap =
                zooKeeperClient.getPartitionNameAndRegistrationsForTables(partitionedTablePathList);
        for (TablePath tablePath : tablePathSet) {
            TableInfo tableInfo = tablePath2TableInfoMap.get(tablePath);
            coordinatorContext.registerTable(tableInfo);
            Map<String, IndexRegistration> indexes =
                    registrations.getOrDefault(tablePath, Collections.emptyMap());
            for (Schema.Index index : tableInfo.getSchema().getIndexes()) {
                String name = index.getIndexName();
                IndexRegistration registration = indexes.get(name);
                if (registration == null) {
                    throw new IllegalStateException(
                            "Missing index registration for " + tablePath + ": " + name);
                }
                IndexTableInfo indexTableInfo =
                        registration
                                .toIndexTableInfo(tableInfo, name)
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "Index registration for "
                                                                + tablePath
                                                                + ": "
                                                                + name
                                                                + " belongs to table "
                                                                + registration.getMainTableId()
                                                                + " instead of "
                                                                + tableInfo.getTableId()));
                coordinatorContext.registerTable(indexTableInfo);
            }
            if (tableInfo.getTableConfig().isDataLakeEnabled()) {
                // always set to current time,
                // todo: should get from the last lake snapshot
                lakeTables.add(Tuple2.of(tableInfo, System.currentTimeMillis()));
            }
            if (tableInfo.isPartitioned()) {
                Map<String, PartitionRegistration> partitions = tablePathMap.get(tablePath);
                if (partitions != null) {
                    for (Map.Entry<String, PartitionRegistration> partition :
                            partitions.entrySet()) {
                        long partitionId = partition.getValue().getPartitionId();
                        // put partition info to coordinator context
                        PartitionInfo partitionInfo =
                                new PartitionInfo(
                                        partitionId,
                                        ResolvedPartitionSpec.fromPartitionName(
                                                tableInfo.getPartitionKeys(), partition.getKey()),
                                        partition.getValue().getRemoteDataDir(),
                                        partition
                                                .getValue()
                                                .getBucketCountOrDefault(
                                                        tableInfo.getNumBuckets(),
                                                        tableInfo.getBucketCountEpoch()));
                        coordinatorContext.putPartition(
                                partitionId,
                                PhysicalTablePath.of(tableInfo.getTablePath(), partition.getKey()),
                                partitionInfo);
                        // A path may be recreated between the table and partition reads. A legacy
                        // count cannot be inferred from another table identity's default.
                        if (partition.getValue().getBucketCount() == null
                                && partition.getValue().getTableId() != tableInfo.getTableId()) {
                            continue;
                        }
                        coordinatorContext.putPartitionBucketCount(
                                partition.getValue().toTablePartition(),
                                partition
                                        .getValue()
                                        .getBucketCountOrDefault(
                                                tableInfo.getNumBuckets(),
                                                tableInfo.getBucketCountEpoch()));
                    }
                }
                // if the table is auto partition, put the partitions info
                if (tableInfo
                        .getTableConfig()
                        .getAutoPartitionStrategy()
                        .isAutoPartitionEnabled()) {
                    autoPartitionTables.add(tableInfo);
                }
            }
        }
        LOG.info(
                "Load tables success in {}ms when initializing coordinator context.",
                System.currentTimeMillis() - start4loadTables);

        lakeTableTieringManager.initWithLakeTables(lakeTables);

        // load all assignment
        long start4loadAssignment = System.currentTimeMillis();
        loadTableAssignment();
        loadPartitionAssignment();
        LOG.info(
                "Load table and partition assignment success in {}ms when initializing coordinator context.",
                System.currentTimeMillis() - start4loadAssignment);

        updateObservedKvLeaderReplicaCount();

        // We need to send UpdateMetadataRequest after the coordinator context is initialized and
        // before the state machines in tableManager are started. This is because tablet servers
        // need to receive the list of live tablet servers from UpdateMetadataRequest before they
        // can process the LeaderRequests that are generated by replicaStateMachine.startup() and
        // partitionStateMachine.startup().
        HashSet<ServerInfo> tabletServerInfoList =
                new HashSet<>(coordinatorContext.getLiveTabletServers().values());
        serverMetadataCache.updateMetadata(
                coordinatorContext.getCoordinatorServerInfo(),
                tabletServerInfoList,
                coordinatorContext.getServerTags());
        updateTabletServerMetadataCacheWhenStartup(tabletServerInfoList);

        // Auto-partition initialization schedules creation checks immediately. Start it only after
        // the observed KV leader replica count and live tablet server resources are restored.
        autoPartitionManager.initAutoPartitionTables(autoPartitionTables);

        long end = System.currentTimeMillis();
        LOG.info("Current total {} tables in the cluster.", coordinatorContext.allTables().size());
        LOG.info(
                "Detect tables {} to be deleted after initializing coordinator context. ",
                coordinatorContext.getTablesToBeDeleted());
        LOG.info(
                "Detect partition {} to be deleted after initializing coordinator context. ",
                coordinatorContext.getPartitionsToBeDeleted());
        LOG.info("End initializing coordinator context, cost {}ms", end - start);
    }

    private void loadTableAssignment() throws Exception {
        List<String> assignmentTables = zooKeeperClient.getChildren(TableIdsZNode.path());
        Set<Long> deletedTables = new HashSet<>();
        List<Long> tableIds =
                assignmentTables.stream().map(Long::parseLong).collect(Collectors.toList());
        Map<Long, TableAssignment> tableId2tableAssignmentMap =
                zooKeeperClient.getTablesAssignments(tableIds);
        for (Long tableId : tableIds) {
            // if table id not in current coordinator context,
            // we'll consider it as deleted
            if (!coordinatorContext.containsTableId(tableId)) {
                deletedTables.add(tableId);
            }
            TableAssignment assignment = tableId2tableAssignmentMap.get(tableId);
            if (assignment != null) {
                loadAssignment(tableId, assignment, null);
            } else {
                LOG.warn(
                        "Can't get the assignment for table {} with id {}.",
                        coordinatorContext.getTablePathById(tableId),
                        tableId);
            }
        }
        coordinatorContext.queueTableDeletion(deletedTables);
    }

    private void loadPartitionAssignment() throws Exception {
        // load all assignment
        List<Long> partitionAssignmentNodes =
                zooKeeperClient.getChildren(PartitionIdsZNode.path()).stream()
                        .map(Long::parseLong)
                        .collect(Collectors.toList());
        Set<TablePartition> deletedPartitions = new HashSet<>();
        Map<Long, PartitionAssignment> partitionId2partitionAssignmentMap =
                zooKeeperClient.getPartitionsAssignments(partitionAssignmentNodes);
        for (Long partitionId : partitionAssignmentNodes) {
            PartitionAssignment assignment = partitionId2partitionAssignmentMap.get(partitionId);
            if (assignment == null) {
                LOG.warn("Can't get the assignment for table partition {}.", partitionId);
                continue;
            }
            long tableId = assignment.getTableId();
            // partition id doesn't exist in coordinator context, consider it as deleted
            if (!coordinatorContext.containsPartitionId(partitionId)) {
                deletedPartitions.add(new TablePartition(tableId, partitionId));
            }
            loadAssignment(tableId, assignment, partitionId);
        }
        coordinatorContext.queuePartitionDeletion(deletedPartitions);
    }

    private void loadAssignment(
            long tableId, TableAssignment tableAssignment, @Nullable Long partitionId)
            throws Exception {
        Set<TableBucket> tableBucketSet = new HashSet<>();
        for (Map.Entry<Integer, BucketAssignment> entry :
                tableAssignment.getBucketAssignments().entrySet()) {
            int bucketId = entry.getKey();
            BucketAssignment bucketAssignment = entry.getValue();
            // put the assignment information to context
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucketId);
            tableBucketSet.add(tableBucket);
            coordinatorContext.updateBucketReplicaAssignment(
                    tableBucket, bucketAssignment.getReplicas());
        }
        trackKvBucketsForLoadedAssignment(tableId, tableBucketSet);
        Map<TableBucket, LeaderAndIsr> leaderAndIsrMap =
                zooKeeperClient.getLeaderAndIsrs(tableBucketSet);
        for (TableBucket tableBucket : tableBucketSet) {
            LeaderAndIsr leaderAndIsr = leaderAndIsrMap.get(tableBucket);
            // update bucket LeaderAndIsr info
            if (leaderAndIsr != null) {
                coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);
            }
        }

        // register table/bucket metrics when initialing context.
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        if (tableInfo != null && !tableInfo.isIndexTable()) {
            coordinatorMetricGroup.addTableBucketMetricGroup(
                    PhysicalTablePath.of(
                            tableInfo.getTablePath(),
                            partitionId == null
                                    ? null
                                    : coordinatorContext.getPartitionName(partitionId)),
                    tableId,
                    partitionId,
                    tableAssignment.getBucketAssignments().keySet());
        }
    }

    @VisibleForTesting
    void trackKvBucketsForLoadedAssignment(long tableId, Set<TableBucket> tableBuckets) {
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        // During failover, an orphan assignment may outlive its table metadata. Conservatively
        // treat it as KV until lifecycle cleanup removes the buckets to avoid underestimating
        // the KV leader replica count.
        if (tableInfo == null || tableInfo.hasPrimaryKey()) {
            coordinatorContext.addKvBuckets(tableBuckets);
        }
    }

    private void onShutdown() {
        // first shutdown table manager
        tableManager.shutdown();

        // shut down lifecycle throttler timeout checker
        lifecycleThrottler.close();

        // then stop watchers
        coordinatorChangeWatcher.stop();
        tableChangeWatcher.stop();
        tabletServerChangeWatcher.stop();
    }

    private void scheduleOfflineLeaderRetryIfNeeded() {
        if (offlineLeaderRetryTask != null) {
            return;
        }

        // Keep CoordinatorContext access on the coordinator event thread. The scheduled task only
        // enqueues a retry event.
        Set<TableBucketReplica> retryableOfflineReplicas =
                retryableOfflineReplicasOnLiveTabletServers();
        if (retryableOfflineReplicas.isEmpty()) {
            return;
        }

        offlineLeaderRetryTask =
                scheduler.scheduleOnce(
                        "offline-leader-retry",
                        () -> enqueueRetryEventSafely(new RetryOfflineLeaderEvent()),
                        offlineLeaderRetryDelayMs);
        LOG.info(
                "Offline leader retry task scheduled after {} ms for {} replicas: {}.",
                offlineLeaderRetryDelayMs,
                retryableOfflineReplicas.size(),
                retryableOfflineReplicas);
    }

    private void enqueueRetryEventSafely(CoordinatorEvent event) {
        try {
            coordinatorEventManager.put(event);
        } catch (Throwable t) {
            LOG.warn("Failed to enqueue {}.", event.getClass().getSimpleName(), t);
        }
    }

    @Override
    public void process(CoordinatorEvent event) {
        if (event instanceof RetryPartitionTombstones) {
            retryPartitionTombstones();
        } else if (event instanceof FailedPartitionTombstones) {
            FailedPartitionTombstones failed = (FailedPartitionTombstones) event;
            Set<Integer> recipient = Collections.singleton(failed.serverId);
            failed.tableIds.forEach(id -> deferPartitionTombstone(id, recipient));
        } else if (event instanceof BeginBulkLoadEvent) {
            BeginBulkLoadEvent beginBulkLoadEvent = (BeginBulkLoadEvent) event;
            completeFromCallable(
                    beginBulkLoadEvent.getResultFuture(),
                    () -> processBeginBulkLoad(beginBulkLoadEvent));
        } else if (event instanceof CommitBulkLoadEvent) {
            CommitBulkLoadEvent commitBulkLoadEvent = (CommitBulkLoadEvent) event;
            completeFromCallable(
                    commitBulkLoadEvent.getResultFuture(),
                    () -> processCommitBulkLoad(commitBulkLoadEvent));
        } else if (event instanceof AbortBulkLoadEvent) {
            AbortBulkLoadEvent abortBulkLoadEvent = (AbortBulkLoadEvent) event;
            completeFromCallable(
                    abortBulkLoadEvent.getResultFuture(),
                    () -> processAbortBulkLoad(abortBulkLoadEvent));
        } else if (event instanceof ReclaimTableBulkLoadMetadataEvent) {
            processReclaimTableBulkLoadMetadata((ReclaimTableBulkLoadMetadataEvent) event);
        } else if (event instanceof CommitBulkLoadBucketEvent) {
            processCommitBulkLoadBucket((CommitBulkLoadBucketEvent) event);
        } else if (event instanceof BulkLoadVerificationResult) {
            processBulkLoadVerification((BulkLoadVerificationResult) event);
        } else if (event instanceof CreateTableEvent) {
            processCreateTable((CreateTableEvent) event);
        } else if (event instanceof CreatePartitionEvent) {
            processCreatePartition((CreatePartitionEvent) event);
        } else if (event instanceof DropTableEvent) {
            processDropTable((DropTableEvent) event);
        } else if (event instanceof DropPartitionEvent) {
            processDropPartition((DropPartitionEvent) event);
        } else if (event instanceof SchemaChangeEvent) {
            SchemaChangeEvent schemaChangeEvent = (SchemaChangeEvent) event;
            processSchemaChange(schemaChangeEvent);
        } else if (event instanceof TableRegistrationChangeEvent) {
            processTableRegistrationChange((TableRegistrationChangeEvent) event);
        } else if (event instanceof NotifyLeaderAndIsrResponseReceivedEvent) {
            processNotifyLeaderAndIsrResponseReceivedEvent(
                    (NotifyLeaderAndIsrResponseReceivedEvent) event);
        } else if (event instanceof RetryOfflineLeaderEvent) {
            processRetryOfflineLeader();
        } else if (event instanceof DeleteReplicaResponseReceivedEvent) {
            processDeleteReplicaResponseReceived((DeleteReplicaResponseReceivedEvent) event);
        } else if (event instanceof NewCoordinatorEvent) {
            processNewCoordinator((NewCoordinatorEvent) event);
        } else if (event instanceof DeadCoordinatorEvent) {
            processDeadCoordinator((DeadCoordinatorEvent) event);
        } else if (event instanceof NewTabletServerEvent) {
            processNewTabletServer((NewTabletServerEvent) event);
        } else if (event instanceof DeadTabletServerEvent) {
            processDeadTabletServer((DeadTabletServerEvent) event);
        } else if (event instanceof AdjustIsrReceivedEvent) {
            AdjustIsrReceivedEvent adjustIsrReceivedEvent = (AdjustIsrReceivedEvent) event;
            CompletableFuture<AdjustIsrResponse> callback =
                    adjustIsrReceivedEvent.getRespCallback();
            completeFromCallable(
                    callback,
                    () ->
                            makeAdjustIsrResponse(
                                    tryProcessAdjustIsr(
                                            adjustIsrReceivedEvent.getLeaderAndIsrMap())));
        } else if (event instanceof CommitKvSnapshotEvent) {
            CommitKvSnapshotEvent commitKvSnapshotEvent = (CommitKvSnapshotEvent) event;
            tryProcessCommitKvSnapshot(
                    commitKvSnapshotEvent, commitKvSnapshotEvent.getRespCallback());
        } else if (event instanceof NotifyKvSnapshotOffsetEvent) {
            processNotifyKvSnapshotOffsetEvent((NotifyKvSnapshotOffsetEvent) event);
        } else if (event instanceof NotifyLakeTableOffsetEvent) {
            processNotifyLakeTableOffsetEvent((NotifyLakeTableOffsetEvent) event);
        } else if (event instanceof CommitRemoteLogManifestEvent) {
            CommitRemoteLogManifestEvent commitRemoteLogManifestEvent =
                    (CommitRemoteLogManifestEvent) event;
            completeFromCallable(
                    commitRemoteLogManifestEvent.getRespCallback(),
                    () -> tryProcessCommitRemoteLogManifest(commitRemoteLogManifestEvent));
        } else if (event instanceof CommitLakeTableSnapshotEvent) {
            CommitLakeTableSnapshotEvent commitLakeTableSnapshotEvent =
                    (CommitLakeTableSnapshotEvent) event;
            tryProcessCommitLakeTableSnapshot(
                    commitLakeTableSnapshotEvent, commitLakeTableSnapshotEvent.getRespCallback());
        } else if (event instanceof ControlledShutdownEvent) {
            ControlledShutdownEvent controlledShutdownEvent = (ControlledShutdownEvent) event;
            completeFromCallable(
                    controlledShutdownEvent.getRespCallback(),
                    () -> tryProcessControlledShutdown(controlledShutdownEvent));
        } else if (event instanceof AddServerTagEvent) {
            AddServerTagEvent addServerTagEvent = (AddServerTagEvent) event;
            completeFromCallable(
                    addServerTagEvent.getRespCallback(),
                    () -> processAddServerTag(addServerTagEvent));
        } else if (event instanceof AddServerTagByRackEvent) {
            AddServerTagByRackEvent addServerTagByRackEvent = (AddServerTagByRackEvent) event;
            completeFromCallable(
                    addServerTagByRackEvent.getRespCallback(),
                    () -> processAddServerTagByRack(addServerTagByRackEvent));
        } else if (event instanceof RemoveServerTagEvent) {
            RemoveServerTagEvent removeServerTagEvent = (RemoveServerTagEvent) event;
            completeFromCallable(
                    removeServerTagEvent.getRespCallback(),
                    () -> processRemoveServerTag(removeServerTagEvent));
        } else if (event instanceof RemoveServerTagByRackEvent) {
            RemoveServerTagByRackEvent removeServerTagByRackEvent =
                    (RemoveServerTagByRackEvent) event;
            completeFromCallable(
                    removeServerTagByRackEvent.getRespCallback(),
                    () -> processRemoveServerTagByRack(removeServerTagByRackEvent));
        } else if (event instanceof RebalanceEvent) {
            RebalanceEvent rebalanceEvent = (RebalanceEvent) event;
            completeFromCallable(
                    rebalanceEvent.getRespCallback(), () -> processRebalance(rebalanceEvent));
        } else if (event instanceof RecoverRebalanceEvent) {
            RebalanceTask rebalanceTask = ((RecoverRebalanceEvent) event).getRebalanceTask();
            assignmentPersistenceByBucket.clear();
            rebalanceManager.recoverRebalance(rebalanceTask);
            // The coordinator context was rebuilt from ZooKeeper before recovery was submitted,
            // so its current assignments are already confirmed without another per-bucket read.
            for (TableBucket tableBucket : rebalanceTask.getExecutePlan().keySet()) {
                if (rebalanceManager.getRebalancePlanForBucket(tableBucket) != null
                        && !coordinatorContext.getAssignment(tableBucket).isEmpty()) {
                    assignmentPersistenceByBucket.put(
                            tableBucket,
                            new ArrayList<>(coordinatorContext.getAssignment(tableBucket)));
                }
            }
        } else if (event instanceof CancelRebalanceEvent) {
            CancelRebalanceEvent cancelRebalanceEvent = (CancelRebalanceEvent) event;
            completeFromCallable(
                    cancelRebalanceEvent.getRespCallback(),
                    () -> processCancelRebalance(cancelRebalanceEvent));
        } else if (event instanceof CheckRebalanceTimeoutEvent) {
            rebalanceManager.checkTimeout();
        } else if (event instanceof ReconcileRebalanceTaskEvent) {
            ReconcileRebalanceTaskEvent reconcileEvent = (ReconcileRebalanceTaskEvent) event;
            RebalancePlanForBucket plan =
                    rebalanceManager.prepareReconciliation(reconcileEvent.getExecutionKey());
            if (plan != null) {
                ExecutionResult executionResult = tryToExecuteRebalanceTask(plan);
                if (executionResult == ExecutionResult.COMPLETED) {
                    rebalanceManager.finishRebalanceTask(
                            reconcileEvent.getExecutionKey(), RebalanceStatus.COMPLETED);
                    assignmentPersistenceByBucket.remove(
                            reconcileEvent.getExecutionKey().getTableBucket());
                }
            } else {
                assignmentPersistenceByBucket.remove(
                        reconcileEvent.getExecutionKey().getTableBucket());
            }
        } else if (event instanceof ResumeDropEvent) {
            // Resume-mode reconciliation queued by TableLifecycleThrottler: dispatch on the event
            // thread so the @NotThreadSafe CoordinatorContext / state machines are only mutated
            // here. The event carries identity-only (kind + ids); the handler chosen below is
            // determined by the event-thread code path, not by the (potentially non-event-thread)
            // submitter, so callers cannot smuggle in unsafe lambdas.
            ResumeDropEvent resumeDropEvent = (ResumeDropEvent) event;
            if (resumeDropEvent.getPartitionId() == null) {
                tableManager.onDeleteTable(resumeDropEvent.getTableId());
            } else {
                tableManager.onDeletePartition(
                        resumeDropEvent.getTableId(), resumeDropEvent.getPartitionId());
            }
        } else if (event instanceof ListRebalanceProgressEvent) {
            ListRebalanceProgressEvent listRebalanceProgressEvent =
                    (ListRebalanceProgressEvent) event;
            completeFromCallable(
                    listRebalanceProgressEvent.getRespCallback(),
                    () -> processListRebalanceProgress(listRebalanceProgressEvent));
        } else if (event instanceof AccessContextEvent) {
            AccessContextEvent<?> accessContextEvent = (AccessContextEvent<?>) event;
            processAccessContext(accessContextEvent);
        } else {
            LOG.warn("Unknown event type: {}", event.getClass().getName());
        }
    }

    private void updateObservedKvLeaderReplicaCount() {
        replicaCapacityController.updateObservedKvLeaderReplicaCount(
                coordinatorContext.getKvBucketCount());
    }

    private void processRetryOfflineLeader() {
        // This event consumes the currently scheduled one-shot retry. If the NotifyLeaderAndIsr
        // request sent below is rejected by the target tablet server again, its response handler
        // will call onReplicaBecomeOffline(), put the offline marker back, and schedule the next
        // one-shot retry.
        clearOfflineLeaderRetryTask();
        Set<TableBucketReplica> offlineReplicas = retryableOfflineReplicasOnLiveTabletServers();

        if (offlineReplicas.isEmpty()) {
            return;
        }

        LOG.info(
                "Retrying {} offline replicas on live tablet servers before triggering "
                        + "offline leader election: {}.",
                offlineReplicas.size(),
                offlineReplicas);

        // replicasOnOffline is checked by CoordinatorContext#isReplicaOnline and therefore also
        // by leader election. Remove the marker before probing the live server again; if the
        // server still cannot become leader, NotifyLeaderAndIsr will fail and the replica will be
        // put back to OfflineReplica. TODO: once standby replicas maintain local KV snapshots,
        // distinguish standby promotion from fresh snapshot download when retrying KV leaders.
        for (TableBucketReplica offlineReplica : offlineReplicas) {
            coordinatorContext.removeOfflineBucketInServer(
                    offlineReplica.getTableBucket(), offlineReplica.getReplica());
        }

        replicaStateMachine.handleStateChanges(offlineReplicas, OnlineReplica);
        tableBucketStateMachine.triggerOnlineBucketStateChange();
    }

    private Set<TableBucketReplica> retryableOfflineReplicasOnLiveTabletServers() {
        // offlineReplicasOnLiveTabletServers() returns replicas from replicasOnOffline, which is
        // only a leader-election exclusion marker. The replica state may have changed after the
        // marker was added, for example because deletion or migration started. Retry only replicas
        // that are still OfflineReplica in the state machine.
        return coordinatorContext.offlineReplicasOnLiveTabletServers().stream()
                .filter(replica -> !coordinatorContext.isToBeDeleted(replica.getTableBucket()))
                .filter(replica -> coordinatorContext.getReplicaState(replica) == OfflineReplica)
                .collect(Collectors.toSet());
    }

    private void clearOfflineLeaderRetryTask() {
        if (offlineLeaderRetryTask != null) {
            offlineLeaderRetryTask.cancel(false);
            offlineLeaderRetryTask = null;
        }
    }

    private void processCreateTable(CreateTableEvent createTableEvent) {
        long tableId = createTableEvent.getTableInfo().getTableId();
        // skip the table if it already exists
        if (coordinatorContext.containsTableId(tableId)) {
            return;
        }
        TableInfo tableInfo = createTableEvent.getTableInfo();
        TablePath tablePath = tableInfo.getTablePath();
        coordinatorContext.registerTable(tableInfo);
        TableAssignment tableAssignment = createTableEvent.getTableAssignment();
        tableManager.onCreateNewTable(tablePath, tableInfo.getTableId(), tableAssignment);
        if (createTableEvent.isAutoPartitionTable()) {
            autoPartitionManager.addAutoPartitionTable(tableInfo, true);
        }
        if (tableInfo.getTableConfig().isDataLakeEnabled()) {
            lakeTableTieringManager.addNewLakeTable(tableInfo);
        }

        if (!tableInfo.isPartitioned()) {
            Set<TableBucket> tableBuckets = new HashSet<>();
            tableAssignment
                    .getBucketAssignments()
                    .keySet()
                    .forEach(bucketId -> tableBuckets.add(new TableBucket(tableId, bucketId)));
            updateTabletServerMetadataCache(
                    new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                    null,
                    null,
                    tableBuckets);

            if (!tableInfo.isIndexTable()) {
                coordinatorMetricGroup.addTableBucketMetricGroup(
                        PhysicalTablePath.of(tableInfo.getTablePath()),
                        tableId,
                        null,
                        tableAssignment.getBucketAssignments().keySet());
            }

        } else {
            updateTabletServerPartitionTombstone(tableId, null);
        }
    }

    @Nullable
    private TablePath activeTombstoneTablePath(Long id) {
        TableInfo table = coordinatorContext.getTableInfoById(id);
        if (table != null
                && !coordinatorContext.isTableQueuedForDeletion(id)
                && id.equals(coordinatorContext.getTableIdByPath(table.getTablePath()))
                && MetadataManager.maintainsPartitionTombstone(table)) {
            return table.getTablePath();
        }
        return null;
    }

    private void deferPartitionTombstone(long tableId, Set<Integer> recipients) {
        Set<Integer> live =
                intersection(recipients, coordinatorContext.getLiveTabletServers().keySet());
        if (live.isEmpty() || activeTombstoneTablePath(tableId) == null) {
            return;
        }
        pendingTombstoneRetries.computeIfAbsent(tableId, id -> new HashSet<>()).addAll(live);
        if (tombstoneRetryTask == null) {
            tombstoneRetryTask =
                    scheduler.scheduleOnce(
                            "partition-tombstone-retry",
                            () -> enqueueRetryEventSafely(new RetryPartitionTombstones()),
                            zkRetryDelayMs);
        }
    }

    private void clearPartitionTombstoneRetries() {
        if (tombstoneRetryTask != null) {
            tombstoneRetryTask.cancel(false);
            tombstoneRetryTask = null;
        }
        pendingTombstoneRetries.clear();
    }

    private void retryPartitionTombstones() {
        tombstoneRetryTask = null;
        if (pendingTombstoneRetries.isEmpty()) {
            return;
        }
        Map<Long, Set<Integer>> retries = new HashMap<>(pendingTombstoneRetries);
        pendingTombstoneRetries.clear();
        coordinatorRequestBatch.newBatch();
        addPartitionTombstones(retries);
        coordinatorRequestBatch.sendUpdateMetadataRequest(this::onPartitionTombstoneSendFailure);
    }

    private Map<Long, Set<Integer>> addIndexedPartitionedTableMetadata(Set<Integer> recipients) {
        Map<Long, Set<Integer>> targets = new HashMap<>();
        for (long id : coordinatorContext.allTables().keySet()) {
            if (activeTombstoneTablePath(id) != null) {
                coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                        recipients, id, null, Collections.emptySet());
                targets.put(id, recipients);
            }
        }
        return targets;
    }

    private void addPartitionTombstones(Map<Long, Set<Integer>> targets) {
        Map<Long, TablePath> tables = new HashMap<>();
        Set<Integer> recipients = new HashSet<>();
        Set<Integer> liveServers = coordinatorContext.getLiveTabletServers().keySet();
        for (long id : targets.keySet()) {
            TablePath path = activeTombstoneTablePath(id);
            Set<Integer> live = intersection(targets.get(id), liveServers);
            if (path != null && !live.isEmpty()) {
                tables.put(id, path);
                recipients.addAll(live);
            }
        }
        Map<Long, PartitionTombstone> tombstones = zooKeeperClient.getPartitionTombstones(tables);
        tables.keySet().removeAll(tombstones.keySet());
        for (long id : tables.keySet()) {
            deferPartitionTombstone(id, targets.get(id));
        }
        if (!tombstones.isEmpty()) {
            coordinatorRequestBatch.addPartitionTombstones(recipients, tombstones);
        }
    }

    private void onPartitionTombstoneSendFailure(int serverId, Set<Long> tableIds) {
        coordinatorEventManager.put(new FailedPartitionTombstones(serverId, tableIds));
    }

    private void processSchemaChange(SchemaChangeEvent schemaChangeEvent) {
        TablePath tablePath = schemaChangeEvent.getTablePath();
        SchemaInfo schemaInfo = schemaChangeEvent.getSchemaInfo();
        long tableId = coordinatorContext.getTableIdByPath(tablePath);

        // if table is created, will create schema first. In this case, schema id will be included
        // in CreateTableEvent.
        if (tableId == TableInfo.UNKNOWN_TABLE_ID) {
            return;
        }

        TableInfo oldTableInfo = coordinatorContext.getTableInfoById(tableId);
        if (oldTableInfo.getSchemaId() >= schemaInfo.getSchemaId()) {
            LOG.info(
                    "Skipping stale schema change event for table {} with schemaId {}"
                            + " since the current schemaId is already {}.",
                    tablePath,
                    schemaInfo.getSchemaId(),
                    oldTableInfo.getSchemaId());
            return;
        }

        coordinatorContext.updateTableInfo(
                new TableInfo(
                        tablePath,
                        tableId,
                        schemaInfo.getSchemaId(),
                        schemaInfo.getSchema(),
                        oldTableInfo.getBucketKeys(),
                        oldTableInfo.getPartitionKeys(),
                        oldTableInfo.getNumBuckets(),
                        oldTableInfo.getProperties(),
                        oldTableInfo.getCustomProperties(),
                        oldTableInfo.getRemoteDataDir(),
                        oldTableInfo.getComment().orElse(null),
                        oldTableInfo.getCreatedTime(),
                        System.currentTimeMillis(),
                        oldTableInfo.getBucketCountEpoch()));

        updateTabletServerMetadataCache(
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                tableId,
                null,
                null);
    }

    private void processTableRegistrationChange(TableRegistrationChangeEvent event) {
        TablePath tablePath = event.getTablePath();
        Long tableId = coordinatorContext.getTableIdByPath(tablePath);

        // Skip if the table is not yet registered in coordinator context.
        // Should not happen in normal cases.
        if (tableId == null) {
            LOG.warn(
                    "Table {} is not registered in coordinator context, "
                            + "skip processing table registration change.",
                    tablePath);
            return;
        }

        TableInfo oldTableInfo = coordinatorContext.getTableInfoById(tableId);

        TableInfo newTableInfo =
                event.getNewTableRegistration()
                        .toTableInfo(tablePath, oldTableInfo.getSchemaInfo());
        coordinatorContext.updateTableInfo(newTableInfo);
        postAlterTableProperties(oldTableInfo, newTableInfo);

        // Notify tablet servers about the metadata change
        updateTabletServerMetadataCache(
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                tableId,
                null,
                null);
    }

    private void postAlterTableProperties(TableInfo oldTableInfo, TableInfo newTableInfo) {
        boolean dataLakeEnabled = newTableInfo.getTableConfig().isDataLakeEnabled();
        boolean toEnableDataLake =
                !oldTableInfo.getTableConfig().isDataLakeEnabled()
                        && newTableInfo.getTableConfig().isDataLakeEnabled();
        boolean toDisableDataLake =
                oldTableInfo.getTableConfig().isDataLakeEnabled()
                        && !newTableInfo.getTableConfig().isDataLakeEnabled();

        if (toEnableDataLake) {
            // if the table is lake table, we need to add it to lake table tiering manager
            lakeTableTieringManager.addNewLakeTable(newTableInfo);
        } else if (toDisableDataLake) {
            lakeTableTieringManager.removeLakeTable(newTableInfo.getTableId());
        } else if (dataLakeEnabled) {
            // The table is still a lake table, check if freshness has changed
            Duration oldFreshness = oldTableInfo.getTableConfig().getDataLakeFreshness();
            Duration newFreshness = newTableInfo.getTableConfig().getDataLakeFreshness();

            // Check if freshness has changed
            if (!Objects.equals(oldFreshness, newFreshness)) {
                lakeTableTieringManager.updateTableLakeFreshness(
                        newTableInfo.getTableId(), newFreshness.toMillis());
            }
        }

        AutoPartitionStrategy oldAutoPartitionStrategy =
                oldTableInfo.getTableConfig().getAutoPartitionStrategy();
        AutoPartitionStrategy newAutoPartitionStrategy =
                newTableInfo.getTableConfig().getAutoPartitionStrategy();

        if (!Objects.equals(oldAutoPartitionStrategy, newAutoPartitionStrategy)) {
            LOG.info(
                    "Table {} auto partition strategy changed from {} to {}.",
                    oldTableInfo.getTableId(),
                    oldAutoPartitionStrategy,
                    newAutoPartitionStrategy);
            autoPartitionManager.handleAutoPartitionStrategyChange(
                    newTableInfo, oldAutoPartitionStrategy, newAutoPartitionStrategy);
        } else if (newAutoPartitionStrategy.isAutoPartitionEnabled()
                && oldTableInfo.getNumBuckets() != newTableInfo.getNumBuckets()) {
            // bucket.num changed (e.g. via ALTER TABLE) without any auto-partition strategy
            // change. Refresh the cached TableInfo so that newly auto-created partitions use
            // the updated table-level bucket count as their per-partition bucket count.
            LOG.info(
                    "Updating auto-partition metadata for table {} (tableId={}) after "
                            + "bucket.num changed from {} to {}.",
                    newTableInfo.getTablePath(),
                    newTableInfo.getTableId(),
                    oldTableInfo.getNumBuckets(),
                    newTableInfo.getNumBuckets());
            autoPartitionManager.updateAutoPartitionTables(newTableInfo);
        }

        // If standby replica config changed, trigger re-election for all online buckets
        // of this table to apply new standby replica assignment
        boolean oldStandbyEnabled = oldTableInfo.getTableConfig().isStandbyReplicaEnabled();
        boolean newStandbyEnabled = newTableInfo.getTableConfig().isStandbyReplicaEnabled();
        if (oldStandbyEnabled != newStandbyEnabled) {
            triggerReElectionForTable(newTableInfo.getTableId());
        }
    }

    private void triggerReElectionForTable(long tableId) {
        Set<TableBucket> onlineBuckets =
                coordinatorContext.getAllBuckets().stream()
                        .filter(
                                tb ->
                                        tb.getTableId() == tableId
                                                && coordinatorContext.getBucketState(tb)
                                                        == OnlineBucket)
                        .collect(Collectors.toSet());
        if (!onlineBuckets.isEmpty()) {
            LOG.info(
                    "Triggering re-election for {} buckets of table {} due to standby replica config change.",
                    onlineBuckets.size(),
                    tableId);
            tableBucketStateMachine.handleStateChange(onlineBuckets, OnlineBucket);
        }
    }

    private void processCreatePartition(CreatePartitionEvent createPartitionEvent) {
        long partitionId = createPartitionEvent.getPartitionId();
        // skip the partition if it already exists
        if (coordinatorContext.containsPartitionId(partitionId)) {
            return;
        }

        long tableId = createPartitionEvent.getTableId();
        TablePath tablePath = createPartitionEvent.getTablePath();
        String partitionName = createPartitionEvent.getPartitionName();
        PartitionAssignment partitionAssignment = createPartitionEvent.getPartitionAssignment();
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        PartitionInfo partitionInfo =
                new PartitionInfo(
                        partitionId,
                        ResolvedPartitionSpec.fromPartitionName(
                                tableInfo.getPartitionKeys(), partitionName),
                        createPartitionEvent.getRemoteDataDir(),
                        partitionAssignment.getBucketAssignments().size());
        tableManager.onCreateNewPartition(tablePath, tableId, partitionInfo, partitionAssignment);
        autoPartitionManager.addPartition(tableId, partitionName);

        Set<TableBucket> tableBuckets = new HashSet<>();
        partitionAssignment
                .getBucketAssignments()
                .keySet()
                .forEach(
                        bucketId ->
                                tableBuckets.add(new TableBucket(tableId, partitionId, bucketId)));

        // register partition metrics.
        coordinatorMetricGroup.addTableBucketMetricGroup(
                PhysicalTablePath.of(tablePath, partitionName),
                tableId,
                partitionId,
                partitionAssignment.getBucketAssignments().keySet());

        updateTabletServerMetadataCache(
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                null,
                null,
                tableBuckets);
    }

    private void processDropTable(DropTableEvent dropTableEvent) {
        long tableId = dropTableEvent.getTableId();
        TableInfo dropTableInfo = coordinatorContext.getTableInfoById(tableId);

        // Remove table metrics before dropping their backing snapshot stores.
        if (!dropTableInfo.isIndexTable()) {
            coordinatorMetricGroup.removeTableMetricGroup(dropTableInfo.getTablePath(), tableId);
        }

        // If this is a primary key table, drop the kv snapshot store.
        if (dropTableInfo.hasPrimaryKey()) {
            Set<TableBucket> deleteTableBuckets = coordinatorContext.getAllBucketsForTable(tableId);
            completedSnapshotStoreManager.removeCompletedSnapshotStoreByTableBuckets(
                    deleteTableBuckets);
        }

        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);
        if (dropTableEvent.isAutoPartitionTable()) {
            autoPartitionManager.removeAutoPartitionTable(tableId);
        }
        if (dropTableEvent.isDataLakeEnabled()) {
            lakeTableTieringManager.removeLakeTable(tableId);
            positionIndexRetentionManager.removeTable(tableId);
        }

        // for partitioned table, if all the partitions of this table have been deleted,
        // there's no event to trigger resumeTableDeletions, so we need to trigger here
        if (dropTableInfo.isPartitioned()) {
            tableManager.resumeTableDeletions();
        }

        // send update metadata request.
        updateTabletServerMetadataCache(
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                tableId,
                null,
                Collections.emptySet());

        // For partitioned tables, the dropped table has no table-level replicas
        // (all buckets live under partitionAssignments), so getAllReplicasForTable
        // returns empty and areAllReplicasInState(.., ReplicaDeletionSuccessful)
        // is vacuously true. Without this explicit trigger, the table would linger
        // in tablesToBeDeleted (and the tableCount metric) until some unrelated
        // replica-deletion response happens to invoke resumeDeletions(), which
        // can be never if no other table is being dropped.
        if (dropTableInfo.isPartitioned()) {
            tableManager.resumeDeletions();
        }
        if (dropTableInfo.hasPrimaryKey()) {
            bulkLoadManager.onTableDropped(
                    tableId, bulkLoadResultRetentionMs, coordinatorEventManager);
        }
    }

    private void processDropPartition(DropPartitionEvent dropPartitionEvent) {
        long tableId = dropPartitionEvent.getTableId();
        TablePartition tablePartition =
                new TablePartition(tableId, dropPartitionEvent.getPartitionId());

        // If this is a primary key table partition, drop the kv snapshot store.
        TableInfo dropTableInfo = coordinatorContext.getTableInfoById(tableId);

        // Remove partition metrics before dropping their backing snapshot stores.
        coordinatorMetricGroup.removeTablePartitionMetricsGroup(
                dropTableInfo.getTablePath(), tableId, tablePartition.getPartitionId());

        if (dropTableInfo.hasPrimaryKey()) {
            Set<TableBucket> deleteTableBuckets =
                    coordinatorContext.getAllBucketsForPartition(
                            tableId, dropPartitionEvent.getPartitionId());
            completedSnapshotStoreManager.removeCompletedSnapshotStoreByTableBuckets(
                    deleteTableBuckets);
        }

        coordinatorContext.queuePartitionDeletion(Collections.singleton(tablePartition));
        tableManager.onDeletePartition(tableId, dropPartitionEvent.getPartitionId());
        autoPartitionManager.removePartition(tableId, dropPartitionEvent.getPartitionName());

        // send update metadata request.
        updateTabletServerPartitionTombstone(tableId, tablePartition.getPartitionId());
    }

    private void processDeleteReplicaResponseReceived(
            DeleteReplicaResponseReceivedEvent deleteReplicaResponseReceivedEvent) {
        List<DeleteReplicaResultForBucket> deleteReplicaResultForBuckets =
                deleteReplicaResponseReceivedEvent.getDeleteReplicaResults();

        Set<TableBucketReplica> failDeletedReplicas = new HashSet<>();
        Set<TableBucketReplica> successDeletedReplicas = new HashSet<>();
        for (DeleteReplicaResultForBucket deleteReplicaResultForBucket :
                deleteReplicaResultForBuckets) {
            TableBucketReplica tableBucketReplica =
                    deleteReplicaResultForBucket.getTableBucketReplica();
            // A server-down event may have made deletion ineligible, or a newer retry may
            // already have completed it. Such responses must not retry or recreate replicas.
            if (coordinatorContext.getReplicaState(tableBucketReplica) != ReplicaDeletionStarted) {
                continue;
            }
            if (deleteReplicaResultForBucket.succeeded()) {
                successDeletedReplicas.add(tableBucketReplica);
            } else {
                failDeletedReplicas.add(tableBucketReplica);
            }
        }
        // clear the fail deleted number for the success deleted replicas
        coordinatorContext.clearFailDeleteNumbers(successDeletedReplicas);

        // pick up the replicas to retry delete and replicas that considered as success delete
        Tuple2<Set<TableBucketReplica>, Set<TableBucketReplica>>
                retryDeleteAndSuccessDeleteReplicas =
                        coordinatorContext.retryDeleteAndSuccessDeleteReplicas(failDeletedReplicas);

        // transmit to deletion started for retry delete replicas
        replicaStateMachine.handleStateChanges(
                retryDeleteAndSuccessDeleteReplicas.f0, ReplicaDeletionStarted);

        // add all the replicas that considered as success delete to success deleted replicas
        successDeletedReplicas.addAll(retryDeleteAndSuccessDeleteReplicas.f1);
        // transmit to deletion successful for success deleted replicas
        replicaStateMachine.handleStateChanges(successDeletedReplicas, ReplicaDeletionSuccessful);

        // if any success deletion, we can resume
        if (!successDeletedReplicas.isEmpty()) {
            tableManager.resumeDeletions();
        }
    }

    private void processNotifyLeaderAndIsrResponseReceivedEvent(
            NotifyLeaderAndIsrResponseReceivedEvent notifyLeaderAndIsrResponseReceivedEvent) {
        // get the server that receives the response
        int serverId = notifyLeaderAndIsrResponseReceivedEvent.getResponseServerId();
        Set<TableBucketReplica> offlineReplicas = new HashSet<>();
        // get all the results for each bucket
        List<NotifyLeaderAndIsrResultForBucket> notifyLeaderAndIsrResultForBuckets =
                notifyLeaderAndIsrResponseReceivedEvent.getNotifyLeaderAndIsrResultForBuckets();
        for (NotifyLeaderAndIsrResultForBucket notifyLeaderAndIsrResultForBucket :
                notifyLeaderAndIsrResultForBuckets) {
            TableBucket tableBucket = notifyLeaderAndIsrResultForBucket.getTableBucket();
            NotifyLeaderAndIsrRequestContext sent =
                    notifyLeaderAndIsrResponseReceivedEvent.getRequestContext(tableBucket);
            LeaderAndIsr current =
                    coordinatorContext.getBucketLeaderAndIsr(tableBucket).orElse(null);
            if (sent != null && current != null && sent.getLeaderEpoch() < current.leaderEpoch()) {
                continue;
            }
            // A bucket epoch change within the same leader epoch does not invalidate a failure.
            if (notifyLeaderAndIsrResultForBucket.failed()) {
                if (coordinatorContext.isToBeDeleted(tableBucket)
                        || !coordinatorContext.getAssignment(tableBucket).contains(serverId)) {
                    // A late activation failure must not reset a deletion state to OfflineReplica
                    // or recreate a replica that has already been deleted or migrated away.
                    continue;
                }
                if (notifyLeaderAndIsrResultForBucket.getError().error()
                                == Errors.INVALID_UPDATE_VERSION_EXCEPTION
                        && sent != null
                        && !coordinatorContext.isBulkLoadPublicationPending(tableBucket)
                        && resendNewerPersistedLeaderAndIsr(tableBucket, sent)) {
                    continue;
                }
                offlineReplicas.add(new TableBucketReplica(tableBucket, serverId));
            } else if (current != null && current.leader() == serverId) {
                coordinatorContext.clearPendingLeaderActivation(tableBucket);
            }
        }
        if (!offlineReplicas.isEmpty()) {
            // trigger replicas to offline
            onReplicaBecomeOffline(offlineReplicas);
        }

        // Try to complete rebalance tasks for the buckets in the response.
        // This is essential for leader-only migrations to ensure they wait for the tablet
        // server to acknowledge the leader change before proceeding to the next migration.
        // Only this part is gated on the response belonging to the current request, because only
        // completing a rebalance task requires an acknowledgement of the state we last sent.
        for (NotifyLeaderAndIsrResultForBucket notifyLeaderAndIsrResultForBucket :
                notifyLeaderAndIsrResultForBuckets) {
            tryToCompleteRebalanceTask(
                    notifyLeaderAndIsrResultForBucket,
                    serverId,
                    notifyLeaderAndIsrResponseReceivedEvent.getRequestContext(
                            notifyLeaderAndIsrResultForBucket.getTableBucket()));
        }
    }

    /**
     * Resends the LeaderAndIsr persisted in ZooKeeper if it is newer than the rejected request. The
     * cached one may carry a bucket epoch whose ZooKeeper write failed.
     */
    private boolean resendNewerPersistedLeaderAndIsr(
            TableBucket tableBucket, NotifyLeaderAndIsrRequestContext rejected) {
        LeaderAndIsr persisted;
        try {
            persisted = zooKeeperClient.getLeaderAndIsr(tableBucket).orElse(null);
        } catch (Exception e) {
            LOG.warn("Failed to read LeaderAndIsr for {}.", tableBucket, e);
            return false;
        }
        if (persisted == null
                || persisted.leader() == LeaderAndIsr.NO_LEADER
                || rejected.getBucketEpoch() >= persisted.bucketEpoch()) {
            return false;
        }
        sendCurrentLeaderAndIsrRequest(
                tableBucket, coordinatorContext.getAssignment(tableBucket), persisted);
        return true;
    }

    private void onReplicaBecomeOffline(Set<TableBucketReplica> offlineReplicas) {
        LOG.info("The replica {} become offline.", offlineReplicas);
        for (TableBucketReplica offlineReplica : offlineReplicas) {
            coordinatorContext.addOfflineBucketInServer(
                    offlineReplica.getTableBucket(), offlineReplica.getReplica());
        }

        Set<TableBucket> bucketWithOfflineLeader = new HashSet<>();
        // for the offline replicas, if the bucket's leader is equal to the offline replica,
        // we consider it as offline
        for (TableBucketReplica offlineReplica : offlineReplicas) {
            coordinatorContext
                    .getBucketLeaderAndIsr(offlineReplica.getTableBucket())
                    .ifPresent(
                            leaderAndIsr -> {
                                if (leaderAndIsr.leader() == offlineReplica.getReplica()) {
                                    bucketWithOfflineLeader.add(offlineReplica.getTableBucket());
                                }
                            });
        }
        // for the bucket with offline leader, we set it to offline and
        // then try to transmit to Online
        // set it to offline as the leader replica fail
        tableBucketStateMachine.handleStateChange(bucketWithOfflineLeader, OfflineBucket);
        // try to change it to online again, which may trigger re-election
        tableBucketStateMachine.handleStateChange(bucketWithOfflineLeader, OnlineBucket);

        // for all the offline replicas, do nothing other than set it to offline currently like
        // kafka, todo: but we may need to select another tablet server to put
        // replica
        replicaStateMachine.handleStateChanges(offlineReplicas, OfflineReplica);
        scheduleOfflineLeaderRetryIfNeeded();
    }

    private void processNewCoordinator(NewCoordinatorEvent newCoordinatorEvent) {
        CoordinatorAddress coordinatorAddress = newCoordinatorEvent.getCoordinatorAddress();
        String coordinatorServerId = coordinatorAddress.getId();
        if (coordinatorContext.getLiveCoordinatorServers().contains(coordinatorServerId)) {
            return;
        }

        // process new coordinator server
        LOG.info("New coordinator server callback for coordinator server {}", coordinatorServerId);

        coordinatorContext.addLiveCoordinator(coordinatorAddress);
    }

    private void processDeadCoordinator(DeadCoordinatorEvent deadCoordinatorEvent) {
        String coordinatorServerId = deadCoordinatorEvent.getServerId();
        if (!coordinatorContext.getLiveCoordinatorServers().contains(coordinatorServerId)) {
            return;
        }
        // process dead coordinator server
        LOG.info("Coordinator server failure callback for {}.", coordinatorServerId);
        coordinatorContext.removeLiveCoordinator(coordinatorServerId);
    }

    private void processNewTabletServer(NewTabletServerEvent newTabletServerEvent) {
        // NOTE: we won't need to detect bounced tablet servers like Kafka as we won't
        // miss the event of tablet server un-register and register again since we can
        // listen the children created and deleted in zk node.

        // Also, Kafka use broker epoch to make it can reject the LeaderAndIsrRequest,
        // UpdateMetadataRequest and StopReplicaRequest
        // whose epoch < current broker epoch.
        // See more in KIP-380 & https://github.com/apache/kafka/pull/5821
        // but for the case of StopReplicaRequest in Fluss, although we will send
        // stop replica after tablet server is controlled shutdown, but we will detect
        // it start when it bounce and send start replica request again. It seems not a
        // problem in Fluss;
        // TODO: revisit here to see whether we really need epoch for tablet server like kafka
        // when we finish the logic of tablet server
        ServerInfo serverInfo = newTabletServerEvent.getServerInfo();
        int tabletServerId = serverInfo.id();
        if (coordinatorContext.getLiveTabletServers().containsKey(serverInfo.id())) {
            // if the dead server is already in live servers, return directly
            // it may happen during coordinator server initiation, the watcher watch a new tablet
            // server register event and put it to event manager, but after that, the coordinator
            // server read
            // all tablet server nodes registered which contain the tablet server; in this case,
            // we can ignore it.
            return;
        }

        // process new tablet server
        LOG.info("New tablet server callback for tablet server {}", tabletServerId);

        coordinatorContext.removeOfflineBucketInServer(tabletServerId);
        coordinatorContext.addLiveTabletServer(serverInfo);

        ServerNode serverNode = serverInfo.nodeOrThrow(internalListenerName);
        coordinatorChannelManager.addTabletServer(serverNode);

        // update coordinatorServer metadata cache for the new added table server.
        serverMetadataCache.updateMetadata(
                coordinatorContext.getCoordinatorServerInfo(),
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                coordinatorContext.getServerTags());
        // update server info for all tablet servers.
        updateTabletServerMetadataCache(
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                null,
                null,
                Collections.emptySet());
        coordinatorRequestBatch.newBatch();
        coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                Collections.singleton(tabletServerId),
                null,
                null,
                coordinatorContext.bucketLeaderAndIsr().keySet());
        Map<Long, Set<Integer>> tombstoneTargets =
                addIndexedPartitionedTableMetadata(Collections.singleton(tabletServerId));
        addPartitionTombstones(tombstoneTargets);
        coordinatorRequestBatch.sendUpdateMetadataRequest(this::onPartitionTombstoneSendFailure);

        tableManager.resumeReplicaDeletion(tabletServerId);

        // when a new tablet server comes up, we need to get all replicas of the server
        // and transmit them to online
        Set<TableBucketReplica> replicas =
                coordinatorContext.replicasOnTabletServer(tabletServerId).stream()
                        .filter(
                                // don't consider replicas to be deleted
                                tableBucketReplica ->
                                        !coordinatorContext.isToBeDeleted(
                                                tableBucketReplica.getTableBucket()))
                        .collect(Collectors.toSet());

        replicaStateMachine.handleStateChanges(replicas, OnlineReplica);

        // when a new tablet server comes up, we trigger leader election for all new
        // and offline partitions to see if those tablet servers become leaders for some/all
        // of those
        tableBucketStateMachine.triggerOnlineBucketStateChange();
    }

    private void processDeadTabletServer(DeadTabletServerEvent deadTabletServerEvent) {
        int tabletServerId = deadTabletServerEvent.getServerId();
        if (!coordinatorContext.getLiveTabletServers().containsKey(tabletServerId)) {
            // if the dead server is already not in live servers, return directly
            // it may happen during coordinator server initiation, the watcher watch a new tablet
            // server unregister event, but the coordinator server also don't read it from zk and
            // haven't init to coordinator context
            return;
        }
        // process dead tablet server
        LOG.info("Tablet server failure callback for {}.", tabletServerId);
        coordinatorContext.removeOfflineBucketInServer(tabletServerId);

        coordinatorContext.removeLiveTabletServer(tabletServerId);
        coordinatorContext.shuttingDownTabletServers().remove(tabletServerId);
        coordinatorChannelManager.removeTabletServer(tabletServerId);

        tableManager.failReplicaDeletion(tabletServerId);

        // Here, we will first update alive tabletServer info for all tabletServers and
        // coordinatorServer metadata. The purpose of this approach is to prevent the scenario where
        // NotifyLeaderAndIsrRequest gets sent before UpdateMetadataRequest, which could cause the
        // leader to incorrectly adjust isr.
        Set<ServerInfo> serverInfos =
                new HashSet<>(coordinatorContext.getLiveTabletServers().values());
        // update coordinatorServer metadata cache.
        serverMetadataCache.updateMetadata(
                coordinatorContext.getCoordinatorServerInfo(),
                serverInfos,
                coordinatorContext.getServerTags());
        updateTabletServerMetadataCache(serverInfos, null, null, Collections.emptySet());

        TableBucketStateMachine tableBucketStateMachine = tableManager.getTableBucketStateMachine();
        // get all table bucket whose leader is in this server and it not to be deleted
        Set<TableBucket> bucketsWithOfflineLeader =
                coordinatorContext.getBucketsWithLeaderIn(tabletServerId).stream()
                        .filter(
                                // don't consider buckets to be deleted
                                tableBucket -> !coordinatorContext.isToBeDeleted(tableBucket))
                        .collect(Collectors.toSet());
        // trigger offline state for all the table buckets whose current leader
        // is the failed tablet server
        tableBucketStateMachine.handleStateChange(bucketsWithOfflineLeader, OfflineBucket);

        // trigger online state changes for offline or new buckets
        tableBucketStateMachine.triggerOnlineBucketStateChange();

        // get all replicas in this server and is not to be deleted
        Set<TableBucketReplica> replicas =
                coordinatorContext.replicasOnTabletServer(tabletServerId).stream()
                        .filter(
                                // don't consider replicas to be deleted
                                tableBucketReplica ->
                                        !coordinatorContext.isToBeDeleted(
                                                tableBucketReplica.getTableBucket()))
                        .collect(Collectors.toSet());

        // trigger OfflineReplica state change for those newly offline replicas
        replicaStateMachine.handleStateChanges(replicas, OfflineReplica);

        // update tabletServer metadata cache by send updateMetadata request.
        updateTabletServerMetadataCache(serverInfos, null, null, bucketsWithOfflineLeader);
    }

    private AddServerTagResponse processAddServerTag(AddServerTagEvent event) {
        addServerTags(event.getServerIds(), event.getServerTag());
        return new AddServerTagResponse();
    }

    private AddServerTagByRackResponse processAddServerTagByRack(AddServerTagByRackEvent event) {
        addServerTags(serverIdsInRacks(event.getRacks()), event.getServerTag());
        return new AddServerTagByRackResponse();
    }

    private void addServerTags(List<Integer> serverIds, ServerTag serverTag) {
        if (serverIds.isEmpty()) {
            return;
        }

        // Verify that dose serverTag exist for input serverIds. If any of them exists for one
        // serverId and the server tag is different, an ServerNotExistException error will be thrown
        // and none of them will be written to coordinatorContext and zk.
        Map<Integer, ServerInfo> liveTabletServers = coordinatorContext.getLiveTabletServers();
        for (Integer serverId : serverIds) {
            if (!liveTabletServers.containsKey(serverId)) {
                throw new ServerNotExistException(
                        String.format(
                                "Server %s not exists when trying to add server tag.", serverId));
            }

            Optional<ServerTag> existServerTagOpt = coordinatorContext.getServerTag(serverId);
            if (existServerTagOpt.isPresent() && existServerTagOpt.get() != serverTag) {
                throw new ServerTagAlreadyExistException(
                        String.format(
                                "Server tag %s already exists for server %s. However you want to set it to %s, "
                                        + "please remove the server tag first.",
                                existServerTagOpt.get(), serverId, serverTag));
            }
        }

        // First register to zk, and then update coordinatorContext.
        Map<Integer, ServerTag> serverTags = coordinatorContext.getServerTags();
        for (Integer serverId : serverIds) {
            serverTags.put(serverId, serverTag);
        }

        try {
            if (zooKeeperClient.getServerTags().isPresent()) {
                zooKeeperClient.updateServerTags(new ServerTags(serverTags));
            } else {
                zooKeeperClient.registerServerTags(new ServerTags(serverTags));
            }
        } catch (Exception e) {
            LOG.error("Error when add server tags to zookeeper.", e);
            throw new UnknownServerException("Error when add server tags to zookeeper.", e);
        }

        // Then update coordinatorContext.
        serverIds.forEach(serverId -> coordinatorContext.putServerTag(serverId, serverTag));
        LOG.info("Server tag {} added for servers {}.", serverTag, serverIds);
        // update coordinatorServer metadata cache for the new added serverTag
        serverMetadataCache.updateMetadata(
                coordinatorContext.getCoordinatorServerInfo(),
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                coordinatorContext.getServerTags());
    }

    private RemoveServerTagResponse processRemoveServerTag(RemoveServerTagEvent event) {
        removeServerTags(event.getServerIds(), event.getServerTag());
        return new RemoveServerTagResponse();
    }

    private RemoveServerTagByRackResponse processRemoveServerTagByRack(
            RemoveServerTagByRackEvent event) {
        removeServerTags(serverIdsInRacks(event.getRacks()), event.getServerTag());
        return new RemoveServerTagByRackResponse();
    }

    private List<Integer> serverIdsInRacks(List<String> requestedRacks) {
        Set<String> racks = new HashSet<>(requestedRacks);
        return coordinatorContext.getLiveTabletServers().values().stream()
                .filter(serverInfo -> racks.contains(serverInfo.rack()))
                .map(ServerInfo::id)
                .sorted()
                .collect(Collectors.toList());
    }

    private void removeServerTags(List<Integer> serverIds, ServerTag serverTag) {
        if (serverIds.isEmpty()) {
            return;
        }

        // Verify that does serverTag not exist for input serverIds. If the server tag does not
        // exist for any one of the tabletServers, throw an error and none of them will be removed
        // from coordinatorContext and zk.
        Map<Integer, ServerInfo> liveTabletServers = coordinatorContext.getLiveTabletServers();
        for (Integer serverId : serverIds) {
            if (!liveTabletServers.containsKey(serverId)) {
                // maybe tablet server not exists, still do remove server tag
                LOG.info("Server {} not exists when trying to removing server tag.", serverId);
            }

            Optional<ServerTag> existServerTagOpt = coordinatorContext.getServerTag(serverId);
            if (existServerTagOpt.isPresent() && existServerTagOpt.get() != serverTag) {
                throw new ServerTagNotExistException(
                        String.format(
                                "Server tag %s not exists for server %s, the current server tag of this server is %s.",
                                serverTag, serverId, existServerTagOpt.get()));
            }
        }

        // First register to zk, and then update coordinatorContext.
        Map<Integer, ServerTag> serverTags = coordinatorContext.getServerTags();
        for (Integer serverId : serverIds) {
            serverTags.remove(serverId);
        }

        try {
            if (serverTags.isEmpty()) {
                zooKeeperClient.deleteServerTags();
            } else {
                zooKeeperClient.updateServerTags(new ServerTags(serverTags));
            }
        } catch (Exception e) {
            LOG.error("Error when remove server tags from zookeeper.", e);
            throw new UnknownServerException("Error when remove server tags from zookeeper.", e);
        }

        // Then update coordinatorContext.
        serverIds.forEach(coordinatorContext::removeServerTag);
        LOG.info("Server tag {} removed for servers {}.", serverTag, serverIds);
        // update coordinatorServer metadata cache for the new removed serverTag
        serverMetadataCache.updateMetadata(
                coordinatorContext.getCoordinatorServerInfo(),
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                coordinatorContext.getServerTags());
    }

    private RebalanceResponse processRebalance(RebalanceEvent rebalanceEvent) {
        // Recovery may still be loading or queued behind this request. Persisting a new task before
        // the recovered task is applied would let the delayed recovery overwrite the local state.
        rebalanceManager.checkRecoveryComplete();
        if (rebalanceManager.hasInProgressRebalance()) {
            throw new RebalanceFailureException(
                    String.format(
                            "Rebalance task already exists, current rebalance id is '%s'. Please wait for "
                                    + "it to finish or cancel it first.",
                            rebalanceManager.getRebalanceId()));
        }

        RebalanceTask rebalanceTask;
        long startTime = System.currentTimeMillis();
        try {
            // 1. generate rebalance plan.
            rebalanceTask =
                    rebalanceManager.generateRebalanceTask(rebalanceEvent.getGoalsByPriority());

            // 2. execute rebalance plan.
            Map<TableBucket, RebalancePlanForBucket> executePlan = rebalanceTask.getExecutePlan();
            rebalanceManager.persistRebalanceTask(rebalanceTask);
            assignmentPersistenceByBucket.clear();
            rebalanceManager.registerRebalance(
                    rebalanceTask.getRebalanceId(), executePlan, rebalanceTask.getStartedAtMs());
        } catch (Exception e) {
            throw new RebalanceFailureException(
                    String.format(
                            "Failed to generate plan and execute rebalance. The root cause: %s",
                            e.getMessage()),
                    e);
        }

        LOG.info(
                "Generate Rebalance plan rebalance id {} with {} ms.",
                rebalanceTask.getRebalanceId(),
                System.currentTimeMillis() - startTime);
        return makeRebalanceResponse(rebalanceTask.getRebalanceId());
    }

    private CancelRebalanceResponse processCancelRebalance(
            CancelRebalanceEvent cancelRebalanceEvent) {
        rebalanceManager.checkRecoveryComplete();
        CancelRebalanceResponse response = new CancelRebalanceResponse();
        rebalanceManager.cancelRebalance(cancelRebalanceEvent.getRabalanceId());
        return response;
    }

    private ListRebalanceProgressResponse processListRebalanceProgress(
            ListRebalanceProgressEvent event) {
        rebalanceManager.checkRecoveryComplete();
        RebalanceProgress rebalanceProgress =
                rebalanceManager.listRebalanceProgress(event.getRabalanceId());
        return makeListRebalanceProgressResponse(rebalanceProgress);
    }

    /**
     * This method can be trigger by:
     *
     * <ul>
     *   <li>The rebalanceManager submit a new rebalance task.
     *   <li>The coordinatorServer restart, and want to do the unfinished rebalance task stored in
     *       Zookeeper.
     * </ul>
     */
    public ExecutionResult tryToExecuteRebalanceTask(RebalancePlanForBucket planForBucket) {
        TableBucket tableBucket = planForBucket.getTableBucket();
        if (isRebalanceTaskDeleted(tableBucket)) {
            LOG.info(
                    "Complete rebalance task {} because its table bucket was deleted or is being "
                            + "deleted.",
                    tableBucket);
            assignmentPersistenceByBucket.remove(tableBucket);
            return ExecutionResult.COMPLETED;
        }

        List<Integer> newReplicas = planForBucket.getNewReplicas();
        ReplicaReassignment reassignment =
                ReplicaReassignment.build(planForBucket.getOriginReplicas(), newReplicas);

        try {
            if (reassignment.isBeingReassigned()) {
                LeaderAndIsr leaderAndIsr = advanceReassignment(tableBucket, reassignment, true);
                if (leaderAndIsr != null) {
                    LOG.info(
                            "Re-send final state for rebalance task of {} and wait for leader ack.",
                            tableBucket);
                    sendCurrentLeaderAndIsrRequest(
                            tableBucket, reassignment.getTargetReplicas(), leaderAndIsr);
                }
            } else if (planForBucket.isLeaderChanged()) {
                LeaderAndIsr leaderAndIsr = zooKeeperClient.getLeaderAndIsr(tableBucket).get();
                int targetLeader = planForBucket.getNewLeader();
                if (leaderAndIsr.leader() != targetLeader
                        && isTargetReplicaReadyToLead(tableBucket, leaderAndIsr, targetLeader)) {
                    tableBucketStateMachine.handleStateChange(
                            Collections.singleton(tableBucket),
                            OnlineBucket,
                            new ReassignmentLeaderElection(newReplicas));
                } else {
                    // Recovery and retries must confirm the applied state without re-electing
                    // the same leader or falling back while the target is unavailable.
                    // A leader-only move does not reorder the assignment.
                    sendCurrentLeaderAndIsrRequest(
                            tableBucket,
                            coordinatorContext.getAssignment(tableBucket),
                            leaderAndIsr);
                }
            } else {
                assignmentPersistenceByBucket.remove(tableBucket);
                return ExecutionResult.COMPLETED;
            }
        } catch (Exception e) {
            LOG.warn(
                    "Failed to process rebalance task for {}. It remains active for timeout "
                            + "reconciliation.",
                    tableBucket,
                    e);
        }
        return ExecutionResult.IN_PROGRESS;
    }

    /** try to finish rebalance tasks after receive notify leader and isr response. */
    private void tryToCompleteRebalanceTask(
            NotifyLeaderAndIsrResultForBucket notifyLeaderAndIsrResultForBucket,
            int responseServerId,
            @Nullable NotifyLeaderAndIsrRequestContext requestContext) {
        TableBucket tableBucket = notifyLeaderAndIsrResultForBucket.getTableBucket();
        if (requestContext != null && !isCurrentRequestContext(tableBucket, requestContext)) {
            LOG.debug(
                    "Ignore stale NotifyLeaderAndIsr response for {} with context {}.",
                    tableBucket,
                    requestContext);
            return;
        }
        RebalancePlanForBucket planForBucket =
                rebalanceManager.getRebalancePlanForBucket(tableBucket);
        if (planForBucket != null) {
            if (requestContext != null
                    && !Objects.equals(
                            rebalanceManager.getExecutionKey(tableBucket),
                            requestContext.getRebalanceExecutionKey())) {
                LOG.debug(
                        "Ignore NotifyLeaderAndIsr response from another rebalance attempt for {} "
                                + "with context {}.",
                        tableBucket,
                        requestContext);
                return;
            }
            ReplicaReassignment reassignment =
                    ReplicaReassignment.build(
                            planForBucket.getOriginReplicas(), planForBucket.getNewReplicas());
            try {
                if (planForBucket.isLeaderChanged() && !reassignment.isBeingReassigned()) {
                    if (notifyLeaderAndIsrResultForBucket.failed()
                            || responseServerId != planForBucket.getNewLeader()) {
                        return;
                    }
                    LeaderAndIsr leaderAndIsr = zooKeeperClient.getLeaderAndIsr(tableBucket).get();
                    int currentLeader = leaderAndIsr.leader();
                    if (currentLeader == planForBucket.getNewLeader()) {
                        // leader action finish.
                        finishRebalanceTask(tableBucket, RebalanceStatus.COMPLETED);
                    }
                } else if (notifyLeaderAndIsrResultForBucket.succeeded()
                        && advanceReassignment(tableBucket, reassignment, false) != null
                        && isSuccessfulReassignmentResponseFromLeader(
                                responseServerId, requestContext)) {
                    finishRebalanceTask(tableBucket, RebalanceStatus.COMPLETED);
                }
            } catch (Exception e) {
                LOG.warn(
                        "Failed to inspect or complete the reassignment for table bucket {}. It "
                                + "remains active for timeout reconciliation.",
                        tableBucket,
                        e);
            }
        }
    }

    private boolean isCurrentRequestContext(
            TableBucket tableBucket, NotifyLeaderAndIsrRequestContext requestContext) {
        Optional<LeaderAndIsr> leaderAndIsrOpt =
                coordinatorContext.getBucketLeaderAndIsr(tableBucket);
        if (!leaderAndIsrOpt.isPresent()) {
            return false;
        }
        LeaderAndIsr leaderAndIsr = leaderAndIsrOpt.get();
        return coordinatorContext.getCoordinatorEpoch() == requestContext.getCoordinatorEpoch()
                && leaderAndIsr.leader() == requestContext.getLeader()
                && leaderAndIsr.leaderEpoch() == requestContext.getLeaderEpoch()
                && leaderAndIsr.bucketEpoch() == requestContext.getBucketEpoch();
    }

    /** Returns whether a persisted plan is still at its clean origin state. */
    public boolean isRebalanceTaskAtOrigin(RebalancePlanForBucket planForBucket) {
        TableBucket tableBucket = planForBucket.getTableBucket();
        Optional<LeaderAndIsr> leaderAndIsrOpt =
                coordinatorContext.getBucketLeaderAndIsr(tableBucket);
        if (!leaderAndIsrOpt.isPresent()
                || !coordinatorContext
                        .getAssignment(tableBucket)
                        .equals(planForBucket.getOriginReplicas())) {
            return false;
        }
        LeaderAndIsr leaderAndIsr = leaderAndIsrOpt.get();
        // Losing an original follower from ISR does not mean the migration has started. Only an
        // ISR member outside the origin indicates leftover work that cancellation must drain.
        if (!new HashSet<>(planForBucket.getOriginReplicas()).containsAll(leaderAndIsr.isr())) {
            return false;
        }
        ReplicaReassignment reassignment =
                ReplicaReassignment.build(
                        planForBucket.getOriginReplicas(), planForBucket.getNewReplicas());
        // An unrelated leader election is not evidence that a replica migration started. A
        // leader-only plan has no intermediate state to drain either: only once its target leader
        // is elected does it have an applied state that still needs the leader acknowledgement.
        return reassignment.isBeingReassigned()
                || leaderAndIsr.leader() != planForBucket.getNewLeader();
    }

    @Override
    public boolean isRebalanceTaskDeleted(TableBucket tableBucket) {
        return coordinatorContext.getAssignment(tableBucket).isEmpty()
                || coordinatorContext.isTableQueuedForDeletion(tableBucket.getTableId())
                || coordinatorContext.isToBeDeleted(tableBucket);
    }

    private void finishRebalanceTask(TableBucket tableBucket, RebalanceStatus status) {
        rebalanceManager.finishRebalanceTask(tableBucket, status);
        assignmentPersistenceByBucket.remove(tableBucket);
    }

    private void tryToCompleteRebalanceTaskOnLeaderAndIsrChange(TableBucket tableBucket) {
        RebalancePlanForBucket planForBucket =
                rebalanceManager.getRebalancePlanForBucket(tableBucket);
        if (planForBucket != null) {
            ReplicaReassignment reassignment =
                    ReplicaReassignment.build(
                            planForBucket.getOriginReplicas(), planForBucket.getNewReplicas());
            if (planForBucket.isLeaderChanged() && !reassignment.isBeingReassigned()) {
                return;
            }
            try {
                LeaderAndIsr leaderAndIsr = advanceReassignment(tableBucket, reassignment, false);
                if (leaderAndIsr != null) {
                    // ZK and ISR already reached the target, but completion still requires a
                    // successful response to a current final-state request. Re-send without
                    // changing bucket epoch.
                    sendCurrentLeaderAndIsrRequest(
                            tableBucket, reassignment.getTargetReplicas(), leaderAndIsr);
                }
            } catch (Exception e) {
                LOG.warn(
                        "Failed to complete the reassignment for table bucket {}. It remains "
                                + "active for timeout reconciliation.",
                        tableBucket,
                        e);
            }
        }
    }

    /**
     * Moves a replica reassignment forward from its persisted state without replaying finished
     * steps. Returns the current LeaderAndIsr, without sending anything, if the final state has
     * already been reached; the caller decides whether to complete the task or re-send that state.
     *
     * <p>Only execution and timeout reconciliation ({@code reconcile}) (re)start phase A or probe a
     * persisted phase B whose targets have not caught up. A successful Notify response alone must
     * not start an immediate resend loop while a target is still offline; responses and leader/ISR
     * changes only advance caught-up targets.
     */
    private @Nullable LeaderAndIsr advanceReassignment(
            TableBucket tableBucket, ReplicaReassignment reassignment, boolean reconcile)
            throws Exception {
        if (coordinatorContext.isBulkLoadPublicationPending(tableBucket)) {
            return null;
        }
        List<Integer> targetReplicas = reassignment.getTargetReplicas();
        LeaderAndIsr leaderAndIsr = zooKeeperClient.getLeaderAndIsr(tableBucket).get();
        boolean targetsCaughtUp = isReassignmentComplete(tableBucket, leaderAndIsr, targetReplicas);
        if (isReplicaAssignmentAtTarget(tableBucket, targetReplicas)) {
            if (targetsCaughtUp && isFinalReassignmentState(leaderAndIsr, targetReplicas)) {
                return leaderAndIsr;
            }
            if (targetsCaughtUp) {
                // Phase B persisted the target assignment before an acknowledgement was observed.
                // Do not replay replica deletion. Repair any remaining ISR/leader transition
                // directly and re-send the final state.
                resumePersistedPhaseB(tableBucket, targetReplicas, leaderAndIsr);
            } else if (reconcile) {
                sendCurrentLeaderAndIsrRequest(tableBucket, targetReplicas, leaderAndIsr);
            }
        } else if (targetsCaughtUp) {
            LOG.info(
                    "Target replicas {} have all caught up with the leader for reassigning bucket {}",
                    targetReplicas,
                    tableBucket);
            onBucketReassignment(tableBucket, reassignment, true);
        } else if (reconcile) {
            if (coordinatorContext.getAssignment(tableBucket).equals(reassignment.replicas)) {
                LOG.info(
                        "Retry phase A for rebalance task of {} without advancing epoch.",
                        tableBucket);
                retryBucketReassignmentPhaseA(tableBucket, reassignment);
            } else {
                LOG.info("Start phase A for rebalance task of {}.", tableBucket);
                onBucketReassignment(tableBucket, reassignment, false);
            }
        }
        return null;
    }

    private static boolean isSuccessfulReassignmentResponseFromLeader(
            int responseServerId, @Nullable NotifyLeaderAndIsrRequestContext requestContext) {
        return requestContext != null && responseServerId == requestContext.getLeader();
    }

    /**
     * Reassigning replicas for a tableBucket goes through a few steps listed in the code.
     *
     * <ul>
     *   <li>RS = current assigned replica set
     *   <li>ORS = original assigned replica set
     *   <li>TRS = target replica set
     *   <li>AR = the replicas we are adding as part of this reassignment
     *   <li>RR = the replicas we are removing as part of this reassignment
     * </ul>
     *
     * <p>A reassignment may have up to two phases, each with its own steps:
     *
     * <p>To complete the reassignment, we need to bring the new replicas into sync, so depending on
     * the state of the ISR, we will execute one of the following steps.
     *
     * <p>Phase A (when TRS != ISR): The reassignment is not yet complete
     *
     * <ul>
     *   <li>A1. Bump the bucket epoch for the bucket and send LeaderAndIsr updates to ORS + TRS.
     *   <li>A2. Start new replicas AR by moving replicas in AR to NewReplica state.
     *   <li>A3. Send the start replica request to the tabletSevers in the reassigned replicas list
     *       that are not in the assigned
     * </ul>
     *
     * <p>Phase B (when TRS = ISR): The reassignment is complete
     *
     * <ul>
     *   <li>B1. Move all replicas in AR to OnlineReplica state.
     *   <li>B2. Send a LeaderAndIsr request with RS = ORS +TRS. This will make the origin leader
     *       change to the new leader. this request will be sent to every tabletServer in ORS +TRS.
     *   <li>B3. Set RS = TRS, AR = [], RR = [] in memory.
     *   <li>Re-send LeaderAndIsr request with new leader and a new RS (using TRS) and same isr to
     *       every tabletServer in TRS.
     *   <li>B5. Move all replicas in RR to OfflineReplica state. As part of OfflineReplica state
     *       change, we shrink the isr to remove RR in ZooKeeper and send a LeaderAndIsr ONLY to the
     *       Leader to notify it of the shrunk isr. After that, we send a StopReplica (delete =
     *       false and deleteRemote = false) to the replicas in RR.
     *   <li>B6. Move all replicas in RR to ReplicaMigrationStarted state. This will send a
     *       StopReplica (delete = true and deleteRemote = false) to the replicas in RR to
     *       physically delete the replicas on disk but don't delete the data in remote storage.
     *   <li>B7. Update ZK with RS=TRS, AR=[], RR=[].
     *   <li>B8. After electing leader, the replicas and isr information changes. So resend the
     *       update metadata request to every tabletServer.
     *   <li>B9. Wait for the current leader to acknowledge the final LeaderAndIsr state, then mark
     *       the ongoing rebalance task as finished.
     * </ul>
     *
     * <p>In general, there are two goals we want to aim for:
     *
     * <ul>
     *   <li>1. Every replica present in the replica set of a LeaderAndIsrRequest gets the request
     *       sent to it
     *   <li>2. Replicas that are removed from a bucket's assignment get StopReplica sent to them
     * </ul>
     *
     * <p>For example, if ORS = {1,2,3} and TRS = {4,5,6}, the values in the table and leader/isr
     * paths in ZK may go through the following transitions.
     *
     * <table cellpadding="2" cellspacing="2">
     * <tr><th>RS</th>        <th>AR</th>       <th>RR</th>        <th>leader</th> <th>isr</th>             <th>step</th></tr>
     * <tr><td>{1,2,3}        </td><td>{}       </td><td>{}        </td><td>1      </td><td>{1,2,3}         </td><td>(initial state) </td></tr>
     * <tr><td>{4,5,6,1,2,3}  </td><td>{4,5,6}  </td><td>{1,2,3}   </td><td>1      </td><td>{1,2,3}         </td><td>(step A2)       </td></tr>
     * <tr><td>{4,5,6,1,2,3}  </td><td>{4,5,6}  </td><td>{1,2,3}   </td><td>1      </td><td>{1,2,3,4,5,6}   </td><td>(phase B)       </td></tr>
     * <tr><td>{4,5,6,1,2,3}  </td><td>{4,5,6}  </td><td>{1,2,3}   </td><td>4      </td><td>{1,2,3,4,5,6}   </td><td>(step B3)       </td></tr>
     * <tr><td>{4,5,6,1,2,3}  </td><td>{4,5,6}  </td><td>{1,2,3}   </td><td>4      </td><td>{4,5,6}         </td><td>(step B4)       </td></tr>
     * <tr><td>{4,5,6}        </td><td>{}       </td><td>{}        </td><td>4      </td><td>{4,5,6}         </td><td>(step B6)       </td></tr>
     * </table>
     *
     * <p>Note that we have to update RS in ZK with TRS last since it's the only place where we
     * store ORS persistently. This way, if the coordinatorServer crashes before that step, we can
     * still recover.
     */
    private void onBucketReassignment(
            TableBucket tableBucket,
            ReplicaReassignment reassignment,
            boolean isReassignmentComplete)
            throws Exception {
        List<Integer> addingReplicas = reassignment.addingReplicas;
        List<Integer> removingReplicas = reassignment.removingReplicas;

        if (!isReassignmentComplete) {
            // A1. Send LeaderAndIsr request to every replica in ORS + TRS (with the new RS, AR and
            // RR).
            updateBucketEpochAndSendRequest(tableBucket, reassignment.replicas);

            // A2. Set RS = TRS, AR = [], RR = [] in memory.
            coordinatorContext.updateBucketReplicaAssignment(tableBucket, reassignment.replicas);
            updateReplicaAssignmentForBucket(tableBucket, reassignment.replicas);

            // A3. replicas in AR -> NewReplica
            // send the start replica request to the tabletSevers in the reassigned replicas list
            // that are not in the assigned
            addingReplicas.forEach(
                    replica ->
                            replicaStateMachine.handleStateChanges(
                                    Collections.singleton(
                                            new TableBucketReplica(tableBucket, replica)),
                                    NewReplica));
        } else {
            // B1. replicas in AR -> OnlineReplica
            addingReplicas.forEach(
                    replica ->
                            replicaStateMachine.handleStateChanges(
                                    Collections.singleton(
                                            new TableBucketReplica(tableBucket, replica)),
                                    OnlineReplica));
            List<Integer> targetReplicas = reassignment.getTargetReplicas();
            // B2. Send LeaderAndIsr request with a potential new leader (if current leader not in
            // TRS) and a new RS (using ORS + TRS) and same isr to every tabletServer in ORS + TRS
            maybeReassignedBucketLeaderIfRequired(tableBucket, targetReplicas);
            // B3. Set RS = TRS, AR = [], RR = [] in memory.
            coordinatorContext.updateBucketReplicaAssignment(tableBucket, targetReplicas);
            // B4. Re-send LeaderAndIsr request with new leader and a new RS (using TRS) and same
            // isr to every tabletServer in TRS.
            updateBucketEpochAndSendRequest(tableBucket, targetReplicas);

            // B5. replicas in RR -> Offline (force those replicas out of isr)
            // B6. replicas in RR -> ReplicaMigrationStarted (force those replicas to be migration
            // started)
            stopRemovedReplicasOfReassignedBucket(tableBucket, removingReplicas);
            // B7. Update ZK with RS = TRS, AR = [], RR = [].
            updateReplicaAssignmentForBucket(tableBucket, targetReplicas);
            // B8. After electing a leader in B3, the replicas and isr information changes, so
            // resend the update metadata request to every tabletServer.
            updateTabletServerMetadataCache(
                    new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                    null,
                    null,
                    Collections.singleton(tableBucket));
            // Completion is intentionally deferred until the current leader acknowledges the
            // final NotifyLeaderAndIsr state. This prevents a target tablet-server failure during
            // phase B from being recorded as a successful rebalance.
        }
    }

    private void retryBucketReassignmentPhaseA(
            TableBucket tableBucket, ReplicaReassignment reassignment) throws Exception {
        // Persist the idempotent union assignment again in case the previous attempt updated
        // memory but failed before its ZK write. Re-sending the current LeaderAndIsr must not bump
        // bucket epoch: otherwise a slow AdjustIsr response can be fenced forever by retries.
        coordinatorContext.updateBucketReplicaAssignment(tableBucket, reassignment.replicas);
        updateReplicaAssignmentForBucket(tableBucket, reassignment.replicas);
        for (Integer replica : reassignment.addingReplicas) {
            TableBucketReplica tableBucketReplica = new TableBucketReplica(tableBucket, replica);
            if (coordinatorContext.getReplicaState(tableBucketReplica) == null
                    || coordinatorContext.getReplicaState(tableBucketReplica)
                            == NonExistentReplica) {
                replicaStateMachine.handleStateChanges(
                        Collections.singleton(tableBucketReplica), NewReplica);
            }
        }
        sendCurrentLeaderAndIsrRequest(tableBucket, reassignment.replicas);
    }

    private void resumePersistedPhaseB(
            TableBucket tableBucket, List<Integer> targetReplicas, LeaderAndIsr currentLeaderAndIsr)
            throws Exception {
        LeaderAndIsr leaderAndIsr = currentLeaderAndIsr;
        if (leaderAndIsr.leader() != targetReplicas.get(0)) {
            tableBucketStateMachine.handleStateChange(
                    Collections.singleton(tableBucket),
                    OnlineBucket,
                    new ReassignmentLeaderElection(targetReplicas));
            leaderAndIsr = zooKeeperClient.getLeaderAndIsr(tableBucket).get();
        }

        Set<Integer> targetReplicaSet = new HashSet<>(targetReplicas);
        if (!new HashSet<>(leaderAndIsr.isr()).equals(targetReplicaSet)) {
            List<Integer> targetIsr =
                    leaderAndIsr.isr().stream()
                            .filter(targetReplicaSet::contains)
                            .collect(Collectors.toList());
            LeaderAndIsr newLeaderAndIsr = leaderAndIsr.newLeaderAndIsr(targetIsr);
            zooKeeperClient.updateLeaderAndIsr(
                    tableBucket, newLeaderAndIsr, coordinatorContext.getCoordinatorZkVersion());
            coordinatorContext.putBucketLeaderAndIsr(tableBucket, newLeaderAndIsr);
            leaderAndIsr = newLeaderAndIsr;
        }
        sendCurrentLeaderAndIsrRequest(tableBucket, targetReplicas, leaderAndIsr);
    }

    private boolean isReassignmentComplete(
            TableBucket tableBucket, LeaderAndIsr leaderAndIsr, List<Integer> targetReplicas) {
        return !targetReplicas.isEmpty()
                && isTargetReplicaReadyToLead(tableBucket, leaderAndIsr, targetReplicas.get(0))
                && coordinatorContext.liveTabletServerSet().containsAll(targetReplicas)
                && new HashSet<>(leaderAndIsr.isr()).containsAll(targetReplicas);
    }

    private boolean isTargetReplicaReadyToLead(
            TableBucket tableBucket, LeaderAndIsr leaderAndIsr, int targetLeader) {
        // A live server may still have this bucket marked offline. Falling back to another
        // replica would repeatedly bump epochs without applying the planned leader move.
        return coordinatorContext.isReplicaOnline(targetLeader, tableBucket)
                && leaderAndIsr.isr().contains(targetLeader);
    }

    private static boolean isFinalReassignmentState(
            LeaderAndIsr leaderAndIsr, List<Integer> targetReplicas) {
        return !targetReplicas.isEmpty()
                && leaderAndIsr.leader() == targetReplicas.get(0)
                && new HashSet<>(leaderAndIsr.isr()).equals(new HashSet<>(targetReplicas));
    }

    private boolean isReplicaAssignmentAtTarget(
            TableBucket tableBucket, List<Integer> targetReplicas) throws Exception {
        return coordinatorContext.getAssignment(tableBucket).equals(targetReplicas)
                && isReplicaAssignmentPersisted(tableBucket, targetReplicas);
    }

    private boolean isReplicaAssignmentPersisted(
            TableBucket tableBucket, List<Integer> expectedReplicas) throws Exception {
        List<Integer> persistedAssignment = assignmentPersistenceByBucket.get(tableBucket);
        if (persistedAssignment != null) {
            return persistedAssignment.equals(expectedReplicas);
        }

        BucketAssignment bucketAssignment;
        if (tableBucket.getPartitionId() == null) {
            Optional<TableAssignment> assignment =
                    zooKeeperClient.getTableAssignment(tableBucket.getTableId());
            bucketAssignment =
                    assignment.isPresent()
                            ? assignment.get().getBucketAssignment(tableBucket.getBucket())
                            : null;
        } else {
            Optional<PartitionAssignment> assignment =
                    zooKeeperClient.getPartitionAssignment(tableBucket.getPartitionId());
            bucketAssignment =
                    assignment.isPresent()
                            ? assignment.get().getBucketAssignment(tableBucket.getBucket())
                            : null;
        }
        if (bucketAssignment == null) {
            return false;
        }
        persistedAssignment = new ArrayList<>(bucketAssignment.getReplicas());
        assignmentPersistenceByBucket.put(tableBucket, persistedAssignment);
        return persistedAssignment.equals(expectedReplicas);
    }

    private void maybeReassignedBucketLeaderIfRequired(
            TableBucket tableBucket, List<Integer> targetReplicas) throws Exception {
        LeaderAndIsr leaderAndIsr = coordinatorContext.getBucketLeaderAndIsr(tableBucket).get();
        int currentLeader = leaderAndIsr.leader();
        if (currentLeader != targetReplicas.get(0)) {
            LOG.info(
                    "Leader {} for tableBucket {} being reassigned. Re-electing leader to {}",
                    currentLeader,
                    tableBucket,
                    targetReplicas.get(0));
            tableBucketStateMachine.handleStateChange(
                    Collections.singleton(tableBucket),
                    OnlineBucket,
                    new ReassignmentLeaderElection(targetReplicas));
        } else if (coordinatorContext.isReplicaOnline(currentLeader, tableBucket)) {
            LOG.info(
                    "Leader {} for tableBucket {} being reassigned. is already in the new list of replicas {} and is alive",
                    currentLeader,
                    tableBucket,
                    targetReplicas);
            updateBucketEpochAndSendRequest(tableBucket, targetReplicas);
        } else {
            LOG.info(
                    "Leader {} for tableBucket {} being reassigned. is already in the new list of replicas {} but is dead",
                    currentLeader,
                    tableBucket,
                    targetReplicas);
            tableBucketStateMachine.handleStateChange(
                    Collections.singleton(tableBucket),
                    OnlineBucket,
                    new ReassignmentLeaderElection(targetReplicas));
        }
    }

    private void stopRemovedReplicasOfReassignedBucket(
            TableBucket tableBucket, List<Integer> removingReplicas) {
        Set<TableBucketReplica> replicasToBeMoved = new HashSet<>();
        removingReplicas.forEach(
                replica -> replicasToBeMoved.add(new TableBucketReplica(tableBucket, replica)));
        replicaStateMachine.handleStateChanges(replicasToBeMoved, OfflineReplica);
        replicaStateMachine.handleStateChanges(replicasToBeMoved, ReplicaMigrationStarted);
        replicaStateMachine.handleStateChanges(replicasToBeMoved, NonExistentReplica);
    }

    private void updateReplicaAssignmentForBucket(
            TableBucket tableBucket, List<Integer> targetReplicas) throws Exception {
        assignmentPersistenceByBucket.remove(tableBucket);
        long tableId = tableBucket.getTableId();
        @Nullable Long partitionId = tableBucket.getPartitionId();
        if (partitionId == null) {
            Map<Integer, List<Integer>> tableAssignment =
                    coordinatorContext.getTableAssignment(tableId);
            tableAssignment.put(tableBucket.getBucket(), targetReplicas);
            Map<Integer, BucketAssignment> newTableAssignment = new HashMap<>();
            tableAssignment.forEach(
                    (bucket, replicas) ->
                            newTableAssignment.put(bucket, new BucketAssignment(replicas)));
            zooKeeperClient.updateTableAssignment(
                    tableId,
                    new TableAssignment(newTableAssignment),
                    coordinatorContext.getCoordinatorZkVersion());
        } else {
            Map<Integer, List<Integer>> partitionAssignment =
                    coordinatorContext.getPartitionAssignment(
                            new TablePartition(tableId, partitionId));
            partitionAssignment.put(tableBucket.getBucket(), targetReplicas);
            Map<Integer, BucketAssignment> newPartitionAssignment = new HashMap<>();
            partitionAssignment.forEach(
                    (bucket, replicas) ->
                            newPartitionAssignment.put(bucket, new BucketAssignment(replicas)));
            zooKeeperClient.updatePartitionAssignment(
                    partitionId,
                    new PartitionAssignment(tableId, newPartitionAssignment),
                    coordinatorContext.getCoordinatorZkVersion());
        }
        assignmentPersistenceByBucket.put(tableBucket, new ArrayList<>(targetReplicas));
    }

    private List<AdjustIsrResultForBucket> tryProcessAdjustIsr(
            Map<TableBucket, LeaderAndIsr> leaderAndIsrList) {
        // TODO verify leader epoch.

        List<AdjustIsrResultForBucket> result = new ArrayList<>();
        Map<TableBucket, LeaderAndIsr> proposedChanges = new HashMap<>();
        for (Map.Entry<TableBucket, LeaderAndIsr> entry : leaderAndIsrList.entrySet()) {
            TableBucket tableBucket = entry.getKey();
            LeaderAndIsr tryAdjustLeaderAndIsr = entry.getValue();

            try {
                requireVerifiedBulkLoadRole(tableBucket);
                validateLeaderAndIsr(tableBucket, tryAdjustLeaderAndIsr);
            } catch (Exception e) {
                result.add(new AdjustIsrResultForBucket(tableBucket, ApiError.fromThrowable(e)));
                continue;
            }

            // Do the updates in ZK.
            LeaderAndIsr currentLeaderAndIsr =
                    coordinatorContext
                            .getBucketLeaderAndIsr(tableBucket)
                            .orElseThrow(
                                    () ->
                                            new FlussRuntimeException(
                                                    "Leader not found for table bucket "
                                                            + tableBucket));
            LeaderAndIsr newLeaderAndIsr =
                    new LeaderAndIsr(
                            // the leaderEpoch in request has been validated to be equal to current
                            // leaderEpoch, which means the leader is still the same, so we use
                            // leader and leaderEpoch in currentLeaderAndIsr.
                            currentLeaderAndIsr.leader(),
                            currentLeaderAndIsr.leaderEpoch(),
                            // TODO: reject the request if there is a replica in ISR is not online,
                            //  see KIP-841.
                            tryAdjustLeaderAndIsr.isr(),
                            tryAdjustLeaderAndIsr.standbyReplicas(),
                            coordinatorContext.getCoordinatorEpoch(),
                            currentLeaderAndIsr.bucketEpoch() + 1);
            proposedChanges.put(tableBucket, newLeaderAndIsr);
        }

        Map<TableBucket, LeaderAndIsr> committedChanges = new HashMap<>();
        try {
            zooKeeperClient.batchUpdateLeaderAndIsr(
                    proposedChanges, coordinatorContext.getCoordinatorZkVersion());
            proposedChanges.forEach(
                    (tableBucket, newLeaderAndIsr) -> {
                        committedChanges.put(tableBucket, newLeaderAndIsr);
                        result.add(new AdjustIsrResultForBucket(tableBucket, newLeaderAndIsr));
                    });
        } catch (Exception batchException) {
            LOG.error("Error when batch update leader and isr. Try one by one.", batchException);

            for (Map.Entry<TableBucket, LeaderAndIsr> entry : proposedChanges.entrySet()) {
                TableBucket tableBucket = entry.getKey();
                LeaderAndIsr newLeaderAndIsr = entry.getValue();
                try {
                    zooKeeperClient.updateLeaderAndIsr(
                            tableBucket,
                            newLeaderAndIsr,
                            coordinatorContext.getCoordinatorZkVersion());
                    committedChanges.put(tableBucket, newLeaderAndIsr);
                    result.add(new AdjustIsrResultForBucket(tableBucket, newLeaderAndIsr));
                } catch (Exception e) {
                    LOG.error("Error when register leader and isr.", e);
                    result.add(
                            new AdjustIsrResultForBucket(tableBucket, ApiError.fromThrowable(e)));
                }
            }
        }

        // update coordinator leader and isr cache.
        committedChanges.forEach(coordinatorContext::putBucketLeaderAndIsr);

        // First, try to judge whether the bucket is in rebalance task when isr change.
        committedChanges.keySet().forEach(this::tryToCompleteRebalanceTaskOnLeaderAndIsrChange);

        // TODO update metadata for all alive tablet servers.

        return result;
    }

    /**
     * Validate the new leader and isr.
     *
     * @param tableBucket table bucket
     * @param newLeaderAndIsr new leader and isr
     */
    private void validateLeaderAndIsr(TableBucket tableBucket, LeaderAndIsr newLeaderAndIsr) {
        if (coordinatorContext.getTablePathById(tableBucket.getTableId()) == null) {
            throw new UnknownTableOrBucketException("Unknown table id " + tableBucket.getTableId());
        }

        Optional<LeaderAndIsr> leaderAndIsrOpt =
                coordinatorContext.getBucketLeaderAndIsr(tableBucket);
        if (!leaderAndIsrOpt.isPresent()) {
            throw new UnknownTableOrBucketException("Unknown table or bucket " + tableBucket);
        } else {
            LeaderAndIsr currentLeaderAndIsr = leaderAndIsrOpt.get();
            if (newLeaderAndIsr.leaderEpoch() > currentLeaderAndIsr.leaderEpoch()
                    || newLeaderAndIsr.bucketEpoch() > currentLeaderAndIsr.bucketEpoch()
                    || newLeaderAndIsr.coordinatorEpoch()
                            > coordinatorContext.getCoordinatorEpoch()) {
                // If the replica leader has a higher replica epoch, then it is likely
                // that this node is no longer the active coordinator.
                throw new InvalidCoordinatorException(
                        "The coordinator is no longer the active coordinator.");
            } else if (newLeaderAndIsr.leaderEpoch() < currentLeaderAndIsr.leaderEpoch()) {
                throw new FencedLeaderEpochException(
                        "The request leader epoch in adjust isr request is lower than current leader epoch in coordinator.");
            } else if (newLeaderAndIsr.bucketEpoch() < currentLeaderAndIsr.bucketEpoch()) {
                // If the replica leader has a lower bucket epoch, then it is likely
                // that this node is not the leader.
                throw new InvalidUpdateVersionException(
                        "The request bucket epoch in adjust isr request is lower than current bucket epoch in coordinator.");
            } else {
                if (newLeaderAndIsr.leader() != currentLeaderAndIsr.leader()) {
                    String errorMsg =
                            String.format(
                                    "Rejecting adjustIsr request for table bucket %s because request leader %s "
                                            + "does not match current leader %s",
                                    tableBucket,
                                    newLeaderAndIsr.leader(),
                                    currentLeaderAndIsr.leader());
                    LOG.error(errorMsg);
                    throw new FencedLeaderEpochException(errorMsg);
                }

                if (!newLeaderAndIsr.isr().contains(currentLeaderAndIsr.leader())) {
                    String errorMsg =
                            String.format(
                                    "Rejecting adjustIsr request for table bucket %s because leader %s "
                                            + "is not in the new ISR %s",
                                    tableBucket,
                                    currentLeaderAndIsr.leader(),
                                    newLeaderAndIsr.isr());
                    LOG.error(errorMsg);
                    throw new IneligibleReplicaException(errorMsg);
                }

                // Check if the new ISR are all ineligible replicas (doesn't contain any shutting
                // down tabletServers).
                Set<Integer> ineligibleReplicas = new HashSet<>(newLeaderAndIsr.isr());
                ineligibleReplicas.removeAll(coordinatorContext.liveTabletServerSet());
                if (!ineligibleReplicas.isEmpty()) {
                    String errorMsg =
                            String.format(
                                    "Rejecting adjustIsr request for table bucket %s because it "
                                            + "specified ineligible replicas %s in the new ISR %s",
                                    tableBucket, ineligibleReplicas, newLeaderAndIsr.isr());
                    LOG.info(errorMsg);
                    throw new IneligibleReplicaException(errorMsg);
                }
            }

            List<Integer> isr = newLeaderAndIsr.isr();
            Set<Integer> assignment = new HashSet<>(coordinatorContext.getAssignment(tableBucket));
            if (!assignment.containsAll(isr)) {
                throw new FencedLeaderEpochException(
                        "The request isr in adjust isr request is not in assignment.");
            }
        }
    }

    private void tryProcessCommitKvSnapshot(
            CommitKvSnapshotEvent event, CompletableFuture<CommitKvSnapshotResponse> callback) {
        // validate
        try {
            validateFencedEvent(event);
        } catch (Exception e) {
            callback.completeExceptionally(e);
            return;
        }
        // commit the kv snapshot asynchronously
        TableBucket tb = event.getTableBucket();
        TablePath tablePath = coordinatorContext.getTablePathById(tb.getTableId());
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tb.getTableId());
        boolean hasIndexes = tableInfo != null && !tableInfo.getSchema().getIndexes().isEmpty();
        boolean sync = tableInfo.getSchema().hasSyncIndex();
        ioExecutor.execute(
                () -> {
                    try {
                        CompletedSnapshot completedSnapshot =
                                event.getAddCompletedSnapshotData().getCompletedSnapshot();
                        // add completed snapshot
                        CompletedSnapshotStore completedSnapshotStore =
                                completedSnapshotStoreManager.getOrCreateCompletedSnapshotStore(
                                        tablePath,
                                        tb,
                                        tableInfo != null && tableInfo.isIndexTable());
                        // this involves IO operation (ZK), so we do it in ioExecutor
                        Long previousRecoverySnapshotId =
                                event.getAddCompletedSnapshotData().getPreviousRecoverySnapshotId();
                        if (sync) {
                            Long progress =
                                    event.getAddCompletedSnapshotData().getSyncIndexAckedOffset();
                            long retainOffset =
                                    completedSnapshotStore.addSyncIndexSnapshot(
                                            completedSnapshot,
                                            previousRecoverySnapshotId,
                                            event.getBucketLeaderEpoch(),
                                            progress == null ? -1L : progress);
                            callback.complete(
                                    new CommitKvSnapshotResponse()
                                            .setMinRetainedSnapshotLogOffset(retainOffset));
                        } else {
                            completedSnapshotStore.add(
                                    completedSnapshot,
                                    previousRecoverySnapshotId,
                                    event.getBucketLeaderEpoch());
                            // Index replication may lag behind the snapshot. Followers of indexed
                            // tables receive the safe retention boundary through FetchLog.
                            if (!hasIndexes) {
                                coordinatorEventManager.put(
                                        new NotifyKvSnapshotOffsetEvent(
                                                tb, completedSnapshot.getLogOffset()));
                            }
                            callback.complete(new CommitKvSnapshotResponse());
                        }
                    } catch (Exception e) {
                        callback.completeExceptionally(e);
                    }
                });
    }

    private void processNotifyKvSnapshotOffsetEvent(NotifyKvSnapshotOffsetEvent event) {
        TableBucket tb = event.getTableBucket();
        long logOffset = event.getLogOffset();
        coordinatorRequestBatch.newBatch();
        coordinatorContext
                .getBucketLeaderAndIsr(tb)
                .ifPresent(
                        leaderAndIsr ->
                                coordinatorRequestBatch
                                        .addNotifyKvSnapshotOffsetRequestForTabletServers(
                                                coordinatorContext.getFollowers(
                                                        tb, leaderAndIsr.leader()),
                                                tb,
                                                logOffset));
        coordinatorRequestBatch.sendNotifyKvSnapshotOffsetRequest(
                coordinatorContext.getCoordinatorEpoch());
    }

    private void processNotifyLakeTableOffsetEvent(NotifyLakeTableOffsetEvent event) {
        Map<Long, LakeTableSnapshot> lakeTableSnapshots = event.getLakeTableSnapshots();
        Map<Long, Map<TableBucket, Long>> tableMaxTieredTimestamps =
                event.getTableMaxTieredTimestamps();
        coordinatorRequestBatch.newBatch();
        for (Map.Entry<Long, LakeTableSnapshot> lakeTableSnapshotEntry :
                lakeTableSnapshots.entrySet()) {
            LakeTableSnapshot lakeTableSnapshot = lakeTableSnapshotEntry.getValue();
            Map<TableBucket, Long> tableBucketMaxTieredTimestamps =
                    tableMaxTieredTimestamps.getOrDefault(
                            lakeTableSnapshotEntry.getKey(), Collections.emptyMap());
            long tableId = lakeTableSnapshotEntry.getKey();
            TableInfo table = coordinatorContext.getTableInfoById(tableId);
            Set<TableBucket> bucketsWithOffsets =
                    lakeTableSnapshot.getBucketLogEndOffset().keySet();
            // Idle buckets on DV tables still need the registered snapshot ID for position
            // index checkpoints, even when the commit reports no offset for them.
            Set<TableBucket> bucketsToNotify =
                    table != null && table.getTableConfig().isDeletionVectorsEnabled()
                            ? coordinatorContext.getAssignedBuckets(tableId)
                            : bucketsWithOffsets;
            for (TableBucket tb : bucketsToNotify) {
                coordinatorContext
                        .getBucketLeaderAndIsr(tb)
                        .ifPresent(
                                leaderAndIsr ->
                                        coordinatorRequestBatch
                                                .addNotifyLakeTableOffsetRequestForTableServers(
                                                        coordinatorContext.getAssignment(tb),
                                                        tb,
                                                        lakeTableSnapshot,
                                                        tableBucketMaxTieredTimestamps.get(tb)));
            }
        }
        coordinatorRequestBatch.sendNotifyLakeTableOffsetRequest(
                coordinatorContext.getCoordinatorEpoch());
    }

    private CommitRemoteLogManifestResponse tryProcessCommitRemoteLogManifest(
            CommitRemoteLogManifestEvent event) {
        CommitRemoteLogManifestData manifestData = event.getCommitRemoteLogManifestData();
        CommitRemoteLogManifestResponse response = new CommitRemoteLogManifestResponse();
        TableBucket tb = event.getTableBucket();
        try {
            validateFencedEvent(event);
            // do commit remote log manifest snapshot path to zk.
            zooKeeperClient.upsertRemoteLogManifestHandle(
                    tb,
                    new RemoteLogManifestHandle(
                            manifestData.getRemoteLogManifestPath(),
                            manifestData.getRemoteLogEndOffset()));
        } catch (Exception e) {
            LOG.error(
                    "Error when commit remote log manifest, the leader need to revert the commit.",
                    e);
            response.setCommitSuccess(false);
            return response;
        }

        response.setCommitSuccess(true);
        // send notify remote log offsets request to all replicas.
        coordinatorRequestBatch.newBatch();
        coordinatorContext
                .getBucketLeaderAndIsr(tb)
                .ifPresent(
                        leaderAndIsr ->
                                coordinatorRequestBatch
                                        .addNotifyRemoteLogOffsetsRequestForTabletServers(
                                                coordinatorContext.getFollowers(
                                                        tb, leaderAndIsr.leader()),
                                                tb,
                                                manifestData.getRemoteLogStartOffset(),
                                                manifestData.getRemoteLogEndOffset(),
                                                manifestData.getHighestCopiedEndOffset()));
        coordinatorRequestBatch.sendNotifyRemoteLogOffsetsRequest(
                coordinatorContext.getCoordinatorEpoch());
        return response;
    }

    private <T> void processAccessContext(AccessContextEvent<T> event) {
        try {
            T result = event.getAccessFunction().apply(coordinatorContext);
            event.getResultFuture().complete(result);
        } catch (Throwable t) {
            event.getResultFuture().completeExceptionally(t);
        }
    }

    private void tryProcessCommitLakeTableSnapshot(
            CommitLakeTableSnapshotEvent commitLakeTableSnapshotEvent,
            CompletableFuture<CommitLakeTableSnapshotResponse> callback) {
        CommitLakeTableSnapshotsData commitLakeTableSnapshotsData =
                commitLakeTableSnapshotEvent.getCommitLakeTableSnapshotsData();
        if (commitLakeTableSnapshotsData.getLakeTableSnapshotMetadatas().isEmpty()) {
            handleCommitLakeTableSnapshotV1(commitLakeTableSnapshotEvent, callback);
        } else {
            handleCommitLakeTableSnapshotV2(commitLakeTableSnapshotEvent, callback);
        }
    }

    private void handleCommitLakeTableSnapshotV1(
            CommitLakeTableSnapshotEvent commitLakeTableSnapshotEvent,
            CompletableFuture<CommitLakeTableSnapshotResponse> callback) {
        // commit the lake table snapshot asynchronously
        CommitLakeTableSnapshotsData commitLakeTableSnapshotsData =
                commitLakeTableSnapshotEvent.getCommitLakeTableSnapshotsData();
        Map<Long, LakeTableSnapshot> lakeTableSnapshots =
                commitLakeTableSnapshotsData.getLakeTableSnapshot();
        Map<Long, TableInfo> tableInfos = new HashMap<>();
        for (Long tableId : lakeTableSnapshots.keySet()) {
            TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
            if (tableInfo != null) {
                tableInfos.put(tableId, tableInfo);
            }
        }

        ioExecutor.execute(
                () -> {
                    try {
                        CommitLakeTableSnapshotResponse response =
                                new CommitLakeTableSnapshotResponse();
                        Set<Long> failedTableIds = new HashSet<>();
                        for (Map.Entry<Long, LakeTableSnapshot> lakeTableSnapshotEntry :
                                lakeTableSnapshots.entrySet()) {
                            Long tableId = lakeTableSnapshotEntry.getKey();

                            PbCommitLakeTableSnapshotRespForTable tableResp =
                                    response.addTableResp();
                            tableResp.setTableId(tableId);

                            try {
                                TableInfo tableInfo = tableInfos.get(tableId);
                                if (tableInfo == null) {
                                    throw new TableNotExistException(
                                            "Table "
                                                    + tableId
                                                    + " not found in coordinator context.");
                                }

                                if (tableInfo.getTableConfig().isDeletionVectorsEnabled()) {
                                    throw missingPositionIndexManifestException(tableId);
                                }
                                // this involves IO operation (ZK), so we do it in ioExecutor
                                LakeTableHelper.registerLakeTableSnapshotV1(
                                        zooKeeperClient,
                                        tableId,
                                        lakeTableSnapshotEntry.getValue());
                            } catch (Exception e) {
                                failedTableIds.add(tableId);
                                ApiError error = ApiError.fromThrowable(e);
                                tableResp.setError(error.error().code(), error.message());
                            }
                        }

                        notifyLakeTableOffsets(
                                commitLakeTableSnapshotsData.getLakeTableSnapshot(),
                                commitLakeTableSnapshotsData.getTableMaxTieredTimestamps(),
                                failedTableIds);
                        callback.complete(response);
                    } catch (Exception e) {
                        callback.completeExceptionally(e);
                    }
                });
    }

    private void notifyLakeTableOffsets(
            Map<Long, LakeTableSnapshot> committedLakeTableSnapshots,
            Map<Long, Map<TableBucket, Long>> tableMaxTieredTimestamps,
            Set<Long> failedTableIds) {
        committedLakeTableSnapshots.keySet().removeAll(failedTableIds);
        tableMaxTieredTimestamps.keySet().removeAll(failedTableIds);
        if (!committedLakeTableSnapshots.isEmpty()) {
            coordinatorEventManager.put(
                    new NotifyLakeTableOffsetEvent(
                            committedLakeTableSnapshots, tableMaxTieredTimestamps));
        }
    }

    private void handleCommitLakeTableSnapshotV2(
            CommitLakeTableSnapshotEvent commitLakeTableSnapshotEvent,
            CompletableFuture<CommitLakeTableSnapshotResponse> callback) {
        CommitLakeTableSnapshotsData commitLakeTableSnapshotsData =
                commitLakeTableSnapshotEvent.getCommitLakeTableSnapshotsData();
        Map<Long, CommitLakeTableSnapshotsData.CommitLakeTableSnapshot>
                commitLakeTableSnapshotByTableId =
                        commitLakeTableSnapshotsData.getCommitLakeTableSnapshotByTableId();
        Set<Long> unavailableTableIds = new HashSet<>();
        Map<Long, TableInfo> tableInfos = new HashMap<>();
        for (Long tableId : commitLakeTableSnapshotByTableId.keySet()) {
            TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
            if (coordinatorContext.getTablePathById(tableId) == null
                    || tableInfo == null
                    || coordinatorContext.isTableQueuedForDeletion(tableId)) {
                unavailableTableIds.add(tableId);
            } else {
                tableInfos.put(tableId, tableInfo);
            }
        }
        ioExecutor.execute(
                () -> {
                    try {
                        CommitLakeTableSnapshotResponse response =
                                new CommitLakeTableSnapshotResponse();
                        Set<Long> failedTableIds = new HashSet<>();
                        Map<Long, LakeTableSnapshot> snapshotsToNotify =
                                commitLakeTableSnapshotsData.getLakeTableSnapshot();
                        for (Map.Entry<Long, CommitLakeTableSnapshotsData.CommitLakeTableSnapshot>
                                entry : commitLakeTableSnapshotByTableId.entrySet()) {
                            PbCommitLakeTableSnapshotRespForTable tableResp =
                                    response.addTableResp();
                            long tableId = entry.getKey();
                            tableResp.setTableId(tableId);
                            try {
                                CommitLakeTableSnapshotsData.CommitLakeTableSnapshot snapshot =
                                        entry.getValue();
                                if (snapshot.getLakeSnapshotMetadata() == null) {
                                    throw new FlussRuntimeException(
                                            "Lake snapshot metadata is null for table " + tableId);
                                }
                                if (unavailableTableIds.contains(tableId)) {
                                    throw new TableNotExistException(
                                            "Table "
                                                    + tableId
                                                    + " not found or queued for deletion in coordinator context.");
                                }
                                TableInfo tableInfo = tableInfos.get(tableId);
                                String deltaManifest = snapshot.getPositionIndexDeltaManifestPath();
                                // a manifest is registered regardless of the table's options,
                                // so a registration is never dropped
                                if (deltaManifest != null) {
                                    lakeTableHelper.registerLakeTableSnapshotV2(
                                            tableInfo,
                                            snapshot.getLakeSnapshotMetadata(),
                                            snapshot.getEarliestSnapshotIDToKeep(),
                                            new FlussPositionIndexStore(
                                                    FlussPaths.remoteLakeTableSnapshotDir(
                                                            tableInfo, conf)),
                                            deltaManifest);
                                    // A rewrite can advance the position index without new offsets.
                                    // DV buckets still need the registered snapshot ID.
                                    if (!snapshotsToNotify.containsKey(tableId)) {
                                        long snapshotId =
                                                snapshot.getLakeSnapshotMetadata().getSnapshotId();
                                        snapshotsToNotify.put(
                                                tableId,
                                                new LakeTableSnapshot(
                                                        snapshotId, Collections.emptyMap()));
                                    }
                                } else if (tableInfo.getTableConfig().isDeletionVectorsEnabled()) {
                                    throw missingPositionIndexManifestException(tableId);
                                } else {
                                    lakeTableHelper.registerLakeTableSnapshotV2(
                                            tableId,
                                            snapshot.getLakeSnapshotMetadata(),
                                            snapshot.getEarliestSnapshotIDToKeep());
                                }
                            } catch (Exception e) {
                                failedTableIds.add(tableId);
                                ApiError error = ApiError.fromThrowable(e);
                                tableResp.setError(error.error().code(), error.message());
                            }
                        }
                        notifyLakeTableOffsets(
                                snapshotsToNotify,
                                commitLakeTableSnapshotsData.getTableMaxTieredTimestamps(),
                                failedTableIds);
                        callback.complete(response);
                    } catch (Exception e) {
                        callback.completeExceptionally(e);
                    }
                });
    }

    /**
     * The error for a lake snapshot commit without a position index delta manifest on a table with
     * deletion vectors. Only tiering services that predate deletion vectors omit it, and they
     * commit a round's rows without deleting the old versions of its keys.
     */
    private static UnsupportedVersionException missingPositionIndexManifestException(long tableId) {
        return new UnsupportedVersionException(
                String.format(
                        "Table %d has '%s' enabled, but the commit of its lake snapshot carries no"
                                + " position index delta manifest. It comes from a tiering service"
                                + " that does not support deletion vectors, which would leave the"
                                + " old rows of changed keys live in the lake.",
                        tableId, ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key()));
    }

    private ControlledShutdownResponse tryProcessControlledShutdown(
            ControlledShutdownEvent controlledShutdownEvent) {
        long startTimeMs = System.currentTimeMillis();
        ControlledShutdownResponse response = new ControlledShutdownResponse();

        // TODO here we need to check tabletServerEpoch, avoid to receive controlled shutdown
        // request from an old tabletServer. Trace by https://github.com/alibaba/fluss/issues/1153
        int tabletServerEpoch = controlledShutdownEvent.getTabletServerEpoch();

        int tabletServerId = controlledShutdownEvent.getTabletServerId();
        LOG.info(
                "Try to process controlled shutdown for tabletServer: {} of tabletServer epoch: {}",
                controlledShutdownEvent.getTabletServerId(),
                tabletServerEpoch);

        if (!coordinatorContext.liveOrShuttingDownTabletServers().contains(tabletServerId)) {
            throw new TabletServerNotAvailableException(
                    "TabletServer" + tabletServerId + " is not available.");
        }

        coordinatorContext.shuttingDownTabletServers().add(tabletServerId);
        LOG.debug(
                "All shutting down tabletServers: {}",
                coordinatorContext.shuttingDownTabletServers());
        LOG.debug("All live tabletServers: {}", coordinatorContext.liveTabletServerSet());

        Set<TableBucketReplica> replicasOnTabletServer =
                coordinatorContext.replicasOnTabletServer(tabletServerId);
        List<TableBucketReplica> replicasToActOn =
                replicasOnTabletServer.stream()
                        .filter(
                                replica -> {
                                    TableBucket tableBucket = replica.getTableBucket();
                                    return !coordinatorContext.getAssignment(tableBucket).isEmpty()
                                            && coordinatorContext
                                                    .getBucketLeaderAndIsr(tableBucket)
                                                    .isPresent()
                                            && !coordinatorContext.isToBeDeleted(tableBucket);
                                })
                        .collect(Collectors.toList());

        Set<TableBucket> bucketsLedByServer = new HashSet<>();
        Set<TableBucketReplica> replicasFollowedByServer = new HashSet<>();
        for (TableBucketReplica replica : replicasToActOn) {
            TableBucket tableBucket = replica.getTableBucket();
            if (replica.getReplica()
                    == coordinatorContext.getBucketLeaderAndIsr(tableBucket).get().leader()) {
                bucketsLedByServer.add(tableBucket);
            } else {
                replicasFollowedByServer.add(replica);
            }
        }

        long leaderMigrationStartTimeMs = System.currentTimeMillis();
        tableBucketStateMachine.handleStateChange(
                bucketsLedByServer, OnlineBucket, new ControlledShutdownLeaderElection());
        LOG.info(
                "Processed controlled shutdown leader state changes for {} buckets on tabletServer {} in {} ms.",
                bucketsLedByServer.size(),
                tabletServerId,
                System.currentTimeMillis() - leaderMigrationStartTimeMs);

        // TODO need send stop request to the leader?

        // If the tabletServer is a follower, updates the isr in ZK and notifies the current leader.
        long followerOfflineStartTimeMs = System.currentTimeMillis();
        replicaStateMachine.handleStateChanges(replicasFollowedByServer, OfflineReplica);
        LOG.info(
                "Processed {} follower replica offline transitions for controlled shutdown of tabletServer {} in {} ms.",
                replicasFollowedByServer.size(),
                tabletServerId,
                System.currentTimeMillis() - followerOfflineStartTimeMs);

        // Return the list of buckets that are still being managed by the controlled shutdown
        // tabletServer after leader migration.
        Set<TableBucket> remainingLeaderBuckets =
                coordinatorContext.getBucketsWithLeaderIn(tabletServerId);
        response.addAllRemainingLeaderBuckets(
                remainingLeaderBuckets.stream()
                        .map(ServerRpcMessageUtils::fromTableBucket)
                        .collect(Collectors.toList()));
        LOG.info(
                "Completed controlled shutdown for tabletServer {} in {} ms; {} leader buckets remain.",
                tabletServerId,
                System.currentTimeMillis() - startTimeMs,
                remainingLeaderBuckets.size());
        return response;
    }

    private void validateFencedEvent(FencedCoordinatorEvent event) {
        TableBucket tb = event.getTableBucket();
        if (coordinatorContext.getTablePathById(tb.getTableId()) == null) {
            throw new UnknownTableOrBucketException("Unknown table id " + tb.getTableId());
        }
        Optional<LeaderAndIsr> leaderAndIsrOpt = coordinatorContext.getBucketLeaderAndIsr(tb);
        if (!leaderAndIsrOpt.isPresent()) {
            throw new UnknownTableOrBucketException("Unknown table or bucket " + tb);
        }

        LeaderAndIsr currentLeaderAndIsr = leaderAndIsrOpt.get();

        // todo: It will still happen that the request (with a ex-coordinator epoch) is send to a
        // ex-coordinator.
        // we may need to leverage zk to valid it while put data into zk using CAS like Kafka.
        int coordinatorEpoch = event.getCoordinatorEpoch();
        int bucketLeaderEpoch = event.getBucketLeaderEpoch();
        if (bucketLeaderEpoch > currentLeaderAndIsr.bucketEpoch()
                || coordinatorEpoch > coordinatorContext.getCoordinatorEpoch()) {
            // If the replica leader has a higher replica epoch,
            // or the request has a higher coordinator epoch,
            // then it is likely that this node is no longer the active coordinator.
            throw new InvalidCoordinatorException(
                    "The coordinator is no longer the active coordinator.");
        }

        if (bucketLeaderEpoch < currentLeaderAndIsr.leaderEpoch()) {
            throw new FencedLeaderEpochException(
                    "The request leader epoch in coordinator event: "
                            + event.getClass().getSimpleName()
                            + " is lower than current leader epoch in coordinator.");
        }

        if (tb.getPartitionId() != null) {
            if (!coordinatorContext.containsPartitionId(tb.getPartitionId())) {
                throw new UnknownTableOrBucketException("Unknown partition bucket: " + tb);
            }
        } else {
            if (!coordinatorContext.containsTableId(tb.getTableId())) {
                throw new UnknownTableOrBucketException("Unknown table id " + tb.getTableId());
            }
        }
    }

    /** Update metadata cache for all remote tablet servers when coordinator startup. */
    private void updateTabletServerMetadataCacheWhenStartup(Set<ServerInfo> aliveTabletServers) {
        coordinatorRequestBatch.newBatch();
        Set<Integer> serverIds =
                aliveTabletServers.stream().map(ServerInfo::id).collect(Collectors.toSet());

        Set<Long> tablesToBeDeleted = coordinatorContext.getTablesToBeDeleted();

        tablesToBeDeleted.forEach(
                tableId ->
                        coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                                serverIds, tableId, null, Collections.emptySet()));

        Set<TablePartition> partitionsToBeDeleted = coordinatorContext.getPartitionsToBeDeleted();
        partitionsToBeDeleted.forEach(
                tablePartition ->
                        coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                                serverIds,
                                tablePartition.getTableId(),
                                tablePartition.getPartitionId(),
                                Collections.emptySet()));

        Set<TableBucket> tableBuckets = new HashSet<>();
        coordinatorContext
                .bucketLeaderAndIsr()
                .forEach(
                        (tableBucket, leaderAndIsr) -> {
                            if (!coordinatorContext.isToBeDeleted(tableBucket)) {
                                tableBuckets.add(tableBucket);
                            }
                        });
        coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                serverIds, null, null, tableBuckets);
        Map<Long, Set<Integer>> tombstoneTargets = addIndexedPartitionedTableMetadata(serverIds);
        addPartitionTombstones(tombstoneTargets);
        coordinatorRequestBatch.sendUpdateMetadataRequest(this::onPartitionTombstoneSendFailure);
    }

    /** Update metadata cache for all remote tablet servers. */
    private void updateTabletServerMetadataCache(
            Set<ServerInfo> aliveTabletServers,
            @Nullable Long tableId,
            @Nullable Long partitionId,
            Set<TableBucket> tableBuckets) {
        coordinatorRequestBatch.newBatch();
        Set<Integer> serverIds =
                aliveTabletServers.stream().map(ServerInfo::id).collect(Collectors.toSet());
        coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                serverIds, tableId, partitionId, tableBuckets);
        coordinatorRequestBatch.sendUpdateMetadataRequest();
    }

    private void updateTabletServerPartitionTombstone(long tableId, @Nullable Long partitionId) {
        coordinatorRequestBatch.newBatch();
        Set<Integer> serverIds = coordinatorContext.getLiveTabletServers().keySet();
        coordinatorRequestBatch.addUpdateMetadataRequestForTabletServers(
                serverIds, tableId, partitionId, Collections.emptySet());
        addPartitionTombstones(Collections.singletonMap(tableId, serverIds));
        coordinatorRequestBatch.sendUpdateMetadataRequest(this::onPartitionTombstoneSendFailure);
    }

    private void updateBucketEpochAndSendRequest(TableBucket tableBucket, List<Integer> newReplicas)
            throws Exception {
        Optional<LeaderAndIsr> leaderAndIsrOpt = zooKeeperClient.getLeaderAndIsr(tableBucket);
        if (!leaderAndIsrOpt.isPresent()) {
            return;
        }
        LeaderAndIsr leaderAndIsr = leaderAndIsrOpt.get();

        // pass the original isr not include the new replicas.
        LeaderAndIsr newLeaderAndIsr = leaderAndIsr.newLeaderAndIsr(leaderAndIsr.isr());

        // TODO: Keep CoordinatorContext consistent when a ZooKeeper write fails or has an
        // uncertain outcome. See https://github.com/apache/fluss/issues/5108.
        coordinatorContext.putBucketLeaderAndIsr(tableBucket, newLeaderAndIsr);
        zooKeeperClient.updateLeaderAndIsr(
                tableBucket, newLeaderAndIsr, coordinatorContext.getCoordinatorZkVersion());

        sendLeaderAndIsrRequest(tableBucket, newReplicas, newLeaderAndIsr);
    }

    private void sendCurrentLeaderAndIsrRequest(TableBucket tableBucket, List<Integer> replicas)
            throws Exception {
        Optional<LeaderAndIsr> leaderAndIsrOpt = zooKeeperClient.getLeaderAndIsr(tableBucket);
        if (!leaderAndIsrOpt.isPresent()) {
            return;
        }
        sendCurrentLeaderAndIsrRequest(tableBucket, replicas, leaderAndIsrOpt.get());
    }

    private void sendCurrentLeaderAndIsrRequest(
            TableBucket tableBucket, List<Integer> replicas, LeaderAndIsr leaderAndIsr) {
        coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);
        sendLeaderAndIsrRequest(tableBucket, replicas, leaderAndIsr);
    }

    private void sendLeaderAndIsrRequest(
            TableBucket tableBucket, List<Integer> replicas, LeaderAndIsr leaderAndIsr) {
        String partitionName = null;
        if (tableBucket.getPartitionId() != null) {
            partitionName = coordinatorContext.getPartitionName(tableBucket.getPartitionId());
            if (partitionName == null) {
                LOG.error("Can't find partition name for partition: {}.", tableBucket.getBucket());
                return;
            }
        }

        coordinatorRequestBatch.newBatch();
        coordinatorRequestBatch.addNotifyLeaderRequestForTabletServers(
                new HashSet<>(replicas),
                PhysicalTablePath.of(
                        coordinatorContext.getTablePathById(tableBucket.getTableId()),
                        partitionName),
                tableBucket,
                replicas,
                leaderAndIsr);
        coordinatorRequestBatch.sendRequestToTabletServers(
                coordinatorContext.getCoordinatorEpoch());
    }

    CompletedSnapshotStoreManager completedSnapshotStoreManager() {
        return completedSnapshotStoreManager;
    }

    BulkLoadManager bulkLoadManager() {
        return bulkLoadManager;
    }

    private static final class ReplicaReassignment {
        private final List<Integer> replicas;
        private final List<Integer> addingReplicas;
        private final List<Integer> removingReplicas;

        private ReplicaReassignment(
                List<Integer> replicas,
                List<Integer> addingReplicas,
                List<Integer> removingReplicas) {
            this.replicas = Collections.unmodifiableList(replicas);
            this.addingReplicas = Collections.unmodifiableList(addingReplicas);
            this.removingReplicas = Collections.unmodifiableList(removingReplicas);
        }

        private static ReplicaReassignment build(
                List<Integer> originReplicas, List<Integer> targetReplicas) {
            // targetReplicas behind originReplicas in full set.
            List<Integer> fullReplicaSet = new ArrayList<>(targetReplicas);
            fullReplicaSet.addAll(originReplicas);
            fullReplicaSet = fullReplicaSet.stream().distinct().collect(Collectors.toList());

            List<Integer> newAddingReplicas = new ArrayList<>(fullReplicaSet);
            newAddingReplicas.removeAll(originReplicas);

            List<Integer> newRemovingReplicas = new ArrayList<>(originReplicas);
            newRemovingReplicas.removeAll(targetReplicas);

            return new ReplicaReassignment(fullReplicaSet, newAddingReplicas, newRemovingReplicas);
        }

        private List<Integer> getTargetReplicas() {
            List<Integer> computed = new ArrayList<>(replicas);
            computed.removeAll(removingReplicas);
            return Collections.unmodifiableList(computed);
        }

        private boolean isBeingReassigned() {
            return !addingReplicas.isEmpty() || !removingReplicas.isEmpty();
        }

        @Override
        public String toString() {
            return String.format(
                    "ReplicaAssignment(replicas=%s, addingReplicas=%s, removingReplicas=%s)",
                    replicas, addingReplicas, removingReplicas);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }

            if (o == null || getClass() != o.getClass()) {
                return false;
            }

            ReplicaReassignment that = (ReplicaReassignment) o;
            return Objects.equals(replicas, that.replicas)
                    && Objects.equals(addingReplicas, that.addingReplicas)
                    && Objects.equals(removingReplicas, that.removingReplicas);
        }

        @Override
        public int hashCode() {
            return Objects.hash(replicas, addingReplicas, removingReplicas);
        }
    }
}
