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

package org.apache.fluss.server.replica;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.config.cluster.ServerReconfigurable;
import org.apache.fluss.exception.ConfigException;
import org.apache.fluss.exception.FencedLeaderEpochException;
import org.apache.fluss.exception.HistoricalPartitionThrottledException;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.InvalidCoordinatorException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.InvalidRequiredAcksException;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.LogOffsetOutOfRangeException;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.exception.NonPrimaryKeyTableException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.exception.StorageException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.plugin.PluginManager;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KeyRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.LimitScanResultForBucket;
import org.apache.fluss.rpc.entity.ListOffsetsResultForBucket;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.entity.PrefixLookupResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.entity.TableStatsResultForBucket;
import org.apache.fluss.rpc.entity.WriteResultForBucket;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.NotifyKvSnapshotOffsetResponse;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetResponse;
import org.apache.fluss.rpc.messages.NotifyRemoteLogOffsetsResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.coordinator.CoordinatorContext;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.LakeBucketOffset;
import org.apache.fluss.server.entity.LookupDataForBucket;
import org.apache.fluss.server.entity.NotifyKvSnapshotOffsetData;
import org.apache.fluss.server.entity.NotifyLakeTableOffsetData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.entity.NotifyRemoteLogOffsetsData;
import org.apache.fluss.server.entity.ProduceLogDataForBucket;
import org.apache.fluss.server.entity.PutKvDataForBucket;
import org.apache.fluss.server.entity.StopReplicaData;
import org.apache.fluss.server.entity.StopReplicaResultForBucket;
import org.apache.fluss.server.entity.UserContext;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.KvSnapshotResource;
import org.apache.fluss.server.kv.scan.ScannerManager;
import org.apache.fluss.server.kv.snapshot.CompletedKvSnapshotCommitter;
import org.apache.fluss.server.kv.snapshot.DefaultSnapshotContext;
import org.apache.fluss.server.log.FetchDataInfo;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.ListOffsetsParam;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.LogReadInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.checkpoint.OffsetCheckpointFile;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.UserMetrics;
import org.apache.fluss.server.metrics.group.BucketMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.delay.DelayedFetchLog;
import org.apache.fluss.server.replica.delay.DelayedFetchLog.FetchBucketStatus;
import org.apache.fluss.server.replica.delay.DelayedOperationManager;
import org.apache.fluss.server.replica.delay.DelayedTableBucketKey;
import org.apache.fluss.server.replica.delay.DelayedWrite;
import org.apache.fluss.server.replica.fetcher.InitialFetchStatus;
import org.apache.fluss.server.replica.fetcher.ReplicaFetcherManager;
import org.apache.fluss.server.replica.historical.HistoricalPartitionManager;
import org.apache.fluss.server.storage.DiskUsageMonitor;
import org.apache.fluss.server.storage.LocalDiskManager;
import org.apache.fluss.server.utils.FatalErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.config.ConfigOptions.KV_FORMAT_VERSION_2;
import static org.apache.fluss.server.TabletManagerBase.getPartitionRegistration;
import static org.apache.fluss.server.TabletManagerBase.getTableInfo;
import static org.apache.fluss.utils.ExceptionUtils.firstOrSuppressed;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;
import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/** A manager for replica. */
public class ReplicaManager implements ServerReconfigurable {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaManager.class);

    public static final String HIGH_WATERMARK_CHECKPOINT_FILE_NAME = "high-watermark-checkpoint";

    /**
     * The first PUT_KV API version whose clients understand the {@link
     * Errors#STORAGE_BACKPRESSURE_EXCEPTION} error code (72). Rejections for older versions are
     * downgraded to the retriable {@link Errors#KV_STORAGE_EXCEPTION} to keep rolling upgrades
     * safe.
     */
    private static final short PUT_KV_VERSION_WITH_STORAGE_BACKPRESSURE = 2;

    private final Configuration conf;
    private final Scheduler scheduler;
    private final LogManager logManager;
    private final KvManager kvManager;
    private final ZooKeeperClient zkClient;
    protected final int serverId;
    private final AtomicBoolean highWatermarkCheckPointThreadStarted = new AtomicBoolean(false);
    private final Map<File, OffsetCheckpointFile> highWatermarkCheckpoints;
    private final LocalDiskManager localDiskManager;

    @GuardedBy("replicaStateChangeLock")
    private final Map<TableBucket, HostedReplica> allReplicas = new ConcurrentHashMap<>();

    private final TabletServerMetadataCache metadataCache;
    private final ExecutorService ioExecutor;
    private final ProjectionPushdownCache projectionsCache = new ProjectionPushdownCache();
    private final Lock replicaStateChangeLock = new ReentrantLock();

    /**
     * delayed write operation manager is used to manage the delayed write operation, which is
     * waited for other follower replicas ack.
     */
    private final DelayedOperationManager<DelayedWrite<?>> delayedWriteManager;

    /**
     * delayed fetch log operation manager is used to manage the delayed fetch log operation, which
     * is waited for the available fetch log size bigger than the minLogFetchSize or the wait time
     * is up.
     */
    private final DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager;

    private final ReplicaFetcherManager replicaFetcherManager;
    // The manager used to manager the replica alter, especially the isr expand and shrink.
    private final AdjustIsrManager adjustIsrManager;
    private final FatalErrorHandler fatalErrorHandler;

    /** epoch of the coordinator that last changed the leader. */
    @GuardedBy("replicaStateChangeLock")
    private volatile int coordinatorEpoch = CoordinatorContext.INITIAL_COORDINATOR_EPOCH;

    // for kv snapshot
    private final KvSnapshotResource kvSnapshotResource;
    private final DefaultSnapshotContext kvSnapshotContext;

    /** The minimum number of in-sync replicas required for writes with acks=-1. */
    private volatile int minInSyncReplicas;

    // remote log manager for remote log storage.
    private final RemoteLogManager remoteLogManager;

    // for metrics
    private final TabletServerMetricGroup serverMetricGroup;
    private final UserMetrics userMetrics;
    private final String internalListenerName;

    private final Clock clock;

    private final ScannerManager scannerManager;

    private final HistoricalPartitionManager historicalPartitionManager;
    // Guarded by replicaStateChangeLock. One remote read per table, with per-instance application.
    private final Map<Long, CompletableFuture<CachedFrozenLakeProgress>> frozenLakeRefreshes =
            new HashMap<>();
    private final Map<Long, CachedFrozenLakeProgress> frozenLakeProgress = new HashMap<>();
    private final Map<Long, Long> lakeNotificationVersions = new HashMap<>();

    public ReplicaManager(
            Configuration conf,
            Scheduler scheduler,
            LogManager logManager,
            KvManager kvManager,
            ZooKeeperClient zkClient,
            int serverId,
            TabletServerMetadataCache metadataCache,
            RpcClient rpcClient,
            CoordinatorGateway coordinatorGateway,
            CompletedKvSnapshotCommitter completedKvSnapshotCommitter,
            FatalErrorHandler fatalErrorHandler,
            TabletServerMetricGroup serverMetricGroup,
            UserMetrics userMetrics,
            ScannerManager scannerManager,
            Clock clock,
            ExecutorService ioExecutor,
            LocalDiskManager localDiskManager,
            @Nullable PluginManager pluginManager)
            throws IOException {
        this(
                conf,
                scheduler,
                logManager,
                kvManager,
                zkClient,
                serverId,
                metadataCache,
                rpcClient,
                coordinatorGateway,
                completedKvSnapshotCommitter,
                fatalErrorHandler,
                serverMetricGroup,
                userMetrics,
                new RemoteLogManager(
                        conf,
                        zkClient,
                        coordinatorGateway,
                        localDiskManager,
                        logManager,
                        clock,
                        ioExecutor),
                scannerManager,
                clock,
                ioExecutor,
                localDiskManager,
                pluginManager);
    }

    @VisibleForTesting
    ReplicaManager(
            Configuration conf,
            Scheduler scheduler,
            LogManager logManager,
            KvManager kvManager,
            ZooKeeperClient zkClient,
            int serverId,
            TabletServerMetadataCache metadataCache,
            RpcClient rpcClient,
            CoordinatorGateway coordinatorGateway,
            CompletedKvSnapshotCommitter completedKvSnapshotCommitter,
            FatalErrorHandler fatalErrorHandler,
            TabletServerMetricGroup serverMetricGroup,
            UserMetrics userMetrics,
            RemoteLogManager remoteLogManager,
            ScannerManager scannerManager,
            Clock clock,
            ExecutorService ioExecutor,
            LocalDiskManager localDiskManager,
            @Nullable PluginManager pluginManager)
            throws IOException {
        this.conf = conf;
        this.zkClient = zkClient;
        this.scheduler = scheduler;
        this.localDiskManager = localDiskManager;
        this.logManager = logManager;
        this.kvManager = kvManager;
        this.serverId = serverId;
        this.metadataCache = metadataCache;

        this.highWatermarkCheckpoints = new HashMap<>();
        for (File dataDir : localDiskManager.dataDirs()) {
            highWatermarkCheckpoints.put(
                    dataDir,
                    new OffsetCheckpointFile(
                            new File(dataDir, HIGH_WATERMARK_CHECKPOINT_FILE_NAME)));
        }
        this.delayedWriteManager =
                new DelayedOperationManager<>(
                        "delay write",
                        serverId,
                        conf.getInt(ConfigOptions.LOG_REPLICA_WRITE_OPERATION_PURGE_NUMBER));
        this.delayedFetchLogManager =
                new DelayedOperationManager<>(
                        "delay fetch log",
                        serverId,
                        conf.getInt(ConfigOptions.LOG_REPLICA_FETCH_OPERATION_PURGE_NUMBER));
        this.internalListenerName = conf.get(ConfigOptions.INTERNAL_LISTENER_NAME);

        this.replicaFetcherManager =
                new ReplicaFetcherManager(
                        conf,
                        rpcClient,
                        serverId,
                        this,
                        (nodeId) -> metadataCache.getTabletServer(nodeId, internalListenerName));
        this.adjustIsrManager = new AdjustIsrManager(scheduler, coordinatorGateway, serverId);
        this.fatalErrorHandler = fatalErrorHandler;

        // for kv snapshot
        this.kvSnapshotResource = KvSnapshotResource.create(serverId, conf, ioExecutor);
        this.kvSnapshotContext =
                DefaultSnapshotContext.create(
                        zkClient, completedKvSnapshotCommitter, kvSnapshotResource, conf);
        this.remoteLogManager = remoteLogManager;
        this.serverMetricGroup = serverMetricGroup;
        this.userMetrics = userMetrics;
        this.clock = clock;
        this.ioExecutor = ioExecutor;
        this.minInSyncReplicas = conf.get(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER);
        this.scannerManager = checkNotNull(scannerManager, "scannerManager");
        // Historical lookup cache capacity currently uses only the first data volume.
        File dataDir = localDiskManager.dataDirs().get(0);
        long dataDirVolumeBytes = Files.getFileStore(dataDir.toPath()).getTotalSpace();
        this.historicalPartitionManager =
                new HistoricalPartitionManager(
                        conf,
                        pluginManager,
                        localDiskManager,
                        dataDir,
                        dataDirVolumeBytes,
                        scheduler);

        registerMetrics();
    }

    public void startup() {
        historicalPartitionManager.startup(scheduler);
        // start up ISR expiration thread.
        // A follower can log behind leader for up tp configOptions#LOG_REPLICA_MAX_LAG_TIME x 1.5
        // before it is removed from ISR.
        scheduler.schedule(
                "isr-expiration",
                this::maybeShrinkIsr,
                0L,
                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis() / 2);

        // Start periodic disk usage monitoring (initial + periodic sampling)
        localDiskManager.startDiskUsageMonitor(scheduler);
    }

    /** Returns the shared Arrow allocator; callers must not close it. */
    public BufferAllocator getArrowBufferAllocator() {
        return kvManager.getArrowBufferAllocator();
    }

    /** Returns the shared memory segment pool; callers must not close it. */
    public LazyMemorySegmentPool getMemorySegmentPool() {
        return kvManager.getMemorySegmentPool();
    }

    public RemoteLogManager getRemoteLogManager() {
        return remoteLogManager;
    }

    public DefaultSnapshotContext getKvSnapshotContext() {
        return kvSnapshotContext;
    }

    public int getMinInSyncReplicas() {
        return minInSyncReplicas;
    }

    @VisibleForTesting
    public int getCoordinatorEpoch() {
        return coordinatorEpoch;
    }

    // ============ ServerReconfigurable Implementation ============

    @Override
    public void validate(Configuration newConfig) throws ConfigException {
        // Type validation is already handled by DynamicServerConfig.
        // Here we only do basic sanity checks.
        int newMinInSyncReplicas =
                newConfig.get(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER);
        if (newMinInSyncReplicas <= 0) {
            throw new ConfigException(
                    String.format(
                            "Invalid log.replica.min-in-sync-replicas-number can not be "
                                    + "negative or zero: %d",
                            newMinInSyncReplicas));
        }

        int newHistoricalPartitionThreadPoolMaxSize =
                newConfig.get(ConfigOptions.SERVER_HISTORICAL_PARTITION_THREAD_POOL_MAX_SIZE);
        if (newHistoricalPartitionThreadPoolMaxSize <= 0) {
            throw new ConfigException(
                    String.format(
                            "Invalid configuration for %s, it must be greater than 0.",
                            ConfigOptions.SERVER_HISTORICAL_PARTITION_THREAD_POOL_MAX_SIZE.key()));
        }

        int newMaxQueuedHistoricalRequests =
                newConfig.get(ConfigOptions.NETTY_SERVER_MAX_QUEUED_HISTORICAL_REQUESTS);
        if (newMaxQueuedHistoricalRequests <= 0) {
            throw new ConfigException(
                    String.format(
                            "Invalid configuration for %s, it must be greater than 0.",
                            ConfigOptions.NETTY_SERVER_MAX_QUEUED_HISTORICAL_REQUESTS.key()));
        }
    }

    @Override
    public void reconfigure(Configuration newConfig) {
        historicalPartitionManager.reconfigure(newConfig);
        int newMinInSyncReplicas =
                newConfig.get(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER);
        if (newMinInSyncReplicas == minInSyncReplicas) {
            LOG.debug(
                    "log.replica.min-in-sync-replicas-number unchanged: {}", newMinInSyncReplicas);
            return;
        }
        int oldMinInSyncReplicas = minInSyncReplicas;
        minInSyncReplicas = newMinInSyncReplicas;
        LOG.info(
                "log.replica.min-in-sync-replicas-number reconfigured: {} -> {}",
                oldMinInSyncReplicas,
                newMinInSyncReplicas);
    }

    private void registerMetrics() {
        // for historical lookup metrics
        MetricGroup historicalMetrics = serverMetricGroup.addGroup("historical");
        historicalMetrics.gauge(
                MetricNames.HISTORICAL_INFLIGHT_REQUESTS,
                historicalPartitionManager::numInflightRequests);
        historicalMetrics.gauge(
                MetricNames.HISTORICAL_LOOKUP_CACHE_DISK_SIZE,
                historicalPartitionManager::lookupCacheDiskSize);
        historicalMetrics.gauge(
                MetricNames.HISTORICAL_LOOKUP_CACHE_TABLE_COUNT,
                historicalPartitionManager::cachedTableCount);
        historicalMetrics.gauge(
                MetricNames.HISTORICAL_LOOKUP_CACHE_FILE_CAPACITY_EVICTIONS,
                historicalPartitionManager::fileCacheCapacityEvictions);

        serverMetricGroup.gauge(
                MetricNames.REPLICA_LEADER_COUNT,
                () -> onlineReplicas().filter(Replica::isLeader).count());
        serverMetricGroup.gauge(MetricNames.REPLICA_COUNT, allReplicas::size);
        serverMetricGroup.gauge(MetricNames.WRITE_ID_COUNT, this::writerIdCount);
        serverMetricGroup.gauge(MetricNames.DELAYED_WRITE_COUNT, delayedWriteManager::numDelayed);
        serverMetricGroup.gauge(
                MetricNames.DELAYED_FETCH_COUNT, delayedFetchLogManager::numDelayed);

        serverMetricGroup.gauge(MetricNames.UNDER_REPLICATED, this::underReplicatedCount);
        serverMetricGroup.gauge(MetricNames.UNDER_MIN_ISR, this::underMinIsrCount);
        serverMetricGroup.gauge(MetricNames.AT_MIN_ISR, this::atMinIsrCount);

        MetricGroup logicalStorage = serverMetricGroup.addGroup("logicalStorage");
        logicalStorage.gauge(
                MetricNames.SERVER_LOGICAL_STORAGE_LOG_SIZE, this::logicalStorageLogSize);
        logicalStorage.gauge(
                MetricNames.SERVER_LOGICAL_STORAGE_KV_SIZE, this::logicalStorageKvSize);

        MetricGroup physicalStorage = serverMetricGroup.addGroup("physicalStorage");
        physicalStorage.gauge(
                MetricNames.SERVER_PHYSICAL_STORAGE_LOCAL_SIZE, this::physicalStorageLocalSize);
        physicalStorage.gauge(
                MetricNames.SERVER_PHYSICAL_STORAGE_REMOTE_LOG_SIZE,
                this::physicalStorageRemoteLogSize);

        serverMetricGroup.gauge(
                MetricNames.DISK_USAGE_RATIO, localDiskManager::getLastDiskUsageRatio);
        serverMetricGroup.gauge(
                MetricNames.DISK_WRITE_LOCKED, () -> localDiskManager.isDiskWriteLocked() ? 1 : 0);
    }

    @VisibleForTesting
    public Stream<Replica> onlineReplicas() {
        return allReplicas.values().stream()
                .map(
                        t -> {
                            if (t instanceof OnlineReplica) {
                                return Optional.of(((OnlineReplica) t).getReplica());
                            } else {
                                return Optional.empty();
                            }
                        })
                .filter(Optional::isPresent)
                .map(t -> (Replica) t.get());
    }

    private long underReplicatedCount() {
        return onlineReplicas().filter(Replica::isUnderReplicated).count();
    }

    private long underMinIsrCount() {
        return onlineReplicas().filter(Replica::isUnderMinIsr).count();
    }

    private long atMinIsrCount() {
        return onlineReplicas().filter(Replica::isAtMinIsr).count();
    }

    @VisibleForTesting
    public long leaderCount() {
        return onlineReplicas().filter(Replica::isLeader).count();
    }

    private int writerIdCount() {
        return onlineReplicas().map(Replica::writerIdCount).reduce(0, Integer::sum);
    }

    private long logicalStorageLogSize() {
        return onlineReplicas().map(Replica::logicalStorageLogSize).reduce(0L, Long::sum);
    }

    private long logicalStorageKvSize() {
        return onlineReplicas().map(Replica::logicalStorageKvSize).reduce(0L, Long::sum);
    }

    private long physicalStorageLocalSize() {
        return onlineReplicas()
                .mapToLong(
                        replica -> {
                            long size = replica.getLogTablet().logSize();
                            if (replica.isKvTable()) {
                                size += replica.getLatestKvSnapshotSize();
                            }
                            return size;
                        })
                .reduce(0L, Long::sum);
    }

    private long physicalStorageRemoteLogSize() {
        return remoteLogManager.getRemoteLogSize();
    }

    /**
     * Receive a request to make these replicas to become leader or follower, if the replica doesn't
     * exist, we will create it.
     */
    public void becomeLeaderOrFollower(
            int requestCoordinatorEpoch,
            List<NotifyLeaderAndIsrData> notifyLeaderAndIsrDataList,
            Consumer<List<NotifyLeaderAndIsrResultForBucket>> responseCallback) {
        Map<TableBucket, NotifyLeaderAndIsrResultForBucket> result = new HashMap<>();
        inLock(
                replicaStateChangeLock,
                () -> {
                    // check or apply coordinator epoch.
                    validateAndApplyCoordinatorEpoch(requestCoordinatorEpoch, "notifyLeaderAndIsr");

                    List<NotifyLeaderAndIsrData> replicasToBeLeader = new ArrayList<>();
                    List<NotifyLeaderAndIsrData> replicasToBeFollower = new ArrayList<>();
                    for (NotifyLeaderAndIsrData data : notifyLeaderAndIsrDataList) {
                        LOG.info(
                                "Try to become leaderAndFollower for {} with isr {}, replicas: {}",
                                data.getTableBucket(),
                                data.getLeaderAndIsr(),
                                data.getReplicas());
                        TableBucket tb = data.getTableBucket();
                        try {
                            boolean becomeLeader = validateAndGetIsBecomeLeader(data);
                            if (becomeLeader) {
                                replicasToBeLeader.add(data);
                            } else {
                                replicasToBeFollower.add(data);
                            }
                        } catch (Exception e) {
                            result.put(
                                    tb,
                                    new NotifyLeaderAndIsrResultForBucket(
                                            tb, ApiError.fromThrowable(e)));
                        }
                    }

                    makeLeaders(replicasToBeLeader, result);
                    makeFollowers(replicasToBeFollower, result);

                    // We initialize highWatermark thread after the first LeaderAndIsr request. This
                    // ensures that all the replicas have been completely populated before starting
                    // the checkpointing there by avoiding weird race conditions
                    startHighWatermarkCheckPointThread();
                    replicaFetcherManager.shutdownIdleFetcherThreads();
                });

        responseCallback.accept(new ArrayList<>(result.values()));
    }

    public void maybeUpdateMetadataCache(int coordinatorEpoch, ClusterMetadata clusterMetadata) {
        inLock(
                replicaStateChangeLock,
                () -> {
                    // check or apply coordinator epoch.
                    validateAndApplyCoordinatorEpoch(coordinatorEpoch, "updateMetadataCache");
                    Set<Long> deletedTableIds =
                            metadataCache.updateClusterMetadata(clusterMetadata);
                    updateReplicaTableInfo(clusterMetadata);
                    if (!deletedTableIds.isEmpty()) {
                        ioExecutor.execute(
                                () ->
                                        deletedTableIds.forEach(
                                                historicalPartitionManager
                                                        ::invalidateTableLookuper));
                    }
                });
    }

    private void updateReplicaTableInfo(ClusterMetadata clusterMetadata) {
        Map<Long, TableInfo> tableInfosById = new HashMap<>();
        for (TableMetadata tableMetadata : clusterMetadata.getTableMetadataList()) {
            if (tableMetadata.isDeleted()) {
                continue;
            }
            TableInfo tableInfo = tableMetadata.getTableInfo();
            tableInfosById.put(tableInfo.getTableId(), tableInfo);
        }
        if (tableInfosById.isEmpty()) {
            return;
        }

        for (Map.Entry<TableBucket, HostedReplica> entry : allReplicas.entrySet()) {
            HostedReplica hostedReplica = entry.getValue();
            if (hostedReplica instanceof OnlineReplica) {
                Replica replica = ((OnlineReplica) hostedReplica).getReplica();
                long tableId = replica.getTableBucket().getTableId();
                TableInfo tableInfo = tableInfosById.get(tableId);
                if (tableInfo != null) {
                    replica.updateTableInfo(tableInfo);
                }
            }
        }
    }

    @VisibleForTesting
    public boolean isDiskWriteLocked() {
        return localDiskManager.isDiskWriteLocked();
    }

    @VisibleForTesting
    public DiskUsageMonitor getDiskUsageMonitor() {
        return localDiskManager.getDiskUsageMonitor();
    }

    /**
     * Append log records to leader replicas of the buckets, and wait for them to be replicated to
     * other replicas.
     *
     * <p>The callback function will be triggered when the required acks are satisfied; if the
     * callback function itself is already synchronized on some object then pass this object to
     * avoid deadlock.
     */
    public void appendRecordsToLog(
            int timeoutMs,
            int requiredAcks,
            Map<TableBucket, MemoryLogRecords> entriesPerBucket,
            @Nullable UserContext userContext,
            Consumer<List<ProduceLogResultForBucket>> responseCallback) {
        if (isRequiredAcksInvalid(requiredAcks)) {
            throw new InvalidRequiredAcksException("Invalid required acks: " + requiredAcks);
        }
        localDiskManager.ensureWritable();

        long startTime = System.currentTimeMillis();
        Map<TableBucket, ProduceLogResultForBucket> appendResult =
                appendToLocalLog(entriesPerBucket, requiredAcks, userContext);
        LOG.debug("Append records to local log in {} ms", System.currentTimeMillis() - startTime);

        // Register any delayed write before waking followers. The append has already released
        // the replica locks, so completion checks can run directly here.
        maybeAddDelayedWrite(
                timeoutMs, requiredAcks, entriesPerBucket.size(), appendResult, responseCallback);
        completeDelayedFetches(appendResult);
    }

    /** Appends historical log batches while preserving each original partition in the response. */
    public void appendHistoricalRecordsToLog(
            int timeoutMs,
            int requiredAcks,
            Collection<ProduceLogDataForBucket> entriesPerBucket,
            @Nullable UserContext userContext,
            Consumer<List<ProduceLogResultForBucket>> responseCallback) {
        List<CompletableFuture<ProduceLogResultForBucket>> resultFutures =
                new ArrayList<>(entriesPerBucket.size());
        for (ProduceLogDataForBucket bucketData : entriesPerBucket) {
            CompletableFuture<ProduceLogResultForBucket> resultFuture = new CompletableFuture<>();
            resultFutures.add(resultFuture);
            String originalPartitionName =
                    checkNotNull(
                            bucketData.originalPartitionName(),
                            "originalPartitionName must not be null");
            appendRecordsToLog(
                    timeoutMs,
                    requiredAcks,
                    Collections.singletonMap(bucketData.tableBucket(), bucketData.records()),
                    userContext,
                    bucketResults -> {
                        ProduceLogResultForBucket result = bucketResults.get(0);
                        ProduceLogResultForBucket historicalResult =
                                result.failed()
                                        ? ProduceLogResultForBucket.historicalFailure(
                                                result.getTableBucket(),
                                                result.getError(),
                                                originalPartitionName)
                                        : ProduceLogResultForBucket.historicalSuccess(
                                                result.getTableBucket(),
                                                result.getBaseOffset(),
                                                result.getWriteLogEndOffset(),
                                                originalPartitionName);
                        resultFuture.complete(historicalResult);
                    });
        }
        FutureUtils.combineAll(resultFutures)
                .thenAccept(results -> responseCallback.accept(new ArrayList<>(results)));
    }

    /**
     * Fetch records from a replica. Currently, we will return the fetched records immediately.
     *
     * <p>The callback function will be triggered when required fetch info is satisfied. Both client
     * scanner and followers can only fetch from leader replica.
     */
    public void fetchLogRecords(
            FetchParams params,
            Map<TableBucket, FetchReqInfo> bucketFetchInfo,
            @Nullable UserContext userContext,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        long startTime = System.currentTimeMillis();
        Map<TableBucket, LogReadResult> logReadResults =
                readFromLog(params, bucketFetchInfo, userContext);
        if (LOG.isTraceEnabled()) {
            LOG.trace(
                    "Fetch log records from local log in {} ms",
                    System.currentTimeMillis() - startTime);
        }

        // maybe do delay fetch log operation.
        maybeAddDelayedFetchLog(
                params, bucketFetchInfo, logReadResults, userContext, responseCallback);
    }

    /**
     * Put kv records to leader replicas of the buckets, the kv data will write to kv tablet and the
     * response callback need to wait for the cdc log to be replicated to other replicas if needed.
     *
     * @param apiVersion the client API version for backward compatibility validation
     */
    public void putRecordsToKv(
            int timeoutMs,
            int requiredAcks,
            Map<TableBucket, KvRecordBatch> entriesPerBucket,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            short apiVersion,
            Consumer<List<PutKvResultForBucket>> responseCallback) {
        if (isRequiredAcksInvalid(requiredAcks)) {
            throw new InvalidRequiredAcksException("Invalid required acks: " + requiredAcks);
        }
        localDiskManager.ensureWritable();

        long startTime = System.currentTimeMillis();
        Map<TableBucket, PutKvResultForBucket> kvPutResult =
                putToLocalKv(entriesPerBucket, targetColumns, mergeMode, requiredAcks, apiVersion);
        LOG.debug(
                "Put records to local kv storage and wait generate cdc log in {} ms",
                System.currentTimeMillis() - startTime);

        // maybe do delay write operation to write cdc log to be replicated to other follower
        // replicas.
        maybeAddDelayedWrite(
                timeoutMs, requiredAcks, entriesPerBucket.size(), kvPutResult, responseCallback);
    }

    /** Puts records to historical partition leaders. */
    public void putHistoricalRecordsToKv(
            int timeoutMs,
            int requiredAcks,
            Collection<PutKvDataForBucket> entriesPerBucket,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            short apiVersion,
            Consumer<List<PutKvResultForBucket>> responseCallback) {
        if (isRequiredAcksInvalid(requiredAcks)) {
            throw new InvalidRequiredAcksException("Invalid required acks: " + requiredAcks);
        }
        localDiskManager.ensureWritable();

        if (entriesPerBucket.isEmpty()) {
            responseCallback.accept(Collections.emptyList());
            return;
        }

        List<PutKvResultForBucket> results = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger remaining = new AtomicInteger(entriesPerBucket.size());
        entriesPerBucket.forEach(
                putData ->
                        historicalPutKv(putData, targetColumns, mergeMode, requiredAcks, apiVersion)
                                .whenComplete(
                                        (result, error) -> {
                                            PutKvResultForBucket completedResult =
                                                    error == null
                                                            ? result
                                                            : PutKvResultForBucket
                                                                    .historicalFailure(
                                                                            putData.tableBucket(),
                                                                            ApiError.fromThrowable(
                                                                                    error),
                                                                            putData
                                                                                    .originalPartitionName());
                                            maybeAddDelayedWrite(
                                                    timeoutMs,
                                                    requiredAcks,
                                                    1,
                                                    Collections.singletonMap(
                                                            putData.tableBucket(), completedResult),
                                                    delayedResult -> {
                                                        results.add(delayedResult.get(0));
                                                        if (remaining.decrementAndGet() == 0) {
                                                            responseCallback.accept(
                                                                    new ArrayList<>(results));
                                                        }
                                                    });
                                        }));
    }

    private CompletableFuture<PutKvResultForBucket> historicalPutKv(
            PutKvDataForBucket putData,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            int requiredAcks,
            short apiVersion) {
        TableMetricGroup tableMetrics = null;
        try {
            Replica replica = getReplicaOrException(putData.tableBucket());
            tableMetrics = replica.tableMetrics();
            tableMetrics.totalHistoricalPutKvRequests().inc();
            if (!replica.isKvTable()) {
                throw new NonPrimaryKeyTableException(
                        "Historical writes are only supported for primary key tables.");
            }
            if (!replica.isHistoricalPartition()) {
                throw new InvalidPartitionException(
                        "Historical write request must target a historical partition.");
            }
            validateClientVersionForPkTable(apiVersion, replica.getTableInfo());

            KvRecordBatch records = putData.records();
            checkArgument(
                    records instanceof DefaultKvRecordBatch,
                    "Historical RPC write requires DefaultKvRecordBatch, but found %s.",
                    records.getClass().getName());
            PutKvDataForBucket copiedData =
                    new PutKvDataForBucket(
                            putData.tableBucket(),
                            copyToHeap((DefaultKvRecordBatch) records),
                            putData.originalPartitionName());
            TableMetricGroup historicalPutMetrics = tableMetrics;
            return historicalPartitionManager
                    .putKv(replica, copiedData, targetColumns, mergeMode, requiredAcks)
                    .thenApply(
                            result -> {
                                if (result.failed()
                                        && isUnexpectedHistoricalException(
                                                result.getError().exception())) {
                                    historicalPutMetrics.failedHistoricalPutKvRequests().inc();
                                }
                                return result;
                            });
        } catch (Throwable t) {
            ApiError error = ApiError.fromThrowable(t);
            if (tableMetrics != null && isUnexpectedHistoricalException(error.exception())) {
                tableMetrics.failedHistoricalPutKvRequests().inc();
            }
            return CompletableFuture.completedFuture(
                    PutKvResultForBucket.historicalFailure(
                            putData.tableBucket(), error, putData.originalPartitionName()));
        }
    }

    private static DefaultKvRecordBatch copyToHeap(DefaultKvRecordBatch records) {
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes);
        return DefaultKvRecordBatch.pointToBytes(bytes);
    }

    /** Context for tracking missing keys that need to be inserted. */
    public static class MissingKeysContext {
        final List<Integer> missingIndexes;
        final List<byte[]> missingKeys;

        MissingKeysContext(List<Integer> missingIndexes, List<byte[]> missingKeys) {
            this.missingIndexes = missingIndexes;
            this.missingKeys = missingKeys;
        }
    }

    /**
     * Collect missing keys from lookup results for insertion, populating both context and batch
     * maps. And returns the schema of the table, may return null if there is no missing keys.
     */
    private Schema collectMissingKeysForInsert(
            Map<TableBucket, List<byte[]>> entriesPerBucket,
            Map<TableBucket, LookupResultForBucket> lookupResults,
            Map<TableBucket, MissingKeysContext> missingKeysContextMap,
            Map<TableBucket, KvRecordBatch> kvRecordBatchMap) {
        Schema schema = null;
        for (Map.Entry<TableBucket, List<byte[]>> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            LookupResultForBucket lookupResult = lookupResults.get(tb);
            if (lookupResult.failed()) {
                continue;
            }
            List<Integer> missingIndexes = new ArrayList<>();
            List<byte[]> missingKeys = new ArrayList<>();
            List<byte[]> requestedKeys = entry.getValue();
            List<ByteArraySlice> lookupValues = lookupResult.lookupValues();

            for (int i = 0; i < requestedKeys.size(); i++) {
                if (lookupValues.get(i) == null) {
                    missingKeys.add(requestedKeys.get(i));
                    missingIndexes.add(i);
                }
            }
            if (!missingKeys.isEmpty()) {
                TableInfo tableInfo = getReplicaOrException(tb).getTableInfo();
                missingKeysContextMap.put(tb, new MissingKeysContext(missingIndexes, missingKeys));
                List<byte[]> logicalKeys = missingKeys;
                KvKeyLayout layout = tableInfo.getTableConfig().getKvKeyLayout();
                if (layout == KvKeyLayout.NAMESPACED) {
                    logicalKeys = new ArrayList<>(missingKeys.size());
                    for (byte[] key : missingKeys) {
                        logicalKeys.add(layout.decodeDataKey(key));
                    }
                }
                kvRecordBatchMap.put(tb, KeyRecordBatch.create(logicalKeys, tableInfo));
                schema = tableInfo.getSchema();
            }
        }
        // this assumes all table buckets belong to the same table
        return schema;
    }

    /** Lookup a single key value. */
    @VisibleForTesting
    protected void lookup(TableBucket tableBucket, byte[] key, Consumer<byte[]> responseCallback) {
        lookups(
                Collections.singletonMap(tableBucket, Collections.singletonList(key)),
                ApiKeys.LOOKUP.highestSupportedVersion,
                multiLookupResponseCallBack -> {
                    LookupResultForBucket result = multiLookupResponseCallBack.get(tableBucket);
                    List<ByteArraySlice> values = result.lookupValues();
                    checkState(
                            values.size() == 1,
                            "The result value for single lookup should be with size 1, "
                                    + "but the result size is {}",
                            values.size());
                    ByteArraySlice value = values.get(0);
                    responseCallback.accept(value == null ? null : value.toByteArray());
                });
    }

    public void lookups(
            Map<TableBucket, List<byte[]>> entriesPerBucket,
            short apiVersion,
            Consumer<Map<TableBucket, LookupResultForBucket>> responseCallback) {
        lookups(false, null, null, entriesPerBucket, apiVersion, responseCallback);
    }

    /** Lookup historical lake data for requests that carry original partition names. */
    public void historicalLookups(
            List<LookupDataForBucket> lookupData,
            Consumer<List<LookupResultForBucket>> responseCallback) {
        if (lookupData.isEmpty()) {
            responseCallback.accept(Collections.emptyList());
            return;
        }

        List<LookupResultForBucket> result =
                Collections.synchronizedList(new ArrayList<>(lookupData.size()));
        AtomicInteger remainingLookups = new AtomicInteger(lookupData.size());
        for (LookupDataForBucket data : lookupData) {
            Replica replica;
            CompletableFuture<LookupResultForBucket> lookupFuture;
            try {
                replica = getReplicaOrException(data.tableBucket());
                replica.tableMetrics().totalHistoricalLookupRequests().inc();
                if (!replica.isKvTable()) {
                    throw new NonPrimaryKeyTableException(
                            "Historical lookup is only supported for primary key tables, but "
                                    + replica.getTablePath()
                                    + " is not a primary key table.");
                }
                if (!replica.isHistoricalPartition()) {
                    throw new InvalidPartitionException(
                            "Historical lookup request must target a historical partition.");
                }
                lookupFuture =
                        historicalPartitionManager.lookup(
                                replica, data, replica.tableMetrics()::recordHistoricalLakeLookup);
            } catch (Exception e) {
                result.add(
                        new LookupResultForBucket(
                                data.tableBucket(),
                                data.originalPartitionName(),
                                ApiError.fromThrowable(e)));
                if (remainingLookups.decrementAndGet() == 0) {
                    responseCallback.accept(result);
                }
                continue;
            }
            lookupFuture.whenComplete(
                    (bucketResult, error) -> {
                        LookupResultForBucket completedResult =
                                error == null
                                        ? bucketResult
                                        : new LookupResultForBucket(
                                                data.tableBucket(),
                                                data.originalPartitionName(),
                                                ApiError.fromThrowable(error));
                        if (completedResult.failed()
                                && isUnexpectedHistoricalException(
                                        completedResult.getError().exception())) {
                            replica.tableMetrics().failedHistoricalLookupRequests().inc();
                        }
                        result.add(completedResult);
                        if (remainingLookups.decrementAndGet() == 0) {
                            responseCallback.accept(result);
                        }
                    });
        }
    }

    /**
     * Lookup with multi key from leader replica of the buckets.
     *
     * @param apiVersion the client API version for backward compatibility validation
     */
    public void lookups(
            boolean insertIfNotExists,
            @Nullable Integer timeoutMs,
            @Nullable Integer requiredAcks,
            Map<TableBucket, List<byte[]>> entriesPerBucket,
            short apiVersion,
            Consumer<Map<TableBucket, LookupResultForBucket>> responseCallback) {
        Map<TableBucket, LookupResultForBucket> lookupResultForBucketMap = new HashMap<>();
        long startTime = System.currentTimeMillis();
        TableMetricGroup tableMetrics = null;
        for (Map.Entry<TableBucket, List<byte[]>> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            try {
                Replica replica = getReplicaOrException(tb);
                validateClientVersionForPkTable(apiVersion, replica.getTableInfo());
                tableMetrics = replica.tableMetrics();
                tableMetrics.totalLookupRequests().inc();
                lookupResultForBucketMap.put(
                        tb, new LookupResultForBucket(tb, replica.lookups(entry.getValue())));
            } catch (Exception e) {
                if (isUnexpectedException(e)) {
                    LOG.error("Error lookup from local kv on replica {}", tb, e);
                    // NOTE: Failed lookup requests metric is not incremented for known exceptions
                    // since it is supposed to indicate un-expected failure of a server in handling
                    // a lookup request.
                    if (tableMetrics != null) {
                        tableMetrics.failedLookupRequests().inc();
                    }
                }
                lookupResultForBucketMap.put(
                        tb, new LookupResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }

        if (insertIfNotExists) {
            // Lookup-with-insert-if-not-exists flow:
            // 1. Initial lookup may find some keys missing
            // 2. For missing keys, we call putKv to insert them
            // 3. Concurrent lookups on the same keys may all see them as missing, leading to
            //    multiple putKv calls for the same keys (becomes UPDATE operations in
            // processUpsert)
            // 4. Auto-increment columns are excluded from targetColumns to prevent overwriting
            checkArgument(
                    timeoutMs != null && requiredAcks != null,
                    "timeoutMs and requiredAcks must be set");

            Map<TableBucket, MissingKeysContext> entriesPerBucketToInsert = new HashMap<>();
            Map<TableBucket, KvRecordBatch> produceEntryData = new HashMap<>();
            Schema schema =
                    collectMissingKeysForInsert(
                            entriesPerBucket,
                            lookupResultForBucketMap,
                            entriesPerBucketToInsert,
                            produceEntryData);

            if (!produceEntryData.isEmpty()) {
                checkNotNull(schema, "Schema must be available for insert-if-not-exists");
                // TODO: Performance optimization: during lookup-with-insert-if-not-exists flow,
                // the original key bytes are wrapped in KeyRecordBatch, then during putRecordsToKv
                // they are decoded to rows and immediately re-encoded back to key bytes, causing
                // redundant encode/decode overhead.
                putRecordsToKv(
                        timeoutMs,
                        requiredAcks,
                        produceEntryData,
                        schema.getPrimaryKeyIndexes(),
                        MergeMode.DEFAULT,
                        apiVersion,
                        (result) ->
                                responseCallback.accept(
                                        reLookupAndMerge(
                                                result,
                                                entriesPerBucketToInsert,
                                                lookupResultForBucketMap)));
            } else {
                // All keys exist, directly return lookup results
                responseCallback.accept(lookupResultForBucketMap);
            }
        } else {
            responseCallback.accept(lookupResultForBucketMap);
        }
        LOG.debug("Lookup from local kv in {}ms", System.currentTimeMillis() - startTime);
    }

    /**
     * Re-lookup missing keys after insert and merge results back into the original lookup result
     * map.
     */
    private Map<TableBucket, LookupResultForBucket> reLookupAndMerge(
            List<PutKvResultForBucket> putKvResultForBucketList,
            Map<TableBucket, MissingKeysContext> entriesPerBucketToInsert,
            Map<TableBucket, LookupResultForBucket> lookupResultForBucketMap) {
        // Collect failed buckets first to avoid unnecessary re-lookup
        Set<TableBucket> failedBuckets = new HashSet<>();
        for (PutKvResultForBucket putKvResultForBucket : putKvResultForBucketList) {
            if (putKvResultForBucket.failed()) {
                TableBucket tb = putKvResultForBucket.getTableBucket();
                failedBuckets.add(tb);
                lookupResultForBucketMap.put(
                        tb, new LookupResultForBucket(tb, putKvResultForBucket.getError()));
            }
        }

        // Re-lookup only for successful inserts
        for (Map.Entry<TableBucket, MissingKeysContext> entry :
                entriesPerBucketToInsert.entrySet()) {
            TableBucket tb = entry.getKey();
            if (failedBuckets.contains(tb)) {
                continue; // Skip buckets that failed during insert
            }
            MissingKeysContext missingKeysContext = entry.getValue();
            // Read through the pre-write buffer: with acks != -1 the response (and thus this
            // re-lookup) can run before the asynchronous flush has materialized the insert into
            // RocksDB, but the inserted entries are already visible in the pre-write buffer.
            Replica replica = getReplicaOrException(tb);
            List<ByteArraySlice> results =
                    replica.lookupsFromBufferOrKv(missingKeysContext.missingKeys);
            LookupResultForBucket lookupResult = lookupResultForBucketMap.get(tb);
            for (int i = 0; i < missingKeysContext.missingIndexes.size(); i++) {
                lookupResult
                        .lookupValues()
                        .set(missingKeysContext.missingIndexes.get(i), results.get(i));
            }
        }

        return lookupResultForBucketMap;
    }

    /**
     * Lookup multi prefixKeys by prefix scan on kv store.
     *
     * @param apiVersion the client API version for backward compatibility validation
     */
    @VisibleForTesting
    public void prefixLookups(
            Map<TableBucket, List<byte[]>> entriesPerBucket,
            short apiVersion,
            Consumer<Map<TableBucket, PrefixLookupResultForBucket>> responseCallback) {
        prefixLookups(entriesPerBucket, 0, apiVersion, responseCallback);
    }

    /** Looks up prefixes with a per-prefix candidate limit and bucket-scoped errors. */
    public void prefixLookups(
            Map<TableBucket, List<byte[]>> entriesPerBucket,
            int maxCandidates,
            short apiVersion,
            Consumer<Map<TableBucket, PrefixLookupResultForBucket>> responseCallback) {
        TableMetricGroup tableMetrics = null;
        Map<TableBucket, PrefixLookupResultForBucket> result = new HashMap<>();
        for (Map.Entry<TableBucket, List<byte[]>> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            List<List<ByteArraySlice>> resultForBucket = new ArrayList<>();
            try {
                Replica replica = getReplicaOrException(tb);
                validateClientVersionForPkTable(apiVersion, replica.getTableInfo());
                tableMetrics = replica.tableMetrics();
                tableMetrics.totalPrefixLookupRequests().inc();
                for (byte[] prefixKey : entry.getValue()) {
                    List<ByteArraySlice> resultForPerKey =
                            replica.prefixLookup(prefixKey, maxCandidates);
                    resultForBucket.add(resultForPerKey);
                }
                result.put(tb, new PrefixLookupResultForBucket(tb, resultForBucket));
            } catch (Exception e) {
                if (isUnexpectedException(e)) {
                    LOG.error("Error processing prefix lookup operation on replica {}", tb, e);
                    if (tableMetrics != null) {
                        tableMetrics.failedPrefixLookupRequests().inc();
                    }
                }
                result.put(tb, new PrefixLookupResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }
        responseCallback.accept(result);
    }

    public void listOffsets(
            ListOffsetsParam listOffsetsParam,
            Set<TableBucket> tableBuckets,
            Consumer<List<ListOffsetsResultForBucket>> responseCallBack) {
        List<ListOffsetsResultForBucket> result = new ArrayList<>();
        for (TableBucket tb : tableBuckets) {
            try {
                Replica replica = getReplicaOrException(tb);
                result.add(
                        new ListOffsetsResultForBucket(
                                tb, replica.getOffset(remoteLogManager, listOffsetsParam)));
            } catch (Exception e) {
                LOG.error("Error processing list offsets operation on replica {}", tb, e);
                result.add(new ListOffsetsResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }
        responseCallBack.accept(result);
    }

    public void stopReplicas(
            int requestCoordinatorEpoch,
            List<StopReplicaData> stopReplicaDataList,
            Consumer<List<StopReplicaResultForBucket>> responseCallback) {
        List<StopReplicaResultForBucket> result = new ArrayList<>();
        Set<Long> deletedHistoricalPartitionTableIds = new HashSet<>();
        inLock(
                replicaStateChangeLock,
                () -> {
                    // check or apply coordinator epoch.
                    validateAndApplyCoordinatorEpoch(requestCoordinatorEpoch, "stopReplicas");

                    // store the deleted table id and the table dir path to delete the table dir
                    // after delete all the buckets of this table.
                    Map<Long, Path> deletedTableIds = new HashMap<>();
                    // the same to partition id and partition dir path
                    Map<Long, Path> deletedPartitionIds = new HashMap<>();

                    for (StopReplicaData data : stopReplicaDataList) {
                        TableBucket tb = data.getTableBucket();
                        HostedReplica hostedReplica = getReplica(tb);
                        if (hostedReplica instanceof NoneReplica) {
                            if (data.isDeleteLocal()) {
                                try {
                                    sweepOrphanTabletDirs(tb, deletedTableIds, deletedPartitionIds);
                                } catch (Exception e) {
                                    LOG.error(
                                            "Failed to sweep orphan tablet directories for {}",
                                            tb,
                                            e);
                                    result.add(
                                            new StopReplicaResultForBucket(
                                                    tb, ApiError.fromThrowable(e)));
                                    continue;
                                }
                            }
                            result.add(new StopReplicaResultForBucket(tb));
                        } else if (hostedReplica instanceof OfflineReplica) {
                            LOG.warn(
                                    "Ignoring stopReplica request for table bucket {} as the local replica is offline",
                                    tb);
                            result.add(
                                    new StopReplicaResultForBucket(
                                            tb,
                                            Errors.LOG_STORAGE_EXCEPTION,
                                            "local replica is offline"));
                        } else if (hostedReplica instanceof OnlineReplica) {
                            Replica replica = ((OnlineReplica) hostedReplica).getReplica();
                            int requestLeaderEpoch = data.getLeaderEpoch();
                            int currentLeaderEpoch = replica.getLeaderEpoch();
                            if (requestLeaderEpoch < currentLeaderEpoch) {
                                String errorMessage =
                                        String.format(
                                                "invalid leader epoch %s in stop replica request, "
                                                        + "The latest known leader epoch is %s for table bucket %s.",
                                                requestLeaderEpoch, currentLeaderEpoch, tb);
                                LOG.warn(
                                        "Ignore the stop replica request for bucket {} because {}",
                                        tb,
                                        errorMessage);
                                result.add(
                                        new StopReplicaResultForBucket(
                                                tb,
                                                Errors.FENCED_LEADER_EPOCH_EXCEPTION,
                                                errorMessage));
                            } else {
                                try {
                                    boolean deletingHistoricalPartition =
                                            data.isDeleteRemote()
                                                    && replica.isHistoricalPartition();
                                    result.add(
                                            stopReplica(
                                                    tb,
                                                    data.isDeleteLocal(),
                                                    data.isDeleteRemote(),
                                                    deletedTableIds,
                                                    deletedPartitionIds));
                                    if (deletingHistoricalPartition) {
                                        deletedHistoricalPartitionTableIds.add(tb.getTableId());
                                    }
                                } catch (Exception e) {
                                    LOG.error(
                                            "Error processing stopReplica operation on hostedReplica {}",
                                            tb,
                                            e);
                                    result.add(
                                            new StopReplicaResultForBucket(
                                                    tb, ApiError.fromThrowable(e)));
                                }
                            }
                        }
                    }

                    // must delete partition dir first, then table dir
                    deletedPartitionIds.forEach(
                            (id, dir) -> dropEmptyTableOrPartitionDir(dir, id, "partition"));
                    deletedTableIds.forEach(
                            (id, dir) -> dropEmptyTableOrPartitionDir(dir, id, "table"));
                });

        deletedHistoricalPartitionTableIds.forEach(
                historicalPartitionManager::invalidateTableLookuper);
        responseCallback.accept(result);
    }

    public void notifyRemoteLogOffsets(
            NotifyRemoteLogOffsetsData notifyRemoteLogOffsetsData,
            Consumer<NotifyRemoteLogOffsetsResponse> responseCallback) {
        inLock(
                replicaStateChangeLock,
                () -> {
                    // check or apply coordinator epoch.
                    validateAndApplyCoordinatorEpoch(
                            notifyRemoteLogOffsetsData.getCoordinatorEpoch(),
                            "notifyRemoteLogOffsets");
                    // update the remote log offsets and delete local segments already copied to
                    // remote.
                    TableBucket tb = notifyRemoteLogOffsetsData.getTableBucket();
                    LogTablet logTablet = getReplicaOrException(tb).getLogTablet();
                    logTablet.updateRemoteLogOffsets(
                            notifyRemoteLogOffsetsData.getRemoteLogStartOffset(),
                            notifyRemoteLogOffsetsData.getRemoteLogEndOffset(),
                            notifyRemoteLogOffsetsData.getHighestCopiedEndOffset());
                    responseCallback.accept(new NotifyRemoteLogOffsetsResponse());
                });
    }

    public void notifyKvSnapshotOffset(
            NotifyKvSnapshotOffsetData notifyKvSnapshotOffsetData,
            Consumer<NotifyKvSnapshotOffsetResponse> responseCallback) {
        inLock(
                replicaStateChangeLock,
                () -> {
                    // check or apply coordinator epoch.
                    validateAndApplyCoordinatorEpoch(
                            notifyKvSnapshotOffsetData.getCoordinatorEpoch(),
                            "notifyKvSnapshotOffset");
                    // update the snapshot offset.
                    TableBucket tb = notifyKvSnapshotOffsetData.getTableBucket();
                    LogTablet logTablet = getReplicaOrException(tb).getLogTablet();
                    logTablet.updateMinRetainOffset(
                            notifyKvSnapshotOffsetData.getMinRetainOffset());
                    responseCallback.accept(new NotifyKvSnapshotOffsetResponse());
                });
    }

    /**
     * Applies lake offsets for every bucket in the batch. A failing bucket does not skip the
     * remaining buckets, and the response is completed once after the whole batch is processed.
     */
    public void notifyLakeTableOffset(
            NotifyLakeTableOffsetData notifyLakeTableOffsetData,
            Consumer<NotifyLakeTableOffsetResponse> responseCallback) {
        inLock(
                replicaStateChangeLock,
                () -> {
                    // check or apply coordinator epoch.
                    validateAndApplyCoordinatorEpoch(
                            notifyLakeTableOffsetData.getCoordinatorEpoch(),
                            "notifyLakeTableOffset");

                    RuntimeException failure = null;
                    for (Map.Entry<TableBucket, LakeBucketOffset> entry :
                            notifyLakeTableOffsetData.getLakeBucketOffsets().entrySet()) {
                        TableBucket tb = entry.getKey();
                        try {
                            applyLakeTableOffset(tb, entry.getValue());
                        } catch (RuntimeException e) {
                            LOG.warn("Failed to apply lake table offset for {}.", tb, e);
                            failure = firstOrSuppressed(e, failure);
                        }
                    }
                    if (failure != null) {
                        throw failure;
                    }
                    responseCallback.accept(new NotifyLakeTableOffsetResponse());
                });
    }

    private void applyLakeTableOffset(TableBucket tb, LakeBucketOffset lakeBucketOffset) {
        Replica replica = getReplicaOrException(tb);
        if (frozenLakeRefreshes.containsKey(tb.getTableId())
                || frozenLakeProgress.containsKey(tb.getTableId())) {
            lakeNotificationVersions.merge(tb.getTableId(), 1L, Long::sum);
        }
        LogTablet logTablet = replica.getLogTablet();
        logTablet.updateLakeTableSnapshotId(lakeBucketOffset.getSnapshotId());
        lakeBucketOffset.getLogStartOffset().ifPresent(logTablet::updateLakeLogStartOffset);
        lakeBucketOffset
                .getLogEndOffset()
                .ifPresent(
                        lakeLogEndOffset -> {
                            logTablet.updateLakeLogEndOffset(lakeLogEndOffset);
                            if (replica.isHistoricalPartition()) {
                                historicalPartitionManager.onLakeProgress(
                                        replica,
                                        lakeBucketOffset.getSnapshotId(),
                                        lakeLogEndOffset);
                            }
                        });
        lakeBucketOffset.getMaxTimestamp().ifPresent(logTablet::updateLakeMaxTimestamp);
    }

    /**
     * Make the current server to become leader for a given set of replicas by:
     *
     * <pre>
     *     1. Stop fetchers for these replicas
     *     2. Make these replicas to the leader
     * </pre>
     */
    private void makeLeaders(
            List<NotifyLeaderAndIsrData> replicasToBeLeader,
            Map<TableBucket, NotifyLeaderAndIsrResultForBucket> result) {
        if (replicasToBeLeader.isEmpty()) {
            return;
        }
        replicaFetcherManager.removeFetcherForBuckets(
                replicasToBeLeader.stream()
                        .map(NotifyLeaderAndIsrData::getTableBucket)
                        .collect(Collectors.toSet()));

        Map<PhysicalTablePath, Boolean> frozenPartitions = new HashMap<>();
        for (NotifyLeaderAndIsrData data : replicasToBeLeader) {
            TableBucket tb = data.getTableBucket();
            try {
                Replica replica = getReplicaOrException(tb);
                // register replica to remote log manager first.
                remoteLogManager.registerReplica(replica);

                // check the partition frozen status
                PhysicalTablePath tablePath = data.getPhysicalTablePath();
                Boolean isFrozen = frozenPartitions.get(tablePath);
                if (data.isFrozen()) {
                    isFrozen = true;
                }
                if (isFrozen == null) {
                    isFrozen =
                            !replica.isHistoricalPartition()
                                    && tb.getPartitionId() != null
                                    && isPartitionFrozen(tablePath);
                    frozenPartitions.put(tablePath, isFrozen);
                }

                // Frozen leaders must recover lake progress even if no new commits arrive.
                // Historical KV recovery also requires its lake log end offset.
                if (replica.isDataLakeEnabled()
                        && replica.requiresLeaderActivation(data.getLeaderEpoch())) {
                    updateWithLakeTableSnapshot(replica);
                }
                // An import always advances the leader epoch. Observe that publication before
                // reading its recovery snapshot on this ZooKeeper session.
                if (replica.isKvTable()
                        && !replica.isHistoricalPartition()
                        && data.getLeaderEpoch() > LeaderAndIsr.INITIAL_LEADER_EPOCH
                        && replica.requiresLeaderActivation(data.getLeaderEpoch())
                        && !zkClient.getLeaderAndIsr(tb)
                                .filter(role -> role.leaderEpoch() >= data.getLeaderEpoch())
                                .isPresent()) {
                    throw new LeaderNotAvailableException(
                            "Leader epoch "
                                    + data.getLeaderEpoch()
                                    + " is not yet visible for "
                                    + tb);
                }
                replica.makeLeader(data, isFrozen);

                // start the remote log tiering tasks for leaders
                remoteLogManager.startLogTiering(replica);
                boolean safeToDrop = replica.isSafeToDrop();
                result.put(tb, new NotifyLeaderAndIsrResultForBucket(tb, safeToDrop));
                if (isFrozen && !safeToDrop) {
                    refreshFrozenLakeProgress(replica, data.getLeaderEpoch());
                }
            } catch (Exception e) {
                LOG.error("Error make replica {} to leader", tb, e);
                result.put(
                        tb, new NotifyLeaderAndIsrResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }
    }

    private void refreshFrozenLakeProgress(Replica replica, int leaderEpoch) {
        long tableId = replica.getTableBucket().getTableId();
        CompletableFuture<CachedFrozenLakeProgress> refresh = frozenLakeRefreshes.get(tableId);
        if (refresh == null) {
            long notificationVersion = lakeNotificationVersions.getOrDefault(tableId, 0L);
            CachedFrozenLakeProgress previous = frozenLakeProgress.get(tableId);
            refresh = new CompletableFuture<>();
            frozenLakeRefreshes.put(tableId, refresh);
            CompletableFuture<CachedFrozenLakeProgress> captured = refresh;
            CompletableFuture<CachedFrozenLakeProgress> loaded;
            try {
                loaded =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    try {
                                        LakeTable descriptor =
                                                zkClient.getLakeTable(tableId).orElse(null);
                                        if (descriptor == null) {
                                            return null;
                                        }
                                        if (previous != null
                                                && descriptor.equals(previous.descriptor)) {
                                            return previous;
                                        }
                                        LakeTableSnapshot snapshot =
                                                descriptor.getOrReadLatestTableSnapshot();
                                        return snapshot == null
                                                ? null
                                                : new CachedFrozenLakeProgress(
                                                        descriptor, snapshot);
                                    } catch (Exception e) {
                                        throw new CompletionException(e);
                                    }
                                },
                                ioExecutor);
            } catch (RuntimeException e) {
                loaded = FutureUtils.completedExceptionally(e);
            }
            loaded.whenComplete(
                    (progress, failure) ->
                            inLock(
                                    replicaStateChangeLock,
                                    () -> {
                                        frozenLakeRefreshes.remove(tableId, captured);
                                        if (failure != null) {
                                            LOG.warn(
                                                    "Failed to refresh lake progress for frozen table {}; will retry.",
                                                    tableId,
                                                    failure);
                                        } else if (progress != null
                                                && notificationVersion
                                                        == lakeNotificationVersions.getOrDefault(
                                                                tableId, 0L)) {
                                            frozenLakeProgress.put(tableId, progress);
                                        }
                                        captured.complete(
                                                failure == null
                                                                && notificationVersion
                                                                        == lakeNotificationVersions
                                                                                .getOrDefault(
                                                                                        tableId, 0L)
                                                        ? progress
                                                        : null);
                                    }));
        }
        refresh.thenAccept(
                progress ->
                        inLock(
                                replicaStateChangeLock,
                                () -> {
                                    if (progress == null
                                            || progress != frozenLakeProgress.get(tableId)
                                            || getReplica(replica.getTableBucket())
                                                    instanceof NoneReplica) {
                                        return;
                                    }
                                    // Reject callbacks for a stopped/recreated replica even if its
                                    // epoch was reused.
                                    if (!(getReplica(replica.getTableBucket())
                                                    instanceof OnlineReplica)
                                            || getReplicaOrException(replica.getTableBucket())
                                                    != replica
                                            || (progress.applied.get(replica.getTableBucket())
                                                            == replica
                                                    && Integer.valueOf(leaderEpoch)
                                                            .equals(
                                                                    progress.appliedEpochs.get(
                                                                            replica
                                                                                    .getTableBucket())))) {
                                        return;
                                    }
                                    Optional<Long> offset =
                                            progress.snapshot.getLogEndOffset(
                                                    replica.getTableBucket());
                                    if (offset.isPresent()
                                            && replica.applyFrozenLakeProgress(
                                                    leaderEpoch,
                                                    progress.snapshot.getSnapshotId(),
                                                    offset.get())) {
                                        progress.applied.put(replica.getTableBucket(), replica);
                                        progress.appliedEpochs.put(
                                                replica.getTableBucket(), leaderEpoch);
                                    }
                                }));
    }

    private static final class CachedFrozenLakeProgress {
        private final LakeTable descriptor;
        private final LakeTableSnapshot snapshot;
        private final Map<TableBucket, Replica> applied = new HashMap<>();
        private final Map<TableBucket, Integer> appliedEpochs = new HashMap<>();

        private CachedFrozenLakeProgress(LakeTable descriptor, LakeTableSnapshot snapshot) {
            this.descriptor = descriptor;
            this.snapshot = snapshot;
        }
    }

    private boolean isPartitionFrozen(PhysicalTablePath tablePath) throws Exception {
        return zkClient.getPartition(tablePath.getTablePath(), tablePath.getPartitionName())
                .map(PartitionRegistration::isFrozen)
                .orElse(false);
    }

    // Restore the committed progress needed by historical recovery and frozen bucket lake tiering.
    private void updateWithLakeTableSnapshot(Replica replica) throws Exception {
        TableBucket tb = replica.getTableBucket();
        try {
            Optional<LakeTableSnapshot> optLakeTableSnapshot =
                    zkClient.getLakeTableSnapshot(replica.getTableBucket().getTableId(), null);
            if (optLakeTableSnapshot.isPresent()) {
                LakeTableSnapshot lakeTableSnapshot = optLakeTableSnapshot.get();
                long snapshotId = optLakeTableSnapshot.get().getSnapshotId();
                replica.getLogTablet().updateLakeTableSnapshotId(snapshotId);
                lakeTableSnapshot
                        .getLogEndOffset(tb)
                        .ifPresent(replica.getLogTablet()::updateLakeLogEndOffset);
                if (replica.isHistoricalPartition()) {
                    // Local historical KV state will be rebuilt from this snapshot's lake offset.
                    // Refresh a cached lookuper before it becomes the fallback for data omitted
                    // from the rebuilt local state.
                    historicalPartitionManager.requireLakeSnapshot(
                            replica.getTableBucket().getTableId(), snapshotId);
                }
            }
        } catch (Exception e) {
            if (replica.isHistoricalPartition()) {
                // Frozen buckets may never receive another lake update; retry recovery rather
                // than waiting indefinitely. Historical recovery also requires a durable base.
                throw e;
            }
            // Lake commit cleanup can race with this best-effort refresh and remove the
            // referenced offsets file. A failure only leaves the snapshot/offset state stale
            // until the next synchronization, so it must not fail a normal leader transition.
            LOG.warn("Failed to update replica {} with lake table snapshot.", tb, e);
        }
    }

    /**
     * Make the current server to become follower for a given set of replicas by:
     *
     * <pre>
     *      1. Mark the replicas as followers so that no more data can be added from the producer clients.
     *      2. Stop fetchers for these replicas so that no more data can be added by the replica fetcher threads.
     *      3. Truncate the log and checkpoint offsets for these replicas.
     *      4. Clear the delayed produce in the purgatory.
     *      5. If the server is not shutting down,add the fetcher to the new leaders.
     * </pre>
     */
    private void makeFollowers(
            List<NotifyLeaderAndIsrData> replicasToBeFollower,
            Map<TableBucket, NotifyLeaderAndIsrResultForBucket> result) {
        if (replicasToBeFollower.isEmpty()) {
            return;
        }
        List<Replica> replicasBecomeFollower = new ArrayList<>();
        for (NotifyLeaderAndIsrData data : replicasToBeFollower) {
            TableBucket tb = data.getTableBucket();
            try {
                Replica replica = getReplicaOrException(data.getTableBucket());
                if (replica.makeFollower(data)) {
                    replicasBecomeFollower.add(replica);
                    scannerManager.closeScannersForBucket(tb);
                }
                // stop the remote log tiering tasks for followers
                remoteLogManager.stopLogTiering(replica);
                result.put(tb, new NotifyLeaderAndIsrResultForBucket(tb));
            } catch (Exception e) {
                LOG.error("Error make replica {} to follower", tb, e);
                result.put(
                        tb, new NotifyLeaderAndIsrResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }

        // Stopping the fetchers must be done first in order to initialize the fetch position
        // correctly.
        replicaFetcherManager.removeFetcherForBuckets(
                replicasBecomeFollower.stream()
                        .map(Replica::getTableBucket)
                        .collect(Collectors.toSet()));

        replicasBecomeFollower.forEach(
                replica -> completeDelayedOperations(replica.getTableBucket()));

        LOG.info(
                "Stopped fetchers as part of become follower request for {} replicas",
                replicasToBeFollower.size());

        // Truncate the follower replicas LEO to highWatermark.
        // TODO this logic need to be removed after we introduce leader epoch cache, and fetcher
        // manager support truncating while fetching. Trace by
        // https://github.com/apache/fluss/issues/673
        truncateToHighWatermark(replicasBecomeFollower);

        // add fetcher for those follower replicas.
        addFetcherForReplicas(replicasBecomeFollower, result);
    }

    private void addFetcherForReplicas(
            List<Replica> replicas, Map<TableBucket, NotifyLeaderAndIsrResultForBucket> result) {
        Map<TableBucket, InitialFetchStatus> bucketAndStatus = new HashMap<>();
        for (Replica replica : replicas) {
            Integer leaderId = replica.getLeaderId();
            TableBucket tb = replica.getTableBucket();
            LogTablet logTablet = replica.getLogTablet();
            if (leaderId == null) {
                result.put(
                        tb,
                        new NotifyLeaderAndIsrResultForBucket(
                                tb,
                                ApiError.fromThrowable(
                                        new StorageException(
                                                String.format(
                                                        "Could not find leader for follower replica %s while make "
                                                                + "follower for %s.",
                                                        serverId, tb)))));
            } else if (leaderId == LeaderAndIsr.NO_LEADER) {
                LOG.info("Skip adding fetcher for follower replica {} without leader.", tb);
            } else {
                bucketAndStatus.put(
                        tb,
                        new InitialFetchStatus(
                                tb.getTableId(),
                                replica.getTablePath(),
                                leaderId,
                                logTablet.localLogEndOffset()));
            }
        }
        replicaFetcherManager.addFetcherForBuckets(bucketAndStatus);
    }

    /** Append log records to leader replicas of the buckets. */
    private Map<TableBucket, ProduceLogResultForBucket> appendToLocalLog(
            Map<TableBucket, MemoryLogRecords> entriesPerBucket,
            int requiredAcks,
            @Nullable UserContext userContext) {
        Map<TableBucket, ProduceLogResultForBucket> resultForBucketMap = new HashMap<>();
        for (Map.Entry<TableBucket, MemoryLogRecords> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            MemoryLogRecords records = entry.getValue();
            TableMetricGroup tableMetrics = null;
            try {
                Replica replica = getReplicaOrException(tb);
                tableMetrics = replica.tableMetrics();
                tableMetrics.totalProduceLogRequests().inc();
                // record user metrics before appending to log,
                // so that if appending fails, we still account the bytes.
                userMetrics.incBytesIn(userContext, replica.getTablePath(), records.sizeInBytes());
                LOG.trace("Append records to local log tablet for table bucket {}", tb);
                LogAppendInfo appendInfo = replica.appendRecordsToLeader(records, requiredAcks);

                long baseOffset = appendInfo.firstOffset();
                LOG.trace(
                        "Append to log {} beginning at offset {} and ending at offset {}",
                        tb,
                        baseOffset,
                        appendInfo.lastOffset());

                resultForBucketMap.put(
                        tb,
                        new ProduceLogResultForBucket(tb, baseOffset, appendInfo.lastOffset() + 1));
                tableMetrics.incLogBytesIn(appendInfo.validBytes());
                tableMetrics.incLogMessageIn(appendInfo.numMessages());
            } catch (Exception e) {
                if (isUnexpectedException(e)) {
                    LOG.error("Error append records to local log on replica {}", tb, e);
                    // NOTE: Failed produce requests metric is not incremented for known exceptions
                    // since it is supposed to indicate un-expected failure of a server in
                    // handling a produce request
                    if (tableMetrics != null) {
                        tableMetrics.failedProduceLogRequests().inc();
                    }
                }
                resultForBucketMap.put(
                        tb, new ProduceLogResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }

        return resultForBucketMap;
    }

    private Map<TableBucket, PutKvResultForBucket> putToLocalKv(
            Map<TableBucket, KvRecordBatch> entriesPerBucket,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            int requiredAcks,
            short apiVersion) {
        Map<TableBucket, PutKvResultForBucket> putResultForBucketMap = new HashMap<>();
        for (Map.Entry<TableBucket, KvRecordBatch> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            TableMetricGroup tableMetrics = null;
            try {
                LOG.trace("Put records to local kv tablet for table bucket {}", tb);
                Replica replica = getReplicaOrException(tb);
                validateClientVersionForPkTable(apiVersion, replica.getTableInfo());
                tableMetrics = replica.tableMetrics();
                tableMetrics.totalPutKvRequests().inc();
                LogAppendInfo appendInfo =
                        replica.putRecordsToLeader(
                                entry.getValue(), targetColumns, mergeMode, requiredAcks);
                LOG.trace(
                        "Written to local kv for {}, and the cdc log beginning at offset {} and ending at offset {}",
                        tb,
                        appendInfo.firstOffset(),
                        appendInfo.lastOffset());
                // Sample the piggyback backpressure pressure right after the write, so the
                // result is immutable and both the immediate (acks != -1) and the delayed
                // (acks == -1) response paths carry it without any post-filling.
                putResultForBucketMap.put(
                        tb,
                        new PutKvResultForBucket(
                                tb, appendInfo.lastOffset() + 1, replica.samplePressure()));

                // metric for kv
                tableMetrics.incKvMessageIn(entry.getValue().getRecordCount());
                tableMetrics.incKvBytesIn(entry.getValue().sizeInBytes());
                // metric for cdc log of kv
                tableMetrics.incLogBytesIn(appendInfo.validBytes());
                tableMetrics.incLogMessageIn(appendInfo.numMessages());
            } catch (Exception e) {
                if (e instanceof StorageBackpressureException) {
                    // Fluss application-layer write rejection (L0 headroom or flush budget
                    // exceeded). This is a designed backpressure signal, not a server failure.
                    // Increment the backpressure rejection counter; do NOT increment
                    // failedPutKvRequests or log at ERROR level.
                    if (tableMetrics != null) {
                        tableMetrics.incKvBackpressureRejectedRequests();
                    }
                    LOG.debug("Write rejected by KV backpressure for table bucket {}", tb);
                    if (apiVersion < PUT_KV_VERSION_WITH_STORAGE_BACKPRESSURE) {
                        // Rolling-upgrade compatibility: pre-upgrade clients map the unknown
                        // error code 72 to the non-retriable UNKNOWN_SERVER_ERROR and would fail
                        // the write. Downgrade to the retriable KV_STORAGE_EXCEPTION (known since
                        // 0.1) so their standard retry path backs off, keeping the original
                        // message for diagnosability.
                        putResultForBucketMap.put(
                                tb,
                                new PutKvResultForBucket(
                                        tb,
                                        new ApiError(Errors.KV_STORAGE_EXCEPTION, e.getMessage())));
                        continue;
                    }
                } else if (isUnexpectedException(e)) {
                    LOG.error("Error put records to local kv on replica {}", tb, e);
                    // NOTE: Failed put requests metric is not incremented for known exceptions
                    // since it is supposed to indicate un-expected failure of a server in
                    // handling a put request
                    if (tableMetrics != null) {
                        tableMetrics.failedPutKvRequests().inc();
                    }
                }
                putResultForBucketMap.put(
                        tb, new PutKvResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }

        return putResultForBucketMap;
    }

    public void getTableStats(
            List<TableBucket> tableBucket,
            Consumer<List<TableStatsResultForBucket>> responseCallback) {
        List<TableStatsResultForBucket> results = new ArrayList<>();
        for (TableBucket tb : tableBucket) {
            try {
                Replica replica = getReplicaOrException(tb);
                long rowCount = replica.getRowCount();
                results.add(new TableStatsResultForBucket(tb, rowCount));
            } catch (Exception e) {
                LOG.error("Error getting table stats on replica {}", tableBucket, e);
                results.add(new TableStatsResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }
        responseCallback.accept(results);
    }

    public void limitScan(
            TableBucket tableBucket,
            int limit,
            Consumer<LimitScanResultForBucket> responseCallback) {
        LimitScanResultForBucket limitScanResultForBucket;
        TableMetricGroup tableMetrics = null;
        try {
            Replica replica = getReplicaOrException(tableBucket);
            tableMetrics = replica.tableMetrics();
            tableMetrics.totalLimitScanRequests().inc();
            if (replica.isKvTable()) {
                limitScanResultForBucket =
                        new LimitScanResultForBucket(tableBucket, replica.limitKvScan(limit));
            } else {
                limitScanResultForBucket =
                        new LimitScanResultForBucket(tableBucket, replica.limitLogScan(limit));
            }
        } catch (Exception e) {
            if (isUnexpectedException(e)) {
                LOG.error("Error limitScan records on replica {}", tableBucket, e);
                // NOTE: Failed put requests metric is not incremented for known exceptions
                // since it is supposed to indicate un-expected failure of a server in
                // handling a put request
                if (tableMetrics != null) {
                    tableMetrics.failedLimitScanRequests().inc();
                }
            }
            limitScanResultForBucket =
                    new LimitScanResultForBucket(tableBucket, ApiError.fromThrowable(e));
        }
        responseCallback.accept(limitScanResultForBucket);
    }

    public Map<TableBucket, LogReadResult> readFromLog(
            FetchParams fetchParams,
            Map<TableBucket, FetchReqInfo> bucketFetchInfo,
            @Nullable UserContext userContext) {
        // Delayed fetches must retry in the same order as the original request.
        Map<TableBucket, LogReadResult> logReadResult = new LinkedHashMap<>();
        boolean isFromFollower = fetchParams.isFromFollower();
        int limitBytes = fetchParams.maxFetchBytes();
        for (Map.Entry<TableBucket, FetchReqInfo> entry : bucketFetchInfo.entrySet()) {
            TableBucket tb = entry.getKey();
            TableMetricGroup tableMetrics = null;
            Replica replica = null;
            FetchReqInfo fetchReqInfo = entry.getValue();
            long fetchOffset = fetchReqInfo.getFetchOffset();
            int adjustedMaxBytes = Math.min(limitBytes, fetchReqInfo.getMaxBytes());
            try {
                replica = getReplicaOrException(tb);
                if (!isFromFollower
                        && replica.getTableInfo().getTableConfig().getKvKeyLayout()
                                == KvKeyLayout.NAMESPACED) {
                    throw new InvalidRequestException(
                            "Client log fetch is not supported for namespaced KV tables.");
                }
                tableMetrics = replica.tableMetrics();
                tableMetrics.totalFetchLogRequests().inc();
                LOG.trace(
                        "Fetching log record for replica {}, offset {}",
                        tb,
                        fetchReqInfo.getFetchOffset());
                // todo: change here to modified project fields.
                if (fetchReqInfo.getProjectFields() != null
                        && replica.getLogFormat() != LogFormat.ARROW) {
                    throw new InvalidColumnProjectionException(
                            String.format(
                                    "Column projection is only supported for ARROW format, but the table %s is %s format.",
                                    replica.getTablePath(), replica.getLogFormat()));
                }

                fetchParams.setCurrentFetch(
                        tb.getTableId(),
                        fetchOffset,
                        adjustedMaxBytes,
                        replica.getSchemaGetter(),
                        replica.getArrowCompressionInfo(),
                        fetchReqInfo.getProjectFields(),
                        projectionsCache,
                        fetchReqInfo.getVariantFields());

                // If the client prefers remote reads and the offset is covered, return remote fetch
                // info.
                if (fetchParams.isRemoteFirstClientFetch()) {
                    FetchLogResultForBucket remoteFirstFetchResult =
                            tryFetchRemoteFirst(replica, fetchOffset);
                    if (remoteFirstFetchResult != null) {
                        logReadResult.put(
                                tb,
                                new LogReadResult(
                                        remoteFirstFetchResult,
                                        LogOffsetMetadata.UNKNOWN_OFFSET_METADATA));
                        continue;
                    }
                }

                LogReadInfo readInfo = replica.fetchRecords(fetchParams);

                // Once we read from a non-empty bucket, we stop ignoring request and bucket
                // level size limits.
                FetchDataInfo fetchedData = readInfo.getFetchedData();
                int recordBatchSize = fetchedData.getRecords().sizeInBytes();
                if (recordBatchSize > 0) {
                    fetchParams.markReadOneMessage();
                }
                limitBytes = Math.max(0, limitBytes - recordBatchSize);
                FetchLogResultForBucket fetchLogResult =
                        FetchLogResultForBucket.records(
                                tb,
                                fetchedData.getRecords(),
                                readInfo.getHighWatermark(),
                                fetchedData.hasFilteredEndOffset()
                                        ? fetchedData.getFilteredEndOffset()
                                        : -1L,
                                readInfo.hasMinRetainOffset()
                                        ? readInfo.getMinRetainOffset()
                                        : -1L);
                logReadResult.put(
                        tb,
                        new LogReadResult(fetchLogResult, fetchedData.getFetchOffsetMetadata()));

                // update metrics
                if (isFromFollower) {
                    serverMetricGroup.replicationBytesOut().inc(recordBatchSize);
                } else {
                    tableMetrics.incLogBytesOut(recordBatchSize);
                    userMetrics.incBytesOut(userContext, replica.getTablePath(), recordBatchSize);
                }
            } catch (Exception e) {
                if (isUnexpectedException(e)) {
                    LOG.error("Error processing log fetch operation on replica {}", tb, e);
                    // NOTE: Failed fetch requests metric is not incremented for known exceptions
                    // since it is supposed to indicate un-expected failure of a server in
                    // handling a fetch request
                    if (tableMetrics != null) {
                        tableMetrics.failedFetchLogRequests().inc();
                    }
                }

                FetchLogResultForBucket result;
                if (replica != null && e instanceof LogOffsetOutOfRangeException) {
                    result = handleFetchOutOfRangeException(replica, fetchOffset, e);
                } else {
                    result = FetchLogResultForBucket.error(tb, ApiError.fromThrowable(e));
                }
                logReadResult.put(
                        tb, new LogReadResult(result, LogOffsetMetadata.UNKNOWN_OFFSET_METADATA));
            }
        }
        return logReadResult;
    }

    private @Nullable FetchLogResultForBucket tryFetchRemoteFirst(
            Replica replica, long fetchOffset) {
        if (!replica.isLeader()) {
            throw new NotLeaderOrFollowerException(
                    String.format(
                            "Leader not local for bucket %s on tabletServer %d",
                            replica.getTableBucket(), serverId));
        }

        TableBucket tb = replica.getTableBucket();
        long normalizedFetchOffset =
                fetchOffset == FetchParams.FETCH_FROM_EARLIEST_OFFSET
                        ? replica.getLogStartOffset()
                        : fetchOffset;
        if (!canFetchFromRemoteLog(replica, normalizedFetchOffset)) {
            return null;
        }

        try {
            RemoteLogFetchInfo remoteLogFetchInfo =
                    fetchLogFromRemote(replica, normalizedFetchOffset);
            if (remoteLogFetchInfo != null) {
                return FetchLogResultForBucket.remote(
                        tb, remoteLogFetchInfo, replica.getLogHighWatermark());
            }
            // Remote log is expected to cover the offset, but segments/manifest may not be ready
            // yet.
            // REMOTE_FIRST is a preference, so fall back to local reads.
            return null;
        } catch (Exception e) {
            LOG.warn(
                    "Failed to fetch remote log first for replica {} at offset {}; falling back to local reads",
                    tb,
                    normalizedFetchOffset,
                    e);
            // Fall back to local reads on remote fetch failures.
            return null;
        }
    }

    private FetchLogResultForBucket handleFetchOutOfRangeException(
            Replica replica, long fetchOffset, Exception e) {
        TableBucket tb = replica.getTableBucket();
        if (fetchOffset == FetchParams.FETCH_FROM_EARLIEST_OFFSET) {
            fetchOffset = replica.getLogStartOffset();
        }

        if (canFetchFromLakeLog(replica, fetchOffset)) {
            // todo: currently, we just return empty records directly
            // need to return the info of datalake to make client can fetch
            // from datalake directly
            return FetchLogResultForBucket.records(
                    tb, MemoryLogRecords.EMPTY, replica.getLogHighWatermark(), -1L, -1L);
        }
        // Once we get a fetch out of range exception from local storage, we need to check whether
        // the log segment already upload to the remote storage. If uploaded, we will return a list
        // of RemoteLogSegment. For client fetcher, it will fetch the log from remote in client.
        // For follower, it can update its local metadata to adjust the next fetch offset.
        else if (canFetchFromRemoteLog(replica, fetchOffset)) {
            try {
                RemoteLogFetchInfo remoteLogFetchInfo = fetchLogFromRemote(replica, fetchOffset);
                if (remoteLogFetchInfo != null) {
                    return FetchLogResultForBucket.remote(
                            tb, remoteLogFetchInfo, replica.getLogHighWatermark());
                }
            } catch (Exception ex) {
                return FetchLogResultForBucket.error(tb, ApiError.fromThrowable(ex));
            }
            return FetchLogResultForBucket.error(
                    tb,
                    ApiError.fromThrowable(
                            new LogOffsetOutOfRangeException(
                                    String.format(
                                            "The fetch offset %s is out of range for table bucket %s",
                                            fetchOffset, tb))));
        } else {
            return FetchLogResultForBucket.error(tb, ApiError.fromThrowable(e));
        }
    }

    private boolean canFetchFromLakeLog(Replica replica, long fetchOffset) {
        return replica.getLogTablet().canFetchFromLakeLog(fetchOffset);
    }

    private boolean canFetchFromRemoteLog(Replica replica, long fetchOffset) {
        return replica.getLogTablet().canFetchFromRemoteLog(fetchOffset);
    }

    private @Nullable RemoteLogFetchInfo fetchLogFromRemote(Replica replica, long fetchOffset) {
        List<RemoteLogSegment> remoteLogSegmentList =
                remoteLogManager.relevantRemoteLogSegmentsForFetchV0(
                        replica.getTableBucket(), fetchOffset);
        if (!remoteLogSegmentList.isEmpty()) {
            int firstStartPos =
                    remoteLogManager.lookupPositionForOffset(
                            remoteLogSegmentList.get(0), fetchOffset);
            PhysicalTablePath physicalTablePath = replica.getPhysicalTablePath();
            return new RemoteLogFetchInfo(
                    replica.getRemoteLogTabletDir().toString(),
                    physicalTablePath.getPartitionName(),
                    remoteLogSegmentList,
                    firstStartPos);
        } else {
            return null;
        }
    }

    /**
     * We don't print or increment metrics for known exceptions, like UnknownTableOrBucketException,
     * because they happen frequently before the table is created, and the exception is expected.
     *
     * @return true if the exception is unexpected and need to print and increment metrics.
     */
    private boolean isUnexpectedException(Exception e) {
        return !(e instanceof UnknownTableOrBucketException
                || e instanceof NotLeaderOrFollowerException
                || e instanceof LogOffsetOutOfRangeException
                || e instanceof LookupLimitExceededException
                || e instanceof StorageBackpressureException);
    }

    private boolean isUnexpectedHistoricalException(Exception e) {
        return isUnexpectedException(e)
                && !(e instanceof HistoricalPartitionThrottledException
                        || e instanceof InvalidPartitionException
                        || e instanceof NonPrimaryKeyTableException);
    }

    /**
     * Start the high watermark check point thread to periodically flush the high watermark value
     * for all buckets to the high watermark checkpoint file.
     */
    private void startHighWatermarkCheckPointThread() {
        if (highWatermarkCheckPointThreadStarted.compareAndSet(false, true)) {
            scheduler.schedule(
                    "highWatermark-checkpoint",
                    this::checkpointHighWatermarks,
                    0L,
                    conf.get(ConfigOptions.LOG_REPLICA_HIGH_WATERMARK_CHECKPOINT_INTERVAL)
                            .toMillis());
        }
    }

    /** Flushes the high watermark value for all buckets to the high watermark checkpoint file. */
    @VisibleForTesting
    void checkpointHighWatermarks() {
        List<Replica> onlineReplicasList = getOnlineReplicaList();
        if (onlineReplicasList.isEmpty()) {
            return;
        }

        Map<File, Map<TableBucket, Long>> highWatermarksByDir = new HashMap<>();
        for (Replica replica : onlineReplicasList) {
            LogTablet logTablet = replica.getLogTablet();
            highWatermarksByDir
                    .computeIfAbsent(logTablet.getDataDir(), ignored -> new HashMap<>())
                    .put(logTablet.getTableBucket(), logTablet.getHighWatermark());
        }

        for (Map.Entry<File, Map<TableBucket, Long>> entry : highWatermarksByDir.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                try {
                    highWatermarkCheckpoints.get(entry.getKey()).write(entry.getValue());
                } catch (Exception e) {
                    throw new LogStorageException("Error while writing to high watermark file", e);
                }
            }
        }
    }

    /**
     * A list over all non-offline replicas. This is a weakly consistent list. A replica made
     * offline after the iterator has been constructed could still be included in the list.
     */
    private List<Replica> getOnlineReplicaList() {
        return allReplicas.values().stream()
                .filter(b -> b instanceof OnlineReplica)
                .map(b -> ((OnlineReplica) b).getReplica())
                .collect(Collectors.toList());
    }

    private <T extends WriteResultForBucket> void maybeAddDelayedWrite(
            int timeoutMs,
            int requiredAcks,
            int requestBucketSize,
            Map<TableBucket, T> writeResults,
            Consumer<List<T>> responseCallback) {
        if (delayedWriteRequired(requiredAcks, requestBucketSize, writeResults)) {
            Map<TableBucket, DelayedWrite.DelayedBucketStatus<T>> bucketStatusMap = new HashMap<>();
            writeResults.forEach(
                    (tb, result) ->
                            bucketStatusMap.put(
                                    tb,
                                    new DelayedWrite.DelayedBucketStatus<>(
                                            result.getWriteLogEndOffset(), result)));
            DelayedWrite<T> delayedWrite =
                    new DelayedWrite<>(
                            timeoutMs,
                            new DelayedWrite.DelayedWriteMetadata<>(requiredAcks, bucketStatusMap),
                            this,
                            responseCallback,
                            serverMetricGroup);

            // try to complete the request immediately, otherwise put it into the manager.
            // This is because while the delayed write operation is being created, new
            // requests may arrive and hence make this operation completable.
            delayedWriteManager.tryCompleteElseWatch(
                    delayedWrite,
                    bucketStatusMap.keySet().stream()
                            .map(DelayedTableBucketKey::new)
                            .collect(Collectors.toList()));
        } else {
            responseCallback.accept(new ArrayList<>(writeResults.values()));
        }
    }

    private void maybeAddDelayedFetchLog(
            FetchParams params,
            Map<TableBucket, FetchReqInfo> bucketFetchInfo,
            Map<TableBucket, LogReadResult> logReadResults,
            @Nullable UserContext userContext,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        long bytesReadable = 0;
        boolean errorReadingData = false;
        boolean hasFetchFromLocal = false;
        Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap = new LinkedHashMap<>();
        Map<TableBucket, FetchLogResultForBucket> expectedErrorBuckets = new HashMap<>();
        for (Map.Entry<TableBucket, LogReadResult> logReadResultEntry : logReadResults.entrySet()) {
            TableBucket tb = logReadResultEntry.getKey();
            LogReadResult logReadResult = logReadResultEntry.getValue();
            FetchLogResultForBucket fetchLogResultForBucket =
                    logReadResult.getFetchLogResultForBucket();
            if (fetchLogResultForBucket.failed()) {
                // Check if this is an expected error (like NOT_LEADER_OR_FOLLOWER,
                // UNKNOWN_TABLE_OR_BUCKET) which should not
                // short-circuit the entire fetch request.
                Errors error = fetchLogResultForBucket.getError().error();
                if (isNonCriticalFetchError(error)) {
                    // Expected errors should not prevent other buckets from being delayed.
                    // Save the error bucket to be returned later, and continue processing others.
                    expectedErrorBuckets.put(tb, fetchLogResultForBucket);
                    continue;
                } else {
                    // Severe/unexpected error - short-circuit and return immediately
                    errorReadingData = true;
                    break;
                }
            }

            if (!fetchLogResultForBucket.fetchFromRemote()) {
                hasFetchFromLocal = true;
                bytesReadable += fetchLogResultForBucket.recordsOrEmpty().sizeInBytes();
            }

            fetchBucketStatusMap.put(
                    tb,
                    new FetchBucketStatus(
                            bucketFetchInfo.get(tb),
                            logReadResult.getLogOffsetMetadata(),
                            fetchLogResultForBucket));
        }

        if (!hasFetchFromLocal
                || params.maxWaitMs() <= 0
                || bucketFetchInfo.isEmpty()
                || bytesReadable >= params.minFetchBytes()
                || errorReadingData) {
            responseCallback.accept(
                    logReadResults.entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            Map.Entry::getKey,
                                            entry ->
                                                    entry.getValue()
                                                            .getFetchLogResultForBucket())));
        } else {
            // need to put the fetch log request into delayed fetch log manager.
            DelayedFetchLog delayedFetchLog =
                    new DelayedFetchLog(
                            params,
                            this,
                            fetchBucketStatusMap,
                            delayedResponse -> {
                                // Merge expected error buckets with delayed response
                                delayedResponse.putAll(expectedErrorBuckets);
                                responseCallback.accept(delayedResponse);
                            },
                            serverMetricGroup,
                            userContext);

            // try to complete the request immediately, otherwise put it into the
            // delayedFetchLogManager; this is because while the delayed fetch log operation is
            // being created, new requests may arrive and hence make this operation completable.
            delayedFetchLogManager.tryCompleteElseWatch(
                    delayedFetchLog,
                    fetchBucketStatusMap.keySet().stream()
                            .map(DelayedTableBucketKey::new)
                            .collect(Collectors.toList()));
        }
    }

    /**
     * Check if the error is an expected fetch error that should not short-circuit the entire fetch
     * request. These errors are common during normal operations (e.g., leader changes, bucket
     * migrations) and should not prevent other buckets from being delayed.
     *
     * @param error the error to check
     * @return true if the error is expected and should not short-circuit
     */
    private boolean isNonCriticalFetchError(Errors error) {
        return error == Errors.NOT_LEADER_OR_FOLLOWER
                || error == Errors.UNKNOWN_TABLE_OR_BUCKET_EXCEPTION;
    }

    private void completeDelayedFetches(Map<TableBucket, ProduceLogResultForBucket> appendResults) {
        appendResults.forEach(
                (tableBucket, appendResult) -> {
                    if (appendResult.succeeded()) {
                        try {
                            delayedFetchLogManager.checkAndComplete(
                                    new DelayedTableBucketKey(tableBucket));
                        } catch (Exception e) {
                            LOG.error(
                                    "Failed to complete delayed fetches for bucket {}.",
                                    tableBucket,
                                    e);
                        }
                    }
                });
    }

    private void completeDelayedOperations(TableBucket tableBucket) {
        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tableBucket);
        delayedWriteManager.checkAndComplete(delayedTableBucketKey);
        delayedFetchLogManager.checkAndComplete(delayedTableBucketKey);
    }

    /**
     * validate notify leader and isr data, if the data is invalid, throw exception. otherwise,
     * return the data is to become leader or not.
     */
    protected boolean validateAndGetIsBecomeLeader(NotifyLeaderAndIsrData data) {
        TableBucket tb = data.getTableBucket();
        Replica replica =
                maybeCreateReplica(data)
                        .orElseThrow(
                                () ->
                                        new StorageException(
                                                String.format(
                                                        "The replica %s for table bucket %s is offline while "
                                                                + "notify leader and isr",
                                                        serverId, tb)));
        int currentLeaderEpoch = replica.getLeaderEpoch();
        int requestLeaderEpoch = data.getLeaderEpoch();
        if (requestLeaderEpoch >= currentLeaderEpoch) {
            if (data.getReplicas().contains(serverId)) {
                int leaderId = data.getLeader();
                boolean becomeLeader = leaderId == serverId;
                if (becomeLeader) {
                    ensureWritableForNewKvLeader(replica, requestLeaderEpoch);
                }
                return becomeLeader;
            } else {
                String errorMessage =
                        String.format(
                                "ignore the notify leader and isr request for bucket %s as itself "
                                        + "is not in assigned replica list %s",
                                tb, data.getReplicas());
                LOG.warn(errorMessage);
                throw new UnknownTableOrBucketException(errorMessage);
            }
        } else {
            String errorMessage =
                    String.format(
                            "the leader epoch %s in request is smaller than the "
                                    + "current leader epoch %s for table bucket %s",
                            requestLeaderEpoch, currentLeaderEpoch, tb);
            LOG.warn("Ignore the notify leader and isr request because {}", errorMessage);
            throw new FencedLeaderEpochException(errorMessage);
        }
    }

    private void ensureWritableForNewKvLeader(Replica replica, int requestLeaderEpoch) {
        if (!replica.isKvTable() || !replica.requiresLeaderActivation(requestLeaderEpoch)) {
            return;
        }

        // TODO: Once standby replicas maintain local KV snapshots, allow promoting a standby
        // replica while disk write protection is active because it should not need to download a
        // large remote snapshot during make-leader.
        localDiskManager.ensureWritable();
    }

    /**
     * If all the following conditions are true, we need to put a delayed write operation into the
     * delayed write manager and wait for replication to complete.
     *
     * <pre>
     *     1. requiredAcks = -1.
     *     2. there is data to append.
     *     3. at least one bucket append was successful.
     * </pre>
     */
    private boolean delayedWriteRequired(
            int requiredAcks,
            int inputBucketSize,
            Map<TableBucket, ? extends WriteResultForBucket> writeResults) {
        boolean needDelayedWrite = false;
        int failedBucketSize = 0;
        for (WriteResultForBucket result : writeResults.values()) {
            if (result.failed()) {
                failedBucketSize++;
            }
        }
        if (requiredAcks == -1 && inputBucketSize > 0 && failedBucketSize < inputBucketSize) {
            needDelayedWrite = true;
        }

        return needDelayedWrite;
    }

    private void maybeShrinkIsr() {
        LOG.trace(
                "Evaluating ISR list of buckets to see which replicas can be removed from the ISR list.");
        // Shrink ISRs for non-offline replicas.
        for (Replica replica : getOnlineReplicaList()) {
            replica.maybeShrinkIsr();
        }
    }

    /**
     * Stop the replica for the given table bucket.
     *
     * @param tb the table bucket
     * @param deleteLocal whether to delete the local data, this will be true not only the table or
     *     partition of the table bucket already deleted or the replica is migrated to another
     *     server by rebalance
     * @param deleteRemote whether to delete the remote data, like remote log and kv snapshot, this
     *     means the table or partition of the table bucket already deleted
     * @param deletedTableIds the table ids that are deleted
     * @param deletedPartitionIds the partition ids that are deleted
     * @return the result of stop replica
     */
    private StopReplicaResultForBucket stopReplica(
            TableBucket tb,
            boolean deleteLocal,
            boolean deleteRemote,
            Map<Long, Path> deletedTableIds,
            Map<Long, Path> deletedPartitionIds) {
        // First stop fetchers for this table bucket.
        replicaFetcherManager.removeFetcherForBuckets(Collections.singleton(tb));

        scannerManager.closeScannersForBucket(tb);

        HostedReplica replica = getReplica(tb);
        if (replica instanceof OnlineReplica) {
            Replica replicaToDelete = ((OnlineReplica) replica).getReplica();
            if (deleteLocal) {
                CachedFrozenLakeProgress progress = frozenLakeProgress.get(tb.getTableId());
                if (progress != null) {
                    progress.applied.remove(tb);
                    progress.appliedEpochs.remove(tb);
                    if (progress.applied.isEmpty()) {
                        frozenLakeProgress.remove(tb.getTableId(), progress);
                        if (!frozenLakeRefreshes.containsKey(tb.getTableId())) {
                            lakeNotificationVersions.remove(tb.getTableId());
                        }
                    }
                }
                if (allReplicas.remove(tb) != null) {
                    if (replicaToDelete.getTableInfo().isIndexTable()) {
                        serverMetricGroup.removeIndexBucketMetricGroup(tb);
                    } else {
                        serverMetricGroup.removeTableBucketMetricGroup(
                                replicaToDelete.getPhysicalTablePath().getTablePath(), tb);
                    }
                    replicaToDelete.delete();
                    localDiskManager.recordReplicaDelete(
                            replicaToDelete.getLogTablet().getDataDir(),
                            replicaToDelete.isKvTable());
                    Path tabletParentDir = replicaToDelete.getTabletParentDir();
                    if (tb.getPartitionId() != null) {
                        deletedPartitionIds.put(tb.getPartitionId(), tabletParentDir);
                        deletedTableIds.put(tb.getTableId(), tabletParentDir.getParent());
                    } else {
                        deletedTableIds.put(tb.getTableId(), tabletParentDir);
                    }
                }
            }

            remoteLogManager.stopReplica(
                    replicaToDelete, deleteRemote && replicaToDelete.isLeader());
            if (deleteRemote && replicaToDelete.isLeader()) {
                kvManager.deleteRemoteKvSnapshot(
                        replicaToDelete.getRemoteDataDir(),
                        replicaToDelete.getTableInfo(),
                        replicaToDelete.getPhysicalTablePath(),
                        replicaToDelete.getTableBucket());
            }
        }

        // If we were the leader, we may have some operations still waiting for completion.
        // We force completion to prevent them from timing out.
        completeDelayedOperations(tb);

        return new StopReplicaResultForBucket(tb);
    }

    /**
     * Remove on-disk tablet directories for a bucket that the in-memory ReplicaManager does not
     * know about. This handles the case where a stopReplica(delete=true) arrives after the
     * TabletServer was restarted during a delete — LogManager loaded the log at startup but no
     * NotifyLeaderAndIsr ever ran, so allReplicas is empty.
     */
    private void sweepOrphanTabletDirs(
            TableBucket tb, Map<Long, Path> deletedTableIds, Map<Long, Path> deletedPartitionIds) {
        Optional<LogTablet> orphanLog = logManager.getLog(tb);
        if (!orphanLog.isPresent()) {
            return;
        }

        LogTablet logTablet = orphanLog.get();
        File dataDir = logTablet.getDataDir();
        PhysicalTablePath physicalTablePath = logTablet.getPhysicalTablePath();
        Path tabletParentDir = logManager.getTabletParentDir(dataDir, physicalTablePath, tb);

        // Clean KV before log so that if KV cleanup fails, the log is still
        // present and a coordinator retry can re-enter this method.
        boolean isKvTable = false;
        if (kvManager.getKv(tb).isPresent()) {
            kvManager.dropKv(tb);
            isKvTable = true;
        } else {
            File kvTabletDir = FlussPaths.kvTabletDir(dataDir, physicalTablePath, tb);
            if (kvTabletDir.exists()) {
                isKvTable = true;
                try {
                    FileUtils.deleteDirectory(kvTabletDir);
                } catch (IOException e) {
                    throw new KvStorageException(
                            String.format(
                                    "Failed to delete orphan KV tablet directory %s", kvTabletDir),
                            e);
                }
            }
        }

        logManager.dropLog(tb);

        localDiskManager.recordReplicaDelete(dataDir, isKvTable);

        if (tb.getPartitionId() != null) {
            deletedPartitionIds.put(tb.getPartitionId(), tabletParentDir);
            deletedTableIds.put(tb.getTableId(), tabletParentDir.getParent());
        } else {
            deletedTableIds.put(tb.getTableId(), tabletParentDir);
        }

        LOG.info("Swept orphan tablet directories for bucket {}", tb);
    }

    private void truncateToHighWatermark(List<Replica> replicas) {
        for (Replica replica : replicas) {
            long highWatermark = replica.getLogTablet().getHighWatermark();
            LOG.info(
                    "Truncating the logEndOffset for replica id {} of table bucket {} to local "
                            + "highWatermark {} as it becomes the follower",
                    serverId,
                    replica.getTableBucket(),
                    highWatermark);
            replica.truncateTo(highWatermark);
        }
    }

    private void validateAndApplyCoordinatorEpoch(int requestCoordinatorEpoch, String requestName) {
        if (requestCoordinatorEpoch < this.coordinatorEpoch) {
            String errorMessage =
                    String.format(
                            "invalid coordinator epoch %s in %s request, "
                                    + "The latest known coordinator epoch is %s.",
                            requestCoordinatorEpoch, requestName, this.coordinatorEpoch);
            LOG.warn("Ignore the {} request because {}", requestName, errorMessage);
            throw new InvalidCoordinatorException(errorMessage);
        } else if (requestCoordinatorEpoch > this.coordinatorEpoch) {
            LOG.info(
                    "Update coordinator epoch from {} to {} for coordinator leader switch.",
                    this.coordinatorEpoch,
                    requestCoordinatorEpoch);
            this.coordinatorEpoch = requestCoordinatorEpoch;
        }
        // ignore equal case
    }

    private void dropEmptyTableOrPartitionDir(Path dir, long id, String dirType) {
        try {
            Files.delete(dir);
            LOG.info("Dropped empty {} dir '{}' of {} id {}.", dirType, dir, dirType, id);
        } catch (DirectoryNotEmptyException e) {
            LOG.warn(
                    "{} dir '{}' of {} id {} is not empty, skipping deletion.",
                    dirType,
                    dir,
                    dirType,
                    id);
        } catch (NoSuchFileException ignored) {
            // Already gone — fine.
        } catch (IOException e) {
            LOG.error("Failed to delete empty {} dir '{}' of {} id {}.", dirType, dir, dirType, e);
        }
    }

    private String getRemoteDataDir(
            TableBucket tb, PhysicalTablePath physicalTablePath, TableInfo tableInfo)
            throws Exception {
        if (tb.getPartitionId() != null) {
            PartitionRegistration partitionRegistration =
                    getPartitionRegistration(zkClient, physicalTablePath);
            return partitionRegistration.getRemoteDataDir();
        } else {
            return tableInfo.getRemoteDataDir();
        }
    }

    protected Optional<Replica> maybeCreateReplica(NotifyLeaderAndIsrData data) {
        Optional<Replica> replicaOpt = Optional.empty();
        try {
            TableBucket tb = data.getTableBucket();
            HostedReplica hostedReplica = getReplica(tb);
            if (hostedReplica instanceof NoneReplica) {
                PhysicalTablePath physicalTablePath = data.getPhysicalTablePath();
                TablePath tablePath = physicalTablePath.getTablePath();

                TableInfo tableInfo = getTableInfo(zkClient, tablePath, tb.getTableId());

                String remoteDataDir = getRemoteDataDir(tb, physicalTablePath, tableInfo);

                boolean isKvTable = tableInfo.hasPrimaryKey();
                Optional<LogTablet> existingLogTabletOpt = logManager.getLog(tb);
                File dataDir =
                        existingLogTabletOpt
                                .map(LogTablet::getDataDir)
                                .orElseGet(
                                        () ->
                                                localDiskManager.selectDataDirForNewBucket(
                                                        isKvTable));
                BucketMetricGroup bucketMetricGroup =
                        tableInfo.isIndexTable()
                                ? serverMetricGroup.addIndexBucketMetricGroup(
                                        physicalTablePath.getTablePath(), tb, isKvTable)
                                : serverMetricGroup.addTableBucketMetricGroup(
                                        physicalTablePath, tb, isKvTable);
                Replica replica =
                        new Replica(
                                dataDir,
                                physicalTablePath,
                                tb,
                                logManager,
                                isKvTable ? kvManager : null,
                                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis(),
                                this::getMinInSyncReplicas,
                                serverId,
                                new OffsetCheckpointFile.LazyOffsetCheckpoints(
                                        highWatermarkCheckpoints.get(dataDir)),
                                delayedWriteManager,
                                delayedFetchLogManager,
                                adjustIsrManager,
                                kvSnapshotContext,
                                metadataCache,
                                fatalErrorHandler,
                                bucketMetricGroup,
                                tableInfo,
                                remoteDataDir,
                                clock,
                                remoteLogManager,
                                scannerManager);
                // Initialize the routing state before the replica becomes visible, so a
                // ready leader always has its routing bucket count ready.
                replica.updateRoutingState(data);
                if (!existingLogTabletOpt.isPresent()) {
                    localDiskManager.recordReplicaLoad(dataDir, isKvTable);
                }
                allReplicas.put(tb, new OnlineReplica(replica));
                replicaOpt = Optional.of(replica);
            } else if (hostedReplica instanceof OnlineReplica) {
                replicaOpt = Optional.of(((OnlineReplica) hostedReplica).getReplica());
            } else if (hostedReplica instanceof OfflineReplica) {
                LOG.warn("Unable to get the Replica {} while it is offline", tb);
            }
        } catch (Exception e) {
            LOG.error("Error while checking and creating replica", e);
        }

        return replicaOpt;
    }

    public Replica getReplicaOrException(TableBucket tableBucket) {
        HostedReplica replica = getReplica(tableBucket);
        if (replica instanceof OnlineReplica) {
            return ((OnlineReplica) replica).getReplica();
        } else if (replica instanceof OfflineReplica) {
            throw new StorageException(tableBucket + " is offline on server " + serverId);
        } else if ((replica instanceof NoneReplica) && metadataCache.contains(tableBucket)) {
            throw new NotLeaderOrFollowerException(
                    "server " + serverId + " is not leader or follower for " + tableBucket);
        } else {
            throw new UnknownTableOrBucketException("Unknown table or bucket: " + tableBucket);
        }
    }

    /**
     * Validates the routing bucket count of a client request against the replica-local routing
     * state. The target bucket is resolved first through {@link
     * #getReplicaOrException(TableBucket)}, so an unknown, non-local, or offline replica fails
     * immediately with its standard API exception. Missing or mismatched routing information fails
     * with INVALID_BUCKET_ROUTING. Online followers skip the leader-only routing validation.
     *
     * <p>Only client requests may be validated; follower-initiated requests carry bucket ids
     * assigned authoritatively by NotifyLeaderAndIsr and must skip this check.
     */
    public void validateRoutingBucketCount(TableBucket tableBucket, int routingBucketCount) {
        Replica replica = getReplicaOrException(tableBucket);
        if (!replica.isLeader()) {
            return;
        }

        Integer actual = replica.getRoutingBucketCount();
        if (routingBucketCount <= 0) {
            if (resolveBucketCountEpoch(replica) > 0) {
                throw new InvalidBucketRoutingException(
                        "Invalid bucket routing for "
                                + tableBucket
                                + ": the request did not include a routing bucket count; expected "
                                + actual
                                + ". Refresh partition metadata, recompute the bucket id, and "
                                + "rebuild the request.");
            }
            return;
        }

        if (actual == null) {
            return;
        }
        if (routingBucketCount != actual) {
            throw new InvalidBucketRoutingException(
                    "Invalid bucket routing for "
                            + tableBucket
                            + ": requested bucket count "
                            + routingBucketCount
                            + ", expected "
                            + actual
                            + ". Refresh partition metadata, recompute the bucket id, and rebuild "
                            + "the request.");
        }
    }

    /**
     * Resolves the effective bucket layout epoch as the maximum of the replica-local value and the
     * metadata cache: ALTER bucket.num advances only the cache, and the epoch is monotonic.
     */
    private long resolveBucketCountEpoch(Replica replica) {
        Long replicaEpoch = replica.getBucketCountEpoch();
        long cachedEpoch =
                metadataCache.getBucketCountEpoch(replica.getTableBucket().getTableId()).orElse(0L);
        return Math.max(replicaEpoch == null ? 0L : replicaEpoch, cachedEpoch);
    }

    public HostedReplica getReplica(TableBucket tableBucket) {
        return allReplicas.getOrDefault(tableBucket, new NoneReplica());
    }

    private boolean isRequiredAcksInvalid(int requiredAcks) {
        return requiredAcks != 0 && requiredAcks != 1 && requiredAcks != -1;
    }

    @VisibleForTesting
    public DelayedOperationManager<DelayedWrite<?>> getDelayedWriteManager() {
        return delayedWriteManager;
    }

    @VisibleForTesting
    public DelayedOperationManager<DelayedFetchLog> getDelayedFetchLogManager() {
        return delayedFetchLogManager;
    }

    @VisibleForTesting
    public AdjustIsrManager getAdjustIsrManager() {
        return adjustIsrManager;
    }

    @VisibleForTesting
    public ReplicaFetcherManager getReplicaFetcherManager() {
        return replicaFetcherManager;
    }

    public TabletServerMetricGroup getServerMetricGroup() {
        return serverMetricGroup;
    }

    /**
     * Interface to represent the state of hosted {@link Replica}. We create a concrete (active)
     * {@link Replica} instance when the TabletServer receives a createLogLeader request or
     * createFollower request from the Coordinator server.
     */
    public interface HostedReplica {}

    /** This TabletServer does not have any state for this {@link Replica} locally. */
    public static final class NoneReplica implements HostedReplica {}

    /** This TabletServer hosts the {@link Replica} and it is online. */
    public static final class OnlineReplica implements HostedReplica {
        private final Replica replica;

        public OnlineReplica(Replica replica) {
            this.replica = replica;
        }

        public Replica getReplica() {
            return replica;
        }
    }

    /** This TabletServer hosts the {@link Replica}, but it is in an offline log directory. */
    public static final class OfflineReplica implements HostedReplica {}

    public void shutdown() throws InterruptedException {
        // Close the resources for snapshot kv
        kvSnapshotResource.close();
        historicalPartitionManager.close();
        replicaFetcherManager.shutdown();
        delayedWriteManager.shutdown();
        delayedFetchLogManager.shutdown();

        // Checkpoint highWatermark.
        checkpointHighWatermarks();
    }

    /** Validates whether a client API version can access this primary-key table. */
    public static void validateClientVersionForPkTable(int apiVersion, TableInfo tableInfo) {
        if (apiVersion >= 1) {
            return;
        }

        TableConfig tableConfig = tableInfo.getTableConfig();
        Optional<Integer> kvFormatVersion = tableConfig.getKvFormatVersion();
        if (apiVersion < 1
                && tableConfig.getDataLakeFormat().isPresent()
                && kvFormatVersion.isPresent()
                && kvFormatVersion.get() == KV_FORMAT_VERSION_2
                && !tableInfo.isDefaultBucketKey()) {
            throw new UnsupportedVersionException(
                    String.format(
                            "Client API version %d is not supported for table '%s'. "
                                    + "This table uses new key encoding strategy (kv format version %d). "
                                    + "Please upgrade your Fluss client to a newer version.",
                            apiVersion, tableInfo.getTablePath(), kvFormatVersion.get()));
        }
    }

    /** The result of reading log. */
    public static final class LogReadResult {
        private final FetchLogResultForBucket fetchLogResultForBucket;
        private final LogOffsetMetadata logOffsetMetadata;

        public LogReadResult(
                FetchLogResultForBucket fetchLogResultForBucket,
                LogOffsetMetadata logOffsetMetadata) {
            this.fetchLogResultForBucket = fetchLogResultForBucket;
            this.logOffsetMetadata = logOffsetMetadata;
        }

        public FetchLogResultForBucket getFetchLogResultForBucket() {
            return fetchLogResultForBucket;
        }

        public LogOffsetMetadata getLogOffsetMetadata() {
            return logOffsetMetadata;
        }
    }
}
