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
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.ConfigurationUtils;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.FencedLeaderEpochException;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.InvalidTimestampException;
import org.apache.fluss.exception.InvalidUpdateVersionException;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.exception.NonPrimaryKeyTableException;
import org.apache.fluss.exception.NotEnoughReplicasException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.TooManyScannersException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.DefaultValueRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.server.SequenceIDCounter;
import org.apache.fluss.server.TabletManagerBase.TabletType;
import org.apache.fluss.server.coordinator.CoordinatorContext;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.PutIndexDataForBucket;
import org.apache.fluss.server.index.IndexReplicationManager;
import org.apache.fluss.server.index.IndexReplicator;
import org.apache.fluss.server.kv.IndexReplicationApplier;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.KvRecoverHelper;
import org.apache.fluss.server.kv.KvStateLookupResult;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.KvValueTagSpec;
import org.apache.fluss.server.kv.RemoteLogFetcher;
import org.apache.fluss.server.kv.autoinc.AutoIncIDRange;
import org.apache.fluss.server.kv.deletionvectors.BucketDeletionVectors;
import org.apache.fluss.server.kv.deletionvectors.DeletionVectorManager;
import org.apache.fluss.server.kv.historical.HistoricalValueLookup;
import org.apache.fluss.server.kv.historical.LocalValueLookupResult;
import org.apache.fluss.server.kv.rocksdb.RocksDBKvBuilder;
import org.apache.fluss.server.kv.scan.OpenScanResult;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.kv.scan.ScannerManager;
import org.apache.fluss.server.kv.snapshot.CompletedKvSnapshotCommitter;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.KvFileHandleAndLocalPath;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataDownloader;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDownloadSpec;
import org.apache.fluss.server.kv.snapshot.KvSnapshotHandle;
import org.apache.fluss.server.kv.snapshot.KvTabletSnapshotTarget;
import org.apache.fluss.server.kv.snapshot.PeriodicSnapshotManager;
import org.apache.fluss.server.kv.snapshot.RocksIncrementalSnapshot;
import org.apache.fluss.server.kv.snapshot.SnapshotContext;
import org.apache.fluss.server.log.FetchDataInfo;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.FilterContext;
import org.apache.fluss.server.log.FilterInfo;
import org.apache.fluss.server.log.ListOffsetsParam;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.LogOffsetSnapshot;
import org.apache.fluss.server.log.LogReadInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.metadata.FixedSchemaGetter;
import org.apache.fluss.server.metadata.ServerMetadataCache;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.BucketMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.delay.DelayedFetchLog;
import org.apache.fluss.server.replica.delay.DelayedOperationManager;
import org.apache.fluss.server.replica.delay.DelayedTableBucketKey;
import org.apache.fluss.server.replica.delay.DelayedWrite;
import org.apache.fluss.server.utils.FatalErrorHandler;
import org.apache.fluss.server.zk.ZkSequenceIDCounter;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.function.FunctionWithException;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.fluss.server.TabletManagerBase.remoteTabletDir;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;
import static org.apache.fluss.utils.concurrent.LockUtils.inReadLock;
import static org.apache.fluss.utils.concurrent.LockUtils.inWriteLock;

/**
 * Physical data structure that represents a replica of a {@link TableBucket}
 *
 * <p>This class has two functions: one is to perform the operations of making a leader or making a
 * follower on one {@link TableBucket}, and the other is to serve as the entry for {@link LogTablet}
 * or {@link KvTablet} to manipulate the underlying data.
 *
 * <p>For table with pk, it contains a {@link LogTablet} and a {@link KvTablet} if the replica is
 * the leader of the table bucket. For table without pk, it contains only a {@link LogTablet}.
 */
@ThreadSafe
public final class Replica {

    private static final Logger LOG = LoggerFactory.getLogger(Replica.class);

    private final PhysicalTablePath physicalPath;
    private final TableBucket tableBucket;
    private final String remoteDataDir;

    private final LogManager logManager;
    private final LogTablet logTablet;
    @Nullable private final KvReplicaWatermarks kvWatermarks;
    @Nullable private final IndexReplicationManager indexReplicationManager;
    private final AtomicReference<IndexReplicator> indexReplicator = new AtomicReference<>();

    private final long replicaMaxLagTime;
    /** A closeable registry to register all registered {@link Closeable}s. */
    private final CloseableRegistry closeableRegistry;

    private final IntSupplier minInSyncReplicasSupplier;
    private final ServerMetadataCache metadataCache;
    private final FatalErrorHandler fatalErrorHandler;
    private final BucketMetricGroup bucketMetricGroup;

    private final SnapshotContext snapshotContext;
    // null if table without pk
    private final @Nullable KvManager kvManager;

    private final int localTabletServerId;
    private final DelayedOperationManager<DelayedWrite<?>> delayedWriteManager;
    private final DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager;
    /** The manger to manger the isr expand and shrink. */
    private final AdjustIsrManager adjustIsrManager;

    private final SchemaGetter schemaGetter;
    private final @Nullable Integer tableMinInSyncReplicas;
    @Nullable private final IndexReplicationApplier indexReplicationApplier;
    private volatile TableInfo tableInfo;

    // Routing state carried with activation: both values are immutable per bucket, so they are
    // set once and never change. Null until the coordinator notifies them.
    private volatile @Nullable Integer routingBucketCount;
    private volatile @Nullable Long bucketCountEpoch;

    private final boolean historicalPartition;
    // logFormat and arrowCompressionInfo are immutable and used in hot-path, so cache them here.
    private final LogFormat logFormat;
    private final ArrowCompressionInfo arrowCompressionInfo;
    private final AtomicReference<Integer> leaderReplicaIdOpt = new AtomicReference<>();
    private final ReentrantReadWriteLock leaderIsrUpdateLock = new ReentrantReadWriteLock();
    private final Clock clock;
    private final RemoteLogManager remoteLogManager;

    private static final int INIT_KV_TABLET_MAX_RETRY_TIMES = 5;
    /**
     * storing the remote follower replicas' state, used to update leader's highWatermark and
     * replica ISR.
     *
     * <p>followerId -> {@link FollowerReplica}.
     */
    private final Map<Integer, FollowerReplica> followerReplicasMap = new ConcurrentHashMap<>();

    private volatile IsrState isrState =
            new IsrState.CommittedIsrState(Collections.emptyList(), Collections.emptyList());
    private volatile int leaderEpoch = LeaderAndIsr.INITIAL_LEADER_EPOCH - 1;
    private volatile int bucketEpoch = LeaderAndIsr.INITIAL_BUCKET_EPOCH;
    private volatile int coordinatorEpoch = CoordinatorContext.INITIAL_COORDINATOR_EPOCH;

    // null if table without pk or haven't become leader
    private volatile @Nullable KvTablet kvTablet;
    private volatile @Nullable CloseableRegistry closeableRegistryForKv;
    private @Nullable PeriodicSnapshotManager kvSnapshotManager;

    /**
     * Server-wide {@link ScannerManager}. Active sessions for this bucket are closed in {@link
     * #dropKv()} under the {@code leaderIsrUpdateLock} write lock; {@link #openScan} registers
     * under the read lock, so registration cannot race a leadership flip.
     */
    private final ScannerManager scannerManager;

    // ------- metrics
    private Counter isrShrinks;
    private Counter isrExpands;
    private Counter failedIsrUpdates;

    private MetricGroup lakeTieringMetricGroup;

    /** Creates a replica and restores its watermarks from the data directory. */
    Replica(
            File dataDir,
            PhysicalTablePath physicalPath,
            TableBucket tableBucket,
            LogManager logManager,
            @Nullable KvManager kvManager,
            long replicaMaxLagTime,
            IntSupplier minInSyncReplicasSupplier,
            int localTabletServerId,
            ReplicaWatermarkCheckpoints.Reader watermarkReader,
            DelayedOperationManager<DelayedWrite<?>> delayedWriteManager,
            DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager,
            AdjustIsrManager adjustIsrManager,
            SnapshotContext snapshotContext,
            TabletServerMetadataCache metadataCache,
            FatalErrorHandler fatalErrorHandler,
            BucketMetricGroup bucketMetricGroup,
            TableInfo tableInfo,
            String remoteDataDir,
            Clock clock,
            RemoteLogManager remoteLogManager,
            ScannerManager scannerManager,
            @Nullable IndexReplicationManager indexReplicationManager)
            throws Exception {
        this.physicalPath = physicalPath;
        this.tableBucket = tableBucket;
        this.logManager = logManager;
        this.kvManager = kvManager;
        this.metadataCache = metadataCache;
        this.replicaMaxLagTime = replicaMaxLagTime;
        this.minInSyncReplicasSupplier = minInSyncReplicasSupplier;
        this.localTabletServerId = localTabletServerId;
        this.delayedWriteManager = delayedWriteManager;
        this.delayedFetchLogManager = delayedFetchLogManager;
        this.adjustIsrManager = adjustIsrManager;
        this.fatalErrorHandler = fatalErrorHandler;
        this.bucketMetricGroup = bucketMetricGroup;
        this.schemaGetter =
                tableInfo.isIndexTable()
                        ? new FixedSchemaGetter(tableInfo.getSchemaId(), tableInfo.getSchema())
                        : metadataCache.subscribeWithInitialSchema(
                                physicalPath.getTablePath(),
                                tableInfo.getTableId(),
                                tableInfo.getSchemaId(),
                                tableInfo.getSchema());
        this.tableInfo = tableInfo;
        if (tableInfo.isIndexTable()) {
            IndexTableInfo indexInfo = (IndexTableInfo) tableInfo;
            indexReplicationApplier =
                    new IndexReplicationApplier(
                            indexInfo,
                            () -> metadataCache.getPartitionTombstone(indexInfo.getMainTableId()));
        } else {
            indexReplicationApplier = null;
        }
        TableConfig tableConfig = tableInfo.getTableConfig();
        this.tableMinInSyncReplicas = tableConfig.getMinInSyncReplicas().orElse(null);
        String partitionName = physicalPath.getPartitionName();
        this.historicalPartition = HISTORICAL_PARTITION_VALUE.equals(partitionName);
        this.logFormat = tableConfig.getLogFormat();
        this.arrowCompressionInfo = tableConfig.getArrowCompressionInfo();
        this.snapshotContext = snapshotContext;
        // create a closeable registry for the replica
        this.closeableRegistry = new CloseableRegistry();

        this.logTablet = createLog(dataDir, watermarkReader);
        this.kvWatermarks =
                isKvTable()
                        ? new KvReplicaWatermarks(logTablet, tableInfo.getSchema(), watermarkReader)
                        : null;
        this.indexReplicationManager = indexReplicationManager;
        this.remoteDataDir = remoteDataDir;
        this.clock = clock;
        this.remoteLogManager = remoteLogManager;
        this.scannerManager = checkNotNull(scannerManager, "scannerManager");
        registerMetrics();
    }

    private void registerMetrics() {
        if (tableInfo.hasDedupKeys()) {
            tableMetrics().registerDedupMetrics();
        }

        // get root metric in the reference: bucket -> table -> tabletServer
        TabletServerMetricGroup serverMetrics =
                bucketMetricGroup.getTableMetricGroup().getServerMetricGroup();
        isrExpands = serverMetrics.isrExpands();
        isrShrinks = serverMetrics.isrShrinks();
        failedIsrUpdates = serverMetrics.failedIsrUpdates();

        // physical storage metrics.
        MetricGroup physicalStorageMetrics = bucketMetricGroup.addGroup("physicalStorage");
        physicalStorageMetrics.gauge(
                MetricNames.BUCKET_PHYSICAL_STORAGE_LOCAL_LOG_SIZE, logTablet::logSize);

        // logical storage metrics.
        MetricGroup logicalStorageMetrics = bucketMetricGroup.addGroup("logicalStorage");
        logicalStorageMetrics.gauge(
                MetricNames.LOCAL_STORAGE_LOG_SIZE, this::logicalStorageLogSize);
        logicalStorageMetrics.gauge(MetricNames.LOCAL_STORAGE_KV_SIZE, this::logicalStorageKvSize);
    }

    public long logicalStorageLogSize() {
        if (isLeader()) {
            return logTablet.logicalStorageSize();
        } else {
            // follower doesn't need to report the logical storage size.
            return 0L;
        }
    }

    public long logicalStorageKvSize() {
        if (isLeader() && isKvTable()) {
            if (isHistoricalPartition()) {
                // Historical KV tablets do not create snapshots, so use live SST files to account
                // for their local state instead.
                KvTablet currentKvTablet = kvTablet;
                return currentKvTablet == null ? 0L : currentKvTablet.liveSstFilesSize();
            }
            checkNotNull(kvSnapshotManager, "kvSnapshotManager is null");
            return kvSnapshotManager.getSnapshotSize();
        } else {
            // follower doesn't need to report the logical storage size.
            return 0L;
        }
    }

    public boolean isKvTable() {
        return kvManager != null;
    }

    /** Returns whether this replica belongs to a main table with secondary indexes. */
    public boolean hasIndexes() {
        return !tableInfo.getSchema().getIndexes().isEmpty();
    }

    /**
     * Returns the exclusive end of the source prefix acknowledged by every secondary index,
     * including ASYNC indexes, or -1 for unindexed tables.
     */
    public long getAllIndexAckedOffset() {
        return kvWatermarks == null ? -1L : kvWatermarks.allIndexAckedOffset();
    }

    /**
     * Applies fetch or snapshot notification watermarks. Indexed tables ignore snapshot-only
     * boundaries when the all-index acknowledgement is absent (-1).
     */
    public void updateFollowerWatermarks(long minRetainOffset, long allIndexAckedOffset) {
        if (kvWatermarks != null && minRetainOffset >= 0) {
            kvWatermarks.onFollowerWatermarks(minRetainOffset, allIndexAckedOffset);
        }
    }

    /** Advances index progress without releasing WAL still required for snapshot recovery. */
    @VisibleForTesting
    public void updateAllIndexAckedOffset(long acknowledgedOffset) {
        updateIndexProgress(acknowledgedOffset, acknowledgedOffset);
    }

    void updateIndexProgress(long syncAckedOffset, long allAckedOffset) {
        if (kvWatermarks.onIndexAcked(syncAckedOffset, allAckedOffset)) {
            DelayedTableBucketKey key = new DelayedTableBucketKey(tableBucket);
            delayedWriteManager.checkAndCompleteAsync(key);
            delayedFetchLogManager.checkAndCompleteAsync(key);
        }
    }

    /** Returns whether writes must wait for synchronous index replication. */
    public boolean hasSyncIndexes() {
        return kvWatermarks != null && kvWatermarks.hasSyncIndex();
    }

    /**
     * Checks the requested replica acknowledgements, the deletion vectors and the synchronous index
     * boundary.
     */
    public Tuple2<Boolean, Errors> checkWriteAcknowledged(long requiredOffset, int requiredAcks) {
        if (!isLeader()) {
            return Tuple2.of(false, Errors.NOT_LEADER_OR_FOLLOWER);
        }
        if (requiredAcks == -1) {
            Tuple2<Boolean, Errors> replicaAck = checkEnoughReplicasReachOffset(requiredOffset);
            if (replicaAck.f1 != Errors.NONE || !replicaAck.f0) {
                return replicaAck;
            }
            if (isKvTable()) {
                KvTablet currentKv = kvTablet;
                if (currentKv == null) {
                    // dropped since the leader check
                    return Tuple2.of(false, Errors.NOT_LEADER_OR_FOLLOWER);
                }
                DeletionVectorManager deletionVectorManager = currentKv.getDeletionVectorManager();
                if (deletionVectorManager != null
                        && !deletionVectorManager.canAcknowledge(requiredOffset)) {
                    return Tuple2.of(false, Errors.NONE);
                }
            }
        }
        if (kvWatermarks == null) {
            return Tuple2.of(true, Errors.NONE);
        }
        switch (kvWatermarks.checkSyncAck(requiredOffset)) {
            case NO_SYNC_INDEX:
            case ACKNOWLEDGED:
                return Tuple2.of(true, Errors.NONE);
            case PENDING:
                return Tuple2.of(false, Errors.NONE);
            case DEMOTED:
                return Tuple2.of(false, Errors.NOT_LEADER_OR_FOLLOWER);
            default:
                throw new IllegalStateException("Unknown synchronous index acknowledgement state");
        }
    }

    /** Returns the synchronous leader boundary, or -1 when not applicable. */
    public long getSyncIndexAckedOffset() {
        long offset = kvWatermarks == null ? -1L : kvWatermarks.syncIndexAckedOffset();
        return offset >= 0 && isLeader() ? Math.min(logTablet.getHighWatermark(), offset) : -1L;
    }

    private boolean isIndexReplicationEnabled() {
        return hasIndexes() && indexReplicationManager != null;
    }

    void logIfIndexReplicationStalled() {
        IndexReplicator replicator = indexReplicator.get();
        if (replicator != null) {
            replicator.logIfStalled();
        }
    }

    void stopIndexReplication() {
        IndexReplicator replicator = indexReplicator.getAndSet(null);
        if (replicator != null) {
            replicator.close();
        }
    }

    public ArrowCompressionInfo getArrowCompressionInfo() {
        return arrowCompressionInfo;
    }

    public int getLeaderEpoch() {
        return leaderEpoch;
    }

    public int getCoordinatorEpoch() {
        return coordinatorEpoch;
    }

    public TableInfo getTableInfo() {
        return tableInfo;
    }

    private TableConfig getTableConfig() {
        return tableInfo.getTableConfig();
    }

    public @Nullable Integer getLeaderId() {
        return leaderReplicaIdOpt.get();
    }

    public LogTablet getLogTablet() {
        return logTablet;
    }

    public long getLocalLogEndOffset() {
        return logTablet.localLogEndOffset();
    }

    public long getLakeLogEndOffset() {
        return logTablet.getLakeLogEndOffset();
    }

    public boolean isDataLakeEnabled() {
        return getTableConfig().isDataLakeEnabled();
    }

    public long getLocalLogStartOffset() {
        return logTablet.localLogStartOffset();
    }

    public long getLogStartOffset() {
        return logTablet.logStartOffset();
    }

    public long getLogHighWatermark() {
        return logTablet.getHighWatermark();
    }

    public TableBucket getTableBucket() {
        return tableBucket;
    }

    public int writerIdCount() {
        return logTablet.getWriterIdCount();
    }

    public Path getTabletParentDir() {
        return logManager.getTabletParentDir(logTablet.getDataDir(), physicalPath, tableBucket);
    }

    public @Nullable KvTablet getKvTablet() {
        return kvTablet;
    }

    SchemaGetter schemaGetter() {
        return schemaGetter;
    }

    /** Returns the latest schema used by historical partition operations. */
    public SchemaInfo getLatestSchemaInfo() {
        return schemaGetter.getLatestSchemaInfo();
    }

    boolean isHistoricalPartition() {
        return historicalPartition;
    }

    public TablePath getTablePath() {
        return physicalPath.getTablePath();
    }

    public PhysicalTablePath getPhysicalTablePath() {
        return physicalPath;
    }

    public boolean isAtMinIsr() {
        return isLeader() && isrState.isr().size() == getMinInSyncReplicas();
    }

    public BucketMetricGroup bucketMetrics() {
        return bucketMetricGroup;
    }

    public TableMetricGroup tableMetrics() {
        return bucketMetricGroup.getTableMetricGroup();
    }

    public LogFormat getLogFormat() {
        return logFormat;
    }

    /**
     * Adopts the routing state carried by the notification. Both values are immutable per bucket,
     * so unset fields never overwrite known ones.
     */
    public void updateRoutingState(NotifyLeaderAndIsrData data) {
        if (data.getBucketCount() != null) {
            this.routingBucketCount = data.getBucketCount();
        }
        if (data.getBucketCountEpoch() != null) {
            this.bucketCountEpoch = data.getBucketCountEpoch();
        }
    }

    /** The actual bucket count of the owning table/partition, or null if not yet notified. */
    public @Nullable Integer getRoutingBucketCount() {
        return routingBucketCount;
    }

    /** The bucket layout epoch of the owning table, or null if not yet notified. */
    public @Nullable Long getBucketCountEpoch() {
        return bucketCountEpoch;
    }

    public String getRemoteDataDir() {
        return remoteDataDir;
    }

    /** Returns the remote directory assigned to this replica's log tablet. */
    public FsPath getRemoteLogTabletDir() {
        return remoteTabletDir(
                TabletType.LOG, getRemoteDataDir(), tableInfo, physicalPath, tableBucket);
    }

    boolean requiresLeaderActivation(int requestLeaderEpoch) {
        return requestLeaderEpoch > leaderEpoch
                || (requestLeaderEpoch == leaderEpoch
                        && isKvTable()
                        && leaderReplicaIdOpt.get() == null);
    }

    @VisibleForTesting
    public void makeLeader(NotifyLeaderAndIsrData data) throws IOException {
        makeLeader(data, Collections.emptyMap());
    }

    void makeLeader(NotifyLeaderAndIsrData data, Map<String, IndexTableInfo> indexTables)
            throws IOException {
        boolean leaderHWIncremented =
                inWriteLock(
                        leaderIsrUpdateLock,
                        () -> {
                            int requestBucketEpoch = data.getBucketEpoch();
                            validateBucketEpoch(requestBucketEpoch);

                            int requestLeaderEpoch = data.getLeaderEpoch();
                            boolean activate = requiresLeaderActivation(requestLeaderEpoch);
                            if (activate
                                    && isIndexReplicationEnabled()
                                    && indexTables.size()
                                            != tableInfo.getSchema().getIndexes().size()) {
                                // Fence the old leader but allow another activation at this epoch.
                                leaderReplicaIdOpt.set(null);
                                remoteLogManager.stopLogTiering(this);
                                clearAssignmentAndIsr();
                                leaderEpoch = requestLeaderEpoch;
                                bucketEpoch = requestBucketEpoch;
                                dropKvAndCloseLakeTieringMetrics();
                                throw new LeaderNotAvailableException(
                                        "Missing index registrations for " + tableBucket);
                            }
                            // Select the recovery snapshot before changing role state or dropping
                            // KV.
                            KvRecovery recovery =
                                    activate && isKvTable() ? prepareKvRecovery() : null;

                            coordinatorEpoch = data.getCoordinatorEpoch();
                            updateRoutingState(data);

                            long currentTimeMs = clock.milliseconds();
                            // Updating the assignment and ISR state is safe if the bucket epoch is
                            // larger or equal to the current bucket epoch.
                            updateAssignmentAndIsr(
                                    data.getReplicas(), data.getIsr(), data.getStandbyReplicas());

                            if (activate) {
                                boolean isNewLeader = !isLeader();
                                if (recovery != null) {
                                    // Leave a failed KV activation retryable at the published
                                    // epoch.
                                    leaderReplicaIdOpt.set(null);
                                }
                                leaderEpoch = requestLeaderEpoch;
                                onBecomeNewLeader(recovery, indexTables);
                                leaderReplicaIdOpt.set(localTabletServerId);
                                // onBecomeNewLeader may recover a KV snapshot, so start the ISR lag
                                // grace period after it completes.
                                currentTimeMs = clock.milliseconds();
                                long leaderEndOffset = logTablet.localLogEndOffset();
                                for (FollowerReplica followerReplica :
                                        followerReplicasMap.values()) {
                                    followerReplica.resetFollowerReplicaState(
                                            currentTimeMs,
                                            leaderEndOffset,
                                            isNewLeader,
                                            data.getIsr()
                                                    .contains(followerReplica.getFollowerId()));
                                }
                                LOG.info(
                                        "TabletServer {} becomes leader for bucket {}",
                                        localTabletServerId,
                                        tableBucket);
                            } else if (requestLeaderEpoch == leaderEpoch) {
                                LOG.info(
                                        "Skipped the become-leader state change for bucket {} since "
                                                + "it's already the leader with leader epoch {}",
                                        tableBucket,
                                        leaderEpoch);
                            } else {
                                String errorMessage =
                                        String.format(
                                                "the leader epoch %s in notify leader and isr data is smaller than the "
                                                        + "current leader epoch %s for table bucket %s",
                                                requestLeaderEpoch, leaderEpoch, tableBucket);
                                LOG.warn(
                                        "Ignore make leader for bucket {} because {}",
                                        tableBucket,
                                        errorMessage);
                                throw new FencedLeaderEpochException(errorMessage);
                            }

                            bucketEpoch = requestBucketEpoch;

                            // We may need to increment high watermark since ISR could be down to 1.
                            return maybeIncrementLeaderHW(logTablet, currentTimeMs);
                        });

        // Some delayed operations may be unblocked after HW changed.
        if (leaderHWIncremented) {
            tryCompleteDelayedOperations();
        }
    }

    public boolean makeFollower(NotifyLeaderAndIsrData data) {
        return inWriteLock(
                leaderIsrUpdateLock,
                () -> {
                    int requestBucketEpoch = data.getBucketEpoch();
                    validateBucketEpoch(requestBucketEpoch);

                    coordinatorEpoch = data.getCoordinatorEpoch();
                    updateRoutingState(data);

                    clearAssignmentAndIsr();

                    int requestLeaderEpoch = data.getLeaderEpoch();
                    boolean isNewLeaderEpoch = requestLeaderEpoch > leaderEpoch;
                    if (isNewLeaderEpoch) {
                        LOG.info(
                                "Follower {} starts at leader epoch {} from end offset {}",
                                tableBucket,
                                requestLeaderEpoch,
                                logTablet.localLogEndOffset());
                        dropKvAndCloseLakeTieringMetrics();
                    } else if (requestLeaderEpoch == leaderEpoch) {
                        LOG.info(
                                "Skipped the become-follower state change for bucket {} since "
                                        + "it's already the follower with leader epoch {}",
                                tableBucket,
                                leaderEpoch);
                    } else {
                        String errorMessage =
                                String.format(
                                        "the leader epoch %s in notify leader and isr data is smaller than the "
                                                + "current leader epoch %s for table bucket %s",
                                        requestLeaderEpoch, leaderEpoch, tableBucket);
                        LOG.warn(
                                "Ignore make follower for bucket {} because {}",
                                tableBucket,
                                errorMessage);
                        throw new FencedLeaderEpochException(errorMessage);
                    }

                    leaderReplicaIdOpt.set(data.getLeader());
                    leaderEpoch = requestLeaderEpoch;
                    bucketEpoch = data.getBucketEpoch();

                    // We must restart the fetchers when the leader epoch changed regardless of
                    // whether the leader changed as well.
                    return isNewLeaderEpoch;
                });
    }

    /** Delete the replica including drop the kv and log. */
    public void delete() {
        // need to hold the lock to prevent appendLog, putKv from hitting I/O exceptions due
        // to log/kv being deleted
        inWriteLock(
                leaderIsrUpdateLock,
                () -> {
                    if (isKvTable()) {
                        dropKv();
                    }
                    // drop log then
                    logManager.dropLog(tableBucket);
                    // close the closeable registry
                    IOUtils.closeQuietly(schemaGetter::release);
                    IOUtils.closeQuietly(closeableRegistry);
                });
    }

    boolean isSyncRead(FetchParams params) {
        return kvWatermarks != null
                && kvWatermarks.hasSyncIndex()
                && params.isolation() == FetchIsolation.SYNC_INDEX_WATERMARK;
    }

    public long fetchVisibleEndOffset(FetchParams params, long highWatermark) {
        if (!isSyncRead(params)) {
            return highWatermark;
        }
        long end = getSyncIndexAckedOffset();
        if (end < 0) {
            throw new NotLeaderOrFollowerException("SYNC progress unavailable for " + tableBucket);
        }
        return Math.min(end, highWatermark);
    }

    public LogOffsetSnapshot fetchOffsetSnapshot(FetchParams params) throws IOException {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    LogTablet logTablet = localLogOrThrow(params.fetchOnlyLeader());
                    return logTablet.fetchOffsetSnapshot(
                            fetchVisibleEndOffset(params, logTablet.getHighWatermark()));
                });
    }

    // -------------------------------------------------------------------------------------------

    private void onBecomeNewLeader(
            @Nullable KvRecovery recovery, Map<String, IndexTableInfo> indexTables) {
        if (isDataLakeEnabled()) {
            registerLakeTieringMetrics();
        }

        if (isKvTable()) {
            // if it's become new leader, we must
            // first destroy the old kv tablet
            // if exist. Otherwise, it'll use still the old kv tablet which will cause data loss
            dropKv();
            // now, we can create a new kv tablet
            createKv(checkNotNull(recovery), indexTables);
        }

        updateLeaderEndOffsetSnapshot();
    }

    private void registerLakeTieringMetrics() {
        lakeTieringMetricGroup = bucketMetricGroup.addGroup("lakeTiering");
        lakeTieringMetricGroup.gauge(
                MetricNames.LAKE_PENDING_RECORDS,
                () -> {
                    long lakeLogEndOffset = getLakeLogEndOffset();
                    if (lakeLogEndOffset < 0L) {
                        try {
                            return getRowCount();
                        } catch (InvalidTableException e) {
                            // WAL mode or v0.9 old table with no completed tiering:
                            // row count disabled, return -1 to indicate unavailable
                            return -1L;
                        }
                    }
                    return getLogHighWatermark() - lakeLogEndOffset;
                });
        lakeTieringMetricGroup.gauge(
                MetricNames.LOG_LAKE_TIMESTAMP_LAG, logTablet::getTimestampLag);
        lakeTieringMetricGroup.gauge(
                MetricNames.LAKE_PENDING_RECORDS_LAG,
                () -> logTablet.getPendingRecordsLag(clock.milliseconds()));
    }

    private void dropKvAndCloseLakeTieringMetrics() {
        if (isKvTable()) {
            dropKv();
        }

        if (lakeTieringMetricGroup != null) {
            lakeTieringMetricGroup.close();
        }
    }

    @VisibleForTesting
    public void updateLeaderEndOffsetSnapshot() {
        logTablet.updateLeaderEndOffsetSnapshot();
    }

    /** Updates the table metadata snapshot used by this replica. */
    public void updateTableInfo(TableInfo tableInfo) {
        TableInfo newTableInfo = checkNotNull(tableInfo, "tableInfo");
        if (newTableInfo.getSchemaId() < this.tableInfo.getSchemaId()) {
            return;
        }
        Tuple2<TableInfo, Boolean> change =
                inWriteLock(
                        leaderIsrUpdateLock,
                        () -> {
                            TableInfo oldTableInfo = this.tableInfo;
                            if (newTableInfo.getSchemaId() < oldTableInfo.getSchemaId()) {
                                return null;
                            }
                            List<Schema.Index> oldIndexes = oldTableInfo.getSchema().getIndexes();
                            List<Schema.Index> newIndexes = newTableInfo.getSchema().getIndexes();
                            boolean indexesChanged = !oldIndexes.equals(newIndexes);
                            if (indexesChanged) {
                                checkState(
                                        oldIndexes.containsAll(newIndexes),
                                        "Online index addition or modification is not supported for %s.",
                                        tableBucket);
                            }

                            boolean wasDataLakeEnabled = isDataLakeEnabled();
                            this.tableInfo = newTableInfo;
                            logTablet.applyTableConfig(newTableInfo.getTableConfig());

                            boolean wake = false;
                            if (indexesChanged) {
                                Set<String> newNames =
                                        newIndexes.stream()
                                                .map(Schema.Index::getIndexName)
                                                .collect(Collectors.toSet());
                                IndexReplicator.IndexProgress progress = null;
                                IndexReplicator replicator = indexReplicator.get();
                                if (newNames.isEmpty()) {
                                    stopIndexReplication();
                                } else if (replicator != null) {
                                    progress = replicator.retainIndexes(newNames);
                                }
                                if (kvWatermarks != null) {
                                    wake =
                                            kvWatermarks.onIndexesChanged(
                                                    newTableInfo.getSchema(),
                                                    progress == null
                                                            ? -1L
                                                            : progress.syncAckedOffset(),
                                                    progress == null
                                                            ? -1L
                                                            : progress.allAckedOffset());
                                }
                            }

                            boolean isDataLakeEnabled = isDataLakeEnabled();
                            if (isLeader() && wasDataLakeEnabled != isDataLakeEnabled) {
                                if (isDataLakeEnabled) {
                                    registerLakeTieringMetrics();
                                } else if (lakeTieringMetricGroup != null) {
                                    lakeTieringMetricGroup.close();
                                    lakeTieringMetricGroup = null;
                                }
                            }

                            return Tuple2.of(oldTableInfo, wake);
                        });
        if (change != null) {
            if (change.f1) {
                tryCompleteDelayedOperations();
            }
            logTableConfigChanges(change.f0, newTableInfo);
        }
    }

    private void logTableConfigChanges(TableInfo oldTableInfo, TableInfo newTableInfo) {
        Map<String, String> oldProperties = oldTableInfo.getProperties().toMap();
        Map<String, String> newProperties = newTableInfo.getProperties().toMap();
        Set<String> configKeys = new HashSet<>(oldProperties.keySet());
        configKeys.addAll(newProperties.keySet());

        for (String configKey : configKeys) {
            String oldValue = oldProperties.get(configKey);
            String newValue = newProperties.get(configKey);
            if (!Objects.equals(oldValue, newValue)) {
                LOG.info(
                        "Table config {} for bucket {} of table {} changed from {} to {}.",
                        configKey,
                        tableBucket,
                        physicalPath,
                        ConfigurationUtils.hideSensitiveValue(configKey, oldValue),
                        ConfigurationUtils.hideSensitiveValue(configKey, newValue));
            }
        }
    }

    private void createKv(KvRecovery recovery, Map<String, IndexTableInfo> indexTables) {
        try {
            // create a closeable registry for the closable related to kv
            closeableRegistryForKv = new CloseableRegistry();
            // resister the closeable registry for kv
            closeableRegistry.registerCloseable(closeableRegistryForKv);
        } catch (IOException e) {
            LOG.warn(
                    "Fail to registry closeable registry for kv for bucket {}, it may cause resource leak.",
                    tableBucket,
                    e);
        }

        long restoreStartOffset = 0L;
        Exception lastError = null;
        for (int i = 1; i <= INIT_KV_TABLET_MAX_RETRY_TIMES; i++) {
            try {
                if (i > 1) {
                    recovery = prepareKvRecovery();
                }
                restoreStartOffset = initKvTablet(recovery);
                lastError = null;
                break;
            } catch (Exception e) {
                lastError = e;
                if (kvTablet != null) {
                    try {
                        checkNotNull(kvManager).dropKv(tableBucket);
                        kvTablet = null;
                    } catch (Exception cleanupError) {
                        e.addSuppressed(cleanupError);
                        break;
                    }
                }
                LOG.warn(
                        "Failed to init kv tablet for bucket {} on attempt {}/{}.",
                        tableBucket,
                        i,
                        INIT_KV_TABLET_MAX_RETRY_TIMES,
                        e);
            }
        }
        if (lastError != null) {
            cleanupFailedKvInitialization(lastError);
            throw new KvStorageException(
                    String.format(
                            "Failed to create KV tablet for bucket %s after %s attempts.",
                            tableBucket, INIT_KV_TABLET_MAX_RETRY_TIMES),
                    lastError);
        }
        try {
            long syncOffset =
                    kvWatermarks.hasSyncIndex()
                            ? KvReplicaWatermarks.resolveSyncSnapshotOffset(
                                    snapshotContext.getZooKeeperClient(), tableBucket)
                            : -1L;
            kvWatermarks.onLeaderActivated(restoreStartOffset, syncOffset);
            if (isIndexReplicationEnabled()) {
                stopIndexReplication();
                IndexReplicator replicator =
                        indexReplicationManager.startReplication(
                                tableInfo,
                                logTablet,
                                schemaGetter,
                                getAllIndexAckedOffset(),
                                indexTables,
                                this::updateIndexProgress,
                                bucketMetricGroup.getTableMetricGroup());
                indexReplicator.set(replicator);
            }
        } catch (RuntimeException e) {
            cleanupFailedKvInitialization(e);
            throw e;
        }
        if (!isHistoricalPartition()) {
            startPeriodicKvSnapshot(recovery.snapshot.orElse(null));
        }
    }

    private void cleanupFailedKvInitialization(Exception error) {
        try {
            dropKv();
        } catch (Exception cleanupError) {
            error.addSuppressed(cleanupError);
        }
    }

    private void dropKv() {
        stopIndexReplication();
        kvWatermarks.onDemoted();
        // Release scanner leases first; otherwise resourceGuard.close() inside kvTablet.close()
        // blocks waiting for them. Runs under leaderIsrUpdateLock(W), so no concurrent register.
        scannerManager.closeScannersForBucket(tableBucket);

        if (closeableRegistry.unregisterCloseable(closeableRegistryForKv)) {
            IOUtils.closeQuietly(closeableRegistryForKv);
        }
        if (kvTablet != null) {
            bucketMetricGroup.unregisterRocksDBStatistics();

            checkNotNull(kvManager);
            kvManager.dropKv(tableBucket);
            kvTablet = null;
        }
    }

    private void mayFlushKv(long newHighWatermark) {
        KvTablet kvTablet = this.kvTablet;
        if (kvTablet != null) {
            kvTablet.requestFlush(newHighWatermark, fatalErrorHandler);
        }
    }

    private void onKvFlushComplete() {
        boolean leaderHWIncremented =
                inWriteLock(
                        leaderIsrUpdateLock,
                        () -> {
                            if (!isLeader()) {
                                return false;
                            }
                            try {
                                return maybeIncrementLeaderHW(logTablet, clock.milliseconds());
                            } catch (IOException e) {
                                fatalErrorHandler.onFatalError(e);
                                return false;
                            }
                        });
        if (leaderHWIncremented) {
            tryCompleteDelayedOperations();
        }
    }

    /**
     * Initializes the KV tablet from the available snapshot and WAL.
     *
     * @return the offset from which WAL replay started
     */
    private long initKvTablet(KvRecovery recovery) {
        checkNotNull(kvManager);
        long startTime = clock.milliseconds();
        LOG.info("Start to init kv tablet for {} of table {}.", tableBucket, physicalPath);
        long restoreStartOffset = isHistoricalPartition() ? historicalRecoveryStartOffset() : 0;
        try {
            File tabletDir =
                    kvManager.createTabletDir(logTablet.getDataDir(), physicalPath, tableBucket);
            if (recovery.snapshot.isPresent()) {
                downloadKvSnapshots(recovery.snapshot.get(), tabletDir.toPath());
            }

            // A registration may have changed during the download or since the previous attempt.
            TableInfo recoveryTableInfo =
                    ReplicaTableInfoLoader.loadRecoveryTableInfo(
                            snapshotContext.getZooKeeperClient(),
                            getTablePath(),
                            tableBucket,
                            tableInfo);
            TableConfig tableConfig = recoveryTableInfo.getTableConfig();
            KvValueTagSpec valueTagSpec = null;
            if (recoveryTableInfo instanceof IndexTableInfo
                    && KvValueLayout.fromTableConfig(tableConfig).hasValueTag()) {
                IndexTableInfo index = (IndexTableInfo) recoveryTableInfo;
                valueTagSpec =
                        KvValueTagSpec.forPartitionedIndex(
                                index,
                                () -> metadataCache.getPartitionTombstone(index.getMainTableId()));
            }

            Long rowCount;
            AutoIncIDRange autoIncIDRange;
            if (recovery.snapshot.isPresent()) {
                CompletedSnapshot completedSnapshot = recovery.snapshot.get();
                kvTablet =
                        kvManager.loadKv(
                                tabletDir,
                                recoveryTableInfo,
                                schemaGetter,
                                this::onKvFlushComplete,
                                valueTagSpec);

                checkNotNull(kvTablet, "kv tablet should not be null.");
                restoreStartOffset = completedSnapshot.getLogOffset();
                if (recovery.initializeLocalLog) {
                    logManager.initializeEmptyLocalTail(tableBucket, restoreStartOffset);
                }
                rowCount =
                        supportsExactRowCount(tableConfig) ? completedSnapshot.getRowCount() : null;
                // currently, we only support one auto-increment column.
                autoIncIDRange = completedSnapshot.getFirstAutoIncIDRange();
            } else {
                LOG.info(
                        "No snapshot found for {} of {}, restore from log.",
                        tableBucket,
                        physicalPath);

                kvTablet =
                        kvManager.getOrCreateKv(
                                physicalPath,
                                tableBucket,
                                logTablet,
                                recoveryTableInfo,
                                schemaGetter,
                                this::onKvFlushComplete,
                                valueTagSpec);

                rowCount =
                        !isHistoricalPartition() && supportsExactRowCount(tableConfig) ? 0L : null;
                // TODO: it is possible that this is a recovered kv tablet without kv snapshot but
                //  with changelogs, in this case, the kv tablet should also have the
                //  autoIncIDRange, we may need to get it from the changelog in the future.
                //  but currently, we set it to null for simplification, as the auto-inc id
                //  will be fetched from zk if not exist in local.
                autoIncIDRange = null;
            }

            kvWatermarks.publishRecoveryBoundary(restoreStartOffset);
            if (isHistoricalPartition()) {
                checkNotNull(kvTablet, "kv tablet should not be null.")
                        .advanceHistoricalCleanupOffset(restoreStartOffset);
            }
            recoverKvTablet(recoveryTableInfo, restoreStartOffset, rowCount, autoIncIDRange);
            DeletionVectorManager deletionVectorManager = kvTablet.getDeletionVectorManager();
            if (deletionVectorManager != null) {
                deletionVectorManager.setBatchAppliedListener(
                        () ->
                                delayedWriteManager.checkAndCompleteAsync(
                                        new DelayedTableBucketKey(tableBucket)));
                // a retried write is acknowledged even if the high watermark never advances again
                deletionVectorManager.requestApplyCommittedDeletes();
            }
        } catch (Exception e) {
            throw new KvStorageException(
                    String.format(
                            "Fail to init kv tablet for %s of table %s.",
                            tableBucket, physicalPath),
                    e);
        }
        long endTime = clock.milliseconds();
        LOG.info(
                "Init kv tablet for {} of {} finish, cost {} ms.",
                physicalPath,
                tableBucket,
                endTime - startTime);

        if (kvTablet != null) {
            // Register RocksDB statistics now that the kv tablet is fully initialized.
            if (kvTablet.getRocksDBStatistics() != null) {
                bucketMetricGroup.registerRocksDBStatistics(kvTablet.getRocksDBStatistics());
            }
        }

        return restoreStartOffset;
    }

    private void downloadKvSnapshots(CompletedSnapshot completedSnapshot, Path kvTabletDir)
            throws IOException {
        Path kvDbPath = kvTabletDir.resolve(RocksDBKvBuilder.DB_INSTANCE_DIR_STRING);
        KvSnapshotDownloadSpec downloadSpec =
                new KvSnapshotDownloadSpec(completedSnapshot.getKvSnapshotHandle(), kvDbPath);
        long start = clock.milliseconds();
        LOG.info("Start to download kv snapshot {} to directory {}.", completedSnapshot, kvDbPath);
        KvSnapshotDataDownloader kvSnapshotDataDownloader =
                snapshotContext.getSnapshotDataDownloader();
        try {
            kvSnapshotDataDownloader.transferAllDataToDirectory(downloadSpec, closeableRegistry);
        } catch (Exception e) {
            if (isSnapshotDataNotExists(e, downloadSpec)) {
                try {
                    snapshotContext.handleSnapshotBroken(completedSnapshot);
                } catch (Exception t) {
                    LOG.error("Handle broken snapshot {} failed.", completedSnapshot, t);
                }
            }
            throw new IOException("Fail to download kv snapshot.", e);
        }
        long end = clock.milliseconds();
        LOG.info(
                "Download kv snapshot {} to directory {} finish, cost {} ms.",
                completedSnapshot,
                kvDbPath,
                end - start);
    }

    private static boolean isSnapshotDataNotExists(
            Throwable throwable, KvSnapshotDownloadSpec downloadSpec) {
        if (!CompletedSnapshot.isSnapshotDataNotExists(throwable)) {
            return false;
        }

        List<KvFileHandleAndLocalPath> fileHandles = new ArrayList<>();
        KvSnapshotHandle handle = downloadSpec.getKvSnapshotHandle();
        fileHandles.addAll(handle.getSharedKvFileHandles());
        fileHandles.addAll(handle.getPrivateFileHandles());

        for (KvFileHandleAndLocalPath fileHandle : fileHandles) {
            FsPath filePath = new FsPath(fileHandle.getKvFileHandle().getFilePath());
            if (CompletedSnapshot.isSnapshotDataNotExists(throwable, filePath)) {
                return true;
            }
        }
        return false;
    }

    private KvRecovery prepareKvRecovery() {
        Optional<CompletedSnapshot> snapshot =
                isHistoricalPartition() ? Optional.empty() : getLatestSnapshot(tableBucket);
        boolean initializeLocalLog = false;
        if (snapshot.isPresent() && snapshot.get().getLogOffset() > logTablet.localLogEndOffset()) {
            try {
                if (!snapshotContext
                        .getZooKeeperClient()
                        .getRemoteLogManifestHandle(tableBucket)
                        .isPresent()) {
                    checkState(
                            logTablet.localLogEndOffset() == 0L
                                    && logTablet.getHighWatermark() == 0L,
                            "Local log ends before snapshot offset %s for %s without remote logs.",
                            snapshot.get().getLogOffset(),
                            tableBucket);
                    initializeLocalLog = true;
                }
            } catch (Exception e) {
                throw new KvStorageException(
                        "Failed to prepare snapshot recovery for " + tableBucket + '.', e);
            }
        }
        return new KvRecovery(snapshot, initializeLocalLog);
    }

    /** Snapshot selection and log initialization required for one KV recovery attempt. */
    private static final class KvRecovery {
        private final Optional<CompletedSnapshot> snapshot;
        private final boolean initializeLocalLog;

        private KvRecovery(Optional<CompletedSnapshot> snapshot, boolean initializeLocalLog) {
            this.snapshot = snapshot;
            this.initializeLocalLog = initializeLocalLog;
        }
    }

    private Optional<CompletedSnapshot> getLatestSnapshot(TableBucket tableBucket) {
        try {
            return Optional.ofNullable(
                    snapshotContext.getLatestCompletedSnapshotProvider().apply(tableBucket));
        } catch (Exception e) {
            throw new KvStorageException(
                    "Failed to get the latest completed snapshot for " + tableBucket + '.', e);
        }
    }

    private void recoverKvTablet(
            TableInfo recoveryTableInfo,
            long startRecoverLogOffset,
            @Nullable Long rowCount,
            @Nullable AutoIncIDRange autoIncIDRange) {
        long start = clock.milliseconds();
        checkNotNull(kvTablet, "kv tablet should not be null.");
        try {
            // Temp directory is created lazily on first fetch().
            RemoteLogFetcher remoteLogFetcher =
                    new RemoteLogFetcher(
                            remoteLogManager,
                            tableBucket,
                            logTablet.getLogDir(),
                            snapshotContext.remoteLogPrefetchNumInRecoverKv(),
                            snapshotContext.remoteLogDownloadThreadsInRecoverKv());

            try {
                KvRecoverHelper kvRecoverHelper =
                        new KvRecoverHelper(
                                kvTablet,
                                logTablet,
                                startRecoverLogOffset,
                                rowCount,
                                autoIncIDRange,
                                snapshotContext.maxFetchLogSizeInRecoverKv(),
                                recoveryTableInfo,
                                schemaGetter,
                                remoteLogFetcher,
                                isHistoricalPartition());
                kvRecoverHelper.recover();
            } finally {
                remoteLogFetcher.close();
            }
        } catch (Exception e) {
            throw new KvStorageException(
                    String.format(
                            "Fail to recover kv tablet %s of table %s from log offset.",
                            tableBucket, physicalPath),
                    e);
        }
        long end = clock.milliseconds();
        LOG.info(
                "Recover kv tablet for {} of table {} from log offset {} finish, cost {} ms.",
                tableBucket,
                physicalPath,
                startRecoverLogOffset,
                end - start);
    }

    private long historicalRecoveryStartOffset() {
        long lakeLogEndOffset = logTablet.getLakeLogEndOffset();
        long localLogEndOffset = logTablet.localLogEndOffset();
        long logStartOffset = logTablet.logStartOffset();
        checkState(
                lakeLogEndOffset < 0 || lakeLogEndOffset <= localLogEndOffset,
                "Cannot recover historical KV state: lake log end offset %s is beyond the "
                        + "local log end offset %s.",
                lakeLogEndOffset,
                localLogEndOffset);
        long recoveryStartOffset = lakeLogEndOffset >= 0 ? lakeLogEndOffset : 0L;
        checkState(
                recoveryStartOffset >= logStartOffset,
                "Cannot recover historical KV state: recovery start offset %s is before the "
                        + "available log start offset %s.",
                recoveryStartOffset,
                logStartOffset);
        return recoveryStartOffset;
    }

    private void startPeriodicKvSnapshot(@Nullable CompletedSnapshot completedSnapshot) {
        checkNotNull(kvTablet);
        KvTabletSnapshotTarget kvTabletSnapshotTarget;
        try {
            // get the snapshot reporter to report the completed snapshot
            CompletedKvSnapshotCommitter completedKvSnapshotCommitter =
                    snapshotContext.getCompletedSnapshotReporter();

            // get latest completed snapshot
            ZooKeeperClient zkClient = snapshotContext.getZooKeeperClient();
            RocksIncrementalSnapshot rocksIncrementalSnapshot;
            long lastCompletedSnapshotId = -1;
            long lastCompletedSnapshotLogOffset = 0;
            long snapshotSize = 0L;
            Map<Long, Collection<KvFileHandleAndLocalPath>> uploadedSstFiles = new HashMap<>();
            if (completedSnapshot != null) {
                lastCompletedSnapshotId = completedSnapshot.getSnapshotID();
                lastCompletedSnapshotLogOffset = completedSnapshot.getLogOffset();
                snapshotSize = completedSnapshot.getSnapshotSize();
                uploadedSstFiles.put(
                        completedSnapshot.getSnapshotID(),
                        completedSnapshot.getKvSnapshotHandle().getSharedKvFileHandles());
            }
            rocksIncrementalSnapshot =
                    kvTablet.createIncrementalSnapshot(
                            uploadedSstFiles,
                            snapshotContext.getSnapshotDataUploader(),
                            lastCompletedSnapshotId,
                            tableMetrics().remoteKvCopyBytes());

            // create snapshot ID counter
            SequenceIDCounter snapshotIDCounter =
                    new ZkSequenceIDCounter(
                            zkClient.getCuratorClient(),
                            ZkData.BucketSnapshotSequenceIdZNode.path(tableBucket));

            Supplier<Integer> coordinatorEpochSupplier = () -> coordinatorEpoch;

            FsPath remoteKvTabletDir =
                    remoteTabletDir(
                            TabletType.KV, remoteDataDir, tableInfo, physicalPath, tableBucket);

            kvTabletSnapshotTarget =
                    new KvTabletSnapshotTarget(
                            tableBucket,
                            completedKvSnapshotCommitter,
                            snapshotContext.getZooKeeperClient(),
                            rocksIncrementalSnapshot,
                            remoteKvTabletDir,
                            snapshotContext.getSnapshotFsWriteBufferSize(),
                            snapshotContext.getAsyncOperationsThreadPool(),
                            closeableRegistryForKv,
                            snapshotIDCounter,
                            kvTablet::getTabletState,
                            kvWatermarks::onSnapshotCommitted,
                            this::getSyncIndexAckedOffset,
                            leaderEpoch,
                            coordinatorEpochSupplier,
                            lastCompletedSnapshotLogOffset,
                            snapshotSize);
            this.kvSnapshotManager =
                    PeriodicSnapshotManager.create(
                            tableBucket,
                            kvTabletSnapshotTarget,
                            snapshotContext,
                            kvTablet.getGuardedExecutor());
            kvSnapshotManager.start();
            closeableRegistryForKv.registerCloseable(kvSnapshotManager);
        } catch (Exception e) {
            LOG.error("init kv periodic snapshot for {} failed.", tableBucket, e);
        }
    }

    public long getLatestKvSnapshotSize() {
        if (kvSnapshotManager == null) {
            return 0L;
        } else {
            return kvSnapshotManager.getSnapshotSize();
        }
    }

    public long getLeaderEndOffsetSnapshot() {
        return logTablet.getLeaderEndOffsetSnapshot();
    }

    public LogAppendInfo appendRecordsToLeader(MemoryLogRecords memoryLogRecords, int requiredAcks)
            throws Exception {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        throw new NotLeaderOrFollowerException(
                                String.format(
                                        "Leader not local for bucket %s on tabletServer %d",
                                        tableBucket, localTabletServerId));
                    }
                    TableInfo tableInfo = getTableInfo();
                    if (tableInfo.hasPrimaryKey()) {
                        throw new InvalidPartitionException(
                                "Produce-log request must not target a primary-key table.");
                    }
                    validateInSyncReplicaSize(requiredAcks);

                    LogAppendInfo appendInfo;
                    try {
                        if (tableInfo.hasDedupKeys()) {
                            KvTablet kv =
                                    checkNotNull(kvTablet, "Deduplication tablet is not ready");
                            Integer bucketCount = getRoutingBucketCount();
                            if (bucketCount == null && tableBucket.getPartitionId() != null) {
                                throw new InvalidPartitionException(
                                        "Partition routing metadata is not ready for "
                                                + tableBucket);
                            }
                            appendInfo =
                                    kv.appendDedupLog(
                                            memoryLogRecords,
                                            tableInfo,
                                            bucketCount == null
                                                    ? tableInfo.getNumBuckets()
                                                    : bucketCount,
                                            tableMetrics());
                        } else {
                            appendInfo = logTablet.appendAsLeader(memoryLogRecords);
                        }
                    } catch (IOException e) {
                        LOG.error("Error while appending records to {}", tableBucket, e);
                        fatalErrorHandler.onFatalError(e);
                        throw new LogStorageException(
                                "Error while appending records to " + tableBucket, e);
                    }
                    maybeIncrementLeaderHW(logTablet, clock.milliseconds());

                    return appendInfo;
                });
    }

    public LogAppendInfo appendRecordsToFollower(MemoryLogRecords memoryLogRecords)
            throws Exception {
        return logTablet.appendAsFollower(memoryLogRecords);
    }

    /**
     * Samples the recent backpressure pressure for piggyback on a put response. Also records the
     * value on this bucket's {@link BucketMetricGroup} for table-level aggregation.
     */
    public float samplePressure() {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        return 0f;
                    }
                    KvTablet kv = this.kvTablet;
                    if (kv == null) {
                        return 0f;
                    }
                    float pressure = kv.currentPressure();
                    bucketMetricGroup.recordKvBackpressureLevel(pressure);
                    return pressure;
                });
    }

    public LogAppendInfo putRecordsToLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            int requiredAcks)
            throws Exception {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        throw new NotLeaderOrFollowerException(
                                String.format(
                                        "Leader not local for bucket %s on tabletServer %d",
                                        tableBucket, localTabletServerId));
                    }
                    if (tableInfo.isIndexTable()) {
                        throw new InvalidTableException("PutKv cannot target an index table.");
                    }
                    if (isHistoricalPartition()) {
                        throw new InvalidPartitionException(
                                "Normal write request must not target a historical partition.");
                    }

                    validateInSyncReplicaSize(requiredAcks);
                    KvTablet kv = this.kvTablet;
                    checkNotNull(
                            kv, "KvTablet for the replica to put kv records shouldn't be null.");
                    LogAppendInfo logAppendInfo;
                    try {
                        logAppendInfo = kv.putAsLeader(kvRecords, targetColumns, mergeMode);
                    } catch (IOException e) {
                        LOG.error("Error while putting records to {}", tableBucket, e);
                        fatalErrorHandler.onFatalError(e);
                        throw new KvStorageException(
                                "Error while putting records to " + tableBucket, e);
                    }
                    // we may need to increment high watermark.
                    maybeIncrementLeaderHW(logTablet, clock.milliseconds());
                    return logAppendInfo;
                });
    }

    /** Returns the WAL append information, or null for a skipped window. */
    @Nullable
    public LogAppendInfo putIndexRecordsToLeader(PutIndexDataForBucket data) throws Exception {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        throw new NotLeaderOrFollowerException(
                                String.format(
                                        "Leader not local for bucket %s on tabletServer %d",
                                        tableBucket, localTabletServerId));
                    }
                    if (indexReplicationApplier == null) {
                        throw new InvalidTableException("PutIndex requires an index table.");
                    }
                    validateInSyncReplicaSize(-1 /* all replicas */);
                    KvTablet kv =
                            checkNotNull(
                                    kvTablet, "KvTablet for the index replica shouldn't be null.");
                    LogAppendInfo appendInfo;
                    try {
                        appendInfo = indexReplicationApplier.apply(kv, data);
                    } catch (IOException e) {
                        LOG.error("Error while putting index records to {}", tableBucket, e);
                        fatalErrorHandler.onFatalError(e);
                        throw new KvStorageException(
                                "Error while putting index records to " + tableBucket, e);
                    }
                    if (appendInfo != null) {
                        maybeIncrementLeaderHW(logTablet, clock.milliseconds());
                    }
                    return appendInfo;
                });
    }

    /**
     * Looks up previous values without holding replica or KV locks during lake I/O, then writes the
     * records to the local historical KV state.
     */
    public LogAppendInfo putHistoricalRecordsToLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            String originalPartitionName,
            FunctionWithException<List<byte[]>, List<byte[]>, Exception> lakeLookup,
            int expectedLeaderEpoch,
            int requiredAcks)
            throws Exception {
        LocalValueLookupResult localLookupResult =
                inReadLock(
                        leaderIsrUpdateLock,
                        () -> {
                            validateHistoricalWrite(expectedLeaderEpoch, requiredAcks);
                            KvTablet kv = this.kvTablet;
                            checkNotNull(
                                    kv, "KvTablet for the historical replica shouldn't be null.");
                            return kv.probeLocalPreviousValues(
                                    kvRecords, targetColumns, mergeMode, originalPartitionName);
                        });

        // Both the replica read lock and the KV read lock have been released before lake I/O.
        HistoricalValueLookup historicalValueLookup =
                localLookupResult.createValueLookup(lakeLookup);

        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    validateHistoricalWrite(expectedLeaderEpoch, requiredAcks);
                    KvTablet kv = this.kvTablet;
                    checkNotNull(kv, "KvTablet for the historical replica shouldn't be null.");
                    LogAppendInfo appendInfo =
                            kv.putHistoricalAsLeader(
                                    kvRecords,
                                    targetColumns,
                                    mergeMode,
                                    originalPartitionName,
                                    historicalValueLookup);
                    maybeIncrementLeaderHW(logTablet, clock.milliseconds());
                    return appendInfo;
                });
    }

    /**
     * Updates the historical cleanup offset if it is valid.
     *
     * <p>{@code beforeUpdate} runs after validation and before the new cleanup offset becomes
     * visible to the RocksDB compaction filter.
     */
    public void tryUpdateHistoricalCleanupOffset(long newCleanupOffset, Runnable beforeUpdate) {
        checkNotNull(beforeUpdate, "beforeUpdate must not be null.");
        inWriteLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader() || !historicalPartition) {
                        return;
                    }
                    KvTablet currentKvTablet = kvTablet;
                    if (currentKvTablet == null) {
                        return;
                    }
                    long currentCleanupOffset = currentKvTablet.getHistoricalCleanupOffset();
                    long localLogEndOffset = logTablet.localLogEndOffset();
                    if (newCleanupOffset < currentCleanupOffset
                            || newCleanupOffset > localLogEndOffset) {
                        LOG.warn(
                                "Ignore invalid historical cleanup offset {} for {} with "
                                        + "current cleanup offset {} and local log end "
                                        + "offset {}.",
                                newCleanupOffset,
                                tableBucket,
                                currentCleanupOffset,
                                localLogEndOffset);
                        return;
                    }
                    beforeUpdate.run();
                    currentKvTablet.advanceHistoricalCleanupOffset(newCleanupOffset);
                });
    }

    private void validateHistoricalWrite(int expectedLeaderEpoch, int requiredAcks) {
        if (!isLeader()) {
            throw new NotLeaderOrFollowerException(
                    String.format(
                            "Leader not local for bucket %s on tabletServer %d",
                            tableBucket, localTabletServerId));
        }
        if (!isHistoricalPartition()) {
            throw new InvalidPartitionException(
                    "Historical write request must target a historical partition.");
        }
        if (leaderEpoch != expectedLeaderEpoch) {
            throw new FencedLeaderEpochException(
                    String.format(
                            "Historical write for %s was prepared at leader epoch %s, "
                                    + "but the current leader epoch is %s.",
                            tableBucket, expectedLeaderEpoch, leaderEpoch));
        }
        validateInSyncReplicaSize(requiredAcks);
    }

    /** Looks up keys from the local historical KV state of the leader replica. */
    public List<KvStateLookupResult> lookupHistoricalLocal(
            String originalPartitionName, List<byte[]> keys) throws Exception {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        throw new NotLeaderOrFollowerException(
                                String.format(
                                        "Leader not local for bucket %s on tabletServer %d",
                                        tableBucket, localTabletServerId));
                    }
                    if (!isHistoricalPartition()) {
                        throw new InvalidPartitionException(
                                "Historical lookup request must target a historical partition.");
                    }

                    KvTablet kv = this.kvTablet;
                    checkNotNull(kv, "KvTablet for the historical replica shouldn't be null.");
                    List<KvStateLookupResult> results = new ArrayList<>(keys.size());
                    for (byte[] key : keys) {
                        results.add(kv.lookupHistoricalLocal(originalPartitionName, key));
                    }
                    return results;
                });
    }

    public LogReadInfo fetchRecords(FetchParams fetchParams) throws IOException {
        if (fetchParams.projection() != null && logFormat != LogFormat.ARROW) {
            throw new InvalidColumnProjectionException(
                    String.format(
                            "Table '%s' is not in ARROW log format and doesn't support column projection.",
                            physicalPath));
        }
        if (fetchParams.isFromFollower()) {
            long followerFetchTimeMs = clock.milliseconds();
            LogReadInfo logReadInfo =
                    inReadLock(
                            leaderIsrUpdateLock,
                            () -> {
                                LogTablet localLog = localLogOrThrow(fetchParams.fetchOnlyLeader());
                                return readRecords(fetchParams, localLog);
                            });

            FollowerReplica followerReplica = getFollowerReplicaOrThrown(fetchParams.replicaId());
            updateFollowerFetchState(
                    followerReplica,
                    logReadInfo.getFetchedData().getFetchOffsetMetadata(),
                    followerFetchTimeMs,
                    logReadInfo.getLogEndOffset());
            return logReadInfo;
        } else {
            return inReadLock(
                    leaderIsrUpdateLock,
                    () -> {
                        LogTablet localLog = localLogOrThrow(fetchParams.fetchOnlyLeader());
                        return readRecords(fetchParams, localLog);
                    });
        }
    }

    /**
     * Check and maybe increment the high watermark of the replica (leader). this function can be
     * triggered when:
     *
     * <pre>
     *     1. bucket ISR changed.
     *     2. any follower replica's LEO changed.
     * </pre>
     *
     * <p>The HW is determined by the smallest log end offset among all follower replicas that are
     * in sync. This way, if a replica is considered caught-up, but its log end offset is smaller
     * than HW, we will wait for this replica to catch up to the HW before advancing the HW.
     *
     * <p>Note There is no need to acquire the leaderIsrUpdate lock here since all callers of this
     * private API acquires that lock.
     *
     * @return true if the high watermark is incremented, and false otherwise.
     */
    private boolean maybeIncrementLeaderHW(LogTablet leaderLog, long currentTimeMs)
            throws IOException {
        if (isUnderMinIsr()) {
            LOG.trace(
                    "Not increasing HighWatermark because bucket {} is under min ISR(ISR={})",
                    tableBucket,
                    isrState.isr());
            return false;
        }

        // maybeIncrementLeaderHW is in the hot path, the following code is written to
        // avoid unnecessary collection generation.
        LogOffsetMetadata leaderLogEndOffset = leaderLog.getLocalEndOffsetMetadata();
        LogOffsetMetadata newHighWatermark = leaderLogEndOffset;

        for (FollowerReplica remoteFollowerReplica : followerReplicasMap.values()) {
            // Note here we are using the "maximal", see explanation above.
            FollowerReplica.FollowerReplicaState replicaState =
                    remoteFollowerReplica.stateSnapshot();
            int followerId = remoteFollowerReplica.getFollowerId();
            if (replicaState.getLogEndOffsetMetadata().getMessageOffset()
                            < newHighWatermark.getMessageOffset()
                    && (isrState.maximalIsr().contains(followerId)
                            || shouldWaitForReplicaToJoinIsr(
                                    replicaState, leaderLogEndOffset, currentTimeMs, followerId))) {
                newHighWatermark = replicaState.getLogEndOffsetMetadata();
            }
        }

        KvTablet currentKv = this.kvTablet;
        if (currentKv != null) {
            long flushedOffset = currentKv.getFlushedLogOffset();
            if (flushedOffset < newHighWatermark.getMessageOffset()) {
                // The KV view must be flushed before the log high watermark becomes visible. Kick
                // the asynchronous flush towards the full candidate (the flush runs on the shared
                // KV flush scheduler so this RPC worker does not execute RocksDB writes), and
                // clamp this advance to the already-flushed offset so completed flush work becomes
                // visible immediately instead of waiting for the flush to catch up with an
                // ever-newer candidate.
                mayFlushKv(newHighWatermark.getMessageOffset());
                if (flushedOffset <= leaderLog.getHighWatermark()) {
                    return false;
                }
                // TODO: Under sustained writes, the KV high watermark may frequently advance with
                // message-offset-only metadata. Materializing the missing segment metadata requires
                // log-index and log-file I/O, adding overhead to the high-watermark hot path.
                newHighWatermark = new LogOffsetMetadata(flushedOffset);
            }
        }

        Optional<LogOffsetMetadata> oldWatermark =
                leaderLog.maybeIncrementHighWatermark(newHighWatermark);
        if (oldWatermark.isPresent()) {
            if (currentKv != null) {
                currentKv.onHighWatermarkAdvanced();
            }
            IndexReplicator replicator = indexReplicator.get();
            if (replicator != null) {
                replicator.onHighWatermarkAdvanced();
            }
            LOG.debug(
                    "High watermark update from {} to {} for bucket {}.",
                    oldWatermark.get(),
                    newHighWatermark,
                    tableBucket);
            return true;
        } else {
            return false;
        }
    }

    private boolean shouldWaitForReplicaToJoinIsr(
            FollowerReplica.FollowerReplicaState replicaState,
            LogOffsetMetadata leaderLogEndOffset,
            long currentTimeMs,
            int followerId) {
        return replicaState.isCaughtUp(
                        leaderLogEndOffset.getMessageOffset(), currentTimeMs, replicaMaxLagTime)
                && isReplicaIsrEligible(followerId);
    }

    private void clearAssignmentAndIsr() {
        followerReplicasMap.clear();
        isrState = new IsrState.CommittedIsrState(Collections.emptyList(), Collections.emptyList());
    }

    private void updateAssignmentAndIsr(
            List<Integer> replicas, List<Integer> isr, List<Integer> standbyReplicas) {
        List<Integer> followers =
                replicas.stream()
                        .filter(id -> id != localTabletServerId)
                        .collect(Collectors.toList());
        List<Integer> removedReplicas =
                followerReplicasMap.keySet().stream()
                        .filter(id -> !followers.contains(id))
                        .collect(Collectors.toList());
        // Due to code paths accessing followerReplicasMap without a lock, first add the new
        // replicas and then remove the old ones.
        for (Integer replica : followers) {
            followerReplicasMap.computeIfAbsent(
                    replica, id -> new FollowerReplica(id, tableBucket));
        }
        for (Integer replica : removedReplicas) {
            followerReplicasMap.remove(replica);
        }
        isrState = new IsrState.CommittedIsrState(isr, standbyReplicas);
    }

    private void updateFollowerFetchState(
            FollowerReplica followerReplica,
            LogOffsetMetadata followerFetchOffsetMetadata,
            long followerFetchTimeMs,
            long leaderLogEndOffset)
            throws IOException {
        long prevFollowerEndOffset = followerReplica.stateSnapshot().getLogEndOffset();

        // Apply read lock here to avoid the race between ISR updates and the fetch requests from
        // rebooted follower. It could break the tablet server epoch checks in the ISR expansion.
        inReadLock(
                leaderIsrUpdateLock,
                () ->
                        followerReplica.updateFetchState(
                                followerFetchOffsetMetadata,
                                followerFetchTimeMs,
                                leaderLogEndOffset));

        // Check if this in-sync replica needs to be added to the ISR.
        maybeExpandISr(followerReplica);

        // check if the HW of the replica can now be incremented since the replica may already be in
        // the ISR and its LEO has just incremented
        boolean leaderHWIncremented = false;
        if (prevFollowerEndOffset != followerReplica.stateSnapshot().getLogEndOffset()) {
            leaderHWIncremented = maybeIncrementLeaderHW(logTablet, followerFetchTimeMs);
        }

        if (leaderHWIncremented) {
            tryCompleteDelayedOperations();
        }

        LOG.debug(
                "Recorded replica {} log end offset (LEO) position {} for bucket {}.",
                localTabletServerId,
                followerFetchOffsetMetadata.getMessageOffset(),
                tableBucket);
    }

    private FollowerReplica getFollowerReplicaOrThrown(int followerId) {
        FollowerReplica followerReplica = followerReplicasMap.get(followerId);
        if (followerReplica == null) {
            LOG.debug(
                    "Leader replica {} failed to record follower replica {}'s state for table bucket {}",
                    localTabletServerId,
                    followerId,
                    tableBucket);
            throw new NotLeaderOrFollowerException(
                    String.format(
                            "Replica %d is not recognized as a valid replica of %s",
                            followerId, tableBucket));
        }
        return followerReplica;
    }

    private void validateDataQueryKeys(List<byte[]> keys) {
        if (kvTablet.getKvKeyLayout() == KvKeyLayout.NAMESPACED) {
            for (byte[] key : keys) {
                kvTablet.getKvKeyLayout().validateDataKey(key);
            }
        }
    }

    public List<ByteArraySlice> lookups(List<byte[]> keys) {
        if (!getTableInfo().hasPrimaryKey()) {
            throw new NonPrimaryKeyTableException(
                    "the primary key table not exists for " + tableBucket);
        }
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    try {
                        if (!isLeader()) {
                            throw new NotLeaderOrFollowerException(
                                    String.format(
                                            "Leader not local for bucket %s on tabletServer %d",
                                            tableBucket, localTabletServerId));
                        }
                        checkNotNull(
                                kvTablet, "KvTablet for the replica to get key shouldn't be null.");
                        validateDataQueryKeys(keys);
                        return kvTablet.multiGet(keys);
                    } catch (IOException e) {
                        String errorMsg =
                                String.format(
                                        "Failed to lookup from local kv for table bucket %s, the cause is: %s",
                                        tableBucket, e.getMessage());
                        LOG.error(errorMsg, e);
                        throw new KvStorageException(errorMsg, e);
                    }
                });
    }

    /**
     * Lookups that also see entries still pending in the kv pre-write buffer. Only for internal
     * reads that must observe their own just-written data (e.g. the re-lookup of
     * lookup-with-insert-if-not-exists after an {@code acks = 1} insert, where the asynchronous
     * flush may not have materialized the insert into RocksDB yet). Keys must already satisfy the
     * DATA physical-key contract validated by the external lookup entry point.
     */
    public List<ByteArraySlice> lookupsFromBufferOrKv(List<byte[]> keys) {
        if (!getTableInfo().hasPrimaryKey()) {
            throw new NonPrimaryKeyTableException(
                    "the primary key table not exists for " + tableBucket);
        }
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    try {
                        if (!isLeader()) {
                            throw new NotLeaderOrFollowerException(
                                    String.format(
                                            "Leader not local for bucket %s on tabletServer %d",
                                            tableBucket, localTabletServerId));
                        }
                        checkNotNull(
                                kvTablet, "KvTablet for the replica to get key shouldn't be null.");
                        return kvTablet.multiGetFromBufferOrKv(keys);
                    } catch (IOException e) {
                        String errorMsg =
                                String.format(
                                        "Failed to lookup from local kv for table bucket %s, the cause is: %s",
                                        tableBucket, e.getMessage());
                        LOG.error(errorMsg, e);
                        throw new KvStorageException(errorMsg, e);
                    }
                });
    }

    public List<ByteArraySlice> prefixLookup(byte[] prefixKey) {
        return prefixLookup(prefixKey, 0);
    }

    /** Returns the local prefix matches subject to the candidate limit. */
    public List<ByteArraySlice> prefixLookup(byte[] prefixKey, int maxCandidates) {
        if (!getTableInfo().hasPrimaryKey()) {
            throw new NonPrimaryKeyTableException(
                    "Try to do prefix lookup on a non primary key table: " + getTablePath());
        }

        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    try {
                        if (!isLeader()) {
                            throw new NotLeaderOrFollowerException(
                                    String.format(
                                            "Leader not local for bucket %s on tabletServer %d",
                                            tableBucket, localTabletServerId));
                        }
                        checkNotNull(
                                kvTablet, "KvTablet for the replica to get key shouldn't be null.");
                        kvTablet.getKvKeyLayout().validateDataKey(prefixKey);
                        return kvTablet.prefixLookup(prefixKey, maxCandidates);
                    } catch (IOException e) {
                        String errorMsg =
                                String.format(
                                        "Failed to do prefix lookup from local kv for table bucket %s, the cause is: %s",
                                        tableBucket, e.getMessage());
                        LOG.error(errorMsg, e);
                        throw new KvStorageException(errorMsg, e);
                    }
                });
    }

    /**
     * Returns the deletion vectors of the bucket, see {@link
     * DeletionVectorManager#getDeletionVectors}.
     */
    public BucketDeletionVectors getDeletionVectors(@Nullable Long requestedSnapshotId) {
        if (!getTableConfig().isDeletionVectorsEnabled()) {
            throw new InvalidTableException(
                    String.format("Table %s has no deletion vectors.", getTablePath()));
        }
        DeletionVectorManager deletionVectorManager =
                inReadLock(
                        leaderIsrUpdateLock,
                        () -> {
                            if (!isLeader()) {
                                throw new NotLeaderOrFollowerException(
                                        String.format(
                                                "Leader not local for bucket %s on tabletServer %d",
                                                tableBucket, localTabletServerId));
                            }
                            return checkNotNull(kvTablet).getDeletionVectorManager();
                        });
        return checkNotNull(deletionVectorManager).getDeletionVectors(requestedSnapshotId);
    }

    public DefaultValueRecordBatch limitKvScan(int limit) {
        if (!getTableInfo().hasPrimaryKey()) {
            throw new NonPrimaryKeyTableException(
                    "the primary key table not exists for " + tableBucket);
        }

        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    try {
                        if (!isLeader()) {
                            throw new NotLeaderOrFollowerException(
                                    String.format(
                                            "Leader not local for bucket %s on tabletServer %d",
                                            tableBucket, localTabletServerId));
                        }
                        checkNotNull(
                                kvTablet,
                                "KvTablet for the replica to limit scan shouldn't be null.");
                        List<ByteArraySlice> values = kvTablet.limitScan(limit);
                        DefaultValueRecordBatch.Builder builder = DefaultValueRecordBatch.builder();
                        for (ByteArraySlice value : values) {
                            builder.append(value.array(), value.offset(), value.length());
                        }
                        return builder.build();
                    } catch (IOException e) {
                        String errorMsg =
                                String.format(
                                        "Failed to limit scan from local kv for table bucket %s, the cause is: %s",
                                        tableBucket, e.getMessage());
                        LOG.error(errorMsg, e);
                        throw new KvStorageException(errorMsg, e);
                    }
                });
    }

    /**
     * Opens a new full-scan session against this replica's KV store. The leader check, snapshot
     * open, and {@link ScannerManager#register} all happen under {@code leaderIsrUpdateLock(R)}, so
     * a leadership flip cannot leave a scanner registered for a non-leader bucket.
     *
     * @param limit row-count cap ({@code ≤ 0} means unlimited)
     * @throws NonPrimaryKeyTableException if this replica is not a primary-key table
     * @throws NotLeaderOrFollowerException if this replica is not the leader
     * @throws TooManyScannersException if scanner limits are exceeded
     * @throws IOException if RocksDB is shutting down
     */
    public OpenScanResult openScan(
            ScannerManager scannerManager, String scannerId, long limit, long initialAccessTimeMs)
            throws IOException {
        if (!getTableInfo().hasPrimaryKey()) {
            throw new NonPrimaryKeyTableException(
                    "the primary key table not exists for " + tableBucket);
        }

        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        throw new NotLeaderOrFollowerException(
                                String.format(
                                        "Leader not local for bucket %s on tabletServer %d",
                                        tableBucket, localTabletServerId));
                    }
                    checkNotNull(
                            kvTablet, "KvTablet for the replica to open scan shouldn't be null.");
                    OpenScanResult result =
                            kvTablet.openScan(scannerId, limit, initialAccessTimeMs);
                    ScannerContext context = result.getContext();
                    if (context == null) {
                        return result;
                    }
                    try {
                        scannerManager.register(context);
                    } catch (TooManyScannersException e) {
                        IOUtils.closeQuietly(context);
                        throw e;
                    }
                    return result;
                });
    }

    public LogRecords limitLogScan(int limit) {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    try {
                        if (!isLeader()) {
                            throw new NotLeaderOrFollowerException(
                                    String.format(
                                            "Leader not local for bucket %s on tabletServer %d",
                                            tableBucket, localTabletServerId));
                        }

                        checkNotNull(
                                logTablet,
                                "LogTablet for the replica to limit scan shouldn't be null.");
                        long highWatermark = logTablet.getHighWatermark();
                        // client can only read under high watermark.
                        long readOffset =
                                Math.max(logTablet.logStartOffset(), highWatermark - limit);
                        FetchDataInfo dataInfo =
                                logTablet.read(
                                        readOffset,
                                        Integer.MAX_VALUE,
                                        FetchIsolation.HIGH_WATERMARK,
                                        true,
                                        null,
                                        null);
                        return dataInfo.getRecords();
                    } catch (IOException e) {
                        String errorMsg =
                                String.format(
                                        "Failed to limit scan from local log for table bucket %s, the cause is: %s",
                                        tableBucket, e.getMessage());
                        LOG.error(errorMsg, e);
                        throw new LogStorageException(errorMsg, e);
                    }
                });
    }

    /**
     * Returns a tuple where the first element is a boolean indicating whether enough replicas
     * reached `requiredOffset` and the second element is an error (which would be `Errors.NONE` for
     * no error).
     *
     * <p>Note that this method will only be called if requiredAcks = -1, and we are waiting for all
     * replicas to be fully caught up to the (local) leader's offset corresponding to this
     * produceLog/PutKv request before we acknowledge the request.
     */
    public Tuple2<Boolean, Errors> checkEnoughReplicasReachOffset(long requiredOffset) {
        if (isLeader()) {
            // Keep the current immutable replica list reference.
            List<Integer> curMaximalIsr = isrState.maximalIsr();
            if (LOG.isTraceEnabled()) {
                traceAckInfo(curMaximalIsr, requiredOffset);
            }

            if (logTablet.getHighWatermark() >= requiredOffset) {
                if (getMinInSyncReplicas() <= curMaximalIsr.size()) {
                    return Tuple2.of(true, Errors.NONE);
                } else {
                    return Tuple2.of(true, Errors.NOT_ENOUGH_REPLICAS_AFTER_APPEND_EXCEPTION);
                }
            } else {
                return Tuple2.of(false, Errors.NONE);
            }
        } else {
            return Tuple2.of(false, Errors.NOT_LEADER_OR_FOLLOWER);
        }
    }

    public long getRowCount() {
        if (getTableInfo().hasDedupKeys()) {
            throw new InvalidTableException(
                    "Exact row-count statistics are unavailable for deduplicating log tables.");
        }
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    KvTablet kv = this.kvTablet;
                    if (kv != null) {
                        // return materialized row count for primary key table
                        return kv.getRowCount();
                    } else {
                        // return log row count for non-primary key table
                        return logTablet.getRowCount();
                    }
                });
    }

    private static boolean supportsExactRowCount(TableConfig tableConfig) {
        return tableConfig.getChangelogImage() != ChangelogImage.WAL
                && !tableConfig.hasDedupKeys()
                && !tableConfig.getKvTTL().isPresent();
    }

    public long getOffset(RemoteLogManager remoteLogManager, ListOffsetsParam listOffsetsParam)
            throws IOException {
        return inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    if (!isLeader()) {
                        throw new NotLeaderOrFollowerException(
                                String.format(
                                        "Leader not local for bucket %s on tabletServer %d",
                                        tableBucket, localTabletServerId));
                    }

                    int offsetType = listOffsetsParam.getOffsetType();
                    if (offsetType == ListOffsetsParam.TIMESTAMP_OFFSET_TYPE) {
                        return getOffsetByTimestamp(remoteLogManager, listOffsetsParam);
                    } else if (offsetType == ListOffsetsParam.EARLIEST_OFFSET_TYPE) {
                        if (listOffsetsParam.getFollowerServerId() < 0) {
                            // the request is come from client, return available start offset
                            return logTablet.logStartOffset();
                        } else {
                            return logTablet.localLogStartOffset();
                        }
                    } else if (offsetType == ListOffsetsParam.LATEST_OFFSET_TYPE) {
                        return getLatestOffset(listOffsetsParam.getFollowerServerId());
                    } else if (offsetType == ListOffsetsParam.LEADER_END_OFFSET_SNAPSHOT_TYPE) {
                        return logTablet.getLeaderEndOffsetSnapshot();
                    } else {
                        throw new IllegalArgumentException(
                                "Invalid list offset type: " + offsetType);
                    }
                });
    }

    private long getOffsetByTimestamp(
            RemoteLogManager remoteLogManager, ListOffsetsParam listOffsetsParam)
            throws IOException {
        OptionalLong startTimestampOpt = listOffsetsParam.startTimestamp();
        if (!startTimestampOpt.isPresent()) {
            throw new IllegalArgumentException(
                    "startTimestamp is not present while list offset by timestamp.");
        }

        long fetchTimestamp = startTimestampOpt.getAsLong();
        // 1. If the fetch timestamp is larger than current timestamp, we will throw an
        // invalidTimestamp exception. If the fetch timestamp is larger than the local max timestamp
        // but no larger than current timestamp, we will latest offset.
        long localMaxTimestamp = logTablet.localMaxTimestamp();
        long currentTimestamp = clock.milliseconds();
        if (fetchTimestamp > localMaxTimestamp && fetchTimestamp <= currentTimestamp) {
            return getLatestOffset(listOffsetsParam.getFollowerServerId());
        } else if (fetchTimestamp > currentTimestamp) {
            throw new InvalidTimestampException(
                    String.format(
                            "Get offset error for table bucket %s, "
                                    + "the fetch timestamp %s is larger than the current timestamp %s",
                            tableBucket, fetchTimestamp, currentTimestamp));
        }

        // 2.  we will try to find offset from remote storage.
        long remoteOffset = remoteLogManager.lookupOffsetForTimestamp(tableBucket, fetchTimestamp);
        if (remoteOffset != -1L) {
            return remoteOffset;
        }

        // 2. if not found, we will find offset from local storage.
        return logTablet.lookupOffsetForTimestamp(fetchTimestamp);
    }

    private long getLatestOffset(int followerServerId) {
        // the request is come from client.
        if (followerServerId < 0) {
            return logTablet.getHighWatermark();
        } else {
            return logTablet.localLogEndOffset();
        }
    }

    /**
     * Truncate the local log of this bucket to the specified offset and checkpoint the recovery
     * point to this offset.
     *
     * @param offset offset to be used for truncation.
     */
    public void truncateTo(long offset) throws LogStorageException {
        inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    logManager.truncateTo(tableBucket, offset);
                    if (kvWatermarks != null) {
                        kvWatermarks.onLogTruncated();
                    }
                });
    }

    /** Delete all data in the local log of this bucket and start the log at the new offset. */
    public void truncateFullyAndStartAt(long newOffset) {
        inReadLock(
                leaderIsrUpdateLock,
                () -> {
                    logManager.truncateFullyAndStartAt(tableBucket, newOffset);
                    if (kvWatermarks != null) {
                        kvWatermarks.onLogTruncated();
                    }
                });
    }

    private LogReadInfo readRecords(FetchParams fetchParams, LogTablet logTablet)
            throws IOException {
        // Capture offsets before reading so concurrent appends cannot prevent follower catch-up.
        long initialHighWatermark = logTablet.getHighWatermark();
        long visibleEndOffset = fetchVisibleEndOffset(fetchParams, initialHighWatermark);
        long initialLogEndOffset = logTablet.localLogEndOffset();
        boolean kvFollowerFetch = fetchParams.isFromFollower() && isKvTable();
        long initialMinRetainOffset = kvFollowerFetch ? logTablet.getMinRetainOffset() : -1L;
        long initialAllIndexAckedOffset = kvFollowerFetch ? getAllIndexAckedOffset() : -1L;
        long readOffset =
                fetchParams.fetchOffset() == FetchParams.FETCH_FROM_EARLIEST_OFFSET
                        ? logTablet.logStartOffset()
                        : fetchParams.fetchOffset();

        // todo validate fetched epoch.

        FilterContext filterContext = createFilterContext(fetchParams);

        FetchDataInfo fetchDataInfo;
        try {
            fetchDataInfo =
                    logTablet.read(
                            readOffset,
                            fetchParams.maxFetchBytes(),
                            fetchParams.isolation(),
                            fetchParams.minOneMessage(),
                            fetchParams.projection(),
                            filterContext,
                            visibleEndOffset);
        } finally {
            // Close readContext eagerly — it is only used for statistics extraction during
            // batch filtering and is NOT referenced by the returned FetchDataInfo records.
            if (filterContext != null) {
                IOUtils.closeQuietly(filterContext.getReadContext());
            }
        }
        return new LogReadInfo(
                fetchDataInfo,
                initialHighWatermark,
                initialLogEndOffset,
                initialMinRetainOffset,
                initialAllIndexAckedOffset,
                fetchParams.isolation() == FetchIsolation.SYNC_INDEX_WATERMARK
                        ? visibleEndOffset
                        : null);
    }

    /**
     * Creates a {@link FilterContext} for batch filtering if a filter is configured for this table
     * and the log format supports it. Returns null if no filter is applicable.
     */
    @Nullable
    private FilterContext createFilterContext(FetchParams fetchParams) {
        FilterInfo filterInfo = fetchParams.getFilterInfo(tableBucket.getTableId());
        if (filterInfo == null || logFormat != LogFormat.ARROW) {
            return null;
        }

        LogRecordReadContext readContext = null;
        try {
            int filterSchemaId = filterInfo.getSchemaId();
            if (filterSchemaId < 0) {
                LOG.warn(
                        "Invalid filter schema ID ({}) for {}, falling back to unfiltered read.",
                        filterSchemaId,
                        tableBucket);
                return null;
            }
            Schema filterSchema = schemaGetter.getSchema(filterSchemaId);
            if (filterSchema == null) {
                LOG.warn(
                        "Filter schema not found (schemaId={}) for {}, falling back to unfiltered read.",
                        filterSchemaId,
                        tableBucket);
                return null;
            }
            RowType rowType = filterSchema.getRowType();
            Predicate resolvedFilter =
                    PredicateMessageUtils.toPredicate(filterInfo.getPbPredicate(), rowType);
            if (resolvedFilter != null) {
                readContext =
                        LogRecordReadContext.createArrowReadContext(
                                rowType, filterSchemaId, schemaGetter);
                return new FilterContext(resolvedFilter, readContext, filterSchemaId, schemaGetter);
            }
            return null;
        } catch (Exception e) {
            LOG.warn(
                    "Failed to initialize filter context for {} ({}), "
                            + "falling back to unfiltered read.",
                    tableBucket,
                    e.getClass().getSimpleName(),
                    e);
            IOUtils.closeQuietly(readContext);
            return null;
        }
    }

    private void tryCompleteDelayedOperations() {
        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tableBucket);
        delayedWriteManager.checkAndComplete(delayedTableBucketKey);
        delayedFetchLogManager.checkAndComplete(delayedTableBucketKey);
    }

    private void validateBucketEpoch(int requestBucketEpoch) {
        if (requestBucketEpoch < bucketEpoch) {
            String message =
                    String.format(
                            "Skipped the become-leader state change for %s with a lower bucket epoch %s"
                                    + " since the leader is already at a newer bucket epoch %s",
                            tableBucket, requestBucketEpoch, bucketEpoch);
            LOG.info(message);
            throw new InvalidUpdateVersionException(message);
        }
    }

    /**
     * Check and maybe expand the ISR of this table bucket.
     *
     * <p>A replica will be added to ISR if its LEO >= current hw of this bucket.
     *
     * <p>Technically, a replica shouldn't be in ISR if it hasn't caught up for longer that {@link
     * ConfigOptions#LOG_REPLICA_MAX_LAG_TIME}, even if its log end offset is >= HW. However, to be
     * consistent with how the follower determines whether a replica is in-sync, we only check HW.
     *
     * <p>This function can be triggered when a replica's LEO has incremented.
     */
    private void maybeExpandISr(FollowerReplica followerReplica) {
        boolean needsIsrUpdate =
                inReadLock(
                        leaderIsrUpdateLock,
                        () -> !isrState.isInflight() && needsExpandIsr(followerReplica));

        if (needsIsrUpdate) {
            Optional<IsrState.PendingExpandIsrState> adjustIsrUpdateOpt =
                    inWriteLock(
                            leaderIsrUpdateLock,
                            () -> {
                                IsrState currentIsrState = isrState;
                                // check if this replica needs to be added to the ISR.
                                if (isLeader()
                                        && currentIsrState instanceof IsrState.CommittedIsrState
                                        && needsExpandIsr(followerReplica)) {
                                    return Optional.of(
                                            prepareIsrExpand(
                                                    (IsrState.CommittedIsrState) currentIsrState,
                                                    followerReplica.getFollowerId()));
                                }

                                return Optional.empty();
                            });

            // Send adjust isr request outside the leaderIsrUpdateLock since the completion
            // logic may increment the high watermark (and consequently complete delayed
            // operations).
            adjustIsrUpdateOpt.map(this::submitAdjustIsr);
        }
    }

    void maybeShrinkIsr() {
        boolean needsIsrUpdate =
                inReadLock(leaderIsrUpdateLock, () -> !isrState.isInflight() && needsShrinkIsr());

        if (needsIsrUpdate) {
            Optional<IsrState.PendingShrinkIsrState> adjustIsrUpdateOpt =
                    inWriteLock(
                            leaderIsrUpdateLock,
                            () -> {
                                IsrState currentIsrState = isrState;
                                if (isLeader()
                                        && currentIsrState instanceof IsrState.CommittedIsrState) {
                                    List<Integer> outOfSyncFollowerReplicas =
                                            getOutOfSyncFollowerReplicas(replicaMaxLagTime);
                                    if (!outOfSyncFollowerReplicas.isEmpty()) {
                                        List<Integer> newIsr =
                                                new ArrayList<>(currentIsrState.isr());
                                        newIsr.removeAll(outOfSyncFollowerReplicas);
                                        LOG.info(
                                                "Shrink ISR From {} to {} for bucket {}. Leader: (high watermark: {}, "
                                                        + "end offset: {}, out of sync replicas: {})",
                                                currentIsrState.isr(),
                                                newIsr,
                                                tableBucket,
                                                logTablet.getHighWatermark(),
                                                logTablet.localLogEndOffset(),
                                                outOfSyncFollowerReplicas);
                                        return Optional.of(
                                                prepareIsrShrink(
                                                        (IsrState.CommittedIsrState)
                                                                currentIsrState,
                                                        newIsr,
                                                        outOfSyncFollowerReplicas));
                                    }
                                }

                                return Optional.empty();
                            });

            // Send adjust isr request outside the leaderIsrUpdateLock since the completion
            // logic may increment the high watermark (and consequently complete delayed
            // operations).
            adjustIsrUpdateOpt.map(this::submitAdjustIsr);
        }
    }

    private IsrState.PendingExpandIsrState prepareIsrExpand(
            IsrState.CommittedIsrState currentState, int newInSyncReplicaId) {
        // When expanding the ISR, we assume that the new replica will make it into the ISR
        // before we receive confirmation that it has. This ensures that the HW will already
        // reflect the updated ISR even if there is a delay before we receive the confirmation.
        // Alternatively, if the update fails, no harm is done since the expanded ISR puts
        // a stricter requirement for advancement of the HW.
        List<Integer> isrToSend = new ArrayList<>(currentState.isr());
        isrToSend.add(newInSyncReplicaId);

        // TODO add server epoch to isr.

        // TODO: For PK tables, if the current standby list is empty (e.g., the previous standby
        //  went down), we should consider assigning a standby from the expanded ISR members.
        //  This also requires sending a NotifyLeaderAndIsr to the newly assigned standby replica
        //  so it can start maintaining KV snapshots. Without this, buckets that lose their standby
        //  will not regain one until the next leader election.
        LeaderAndIsr newLeaderAndIsr =
                new LeaderAndIsr(
                        localTabletServerId,
                        leaderEpoch,
                        isrToSend,
                        currentState.standbyReplicas(),
                        coordinatorEpoch,
                        bucketEpoch);

        IsrState.PendingExpandIsrState updatedState =
                new IsrState.PendingExpandIsrState(
                        newInSyncReplicaId, newLeaderAndIsr, currentState);
        isrState = updatedState;
        return updatedState;
    }

    @VisibleForTesting
    IsrState.PendingShrinkIsrState prepareIsrShrink(
            IsrState.CommittedIsrState currentState,
            List<Integer> isrToSend,
            List<Integer> outOfSyncFollowerReplicas) {
        // When shrinking the ISR, we cannot assume that the update will succeed as this could
        // erroneously advance the HW if the `AdjustIsr` were to fail. Hence, the "maximal ISR"
        // for `PendingShrinkIsr` is the current ISR.

        // TODO add server epoch to isr.

        LeaderAndIsr newLeaderAndIsr =
                new LeaderAndIsr(
                        localTabletServerId,
                        leaderEpoch,
                        isrToSend,
                        currentState.standbyReplicas(),
                        coordinatorEpoch,
                        bucketEpoch);
        IsrState.PendingShrinkIsrState updatedState =
                new IsrState.PendingShrinkIsrState(
                        outOfSyncFollowerReplicas, newLeaderAndIsr, currentState);
        isrState = updatedState;
        return updatedState;
    }

    @VisibleForTesting
    CompletableFuture<LeaderAndIsr> submitAdjustIsr(IsrState.PendingIsrState proposedIsrState) {
        return submitAdjustIsr(proposedIsrState, new CompletableFuture<>());
    }

    private CompletableFuture<LeaderAndIsr> submitAdjustIsr(
            IsrState.PendingIsrState proposedIsrState, CompletableFuture<LeaderAndIsr> result) {
        LOG.debug("Submitting ISR state change {} for bucket {}.", proposedIsrState, tableBucket);
        adjustIsrManager
                .submit(tableBucket, proposedIsrState.sentLeaderAndIsr())
                .whenComplete(
                        (leaderAndIsr, exception) -> {
                            AtomicBoolean hwIncremented = new AtomicBoolean(false);
                            AtomicBoolean shouldRetry = new AtomicBoolean(false);

                            inWriteLock(
                                    leaderIsrUpdateLock,
                                    () -> {
                                        if (!Objects.equals(isrState, proposedIsrState)) {
                                            // This means replicaState was updated through leader
                                            // election or some other mechanism before we got the
                                            // AdjustIsr response.
                                            // We don't know what happened on the coordinator server
                                            // exactly, but we do know this response is out of date,
                                            // so we ignore it.
                                            LOG.warn(
                                                    "Ignoring failed ISR update to {} for bucket {} since we have already updated state to {}",
                                                    proposedIsrState,
                                                    tableBucket,
                                                    isrState);
                                        } else if (leaderAndIsr != null) {
                                            hwIncremented.set(
                                                    handleAdjustIsrUpdate(
                                                            proposedIsrState, leaderAndIsr));
                                        } else {
                                            shouldRetry.set(
                                                    handleAdjustIsrError(
                                                            proposedIsrState,
                                                            Errors.forException(exception)));
                                        }
                                    });

                            if (hwIncremented.get()) {
                                tryCompleteDelayedOperations();
                            }

                            // Send the AdjustIsr request outside the leaderIsrUpdateLock since the
                            // completion logic may increment the high watermark (and consequently
                            // complete delayed operations).
                            if (shouldRetry.get()) {
                                submitAdjustIsr(proposedIsrState, result);
                            } else {
                                if (exception != null) {
                                    result.completeExceptionally(exception);
                                } else {
                                    result.complete(leaderAndIsr);
                                }
                            }
                        });
        return result;
    }

    /**
     * Handle a successful 'AdjustIsr' response.
     *
     * @param proposedIsrState The ISR state change that was requested
     * @param leaderAndIsr The updated LeaderAndIsr state
     * @return true if the high watermark was successfully incremented following, false otherwise
     */
    private boolean handleAdjustIsrUpdate(
            IsrState.PendingIsrState proposedIsrState, LeaderAndIsr leaderAndIsr) {
        // Success from coordinator, still need to check a few things.
        if (leaderAndIsr.bucketEpoch() < bucketEpoch) {
            LOG.debug(
                    "Ignoring new ISR {} for bucket {} since we have a newer replica epoch {}",
                    leaderAndIsr,
                    tableBucket,
                    bucketEpoch);
            return false;
        } else {
            // This is one of two states:
            //   1) leaderAndIsr.bucketEpoch > bucketEpoch: Coordinator updated to new version
            // with proposedIsrState.
            //   2) leaderAndIsr.bucketEpoch == bucketEpoch: No update was performed since
            // proposed and actual state are the same.
            // In both cases, we want to move from Pending to Committed state to ensure new updates
            // are processed.
            isrState =
                    new IsrState.CommittedIsrState(
                            leaderAndIsr.isr(), leaderAndIsr.standbyReplicas());
            bucketEpoch = leaderAndIsr.bucketEpoch();
            LOG.info(
                    "ISR updated to {} and bucket epoch updated to {} for bucket {}",
                    isrState.isr(),
                    bucketEpoch,
                    tableBucket);

            if (proposedIsrState instanceof IsrState.PendingShrinkIsrState) {
                isrShrinks.inc();
            } else if (proposedIsrState instanceof IsrState.PendingExpandIsrState) {
                isrExpands.inc();
            }

            // We may need to increment high watermark since ISR could be down to 1.
            try {
                return maybeIncrementLeaderHW(logTablet, clock.milliseconds());
            } catch (IOException e) {
                LOG.error("Failed to increment leader HW for bucket {}", tableBucket, e);
                return false;
            }
        }
    }

    /**
     * Handle a failed `AdjustIsr` request. For errors which are non-retrievable, we simply give up.
     * This leaves replica state in a pending state. Since the error was non-retrievable, we are
     * okay staying in this state until we see new metadata from LeaderAndIsr.
     *
     * @param proposedIsrState The ISR state change that was requested
     * @param error The error returned from {@link AdjustIsrManager}
     * @return true if the `AdjustIsr` request should be retried, false otherwise
     */
    private boolean handleAdjustIsrError(IsrState.PendingIsrState proposedIsrState, Errors error) {
        failedIsrUpdates.inc();
        switch (error) {
            case OPERATION_NOT_ATTEMPTED_EXCEPTION:
            case INELIGIBLE_REPLICA_EXCEPTION:
                // Care must be taken when resetting to the last committed state since we may not
                // know in general whether the request was applied or not taking into account
                // retries and controller changes which might have occurred before we received the
                // response.
                isrState = proposedIsrState.lastCommittedState();
                LOG.info(
                        "Failed to adjust isr to {} for bucket {} since the adjust isr manager rejected the request with error {}. "
                                + "Replica state has been reset to the latest committed state {}",
                        proposedIsrState,
                        tableBucket,
                        error,
                        isrState);
                return false;
            case UNKNOWN_TABLE_OR_BUCKET_EXCEPTION:
                LOG.debug(
                        "Failed to adjust isr to {} for bucket {} since the coordinator doesn't know about this table or bucket. "
                                + "Replica state may be out of sync, awaiting new the latest metadata.",
                        proposedIsrState,
                        tableBucket);
                return false;
            case INVALID_UPDATE_VERSION_EXCEPTION:
                LOG.debug(
                        "Failed to adjust isr to {} for bucket {} because the request is invalid. Replica state may be out of sync, "
                                + "awaiting new the latest metadata.",
                        proposedIsrState,
                        tableBucket);
                return false;
            case FENCED_LEADER_EPOCH_EXCEPTION:
                LOG.debug(
                        "Failed to adjust isr to {} for bucket {} because the leader epoch is fenced which indicate this replica "
                                + "maybe no long leader. Replica state may be out of sync, awaiting new the latest metadata.",
                        proposedIsrState,
                        tableBucket);
                return false;
            default:
                LOG.warn(
                        "Failed to adjust isr to {} for bucket {} due to unexpected error {}. Retrying.",
                        proposedIsrState,
                        tableBucket,
                        error);
                return true;
        }
    }

    private boolean canAddFollowerReplicaToIsr(int followerId) {
        IsrState currentIsrState = isrState;
        return !currentIsrState.isInflight()
                && !currentIsrState.isr().contains(followerId)
                && isReplicaIsrEligible(followerId);
    }

    private boolean isReplicaIsrEligible(int followerId) {
        return metadataCache.isAliveTabletServer(followerId);
    }

    private boolean needsExpandIsr(FollowerReplica followerReplica) {
        return canAddFollowerReplicaToIsr(followerReplica.getFollowerId())
                && isFollowerInSync(followerReplica);
    }

    private boolean needsShrinkIsr() {
        return isLeader() && !getOutOfSyncFollowerReplicas(replicaMaxLagTime).isEmpty();
    }

    /**
     * If the follower already has the same LEO as the leader, it will not be considered as
     * out-of-sync, otherwise there are two cases that will be handled here
     *
     * <pre>
     *    1. Stuck followers: If the LEO of the replica hasn't been updated for maxLagMs ms,
     *    the follower is stuck and should  be removed from the ISR.
     *
     *    2. Slow followers: If the replica has not read up to the leo within the last maxLagMs ms,
     *    then the follower is lagging and should be removed from the ISR Both these cases are
     *    handled by checking the lastCaughtUpTimeMs which represents the last time when the
     *    replica was fully caught up.
     * </pre>
     *
     * <p>If either of the above conditions is violated, that replica is considered to be out of
     * sync
     *
     * <p>If an ISR update is in-flight, we will return an empty set here
     */
    private List<Integer> getOutOfSyncFollowerReplicas(long maxLagTime) {
        IsrState currentState = isrState;
        List<Integer> outOfSyncReplicas = new ArrayList<>();
        if (!currentState.isInflight()) {
            Set<Integer> candidateReplicas = new HashSet<>(currentState.isr());
            candidateReplicas.remove(localTabletServerId);
            long currentTimeMillis = clock.milliseconds();
            long leaderEndOffset = logTablet.localLogEndOffset();
            for (int replicaId : candidateReplicas) {
                if (isFollowerOutOfSync(
                        replicaId, leaderEndOffset, currentTimeMillis, maxLagTime)) {
                    outOfSyncReplicas.add(replicaId);
                }
            }

            return outOfSyncReplicas;
        }

        return outOfSyncReplicas;
    }

    private boolean isFollowerInSync(FollowerReplica followerReplica) {
        long followerEndOffset = followerReplica.stateSnapshot().getLogEndOffset();
        return followerEndOffset >= logTablet.getHighWatermark();
    }

    private boolean isFollowerOutOfSync(
            int replicaId, long leaderEndOffset, long currentTimeMs, long replicaMaxLagTime) {
        FollowerReplica followerReplica = followerReplicasMap.get(replicaId);
        if (followerReplica == null) {
            return true;
        }
        return !followerReplica
                .stateSnapshot()
                .isCaughtUp(leaderEndOffset, currentTimeMs, replicaMaxLagTime);
    }

    private void validateInSyncReplicaSize(int requiredAcks) {
        int inSyncSize = isrState.isr().size();
        if (inSyncSize < getMinInSyncReplicas() && requiredAcks == -1) {
            throw new NotEnoughReplicasException(
                    String.format(
                            "The size of the current ISR %s is insufficient to satisfy "
                                    + "the required acks %s for table bucket %s.",
                            isrState.isr(), requiredAcks, tableBucket));
        }
    }

    public boolean isUnderReplicated() {
        // is leader and isr size less than numReplicas
        return isLeader() && isrState.isr().size() < getTableConfig().getReplicationFactor();
    }

    public boolean isUnderMinIsr() {
        return isLeader() && isrState.isr().size() < getMinInSyncReplicas();
    }

    private int getMinInSyncReplicas() {
        return tableMinInSyncReplicas != null
                ? tableMinInSyncReplicas
                : minInSyncReplicasSupplier.getAsInt();
    }

    private LogTablet localLogOrThrow(boolean requireLeader) {
        // TODO check leader epoch.
        if (requireLeader && !isLeader()) {
            throw new NotLeaderOrFollowerException(
                    String.format(
                            "Leader not local for bucket %s on tabletServer %d",
                            tableBucket, localTabletServerId));
        }

        return logTablet;
    }

    @VisibleForTesting
    public boolean isLeader() {
        Integer leaderReplicaId = leaderReplicaIdOpt.get();
        return leaderReplicaId != null && leaderReplicaId.equals(localTabletServerId);
    }

    private LogTablet createLog(File dataDir, ReplicaWatermarkCheckpoints.Reader watermarkReader)
            throws Exception {
        TableConfig tableConfig = getTableConfig();
        LogTablet log =
                logManager.getOrCreateLog(
                        dataDir, physicalPath, tableBucket, tableConfig, isKvTable());
        log.applyTableConfig(tableConfig);
        // update high watermark.
        Optional<Long> watermarkOpt = watermarkReader.readHighWatermark(tableBucket);
        long watermark =
                watermarkOpt.orElseGet(
                        () -> {
                            LOG.info(
                                    "No local checkpoint high watermark found for table bucket {}",
                                    tableBucket);
                            return 0L;
                        });
        log.updateHighWatermark(watermark);
        log.registerMetrics(bucketMetricGroup);
        LOG.info("Log loaded for bucket {} with initial high watermark {}", tableBucket, watermark);
        return log;
    }

    private void traceAckInfo(List<Integer> curMaximalIsr, long requiredOffset) {
        List<Tuple2<Integer, Long>> followerReplicaInfo = new ArrayList<>();
        curMaximalIsr.forEach(
                replica -> {
                    if (replica != localTabletServerId
                            && followerReplicasMap.containsKey(replica)) {
                        FollowerReplica rp = followerReplicasMap.get(replica);
                        followerReplicaInfo.add(
                                Tuple2.of(
                                        rp.getFollowerId(), rp.stateSnapshot().getLogEndOffset()));
                    }
                });

        List<Tuple2<Integer, Long>> ackedReplicas = new ArrayList<>();
        List<Tuple2<Integer, Long>> awaitingReplicas = new ArrayList<>();

        Tuple2<Integer, Long> localLogInfo =
                Tuple2.of(localTabletServerId, logTablet.localLogEndOffset());
        if (logTablet.localLogEndOffset() >= requiredOffset) {
            ackedReplicas.add(localLogInfo);
        } else {
            awaitingReplicas.add(localLogInfo);
        }

        followerReplicaInfo.forEach(
                replicaInfo -> {
                    if (replicaInfo.f1 >= requiredOffset) {
                        ackedReplicas.add(replicaInfo);
                    } else {
                        awaitingReplicas.add(replicaInfo);
                    }
                });

        LOG.trace(
                "Progress awaiting ISR acks for bucket {} for offset {}, acked replicas: {}, awaiting replicas: {}",
                tableBucket,
                requiredOffset,
                ackedReplicas.stream()
                        .map(tuple -> "server-" + tuple.f0 + ":" + tuple.f1)
                        .collect(Collectors.toList()),
                awaitingReplicas.stream()
                        .map(tuple -> "server-" + tuple.f0 + ":" + tuple.f1)
                        .collect(Collectors.toList()));
    }

    @VisibleForTesting
    public int getBucketEpoch() {
        return bucketEpoch;
    }

    @VisibleForTesting
    ReentrantReadWriteLock getLeaderIsrUpdateLock() {
        return leaderIsrUpdateLock;
    }

    @VisibleForTesting
    public List<Integer> getIsr() {
        return isrState.isr();
    }

    @VisibleForTesting
    public SchemaGetter getSchemaGetter() {
        return schemaGetter;
    }

    @VisibleForTesting
    @Nullable
    public PeriodicSnapshotManager getKvSnapshotManager() {
        return kvSnapshotManager;
    }
}
