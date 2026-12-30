/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.cluster.ColumnPositionType;
import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.ConsumerGroupOwnerLoadingException;
import org.apache.fluss.exception.ConsumerGroupOwnerNotAvailableException;
import org.apache.fluss.exception.FencedLeaderEpochException;
import org.apache.fluss.exception.NotConsumerGroupOwnerException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.CreateDatabaseRequest;
import org.apache.fluss.rpc.messages.CreateTableRequest;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.ServerMetadataSnapshot;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metadata.TabletServerMetadataProvider;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.ReplicaManager.HostedReplica;
import org.apache.fluss.server.replica.ReplicaManager.OnlineReplica;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.TabletServerRegistration;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_ID;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.GROUP_METADATA_PREFIX;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.GROUP_METADATA_RECORD_TYPE;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.LEGACY_COLUMN_COUNT;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.OFFSET_COMMIT_RECORD_TYPE;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTableConfig.OFFSET_COMMIT_REQUIRED_ACKS;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.NO_LEADER;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Discovers consumer group owners and reads and commits their offsets on local leaders. */
@ThreadSafe
@Internal
public final class ConsumerGroupManager implements ConsumerGroupMetadataStore {

    private static final Logger LOG = LoggerFactory.getLogger(ConsumerGroupManager.class);
    private static final int OFFSET_COMMIT_PAGE_SIZE = 4 * 1024;

    private final int serverId;
    private final ReplicaManager replicaManager;
    private final ConsumerOffsetTableConfig offsetsConfig;
    private final ConsumerOffsetSchema offsetSchema = new ConsumerOffsetSchema();
    private final ZooKeeperClient zkClient;
    private final MetadataManager metadataManager;
    private final TabletServerMetadataCache metadataCache;
    private final TabletServerMetadataProvider metadataProvider;
    private final CoordinatorGateway coordinatorGateway;
    private final Executor ioExecutor;
    private final AtomicReference<CompletableFuture<TableInfo>> tableInitFuture =
            new AtomicReference<>();
    @Nullable private volatile CachedValueDecoder cachedValueDecoder;

    /** Creates a manager for consumer groups on this tablet server. */
    public ConsumerGroupManager(
            int serverId,
            ReplicaManager replicaManager,
            ConsumerOffsetTableConfig offsetsConfig,
            ZooKeeperClient zkClient,
            MetadataManager metadataManager,
            TabletServerMetadataCache metadataCache,
            TabletServerMetadataProvider metadataProvider,
            CoordinatorGateway coordinatorGateway,
            Executor ioExecutor) {
        this.serverId = serverId;
        this.replicaManager = checkNotNull(replicaManager, "replicaManager must not be null");
        this.offsetsConfig = checkNotNull(offsetsConfig, "offsetsConfig must not be null");
        this.zkClient = checkNotNull(zkClient, "zkClient must not be null");
        this.metadataManager = checkNotNull(metadataManager, "metadataManager must not be null");
        this.metadataCache = checkNotNull(metadataCache, "metadataCache must not be null");
        this.metadataProvider = checkNotNull(metadataProvider, "metadataProvider must not be null");
        this.coordinatorGateway =
                checkNotNull(coordinatorGateway, "coordinatorGateway must not be null");
        this.ioExecutor = checkNotNull(ioExecutor, "ioExecutor must not be null");
    }

    /** Finds the owner of a group, initializing the offsets table on first discovery. */
    public CompletableFuture<ServerNode> findOwner(GroupId groupId, String listenerName) {
        return ensureTableAsync()
                .thenCompose(
                        info ->
                                resolveOwnerAsync(
                                        offsetSchema.bucketFor(groupId, info.getNumBuckets()),
                                        listenerName));
    }

    /** Updates local offsets table metadata even when another tablet served the find request. */
    public void onTableMetadataUpdate(List<TableMetadata> tables) {
        for (TableMetadata table : tables) {
            TableInfo info = table.getTableInfo();
            if (table.isDeleted() && info.getTableId() != DELETED_TABLE_ID) {
                invalidateTableIf(cached -> cached.getTableId() == info.getTableId());
                continue;
            }
            if (!SystemTables.CONSUMER_OFFSETS.equals(info.getTablePath())) {
                continue;
            }
            if (info.getTableId() == DELETED_TABLE_ID) {
                tableInitFuture.set(null);
            } else if (metadataCache.getBucketCountEpoch(info.getTableId()).orElse(-1L)
                    == info.getBucketCountEpoch()) {
                if (info.getSchema().equals(ConsumerOffsetSchema.getTableSchema())) {
                    tableInitFuture.set(CompletableFuture.completedFuture(info));
                } else {
                    // A replacement can arrive without a deletion. Leave it uninitialized
                    // for ALTER, but ignore delayed legacy updates for an upgraded table.
                    invalidateTableIf(cached -> cached.getTableId() != info.getTableId());
                }
            }
        }
    }

    private void invalidateTableIf(Predicate<TableInfo> condition) {
        CompletableFuture<TableInfo> current = tableInitFuture.get();
        TableInfo cached = getInitializedTableOrNull(current);
        if (cached != null && condition.test(cached)) {
            tableInitFuture.compareAndSet(current, null);
        }
    }

    /** Resolves the offsets bucket independently of the cached leader address. */
    @Override
    public TableBucket ownerBucket(GroupId groupId) {
        TableInfo info = getInitializedTableOrThrow();
        return new TableBucket(
                info.getTableId(), offsetSchema.bucketFor(groupId, info.getNumBuckets()));
    }

    /** Captures an offsets leader, fencing both epoch changes and replica replacement. */
    @Nullable
    @Override
    public Leader localLeader(TableBucket bucket) {
        Replica replica = localLeaderReplica(bucket);
        if (replica == null
                || !SystemTables.CONSUMER_OFFSETS.equals(replica.getTableInfo().getTablePath())) {
            return null;
        }
        int epoch = replica.getLeaderEpoch();
        return new Leader() {
            /** {@inheritDoc} */
            @Override
            public int epoch() {
                return epoch;
            }

            /** {@inheritDoc} */
            @Override
            public boolean isCurrent() {
                return localLeaderReplica(bucket) == replica && replica.getLeaderEpoch() == epoch;
            }

            /** {@inheritDoc} */
            @Override
            public List<ConsumerGroupMetadataRecord> scanGroupMetadata() {
                return ConsumerGroupManager.this.scanGroupMetadata(replica);
            }

            /** {@inheritDoc} */
            @Override
            public boolean hasGroupMetadata(GroupId groupId) {
                byte[] key = offsetSchema.encodeGroupMetadataKey(groupId);
                try {
                    return replica.lookups(Collections.singletonList(key)).get(0) != null;
                } catch (NotLeaderOrFollowerException e) {
                    throw new NotConsumerGroupOwnerException("Lost ownership of " + bucket, e);
                }
            }

            /** {@inheritDoc} */
            @Override
            public CompletableFuture<Void> persistGroupMetadata(
                    ConsumerGroupMetadataRecord record) {
                return onLeader(
                        record.getGroupId(),
                        () -> ConsumerGroupManager.this.persistGroupMetadata(record, replica));
            }

            /** {@inheritDoc} */
            @Override
            public CompletableFuture<Map<TableBucket, Errors>> commitOffsets(
                    GroupId groupId,
                    Map<TableBucket, ConsumerOffsetAndMetadata> offsets,
                    @Nullable ConsumerGroupMetadataRecord metadata) {
                try {
                    return onLeader(
                            groupId,
                            () -> handleCommitConsumerOffsets(groupId, replica, offsets, metadata));
                } catch (FencedLeaderEpochException e) {
                    throw new NotConsumerGroupOwnerException("Lost ownership of " + bucket, e);
                }
            }

            /** {@inheritDoc} */
            @Override
            public CompletableFuture<Set<TableBucket>> renewOffsets(
                    GroupId groupId, List<TableBucket> buckets) {
                // The preceding commit may have appended without flushing to RocksDB yet.
                List<byte[]> keys = encodeOffsetKeys(groupId, buckets);
                List<ByteArraySlice> values = replica.lookupsFromBufferOrKv(keys);
                return onLeader(
                        groupId, () -> rewriteOffsets(replica, groupId, buckets, keys, values));
            }

            /** {@inheritDoc} */
            @Override
            public CompletableFuture<Map<TableBucket, Errors>> deleteOffsets(
                    GroupId groupId, List<TableBucket> buckets) {
                return onLeader(
                        groupId, () -> handleDeleteConsumerOffsets(groupId, replica, buckets));
            }

            /** {@inheritDoc} */
            @Override
            public CompletableFuture<Void> deleteGroup(GroupId groupId) {
                // Pipelined commits have appended by now, but prefix lookup only sees flushed
                // keys. Capture one boundary so later writes to other groups cannot delay deletion.
                long endOffset = replica.getLocalLogEndOffset();
                if (replica.getLogHighWatermark() >= endOffset) {
                    return deleteFlushedGroup(groupId);
                }
                return replicaManager
                        .awaitKvFlush(bucket, endOffset, offsetsConfig.getOffsetCommitTimeoutMs())
                        .thenComposeAsync(
                                error -> {
                                    if (error != Errors.NONE) {
                                        throw mapCommitError(error).exception();
                                    }
                                    return deleteFlushedGroup(groupId);
                                },
                                ioExecutor);
            }

            private CompletableFuture<Void> deleteFlushedGroup(GroupId groupId) {
                try {
                    List<byte[]> keys =
                            encodeOffsetRowKeys(
                                    groupId,
                                    replica.prefixLookup(
                                            offsetSchema.encodeOffsetCommitPrefix(groupId)),
                                    getValueDecoder(replica.getSchemaGetter()));
                    keys.add(offsetSchema.encodeGroupMetadataKey(groupId));
                    return onLeader(groupId, () -> deleteKeys(replica, keys));
                } catch (FencedLeaderEpochException | NotLeaderOrFollowerException e) {
                    throw new NotConsumerGroupOwnerException("Lost ownership of " + bucket, e);
                }
            }

            private <T> T onLeader(GroupId id, Supplier<T> action) {
                return replica.inLeaderEpoch(
                        epoch,
                        () -> {
                            if (validateGroupId(id) != replica) {
                                throw new NotConsumerGroupOwnerException(
                                        "Replaced offsets replica " + bucket);
                            }
                            return action.get();
                        });
            }
        };
    }

    /** Returns the local leader replica or throws a request-level group error. */
    public Replica validateGroupId(GroupId groupId) {
        return checkOwnership(ownerBucket(groupId));
    }

    @Nullable
    private static TableInfo getInitializedTableOrNull(
            @Nullable CompletableFuture<TableInfo> current) {
        if (current == null || !current.isDone() || current.isCompletedExceptionally()) {
            return null;
        }
        return current.getNow(null);
    }

    private TableInfo getInitializedTableOrThrow() {
        TableInfo info = getInitializedTableOrNull(tableInitFuture.get());
        if (info == null) {
            throw new ConsumerGroupOwnerNotAvailableException(
                    "Table metadata for "
                            + SystemTables.CONSUMER_OFFSETS
                            + " is not available yet.");
        }
        return info;
    }

    /**
     * Resolves the owner of the requested bucket from the local metadata snapshot, falling back to
     * ZooKeeper when the bucket, leader, or advertised server endpoint is not yet cached. A
     * successful bucket fallback also refreshes the local metadata cache.
     */
    CompletableFuture<ServerNode> resolveOwnerAsync(int bucketId, String listenerName) {
        Optional<BucketMetadata> cachedBucket =
                metadataCache.getCachedBucketMetadata(SystemTables.CONSUMER_OFFSETS, bucketId);
        if (cachedBucket.isPresent() && cachedBucket.get().getLeaderId().isPresent()) {
            Optional<ServerNode> cachedOwner =
                    metadataCache.getTabletServer(
                            cachedBucket.get().getLeaderId().getAsInt(), listenerName);
            if (cachedOwner.isPresent()) {
                return CompletableFuture.completedFuture(cachedOwner.get());
            }
        }

        return CompletableFuture.supplyAsync(
                () -> resolveOwnerFromZooKeeper(bucketId, listenerName), ioExecutor);
    }

    private ServerNode resolveOwnerFromZooKeeper(int bucketId, String listenerName) {
        try {
            List<TableMetadata> tableMetadataList =
                    metadataProvider.getTablesMetadataFromZK(
                            Collections.singleton(SystemTables.CONSUMER_OFFSETS));
            BucketMetadata bucketMetadata =
                    tableMetadataList.get(0).getBucketMetadataList().stream()
                            .filter(metadata -> metadata.getBucketId() == bucketId)
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new ConsumerGroupOwnerNotAvailableException(
                                                    "Bucket "
                                                            + bucketId
                                                            + " is not available yet in "
                                                            + SystemTables.CONSUMER_OFFSETS));
            OptionalInt leaderIdOpt = bucketMetadata.getLeaderId();
            if (!leaderIdOpt.isPresent()) {
                throw new ConsumerGroupOwnerLoadingException(
                        "No leader yet for bucket "
                                + bucketId
                                + " in "
                                + SystemTables.CONSUMER_OFFSETS);
            }

            int leaderId = leaderIdOpt.getAsInt();
            Optional<ServerNode> cachedOwner =
                    metadataCache.getTabletServer(leaderId, listenerName);
            if (cachedOwner.isPresent()) {
                return cachedOwner.get();
            }

            TabletServerRegistration registration =
                    zkClient.getTabletServer(leaderId)
                            .orElseThrow(
                                    () ->
                                            new ConsumerGroupOwnerNotAvailableException(
                                                    "Group owner node "
                                                            + leaderId
                                                            + " is not registered in ZooKeeper"));
            ServerNode owner = registration.toServerInfo(leaderId).node(listenerName);
            if (owner == null) {
                throw new ConsumerGroupOwnerNotAvailableException(
                        "Group owner node "
                                + leaderId
                                + " is not advertised on listener "
                                + listenerName);
            }
            return owner;
        } catch (ConsumerGroupOwnerLoadingException | ConsumerGroupOwnerNotAvailableException e) {
            throw e;
        } catch (Exception e) {
            throw new ConsumerGroupOwnerNotAvailableException(
                    "Failed to resolve the owner of "
                            + SystemTables.CONSUMER_OFFSETS
                            + " bucket "
                            + bucketId,
                    e);
        }
    }

    /**
     * Ensures that the consumer-offset table exists with the current schema on the I/O executor.
     * Concurrent requests share the same initialization future. The completed future contains the
     * table id, schema id and actual bucket count of the existing or newly created table.
     *
     * <p>All tablet servers writing offsets must understand the extended schema before discovery
     * triggers the upgrade. Legacy writers encode seven fields even after receiving a new schema
     * ID.
     */
    CompletableFuture<TableInfo> ensureTableAsync() {
        // Retry only when another thread wins the CAS and its initialization is concurrently
        // cleared after a fast failure. This loop never waits for the initialization itself.
        while (true) {
            CompletableFuture<TableInfo> current = tableInitFuture.get();
            if (current != null) {
                return current;
            }

            CompletableFuture<TableInfo> created = new CompletableFuture<>();
            if (tableInitFuture.compareAndSet(null, created)) {
                submitTableInitialization(created);
                return created;
            }
        }
    }

    private void submitTableInitialization(CompletableFuture<TableInfo> initializationFuture) {
        try {
            ioExecutor.execute(
                    () -> {
                        try {
                            initializationFuture.complete(createOrResolveTableInfo());
                        } catch (Exception e) {
                            completeInitializationExceptionally(initializationFuture, e);
                        } catch (Error error) {
                            abortInitializationAfterFatalError(initializationFuture, error);
                            throw error;
                        }
                    });
        } catch (Exception e) {
            completeInitializationExceptionally(initializationFuture, e);
        } catch (Error error) {
            abortInitializationAfterFatalError(initializationFuture, error);
            throw error;
        }
    }

    private void completeInitializationExceptionally(
            CompletableFuture<TableInfo> initializationFuture, Exception cause) {
        tableInitFuture.compareAndSet(initializationFuture, null);
        ConsumerGroupOwnerNotAvailableException exception =
                cause instanceof ConsumerGroupOwnerNotAvailableException
                        ? (ConsumerGroupOwnerNotAvailableException) cause
                        : new ConsumerGroupOwnerNotAvailableException(
                                "Failed to initialize " + SystemTables.CONSUMER_OFFSETS, cause);
        LOG.warn("Failed to initialize {}.", SystemTables.CONSUMER_OFFSETS, cause);
        initializationFuture.completeExceptionally(exception);
    }

    private void abortInitializationAfterFatalError(
            CompletableFuture<TableInfo> initializationFuture, Error error) {
        tableInitFuture.compareAndSet(initializationFuture, null);
        initializationFuture.completeExceptionally(error);
    }

    private TableInfo createOrResolveTableInfo() {
        try {
            if (zkClient.tableExist(SystemTables.CONSUMER_OFFSETS)) {
                LOG.debug("System table {} already exists.", SystemTables.CONSUMER_OFFSETS);
                return resolveTableSchema();
            }

            String databaseName = SystemTables.CONSUMER_OFFSETS.getDatabaseName();
            if (!zkClient.databaseExists(databaseName)) {
                CreateDatabaseRequest createDatabaseRequest =
                        new CreateDatabaseRequest()
                                .setDatabaseName(databaseName)
                                .setDatabaseJson(DatabaseDescriptor.builder().build().toJsonBytes())
                                .setIgnoreIfExists(true);
                coordinatorGateway.createDatabase(createDatabaseRequest).get();
            }

            int bucketCount = offsetsConfig.getOffsetsTableNumBuckets();
            int replicationFactor = offsetsConfig.getOffsetsTableReplicationFactor();
            TableDescriptor tableDescriptor =
                    TableDescriptor.builder()
                            .schema(ConsumerOffsetSchema.getTableSchema())
                            .logFormat(LogFormat.COMPACTED)
                            .distributedBy(bucketCount, ConsumerOffsetSchema.getBucketKeyColumn())
                            .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.WAL)
                            .property(
                                    ConfigOptions.TABLE_LOG_TTL,
                                    offsetsConfig.getOffsetsRetention())
                            .property(
                                    ConfigOptions.TABLE_LOG_LOCAL_TTL,
                                    ConsumerOffsetTableConfig.OFFSETS_TABLE_LOCAL_LOG_TTL)
                            .property(
                                    ConfigOptions.TABLE_KV_TTL, offsetsConfig.getOffsetsRetention())
                            .property(ConfigOptions.TABLE_REPLICATION_FACTOR, replicationFactor)
                            .build();

            CreateTableRequest createTableRequest =
                    new CreateTableRequest()
                            .setTableJson(tableDescriptor.toJsonBytes())
                            .setIgnoreIfExists(true);
            createTableRequest
                    .setTablePath()
                    .setDatabaseName(SystemTables.CONSUMER_OFFSETS.getDatabaseName())
                    .setTableName(SystemTables.CONSUMER_OFFSETS.getTableName());
            coordinatorGateway.createTable(createTableRequest).get();
            // A concurrent creator may have won with the legacy schema.
            return resolveTableSchema();
        } catch (Exception e) {
            throw new ConsumerGroupOwnerNotAvailableException(
                    "Failed to initialize system table " + SystemTables.CONSUMER_OFFSETS, e);
        }
    }

    private TableInfo resolveTableSchema() throws Exception {
        TableInfo table = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        Schema expected = ConsumerOffsetSchema.getTableSchema();
        Schema current = table.getSchema();
        if (current.equals(expected)) {
            return table;
        }

        int count = current.getColumns().size();
        checkState(
                count >= LEGACY_COLUMN_COUNT
                        && count < expected.getColumns().size()
                        && current.getPrimaryKeyColumnNames()
                                .equals(expected.getPrimaryKeyColumnNames())
                        && current.getColumns().equals(expected.getColumns().subList(0, count)),
                "Incompatible schema for %s: %s",
                SystemTables.CONSUMER_OFFSETS,
                current);
        AlterTableRequest request = new AlterTableRequest().setIgnoreIfNotExists(false);
        request.setTablePath()
                .setDatabaseName(table.getTablePath().getDatabaseName())
                .setTableName(table.getTablePath().getTableName());
        for (int i = count; i < expected.getColumns().size(); i++) {
            Schema.Column column = expected.getColumns().get(i);
            request.addAddColumn()
                    .setColumnName(column.getName())
                    .setDataTypeJson(
                            JsonSerdeUtils.writeValueAsBytes(
                                    column.getDataType(), DataTypeJsonSerde.INSTANCE))
                    .setColumnPositionType(ColumnPositionType.LAST.value());
        }

        // Multiple tablet servers can discover the old schema together. Only accept a failed
        // ALTER if the same table generation now has the complete expected schema.
        Exception alterFailure = null;
        try {
            coordinatorGateway.alterTable(request).get();
        } catch (ExecutionException | RuntimeException e) {
            alterFailure = e;
        }
        TableInfo updated = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        if (updated.getTableId() != table.getTableId() || !updated.getSchema().equals(expected)) {
            throw new ConsumerGroupOwnerNotAvailableException(
                    "Schema evolution did not complete for " + SystemTables.CONSUMER_OFFSETS,
                    alterFailure);
        }
        return updated;
    }

    @VisibleForTesting
    CompletableFuture<Map<TableBucket, Errors>> handleCommitConsumerOffsets(
            GroupId groupId,
            Replica offsetsReplica,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets,
            @Nullable ConsumerGroupMetadataRecord metadata) {
        long maxMetadataBytes = offsetsConfig.getMaxMetadataSize().getBytes();
        Map<TableBucket, ConsumerOffsetAndMetadata> validOffsets = new HashMap<>();
        Map<TableBucket, Errors> results = new HashMap<>();
        for (Map.Entry<TableBucket, ConsumerOffsetAndMetadata> entry : offsets.entrySet()) {
            TableBucket bucket = entry.getKey();
            if (entry.getValue().isMetadataSizeValid(maxMetadataBytes)) {
                validOffsets.put(bucket, entry.getValue());
                results.put(bucket, Errors.NONE);
            } else {
                results.put(bucket, Errors.CONSUMER_OFFSET_METADATA_TOO_LARGE);
            }
        }
        if (validOffsets.isEmpty()) {
            return CompletableFuture.completedFuture(results);
        }

        try {
            KvRecordBatch batch = buildUpsertBatch(groupId, validOffsets, offsetsReplica, metadata);
            return writeBatch(offsetsReplica, batch)
                    .thenApply(
                            writeResults -> handleWriteCompletion(groupId, results, writeResults));
        } catch (Exception e) {
            return CompletableFuture.completedFuture(handleCommitFailure(groupId, results, e));
        }
    }

    /**
     * Deletes selected committed offsets. Missing offsets are successful no-ops; the KV write path
     * skips tombstones whose previous value does not exist.
     */
    public CompletableFuture<Map<TableBucket, Errors>> handleDeleteConsumerOffsets(
            GroupId groupId, Replica offsetsReplica, List<TableBucket> requestedBuckets) {
        List<byte[]> keys = encodeOffsetKeys(groupId, requestedBuckets);
        Map<TableBucket, Errors> results = new HashMap<>();
        for (TableBucket tableBucket : requestedBuckets) {
            results.put(tableBucket, Errors.NONE);
        }

        return deleteKeys(offsetsReplica, keys)
                .handle(
                        (ignored, error) -> {
                            if (error == null) {
                                return results;
                            }

                            Errors writeError = Errors.forException(error);
                            for (TableBucket tableBucket : requestedBuckets) {
                                results.put(tableBucket, writeError);
                            }
                            return results;
                        });
    }

    /**
     * Reads all or selected committed offsets from the local leader replica on the calling thread.
     */
    public CompletableFuture<Map<TableBucket, ConsumerOffsetAndMetadata>> handleGetConsumerOffsets(
            GroupId groupId, Replica offsetsReplica, List<TableBucket> requestedBuckets) {
        Map<TableBucket, ConsumerOffsetAndMetadata> offsets = new HashMap<>();
        try {
            ValueDecoder decoder = getValueDecoder(offsetsReplica.getSchemaGetter());
            if (requestedBuckets == null) {
                populateAllOffsets(
                        offsetsReplica.prefixLookup(offsetSchema.encodeOffsetCommitPrefix(groupId)),
                        decoder,
                        offsets);
            } else {
                List<byte[]> keys = encodeOffsetKeys(groupId, requestedBuckets);
                populateSelectedOffsets(
                        requestedBuckets, offsetsReplica.lookups(keys), decoder, offsets);
            }
            return CompletableFuture.completedFuture(offsets);
        } catch (Exception e) {
            LOG.warn("Failed to read offsets for group {}.", groupId, e);
            ApiException exception =
                    e instanceof ApiException
                            ? (ApiException) e
                            : Errors.forException(e).exception(e.getMessage());
            return FutureUtils.completedExceptionally(exception);
        }
    }

    @VisibleForTesting
    ValueDecoder getValueDecoder(SchemaGetter schemaGetter) {
        CachedValueDecoder cached = cachedValueDecoder;
        if (cached == null || cached.schemaGetter != schemaGetter) {
            // Concurrent misses may create two decoders. Each caller keeps its matching pair.
            cached = new CachedValueDecoder(schemaGetter);
            cachedValueDecoder = cached;
        }
        return cached.decoder;
    }

    @VisibleForTesting
    static void populateAllOffsets(
            List<ByteArraySlice> values,
            ValueDecoder valueDecoder,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets) {
        for (ByteArraySlice value : values) {
            InternalRow row = valueDecoder.decodeValue(value.toByteArray()).row;
            offsets.put(
                    ConsumerOffsetSchema.toTableBucket(row),
                    ConsumerOffsetSchema.toOffsetAndMetadata(row));
        }
    }

    @VisibleForTesting
    static void populateSelectedOffsets(
            List<TableBucket> requestedBuckets,
            List<ByteArraySlice> values,
            ValueDecoder valueDecoder,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets) {
        for (int i = 0; i < requestedBuckets.size(); i++) {
            ByteArraySlice value = values.get(i);
            if (value == null) {
                offsets.put(requestedBuckets.get(i), null);
                continue;
            }
            InternalRow row = valueDecoder.decodeValue(value.toByteArray()).row;
            offsets.put(requestedBuckets.get(i), ConsumerOffsetSchema.toOffsetAndMetadata(row));
        }
    }

    /**
     * Lists distinct consumer groups from consumer-offset buckets led by this server. Listing does
     * not initialize the offsets table; prefix reads run on the RPC worker thread.
     */
    public List<String> handleListConsumerGroups(boolean simpleOnly) {
        // Listing may be the first request after restart, before owner discovery upgrades a
        // legacy table. It only needs the published routing layout, not the write schema.
        ServerMetadataSnapshot snapshot = metadataCache.getSnapshot();
        Long tableId = snapshot.getTableIdByPath().get(SystemTables.CONSUMER_OFFSETS);
        int numBuckets;
        if (tableId != null) {
            numBuckets = snapshot.getTableTopologyByTableId().get(tableId).getNumBuckets();
        } else {
            TableInfo initialized = getInitializedTableOrThrow();
            tableId = initialized.getTableId();
            numBuckets = initialized.getNumBuckets();
        }
        List<String> groupIds = new ArrayList<>();
        for (int bucketId = 0; bucketId < numBuckets; bucketId++) {
            Replica replica = localLeaderReplica(new TableBucket(tableId, bucketId));
            if (replica == null) {
                continue;
            }
            forEachGroupMetadataRow(
                    replica,
                    row -> {
                        // A managed group lost between the KV scan and the live snapshot must never
                        // appear as a simple group. Legacy seven-column rows have no group epoch.
                        if (!simpleOnly || row.getFieldCount() <= 7 || row.isNullAt(7)) {
                            groupIds.add(row.getString(1).toString());
                        }
                    });
        }
        return groupIds;
    }

    /**
     * Persists one complete group snapshot on the local owner with full ISR acknowledgement.
     * Callers must serialize updates per group and discard work from earlier leadership epochs.
     */
    public CompletableFuture<Void> persistGroupMetadata(ConsumerGroupMetadataRecord group) {
        try {
            return persistGroupMetadata(group, validateGroupId(group.getGroupId()));
        } catch (Exception e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    private CompletableFuture<Void> persistGroupMetadata(
            ConsumerGroupMetadataRecord group, Replica replica) {
        try (KvRecordBatchBuilder builder = createBatchBuilder(replica)) {
            builder.append(
                    offsetSchema.encodeGroupMetadataKey(group.getGroupId()),
                    offsetSchema.encodeGroupMetadataRow(group));
            return writeFullBatch(replica, builder);
        } catch (Exception e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    /** Reads all group snapshots, including legacy simple groups, from one local leader. */
    public List<ConsumerGroupMetadataRecord> scanGroupMetadata(Replica replica) {
        checkState(
                SystemTables.CONSUMER_OFFSETS.equals(replica.getTableInfo().getTablePath()),
                "Expected a consumer-offset bucket, got %s",
                replica.getTableBucket());
        List<ConsumerGroupMetadataRecord> records = new ArrayList<>();
        forEachGroupMetadataRow(
                replica, row -> records.add(ConsumerOffsetSchema.decodeGroupMetadataRow(row)));
        return records;
    }

    private void forEachGroupMetadataRow(Replica replica, Consumer<InternalRow> consumer) {
        ValueDecoder decoder = getValueDecoder(replica.getSchemaGetter());
        for (ByteArraySlice value : replica.prefixLookup(GROUP_METADATA_PREFIX)) {
            InternalRow row = decoder.decodeValue(value.toByteArray()).row;
            if (row.getInt(0) == GROUP_METADATA_RECORD_TYPE) {
                consumer.accept(row);
            }
        }
    }

    @VisibleForTesting
    List<byte[]> encodeOffsetRowKeys(
            GroupId groupId, List<ByteArraySlice> values, ValueDecoder valueDecoder) {
        List<byte[]> keys = new ArrayList<>();
        for (ByteArraySlice value : values) {
            InternalRow row = valueDecoder.decodeValue(value.toByteArray()).row;
            if (row.getInt(0) != OFFSET_COMMIT_RECORD_TYPE) {
                continue;
            }
            TableBucket tableBucket = ConsumerOffsetSchema.toTableBucket(row);
            keys.add(
                    offsetSchema.encodeOffsetKey(
                            groupId,
                            tableBucket.getTableId(),
                            tableBucket.getPartitionId(),
                            tableBucket.getBucket()));
        }
        return keys;
    }

    private List<byte[]> encodeOffsetKeys(GroupId groupId, List<TableBucket> buckets) {
        List<byte[]> keys = new ArrayList<>(buckets.size());
        for (TableBucket bucket : buckets) {
            keys.add(
                    offsetSchema.encodeOffsetKey(
                            groupId,
                            bucket.getTableId(),
                            bucket.getPartitionId(),
                            bucket.getBucket()));
        }
        return keys;
    }

    private CompletableFuture<Set<TableBucket>> rewriteOffsets(
            Replica replica,
            GroupId groupId,
            List<TableBucket> buckets,
            List<byte[]> keys,
            List<ByteArraySlice> values) {
        ValueDecoder decoder = getValueDecoder(replica.getSchemaGetter());
        Set<TableBucket> renewed = new HashSet<>();
        try (KvRecordBatchBuilder builder = createBatchBuilder(replica)) {
            for (int i = 0; i < values.size(); i++) {
                ByteArraySlice value = values.get(i);
                if (value == null) {
                    continue;
                }
                TableBucket bucket = buckets.get(i);
                BinaryRow row = decoder.decodeValue(value.toByteArray()).row;
                // Legacy rows need the nullable group columns before writing with today's schema.
                if (row.getFieldCount()
                        < ConsumerOffsetSchema.getTableSchema().getColumns().size()) {
                    row =
                            offsetSchema.encodeOffsetRow(
                                    groupId,
                                    bucket.getTableId(),
                                    bucket.getPartitionId(),
                                    bucket.getBucket(),
                                    ConsumerOffsetSchema.toOffsetAndMetadata(row));
                }
                builder.append(keys.get(i), row);
                renewed.add(bucket);
            }
            return renewed.isEmpty()
                    ? CompletableFuture.completedFuture(renewed)
                    : writeFullBatch(replica, builder).thenApply(ignored -> renewed);
        } catch (IOException e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    private CompletableFuture<Void> deleteKeys(Replica replica, List<byte[]> keys) {
        try (KvRecordBatchBuilder builder = createBatchBuilder(replica)) {
            for (byte[] key : keys) {
                builder.append(key, null);
            }
            return writeFullBatch(replica, builder);
        } catch (Exception e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    private CompletableFuture<Void> writeFullBatch(Replica replica, KvRecordBatchBuilder builder)
            throws IOException {
        KvRecordBatch batch = DefaultKvRecordBatch.pointToBytesView(builder.build());
        return writeBatch(replica, batch)
                .thenAccept(
                        writeResults -> {
                            for (PutKvResultForBucket writeResult : writeResults) {
                                Errors error = writeResult.getError().error();
                                if (error != Errors.NONE) {
                                    throw mapCommitError(error).exception();
                                }
                            }
                        });
    }

    private CompletableFuture<List<PutKvResultForBucket>> writeBatch(
            Replica replica, KvRecordBatch batch) {
        CompletableFuture<List<PutKvResultForBucket>> result = new CompletableFuture<>();
        replicaManager.putRecordsToKv(
                offsetsConfig.getOffsetCommitTimeoutMs(),
                OFFSET_COMMIT_REQUIRED_ACKS,
                Collections.singletonMap(replica.getTableBucket(), batch),
                null,
                MergeMode.DEFAULT,
                ApiKeys.PUT_KV.highestSupportedVersion,
                result::complete);
        return result;
    }

    private Replica localLeaderReplica(TableBucket offsetTableBucket) {
        HostedReplica hostedReplica = replicaManager.getReplica(offsetTableBucket);
        if (hostedReplica instanceof OnlineReplica) {
            Replica replica = ((OnlineReplica) hostedReplica).getReplica();
            if (replica.isLeader()) {
                return replica;
            }
        }
        return null;
    }

    @VisibleForTesting
    static Map<TableBucket, Errors> handleWriteCompletion(
            GroupId groupId,
            Map<TableBucket, Errors> results,
            List<PutKvResultForBucket> writeResults) {
        try {
            for (PutKvResultForBucket writeResult : writeResults) {
                Errors error = writeResult.getError().error();
                if (error != Errors.NONE) {
                    return applyWriteError(results, mapCommitError(error));
                }
            }
            return results;
        } catch (Exception e) {
            return handleCommitFailure(groupId, results, e);
        }
    }

    private static Map<TableBucket, Errors> handleCommitFailure(
            GroupId groupId, Map<TableBucket, Errors> results, Exception exception) {
        LOG.error("Failed to commit offsets for group {}.", groupId, exception);
        return applyWriteError(results, mapCommitError(Errors.forException(exception)));
    }

    private KvRecordBatch buildUpsertBatch(
            GroupId groupId,
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets,
            Replica replica,
            @Nullable ConsumerGroupMetadataRecord metadata)
            throws IOException {
        try (KvRecordBatchBuilder builder = createBatchBuilder(replica)) {

            if (metadata != null) {
                builder.append(
                        offsetSchema.encodeGroupMetadataKey(groupId),
                        offsetSchema.encodeGroupMetadataRow(metadata));
            }

            for (Map.Entry<TableBucket, ConsumerOffsetAndMetadata> entry : offsets.entrySet()) {
                TableBucket tableBucket = entry.getKey();
                CompactedRow row =
                        offsetSchema.encodeOffsetRow(
                                groupId,
                                tableBucket.getTableId(),
                                tableBucket.getPartitionId(),
                                tableBucket.getBucket(),
                                entry.getValue());
                byte[] key = offsetSchema.encodeOffsetKey(row);
                builder.append(key, row);
            }
            return DefaultKvRecordBatch.pointToBytesView(builder.build());
        }
    }

    private KvRecordBatchBuilder createBatchBuilder(Replica replica) {
        TableInfo initialized = getInitializedTableOrThrow();
        SchemaInfo schema = replica.getLatestSchemaInfo();
        // ALTER can complete before the replica receives UpdateMetadata. Schema IDs are scoped
        // to a table, so match both IDs against the schema validated during initialization.
        if (schema == null
                || replica.getTableBucket().getTableId() != initialized.getTableId()
                || schema.getSchemaId() != initialized.getSchemaId()) {
            throw new ConsumerGroupOwnerLoadingException(
                    "Waiting for the consumer-offset schema on " + replica.getTableBucket());
        }
        return KvRecordBatchBuilder.builder(
                schema.getSchemaId(),
                Integer.MAX_VALUE,
                new UnmanagedPagedOutputView(OFFSET_COMMIT_PAGE_SIZE),
                KvFormat.COMPACTED);
    }

    /**
     * Returns the group's owner replica, the local online leader for its offsets-table bucket. If
     * the local replica is missing, offline, or a follower, the cached leader determines the
     * exception.
     *
     * @throws ConsumerGroupOwnerNotAvailableException if no leader is known
     * @throws ConsumerGroupOwnerLoadingException if this server is the expected leader
     * @throws NotConsumerGroupOwnerException if another server is the expected leader
     */
    private Replica checkOwnership(TableBucket offsetTableBucket) {
        HostedReplica hostedReplica = replicaManager.getReplica(offsetTableBucket);
        if (hostedReplica instanceof OnlineReplica
                && ((OnlineReplica) hostedReplica).getReplica().isLeader()) {
            return ((OnlineReplica) hostedReplica).getReplica();
        }

        int leaderId =
                metadataCache
                        .getCachedBucketMetadata(
                                SystemTables.CONSUMER_OFFSETS, offsetTableBucket.getBucket())
                        .map(bucket -> bucket.getLeaderId().orElse(NO_LEADER))
                        .orElse(NO_LEADER);
        if (leaderId == NO_LEADER) {
            throw Errors.CONSUMER_GROUP_OWNER_NOT_AVAILABLE.exception();
        }
        if (leaderId == serverId) {
            throw Errors.CONSUMER_GROUP_OWNER_LOADING.exception();
        }
        throw Errors.NOT_CONSUMER_GROUP_OWNER.exception();
    }

    private static Map<TableBucket, Errors> applyWriteError(
            Map<TableBucket, Errors> results, Errors writeError) {
        results.replaceAll((bucket, error) -> error == Errors.NONE ? writeError : error);
        return results;
    }

    static Errors mapCommitError(Errors error) {
        switch (error) {
            case UNKNOWN_TABLE_OR_BUCKET_EXCEPTION:
                return Errors.CONSUMER_GROUP_OWNER_NOT_AVAILABLE;
            case NOT_LEADER_OR_FOLLOWER:
                return Errors.NOT_CONSUMER_GROUP_OWNER;
            default:
                return error;
        }
    }

    private static final class CachedValueDecoder {
        private final SchemaGetter schemaGetter;
        private final ValueDecoder decoder;

        private CachedValueDecoder(SchemaGetter schemaGetter) {
            this.schemaGetter = schemaGetter;
            this.decoder = ConsumerOffsetSchema.createValueDecoder(schemaGetter);
        }
    }
}
