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

package org.apache.fluss.server.metadata;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.utils.ExceptionUtils;

import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

import static org.apache.fluss.server.metadata.PartitionMetadata.DELETED_PARTITION_ID;
import static org.apache.fluss.server.metadata.PartitionMetadata.DELETED_PARTITION_NAME;
import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_ID;
import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_PATH;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/** The implement of {@link ServerMetadataCache} for {@link TabletServer}. */
public class TabletServerMetadataCache implements ServerMetadataCache {
    private static final Logger LOG = LoggerFactory.getLogger(TabletServerMetadataCache.class);

    private final Lock metadataLock = new ReentrantLock();
    private final CopyOnWriteArrayList<MetadataChangeListener> changeListeners =
            new CopyOnWriteArrayList<>();

    @GuardedBy("metadataLock")
    private final Roaring64Bitmap retiredTableIds = new Roaring64Bitmap();

    /**
     * Immutable routing snapshot, replaced under metadataLock. Routing-only readers capture this
     * volatile reference once; metadata views capture it together with table properties under the
     * lock so one request cannot combine different updates.
     */
    @GuardedBy("metadataLock")
    private volatile ServerMetadataSnapshot serverMetadataSnapshot;

    private final MetadataManager metadataManager;

    private final ServerSchemaCache serverSchemaCache;

    @GuardedBy("metadataLock")
    private ServerTablePropertyCache tablePropertyCache;

    public TabletServerMetadataCache(MetadataManager metadataManager) {
        this.serverMetadataSnapshot = ServerMetadataSnapshot.empty();
        this.tablePropertyCache = ServerTablePropertyCache.empty();
        this.metadataManager = metadataManager;
        this.serverSchemaCache = new ServerSchemaCache(metadataManager);
    }

    /** Returns the routing snapshot, also used to fence in-flight cache-aside loads. */
    public ServerMetadataSnapshot getSnapshot() {
        return serverMetadataSnapshot;
    }

    /** Registers a listener once for table and partition topology changes. */
    public void registerMetadataChangeListener(MetadataChangeListener listener) {
        changeListeners.addIfAbsent(checkNotNull(listener));
    }

    /** Removes the listener from subsequent topology notifications. */
    public void unregisterMetadataChangeListener(MetadataChangeListener listener) {
        changeListeners.remove(listener);
    }

    /** Captures routing and table properties under the update lock for this request. */
    public MetadataView getMetadataView(String listenerName, Predicate<TablePath> authorized) {
        return inLock(
                metadataLock,
                () ->
                        new MetadataView(
                                serverMetadataSnapshot,
                                tablePropertyCache,
                                listenerName,
                                authorized));
    }

    @Override
    public boolean isAliveTabletServer(int serverId) {
        Set<TabletServerInfo> tabletServerInfoList =
                serverMetadataSnapshot.getAliveTabletServerInfos();
        for (TabletServerInfo tabletServer : tabletServerInfoList) {
            if (tabletServer.getId() == serverId) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Optional<PartitionTombstone> getPartitionTombstone(long tableId) {
        return Optional.ofNullable(serverMetadataSnapshot.getPartitionTombstones().get(tableId));
    }

    @Override
    public Optional<ServerNode> getTabletServer(int serverId, String listenerName) {
        return serverMetadataSnapshot.getAliveTabletServersById(serverId, listenerName);
    }

    @Override
    public Map<Integer, ServerNode> getAllAliveTabletServers(String listenerName) {
        return serverMetadataSnapshot.getAliveTabletServers(listenerName);
    }

    @Override
    public @Nullable ServerNode getCoordinatorServer(String listenerName) {
        return serverMetadataSnapshot.getCoordinatorServer(listenerName);
    }

    @Override
    public Set<TabletServerInfo> getAliveTabletServerInfos() {
        return serverMetadataSnapshot.getAliveTabletServerInfos();
    }

    /** Returns the table ID from the in-memory metadata snapshot without accessing ZooKeeper. */
    public OptionalLong getTableId(TablePath tablePath) {
        return serverMetadataSnapshot.getTableId(tablePath);
    }

    public Optional<TablePath> getTablePath(long tableId) {
        return serverMetadataSnapshot.getTablePath(tableId);
    }

    public Optional<PhysicalTablePath> getPhysicalTablePath(long partitionId) {
        return serverMetadataSnapshot.getPhysicalTablePath(partitionId);
    }

    public Optional<TableMetadata> getTableMetadata(TablePath tablePath) {
        // Look up routing in the cache before loading the full table information from ZK.
        ServerMetadataSnapshot snapshot = serverMetadataSnapshot;
        OptionalLong tableIdOpt = snapshot.getTableId(tablePath);
        if (!tableIdOpt.isPresent()) {
            return Optional.empty();
        }

        long tableId = tableIdOpt.getAsLong();

        // Try to get table info from ZK only if we have the table ID in cache
        try {
            TableInfo tableInfo = metadataManager.getTable(tablePath);
            if (tableInfo.getTableId() != tableId) {
                return Optional.empty();
            }
            Map<Integer, BucketMetadata> buckets = snapshot.getBucketMetadataForTable(tableId);
            List<BucketMetadata> bucketMetadataList =
                    tableInfo.isPartitioned()
                            ? new ArrayList<>(buckets.values())
                            : getCompleteBucketMetadata(buckets, tableInfo.getNumBuckets());
            if (bucketMetadataList == null) {
                return Optional.empty();
            }
            if (tableInfo.getSchema().getIndexes().isEmpty()) {
                return Optional.of(new TableMetadata(tableInfo, bucketMetadataList));
            }
            Map<String, Long> indexIdsByName = new HashMap<>();
            for (Map.Entry<Long, ServerMetadataSnapshot.IndexMetadataEntry> entry :
                    snapshot.getIndexes(tableId).entrySet()) {
                ServerMetadataSnapshot.IndexMetadataEntry index = entry.getValue();
                if (index.getIndexName() != null) {
                    if (indexIdsByName.put(index.getIndexName(), entry.getKey()) != null) {
                        return Optional.empty();
                    }
                }
            }
            List<TableMetadata.IndexMetadata> indexes = new ArrayList<>();
            for (Schema.Index index : tableInfo.getSchema().getIndexes()) {
                Long indexTableId = indexIdsByName.get(index.getIndexName());
                if (indexTableId == null) {
                    return Optional.empty();
                }
                Integer bucketCount = snapshot.getIndexes().get(indexTableId).getBucketCount();
                if (bucketCount == null || bucketCount <= 0) {
                    return Optional.empty();
                }
                List<BucketMetadata> indexBuckets =
                        getCompleteBucketMetadata(
                                snapshot.getBucketMetadataForTable(indexTableId), bucketCount);
                if (indexBuckets == null) {
                    return Optional.empty();
                }
                indexes.add(
                        new TableMetadata.IndexMetadata(
                                indexTableId,
                                index.getIndexName(),
                                bucketCount,
                                indexBuckets,
                                false));
            }
            return Optional.of(
                    new TableMetadata(tableInfo, bucketMetadataList, false, null, indexes));
        } catch (Exception e) {
            // If table doesn't exist in ZK but exists in cache, return empty
            // This maintains backward compatibility while fixing the semantic issue
            return Optional.empty();
        }
    }

    /**
     * Returns one bucket of a non-partitioned table from the in-memory snapshot only (no ZK
     * access). Empty if this server's snapshot does not know the table or bucket yet.
     */
    public Optional<BucketMetadata> getCachedBucketMetadata(TablePath tablePath, int bucketId) {
        ServerMetadataSnapshot snapshot = serverMetadataSnapshot;
        OptionalLong tableIdOpt = snapshot.getTableId(tablePath);
        if (!tableIdOpt.isPresent()) {
            return Optional.empty();
        }
        return Optional.ofNullable(
                snapshot.getBucketMetadataForTable(tableIdOpt.getAsLong()).get(bucketId));
    }

    public SchemaGetter subscribeWithInitialSchema(
            TablePath tablePath, long tableId, int initialSchemaId, Schema initialSchema) {
        return serverSchemaCache.subscribeWithInitialSchema(
                tableId, tablePath, initialSchemaId, initialSchema);
    }

    public void updateLatestSchema(long tableId, SchemaInfo schemaInfo) {
        serverSchemaCache.updateLatestSchema(
                tableId, (short) schemaInfo.getSchemaId(), schemaInfo.getSchema());
    }

    /**
     * Returns the bucket layout epoch for the table, or empty if not known (legacy table without
     * the field, read as 0).
     */
    public OptionalLong getBucketCountEpoch(long tableId) {
        return serverMetadataSnapshot.getBucketCountEpoch(tableId);
    }

    public Optional<PartitionMetadata> getPartitionMetadata(PhysicalTablePath partitionPath) {
        return Optional.ofNullable(
                getPartitionsMetadata(Collections.singletonList(partitionPath)).get(partitionPath));
    }

    /**
     * Returns the cached metadata of the given partitions without accessing ZooKeeper. Partitions
     * that are not cached or are incomplete are absent from the result.
     *
     * <p>The snapshot may lag behind ZooKeeper. Removing a table's partitions in the same snapshot
     * when the table is dropped or replaced prevents mixing metadata of different table IDs.
     */
    public Map<PhysicalTablePath, PartitionMetadata> getPartitionsMetadata(
            Collection<PhysicalTablePath> partitionPaths) {
        ServerMetadataSnapshot snapshot = serverMetadataSnapshot;
        Map<PhysicalTablePath, PartitionMetadata> result = new HashMap<>();
        for (PhysicalTablePath partitionPath : partitionPaths) {
            TablePath tablePath = partitionPath.getTablePath();
            String partitionName = partitionPath.getPartitionName();
            OptionalLong tableIdOpt = snapshot.getTableId(tablePath);
            Optional<Long> partitionIdOpt = snapshot.getPartitionId(partitionPath);
            if (!tableIdOpt.isPresent() || !partitionIdOpt.isPresent()) {
                continue;
            }
            long tableId = tableIdOpt.getAsLong();
            long partitionId = partitionIdOpt.get();
            Integer bucketCount =
                    snapshot.getPartitionBucketCount(new TablePartition(tableId, partitionId));
            if (bucketCount == null) {
                continue;
            }
            List<BucketMetadata> bucketMetadataList =
                    getCompleteBucketMetadata(
                            snapshot.getBucketMetadataForPartition(partitionId), bucketCount);
            if (bucketMetadataList == null) {
                continue;
            }
            result.put(
                    partitionPath,
                    new PartitionMetadata(
                            tableId, partitionName, partitionId, bucketMetadataList, bucketCount));
        }
        return result;
    }

    public boolean contains(TableBucket tableBucket) {
        return serverMetadataSnapshot.contains(tableBucket);
    }

    /**
     * Applies a partial cluster metadata update.
     *
     * @param clusterMetadata the partial cluster metadata to apply
     * @return the real table IDs identified by table-deletion tombstones in this update; partition
     *     deletion tombstones are not included
     */
    public Set<Long> updateClusterMetadata(ClusterMetadata clusterMetadata) {
        return inLock(
                metadataLock,
                () -> {
                    ServerMetadataSnapshot currentSnapshot = serverMetadataSnapshot;
                    Set<Long> deletedTableIds = new HashSet<>();

                    // 1. update coordinator server.
                    ServerInfo coordinatorServer = clusterMetadata.getCoordinatorServer();

                    // 2. Update the alive table servers. We always use the new alive table servers
                    // to replace the old alive table servers.
                    Map<Integer, ServerInfo> newAliveTableServers = new HashMap<>();
                    Set<ServerInfo> aliveTabletServers = clusterMetadata.getAliveTabletServers();
                    for (ServerInfo tabletServer : aliveTabletServers) {
                        newAliveTableServers.put(tabletServer.id(), tabletServer);
                    }

                    // 3. update table metadata. Always partial update.
                    Map<TablePath, Long> tableIdByPath =
                            new HashMap<>(currentSnapshot.getTableIdByPath());
                    Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForTables =
                            new HashMap<>(currentSnapshot.getBucketMetadataMapForTables());
                    Map<Long, TableTopologyMeta> topologies =
                            new HashMap<>(currentSnapshot.getTableTopologyByTableId());

                    ServerTablePropertyCache.Builder tableProperties =
                            tablePropertyCache.toBuilder();
                    Map<Long, PartitionTombstone> partitionTombstones =
                            new HashMap<>(currentSnapshot.getPartitionTombstones());
                    Set<TablePath> removedTablePaths = new HashSet<>();
                    Map<Long, ServerMetadataSnapshot.IndexMetadataEntry> indexes =
                            new HashMap<>(currentSnapshot.getIndexes());
                    Set<Long> rejectedTableIds = new HashSet<>();
                    for (TableMetadata tableMetadata : clusterMetadata.getTableMetadataList()) {
                        TableInfo tableInfo = tableMetadata.getTableInfo();
                        TablePath tablePath = tableInfo.getTablePath();
                        long tableId = tableInfo.getTableId();

                        if (tableId == DELETED_TABLE_ID) {
                            Long removedTableId = tableIdByPath.remove(tablePath);
                            retireTableId(removedTableId);
                            removedTablePaths.add(tablePath);
                            if (removedTableId != null) {
                                retireIndexes(removedTableId, indexes, bucketMetadataMapForTables);
                                bucketMetadataMapForTables.remove(removedTableId);
                                deletedTableIds.add(removedTableId);
                                topologies.remove(removedTableId);
                                tableProperties.remove(removedTableId);
                                partitionTombstones.remove(removedTableId);
                            }
                        } else if (tableMetadata.isDeleted()) {
                            retireIndexes(tableId, indexes, bucketMetadataMapForTables);
                            for (TableMetadata.IndexMetadata index :
                                    tableMetadata.getIndexMetadataList()) {
                                retireIndex(
                                        index.getIndexTableId(),
                                        indexes,
                                        bucketMetadataMapForTables);
                            }
                            retireTableId(tableId);
                            TablePath deletedPath =
                                    DELETED_TABLE_PATH.equals(tablePath)
                                            ? currentSnapshot.getTablePath(tableId).orElse(null)
                                            : tablePath;
                            if (deletedPath != null && tableIdByPath.remove(deletedPath, tableId)) {
                                removedTablePaths.add(deletedPath);
                            }
                            bucketMetadataMapForTables.remove(tableId);
                            deletedTableIds.add(tableId);
                            topologies.remove(tableId);
                            tableProperties.remove(tableId);
                            partitionTombstones.remove(tableId);
                        } else {
                            if (isStaleTable(tableId, tablePath, tableIdByPath)) {
                                rejectedTableIds.add(tableId);
                                continue;
                            }
                            if (tableMetadata.getPartitionTombstone() != null) {
                                partitionTombstones.merge(
                                        tableId,
                                        tableMetadata.getPartitionTombstone(),
                                        PartitionTombstone::union);
                            }
                            applyIndexMetadataUpdates(
                                    tableMetadata, indexes, bucketMetadataMapForTables);
                            TableTopologyMeta current = topologies.get(tableId);
                            if (current != null
                                    && tableInfo.getBucketCountEpoch()
                                            < current.getBucketCountEpoch()) {
                                continue;
                            }
                            Long previousId = tableIdByPath.put(tablePath, tableId);
                            if (previousId != null && previousId != tableId) {
                                retireIndexes(previousId, indexes, bucketMetadataMapForTables);
                                retireTableId(previousId);
                                tableProperties.remove(previousId);
                                partitionTombstones.remove(previousId);
                                bucketMetadataMapForTables.remove(previousId);
                                topologies.remove(previousId);
                                removedTablePaths.add(tablePath);
                            }
                            topologies.put(tableId, new TableTopologyMeta(tableInfo));
                            serverSchemaCache.updateLatestSchema(
                                    tableId,
                                    (short) tableInfo.getSchemaId(),
                                    tableInfo.getSchema());
                            tableProperties.update(tableId, tableInfo.getProperties());
                            // Copy only the changed bucket map. Older snapshots retain their map.
                            Map<Integer, BucketMetadata> tableBuckets =
                                    new HashMap<>(
                                            bucketMetadataMapForTables.getOrDefault(
                                                    tableId, Collections.emptyMap()));
                            for (BucketMetadata bucket : tableMetadata.getBucketMetadataList()) {
                                tableBuckets.put(bucket.getBucketId(), bucket);
                            }
                            bucketMetadataMapForTables.put(
                                    tableId, Collections.unmodifiableMap(tableBuckets));
                        }
                    }

                    Map<Long, TablePath> newPathByTableId = new HashMap<>();
                    tableIdByPath.forEach(
                            ((tablePath, tableId) -> newPathByTableId.put(tableId, tablePath)));

                    // 4. update partition metadata. Always partial update.
                    Map<PhysicalTablePath, Long> partitionIdByPath =
                            new HashMap<>(currentSnapshot.getPartitionIdByPath());
                    Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForPartitions =
                            new HashMap<>(currentSnapshot.getBucketMetadataMapForPartitions());
                    Map<TablePartition, Integer> partitionBucketCounts =
                            new HashMap<>(currentSnapshot.getPartitionBucketCounts());
                    removePartitionsOfTables(
                            removedTablePaths,
                            partitionIdByPath,
                            bucketMetadataMapForPartitions,
                            partitionBucketCounts);

                    for (PartitionMetadata partitionMetadata :
                            clusterMetadata.getPartitionMetadataList()) {
                        long tableId = partitionMetadata.getTableId();
                        TablePath tablePath = newPathByTableId.get(tableId);
                        String partitionName = partitionMetadata.getPartitionName();
                        PhysicalTablePath physicalTablePath =
                                PhysicalTablePath.of(tablePath, partitionName);
                        long partitionId = partitionMetadata.getPartitionId();
                        if (partitionId == DELETED_PARTITION_ID) {
                            Long removedPartitionId = partitionIdByPath.remove(physicalTablePath);
                            if (removedPartitionId != null) {
                                bucketMetadataMapForPartitions.remove(removedPartitionId);
                                partitionBucketCounts
                                        .keySet()
                                        .removeIf(k -> k.getPartitionId() == removedPartitionId);
                            }
                        } else if (partitionName.equals(DELETED_PARTITION_NAME)) {
                            currentSnapshot
                                    .getPhysicalTablePath(partitionId)
                                    .ifPresent(path -> partitionIdByPath.remove(path, partitionId));
                            bucketMetadataMapForPartitions.remove(partitionId);
                            partitionBucketCounts
                                    .keySet()
                                    .removeIf(k -> k.getPartitionId() == partitionId);
                        } else if (!rejectedTableIds.contains(tableId)
                                && !retiredTableIds.contains(tableId)) {
                            // Partition IDs increase on recreation. Uncached parents share a
                            // null path, so only compare IDs when the parent is known.
                            Long previousId =
                                    tablePath == null
                                            ? null
                                            : partitionIdByPath.get(physicalTablePath);
                            if (previousId != null && partitionId < previousId) {
                                continue;
                            }
                            partitionIdByPath.put(physicalTablePath, partitionId);
                            if (previousId != null && previousId != partitionId) {
                                bucketMetadataMapForPartitions.remove(previousId);
                                partitionBucketCounts.remove(
                                        new TablePartition(tableId, previousId));
                            }
                            mergePartitionBucketCount(
                                    partitionBucketCounts, tableId, partitionId, partitionMetadata);
                            Map<Integer, BucketMetadata> partitionBuckets =
                                    new HashMap<>(
                                            bucketMetadataMapForPartitions.getOrDefault(
                                                    partitionId, Collections.emptyMap()));
                            for (BucketMetadata bucket :
                                    partitionMetadata.getBucketMetadataList()) {
                                partitionBuckets.put(bucket.getBucketId(), bucket);
                            }
                            bucketMetadataMapForPartitions.put(
                                    partitionId, Collections.unmodifiableMap(partitionBuckets));
                        }
                    }

                    ServerMetadataSnapshot newSnapshot =
                            new ServerMetadataSnapshot(
                                    coordinatorServer,
                                    newAliveTableServers,
                                    tableIdByPath,
                                    newPathByTableId,
                                    partitionIdByPath,
                                    bucketMetadataMapForTables,
                                    bucketMetadataMapForPartitions,
                                    partitionBucketCounts,
                                    topologies,
                                    partitionTombstones,
                                    indexes);
                    tablePropertyCache = tableProperties.build();
                    publishSnapshot(
                            newSnapshot,
                            clusterMetadata.getTableMetadataList(),
                            clusterMetadata.getPartitionMetadataList());
                    return deletedTableIds;
                });
    }

    @VisibleForTesting
    public void clearTableMetadata() {
        inLock(
                metadataLock,
                () -> {
                    ServerMetadataSnapshot currentSnapshot = serverMetadataSnapshot;
                    ServerInfo coordinatorServer = currentSnapshot.getCoordinatorServer();
                    Map<Integer, ServerInfo> aliveTabletServers =
                            currentSnapshot.getAliveTabletServers();
                    ServerMetadataSnapshot newSnapshot =
                            new ServerMetadataSnapshot(
                                    coordinatorServer,
                                    aliveTabletServers,
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap());
                    retiredTableIds.clear();
                    tablePropertyCache = ServerTablePropertyCache.empty();
                    serverMetadataSnapshot = newSnapshot;
                });
    }

    /**
     * Publishes a cache-aside load only if no metadata update occurred while ZK was being read. In
     * particular, an in-flight lookup must not resurrect a dropped table or undo an ALTER.
     */
    public void updateTableMetadata(
            Collection<TableMetadata> tables, ServerMetadataSnapshot expectedSnapshot) {
        inLock(
                metadataLock,
                () -> {
                    if (serverMetadataSnapshot == expectedSnapshot) {
                        tables.forEach(this::updateTableMetadata);
                    }
                });
    }

    /**
     * Update a single table metadata to the local cache. This method is thread-safe and will merge
     * the new table metadata with existing cache.
     *
     * @param tableMetadata the table metadata to update
     */
    public void updateTableMetadata(TableMetadata tableMetadata) {
        inLock(
                metadataLock,
                () -> {
                    TableInfo tableInfo = tableMetadata.getTableInfo();
                    TablePath tablePath = tableInfo.getTablePath();
                    long tableId = tableInfo.getTableId();

                    // Get current snapshot
                    ServerMetadataSnapshot currentSnapshot = serverMetadataSnapshot;
                    if (isStaleTable(tableId, tablePath, currentSnapshot.getTableIdByPath())) {
                        return;
                    }
                    // Ignore an older UpdateMetadata for this table to prevent it from
                    // overwriting newer state when messages arrive out of order.
                    long newEpoch = tableInfo.getBucketCountEpoch();
                    long currentEpoch = currentSnapshot.getBucketCountEpoch(tableId).orElse(0L);
                    if (newEpoch < currentEpoch) {
                        return;
                    }

                    // Create new maps based on current state
                    Map<TablePath, Long> tableIdByPath =
                            new HashMap<>(currentSnapshot.getTableIdByPath());
                    Map<Long, TablePath> pathByTableId = new HashMap<>();
                    Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForTables =
                            new HashMap<>(currentSnapshot.getBucketMetadataMapForTables());

                    ServerTablePropertyCache.Builder tableProperties =
                            tablePropertyCache.toBuilder();
                    Long previousId = tableIdByPath.put(tablePath, tableId);
                    boolean tableIdChanged = previousId != null && previousId != tableId;
                    Map<Long, ServerMetadataSnapshot.IndexMetadataEntry> indexes =
                            currentSnapshot.getIndexes();
                    Map<Long, ServerMetadataSnapshot.IndexMetadataEntry> cachedIndexes =
                            currentSnapshot.getIndexes(tableId);
                    if (tableIdChanged
                            || !cachedIndexes.isEmpty()
                            || !tableMetadata.getIndexMetadataList().isEmpty()) {
                        indexes = new HashMap<>(indexes);
                    }
                    Map<Long, PartitionTombstone> partitionTombstones =
                            currentSnapshot.getPartitionTombstones();
                    if (tableIdChanged) {
                        retireIndexes(previousId, indexes, bucketMetadataMapForTables);
                        retireTableId(previousId);
                        tableProperties.remove(previousId);
                        partitionTombstones = new HashMap<>(partitionTombstones);
                        partitionTombstones.remove(previousId);
                        bucketMetadataMapForTables.remove(previousId);
                    }
                    tableProperties.update(tableId, tableInfo.getProperties());
                    pathByTableId.put(tableId, tablePath);

                    // Update bucket metadata for this table
                    Map<Integer, BucketMetadata> tableBucketMetadata = new HashMap<>();
                    for (BucketMetadata bucketMetadata : tableMetadata.getBucketMetadataList()) {
                        tableBucketMetadata.put(bucketMetadata.getBucketId(), bucketMetadata);
                    }
                    bucketMetadataMapForTables.put(
                            tableId, Collections.unmodifiableMap(tableBucketMetadata));
                    if (!cachedIndexes.isEmpty()) {
                        Set<Long> receivedIds = new HashSet<>();
                        Map<String, Long> oldestByName = new HashMap<>();
                        for (TableMetadata.IndexMetadata index :
                                tableMetadata.getIndexMetadataList()) {
                            receivedIds.add(index.getIndexTableId());
                            oldestByName.merge(
                                    index.getIndexName(), index.getIndexTableId(), Math::min);
                        }
                        for (Map.Entry<Long, ServerMetadataSnapshot.IndexMetadataEntry> cached :
                                cachedIndexes.entrySet()) {
                            long id = cached.getKey();
                            String name = cached.getValue().getIndexName();
                            // A stale refill must not retire a newer generation with the same name.
                            if (!receivedIds.contains(id)
                                    && (name == null
                                            || oldestByName.getOrDefault(name, Long.MAX_VALUE)
                                                    >= id)) {
                                retireIndex(id, indexes, bucketMetadataMapForTables);
                            }
                        }
                    }
                    applyIndexMetadataUpdates(tableMetadata, indexes, bucketMetadataMapForTables);

                    // Copy other existing data
                    Map<PhysicalTablePath, Long> partitionIdByPath =
                            new HashMap<>(currentSnapshot.getPartitionIdByPath());
                    Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForPartitions =
                            new HashMap<>(currentSnapshot.getBucketMetadataMapForPartitions());
                    Map<TablePartition, Integer> partitionBucketCounts =
                            new HashMap<>(currentSnapshot.getPartitionBucketCounts());
                    if (tableIdChanged) {
                        removePartitionsOfTables(
                                Collections.singleton(tablePath),
                                partitionIdByPath,
                                bucketMetadataMapForPartitions,
                                partitionBucketCounts);
                    }

                    // Build pathByTableId from tableIdByPath
                    tableIdByPath.forEach((path, id) -> pathByTableId.put(id, path));

                    Map<Long, TableTopologyMeta> topologies =
                            new HashMap<>(currentSnapshot.getTableTopologyByTableId());
                    if (tableIdChanged) {
                        topologies.remove(previousId);
                    }
                    topologies.put(tableId, new TableTopologyMeta(tableInfo));

                    // Create new snapshot
                    ServerMetadataSnapshot newSnapshot =
                            new ServerMetadataSnapshot(
                                    currentSnapshot.getCoordinatorServer(),
                                    currentSnapshot.getAliveTabletServers(),
                                    tableIdByPath,
                                    pathByTableId,
                                    partitionIdByPath,
                                    bucketMetadataMapForTables,
                                    bucketMetadataMapForPartitions,
                                    partitionBucketCounts,
                                    topologies,
                                    partitionTombstones,
                                    indexes);
                    tablePropertyCache = tableProperties.build();
                    publishSnapshot(
                            newSnapshot,
                            Collections.singletonList(tableMetadata),
                            Collections.emptyList());
                });
    }

    /**
     * Publishes a cache-aside load only if no metadata update occurred while ZK was being read. In
     * particular, an in-flight lookup must not restore a replaced partition or an outdated leader.
     */
    public void updatePartitionMetadata(
            Collection<PartitionMetadata> partitions, ServerMetadataSnapshot expectedSnapshot) {
        inLock(
                metadataLock,
                () -> {
                    if (serverMetadataSnapshot == expectedSnapshot) {
                        partitions.forEach(this::updatePartitionMetadata);
                    }
                });
    }

    /**
     * Update a single partition metadata to the local cache. This method is thread-safe and will
     * merge the new partition metadata with existing cache.
     *
     * @param partitionMetadata the partition metadata to update
     */
    public void updatePartitionMetadata(PartitionMetadata partitionMetadata) {
        inLock(
                metadataLock,
                () -> {
                    long tableId = partitionMetadata.getTableId();
                    String partitionName = partitionMetadata.getPartitionName();
                    long partitionId = partitionMetadata.getPartitionId();

                    // Get current snapshot
                    ServerMetadataSnapshot currentSnapshot = serverMetadataSnapshot;

                    // Get table path from tableId
                    Optional<TablePath> tablePathOpt = currentSnapshot.getTablePath(tableId);
                    if (!tablePathOpt.isPresent()) {
                        // If table doesn't exist in cache, we can't update partition metadata
                        return;
                    }
                    TablePath tablePath = tablePathOpt.get();
                    PhysicalTablePath physicalTablePath =
                            PhysicalTablePath.of(tablePath, partitionName);
                    Long previousId = currentSnapshot.getPartitionIdByPath().get(physicalTablePath);
                    if (previousId != null && partitionId < previousId) {
                        return;
                    }

                    // Create new maps based on current state
                    Map<TablePath, Long> tableIdByPath =
                            new HashMap<>(currentSnapshot.getTableIdByPath());
                    Map<Long, TablePath> pathByTableId = new HashMap<>();
                    Map<PhysicalTablePath, Long> partitionIdByPath =
                            new HashMap<>(currentSnapshot.getPartitionIdByPath());
                    Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForPartitions =
                            new HashMap<>(currentSnapshot.getBucketMetadataMapForPartitions());
                    Map<TablePartition, Integer> partitionBucketCounts =
                            new HashMap<>(currentSnapshot.getPartitionBucketCounts());

                    // Update partition mapping
                    partitionIdByPath.put(physicalTablePath, partitionId);
                    if (previousId != null && previousId != partitionId) {
                        bucketMetadataMapForPartitions.remove(previousId);
                        partitionBucketCounts.remove(new TablePartition(tableId, previousId));
                    }

                    // Update bucket metadata for this partition
                    Map<Integer, BucketMetadata> partitionBucketMetadata = new HashMap<>();
                    for (BucketMetadata bucketMetadata :
                            partitionMetadata.getBucketMetadataList()) {
                        partitionBucketMetadata.put(bucketMetadata.getBucketId(), bucketMetadata);
                    }
                    bucketMetadataMapForPartitions.put(
                            partitionId, Collections.unmodifiableMap(partitionBucketMetadata));

                    mergePartitionBucketCount(
                            partitionBucketCounts, tableId, partitionId, partitionMetadata);

                    // Copy other existing data
                    Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForTables =
                            new HashMap<>(currentSnapshot.getBucketMetadataMapForTables());

                    // Build pathByTableId from tableIdByPath
                    tableIdByPath.forEach((path, id) -> pathByTableId.put(id, path));

                    // Create new snapshot
                    ServerMetadataSnapshot newSnapshot =
                            new ServerMetadataSnapshot(
                                    currentSnapshot.getCoordinatorServer(),
                                    currentSnapshot.getAliveTabletServers(),
                                    tableIdByPath,
                                    pathByTableId,
                                    partitionIdByPath,
                                    bucketMetadataMapForTables,
                                    bucketMetadataMapForPartitions,
                                    partitionBucketCounts,
                                    currentSnapshot.getTableTopologyByTableId(),
                                    currentSnapshot.getPartitionTombstones(),
                                    currentSnapshot.getIndexes());
                    publishSnapshot(
                            newSnapshot,
                            Collections.emptyList(),
                            Collections.singletonList(partitionMetadata));
                });
    }

    @GuardedBy("metadataLock")
    private void publishSnapshot(
            ServerMetadataSnapshot next,
            List<TableMetadata> tables,
            List<PartitionMetadata> partitions) {
        ServerMetadataSnapshot previous = serverMetadataSnapshot;
        serverMetadataSnapshot = next;
        if (changeListeners.isEmpty()) {
            return;
        }

        // Compare only touched paths after merging the update. Stale metadata, cache refills and
        // changes to bucket leaders or ISR may leave the published topology unchanged.
        Set<TablePath> changedPaths = new HashSet<>();
        for (TableMetadata table : tables) {
            TableInfo info = table.getTableInfo();
            TablePath path = info.getTablePath();
            if (DELETED_TABLE_PATH.equals(path)) {
                path = previous.getTablePath(info.getTableId()).orElse(null);
            }
            if (path == null || changedPaths.contains(path)) {
                continue;
            }
            Long oldId = previous.getTableIdByPath().get(path);
            Long newId = next.getTableIdByPath().get(path);
            if (!Objects.equals(oldId, newId)
                    || (newId != null
                            && !Objects.equals(
                                    previous.getTableTopologyByTableId().get(oldId),
                                    next.getTableTopologyByTableId().get(newId)))) {
                changedPaths.add(path);
            }
        }
        for (PartitionMetadata partition : partitions) {
            long tableId = partition.getTableId();
            TablePath path = next.getTablePath(tableId).orElse(null);
            if (path == null || changedPaths.contains(path)) {
                continue;
            }
            long id = partition.getPartitionId();
            PhysicalTablePath physicalPath =
                    DELETED_PARTITION_NAME.equals(partition.getPartitionName())
                            ? previous.getPhysicalTablePath(id).orElse(null)
                            : PhysicalTablePath.of(path, partition.getPartitionName());
            TablePartition key = new TablePartition(tableId, id);
            if (physicalPath != null
                    && (!previous.getPartitionId(physicalPath)
                                    .equals(next.getPartitionId(physicalPath))
                            || !Objects.equals(
                                    previous.getPartitionBucketCount(key),
                                    next.getPartitionBucketCount(key)))) {
                changedPaths.add(path);
            }
        }

        if (changedPaths.isEmpty()) {
            return;
        }
        Set<TablePath> immutablePaths = Collections.unmodifiableSet(changedPaths);
        for (MetadataChangeListener listener : changeListeners) {
            try {
                listener.onMetadataChanged(immutablePaths);
            } catch (Throwable failure) {
                ExceptionUtils.rethrowIfFatalErrorOrOOM(failure);
                LOG.warn("Failed to notify metadata change listener {}.", listener, failure);
            }
        }
    }

    private boolean isStaleTable(long tableId, TablePath path, Map<TablePath, Long> tableIds) {
        return retiredTableIds.contains(tableId) || tableId < tableIds.getOrDefault(path, tableId);
    }

    private void applyIndexMetadataUpdates(
            TableMetadata tableMetadata,
            Map<Long, ServerMetadataSnapshot.IndexMetadataEntry> indexes,
            Map<Long, Map<Integer, BucketMetadata>> buckets) {
        TableInfo tableInfo = tableMetadata.getTableInfo();
        for (TableMetadata.IndexMetadata indexMetadata : tableMetadata.getIndexMetadataList()) {
            long indexId = indexMetadata.getIndexTableId();
            if (indexMetadata.isDeleted()) {
                retireIndex(indexId, indexes, buckets);
                continue;
            }
            if (retiredTableIds.contains(indexId)) {
                continue;
            }
            ServerMetadataSnapshot.IndexMetadataEntry previous = indexes.get(indexId);
            String name = indexMetadata.getIndexName();
            if (name != null && (previous == null || !name.equals(previous.getIndexName()))) {
                Long existingId = null;
                for (Map.Entry<Long, ServerMetadataSnapshot.IndexMetadataEntry> entry :
                        indexes.entrySet()) {
                    if (entry.getValue().getMainTableId() == tableInfo.getTableId()
                            && name.equals(entry.getValue().getIndexName())) {
                        existingId = entry.getKey();
                        break;
                    }
                }
                if (existingId != null && existingId != indexId) {
                    retireIndex(Math.min(existingId, indexId), indexes, buckets);
                    if (existingId > indexId) {
                        continue;
                    }
                }
            }
            Integer count = indexMetadata.getBucketCount();
            indexes.put(
                    indexId,
                    new ServerMetadataSnapshot.IndexMetadataEntry(
                            tableInfo.getTablePath(),
                            tableInfo.getTableId(),
                            name == null && previous != null ? previous.getIndexName() : name,
                            count == null && previous != null ? previous.getBucketCount() : count));
            Map<Integer, BucketMetadata> indexBuckets =
                    new HashMap<>(buckets.getOrDefault(indexId, Collections.emptyMap()));
            for (BucketMetadata bucket : indexMetadata.getBucketMetadataList()) {
                BucketMetadata current = indexBuckets.get(bucket.getBucketId());
                Integer epoch = current == null ? null : current.getBucketEpoch();
                if (epoch == null
                        || (bucket.getBucketEpoch() != null && bucket.getBucketEpoch() >= epoch)) {
                    indexBuckets.put(bucket.getBucketId(), bucket);
                }
            }
            buckets.put(indexId, Collections.unmodifiableMap(indexBuckets));
        }
    }

    private void retireIndexes(
            long owner,
            Map<Long, ServerMetadataSnapshot.IndexMetadataEntry> indexes,
            Map<Long, Map<Integer, BucketMetadata>> buckets) {
        indexes.entrySet()
                .removeIf(
                        entry -> {
                            if (entry.getValue().getMainTableId() != owner) {
                                return false;
                            }
                            long indexTableId = entry.getKey();
                            retireTableId(indexTableId);
                            buckets.remove(indexTableId);
                            return true;
                        });
    }

    private void retireIndex(
            long indexId,
            Map<Long, ServerMetadataSnapshot.IndexMetadataEntry> indexes,
            Map<Long, Map<Integer, BucketMetadata>> buckets) {
        retireTableId(indexId);
        indexes.remove(indexId);
        buckets.remove(indexId);
    }

    private void retireTableId(@Nullable Long tableId) {
        Optional.ofNullable(tableId).filter(id -> id >= 0).ifPresent(retiredTableIds::addLong);
    }

    /**
     * Returns the complete bucket metadata list, or null if the bucket IDs do not cover the layout.
     */
    @Nullable
    private static List<BucketMetadata> getCompleteBucketMetadata(
            Map<Integer, BucketMetadata> buckets, int bucketCount) {
        if (bucketCount <= 0 || buckets.size() != bucketCount) {
            return null;
        }
        List<BucketMetadata> result = new ArrayList<>(bucketCount);
        // Unique map keys with this size must cover [0, bucketCount) to form a complete layout.
        // Unknown leaders do not make a bucket assignment incomplete.
        for (Map.Entry<Integer, BucketMetadata> entry : buckets.entrySet()) {
            if (entry.getKey() < 0 || entry.getKey() >= bucketCount) {
                return null;
            }
            result.add(entry.getValue());
        }
        return result;
    }

    private static void removePartitionsOfTables(
            Set<TablePath> removedTablePaths,
            Map<PhysicalTablePath, Long> partitionIdByPath,
            Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForPartitions,
            Map<TablePartition, Integer> partitionBucketCounts) {
        if (removedTablePaths.isEmpty()) {
            return;
        }
        Set<Long> removedPartitionIds = new HashSet<>();
        partitionIdByPath
                .entrySet()
                .removeIf(
                        entry -> {
                            if (!removedTablePaths.contains(entry.getKey().getTablePath())) {
                                return false;
                            }
                            removedPartitionIds.add(entry.getValue());
                            return true;
                        });
        removedPartitionIds.forEach(bucketMetadataMapForPartitions::remove);
        partitionBucketCounts
                .keySet()
                .removeIf(partition -> removedPartitionIds.contains(partition.getPartitionId()));
    }

    /**
     * Merges the coordinator-sent per-partition bucket count into the cache map. Coordinators of
     * older versions do not send it; if no count is cached, readers must load authoritative
     * metadata rather than infer a count from a potentially partial bucket list.
     */
    private static void mergePartitionBucketCount(
            Map<TablePartition, Integer> partitionBucketCounts,
            long tableId,
            long partitionId,
            PartitionMetadata partitionMetadata) {
        if (partitionMetadata.getBucketCount() != null) {
            partitionBucketCounts.put(
                    new TablePartition(tableId, partitionId), partitionMetadata.getBucketCount());
        }
    }

    @VisibleForTesting
    public ServerSchemaCache getServerSchemaCache() {
        return serverSchemaCache;
    }
}
