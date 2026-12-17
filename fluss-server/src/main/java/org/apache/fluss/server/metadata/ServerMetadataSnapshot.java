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
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * An immutable representation of a full set of the server nodes in the fluss cluster. Every
 * MetadataSnapshot instance is immutable, and updates (performed under a lock) replace the value
 * with a completely new one. this means reads (which are not under any lock) need to grab/the value
 * of this var (into a val) ONCE and retain that read copy for the duration of their operation.
 * multiple reads of this value risk getting different snapshots.
 *
 * <p>Compared to {@link Cluster}, it includes all the endpoints of the server nodes.
 */
public class ServerMetadataSnapshot {
    private final @Nullable ServerInfo coordinatorServer;
    private final Map<Integer, ServerInfo> aliveTabletServers;
    private final Map<TablePath, Long> tableIdByPath;
    private final Map<Long, TablePath> pathByTableId;
    // partition table.
    private final Map<PhysicalTablePath, Long> partitionIdByPath;
    private final Map<Long, PhysicalTablePath> physicalPathByPartitionId;

    // a map of bucket metadata of none-partition table, table_id -> <bucket, bucketMetadata>
    private final Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForTables;

    // a map of bucket metadata of partition table, partition_id -> <bucket,
    // bucketMetadata>
    private final Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForPartitions;

    // TablePartition -> bucket count; absent only when a legacy Coordinator omits it; a new
    // Coordinator always sends the field.
    private final Map<TablePartition, Integer> partitionBucketCounts;

    // tableId -> bucketCountEpoch; a TabletServer keeps the latest value and ignores a lower
    // epoch to prevent an older bucket layout (ALTER bucket.num) from replacing a newer one.
    private final Map<Long, Long> bucketCountEpochByTableId;

    private final Map<Long, PartitionTombstone> partitionTombstones;
    private final Map<Long, IndexMetadataEntry> indexes;
    private final Map<Long, Map<Long, IndexMetadataEntry>> indexesByMainTableId;

    /** Owning table of a physical index. */
    static final class IndexMetadataEntry {
        private final TablePath ownerTablePath;
        private final long mainTableId;

        @Nullable private final String indexName;
        @Nullable private final Integer bucketCount;

        IndexMetadataEntry(
                TablePath ownerTablePath,
                long mainTableId,
                @Nullable String indexName,
                @Nullable Integer bucketCount) {
            this.ownerTablePath = ownerTablePath;
            this.mainTableId = mainTableId;
            this.indexName = indexName;
            this.bucketCount = bucketCount;
        }

        @Nullable
        String getIndexName() {
            return indexName;
        }

        @Nullable
        Integer getBucketCount() {
            return bucketCount;
        }

        TablePath getOwnerTablePath() {
            return ownerTablePath;
        }

        long getMainTableId() {
            return mainTableId;
        }
    }

    public ServerMetadataSnapshot(
            @Nullable ServerInfo coordinatorServer,
            Map<Integer, ServerInfo> aliveTabletServers,
            Map<TablePath, Long> tableIdByPath,
            Map<Long, TablePath> pathByTableId,
            Map<PhysicalTablePath, Long> partitionIdByPath,
            Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForTables,
            Map<Long, Map<Integer, BucketMetadata>> bucketMetadataMapForPartitions,
            Map<TablePartition, Integer> partitionBucketCounts,
            Map<Long, Long> bucketCountEpochByTableId,
            Map<Long, PartitionTombstone> partitionTombstones,
            Map<Long, IndexMetadataEntry> indexes) {
        if (indexes.isEmpty()) {
            this.indexes = Collections.emptyMap();
            this.indexesByMainTableId = Collections.emptyMap();
        } else {
            this.indexes = Collections.unmodifiableMap(indexes);
            this.indexesByMainTableId = new HashMap<>();
            indexes.forEach(
                    (id, entry) ->
                            indexesByMainTableId
                                    .computeIfAbsent(
                                            entry.getMainTableId(), ignored -> new HashMap<>())
                                    .put(id, entry));
            indexesByMainTableId.replaceAll((id, entries) -> Collections.unmodifiableMap(entries));
        }
        this.partitionTombstones = Collections.unmodifiableMap(partitionTombstones);
        this.coordinatorServer = coordinatorServer;
        this.aliveTabletServers = Collections.unmodifiableMap(aliveTabletServers);

        this.tableIdByPath = Collections.unmodifiableMap(tableIdByPath);
        this.pathByTableId = Collections.unmodifiableMap(pathByTableId);

        this.partitionIdByPath = Collections.unmodifiableMap(partitionIdByPath);
        Map<Long, PhysicalTablePath> tempPhysicalPathByPartitionId = new HashMap<>();
        partitionIdByPath.forEach(
                ((physicalTablePath, partitionId) ->
                        tempPhysicalPathByPartitionId.put(partitionId, physicalTablePath)));
        this.physicalPathByPartitionId = Collections.unmodifiableMap(tempPhysicalPathByPartitionId);

        this.bucketMetadataMapForTables = Collections.unmodifiableMap(bucketMetadataMapForTables);
        this.bucketMetadataMapForPartitions =
                Collections.unmodifiableMap(bucketMetadataMapForPartitions);
        this.partitionBucketCounts = Collections.unmodifiableMap(partitionBucketCounts);
        this.bucketCountEpochByTableId = Collections.unmodifiableMap(bucketCountEpochByTableId);
    }

    /** Create an empty cluster instance with no nodes and no table-buckets. */
    public static ServerMetadataSnapshot empty() {
        return new ServerMetadataSnapshot(
                null,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    /** Returns the baselines received so far, keyed by table generation. */
    public Map<Long, PartitionTombstone> getPartitionTombstones() {
        return partitionTombstones;
    }

    public ServerNode getCoordinatorServer(String listenerName) {
        return coordinatorServer == null ? null : coordinatorServer.node(listenerName);
    }

    public Optional<ServerNode> getAliveTabletServersById(int serverId, String listenerName) {
        return (aliveTabletServers == null || !aliveTabletServers.containsKey(serverId))
                ? Optional.empty()
                : Optional.ofNullable(aliveTabletServers.get(serverId).node(listenerName));
    }

    public Map<Integer, ServerNode> getAliveTabletServers(String listenerName) {
        Map<Integer, ServerNode> serverNodes = new HashMap<>();
        for (Map.Entry<Integer, ServerInfo> entry : aliveTabletServers.entrySet()) {
            ServerNode serverNode = entry.getValue().node(listenerName);
            if (serverNode != null) {
                serverNodes.put(entry.getKey(), serverNode);
            }
        }
        return serverNodes;
    }

    public Set<TabletServerInfo> getAliveTabletServerInfos() {
        Set<TabletServerInfo> tabletServerInfos = new HashSet<>();
        aliveTabletServers
                .values()
                .forEach(
                        serverInfo ->
                                tabletServerInfos.add(
                                        new TabletServerInfo(serverInfo.id(), serverInfo.rack())));
        return Collections.unmodifiableSet(tabletServerInfos);
    }

    public OptionalLong getTableId(TablePath tablePath) {
        Long tableId = tableIdByPath.get(tablePath);
        return tableId == null ? OptionalLong.empty() : OptionalLong.of(tableId);
    }

    public Optional<TablePath> getTablePath(long tableId) {
        IndexMetadataEntry index = indexes.get(tableId);
        if (index != null) {
            return Optional.of(index.getOwnerTablePath());
        }
        return Optional.ofNullable(pathByTableId.get(tableId));
    }

    /** Returns whether the physical table ID belongs to a secondary index. */
    public boolean isIndexTable(long tableId) {
        return indexes.containsKey(tableId);
    }

    Map<Long, IndexMetadataEntry> getIndexes() {
        return indexes;
    }

    Map<Long, IndexMetadataEntry> getIndexes(long mainTableId) {
        return indexesByMainTableId.getOrDefault(mainTableId, Collections.emptyMap());
    }

    public Map<TablePath, Long> getTableIdByPath() {
        return tableIdByPath;
    }

    public Optional<Long> getPartitionId(PhysicalTablePath physicalTablePath) {
        return Optional.ofNullable(partitionIdByPath.get(physicalTablePath));
    }

    public Optional<PhysicalTablePath> getPhysicalTablePath(long partitionId) {
        return Optional.ofNullable(physicalPathByPartitionId.get(partitionId));
    }

    public Map<Integer, BucketMetadata> getBucketMetadataForTable(long tableId) {
        return bucketMetadataMapForTables.getOrDefault(tableId, Collections.emptyMap());
    }

    public Map<Integer, BucketMetadata> getBucketMetadataForPartition(long partitionId) {
        return bucketMetadataMapForPartitions.getOrDefault(partitionId, Collections.emptyMap());
    }

    /**
     * Returns the actual bucket count for the given table partition, or null when the coordinator
     * didn't send an explicit bucket count for it.
     */
    public @Nullable Integer getPartitionBucketCount(TablePartition tablePartition) {
        return partitionBucketCounts.get(tablePartition);
    }

    public Map<TablePartition, Integer> getPartitionBucketCounts() {
        return partitionBucketCounts;
    }

    /**
     * Returns the bucket layout epoch for the given tableId, or empty if not known (legacy table
     * without the field, read as 0).
     */
    public OptionalLong getBucketCountEpoch(long tableId) {
        Long epoch = bucketCountEpochByTableId.get(tableId);
        return epoch == null ? OptionalLong.empty() : OptionalLong.of(epoch);
    }

    public Map<Long, Long> getBucketCountEpochByTableId() {
        return bucketCountEpochByTableId;
    }

    public Map<PhysicalTablePath, Long> getPartitionIdByPath() {
        return partitionIdByPath;
    }

    public Map<Long, Map<Integer, BucketMetadata>> getBucketMetadataMapForTables() {
        return bucketMetadataMapForTables;
    }

    public Map<Long, Map<Integer, BucketMetadata>> getBucketMetadataMapForPartitions() {
        return bucketMetadataMapForPartitions;
    }

    @VisibleForTesting
    public @Nullable ServerInfo getCoordinatorServer() {
        return coordinatorServer;
    }

    @VisibleForTesting
    public Map<Integer, ServerInfo> getAliveTabletServers() {
        return aliveTabletServers;
    }

    public boolean contains(TableBucket tableBucket) {
        if (tableBucket.getPartitionId() == null) {
            return bucketMetadataMapForTables.containsKey(tableBucket.getTableId())
                    && bucketMetadataMapForTables
                            .get(tableBucket.getTableId())
                            .containsKey(tableBucket.getBucket());
        } else {
            return bucketMetadataMapForPartitions.containsKey(tableBucket.getPartitionId())
                    && bucketMetadataMapForPartitions
                            .get(tableBucket.getPartitionId())
                            .containsKey(tableBucket.getBucket());
        }
    }
}
