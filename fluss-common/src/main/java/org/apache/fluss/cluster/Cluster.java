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

package org.apache.fluss.cluster;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * An immutable representation of a subset of the server nodes, tables, and buckets and schemas in
 * the fluss cluster.
 *
 * <p>NOTE: not all tables and buckets are included in the cluster, only used tables by writer or
 * scanner will be included.
 */
@Internal
public final class Cluster {
    @Nullable private final ServerNode coordinatorServer;
    private final Map<PhysicalTablePath, List<BucketLocation>> availableLocationsByPath;
    private final Map<TableBucket, BucketLocation> availableLocationByBucket;
    private final Map<Integer, ServerNode> aliveTabletServersById;
    private final List<ServerNode> aliveTabletServers;
    private final Map<TablePath, Long> tableIdByPath;
    private final Map<Long, TablePath> pathByTableId;
    private final Map<PhysicalTablePath, Long> partitionsIdByPath;
    private final Map<Long, String> partitionNameById;
    private final Map<TableOrPartition, Integer> bucketCountByTableOrPartition;
    private final Map<Long, Long> bucketCountEpochByTableId;
    private final Map<Long, IndexMetadata> indexMetadataById;
    private final Map<Long, Map<String, IndexMetadata>> indexMetadataByMainTableId;
    private final Map<Long, List<BucketLocation>> availableIndexLocationsById;

    /** Creates a metadata snapshot including table bucket-count epochs. */
    public Cluster(
            Map<Integer, ServerNode> aliveTabletServersById,
            @Nullable ServerNode coordinatorServer,
            Map<PhysicalTablePath, List<BucketLocation>> bucketLocationsByPath,
            Map<TablePath, Long> tableIdByPath,
            Map<PhysicalTablePath, Long> partitionsIdByPath,
            Map<TableOrPartition, Integer> bucketCountByTableOrPartition,
            Map<Long, Long> bucketCountEpochByTableId) {
        this(
                aliveTabletServersById,
                coordinatorServer,
                bucketLocationsByPath,
                tableIdByPath,
                partitionsIdByPath,
                bucketCountByTableOrPartition,
                bucketCountEpochByTableId,
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    /** Creates a snapshot with secondary index identities and their independent routes. */
    public Cluster(
            Map<Integer, ServerNode> aliveTabletServersById,
            @Nullable ServerNode coordinatorServer,
            Map<PhysicalTablePath, List<BucketLocation>> bucketLocationsByPath,
            Map<TablePath, Long> tableIdByPath,
            Map<PhysicalTablePath, Long> partitionsIdByPath,
            Map<TableOrPartition, Integer> bucketCountByTableOrPartition,
            Map<Long, Long> bucketCountEpochByTableId,
            Map<Long, IndexMetadata> indexMetadataById,
            Map<Long, List<BucketLocation>> indexBucketLocationsById) {
        this.coordinatorServer = coordinatorServer;
        this.aliveTabletServersById = Collections.unmodifiableMap(aliveTabletServersById);
        this.aliveTabletServers =
                Collections.unmodifiableList(new ArrayList<>(aliveTabletServersById.values()));
        this.tableIdByPath = Collections.unmodifiableMap(tableIdByPath);
        this.partitionsIdByPath = Collections.unmodifiableMap(partitionsIdByPath);
        this.bucketCountByTableOrPartition =
                Collections.unmodifiableMap(bucketCountByTableOrPartition);
        this.bucketCountEpochByTableId = Collections.unmodifiableMap(bucketCountEpochByTableId);

        // Index the bucket locations by table path, and index bucket location by bucket.
        // Note that this code is performance sensitive if there are a large number of buckets,
        // so we are careful to avoid unnecessary work.
        Map<TableBucket, BucketLocation> tmpAvailableLocationByBucket = new HashMap<>();
        Map<PhysicalTablePath, List<BucketLocation>> tmpAvailableLocationsByPath =
                new HashMap<>(bucketLocationsByPath.size());
        for (Map.Entry<PhysicalTablePath, List<BucketLocation>> entry :
                bucketLocationsByPath.entrySet()) {
            PhysicalTablePath physicalTablePath = entry.getKey();
            // avoid StackOverflowError on N levels UnmodifiableCollection,
            // see https://stackoverflow.com/a/29027474
            List<BucketLocation> bucketsForTable = new ArrayList<>(entry.getValue());
            // Optimise for the common case where all buckets are available.
            boolean foundUnavailableBucket = false;
            List<BucketLocation> availableBucketsForTable = new ArrayList<>(bucketsForTable.size());
            for (BucketLocation bucketLocation : bucketsForTable) {
                if (bucketLocation.getLeader() != null) {
                    tmpAvailableLocationByBucket.put(
                            bucketLocation.getTableBucket(), bucketLocation);
                    availableBucketsForTable.add(bucketLocation);
                } else {
                    foundUnavailableBucket = true;
                }
            }
            if (foundUnavailableBucket) {
                tmpAvailableLocationsByPath.put(
                        physicalTablePath, Collections.unmodifiableList(availableBucketsForTable));
            } else {
                tmpAvailableLocationsByPath.put(
                        physicalTablePath, Collections.unmodifiableList(bucketsForTable));
            }
        }

        if (indexMetadataById.isEmpty()) {
            this.indexMetadataById = Collections.emptyMap();
            this.indexMetadataByMainTableId = Collections.emptyMap();
        } else {
            this.indexMetadataById = Collections.unmodifiableMap(new HashMap<>(indexMetadataById));
            Map<Long, Map<String, IndexMetadata>> byMainTableId = new HashMap<>();
            for (IndexMetadata index : this.indexMetadataById.values()) {
                byMainTableId
                        .computeIfAbsent(index.mainTableId, ignored -> new HashMap<>())
                        .put(index.indexName, index);
            }
            byMainTableId.replaceAll((id, indexes) -> Collections.unmodifiableMap(indexes));
            this.indexMetadataByMainTableId = Collections.unmodifiableMap(byMainTableId);
        }
        if (indexBucketLocationsById.isEmpty()) {
            this.availableIndexLocationsById = Collections.emptyMap();
        } else {
            Map<Long, List<BucketLocation>> routes = new HashMap<>();
            indexBucketLocationsById.forEach(
                    (id, locations) -> {
                        List<BucketLocation> available = new ArrayList<>(locations.size());
                        for (BucketLocation location : locations) {
                            if (location.getLeader() != null) {
                                available.add(location);
                                tmpAvailableLocationByBucket.put(
                                        location.getTableBucket(), location);
                            }
                        }
                        if (!available.isEmpty()) {
                            routes.put(id, Collections.unmodifiableList(available));
                        }
                    });
            this.availableIndexLocationsById = Collections.unmodifiableMap(routes);
        }

        Map<Long, String> tmpPartitionNameById = new HashMap<>();
        for (Map.Entry<PhysicalTablePath, Long> partitionAndId : partitionsIdByPath.entrySet()) {
            tmpPartitionNameById.put(
                    partitionAndId.getValue(), partitionAndId.getKey().getPartitionName());
        }

        this.partitionNameById = Collections.unmodifiableMap(tmpPartitionNameById);
        this.availableLocationByBucket = Collections.unmodifiableMap(tmpAvailableLocationByBucket);
        this.availableLocationsByPath = Collections.unmodifiableMap(tmpAvailableLocationsByPath);

        Map<Long, TablePath> tempPathByTableId = new HashMap<>();
        tableIdByPath.forEach(((tablePath, tableId) -> tempPathByTableId.put(tableId, tablePath)));
        this.pathByTableId = Collections.unmodifiableMap(tempPathByTableId);
    }

    public Cluster invalidPhysicalTableBucketMeta(Set<PhysicalTablePath> physicalTablesToInvalid) {
        // should remove invalid tables from current availableLocationsByPath
        Map<PhysicalTablePath, List<BucketLocation>> newBucketLocationsByPath = new HashMap<>();
        // copy the metadata from current availableLocationsByPath to newBucketLocationsByPath
        // except for the tables in physicalTablesToInvalid
        for (Map.Entry<PhysicalTablePath, List<BucketLocation>> tablePathAndBucketLocations :
                availableLocationsByPath.entrySet()) {
            if (!physicalTablesToInvalid.contains(tablePathAndBucketLocations.getKey())) {
                newBucketLocationsByPath.put(
                        tablePathAndBucketLocations.getKey(),
                        new ArrayList<>(tablePathAndBucketLocations.getValue()));
            }
        }
        // resolve the invalid table or partition keys so the bucket count map can be filtered
        Set<TableOrPartition> invalidTableOrPartitions = new HashSet<>();
        for (PhysicalTablePath path : physicalTablesToInvalid) {
            if (path.getPartitionName() == null) {
                Long tableId = tableIdByPath.get(path.getTablePath());
                if (tableId != null) {
                    invalidTableOrPartitions.add(TableOrPartition.ofTable(tableId));
                }
            } else {
                Long partitionId = partitionsIdByPath.get(path);
                if (partitionId != null) {
                    invalidTableOrPartitions.add(TableOrPartition.ofPartition(partitionId));
                }
            }
        }
        Map<TableOrPartition, Integer> newBucketCountByTableOrPartition = new HashMap<>();
        for (Map.Entry<TableOrPartition, Integer> entry :
                bucketCountByTableOrPartition.entrySet()) {
            if (!invalidTableOrPartitions.contains(entry.getKey())) {
                newBucketCountByTableOrPartition.put(entry.getKey(), entry.getValue());
            }
        }
        return new Cluster(
                new HashMap<>(aliveTabletServersById),
                coordinatorServer,
                newBucketLocationsByPath,
                new HashMap<>(tableIdByPath),
                new HashMap<>(partitionsIdByPath),
                newBucketCountByTableOrPartition,
                new HashMap<>(bucketCountEpochByTableId),
                indexMetadataById,
                availableIndexLocationsById);
    }

    /** Invalidates bucket metadata and partition ID mappings for the given physical table paths. */
    public Cluster invalidPhysicalTableBucketAndPartitionMeta(
            Set<PhysicalTablePath> physicalTablesToInvalid) {
        Cluster cluster = invalidPhysicalTableBucketMeta(physicalTablesToInvalid);
        Map<PhysicalTablePath, Long> newPartitionsIdByPath = new HashMap<>(partitionsIdByPath);
        for (PhysicalTablePath physicalTablePath : physicalTablesToInvalid) {
            newPartitionsIdByPath.remove(physicalTablePath);
        }
        return new Cluster(
                new HashMap<>(aliveTabletServersById),
                coordinatorServer,
                new HashMap<>(cluster.availableLocationsByPath),
                new HashMap<>(tableIdByPath),
                newPartitionsIdByPath,
                new HashMap<>(cluster.bucketCountByTableOrPartition),
                new HashMap<>(bucketCountEpochByTableId),
                indexMetadataById,
                availableIndexLocationsById);
    }

    /** Discards only the routes, retaining the index generation and bucket count. */
    public Cluster invalidIndexBucketMeta(long indexTableId) {
        if (!availableIndexLocationsById.containsKey(indexTableId)) {
            return this;
        }
        Map<Long, List<BucketLocation>> routes = new HashMap<>(availableIndexLocationsById);
        routes.remove(indexTableId);
        return withIndexes(indexMetadataById, routes);
    }

    /** Removes the identity and routes of the given physical index table. */
    public Cluster removeIndexMetadata(long indexTableId) {
        if (!indexMetadataById.containsKey(indexTableId)
                && !availableIndexLocationsById.containsKey(indexTableId)) {
            return this;
        }
        Map<Long, IndexMetadata> indexes = new HashMap<>(indexMetadataById);
        Map<Long, List<BucketLocation>> routes = new HashMap<>(availableIndexLocationsById);
        indexes.remove(indexTableId);
        routes.remove(indexTableId);
        return withIndexes(indexes, routes);
    }

    /** Removes all index identities and routes for the given main table path. */
    public Cluster removeIndexMetadata(TablePath mainTablePath) {
        checkNotNull(mainTablePath, "mainTablePath must not be null");
        if (indexMetadataById.isEmpty()) {
            return this;
        }
        Map<Long, IndexMetadata> indexes = new HashMap<>(indexMetadataById);
        if (!indexes.values().removeIf(index -> index.getMainTablePath().equals(mainTablePath))) {
            return this;
        }
        Map<Long, List<BucketLocation>> routes = new HashMap<>(availableIndexLocationsById);
        routes.keySet().retainAll(indexes.keySet());
        return withIndexes(indexes, routes);
    }

    private Cluster withIndexes(
            Map<Long, IndexMetadata> indexes, Map<Long, List<BucketLocation>> routes) {
        return new Cluster(
                new HashMap<>(aliveTabletServersById),
                coordinatorServer,
                availableLocationsByPath,
                new HashMap<>(tableIdByPath),
                new HashMap<>(partitionsIdByPath),
                new HashMap<>(bucketCountByTableOrPartition),
                new HashMap<>(bucketCountEpochByTableId),
                indexes,
                routes);
    }

    /** Finds an index by physical ID. */
    public Optional<IndexMetadata> getIndexMetadata(long indexTableId) {
        return Optional.ofNullable(indexMetadataById.get(indexTableId));
    }

    /** Finds an index by the ID of its main table and its name. */
    public Optional<IndexMetadata> getIndexMetadata(long mainTableId, String indexName) {
        return Optional.ofNullable(
                indexMetadataByMainTableId
                        .getOrDefault(mainTableId, Collections.emptyMap())
                        .get(indexName));
    }

    /** Returns index identities by physical ID. */
    public Map<Long, IndexMetadata> getIndexMetadataById() {
        return indexMetadataById;
    }

    /** Returns available index routes by physical ID. */
    public Map<Long, List<BucketLocation>> getIndexBucketLocationsById() {
        return availableIndexLocationsById;
    }

    @Nullable
    public ServerNode getCoordinatorServer() {
        return coordinatorServer;
    }

    /**
     * @return The known set of alive tablet servers.
     */
    public Map<Integer, ServerNode> getAliveTabletServers() {
        return aliveTabletServersById;
    }

    public List<ServerNode> getAliveTabletServerList() {
        return aliveTabletServers;
    }

    /** Get the table path for this table id. */
    public Optional<TablePath> getTablePath(long tableId) {
        return Optional.ofNullable(pathByTableId.get(tableId));
    }

    public TablePath getTablePathOrElseThrow(long tableId) {
        return getTablePath(tableId)
                .orElseThrow(
                        () ->
                                new IllegalArgumentException(
                                        "table path not found for tableId "
                                                + tableId
                                                + " in cluster"));
    }

    /** Get the bucket location for this table-bucket. */
    public Optional<BucketLocation> getBucketLocation(TableBucket tableBucket) {
        return Optional.ofNullable(availableLocationByBucket.get(tableBucket));
    }

    /** Get alive tablet server by id. */
    public Optional<ServerNode> getAliveTabletServerById(int serverId) {
        return Optional.ofNullable(aliveTabletServersById.get(serverId));
    }

    /** Get the tablet server by id. */
    @Nullable
    public ServerNode getTabletServer(int id) {
        return aliveTabletServersById.getOrDefault(id, null);
    }

    /** Get one random tablet server. */
    @Nullable
    public ServerNode getRandomTabletServer() {
        // TODO this method need to get one tablet server according to the load.
        List<ServerNode> serverNodes = new ArrayList<>(aliveTabletServersById.values());
        if (serverNodes.isEmpty()) {
            return null;
        }

        int index = ThreadLocalRandom.current().nextInt(serverNodes.size());
        return serverNodes.get(index);
    }

    /** Get the list of available buckets for this table/partition. */
    public List<BucketLocation> getAvailableBucketsForPhysicalTablePath(
            PhysicalTablePath physicalTablePath) {
        return availableLocationsByPath.getOrDefault(physicalTablePath, Collections.emptyList());
    }

    public Optional<Long> getTableId(TablePath tablePath) {
        return Optional.ofNullable(tableIdByPath.get(tablePath));
    }

    /** Get the partition id for this partition. */
    public Optional<Long> getPartitionId(PhysicalTablePath physicalTablePath) {
        return Optional.ofNullable(partitionsIdByPath.get(physicalTablePath));
    }

    /**
     * Resolve a {@link PhysicalTablePath} to its current {@link TablePartition} (tableId +
     * partitionId) from this snapshot. Retained for name resolution; the actual bucket-count lookup
     * uses {@link #getBucketCount(TableOrPartition)}. Resolving both ids from the same snapshot
     * avoids combining a stale tableId/partitionId with a newer one after a replacement.
     */
    public Optional<TablePartition> getTablePartition(PhysicalTablePath physicalTablePath) {
        Long partitionId = partitionsIdByPath.get(physicalTablePath);
        if (partitionId == null) {
            return Optional.empty();
        }
        Long tableId = tableIdByPath.get(physicalTablePath.getTablePath());
        if (tableId == null) {
            return Optional.empty();
        }
        return Optional.of(new TablePartition(tableId, partitionId));
    }

    public TableBucket getTableBucket(
            long tableId, PhysicalTablePath physicalTablePath, int bucketId) {
        if (physicalTablePath.getPartitionName() != null) {
            Long partitionId = getPartitionIdOrElseThrow(physicalTablePath);
            return new TableBucket(tableId, partitionId, bucketId);
        } else {
            return new TableBucket(tableId, bucketId);
        }
    }

    public long getPartitionIdOrElseThrow(PhysicalTablePath physicalTablePath) {
        Long partitionId = partitionsIdByPath.get(physicalTablePath);
        if (partitionId == null) {
            throw new PartitionNotExistException(
                    String.format("%s not found in cluster.", physicalTablePath));
        }
        return partitionId;
    }

    public String getPartitionNameOrElseThrow(long partitionId) {
        String partition = partitionNameById.get(partitionId);
        if (partition == null) {
            throw new PartitionNotExistException(
                    String.format(
                            "The partition's name for partition id: %d is not found in cluster.",
                            partitionId));
        }
        return partition;
    }

    public Optional<String> getPartitionName(long partitionId) {
        return Optional.ofNullable(partitionNameById.get(partitionId));
    }

    /** Get the table path to table id map. */
    public Map<TablePath, Long> getTableIdByPath() {
        return tableIdByPath;
    }

    /** Get the bucket by a physical table path. */
    public Map<PhysicalTablePath, List<BucketLocation>> getBucketLocationsByPath() {
        return availableLocationsByPath;
    }

    public Map<PhysicalTablePath, Long> getPartitionIdByPath() {
        return partitionsIdByPath;
    }

    /**
     * Get the actual bucket count for the given table or partition. Returns empty if its bucket
     * layout is not available yet.
     */
    public Optional<Integer> getBucketCount(TableOrPartition tableOrPartition) {
        return Optional.ofNullable(bucketCountByTableOrPartition.get(tableOrPartition));
    }

    /**
     * Get the actual bucket count for the given table or partition, throwing an exception if its
     * bucket layout is not available yet.
     */
    public int getBucketCountOrElseThrow(TableOrPartition tableOrPartition) {
        return getBucketCount(tableOrPartition)
                .orElseThrow(
                        () ->
                                new IllegalStateException(
                                        "Bucket count is unavailable for " + tableOrPartition));
    }

    /**
     * Gets the actual bucket count for the given table or partition, falling back to the
     * table-level count when the table has never been rescaled.
     */
    public int getBucketCountOrFallback(TableInfo tableInfo, @Nullable Long partitionId) {
        TableOrPartition tableOrPartition =
                TableOrPartition.of(tableInfo.getTableId(), partitionId);
        Integer bucketCount = bucketCountByTableOrPartition.get(tableOrPartition);
        if (bucketCount != null) {
            return bucketCount;
        }
        long bucketCountEpoch =
                Math.max(
                        tableInfo.getBucketCountEpoch(),
                        getBucketCountEpoch(tableInfo.getTableId()).orElse(0L));
        if (bucketCountEpoch > 0) {
            throw new InvalidBucketRoutingException(
                    "Routing bucket count is unavailable for "
                            + tableOrPartition
                            + " at bucketCountEpoch "
                            + bucketCountEpoch
                            + "; refusing to fall back to the table-level count.");
        }
        return tableInfo.getNumBuckets();
    }

    /** Get the table or partition to bucket count map. */
    public Map<TableOrPartition, Integer> getBucketCountByTableOrPartition() {
        return bucketCountByTableOrPartition;
    }

    /** Returns the known bucket-count epoch for a table. */
    public OptionalLong getBucketCountEpoch(long tableId) {
        Long epoch = bucketCountEpochByTableId.get(tableId);
        return epoch == null ? OptionalLong.empty() : OptionalLong.of(epoch);
    }

    /** Returns the table bucket-count epochs in this snapshot. */
    public Map<Long, Long> getBucketCountEpochByTableId() {
        return bucketCountEpochByTableId;
    }

    /** Create an empty cluster instance with no nodes and no table-buckets. */
    public static Cluster empty() {
        return new Cluster(
                Collections.emptyMap(),
                null,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    /** Returns the cached leader of an index bucket, or null if unavailable. */
    public @Nullable Integer leaderForIndex(long indexTableId, int bucketId) {
        return leaderFor(new TableBucket(indexTableId, bucketId));
    }

    /** Get the current leader for the given table-bucket. */
    public @Nullable Integer leaderFor(TableBucket tableBucket) {
        BucketLocation location = availableLocationByBucket.get(tableBucket);
        if (location == null) {
            return null;
        } else {
            return location.getLeader();
        }
    }

    /** Identifies a physical index, its main table and its fixed bucket count. */
    @Internal
    public static final class IndexMetadata {
        private final long indexTableId;
        private final long mainTableId;
        private final TablePath mainTablePath;
        private final String indexName;
        private final int bucketCount;

        /** Creates a resolved index. */
        public IndexMetadata(
                long indexTableId,
                long mainTableId,
                TablePath mainTablePath,
                String indexName,
                int bucketCount) {
            this.indexTableId = indexTableId;
            this.mainTableId = mainTableId;
            this.mainTablePath = checkNotNull(mainTablePath, "mainTablePath must not be null");
            this.indexName = checkNotNull(indexName, "indexName must not be null");
            checkArgument(!indexName.isEmpty(), "indexName must not be empty");
            checkArgument(bucketCount > 0, "bucketCount must be positive");
            this.bucketCount = bucketCount;
        }

        /** Returns the physical index ID. */
        public long getIndexTableId() {
            return indexTableId;
        }

        /** Returns the table ID of the owning main table. */
        public long getMainTableId() {
            return mainTableId;
        }

        /** Returns the path of the main table. */
        public TablePath getMainTablePath() {
            return mainTablePath;
        }

        /** Returns the declared index name. */
        public String getIndexName() {
            return indexName;
        }

        /** Returns the bucket count regardless of leader availability. */
        public int getBucketCount() {
            return bucketCount;
        }

        @Override
        public boolean equals(Object obj) {
            if (!(obj instanceof IndexMetadata)) {
                return false;
            }
            IndexMetadata other = (IndexMetadata) obj;
            return indexTableId == other.indexTableId
                    && mainTableId == other.mainTableId
                    && bucketCount == other.bucketCount
                    && mainTablePath.equals(other.mainTablePath)
                    && indexName.equals(other.indexName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(indexTableId, mainTableId, mainTablePath, indexName, bucketCount);
        }

        @Override
        public String toString() {
            return "IndexMetadata{indexTableId="
                    + indexTableId
                    + ", mainTableId="
                    + mainTableId
                    + ", mainTablePath="
                    + mainTablePath
                    + ", indexName="
                    + indexName
                    + ", bucketCount="
                    + bucketCount
                    + "}";
        }
    }
}
