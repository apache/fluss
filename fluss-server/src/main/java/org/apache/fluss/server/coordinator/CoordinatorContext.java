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
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.statemachine.BucketState;
import org.apache.fluss.server.coordinator.statemachine.ReplicaState;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.zk.ZkEpoch;
import org.apache.fluss.server.zk.data.CoordinatorAddress;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** A context for {@link CoordinatorServer}, maintaining necessary objects in memory. */
@NotThreadSafe
public class CoordinatorContext {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorContext.class);

    public static final int INITIAL_COORDINATOR_EPOCH = 0;
    public static final int INITIAL_COORDINATOR_EPOCH_ZK_VERSION = 0;

    // for simplicity, we just use retry time, may consider make it a configurable value
    // and use combine retry times and retry delay
    public static final int DELETE_TRY_TIMES = 5;

    private int offlineBucketCount = 0;

    // a map from the tablet replica to the delete fail number,
    // once the delete fail number is greater than DELETE_TRY_TIMES, we consider it as
    // a success deletion.
    private final Map<TableBucketReplica, Integer> failDeleteNumbers = new HashMap<>();

    // coordinator id -> registered address, for all live coordinators including the active one
    private final Map<String, CoordinatorAddress> liveCoordinatorServers = new HashMap<>();
    private final Map<Integer, ServerInfo> liveTabletServers = new HashMap<>();
    // Written on the coordinator event thread, published atomically for RPC admission checks.
    // A new registration blocks creation until both index RPC requirements are confirmed.
    private volatile Set<Integer> indexCreationBlockers = Collections.emptySet();
    private final Set<Integer> indexedReplicaRoleServers = new HashSet<>();
    private final Set<Integer> shuttingDownTabletServers = new HashSet<>();

    // a map from the table bucket to the state of the bucket.
    private final Map<TableBucket, BucketState> bucketStates = new HashMap<>();
    // a map from the replica of the table bucket to the state of the bucket
    private final Map<TableBucketReplica, ReplicaState> replicaStates = new HashMap<>();

    // a map of table assignment, table_id -> <bucket, bucket_replicas>
    private final Map<Long, Map<Integer, List<Integer>>> tableAssignments = new HashMap<>();

    // a map of partition assignment, <table_id, partition_id> -> <bucket, bucket_replicas>
    private final Map<TablePartition, Map<Integer, List<Integer>>> partitionAssignments =
            new HashMap<>();
    private final Map<TablePartition, Integer> partitionBucketCounts = new HashMap<>();
    // a map from partition_id -> physicalTablePath
    private final Map<Long, PhysicalTablePath> pathByPartitionId = new HashMap<>();
    private final Map<PhysicalTablePath, Long> partitionIdByPath = new HashMap<>();
    private final Map<Long, PartitionInfo> partitionInfoById = new HashMap<>();

    // a map from table_id to the table path
    private final Map<Long, TablePath> tablePathById = new HashMap<>();
    private final Map<TablePath, Long> tableIdByPath = new HashMap<>();
    private final Map<Long, TableInfo> tableInfoById = new HashMap<>();

    // A lost multi reply also loses its zxid. Even a role read on reconnect can precede the
    // publication until the server-side version check confirms its outcome.
    private final Set<TableBucket> unverifiedBulkLoadBuckets = new HashSet<>();
    private final Map<TableBucket, LeaderAndIsr> bucketLeaderAndIsr = new HashMap<>();
    private final Set<TableBucket> kvBuckets = new HashSet<>();
    private final Set<Long> tablesToBeDeleted = new HashSet<>();

    private final Set<TablePartition> partitionsToBeDeleted = new HashSet<>();

    /**
     * A mapping from tablet server to offline buckets. When the leader replica of a table bucket
     * become offline, we'll put the entry tablet_server_id -> table_bucket to this map so that we
     * won't elect the tablet server as the leader again in re-election. We'll remove the key
     * tablet_server_id after the tablet server become alive or dead.
     */
    private final Map<Integer, Set<TableBucket>> replicasOnOffline = new HashMap<>();

    /**
     * Tracks buckets where a leader change has been dispatched (via NotifyLeaderAndIsr) but not yet
     * confirmed by the target server. A bucket enters this set when we send the notification and
     * leaves it when the target server successfully responds confirming it is the leader.
     */
    private final Set<TableBucket> pendingLeaderActivationBuckets = new HashSet<>();

    /** A mapping from tabletServers to server tag. */
    private final Map<Integer, ServerTag> serverTags = new HashMap<>();

    /**
     * The epoch of the coordinator, which will be incremented whenever the coordinator is elected
     * or re-elected.
     */
    private final int coordinatorEpoch;

    /**
     * The coordinator epoch zk version is the zk version when the coordinator epoch is updated in
     * Zookeeper.
     */
    private final int coordinatorEpochZkVersion;

    private ServerInfo coordinatorServerInfo = null;

    /** The id of the active coordinator, used to tell it apart from the standby coordinators. */
    @Nullable private String coordinatorServerId = null;

    public CoordinatorContext(ZkEpoch zkEpoch) {
        this.coordinatorEpoch = zkEpoch.getCoordinatorEpoch();
        this.coordinatorEpochZkVersion = zkEpoch.getCoordinatorEpochZkVersion();
    }

    public int getCoordinatorEpoch() {
        return coordinatorEpoch;
    }

    public int getCoordinatorZkVersion() {
        return coordinatorEpochZkVersion;
    }

    public Set<String> getLiveCoordinatorServers() {
        return Collections.unmodifiableSet(liveCoordinatorServers.keySet());
    }

    public void setLiveCoordinators(Collection<CoordinatorAddress> servers) {
        liveCoordinatorServers.clear();
        servers.forEach(this::addLiveCoordinator);
    }

    public void addLiveCoordinator(CoordinatorAddress server) {
        this.liveCoordinatorServers.put(server.getId(), server);
    }

    public void removeLiveCoordinator(String serverId) {
        this.liveCoordinatorServers.remove(serverId);
    }

    public Map<Integer, ServerInfo> getLiveTabletServers() {
        return liveTabletServers;
    }

    public Set<Integer> liveTabletServerSet() {
        Set<Integer> liveTabletServers = new HashSet<>();
        for (Integer brokerId : this.liveTabletServers.keySet()) {
            if (!shuttingDownTabletServers.contains(brokerId)) {
                liveTabletServers.add(brokerId);
            }
        }
        return liveTabletServers;
    }

    public Set<Integer> shuttingDownTabletServers() {
        return shuttingDownTabletServers;
    }

    public Set<Integer> liveOrShuttingDownTabletServers() {
        return liveTabletServers.keySet();
    }

    @VisibleForTesting
    public void setLiveTabletServers(List<ServerInfo> servers) {
        Set<Integer> unknown = new TreeSet<>();
        servers.forEach(server -> unknown.add(server.id()));
        indexCreationBlockers = unknown;
        indexedReplicaRoleServers.clear();
        liveTabletServers.clear();
        servers.forEach(server -> liveTabletServers.put(server.id(), server));
    }

    public ServerInfo getCoordinatorServerInfo() {
        return coordinatorServerInfo;
    }

    public void setCoordinatorServerInfo(ServerInfo coordinatorServerInfo) {
        this.coordinatorServerInfo = coordinatorServerInfo;
    }

    public void setCoordinatorServerId(String coordinatorServerId) {
        this.coordinatorServerId = coordinatorServerId;
    }

    /**
     * Returns the live coordinators other than the active one, sorted by coordinator id. A
     * coordinator is live while its registration in ZooKeeper exists; this does not imply that it
     * is ready to take over leadership.
     */
    public List<CoordinatorAddress> getCoordinatorStandbys() {
        return liveCoordinatorServers.values().stream()
                .filter(server -> !server.getId().equals(coordinatorServerId))
                .sorted(Comparator.comparing(CoordinatorAddress::getId))
                .collect(Collectors.toList());
    }

    public void addLiveTabletServer(ServerInfo serverInfo) {
        setBlocksIndexCreation(serverInfo.id(), true);
        indexedReplicaRoleServers.remove(serverInfo.id());
        this.liveTabletServers.put(serverInfo.id(), serverInfo);
    }

    public void removeLiveTabletServer(int serverId) {
        this.liveTabletServers.remove(serverId);
        indexedReplicaRoleServers.remove(serverId);
        setBlocksIndexCreation(serverId, false);
    }

    /** Records capabilities of the current registration and detects newly enabled indexed roles. */
    public boolean updateTabletServerIndexSupport(
            ServerInfo registration, boolean supportsPutIndex, boolean supportsIndexedRoles) {
        int serverId = registration.id();
        if (liveTabletServers.get(serverId) != registration) {
            return false;
        }
        setBlocksIndexCreation(serverId, !supportsPutIndex || !supportsIndexedRoles);
        if (supportsIndexedRoles) {
            return indexedReplicaRoleServers.add(serverId);
        }
        indexedReplicaRoleServers.remove(serverId);
        return false;
    }

    /** Returns whether a bucket belongs to an indexed main table or its internal Index Table. */
    public boolean requiresIndexedReplicaRoles(TableBucket tableBucket) {
        TableInfo tableInfo = getTableInfoById(tableBucket.getTableId());
        return tableInfo != null
                && (tableInfo.isIndexTable() || !tableInfo.getSchema().getIndexes().isEmpty());
    }

    /** Returns whether the current registration supports indexed replica role notifications. */
    public boolean supportsIndexedReplicaRoles(int serverId) {
        return indexedReplicaRoleServers.contains(serverId);
    }

    /** Replica liveness and protocol capability are independent during capability discovery. */
    public boolean isReplicaEligibleForLeadership(int serverId, TableBucket tableBucket) {
        return isReplicaOnline(serverId, tableBucket)
                && (!requiresIndexedReplicaRoles(tableBucket)
                        || supportsIndexedReplicaRoles(serverId));
    }

    private void setBlocksIndexCreation(int serverId, boolean blocked) {
        if (indexCreationBlockers.contains(serverId) == blocked) {
            return;
        }
        Set<Integer> updated = new TreeSet<>(indexCreationBlockers);
        if (blocked) {
            updated.add(serverId);
        } else {
            updated.remove(serverId);
        }
        indexCreationBlockers = updated;
    }

    /** Checks the published live-node snapshot. Safe to call from RPC threads. */
    public void checkIndexTableCreationSupported() {
        Set<Integer> unsupported = indexCreationBlockers;
        if (!unsupported.isEmpty()) {
            throw new InvalidTableException(
                    "Cannot create a table with secondary indexes: "
                            + "TabletServers "
                            + unsupported
                            + " have not confirmed support for PUT_INDEX v0 and NOTIFY_LEADER_AND_ISR v1.");
        }
    }

    public boolean isReplicaOnline(int serverId, TableBucket tableBucket) {
        return liveTabletServerSet().contains(serverId)
                && !replicasOnOffline
                        .getOrDefault(serverId, Collections.emptySet())
                        .contains(tableBucket);
    }

    public int getOfflineBucketCount() {
        return offlineBucketCount;
    }

    public void addOfflineBucketInServer(TableBucket tableBucket, int serverId) {
        Set<TableBucket> tableBuckets =
                replicasOnOffline.computeIfAbsent(serverId, (k) -> new HashSet<>());
        tableBuckets.add(tableBucket);
    }

    public void removeOfflineBucketInServer(int serverId) {
        replicasOnOffline.remove(serverId);
    }

    /** Removes the offline marker for one table bucket on the given tablet server. */
    public void removeOfflineBucketInServer(TableBucket tableBucket, int serverId) {
        Set<TableBucket> tableBuckets = replicasOnOffline.get(serverId);
        if (tableBuckets == null) {
            return;
        }
        tableBuckets.remove(tableBucket);
        if (tableBuckets.isEmpty()) {
            replicasOnOffline.remove(serverId);
        }
    }

    /**
     * Returns offline replicas that are on live tablet servers.
     *
     * <p>The {@code replicasOnOffline} map is part of {@link #isReplicaOnline(int, TableBucket)},
     * so replicas in it are filtered out from leader election even when their tablet server is
     * still live.
     */
    public Set<TableBucketReplica> offlineReplicasOnLiveTabletServers() {
        Set<Integer> liveTabletServers = liveTabletServerSet();
        Set<TableBucketReplica> offlineReplicas = new HashSet<>();
        for (Map.Entry<Integer, Set<TableBucket>> entry : replicasOnOffline.entrySet()) {
            int serverId = entry.getKey();
            if (!liveTabletServers.contains(serverId)) {
                continue;
            }
            for (TableBucket tableBucket : entry.getValue()) {
                offlineReplicas.add(new TableBucketReplica(tableBucket, serverId));
            }
        }
        return offlineReplicas;
    }

    // ---- Pending leader activation tracking (for Cluster Health API) ----

    public void addPendingLeaderActivation(TableBucket bucket) {
        pendingLeaderActivationBuckets.add(bucket);
    }

    public void addPendingLeaderActivations(Collection<TableBucket> buckets) {
        pendingLeaderActivationBuckets.addAll(buckets);
    }

    public void clearPendingLeaderActivation(TableBucket bucket) {
        pendingLeaderActivationBuckets.remove(bucket);
    }

    /**
     * Returns whether the given bucket has an active leader. A leader is considered active when:
     *
     * <ul>
     *   <li>A LeaderAndIsr record exists for the bucket
     *   <li>The leader is not {@link LeaderAndIsr#NO_LEADER}
     *   <li>The leader's tablet server is alive
     *   <li>An indexed bucket has not been marked offline
     *   <li>The bucket is not pending leader activation confirmation
     * </ul>
     */
    public boolean isLeaderActive(TableBucket bucket) {
        return getBucketLeaderAndIsr(bucket)
                .map(
                        lai ->
                                lai.leader() != LeaderAndIsr.NO_LEADER
                                        && liveTabletServers.containsKey(lai.leader())
                                        && (getBucketState(bucket) != BucketState.OfflineBucket
                                                || !requiresIndexedReplicaRoles(bucket))
                                        && !pendingLeaderActivationBuckets.contains(bucket))
                .orElse(false);
    }

    public Set<TableBucket> getPendingLeaderActivationBuckets() {
        return Collections.unmodifiableSet(pendingLeaderActivationBuckets);
    }

    public void removeFromPendingLeaderActivations(Set<TableBucket> buckets) {
        pendingLeaderActivationBuckets.removeAll(buckets);
    }

    public Map<Long, TablePath> allTables() {
        return tablePathById;
    }

    /**
     * Returns the number of lake tables (tables with datalake enabled) in the cluster.
     *
     * @return the count of lake tables
     */
    public int getLakeTableCount() {
        int count = 0;
        for (TableInfo tableInfo : tableInfoById.values()) {
            if (tableInfo.getTableConfig().isDataLakeEnabled()) {
                count++;
            }
        }
        return count;
    }

    public Set<TableBucket> getAllBuckets() {
        Set<TableBucket> allBuckets = new HashSet<>();
        for (Map.Entry<Long, Map<Integer, List<Integer>>> tableAssign :
                tableAssignments.entrySet()) {
            long tableId = tableAssign.getKey();
            tableAssign
                    .getValue()
                    .keySet()
                    .forEach((bucket) -> allBuckets.add(new TableBucket(tableId, bucket)));
        }
        for (Map.Entry<TablePartition, Map<Integer, List<Integer>>> partitionAssign :
                partitionAssignments.entrySet()) {
            TablePartition tablePartition = partitionAssign.getKey();
            partitionAssign
                    .getValue()
                    .keySet()
                    .forEach(
                            (bucket) ->
                                    allBuckets.add(
                                            new TableBucket(
                                                    tablePartition.getTableId(),
                                                    tablePartition.getPartitionId(),
                                                    bucket)));
        }
        return allBuckets;
    }

    /** Idempotently adds buckets observed as KV buckets. */
    public void addKvBuckets(Collection<TableBucket> tableBuckets) {
        kvBuckets.addAll(tableBuckets);
    }

    /** Idempotently removes buckets that are no longer observed as KV buckets. */
    public void removeKvBuckets(Collection<TableBucket> tableBuckets) {
        kvBuckets.removeAll(tableBuckets);
    }

    /** Returns the number of KV buckets currently observed by the Coordinator. */
    public long getKvBucketCount() {
        return kvBuckets.size();
    }

    public Set<TableBucketReplica> replicasOnTabletServer(int server) {
        Set<TableBucketReplica> replicasInServer = new HashSet<>();
        tableAssignments.forEach(
                // iterate all tables
                (tableId, assignments) ->
                        // iterate all buckets
                        assignments.forEach(
                                (bucket, replicas) -> {
                                    if (replicas.contains(server)) {
                                        replicasInServer.add(
                                                new TableBucketReplica(
                                                        new TableBucket(tableId, bucket), server));
                                    }
                                }));
        // Iterate over partitioned tables
        partitionAssignments.forEach(
                (tablePartition, assignments) ->
                        assignments.forEach(
                                (bucket, replicas) -> {
                                    if (replicas.contains(server)) {
                                        replicasInServer.add(
                                                new TableBucketReplica(
                                                        new TableBucket(
                                                                tablePartition.getTableId(),
                                                                tablePartition.getPartitionId(),
                                                                bucket),
                                                        server));
                                    }
                                }));
        return replicasInServer;
    }

    public void putTablePath(long tableId, TablePath tablePath) {
        this.tablePathById.put(tableId, tablePath);
        this.tableIdByPath.put(tablePath, tableId);
    }

    public void putTableInfo(TableInfo tableInfo) {
        this.tableInfoById.put(tableInfo.getTableId(), tableInfo);
    }

    public void putPartition(
            long partitionId, PhysicalTablePath physicalTablePath, PartitionInfo partitionInfo) {
        this.pathByPartitionId.put(partitionId, physicalTablePath);
        this.partitionIdByPath.put(physicalTablePath, partitionId);
        this.partitionInfoById.put(partitionId, partitionInfo);
    }

    /** Stores a partition's logical count independently of its bucket locations. */
    public void putPartitionBucketCount(TablePartition partition, int bucketCount) {
        partitionBucketCounts.put(partition, bucketCount);
    }

    /** Returns the partition's registered count, or null before it has been loaded. */
    public @Nullable Integer getPartitionBucketCount(TablePartition partition) {
        return partitionBucketCounts.get(partition);
    }

    public TableInfo getTableInfoById(long tableId) {
        return this.tableInfoById.get(tableId);
    }

    public TablePath getTablePathById(long tableId) {
        return this.tablePathById.get(tableId);
    }

    public Long getTableIdByPath(TablePath tablePath) {
        return tableIdByPath.getOrDefault(tablePath, TableInfo.UNKNOWN_TABLE_ID);
    }

    public boolean containsTableId(long tableId) {
        return this.tablePathById.containsKey(tableId);
    }

    public boolean containsPartitionId(long partitionId) {
        return this.pathByPartitionId.containsKey(partitionId);
    }

    public @Nullable String getPartitionName(long partitionId) {
        PhysicalTablePath physicalTablePath = pathByPartitionId.get(partitionId);
        if (physicalTablePath == null) {
            return null;
        } else {
            return physicalTablePath.getPartitionName();
        }
    }

    public Optional<PhysicalTablePath> getPhysicalTablePath(long partitionId) {
        return Optional.ofNullable(pathByPartitionId.get(partitionId));
    }

    public Optional<Long> getPartitionId(PhysicalTablePath physicalTablePath) {
        return Optional.ofNullable(partitionIdByPath.get(physicalTablePath));
    }

    public PartitionInfo getPartitionInfoById(long partitionId) {
        return partitionInfoById.get(partitionId);
    }

    public Map<Integer, List<Integer>> getTableAssignment(long tableId) {
        return tableAssignments.getOrDefault(tableId, Collections.emptyMap());
    }

    public Map<Integer, List<Integer>> getPartitionAssignment(TablePartition tablePartition) {
        return partitionAssignments.getOrDefault(tablePartition, Collections.emptyMap());
    }

    public void updateBucketReplicaAssignment(
            TableBucket tableBucket, List<Integer> replicaAssignment) {
        Map<Integer, List<Integer>> assignments;
        if (tableBucket.getPartitionId() == null) {
            assignments =
                    tableAssignments.computeIfAbsent(
                            tableBucket.getTableId(), (k) -> new HashMap<>());
        } else {
            assignments =
                    partitionAssignments.computeIfAbsent(
                            new TablePartition(
                                    tableBucket.getTableId(), tableBucket.getPartitionId()),
                            (k) -> new HashMap<>());
        }
        assignments.put(tableBucket.getBucket(), replicaAssignment);
    }

    public List<Integer> getAssignment(TableBucket tableBucket) {
        Map<Integer, List<Integer>> assignments;
        if (tableBucket.getPartitionId() == null) {
            assignments = tableAssignments.get(tableBucket.getTableId());
        } else {
            assignments =
                    partitionAssignments.get(
                            new TablePartition(
                                    tableBucket.getTableId(), tableBucket.getPartitionId()));
        }
        if (assignments != null) {
            return assignments.getOrDefault(tableBucket.getBucket(), Collections.emptyList());
        } else {
            return Collections.emptyList();
        }
    }

    public List<Integer> getFollowers(TableBucket tableBucket, Integer leaderReplica) {
        List<Integer> replicas = new ArrayList<>(getAssignment(tableBucket));
        // remove leaderReplica
        replicas.remove(leaderReplica);
        return replicas;
    }

    public Map<TableBucket, BucketState> getBucketStates() {
        return bucketStates;
    }

    public Set<TableBucketReplica> getBucketReplicas(Set<TableBucket> tableBuckets) {
        return tableBuckets.stream()
                .flatMap(
                        tableBucket ->
                                getAssignment(tableBucket).stream()
                                        .map(
                                                replica ->
                                                        new TableBucketReplica(
                                                                tableBucket, replica)))
                .collect(Collectors.toSet());
    }

    public Map<TableBucketReplica, ReplicaState> getReplicaStates() {
        return replicaStates;
    }

    public ReplicaState getReplicaState(TableBucketReplica replica) {
        return replicaStates.get(replica);
    }

    public void putReplicaStateIfNotExists(TableBucketReplica replica, ReplicaState state) {
        replicaStates.putIfAbsent(replica, state);
    }

    public ReplicaState putReplicaState(TableBucketReplica replica, ReplicaState state) {
        return replicaStates.put(replica, state);
    }

    public ReplicaState removeReplicaState(TableBucketReplica replica) {
        return replicaStates.remove(replica);
    }

    public Set<TableBucket> getAllBucketsForTable(long tableId) {
        Set<TableBucket> tableBuckets = new HashSet<>();
        tableAssignments
                .getOrDefault(tableId, Collections.emptyMap())
                .keySet()
                .forEach(bucket -> tableBuckets.add(new TableBucket(tableId, bucket)));
        return tableBuckets;
    }

    public Set<TableBucket> getAllBucketsForPartition(long tableId, long partitionId) {
        Set<TableBucket> tableBuckets = new HashSet<>();
        TablePartition tablePartition = new TablePartition(tableId, partitionId);
        partitionAssignments
                .getOrDefault(tablePartition, Collections.emptyMap())
                .keySet()
                .forEach(bucket -> tableBuckets.add(new TableBucket(tableId, partitionId, bucket)));
        return tableBuckets;
    }

    public Set<TableBucketReplica> getAllReplicasForTable(long tableId) {
        Set<TableBucketReplica> allReplicas = new HashSet<>();
        tableAssignments
                .getOrDefault(tableId, Collections.emptyMap())
                .forEach(
                        (bucket, replicas) -> {
                            TableBucket tableBucket = new TableBucket(tableId, bucket);
                            for (int replica : replicas) {
                                allReplicas.add(new TableBucketReplica(tableBucket, replica));
                            }
                        });
        return allReplicas;
    }

    public Set<TableBucketReplica> getAllReplicasForPartition(long tableId, long partitionId) {
        Set<TableBucketReplica> allReplicas = new HashSet<>();
        TablePartition tablePartition = new TablePartition(tableId, partitionId);
        partitionAssignments
                .getOrDefault(tablePartition, Collections.emptyMap())
                .forEach(
                        (bucket, replicas) -> {
                            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);
                            for (int replica : replicas) {
                                allReplicas.add(new TableBucketReplica(tableBucket, replica));
                            }
                        });
        return allReplicas;
    }

    public boolean hasPartitionsToDelete(long tableId) {
        return partitionsToBeDeleted.stream()
                .anyMatch(partition -> partition.getTableId() == tableId);
    }

    /**
     * Pick up the replicas that should retry delete and replicas that considered as success delete.
     *
     * @return A tuple of retry delete replicas and success delete replicas
     */
    public Tuple2<Set<TableBucketReplica>, Set<TableBucketReplica>>
            retryDeleteAndSuccessDeleteReplicas(Collection<TableBucketReplica> failDeleteReplicas) {
        Set<TableBucketReplica> retryDeleteReplicas = new HashSet<>();
        Set<TableBucketReplica> successDeleteReplicas = new HashSet<>();
        for (TableBucketReplica tableBucketReplica : failDeleteReplicas) {
            if (failDeleteNumbers.getOrDefault(tableBucketReplica, 0) >= DELETE_TRY_TIMES) {
                // if the current fail number is greater or equal than the threshold, we will
                // consider it as success delete
                LOG.warn(
                        "Delete replica {} failed, retry times is equal to the max retry times {},"
                                + " just mark it as a successful replica deletion directly.",
                        tableBucketReplica,
                        DELETE_TRY_TIMES);
                failDeleteNumbers.remove(tableBucketReplica);
                successDeleteReplicas.add(tableBucketReplica);
            } else {
                // increment the fail number
                failDeleteNumbers.merge(tableBucketReplica, 1, Integer::sum);
                LOG.warn(
                        "Delete replica {} failed, retry times = {}.",
                        tableBucketReplica,
                        failDeleteNumbers.get(tableBucketReplica));
                retryDeleteReplicas.add(tableBucketReplica);
            }
        }
        return Tuple2.of(retryDeleteReplicas, successDeleteReplicas);
    }

    /** Clear fail delete number for the given replicas. */
    public void clearFailDeleteNumbers(Collection<TableBucketReplica> replicas) {
        for (TableBucketReplica tableBucketReplica : replicas) {
            failDeleteNumbers.remove(tableBucketReplica);
        }
    }

    @VisibleForTesting
    protected int replicaCounts(long tableId) {
        return getTableAssignment(tableId).values().stream().mapToInt(List::size).sum();
    }

    @VisibleForTesting
    protected int replicaCounts(TablePartition tablePartition) {
        return getPartitionAssignment(tablePartition).values().stream().mapToInt(List::size).sum();
    }

    public boolean isAnyReplicaInState(long tableId, ReplicaState replicaState) {
        return getAllReplicasForTable(tableId).stream()
                .anyMatch(replica -> getReplicaState(replica) == replicaState);
    }

    public boolean isAnyReplicaInState(TablePartition tablePartition, ReplicaState replicaState) {
        return getAllReplicasForPartition(
                        tablePartition.getTableId(), tablePartition.getPartitionId())
                .stream()
                .anyMatch(replica -> getReplicaState(replica) == replicaState);
    }

    public boolean areAllReplicasInState(long tableId, ReplicaState replicaState) {
        return getAllReplicasForTable(tableId).stream()
                .allMatch(replica -> getReplicaState(replica) == replicaState);
    }

    public boolean areAllReplicasInState(TablePartition tablePartition, ReplicaState replicaState) {
        return getAllReplicasForPartition(
                        tablePartition.getTableId(), tablePartition.getPartitionId())
                .stream()
                .allMatch(replica -> getReplicaState(replica) == replicaState);
    }

    public BucketState removeBucketState(TableBucket tableBucket) {
        return bucketStates.remove(tableBucket);
    }

    public Set<TableBucket> bucketsInStates(Set<BucketState> states) {
        return bucketStates.entrySet().stream()
                .filter(entry -> states.contains(entry.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    public BucketState putBucketState(TableBucket tableBucket, BucketState targetState) {
        BucketState currentState = bucketStates.put(tableBucket, targetState);
        updateBucketStateMetrics(tableBucket, currentState, targetState);
        return currentState;
    }

    private void updateBucketStateMetrics(
            TableBucket tableBucket, BucketState currentState, BucketState targetState) {
        if (!isToBeDeleted(tableBucket)) {
            if (currentState != BucketState.OfflineBucket
                    && targetState == BucketState.OfflineBucket) {
                offlineBucketCount += 1;
            } else if (currentState == BucketState.OfflineBucket
                    && targetState != BucketState.OfflineBucket) {
                offlineBucketCount -= 1;
            }
        }
    }

    public void putBucketStateIfNotExists(TableBucket tableBucket, BucketState targetState) {
        bucketStates.putIfAbsent(tableBucket, targetState);
    }

    public Map<TableBucket, LeaderAndIsr> bucketLeaderAndIsr() {
        return bucketLeaderAndIsr;
    }

    /** Whether role changes must wait for an uncertain publication on this bucket. */
    public boolean isBulkLoadPublicationPending(TableBucket bucket) {
        return unverifiedBulkLoadBuckets.contains(bucket);
    }

    /** Returns whether publication verification still needs bucket records for this table. */
    public boolean hasPendingBulkLoadPublication(long tableId) {
        return unverifiedBulkLoadBuckets.stream()
                .anyMatch(bucket -> bucket.getTableId() == tableId);
    }

    void setBulkLoadPublicationPending(TableBucket bucket, boolean pending) {
        if (pending) {
            unverifiedBulkLoadBuckets.add(bucket);
        } else {
            unverifiedBulkLoadBuckets.remove(bucket);
        }
    }

    public void putBucketLeaderAndIsr(TableBucket tableBucket, LeaderAndIsr leaderAndIsr) {
        bucketLeaderAndIsr.put(tableBucket, leaderAndIsr);
    }

    public Optional<LeaderAndIsr> getBucketLeaderAndIsr(TableBucket tableBucket) {
        return Optional.ofNullable(bucketLeaderAndIsr.get(tableBucket));
    }

    public int getBucketLeaderEpoch(TableBucket tableBucket) {
        return getBucketLeaderAndIsr(tableBucket).map(LeaderAndIsr::leaderEpoch).orElse(-1);
    }

    public Set<TableBucket> getBucketsWithLeaderIn(int serverId) {
        Set<TableBucket> buckets = new HashSet<>();
        bucketLeaderAndIsr.forEach(
                (bucket, leaderAndIsr) -> {
                    if (leaderAndIsr.leader() == serverId) {
                        buckets.add(bucket);
                    }
                });
        return buckets;
    }

    public BucketState getBucketState(TableBucket tableBucket) {
        return bucketStates.get(tableBucket);
    }

    public Set<Long> getTablesToBeDeleted() {
        return tablesToBeDeleted;
    }

    public Set<TablePartition> getPartitionsToBeDeleted() {
        return partitionsToBeDeleted;
    }

    public boolean isToBeDeleted(TableBucket tableBucket) {
        if (tableBucket.getPartitionId() == null) {
            return isTableQueuedForDeletion(tableBucket.getTableId());
        } else {
            return isPartitionQueuedForDeletion(
                    new TablePartition(tableBucket.getTableId(), tableBucket.getPartitionId()));
        }
    }

    public boolean isTableQueuedForDeletion(long tableId) {
        return tablesToBeDeleted.contains(tableId);
    }

    public boolean isPartitionQueuedForDeletion(TablePartition tablePartition) {
        return partitionsToBeDeleted.contains(tablePartition);
    }

    public void queueTableDeletion(Set<Long> tables) {
        tablesToBeDeleted.addAll(tables);
    }

    public void queuePartitionDeletion(Set<TablePartition> tablePartitions) {
        partitionsToBeDeleted.addAll(tablePartitions);
    }

    public void removeTable(long tableId) {
        partitionBucketCounts.keySet().removeIf(partition -> partition.getTableId() == tableId);
        tablesToBeDeleted.remove(tableId);
        Map<Integer, List<Integer>> assignment = tableAssignments.remove(tableId);
        if (assignment != null) {
            Set<TableBucket> removedBuckets = new HashSet<>();
            assignment
                    .keySet()
                    .forEach(
                            bucket -> {
                                TableBucket tb = new TableBucket(tableId, bucket);
                                bucketLeaderAndIsr.remove(tb);
                                removedBuckets.add(tb);
                            });
            removeFromPendingLeaderActivations(removedBuckets);
        }

        TablePath tablePath = tablePathById.remove(tableId);
        if (tablePath != null) {
            tableIdByPath.remove(tablePath, tableId);
        }
        tableInfoById.remove(tableId);
    }

    public void removePartition(TablePartition tablePartition) {
        partitionBucketCounts.remove(tablePartition);
        partitionsToBeDeleted.remove(tablePartition);
        Map<Integer, List<Integer>> assignment = partitionAssignments.remove(tablePartition);
        if (assignment != null) {
            Set<TableBucket> removedBuckets = new HashSet<>();
            assignment
                    .keySet()
                    .forEach(
                            bucket -> {
                                TableBucket tb =
                                        new TableBucket(
                                                tablePartition.getTableId(),
                                                tablePartition.getPartitionId(),
                                                bucket);
                                bucketLeaderAndIsr.remove(tb);
                                removedBuckets.add(tb);
                            });
            removeFromPendingLeaderActivations(removedBuckets);
        }

        PhysicalTablePath physicalTablePath =
                pathByPartitionId.remove(tablePartition.getPartitionId());
        if (physicalTablePath != null) {
            partitionIdByPath.remove(physicalTablePath, tablePartition.getPartitionId());
        }

        partitionInfoById.remove(tablePartition.getPartitionId());
    }

    public void initSeverTags(Map<Integer, ServerTag> initialServerTags) {
        serverTags.putAll(initialServerTags);
    }

    public void putServerTag(int serverId, ServerTag serverTag) {
        serverTags.put(serverId, serverTag);
    }

    public Map<Integer, ServerTag> getServerTags() {
        return new HashMap<>(serverTags);
    }

    public Optional<ServerTag> getServerTag(int serverId) {
        return Optional.ofNullable(serverTags.get(serverId));
    }

    public void removeServerTag(int serverId) {
        serverTags.remove(serverId);
    }

    private void clearTablesState() {
        tableAssignments.clear();
        partitionAssignments.clear();
        partitionBucketCounts.clear();
        bucketLeaderAndIsr.clear();
        unverifiedBulkLoadBuckets.clear();
        replicasOnOffline.clear();
        pendingLeaderActivationBuckets.clear();
        bucketStates.clear();
        replicaStates.clear();
        tablePathById.clear();
        tableIdByPath.clear();
        tableInfoById.clear();
        pathByPartitionId.clear();
        partitionIdByPath.clear();
        kvBuckets.clear();
    }

    public void resetContext() {
        tablesToBeDeleted.clear();
        clearTablesState();
        liveTabletServers.clear();
        indexCreationBlockers = Collections.emptySet();
        indexedReplicaRoleServers.clear();
        liveCoordinatorServers.clear();
        shuttingDownTabletServers.clear();
        serverTags.clear();
        partitionInfoById.clear();
    }

    public int getTotalPartitionCount() {
        return partitionAssignments.size();
    }
}
