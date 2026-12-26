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

import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.remote.RemoteStorageCleaner;
import org.apache.fluss.server.coordinator.statemachine.BucketState;
import org.apache.fluss.server.coordinator.statemachine.ReplicaState;
import org.apache.fluss.server.coordinator.statemachine.ReplicaStateMachine;
import org.apache.fluss.server.coordinator.statemachine.TableBucketStateMachine;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;

/** A manager for tables. */
public class TableManager {
    private static final Logger LOG = LoggerFactory.getLogger(TableManager.class);

    private final MetadataManager metadataManager;
    private final RemoteStorageCleaner remoteStorageCleaner;
    private final CoordinatorContext coordinatorContext;
    private final ReplicaCapacityController replicaCapacityController;
    private final ReplicaStateMachine replicaStateMachine;
    private final TableBucketStateMachine tableBucketStateMachine;
    private final ExecutorService ioExecutor;

    /**
     * Throttler used to pace the asynchronous replica cleanup that follows {@link
     * #onDeleteTable(long)} / {@link #onDeletePartition(long, long)}. {@link #resumeDeletions()}
     * routes eligible drops through it (one at a time) instead of invoking the state-machine
     * transitions directly, and {@link #completeDeleteTable(long)} / {@link
     * #completeDeletePartition(TablePartition)} notify it so the next pending drop can be admitted.
     *
     * <p>Wired in via the constructor so that the reference publication is safe (final field) and
     * cannot race with the coordinator event thread.
     */
    private final TableLifecycleThrottler lifecycleThrottler;

    public TableManager(
            MetadataManager metadataManager,
            CoordinatorContext coordinatorContext,
            ReplicaCapacityController replicaCapacityController,
            ReplicaStateMachine replicaStateMachine,
            TableBucketStateMachine tableBucketStateMachine,
            RemoteStorageCleaner remoteStorageCleaner,
            ExecutorService ioExecutor,
            TableLifecycleThrottler lifecycleThrottler) {
        this.metadataManager = metadataManager;
        this.remoteStorageCleaner = remoteStorageCleaner;
        this.coordinatorContext = coordinatorContext;
        this.replicaCapacityController = replicaCapacityController;
        this.replicaStateMachine = replicaStateMachine;
        this.tableBucketStateMachine = tableBucketStateMachine;
        this.ioExecutor = ioExecutor;
        this.lifecycleThrottler = lifecycleThrottler;
    }

    public void startup() {
        LOG.info("Start up table manager.");
        replicaStateMachine.startup();
        tableBucketStateMachine.startup();
        // try to resume one deletion after start up
        resumeDeletions();
    }

    public TableBucketStateMachine getTableBucketStateMachine() {
        return tableBucketStateMachine;
    }

    public void shutdown() {
        LOG.info("Shutdown table manager.");
        tableBucketStateMachine.shutdown();
        replicaStateMachine.shutdown();
    }

    /**
     * Invoked with a created table.
     *
     * @param tablePath the table path
     * @param tableId the table id
     * @param tableAssignment the assignment for the table.
     */
    public void onCreateNewTable(
            TablePath tablePath, long tableId, TableAssignment tableAssignment) {
        LOG.info(
                "New table: {} with id {}, new table bucket assignment {}.",
                tablePath,
                tableId,
                tableAssignment);
        for (Map.Entry<Integer, BucketAssignment> assignment :
                tableAssignment.getBucketAssignments().entrySet()) {
            int bucket = assignment.getKey();
            List<Integer> replicas = assignment.getValue().getReplicas();
            TableBucket tableBucket = new TableBucket(tableId, bucket);
            coordinatorContext.updateBucketReplicaAssignment(tableBucket, replicas);
        }
        onCreateNewTableBucket(tableId, coordinatorContext.getAllBucketsForTable(tableId));
    }

    /**
     * Invoked with a series of created partitions for a created table.
     *
     * @param tablePath the table path
     * @param tableId the table id
     * @param partitionInfo the info for the created partition
     * @param partitionAssignment the assignment for the created partition.
     */
    public void onCreateNewPartition(
            TablePath tablePath,
            long tableId,
            PartitionInfo partitionInfo,
            PartitionAssignment partitionAssignment) {
        String partitionName = partitionInfo.getPartitionName();
        long partitionId = partitionInfo.getPartitionId();
        LOG.info(
                "New partition {} with partition id {} and assignment {} for table {}.",
                partitionName,
                partitionId,
                partitionAssignment,
                tablePath);
        Set<TableBucket> newTableBuckets = new HashSet<>();
        // get the partition assignment
        coordinatorContext.putPartitionBucketCount(
                new TablePartition(tableId, partitionId),
                partitionAssignment.getBucketAssignments().size());
        for (Map.Entry<Integer, BucketAssignment> assignment :
                partitionAssignment.getBucketAssignments().entrySet()) {
            int bucket = assignment.getKey();
            List<Integer> replicas = assignment.getValue().getReplicas();
            // put the bucket of the partition to context
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);
            coordinatorContext.updateBucketReplicaAssignment(tableBucket, replicas);
            coordinatorContext.putPartition(
                    partitionId, PhysicalTablePath.of(tablePath, partitionName), partitionInfo);
            newTableBuckets.add(tableBucket);
        }
        onCreateNewTableBucket(tableId, newTableBuckets);
    }

    private void onCreateNewTableBucket(long tableId, Set<TableBucket> tableBuckets) {
        LOG.info(
                "New table buckets: {} for table {}.",
                tableBuckets,
                coordinatorContext.getTablePathById(tableId));
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        if (tableInfo != null && tableInfo.hasPrimaryKey()) {
            coordinatorContext.addKvBuckets(tableBuckets);
            updateObservedKvLeaderReplicaCount();
        }
        // first, we transmit it to state NewBucket
        tableBucketStateMachine.handleStateChange(tableBuckets, BucketState.NewBucket);
        // then get all the replicas of the all table buckets
        Set<TableBucketReplica> replicas = coordinatorContext.getBucketReplicas(tableBuckets);
        // transmit all the replicas to state NewReplica
        replicaStateMachine.handleStateChanges(replicas, ReplicaState.NewReplica);
        // transmit it to state Online
        tableBucketStateMachine.handleStateChange(tableBuckets, BucketState.OnlineBucket);
        // transmit all the replicas to state online
        replicaStateMachine.handleStateChanges(replicas, ReplicaState.OnlineReplica);
    }

    /** Invoked with a table to be deleted. */
    public void onDeleteTable(long tableId) {
        Set<TableBucket> tableBuckets = coordinatorContext.getAllBucketsForTable(tableId);
        tableBucketStateMachine.handleStateChange(tableBuckets, BucketState.OfflineBucket);
        tableBucketStateMachine.handleStateChange(tableBuckets, BucketState.NonExistentBucket);
        onDeleteTableBucket(tableBuckets, coordinatorContext.getAllReplicasForTable(tableId));
        if (isWaitingOnlyForOfflineServers(tableId)) {
            lifecycleThrottler.onTableDropDeferred(tableId);
        }
    }

    /** Invoked with partitions of a table to be deleted. */
    public void onDeletePartition(long tableId, long partitionId) {
        Set<TableBucket> deleteBuckets =
                coordinatorContext.getAllBucketsForPartition(tableId, partitionId);
        tableBucketStateMachine.handleStateChange(deleteBuckets, BucketState.OfflineBucket);
        tableBucketStateMachine.handleStateChange(deleteBuckets, BucketState.NonExistentBucket);
        onDeleteTableBucket(
                deleteBuckets, coordinatorContext.getAllReplicasForPartition(tableId, partitionId));
        TablePartition tablePartition = new TablePartition(tableId, partitionId);
        if (isWaitingOnlyForOfflineServers(tablePartition)) {
            lifecycleThrottler.onPartitionDropDeferred(tablePartition);
        }
    }

    /**
     * Invoked by {@link #onDeleteTable(long)}, {@link #onDeletePartition(long, long)} with a
     * table/partitions to be deleted,
     *
     * <p>It does the following:
     *
     * <p>1. Move all replicas to offline state. For live or shutting-down tablet servers, this
     * sends stop replica requests so they stop fetching from their leaders.
     *
     * <p>2. Move replicas on live or shutting-down tablet servers to deletion started state and
     * send stop replica requests with delete=true. Replicas on dead tablet servers are moved to
     * deletion ineligible state and retried when their tablet servers come back.
     */
    private void onDeleteTableBucket(
            Set<TableBucket> tableBuckets, Set<TableBucketReplica> allReplicas) {
        coordinatorContext.removeKvBuckets(tableBuckets);
        updateObservedKvLeaderReplicaCount();
        Map<Boolean, Set<TableBucketReplica>> replicasByTabletServerLiveness =
                allReplicas.stream()
                        .collect(
                                Collectors.partitioningBy(
                                        replica ->
                                                coordinatorContext
                                                        .liveOrShuttingDownTabletServers()
                                                        .contains(replica.getReplica()),
                                        Collectors.toSet()));

        Set<TableBucketReplica> replicasOnLiveServers = replicasByTabletServerLiveness.get(true);
        Set<TableBucketReplica> replicasOnDeadServers = replicasByTabletServerLiveness.get(false);
        // Replica state alone does not indicate whether a delete request can be sent: an
        // OfflineReplica may still be hosted by a live tablet server. Only replicas on dead tablet
        // servers have no active channel and must wait for the server to come back.
        // A dead server may still have OnlineReplica entries, for example when it goes down
        // while a recovered deletion waits in the lifecycle throttler. Move all replicas through
        // OfflineReplica before starting deletion or marking it ineligible.
        replicaStateMachine.handleStateChanges(allReplicas, ReplicaState.OfflineReplica);
        replicaStateMachine.handleStateChanges(
                replicasOnDeadServers, ReplicaState.ReplicaDeletionIneligible);
        replicaStateMachine.handleStateChanges(
                replicasOnLiveServers, ReplicaState.ReplicaDeletionStarted);
    }

    /** Marks pending replica deletions on an offline tablet server as ineligible. */
    public void failReplicaDeletion(int tabletServerId) {
        Set<TableBucketReplica> replicas =
                coordinatorContext.replicasOnTabletServer(tabletServerId).stream()
                        .filter(
                                replica ->
                                        coordinatorContext.isToBeDeleted(replica.getTableBucket()))
                        .filter(
                                replica -> {
                                    ReplicaState state =
                                            coordinatorContext.getReplicaState(replica);
                                    // A recovered OfflineReplica may still be waiting for
                                    // deletion admission. Only fail a deletion already started;
                                    // otherwise server startup could bypass the lifecycle
                                    // throttler.
                                    return state == ReplicaState.ReplicaDeletionStarted;
                                })
                        .collect(Collectors.toSet());
        if (!replicas.isEmpty()) {
            LOG.info(
                    "Marking deletion of replicas {} ineligible because tablet server {} is offline.",
                    replicas,
                    tabletServerId);
            replicaStateMachine.handleStateChanges(
                    replicas, ReplicaState.ReplicaDeletionIneligible);

            // If marking these replicas ineligible leaves no active deletion RPCs for an in-flight
            // table or partition drop, release the throttler slot immediately instead of blocking
            // subsequent drops until the inflight timeout expires.
            Set<Long> affectedTables = new HashSet<>();
            Set<TablePartition> affectedPartitions = new HashSet<>();
            for (TableBucketReplica replica : replicas) {
                TableBucket bucket = replica.getTableBucket();
                if (bucket.getPartitionId() == null) {
                    affectedTables.add(bucket.getTableId());
                } else {
                    affectedPartitions.add(
                            new TablePartition(bucket.getTableId(), bucket.getPartitionId()));
                }
            }
            for (long tableId : affectedTables) {
                if (isWaitingOnlyForOfflineServers(tableId)) {
                    lifecycleThrottler.onTableDropDeferred(tableId);
                }
            }
            for (TablePartition partition : affectedPartitions) {
                if (isWaitingOnlyForOfflineServers(partition)) {
                    lifecycleThrottler.onPartitionDropDeferred(partition);
                }
            }
        }
    }

    /** Retries ineligible replica deletions after a tablet server comes back. */
    public void resumeReplicaDeletion(int tabletServerId) {
        Set<TableBucketReplica> replicas =
                coordinatorContext.replicasOnTabletServer(tabletServerId).stream()
                        .filter(
                                replica ->
                                        coordinatorContext.isToBeDeleted(replica.getTableBucket()))
                        .filter(
                                replica ->
                                        coordinatorContext.getReplicaState(replica)
                                                == ReplicaState.ReplicaDeletionIneligible)
                        .collect(Collectors.toSet());
        if (!replicas.isEmpty()) {
            LOG.info(
                    "Retrying deletion of replicas {} after tablet server {} came back.",
                    replicas,
                    tabletServerId);
            replicaStateMachine.handleStateChanges(replicas, ReplicaState.OfflineReplica);
            replicaStateMachine.handleStateChanges(replicas, ReplicaState.ReplicaDeletionStarted);
        }
    }

    private void updateObservedKvLeaderReplicaCount() {
        replicaCapacityController.updateObservedKvLeaderReplicaCount(
                coordinatorContext.getKvBucketCount());
    }

    public void resumeDeletions() {
        resumeTableDeletions();
        resumePartitionDeletions();
    }

    public void resumeTableDeletions() {
        Set<Long> tablesToBeDeleted = new HashSet<>(coordinatorContext.getTablesToBeDeleted());
        for (long tableId : tablesToBeDeleted) {
            if (coordinatorContext.areAllReplicasInState(
                    tableId, ReplicaState.ReplicaDeletionSuccessful)) {
                TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
                if (tableInfo != null && tableInfo.isPartitioned()) {
                    if (coordinatorContext.hasPartitionsToDelete(tableId)) {
                        // Skip table deletion until all partitions are deleted
                        LOG.debug(
                                "Table {} has partitions still being deleted, skip table deletion for now.",
                                tableId);
                        continue;
                    }
                }
                completeDeleteTable(tableId);
                LOG.info("Deletion of table with id {} successfully completed.", tableId);
            } else if (isWaitingOnlyForOfflineServers(tableId)) {
                lifecycleThrottler.onTableDropDeferred(tableId);
            } else if (isEligibleForDeletion(tableId)) {
                lifecycleThrottler.submitTableDropForResume(tableId);
            }
        }
    }

    private void resumePartitionDeletions() {
        Set<TablePartition> partitionsToDelete =
                new HashSet<>(coordinatorContext.getPartitionsToBeDeleted());
        boolean hasPartitionCompleted = false;

        for (TablePartition partition : partitionsToDelete) {
            // if all replicas are marked as deleted successfully, then partition deletion is done
            if (coordinatorContext.areAllReplicasInState(
                    partition, ReplicaState.ReplicaDeletionSuccessful)) {
                completeDeletePartition(partition);
                hasPartitionCompleted = true;
                LOG.info("Deletion of partition {} successfully completed.", partition);
            } else if (isWaitingOnlyForOfflineServers(partition)) {
                lifecycleThrottler.onPartitionDropDeferred(partition);
            } else if (isEligibleForDeletion(partition)) {
                long tableId = partition.getTableId();
                long partitionId = partition.getPartitionId();
                String partitionName = coordinatorContext.getPartitionName(partitionId);
                lifecycleThrottler.submitPartitionDropForResume(
                        tableId, partitionId, partitionName);
            }
        }

        // If any partition was completed, check if we can now complete the table deletion
        // for partitioned tables that were waiting for all partitions to be deleted.
        if (hasPartitionCompleted) {
            resumeTableDeletions();
        }
    }

    private void completeDeleteTable(long tableId) {
        Set<TableBucketReplica> replicas = coordinatorContext.getAllReplicasForTable(tableId);
        replicaStateMachine.handleStateChanges(replicas, ReplicaState.NonExistentReplica);
        asyncDeleteRemoteDirectory(tableId);
        asyncDeleteTableMetadata(tableId);
        coordinatorContext.removeTable(tableId);
        // Release the manager's in-flight tracking so the next batch can be submitted.
        lifecycleThrottler.onTableDropCompleted(tableId);
    }

    private void completeDeletePartition(TablePartition tablePartition) {
        Set<TableBucketReplica> replicas =
                coordinatorContext.getAllReplicasForPartition(
                        tablePartition.getTableId(), tablePartition.getPartitionId());
        replicaStateMachine.handleStateChanges(replicas, ReplicaState.NonExistentReplica);
        asyncDeleteRemoteDirectory(tablePartition);
        asyncDeletePartitionMetadata(tablePartition.getPartitionId());
        coordinatorContext.removePartition(tablePartition);
        lifecycleThrottler.onPartitionDropCompleted(tablePartition);
    }

    private void asyncDeleteRemoteDirectory(long tableId) {
        // delete table remote dir, when restore the coordinator, the table info will be null
        // we can't delete the remote dir since we don't know tablePath now
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        if (tableInfo != null) {
            remoteStorageCleaner.asyncDeleteTableRemoteDir(tableInfo);
        }
    }

    private void asyncDeleteRemoteDirectory(TablePartition tablePartition) {
        // delete partition remote dir, when restore the coordinator, the table info will be null
        // we can't delete the remote dir since we don't tablePath and partition name now
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tablePartition.getTableId());
        if (tableInfo != null) {
            String partitionName =
                    coordinatorContext.getPartitionName(tablePartition.getPartitionId());
            PartitionInfo partitionInfo =
                    coordinatorContext.getPartitionInfoById(tablePartition.getPartitionId());
            if (partitionName != null) {
                remoteStorageCleaner.asyncDeletePartitionRemoteDir(
                        partitionInfo.getRemoteDataDir(),
                        PhysicalTablePath.of(tableInfo.getTablePath(), partitionName),
                        tableInfo.hasPrimaryKey(),
                        tablePartition);
            }
        }
    }

    private void asyncDeleteTableMetadata(long tableId) {
        ioExecutor.submit(
                () -> {
                    try {
                        metadataManager.completeDeleteTable(tableId);
                    } catch (Exception e) {
                        LOG.error("Fail to delete ZooKeeper metadata for table id {}.", tableId, e);
                    }
                });
    }

    private void asyncDeletePartitionMetadata(long partitionId) {
        ioExecutor.submit(
                () -> {
                    try {
                        metadataManager.completeDeletePartition(partitionId);
                    } catch (Exception e) {
                        LOG.error(
                                "Fail to delete ZooKeeper metadata for partition id {}.",
                                partitionId,
                                e);
                    }
                });
    }

    private boolean isEligibleForDeletion(long tableId) {
        // the table is queued for deletion and
        // no replica deletion is in progress or waiting for an offline tablet server
        return coordinatorContext.isTableQueuedForDeletion(tableId)
                && !coordinatorContext.isAnyReplicaInState(
                        tableId, ReplicaState.ReplicaDeletionStarted)
                && !coordinatorContext.isAnyReplicaInState(
                        tableId, ReplicaState.ReplicaDeletionIneligible);
    }

    private boolean isEligibleForDeletion(TablePartition tablePartition) {
        // the partition is queued for deletion and
        // no replica deletion is in progress or waiting for an offline tablet server
        return coordinatorContext.isPartitionQueuedForDeletion(tablePartition)
                && !coordinatorContext.isAnyReplicaInState(
                        tablePartition, ReplicaState.ReplicaDeletionStarted)
                && !coordinatorContext.isAnyReplicaInState(
                        tablePartition, ReplicaState.ReplicaDeletionIneligible);
    }

    /**
     * Returns {@code true} when a table queued for deletion has no active or unstarted replica
     * deletions left and is only waiting for offline tablet servers ({@code
     * ReplicaDeletionIneligible}) to come back.
     */
    private boolean isWaitingOnlyForOfflineServers(long tableId) {
        return coordinatorContext.isTableQueuedForDeletion(tableId)
                && isWaitingOnlyForOfflineServers(
                        coordinatorContext.getAllReplicasForTable(tableId));
    }

    /**
     * Returns {@code true} when a partition queued for deletion has no active or unstarted replica
     * deletions left and is only waiting for offline tablet servers ({@code
     * ReplicaDeletionIneligible}) to come back.
     */
    private boolean isWaitingOnlyForOfflineServers(TablePartition tablePartition) {
        return coordinatorContext.isPartitionQueuedForDeletion(tablePartition)
                && isWaitingOnlyForOfflineServers(
                        coordinatorContext.getAllReplicasForPartition(
                                tablePartition.getTableId(), tablePartition.getPartitionId()));
    }

    private boolean isWaitingOnlyForOfflineServers(Set<TableBucketReplica> replicas) {
        boolean hasIneligible = false;
        for (TableBucketReplica replica : replicas) {
            ReplicaState state = coordinatorContext.getReplicaState(replica);
            if (state == ReplicaState.ReplicaDeletionIneligible) {
                hasIneligible = true;
            } else if (state != ReplicaState.ReplicaDeletionSuccessful) {
                return false;
            }
        }
        return hasIneligible;
    }
}
