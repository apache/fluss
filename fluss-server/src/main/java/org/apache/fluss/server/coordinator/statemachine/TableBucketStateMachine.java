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

package org.apache.fluss.server.coordinator.statemachine;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.server.coordinator.CoordinatorContext;
import org.apache.fluss.server.coordinator.CoordinatorRequestBatch;
import org.apache.fluss.server.coordinator.statemachine.ReplicaLeaderElection.ControlledShutdownLeaderElection;
import org.apache.fluss.server.coordinator.statemachine.ReplicaLeaderElection.DefaultLeaderElection;
import org.apache.fluss.server.coordinator.statemachine.ReplicaLeaderElection.ReassignmentLeaderElection;
import org.apache.fluss.server.entity.BatchRegisterLeadAndIsr;
import org.apache.fluss.server.entity.RegisterTableBucketLeadAndIsrInfo;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Sets;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/** A state machine for {@link TableBucket}. */
public class TableBucketStateMachine {

    private static final Logger LOG = LoggerFactory.getLogger(TableBucketStateMachine.class);

    private final CoordinatorContext coordinatorContext;
    private final CoordinatorRequestBatch coordinatorRequestBatch;
    private final ZooKeeperClient zooKeeperClient;

    public TableBucketStateMachine(
            CoordinatorContext coordinatorContext,
            CoordinatorRequestBatch coordinatorRequestBatch,
            ZooKeeperClient zooKeeperClient) {
        this.coordinatorContext = coordinatorContext;
        this.coordinatorRequestBatch = coordinatorRequestBatch;
        this.zooKeeperClient = zooKeeperClient;
    }

    public void startup() {
        LOG.info("Initializing bucket state machine.");
        initializeBucketState();
        LOG.info("Triggering online table bucket changes");
        triggerOnlineBucketStateChange();
        LOG.debug(
                "Started bucket state machine with initial state {}.",
                coordinatorContext.getBucketStates());
    }

    /**
     * Invoked on startup of the table bucket's state machine to set initial state for all existing
     * table buckets in zookeeper.
     */
    private void initializeBucketState() {
        Set<TableBucket> tableBuckets = coordinatorContext.getAllBuckets();
        for (TableBucket tableBucket : tableBuckets) {
            BucketState bucketState =
                    coordinatorContext
                            .getBucketLeaderAndIsr(tableBucket)
                            .map(
                                    leaderAndIsr -> {
                                        // ONLINE if the leader is alive, otherwise, it's OFFLINE
                                        if (coordinatorContext.isReplicaOnline(
                                                leaderAndIsr.leader(), tableBucket)) {
                                            return BucketState.OnlineBucket;
                                        } else {
                                            return BucketState.OfflineBucket;
                                        }
                                    })
                            // if the leader info not exist, then it's in NEW state
                            .orElse(BucketState.NewBucket);
            coordinatorContext.putBucketState(tableBucket, bucketState);
        }
    }

    public void triggerOnlineBucketStateChange() {
        Set<TableBucket> buckets =
                coordinatorContext.bucketsInStates(
                        Sets.newHashSet(BucketState.NewBucket, BucketState.OfflineBucket));

        buckets =
                buckets.stream()
                        .filter(tableBucket -> !coordinatorContext.isToBeDeleted(tableBucket))
                        .collect(Collectors.toSet());
        handleStateChange(buckets, BucketState.OnlineBucket);
    }

    public void shutdown() {
        LOG.info("Shutdown table bucket state machine.");
    }

    public void handleStateChange(Set<TableBucket> tableBuckets, BucketState targetState) {
        handleStateChange(tableBuckets, targetState, new DefaultLeaderElection());
    }

    public void handleStateChange(
            Set<TableBucket> tableBuckets,
            BucketState targetState,
            ReplicaLeaderElection replicaLeaderElection) {
        try {
            boolean isControlledShutdown =
                    replicaLeaderElection instanceof ControlledShutdownLeaderElection
                            && targetState == BucketState.OnlineBucket;
            coordinatorRequestBatch.newBatch();

            if (isControlledShutdown) {
                batchHandleControlledShutdown(
                        tableBuckets, (ControlledShutdownLeaderElection) replicaLeaderElection);
            } else if (checkIfCreateTablePartitionRequest(tableBuckets, targetState)) {
                // batch register table bucket lead and isr
                batchHandleOnlineChangeAndInitLeader(tableBuckets);
            } else {
                for (TableBucket tableBucket : tableBuckets) {
                    doHandleStateChange(tableBucket, targetState, replicaLeaderElection);
                }
            }
            coordinatorRequestBatch.sendRequestToTabletServers(
                    coordinatorContext.getCoordinatorEpoch());
        } catch (Throwable e) {
            LOG.error("Failed to move table buckets {} to state {}.", tableBuckets, targetState, e);
        }
    }

    private void batchHandleControlledShutdown(
            Set<TableBucket> tableBuckets,
            ControlledShutdownLeaderElection controlledShutdownLeaderElection) {
        Map<TableBucket, LeaderAndIsr> currentLeaderAndIsrs;
        long batchReadStartTimeMs = System.currentTimeMillis();
        try {
            currentLeaderAndIsrs = zooKeeperClient.getLeaderAndIsrs(tableBuckets);
        } catch (Exception e) {
            LOG.warn(
                    "Failed to batch read LeaderAndIsr for {} buckets during controlled shutdown. Falling back to individual updates.",
                    tableBuckets.size(),
                    e);
            for (TableBucket tableBucket : tableBuckets) {
                doHandleStateChange(
                        tableBucket, BucketState.OnlineBucket, controlledShutdownLeaderElection);
            }
            return;
        }
        LOG.info(
                "Batch read LeaderAndIsr for {} of {} controlled shutdown buckets in {} ms.",
                currentLeaderAndIsrs.size(),
                tableBuckets.size(),
                System.currentTimeMillis() - batchReadStartTimeMs);

        long electionStartTimeMs = System.currentTimeMillis();
        Map<TableBucket, ElectionResult> electionResults = new HashMap<>();
        Map<TableBucket, String> partitionNames = new HashMap<>();
        Set<TableBucket> bucketsToRetryIndividually = new HashSet<>();
        for (TableBucket tableBucket : tableBuckets) {
            coordinatorContext.putBucketStateIfNotExists(
                    tableBucket, BucketState.NonExistentBucket);
            if (!checkValidTableBucketStateChange(tableBucket, BucketState.OnlineBucket)) {
                continue;
            }

            BucketState currentState = coordinatorContext.getBucketState(tableBucket);
            if (currentState == BucketState.NewBucket) {
                bucketsToRetryIndividually.add(tableBucket);
                continue;
            }

            String partitionName = null;
            if (tableBucket.getPartitionId() != null) {
                partitionName = coordinatorContext.getPartitionName(tableBucket.getPartitionId());
                if (partitionName == null) {
                    logFailedStateChange(
                            tableBucket,
                            currentState,
                            BucketState.OnlineBucket,
                            String.format(
                                    "Can't find partition name for partition: %s.",
                                    tableBucket.getPartitionId()));
                    continue;
                }
            }

            LeaderAndIsr leaderAndIsr = currentLeaderAndIsrs.get(tableBucket);
            if (leaderAndIsr == null) {
                bucketsToRetryIndividually.add(tableBucket);
                continue;
            }

            Optional<ElectionResult> optionalElectionResult =
                    electNewLeaderForTableBucket(
                            tableBucket, leaderAndIsr, controlledShutdownLeaderElection);
            if (!optionalElectionResult.isPresent()) {
                logFailedStateChange(
                        tableBucket,
                        currentState,
                        BucketState.OnlineBucket,
                        "Elect result is empty.");
                continue;
            }
            electionResults.put(tableBucket, optionalElectionResult.get());
            partitionNames.put(tableBucket, partitionName);
        }
        LOG.info(
                "Prepared {} controlled shutdown leader elections in {} ms; {} buckets require individual retry.",
                electionResults.size(),
                System.currentTimeMillis() - electionStartTimeMs,
                bucketsToRetryIndividually.size());

        Map<TableBucket, LeaderAndIsr> leaderAndIsrsToUpdate = new HashMap<>();
        electionResults.forEach(
                (tableBucket, electionResult) ->
                        leaderAndIsrsToUpdate.put(tableBucket, electionResult.leaderAndIsr));
        Set<TableBucket> updatedBuckets =
                batchUpdateLeaderAndIsrWithFallback(
                        zooKeeperClient, coordinatorContext, leaderAndIsrsToUpdate);

        for (TableBucket tableBucket : updatedBuckets) {
            ElectionResult electionResult = electionResults.get(tableBucket);
            coordinatorContext.putBucketLeaderAndIsr(tableBucket, electionResult.leaderAndIsr);
            doStateChange(tableBucket, BucketState.OnlineBucket);
            coordinatorRequestBatch.addNotifyLeaderRequestForTabletServers(
                    new HashSet<>(electionResult.liveReplicas),
                    PhysicalTablePath.of(
                            coordinatorContext.getTablePathById(tableBucket.getTableId()),
                            partitionNames.get(tableBucket)),
                    tableBucket,
                    coordinatorContext.getAssignment(tableBucket),
                    electionResult.leaderAndIsr);
        }

        for (TableBucket tableBucket : bucketsToRetryIndividually) {
            doHandleStateChange(
                    tableBucket, BucketState.OnlineBucket, controlledShutdownLeaderElection);
        }
    }

    /**
     * Writes the LeaderAndIsr of each bucket to ZooKeeper and returns the buckets that were
     * written. The update is split into batches of at most {@link ZooKeeperClient#MAX_BATCH_SIZE}
     * buckets, one ZooKeeper transaction each, so the buckets of a committed batch are kept if a
     * later one fails. A failed batch is retried one bucket at a time, and updates stop once the
     * coordinator is fenced.
     */
    static Set<TableBucket> batchUpdateLeaderAndIsrWithFallback(
            ZooKeeperClient zooKeeperClient,
            CoordinatorContext coordinatorContext,
            Map<TableBucket, LeaderAndIsr> leaderAndIsrs) {
        Set<TableBucket> updatedBuckets = new HashSet<>();
        Map<TableBucket, LeaderAndIsr> batch = new HashMap<>();
        for (Map.Entry<TableBucket, LeaderAndIsr> entry : leaderAndIsrs.entrySet()) {
            batch.put(entry.getKey(), entry.getValue());
            if (batch.size() == ZooKeeperClient.MAX_BATCH_SIZE) {
                if (!updateBatchWithFallback(
                        zooKeeperClient, coordinatorContext, batch, updatedBuckets)) {
                    return updatedBuckets;
                }
                batch.clear();
            }
        }
        updateBatchWithFallback(zooKeeperClient, coordinatorContext, batch, updatedBuckets);
        return updatedBuckets;
    }

    /** Returns false if the coordinator was fenced. */
    private static boolean updateBatchWithFallback(
            ZooKeeperClient zooKeeperClient,
            CoordinatorContext coordinatorContext,
            Map<TableBucket, LeaderAndIsr> batch,
            Set<TableBucket> updatedBuckets) {
        if (batch.isEmpty()) {
            return true;
        }

        try {
            zooKeeperClient.batchUpdateLeaderAndIsr(
                    batch, coordinatorContext.getCoordinatorZkVersion());
            updatedBuckets.addAll(batch.keySet());
            return true;
        } catch (Exception e) {
            if (ExceptionUtils.findThrowable(e, KeeperException.BadVersionException.class)
                    .isPresent()) {
                LOG.error(
                        "Aborted batch LeaderAndIsr update because the coordinator was fenced.", e);
                return false;
            }
            LOG.warn(
                    "Failed to batch update LeaderAndIsr for {} buckets. Falling back to individual updates.",
                    batch.size(),
                    e);
        }

        for (Map.Entry<TableBucket, LeaderAndIsr> entry : batch.entrySet()) {
            try {
                zooKeeperClient.updateLeaderAndIsr(
                        entry.getKey(),
                        entry.getValue(),
                        coordinatorContext.getCoordinatorZkVersion());
                updatedBuckets.add(entry.getKey());
            } catch (Exception e) {
                if (ExceptionUtils.findThrowable(e, KeeperException.BadVersionException.class)
                        .isPresent()) {
                    LOG.error(
                            "Stopped individual LeaderAndIsr updates because the coordinator was fenced.",
                            e);
                    return false;
                }
                LOG.error(
                        "Failed to update bucket LeaderAndIsr for table bucket {}.",
                        entry.getKey(),
                        e);
            }
        }
        return true;
    }

    /**
     * Handle the state change of TableBucket. It's the core state transition logic of the state
     * machine. It ensures that every state transition happens from a legal previous state to the
     * target state. The valid state transitions for the state machine are as follows:
     *
     * <p>NonExistentBucket -> NewBucket:
     *
     * <p>-- Case1: create a new bucket while creating a new table; Do: mark it as NewBucket
     *
     * <p>-- Case2: load table assignment from zookeeper, and haven't ever elected a leader for the
     * bucket; Do: mark it as NewBucket
     *
     * <p>NewBucket -> OnlineBucket:
     *
     * <p>-- The bucket hasn't been elected a leader. Do: elect a leader for it, send the leader
     * info to the servers that hold the replicas of the bucket and mark it as OnlineBucket.
     *
     * <p>OnlineBucket, OfflineBucket -> OnlineBucket:
     *
     * <p>-- For OfflineBucket -> OnlineBucket, it happens that we choose a new replica as the
     * leader since the previous leader fail. Do: choose a new leader, send the leader info to the
     * servers that hold the replicas of the bucket and mark it as OnlineBucket.
     *
     * <p>-- For OnlineBucket -> OnlineBucket, it happens on tablet server that holds leaders of
     * bucket shutdown graceful. Coordinator server receives the shutdown request from tablet server
     * and choose other replicas as the leader. Do: choose a new leader, send the leader info to the
     * servers that hold the replicas of the bucket and mark it as OnlineBucket.
     *
     * <p>NewBucket, OnlineBucket, OfflineBucket -> OfflineBucket
     *
     * <p>-- For NewBucket, OfflineBucket -> OfflineBucket, it happens that we drop the table bucket
     * whiling dropping the table. Do: mark it as OfflineBucket
     *
     * <p>-- For OnlineBucket -> OfflineBucket, it happens that the tablet server holds the previous
     * leader replica fail; Do: mark it as OfflineBucket.
     *
     * <p>OfflineBucket -> NonExistentBucket
     *
     * <p>-- Only happens when dropping the table. Do: remove it from state machine.
     *
     * @param tableBucket The table bucket that is to do state change
     * @param targetState the target state that is to change to
     * @param replicaLeaderElection the strategy to choose a new leader
     */
    private void doHandleStateChange(
            TableBucket tableBucket,
            BucketState targetState,
            ReplicaLeaderElection replicaLeaderElection) {
        coordinatorContext.putBucketStateIfNotExists(tableBucket, BucketState.NonExistentBucket);
        if (!checkValidTableBucketStateChange(tableBucket, targetState)) {
            return;
        }
        switch (targetState) {
            case NewBucket:
                doStateChange(tableBucket, targetState);
                break;
            case OnlineBucket:
                BucketState currentState = coordinatorContext.getBucketState(tableBucket);
                String partitionName = null;
                if (tableBucket.getPartitionId() != null) {
                    partitionName =
                            coordinatorContext.getPartitionName(tableBucket.getPartitionId());
                    if (partitionName == null) {
                        logFailedStateChange(
                                tableBucket,
                                currentState,
                                targetState,
                                String.format(
                                        "Can't find partition name for partition: %s.",
                                        tableBucket.getPartitionId()));
                        return;
                    }
                }
                if (currentState == BucketState.NewBucket) {
                    List<Integer> assignedServers = coordinatorContext.getAssignment(tableBucket);
                    // init the leader for table bucket
                    Optional<ElectionResult> optionalElectionResult =
                            initLeaderForTableBuckets(tableBucket, assignedServers);
                    if (!optionalElectionResult.isPresent()) {
                        logFailedStateChange(
                                tableBucket, currentState, targetState, "Elect Result is empty.");
                    } else {
                        // transmit state
                        doStateChange(tableBucket, targetState);
                        // then send request to the tablet servers
                        coordinatorRequestBatch.addNotifyLeaderRequestForTabletServers(
                                new HashSet<>(optionalElectionResult.get().liveReplicas),
                                PhysicalTablePath.of(
                                        coordinatorContext.getTablePathById(
                                                tableBucket.getTableId()),
                                        partitionName),
                                tableBucket,
                                coordinatorContext.getAssignment(tableBucket),
                                optionalElectionResult.get().leaderAndIsr);
                    }
                } else {
                    // current state is Online or Offline
                    // not new bucket, we then need to update leader/epoch for the bucket
                    Optional<ElectionResult> optionalElectionResult =
                            electNewLeaderForTableBuckets(tableBucket, replicaLeaderElection);
                    if (!optionalElectionResult.isPresent()) {
                        logFailedStateChange(
                                tableBucket, currentState, targetState, "Elect result is empty.");
                    } else {
                        // transmit state
                        doStateChange(tableBucket, targetState);
                        ElectionResult electionResult = optionalElectionResult.get();
                        // then send request to the tablet servers
                        coordinatorRequestBatch.addNotifyLeaderRequestForTabletServers(
                                new HashSet<>(electionResult.liveReplicas),
                                PhysicalTablePath.of(
                                        coordinatorContext.getTablePathById(
                                                tableBucket.getTableId()),
                                        partitionName),
                                tableBucket,
                                coordinatorContext.getAssignment(tableBucket),
                                electionResult.leaderAndIsr);
                    }
                }
                break;
            case OfflineBucket:
                doStateChange(tableBucket, targetState);
                break;
            case NonExistentBucket:
                doStateChange(tableBucket, null);
                break;
        }
    }

    private boolean checkIfCreateTablePartitionRequest(
            Set<TableBucket> tableBuckets, BucketState targetState) {
        // Check if the state is from NewBucket -> OnlineBucket
        // and all buckets belong to a same table (partition).
        // If so, we will merge the register zk requests to speed up
        if (targetState != BucketState.OnlineBucket) {
            return false;
        }

        if (tableBuckets.isEmpty()) {
            return false;
        }

        TableBucket first = tableBuckets.iterator().next();

        for (TableBucket tableBucket : tableBuckets) {
            BucketState currentState = coordinatorContext.getBucketState(tableBucket);
            if (currentState != BucketState.NewBucket) {
                return false;
            }

            if (tableBucket.getTableId() != first.getTableId()
                    || !Objects.equals(tableBucket.getPartitionId(), first.getPartitionId())) {
                // not belong to the same table(partition).
                return false;
            }
        }
        return true;
    }

    private Optional<ElectionResult> initLeaderForTableBuckets(
            TableBucket tableBucket, List<Integer> assignedServers) {
        Optional<ElectionResult> optionalElectionResult =
                doInitElectionForBucket(tableBucket, assignedServers);
        if (optionalElectionResult.isPresent()) {
            ElectionResult electionResult = optionalElectionResult.get();
            LeaderAndIsr leaderAndIsr = electionResult.leaderAndIsr;
            try {
                zooKeeperClient.registerLeaderAndIsr(
                        tableBucket, leaderAndIsr, coordinatorContext.getCoordinatorZkVersion());
            } catch (Exception e) {
                LOG.error(
                        "Fail to create state node for table bucket {} in zookeeper.",
                        stringifyBucket(tableBucket),
                        e);
                return Optional.empty();
            }
            coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);
        }
        return optionalElectionResult;
    }

    public void batchHandleOnlineChangeAndInitLeader(Set<TableBucket> tableBuckets) {
        if (tableBuckets.isEmpty()) {
            return;
        }

        TableBucket first = tableBuckets.iterator().next();
        BatchRegisterLeadAndIsr batchRegister =
                new BatchRegisterLeadAndIsr(first.getTableId(), first.getPartitionId());
        for (TableBucket tableBucket : tableBuckets) {
            // precheck partition name
            BucketState currentState = coordinatorContext.getBucketState(tableBucket);
            String partitionName = null;
            if (tableBucket.getPartitionId() != null) {
                partitionName = coordinatorContext.getPartitionName(tableBucket.getPartitionId());
                if (partitionName == null) {
                    logFailedStateChange(
                            tableBucket,
                            currentState,
                            BucketState.OnlineBucket,
                            String.format(
                                    "Can't find partition name for partition: %s.",
                                    tableBucket.getPartitionId()));
                    continue;
                }
            }

            List<Integer> assignedServers = coordinatorContext.getAssignment(tableBucket);

            Optional<ElectionResult> optionalElectionResult =
                    doInitElectionForBucket(tableBucket, assignedServers);
            if (!optionalElectionResult.isPresent()) {
                logFailedStateChange(
                        tableBucket,
                        currentState,
                        BucketState.OnlineBucket,
                        "Elect result is empty.");
                continue;
            }
            ElectionResult electionResult = optionalElectionResult.get();

            batchRegister.add(
                    tableBucket,
                    electionResult.leaderAndIsr,
                    partitionName,
                    electionResult.liveReplicas);
        }

        List<RegisterTableBucketLeadAndIsrInfo> registerSuccessList = new ArrayList<>();
        List<RegisterTableBucketLeadAndIsrInfo> tableBucketLeadAndIsrInfos =
                batchRegister.getRegisterList();

        // Register the initial leader and isr.
        if (!tableBucketLeadAndIsrInfos.isEmpty()) {
            try {
                zooKeeperClient.batchRegisterLeaderAndIsrForTablePartition(
                        tableBucketLeadAndIsrInfos, coordinatorContext.getCoordinatorZkVersion());
                registerSuccessList.addAll(tableBucketLeadAndIsrInfos);
            } catch (Exception e) {
                LOG.error(
                        "Fail to batch create state node for table buckets in zookeeper. The first bucket info: {}",
                        stringifyBucket(tableBucketLeadAndIsrInfos.get(0).getTableBucket()),
                        e);
                // Failed in batch mode, try to register one by one.
                registerSuccessList.addAll(
                        tryRegisterLeaderAndIsrOneByOne(tableBucketLeadAndIsrInfos));
            }
        }

        for (RegisterTableBucketLeadAndIsrInfo info : registerSuccessList) {
            TableBucket tableBucket = info.getTableBucket();
            LeaderAndIsr leaderAndIsr = info.getLeaderAndIsr();
            coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);

            // transmit state
            doStateChange(tableBucket, BucketState.OnlineBucket);
            // then send request to the tablet servers
            coordinatorRequestBatch.addNotifyLeaderRequestForTabletServers(
                    new HashSet<>(info.getLiveReplicas()),
                    PhysicalTablePath.of(
                            coordinatorContext.getTablePathById(tableBucket.getTableId()),
                            info.getPartitionName()),
                    tableBucket,
                    coordinatorContext.getAssignment(tableBucket),
                    leaderAndIsr);
        }
    }

    private Optional<ElectionResult> doInitElectionForBucket(
            TableBucket tableBucket, List<Integer> assignedServers) {
        // filter out the live servers
        List<Integer> liveServers =
                assignedServers.stream()
                        .filter((server) -> coordinatorContext.isReplicaOnline(server, tableBucket))
                        .collect(Collectors.toList());
        // todo, consider this case, may reassign with other servers?
        if (liveServers.isEmpty()) {
            LOG.error(
                    "Encountered error during state change of table bucket {} from "
                            + "New to Online, assigned replicas are {}, live tablet servers are empty, "
                            + "No assigned replica is alive.",
                    stringifyBucket(tableBucket),
                    assignedServers);
            return Optional.empty();
        }
        if (liveServers.size() != assignedServers.size()) {
            LOG.warn(
                    "The assigned replicas are {}, but the live tablet servers are {}, which is less than "
                            + "assigned replicas.",
                    assignedServers,
                    liveServers);
        }
        // For the case that the table bucket has been initialized, we use all the live assigned
        // servers as inSyncReplica set.
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableBucket.getTableId());
        boolean standbyEnabled =
                tableInfo.hasPrimaryKey() && tableInfo.getTableConfig().isStandbyReplicaEnabled();
        Optional<ElectionResult> resultOpt =
                initReplicaLeaderElection(
                        assignedServers,
                        liveServers,
                        coordinatorContext.getCoordinatorEpoch(),
                        standbyEnabled);
        if (!resultOpt.isPresent()) {
            LOG.error(
                    "The leader election for table bucket {} is empty.",
                    stringifyBucket(tableBucket));
            return Optional.empty();
        }
        return resultOpt;
    }

    private List<RegisterTableBucketLeadAndIsrInfo> tryRegisterLeaderAndIsrOneByOne(
            List<RegisterTableBucketLeadAndIsrInfo> registerList) {
        List<RegisterTableBucketLeadAndIsrInfo> registerSuccessList = new ArrayList<>();
        for (RegisterTableBucketLeadAndIsrInfo info : registerList) {
            try {
                zooKeeperClient.registerLeaderAndIsr(
                        info.getTableBucket(),
                        info.getLeaderAndIsr(),
                        coordinatorContext.getCoordinatorZkVersion());
                registerSuccessList.add(info);
            } catch (Exception e) {
                LOG.error(
                        "Fail to create state node for table bucket {} in zookeeper.",
                        stringifyBucket(info.getTableBucket()),
                        e);
            }
        }
        return registerSuccessList;
    }

    private Optional<ElectionResult> electNewLeaderForTableBuckets(
            TableBucket tableBucket, ReplicaLeaderElection electionStrategy) {
        LeaderAndIsr leaderAndIsr;
        try {
            leaderAndIsr = zooKeeperClient.getLeaderAndIsr(tableBucket).get();
        } catch (Exception e) {
            LOG.error("Can't get state for table bucket {}.", stringifyBucket(tableBucket), e);
            return Optional.empty();
        }
        Optional<ElectionResult> optionalElectionResult =
                electNewLeaderForTableBucket(tableBucket, leaderAndIsr, electionStrategy);
        if (!optionalElectionResult.isPresent()) {
            return Optional.empty();
        }
        ElectionResult electionResult = optionalElectionResult.get();
        try {
            zooKeeperClient.updateLeaderAndIsr(
                    tableBucket,
                    electionResult.leaderAndIsr,
                    coordinatorContext.getCoordinatorZkVersion());
        } catch (Exception e) {
            LOG.error(
                    "Fail to update bucket LeaderAndIsr for table bucket {}.",
                    stringifyBucket(tableBucket),
                    e);
            return Optional.empty();
        }
        coordinatorContext.putBucketLeaderAndIsr(tableBucket, electionResult.leaderAndIsr);
        return optionalElectionResult;
    }

    private Optional<ElectionResult> electNewLeaderForTableBucket(
            TableBucket tableBucket,
            LeaderAndIsr leaderAndIsr,
            ReplicaLeaderElection electionStrategy) {
        if (leaderAndIsr.coordinatorEpoch() > coordinatorContext.getCoordinatorEpoch()) {
            LOG.error(
                    "Aborted leader election for table bucket {} since the bucket state path was "
                            + "already written by another coordinator server. This probably means that the current coordinator server {}"
                            + " went through a soft failure and another coordinator was elected with epoch {}.",
                    tableBucket,
                    coordinatorContext.getCoordinatorEpoch(),
                    leaderAndIsr.coordinatorEpoch());
            return Optional.empty();
        }
        // re-election
        Optional<ElectionResult> optionalElectionResult =
                electLeader(tableBucket, leaderAndIsr, electionStrategy);
        if (!optionalElectionResult.isPresent()) {
            LOG.error(
                    "The result of elect leader for table bucket {} is empty.",
                    stringifyBucket(tableBucket));
            return Optional.empty();
        }
        return optionalElectionResult;
    }

    private boolean checkValidTableBucketStateChange(
            TableBucket tableBucket, BucketState targetState) {
        if (targetState == BucketState.OnlineBucket
                && coordinatorContext.isBulkLoadPublicationPending(tableBucket)) {
            return false;
        }
        BucketState curState = coordinatorContext.getBucketState(tableBucket);
        if (isValidReplicaStateTransition(curState, targetState)) {
            return true;
        } else {
            logInvalidTransition(tableBucket, curState, targetState);
            logFailedStateChange(
                    tableBucket, curState, targetState, "Invalid TableBucket State Transition.");
            return false;
        }
    }

    private void doStateChange(TableBucket tableBucket, @Nullable BucketState targetState) {
        BucketState previousState;
        if (targetState != null) {
            previousState = coordinatorContext.putBucketState(tableBucket, targetState);
        } else {
            previousState = coordinatorContext.removeBucketState(tableBucket);
        }
        logSuccessfulStateChange(tableBucket, previousState, targetState);
    }

    private boolean isValidReplicaStateTransition(BucketState curState, BucketState targetState) {
        return targetState.getValidPreviousStates().contains(curState);
    }

    private void logInvalidTransition(
            TableBucket tableBucket, BucketState curState, BucketState targetState) {
        LOG.error(
                "Table bucket {} should be one of {} states before moving to {} state."
                        + " Instead it is in {}.",
                stringifyBucket(tableBucket),
                targetState.getValidPreviousStates(),
                targetState,
                curState);
    }

    private void logFailedStateChange(
            TableBucket tableBucket,
            BucketState currState,
            BucketState targetState,
            String reason) {
        LOG.error(
                "Fail to change state for table bucket {} from {} to {}, reason: {}",
                stringifyBucket(tableBucket),
                currState,
                targetState,
                reason);
    }

    private void logSuccessfulStateChange(
            TableBucket tableBucket, BucketState currState, BucketState targetState) {
        LOG.debug(
                "Successfully changed state for table bucket {} from {} to {}.",
                stringifyBucket(tableBucket),
                currState,
                targetState);
    }

    private String stringifyBucket(TableBucket tableBucket) {
        if (tableBucket.getPartitionId() == null) {
            return String.format(
                    "TableBucket{tableId=%d, bucket=%d, tablePath=%s}",
                    tableBucket.getTableId(),
                    tableBucket.getBucket(),
                    coordinatorContext.getTablePathById(tableBucket.getTableId()));
        } else {
            return String.format(
                    "TableBucket{tableId=%d, partitionId=%d, bucket=%d, tablePath=%s, partition=%s}",
                    tableBucket.getTableId(),
                    tableBucket.getPartitionId(),
                    tableBucket.getBucket(),
                    coordinatorContext.getTablePathById(tableBucket.getTableId()),
                    coordinatorContext.getPartitionName(tableBucket.getPartitionId()));
        }
    }

    /**
     * Elect a new leader for bucket, it'll always elect one from the live replicas in isr set.
     *
     * <p>The elect cases including:
     *
     * <ol>
     *   <li>new or offline bucket
     *   <li>tabletServer controlled shutdown
     * </ol>
     */
    private Optional<ElectionResult> electLeader(
            TableBucket tableBucket,
            LeaderAndIsr leaderAndIsr,
            ReplicaLeaderElection electionStrategy) {
        List<Integer> assignment = coordinatorContext.getAssignment(tableBucket);
        // filter out the live servers
        List<Integer> liveReplicas =
                assignment.stream()
                        .filter(replica -> coordinatorContext.isReplicaOnline(replica, tableBucket))
                        .collect(Collectors.toList());
        // we'd like use the first live replica as the new leader
        if (liveReplicas.isEmpty()) {
            LOG.warn("No any live replica for table bucket {}.", stringifyBucket(tableBucket));
            return Optional.empty();
        }

        Optional<ElectionResult> resultOpt = Optional.empty();
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableBucket.getTableId());
        boolean standbyReplicaEnabled =
                tableInfo.hasPrimaryKey() && tableInfo.getTableConfig().isStandbyReplicaEnabled();
        if (electionStrategy instanceof DefaultLeaderElection) {
            resultOpt =
                    ((DefaultLeaderElection) electionStrategy)
                            .leaderElection(
                                    assignment, liveReplicas, leaderAndIsr, standbyReplicaEnabled);
        } else if (electionStrategy instanceof ControlledShutdownLeaderElection) {
            Set<Integer> shuttingDownTabletServers = coordinatorContext.shuttingDownTabletServers();
            resultOpt =
                    ((ControlledShutdownLeaderElection) electionStrategy)
                            .leaderElection(
                                    assignment,
                                    liveReplicas,
                                    leaderAndIsr,
                                    shuttingDownTabletServers,
                                    standbyReplicaEnabled);
        } else if (electionStrategy instanceof ReassignmentLeaderElection) {
            resultOpt =
                    ((ReassignmentLeaderElection) electionStrategy)
                            .leaderElection(liveReplicas, leaderAndIsr, standbyReplicaEnabled);
        }

        if (!resultOpt.isPresent()) {
            LOG.error(
                    "The leader election for table bucket {} is empty, assignment: {}, live replicas: {}, leaderAndIsr: {}, strategy: {}",
                    stringifyBucket(tableBucket),
                    assignment,
                    liveReplicas,
                    leaderAndIsr,
                    electionStrategy);
            return Optional.empty();
        }
        return resultOpt;
    }

    /** The result of leader election. */
    public static class ElectionResult {
        private final List<Integer> liveReplicas;
        private final LeaderAndIsr leaderAndIsr;

        public ElectionResult(List<Integer> liveReplicas, LeaderAndIsr leaderAndIsr) {
            this.liveReplicas = liveReplicas;
            this.leaderAndIsr = leaderAndIsr;
        }

        public List<Integer> getLiveReplicas() {
            return liveReplicas;
        }

        public LeaderAndIsr getLeaderAndIsr() {
            return leaderAndIsr;
        }
    }

    /**
     * Init replica leader election when the bucket is new created.
     *
     * @param assignments the assignments
     * @param aliveReplicas the alive replicas
     * @param coordinatorEpoch the coordinator epoch
     * @param standbyReplicaEnabled whether standby replica is enabled for this table bucket
     * @return the election result
     */
    @VisibleForTesting
    public static Optional<ElectionResult> initReplicaLeaderElection(
            List<Integer> assignments,
            List<Integer> aliveReplicas,
            int coordinatorEpoch,
            boolean standbyReplicaEnabled) {
        // First we will filter out the assignment list to only contain the alive replicas.
        List<Integer> availableReplicas =
                assignments.stream().filter(aliveReplicas::contains).collect(Collectors.toList());

        // If the assignment list is empty, we return empty.
        if (availableReplicas.isEmpty()) {
            return Optional.empty();
        }

        //  Then we will use the first replica in assignment as the leader replica.
        int leader = availableReplicas.get(0);

        // If standby replica is enabled, we will use the second replica in assignment as the
        // standby if exists.
        List<Integer> standbyReplicas = new ArrayList<>();
        if (standbyReplicaEnabled) {
            if (availableReplicas.size() > 1) {
                standbyReplicas.add(availableReplicas.get(1));
            }
        }

        return Optional.of(
                new ElectionResult(
                        availableReplicas,
                        new LeaderAndIsr(
                                leader,
                                0,
                                availableReplicas,
                                standbyReplicas,
                                coordinatorEpoch,
                                0)));
    }
}
