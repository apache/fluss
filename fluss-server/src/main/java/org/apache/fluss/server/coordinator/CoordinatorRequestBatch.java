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

import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.rpc.messages.NotifyKvSnapshotOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyRemoteLogOffsetsRequest;
import org.apache.fluss.rpc.messages.PbNotifyLakeTableOffsetReqForBucket;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrReqForBucket;
import org.apache.fluss.rpc.messages.PbStopReplicaReqForBucket;
import org.apache.fluss.rpc.messages.PbStopReplicaRespForBucket;
import org.apache.fluss.rpc.messages.StopReplicaRequest;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.coordinator.event.DeleteReplicaResponseReceivedEvent;
import org.apache.fluss.server.coordinator.event.EventManager;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrRequestContext;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrResponseReceivedEvent;
import org.apache.fluss.server.coordinator.rebalance.RebalanceExecutionKey;
import org.apache.fluss.server.entity.DeleteReplicaResultForBucket;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.fluss.server.metadata.PartitionMetadata.DELETED_PARTITION_NAME;
import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getNotifyLeaderAndIsrResponseData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyBucketLeaderAndIsr;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyKvSnapshotOffsetRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyLakeTableOffsetForBucket;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyLeaderAndIsrRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyRemoteLogOffsetsRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeStopBucketReplica;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toTableBucket;
import static org.apache.fluss.utils.Preconditions.checkState;

/** A request sender for coordinator server to request to tablet server by batch. */
public class CoordinatorRequestBatch {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorRequestBatch.class);

    private static final Schema EMPTY_SCHEMA = Schema.newBuilder().build();
    private static final TableDescriptor EMPTY_TABLE_DESCRIPTOR =
            TableDescriptor.builder().schema(EMPTY_SCHEMA).distributedBy(0).build();
    private static final String EMPTY_REMOTE_DATA_DIR = "";

    // a map from tablet server to notify the leader and isr for each bucket.
    private final Map<Integer, Map<TableBucket, PbNotifyLeaderAndIsrReqForBucket>>
            notifyLeaderAndIsrRequestMap = new HashMap<>();
    // a map from tablet server to stop replica for each bucket.
    private final Map<Integer, Map<TableBucket, PbStopReplicaReqForBucket>> stopReplicaRequestMap =
            new HashMap<>();

    // a set of tabletServers to send update metadata request.
    private final Set<Integer> updateMetadataRequestTabletServerSet = new HashSet<>();
    // a map from tableId to bucket metadata to update.
    private final Map<Long, List<BucketMetadata>> updateMetadataRequestBucketMap = new HashMap<>();
    // a map from tableId to (a map from partitionId to bucket metadata) to update.
    private final Map<Long, Map<Long, List<BucketMetadata>>> updateMetadataRequestPartitionMap =
            new HashMap<>();

    private final Map<Long, PartitionTombstone> updateMetadataRequestTombstones = new HashMap<>();

    // a map from tablet server to notify remote log offsets request.
    private final Map<Integer, NotifyRemoteLogOffsetsRequest> notifyRemoteLogOffsetsRequestMap =
            new HashMap<>();
    // a map from tablet server to notify kv snapshot offset request.
    private final Map<Integer, NotifyKvSnapshotOffsetRequest> notifyKvSnapshotOffsetRequestMap =
            new HashMap<>();

    private final Map<Integer, Map<TableBucket, PbNotifyLakeTableOffsetReqForBucket>>
            notifyLakeTableOffsetRequestMap = new HashMap<>();

    private final Map<TableBucket, Long> partitionDropCheckIds = new HashMap<>();

    private final CoordinatorChannelManager coordinatorChannelManager;
    private final EventManager eventManager;
    private final CoordinatorContext coordinatorContext;
    private final Function<TableBucket, RebalanceExecutionKey> rebalanceExecutionKeyResolver;

    public CoordinatorRequestBatch(
            CoordinatorChannelManager coordinatorChannelManager,
            EventManager eventManager,
            CoordinatorContext coordinatorContext,
            Function<TableBucket, RebalanceExecutionKey> rebalanceExecutionKeyResolver) {
        this.coordinatorChannelManager = coordinatorChannelManager;
        this.eventManager = eventManager;
        this.coordinatorContext = coordinatorContext;
        this.rebalanceExecutionKeyResolver = rebalanceExecutionKeyResolver;
    }

    public void newBatch() {
        if (!notifyLeaderAndIsrRequestMap.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "The NotifyLeaderAndIsr batch request from coordinator to tablet server is not empty while creating "
                                    + "a new one. Some NotifyLeaderAndIsr request in %s might be lost.",
                            notifyLeaderAndIsrRequestMap));
        }
        if (!stopReplicaRequestMap.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "The StopReplica batch request from coordinator to tablet server is not empty while creating "
                                    + "a new one. Some StopReplica request in %s might be lost.",
                            stopReplicaRequestMap));
        }
        if (!updateMetadataRequestTabletServerSet.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "The UpdateMetadata request from coordinator to tablet server is not empty while creating "
                                    + "a new one. Some UpdateMetadata request in %s might be lost.",
                            updateMetadataRequestTabletServerSet));
        }
        checkState(updateMetadataRequestTombstones.isEmpty(), "Unsent partition tombstones.");

        if (!notifyRemoteLogOffsetsRequestMap.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "The DeleteLogSegments request from coordinator to tablet server is not empty while creating "
                                    + "a new one. Some DeleteLogSegments request in %s might be lost.",
                            notifyRemoteLogOffsetsRequestMap));
        }

        if (!notifyLakeTableOffsetRequestMap.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "The NotifyLakeTableOffset request from coordinator to tablet server is not empty while creating "
                                    + "a new one. Some NotifyLakeTableOffset request in %s might be lost.",
                            notifyLakeTableOffsetRequestMap));
        }
    }

    public void sendRequestToTabletServers(int coordinatorEpoch) {
        try {
            sendNotifyLeaderAndIsrRequest(coordinatorEpoch);
            sendUpdateMetadataRequest();
            sendNotifyRemoteLogOffsetsRequest(coordinatorEpoch);
            sendNotifyKvSnapshotOffsetRequest(coordinatorEpoch);
            sendStopRequest(coordinatorEpoch);
        } catch (Throwable t) {
            if (!notifyLeaderAndIsrRequestMap.isEmpty()) {
                LOG.error(
                        "Haven't been able to send notify leader and isr requests, current state of the map is {}.",
                        notifyLeaderAndIsrRequestMap,
                        t);
            }
            if (!updateMetadataRequestTabletServerSet.isEmpty()) {
                LOG.error(
                        "Haven't been able to send update metadata requests, current state of the map is {}.",
                        updateMetadataRequestTabletServerSet,
                        t);
            }
            if (!stopReplicaRequestMap.isEmpty()) {
                LOG.error(
                        "Haven't been able to send stop replica requests, current state of the map is {}.",
                        stopReplicaRequestMap,
                        t);
            }
            if (!notifyRemoteLogOffsetsRequestMap.isEmpty()) {
                LOG.error(
                        "Haven't been able to send delete log segments requests, current state of the map is {}.",
                        notifyRemoteLogOffsetsRequestMap,
                        t);
            }
            if (!notifyLakeTableOffsetRequestMap.isEmpty()) {
                LOG.error(
                        "Haven't been able to send notify lake house data requests, current state of the map is {}.",
                        notifyLakeTableOffsetRequestMap,
                        t);
            }
            throw new IllegalStateException(t);
        }
    }

    /** Adds a frozen-leader check to the existing control request batch. */
    public void addPartitionDropCheck(
            PhysicalTablePath path, TableBucket bucket, LeaderAndIsr role, long checkId) {
        PbNotifyLeaderAndIsrReqForBucket request =
                makeNotifyBucketLeaderAndIsr(
                        new NotifyLeaderAndIsrData(
                                path,
                                bucket,
                                coordinatorContext.getAssignment(bucket),
                                role,
                                getBucketCount(bucket),
                                getBucketCountEpoch(bucket.getTableId())));
        request.setFrozen(true);
        notifyLeaderAndIsrRequestMap
                .computeIfAbsent(role.leader(), ignored -> new HashMap<>())
                .put(bucket, request);
        partitionDropCheckIds.put(bucket, checkId);
    }

    public void addNotifyLeaderRequestForTabletServers(
            Set<Integer> tabletServers,
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            List<Integer> bucketReplicas,
            LeaderAndIsr leaderAndIsr) {
        Integer bucketCount = getBucketCount(tableBucket);
        Long bucketCountEpoch = getBucketCountEpoch(tableBucket.getTableId());
        Long partitionId = tableBucket.getPartitionId();
        Boolean frozen =
                partitionId == null ? null : coordinatorContext.isPartitionFrozen(partitionId);

        tabletServers.stream()
                .filter(s -> s >= 0 && !coordinatorContext.shuttingDownTabletServers().contains(s))
                .forEach(
                        id -> {
                            if (id == leaderAndIsr.leader()
                                    && partitionId != null
                                    && coordinatorContext.isPartitionFreezePending(partitionId)) {
                                // Reconciliation will notify the leader after resolving the freeze.
                                return;
                            }
                            Map<TableBucket, PbNotifyLeaderAndIsrReqForBucket>
                                    notifyBucketLeaderAndIsr =
                                            notifyLeaderAndIsrRequestMap.computeIfAbsent(
                                                    id, k -> new HashMap<>());
                            PbNotifyLeaderAndIsrReqForBucket notifyLeaderAndIsrForBucket =
                                    makeNotifyBucketLeaderAndIsr(
                                            new NotifyLeaderAndIsrData(
                                                    tablePath,
                                                    tableBucket,
                                                    bucketReplicas,
                                                    leaderAndIsr,
                                                    bucketCount,
                                                    bucketCountEpoch,
                                                    frozen));
                            notifyBucketLeaderAndIsr.put(tableBucket, notifyLeaderAndIsrForBucket);
                        });

        // TODO for these cases, we can send NotifyLeaderAndIsrRequest instead of another
        // updateMetadata request, trace by: https://github.com/apache/fluss/issues/983
        // Location updates require the bucket's replica assignment even when its count is known.
        Map<Integer, List<Integer>> assignment =
                tableBucket.getPartitionId() == null
                        ? coordinatorContext.getTableAssignment(tableBucket.getTableId())
                        : coordinatorContext.getPartitionAssignment(
                                new TablePartition(
                                        tableBucket.getTableId(), tableBucket.getPartitionId()));
        if (assignment.containsKey(tableBucket.getBucket())) {
            addUpdateMetadataRequestForTabletServers(
                    coordinatorContext.getLiveTabletServers().keySet(),
                    null,
                    null,
                    Collections.singleton(tableBucket));
        }
    }

    /**
     * The logical count of the bucket's owning table/partition, or null before that layout count
     * has been loaded. Activation carries the count independently of incremental location updates.
     */
    private @Nullable Integer getBucketCount(TableBucket tableBucket) {
        if (tableBucket.getPartitionId() != null) {
            return coordinatorContext.getPartitionBucketCount(
                    new TablePartition(tableBucket.getTableId(), tableBucket.getPartitionId()));
        }
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableBucket.getTableId());
        return tableInfo == null ? null : tableInfo.getNumBuckets();
    }

    private @Nullable Long getBucketCountEpoch(long tableId) {
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        return tableInfo == null ? null : tableInfo.getBucketCountEpoch();
    }

    public void addStopReplicaRequestForTabletServers(
            Set<Integer> tabletServers,
            TableBucket tableBucket,
            boolean deleteLocal,
            boolean deleteRemote,
            int leaderEpoch) {
        tabletServers.stream()
                .filter(s -> s >= 0)
                .forEach(
                        id -> {
                            Map<TableBucket, PbStopReplicaReqForBucket> stopBucketReplica =
                                    stopReplicaRequestMap.computeIfAbsent(id, k -> new HashMap<>());
                            // reduce delete flag, if it has been marked as deleted,
                            // we will set it as delete replica
                            boolean alreadyDeleteLocal =
                                    stopBucketReplica.get(tableBucket) != null
                                            && stopBucketReplica.get(tableBucket).isDelete();
                            boolean alreadyDeleteRemote =
                                    stopBucketReplica.get(tableBucket) != null
                                            && stopBucketReplica.get(tableBucket).isDeleteRemote();
                            PbStopReplicaReqForBucket protoStopReplicaForBucket =
                                    makeStopBucketReplica(
                                            tableBucket,
                                            alreadyDeleteLocal || deleteLocal,
                                            alreadyDeleteRemote || deleteRemote,
                                            leaderEpoch);
                            stopBucketReplica.put(tableBucket, protoStopReplicaForBucket);
                        });
    }

    /**
     * Add updateMetadata request for tabletServers when these cases happen:
     *
     * <ol>
     *   <li>case1: coordinatorServer re-start to re-initial coordinatorContext
     *   <li>case2: Table create and bucketAssignment generated, case will happen for new created
     *       none-partitioned table
     *   <li>case3: Table create and bucketAssignment don't generated, case will happen for new
     *       created partitioned table
     *   <li>case4: Table deletion sends the original table ID and the legacy deletion marker.
     *   <li>case5: Partition create and bucketAssignment of this partition generated.
     *   <li>case6: Partition deletion sends the original partition ID and the deletion name.
     *   <li>case7: Leader and isr is changed for these input tableBuckets
     *   <li>case8: One newly tabletServer added into cluster
     *   <li>case9: One tabletServer is removed from cluster
     *   <li>case10: schemaId is changed after table is created.
     *   <li>case 11: TableRegistration changed after table is created.
     * </ol>
     */
    // todo: improve this with different phase enum.
    public void addUpdateMetadataRequestForTabletServers(
            Set<Integer> tabletServers,
            @Nullable Long tableId,
            @Nullable Long partitionId,
            Set<TableBucket> tableBuckets) {
        // case9:
        tabletServers.stream()
                .filter(s -> s >= 0)
                .forEach(updateMetadataRequestTabletServerSet::add);

        if (tableId != null) {
            if (partitionId != null) {
                // case6
                updateMetadataRequestPartitionMap
                        .computeIfAbsent(tableId, k -> new HashMap<>())
                        .put(partitionId, Collections.emptyList());
            } else {
                // case3, case4, case10, case 11
                updateMetadataRequestBucketMap.put(tableId, Collections.emptyList());
            }
        } else {
            // case1, case2, case5, case7, case8
            for (TableBucket tableBucket : tableBuckets) {
                long currentTableId = tableBucket.getTableId();
                Long currentPartitionId = tableBucket.getPartitionId();
                // case1, case2
                Optional<LeaderAndIsr> bucketLeaderAndIsr =
                        coordinatorContext.getBucketLeaderAndIsr(tableBucket);
                Integer leaderEpoch =
                        bucketLeaderAndIsr.map(LeaderAndIsr::leaderEpoch).orElse(null);
                Integer leader = bucketLeaderAndIsr.map(LeaderAndIsr::leader).orElse(null);
                List<Integer> isr =
                        bucketLeaderAndIsr.map(LeaderAndIsr::isr).orElse(Collections.emptyList());
                int bucketEpoch =
                        bucketLeaderAndIsr
                                .map(LeaderAndIsr::bucketEpoch)
                                .orElse(BucketMetadata.NO_LEADER_ISR_STATE_EPOCH);
                if (currentPartitionId == null) {
                    Map<Integer, List<Integer>> tableAssignment =
                            coordinatorContext.getTableAssignment(currentTableId);
                    BucketMetadata bucketMetadata =
                            new BucketMetadata(
                                    tableBucket.getBucket(),
                                    leader,
                                    leaderEpoch,
                                    tableAssignment.get(tableBucket.getBucket()),
                                    isr,
                                    bucketEpoch);
                    updateMetadataRequestBucketMap
                            .computeIfAbsent(currentTableId, k -> new ArrayList<>())
                            .add(bucketMetadata);
                } else {
                    TablePartition tablePartition =
                            new TablePartition(currentTableId, currentPartitionId);
                    Map<Integer, List<Integer>> partitionAssignment =
                            coordinatorContext.getPartitionAssignment(tablePartition);
                    BucketMetadata bucketMetadata =
                            new BucketMetadata(
                                    tableBucket.getBucket(),
                                    leader,
                                    leaderEpoch,
                                    partitionAssignment.get(tableBucket.getBucket()),
                                    isr,
                                    bucketEpoch);
                    updateMetadataRequestPartitionMap
                            .computeIfAbsent(currentTableId, k -> new HashMap<>())
                            .computeIfAbsent(tableBucket.getPartitionId(), k -> new ArrayList<>())
                            .add(bucketMetadata);
                }
            }
        }
    }

    public void addNotifyRemoteLogOffsetsRequestForTabletServers(
            List<Integer> tabletServers,
            TableBucket tableBucket,
            long remoteLogStartOffset,
            long remoteLogEndOffset,
            long highestCopiedEndOffset) {
        tabletServers.stream()
                .filter(s -> s >= 0)
                .forEach(
                        id ->
                                notifyRemoteLogOffsetsRequestMap.put(
                                        id,
                                        makeNotifyRemoteLogOffsetsRequest(
                                                tableBucket,
                                                remoteLogStartOffset,
                                                remoteLogEndOffset,
                                                highestCopiedEndOffset)));
    }

    public void addNotifyKvSnapshotOffsetRequestForTabletServers(
            List<Integer> tabletServers, TableBucket tableBucket, long minRetainOffset) {
        tabletServers.stream()
                .filter(s -> s >= 0)
                .forEach(
                        id ->
                                notifyKvSnapshotOffsetRequestMap.put(
                                        id,
                                        makeNotifyKvSnapshotOffsetRequest(
                                                tableBucket, minRetainOffset)));
    }

    public void addNotifyLakeTableOffsetRequestForTableServers(
            List<Integer> tabletServers,
            TableBucket tableBucket,
            LakeTableSnapshot lakeTableSnapshot,
            @Nullable Long maxTieredTimestamp) {
        tabletServers.stream()
                .filter(s -> s >= 0)
                .forEach(
                        id -> {
                            Map<TableBucket, PbNotifyLakeTableOffsetReqForBucket>
                                    notifyLakeTableOffsetReqForBucketMap =
                                            notifyLakeTableOffsetRequestMap.computeIfAbsent(
                                                    id, k -> new HashMap<>());
                            notifyLakeTableOffsetReqForBucketMap.put(
                                    tableBucket,
                                    makeNotifyLakeTableOffsetForBucket(
                                            tableBucket, lakeTableSnapshot, maxTieredTimestamp));
                        });
    }

    private void sendNotifyLeaderAndIsrRequest(int coordinatorEpoch) {
        for (Map.Entry<Integer, Map<TableBucket, PbNotifyLeaderAndIsrReqForBucket>>
                notifyRequestEntry : notifyLeaderAndIsrRequestMap.entrySet()) {
            // send request for each tablet server
            Integer serverId = notifyRequestEntry.getKey();
            NotifyLeaderAndIsrRequest notifyLeaderAndIsrRequest =
                    makeNotifyLeaderAndIsrRequest(
                            coordinatorEpoch, notifyRequestEntry.getValue().values());
            Map<TableBucket, NotifyLeaderAndIsrRequestContext> requestContexts = new HashMap<>();
            for (Map.Entry<TableBucket, PbNotifyLeaderAndIsrReqForBucket> entry :
                    notifyRequestEntry.getValue().entrySet()) {
                PbNotifyLeaderAndIsrReqForBucket request = entry.getValue();
                requestContexts.put(
                        entry.getKey(),
                        new NotifyLeaderAndIsrRequestContext(
                                coordinatorEpoch,
                                request.getLeader(),
                                request.getLeaderEpoch(),
                                request.getBucketEpoch(),
                                rebalanceExecutionKeyResolver.apply(entry.getKey()),
                                partitionDropCheckIds.getOrDefault(entry.getKey(), 0L)));
            }

            // Track exactly which buckets THIS request marked as pending leader activation. Only
            // those entries (where leader == serverId) need to be cleared if the request fails
            Set<TableBucket> addedToPendingLeaderActivation = new HashSet<>();
            for (Map.Entry<TableBucket, PbNotifyLeaderAndIsrReqForBucket> entry :
                    notifyRequestEntry.getValue().entrySet()) {
                int leader = entry.getValue().getLeader();
                if (leader == serverId && !partitionDropCheckIds.containsKey(entry.getKey())) {
                    coordinatorContext.addPendingLeaderActivation(entry.getKey());
                    addedToPendingLeaderActivation.add(entry.getKey());
                }
            }

            coordinatorChannelManager.sendBucketLeaderAndIsrRequest(
                    serverId,
                    notifyLeaderAndIsrRequest,
                    requestContexts.values().stream()
                            .anyMatch(context -> context.getPartitionDropCheckId() != 0),
                    (response, throwable) -> {
                        if (throwable != null) {
                            LOG.warn(
                                    "Failed to send notify leader and isr request to tablet server {}.",
                                    serverId,
                                    throwable);
                            // todo: in FLUSS-55886145, we will introduce a sender thread to send
                            // the request, and retry if encounter any error; It may happens that
                            // the tablet server is offline and will always got error. But,
                            // coordinator will remove the sender for the tablet server and mark all
                            // replica in the tablet server as offline. so, in here, if encounter
                            // any error, we just ignore it.

                            // Clear pending state so the health API does not report stale
                            // RED. The coordinator will detect actual server death via
                            // heartbeat timeout and trigger re-election separately.
                            if (!addedToPendingLeaderActivation.isEmpty()) {
                                eventManager.put(
                                        new AccessContextEvent<Void>(
                                                ctx -> {
                                                    for (TableBucket tb :
                                                            addedToPendingLeaderActivation) {
                                                        ctx.clearPendingLeaderActivation(tb);
                                                    }
                                                    return null;
                                                }));
                            }
                            eventManager.put(
                                    new NotifyLeaderAndIsrResponseReceivedEvent(
                                            Collections.emptyList(), serverId, requestContexts));
                            return;
                        }
                        // put the response receive event into the event manager
                        eventManager.put(
                                new NotifyLeaderAndIsrResponseReceivedEvent(
                                        getNotifyLeaderAndIsrResponseData(response),
                                        serverId,
                                        requestContexts));
                    });
        }
        notifyLeaderAndIsrRequestMap.clear();
        partitionDropCheckIds.clear();
    }

    private void sendStopRequest(int coordinatorEpoch) {
        for (Map.Entry<Integer, Map<TableBucket, PbStopReplicaReqForBucket>> stopReplciaEntry :
                stopReplicaRequestMap.entrySet()) {
            // send request for each tablet server
            Integer serverId = stopReplciaEntry.getKey();

            // construct the stop replica request
            Map<TableBucket, PbStopReplicaReqForBucket> stopReplicas = stopReplciaEntry.getValue();
            StopReplicaRequest stopReplicaRequest = new StopReplicaRequest();
            stopReplicaRequest
                    .setCoordinatorEpoch(coordinatorEpoch)
                    .addAllStopReplicasReqs(stopReplicas.values());

            // we collect the buckets whose replica is to be deleted
            Set<TableBucket> deletedReplicaBuckets =
                    stopReplicas.values().stream()
                            .filter(pbBucket -> pbBucket.isDelete() && pbBucket.isDeleteRemote())
                            .map(t -> toTableBucket(t.getTableBucket()))
                            .collect(Collectors.toSet());

            coordinatorChannelManager.sendStopBucketReplicaRequest(
                    serverId,
                    stopReplicaRequest,
                    (response, throwable) -> {
                        if (throwable != null) {
                            // todo: in FLUSS-55886145, we will introduce a sender thread to send
                            // the request.
                            // in here, we just ignore the error.
                            LOG.warn(
                                    "Failed to send stop replica request to tablet server {}.",
                                    serverId,
                                    throwable);
                            return;
                        }
                        // handle the response
                        List<DeleteReplicaResultForBucket> deleteReplicaResultForBuckets =
                                new ArrayList<>();
                        List<PbStopReplicaRespForBucket> stopReplicasResps =
                                response.getStopReplicasRespsList();
                        // construct the result for stop replica
                        // for each replica
                        for (PbStopReplicaRespForBucket stopReplicaRespForBucket :
                                stopReplicasResps) {
                            TableBucket tableBucket =
                                    toTableBucket(stopReplicaRespForBucket.getTableBucket());

                            // now, for stop replica(delete=false), it's best effort without any
                            // error handling.
                            // currently, it only happens in the two case:
                            // 1. send stop replica(delete = false) for table deletion, if it fails,
                            // the following step will trigger replica to ReplicaDeletionStarted
                            // will send stop replica(delete =true) which will retry if fail.
                            // 2. send notify leader and isr request to tablet server, but the
                            // tablet server fail to init a replica
                            // then, it'll send stop replica(delete = false) to the tablet server to
                            // make the tablet server can stop the replica; It's still fine if
                            // sending stop replica fail.
                            // todo: let's revisit here to see whether we can
                            // really ignore the error after
                            // we finish the logic of tablet server.

                            // but for stop replica(delete=true), we need to handle the error and
                            // retry deletion.

                            // filter out the  error response for replica deletion.
                            if (deletedReplicaBuckets.contains(tableBucket)) {
                                DeleteReplicaResultForBucket deleteReplicaResultForBucket;
                                TableBucketReplica tableBucketReplica =
                                        new TableBucketReplica(tableBucket, serverId);
                                // if fail;
                                if (stopReplicaRespForBucket.hasErrorCode()) {
                                    deleteReplicaResultForBucket =
                                            new DeleteReplicaResultForBucket(
                                                    tableBucketReplica.getTableBucket(),
                                                    serverId,
                                                    ApiError.fromErrorMessage(
                                                            stopReplicaRespForBucket));
                                } else {
                                    deleteReplicaResultForBucket =
                                            new DeleteReplicaResultForBucket(tableBucket, serverId);
                                }
                                deleteReplicaResultForBuckets.add(deleteReplicaResultForBucket);
                            }
                        }
                        // if there are any deleted replicas, construct
                        // the DeleteReplicaResponseReceivedEvent and put into event manager
                        if (!deleteReplicaResultForBuckets.isEmpty()) {
                            DeleteReplicaResponseReceivedEvent deleteReplicaResponseReceivedEvent =
                                    new DeleteReplicaResponseReceivedEvent(
                                            deleteReplicaResultForBuckets);
                            eventManager.put(deleteReplicaResponseReceivedEvent);
                        }
                    });
        }
        stopReplicaRequestMap.clear();
    }

    public void sendUpdateMetadataRequest() {
        sendUpdateMetadataRequest(null);
    }

    void addPartitionTombstones(Set<Integer> recipients, Map<Long, PartitionTombstone> tombstones) {
        updateMetadataRequestTabletServerSet.addAll(recipients);
        updateMetadataRequestTombstones.putAll(tombstones);
        for (long id : tombstones.keySet()) {
            updateMetadataRequestBucketMap.putIfAbsent(id, Collections.emptyList());
        }
    }

    void sendUpdateMetadataRequest(@Nullable BiConsumer<Integer, Set<Long>> onTombstoneFailure) {
        Set<Long> tombstoneTableIds = new HashSet<>(updateMetadataRequestTombstones.keySet());
        boolean reportTombstoneFailure = !tombstoneTableIds.isEmpty() && onTombstoneFailure != null;
        UpdateMetadataRequest updateMetadataRequest = buildUpdateMetadataRequest();
        for (Integer serverId : updateMetadataRequestTabletServerSet) {
            coordinatorChannelManager.sendUpdateMetadataRequest(
                    serverId,
                    updateMetadataRequest,
                    (response, throwable) -> {
                        if (throwable != null) {
                            LOG.debug("Failed to send update metadata request.", throwable);
                            if (reportTombstoneFailure) {
                                onTombstoneFailure.accept(serverId, tombstoneTableIds);
                            }
                        } else {
                            LOG.debug("Update metadata for server {} success.", serverId);
                        }
                    });
        }
        updateMetadataRequestTabletServerSet.clear();
        updateMetadataRequestBucketMap.clear();
        updateMetadataRequestPartitionMap.clear();
        updateMetadataRequestTombstones.clear();
    }

    public void sendNotifyRemoteLogOffsetsRequest(int coordinatorEpoch) {
        for (Map.Entry<Integer, NotifyRemoteLogOffsetsRequest> notifyRemoteLogOffsetsRequestEntry :
                notifyRemoteLogOffsetsRequestMap.entrySet()) {
            Integer serverId = notifyRemoteLogOffsetsRequestEntry.getKey();
            NotifyRemoteLogOffsetsRequest notifyRemoteLogOffsetsRequest =
                    notifyRemoteLogOffsetsRequestEntry.getValue();
            notifyRemoteLogOffsetsRequest.setCoordinatorEpoch(coordinatorEpoch);
            coordinatorChannelManager.sendNotifyRemoteLogOffsetsRequest(
                    serverId,
                    notifyRemoteLogOffsetsRequest,
                    (response, throwable) -> {
                        if (throwable != null) {
                            LOG.warn(
                                    "Failed to send notify remote log offsets request.", throwable);
                        } else {
                            LOG.debug("Notify remote log offsets for server {} success.", serverId);
                        }
                    });
        }
        notifyRemoteLogOffsetsRequestMap.clear();
    }

    public void sendNotifyKvSnapshotOffsetRequest(int coordinatorEpoch) {
        for (Map.Entry<Integer, NotifyKvSnapshotOffsetRequest> notifySnapshotOffsetRequestEntry :
                notifyKvSnapshotOffsetRequestMap.entrySet()) {
            Integer serverId = notifySnapshotOffsetRequestEntry.getKey();
            NotifyKvSnapshotOffsetRequest notifySnapshotOffsetRequest =
                    notifySnapshotOffsetRequestEntry.getValue();
            notifySnapshotOffsetRequest.setCoordinatorEpoch(coordinatorEpoch);
            coordinatorChannelManager.sendNotifyKvSnapshotOffsetRequest(
                    serverId,
                    notifySnapshotOffsetRequest,
                    (response, throwable) -> {
                        if (throwable != null) {
                            LOG.warn("Failed to send notify snapshot offset request.", throwable);
                        } else {
                            LOG.debug("Notify snapshot offset for server {} success.", serverId);
                        }
                    });
        }
        notifyKvSnapshotOffsetRequestMap.clear();
    }

    public void sendNotifyLakeTableOffsetRequest(int coordinatorEpoch) {
        for (Map.Entry<Integer, Map<TableBucket, PbNotifyLakeTableOffsetReqForBucket>>
                notifyLakeTableOffsetEntry : notifyLakeTableOffsetRequestMap.entrySet()) {
            Integer serverId = notifyLakeTableOffsetEntry.getKey();
            Map<TableBucket, PbNotifyLakeTableOffsetReqForBucket> notifyLogOffsets =
                    notifyLakeTableOffsetEntry.getValue();

            NotifyLakeTableOffsetRequest notifyLakeTableOffsetRequest =
                    new NotifyLakeTableOffsetRequest()
                            .setCoordinatorEpoch(coordinatorEpoch)
                            .addAllNotifyBucketsReqs(notifyLogOffsets.values());

            coordinatorChannelManager.sendNotifyLakeTableOffsetRequest(
                    serverId,
                    notifyLakeTableOffsetRequest,
                    (response, throwable) -> {
                        if (throwable != null) {
                            LOG.warn("Failed to send notify lake table offset.", throwable);
                        } else {
                            LOG.debug("Notify lake table offset for server {} success.", serverId);
                        }
                    });
        }
        notifyLakeTableOffsetRequestMap.clear();
    }

    private UpdateMetadataRequest buildUpdateMetadataRequest() {
        List<TableMetadata> tableMetadataList = new ArrayList<>();
        Map<Long, List<TableMetadata.IndexMetadata>> indexUpdates = new HashMap<>();
        Set<Long> owners = new HashSet<>();
        updateMetadataRequestBucketMap.forEach(
                (tableId, buckets) -> {
                    TableInfo table = coordinatorContext.getTableInfoById(tableId);
                    if (table instanceof IndexTableInfo) {
                        IndexTableInfo index = (IndexTableInfo) table;
                        owners.add(index.getMainTableId());
                        indexUpdates
                                .computeIfAbsent(
                                        index.getMainTableId(), ignored -> new ArrayList<>())
                                .add(
                                        new TableMetadata.IndexMetadata(
                                                tableId,
                                                index.getIndexName(),
                                                table.getNumBuckets(),
                                                buckets,
                                                coordinatorContext.isTableQueuedForDeletion(
                                                        tableId)));
                    } else {
                        owners.add(tableId);
                    }
                });

        List<PartitionMetadata> partitionMetadataList = new ArrayList<>();
        updateMetadataRequestPartitionMap.forEach(
                (tableId, partitionIdToBucketMetadataMap) -> {
                    boolean includeTable = coordinatorContext.isTableQueuedForDeletion(tableId);
                    for (Map.Entry<Long, List<BucketMetadata>> entry :
                            partitionIdToBucketMetadataMap.entrySet()) {
                        long partitionId = entry.getKey();
                        TablePartition partition = new TablePartition(tableId, partitionId);
                        String name;
                        if (coordinatorContext.isPartitionQueuedForDeletion(partition)) {
                            name = DELETED_PARTITION_NAME;
                        } else {
                            name = coordinatorContext.getPartitionName(partitionId);
                            checkState(
                                    name != null,
                                    "Partition name is null for partition %s",
                                    partitionId);
                            includeTable = true;
                        }
                        partitionMetadataList.add(
                                new PartitionMetadata(
                                        tableId,
                                        name,
                                        partitionId,
                                        entry.getValue(),
                                        coordinatorContext.getPartitionBucketCount(partition)));
                    }
                    // An ID-only partition deletion needs no parent metadata. Re-sending it
                    // could restore an old table if the deletion arrives after recreation.
                    if (includeTable) {
                        owners.add(tableId);
                    }
                });

        for (long owner : owners) {
            addTableMetadata(
                    tableMetadataList,
                    owner,
                    updateMetadataRequestBucketMap.getOrDefault(owner, Collections.emptyList()),
                    indexUpdates.getOrDefault(owner, Collections.emptyList()));
        }

        // TODO Todo Distinguish which tablet servers need to be updated instead of sending all live
        // tablet servers.
        return makeUpdateMetadataRequest(
                coordinatorContext.getCoordinatorServerInfo(),
                coordinatorContext.getCoordinatorEpoch(),
                new HashSet<>(coordinatorContext.getLiveTabletServers().values()),
                tableMetadataList,
                partitionMetadataList);
    }

    private void addTableMetadata(
            List<TableMetadata> result,
            long tableId,
            List<BucketMetadata> buckets,
            List<TableMetadata.IndexMetadata> indexes) {
        TableInfo tableInfo = coordinatorContext.getTableInfoById(tableId);
        if (coordinatorContext.isTableQueuedForDeletion(tableId)) {
            TableInfo tombstone =
                    TableInfo.of(
                            tableInfo == null ? DELETED_TABLE_PATH : tableInfo.getTablePath(),
                            tableId,
                            0,
                            EMPTY_TABLE_DESCRIPTOR,
                            EMPTY_REMOTE_DATA_DIR,
                            -1L,
                            -1L);
            result.add(new TableMetadata(tombstone, buckets, true, null, indexes));
        } else if (tableInfo != null) {
            result.add(
                    new TableMetadata(
                            tableInfo,
                            buckets,
                            false,
                            updateMetadataRequestTombstones.get(tableId),
                            indexes));
        }
    }
}
