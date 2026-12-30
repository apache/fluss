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

package org.apache.fluss.rpc.gateway;

import org.apache.fluss.rpc.RpcGateway;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DescribeConsumerGroupRequest;
import org.apache.fluss.rpc.messages.DescribeConsumerGroupResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.GetTableStatsRequest;
import org.apache.fluss.rpc.messages.GetTableStatsResponse;
import org.apache.fluss.rpc.messages.InitWriterRequest;
import org.apache.fluss.rpc.messages.InitWriterResponse;
import org.apache.fluss.rpc.messages.LimitScanRequest;
import org.apache.fluss.rpc.messages.LimitScanResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsRequest;
import org.apache.fluss.rpc.messages.ListConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.LookupResponse;
import org.apache.fluss.rpc.messages.NotifyKvSnapshotOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyKvSnapshotOffsetResponse;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetResponse;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.messages.NotifyRemoteLogOffsetsRequest;
import org.apache.fluss.rpc.messages.NotifyRemoteLogOffsetsResponse;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.PrefixLookupResponse;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.messages.ScanKvRequest;
import org.apache.fluss.rpc.messages.ScanKvResponse;
import org.apache.fluss.rpc.messages.StopReplicaRequest;
import org.apache.fluss.rpc.messages.StopReplicaResponse;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.messages.UpdateMetadataResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.RPC;

import java.util.concurrent.CompletableFuture;

/** The entry point of RPC gateway interface for tablet server. */
public interface TabletServerGateway extends RpcGateway, AdminReadOnlyGateway {

    /**
     * Notify the bucket leader and isr.
     *
     * @return the response for bucket leader and isr notification
     */
    @RPC(api = ApiKeys.NOTIFY_LEADER_AND_ISR)
    CompletableFuture<NotifyLeaderAndIsrResponse> notifyLeaderAndIsr(
            NotifyLeaderAndIsrRequest notifyLeaderAndIsrRequest);

    /**
     * request send to tablet server to update the metadata cache for every tablet server node,
     * asynchronously.
     *
     * @return the update metadata response
     */
    @RPC(api = ApiKeys.UPDATE_METADATA)
    CompletableFuture<UpdateMetadataResponse> updateMetadata(UpdateMetadataRequest request);

    /**
     * Stop replica.
     *
     * @return the response for stop replica
     */
    @RPC(api = ApiKeys.STOP_REPLICA)
    CompletableFuture<StopReplicaResponse> stopReplica(StopReplicaRequest stopBucketReplicaRequest);

    /**
     * Produce log data to the specified table bucket.
     *
     * @return the produce response.
     */
    @RPC(api = ApiKeys.PRODUCE_LOG)
    CompletableFuture<ProduceLogResponse> produceLog(ProduceLogRequest request);

    /**
     * Fetch log data from the specified table bucket. The request can send by the client scanner or
     * other tablet server.
     *
     * @return the fetch response.
     */
    @RPC(api = ApiKeys.FETCH_LOG)
    CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request);

    /**
     * Put kv data to the specified table bucket.
     *
     * @return the produce response.
     */
    @RPC(api = ApiKeys.PUT_KV)
    CompletableFuture<PutKvResponse> putKv(PutKvRequest request);

    /** Applies a source window to secondary index buckets. */
    @RPC(api = ApiKeys.PUT_INDEX)
    CompletableFuture<PutIndexResponse> putIndex(PutIndexRequest request);

    /**
     * Lookup value from the specified table bucket by key.
     *
     * @return the fetch response.
     */
    @RPC(api = ApiKeys.LOOKUP)
    CompletableFuture<LookupResponse> lookup(LookupRequest request);

    /**
     * Prefix lookup to get value by prefix key.
     *
     * @return Prefix lookup response.
     */
    @RPC(api = ApiKeys.PREFIX_LOOKUP)
    CompletableFuture<PrefixLookupResponse> prefixLookup(PrefixLookupRequest request);

    /**
     * Get limit number of values from the specified table bucket.
     *
     * @param request the limit scan request
     * @return the limit scan response
     */
    @RPC(api = ApiKeys.LIMIT_SCAN)
    CompletableFuture<LimitScanResponse> limitScan(LimitScanRequest request);

    /**
     * Get statistics for the specified table buckets.
     *
     * @return the table stats response containing per-bucket statistics.
     */
    @RPC(api = ApiKeys.GET_TABLE_STATS)
    CompletableFuture<GetTableStatsResponse> getTableStats(GetTableStatsRequest request);

    /**
     * List offsets for the specified table bucket.
     *
     * @return the fetch response.
     */
    @RPC(api = ApiKeys.LIST_OFFSETS)
    CompletableFuture<ListOffsetsResponse> listOffsets(ListOffsetsRequest request);

    /**
     * Init writer.
     *
     * @return the init writer response.
     */
    @RPC(api = ApiKeys.INIT_WRITER)
    CompletableFuture<InitWriterResponse> initWriter(InitWriterRequest request);

    /**
     * Notify remote log offsets.
     *
     * @return notify remote log offsets response.
     */
    @RPC(api = ApiKeys.NOTIFY_REMOTE_LOG_OFFSETS)
    CompletableFuture<NotifyRemoteLogOffsetsResponse> notifyRemoteLogOffsets(
            NotifyRemoteLogOffsetsRequest request);

    /**
     * Notify log offset of a kv snapshot.
     *
     * @return notify snapshot offset response.
     */
    @RPC(api = ApiKeys.NOTIFY_KV_SNAPSHOT_OFFSET)
    CompletableFuture<NotifyKvSnapshotOffsetResponse> notifyKvSnapshotOffset(
            NotifyKvSnapshotOffsetRequest request);

    /**
     * Notify log offset of a lakehouse table.
     *
     * @return notify lakehouse data response
     */
    @RPC(api = ApiKeys.NOTIFY_LAKE_TABLE_OFFSET)
    CompletableFuture<NotifyLakeTableOffsetResponse> notifyLakeTableOffset(
            NotifyLakeTableOffsetRequest request);

    /** Find the tablet server that owns a consumer group. */
    @RPC(api = ApiKeys.FIND_CONSUMER_GROUP_OWNER)
    CompletableFuture<FindConsumerGroupOwnerResponse> findConsumerGroupOwner(
            FindConsumerGroupOwnerRequest request);

    /** Joins, reconciles or leaves a managed consumer group. */
    @RPC(api = ApiKeys.CONSUMER_GROUP_HEARTBEAT)
    CompletableFuture<ConsumerGroupHeartbeatResponse> consumerGroupHeartbeat(
            ConsumerGroupHeartbeatRequest request);

    /** Describes each requested group owned by this tablet server. */
    @RPC(api = ApiKeys.DESCRIBE_CONSUMER_GROUP)
    CompletableFuture<DescribeConsumerGroupResponse> describeConsumerGroup(
            DescribeConsumerGroupRequest request);

    /** Commit offsets for a consumer group. */
    @RPC(api = ApiKeys.COMMIT_CONSUMER_OFFSETS)
    CompletableFuture<CommitConsumerOffsetsResponse> commitConsumerOffsets(
            CommitConsumerOffsetsRequest request);

    /** Get committed offsets of a consumer group. */
    @RPC(api = ApiKeys.GET_CONSUMER_OFFSETS)
    CompletableFuture<GetConsumerOffsetsResponse> getConsumerOffsets(
            GetConsumerOffsetsRequest request);

    /**
     * Deletes committed offsets for selected buckets of a consumer group. Requires Group {@code
     * WRITE}; no source-table permission is required.
     */
    @RPC(api = ApiKeys.DELETE_CONSUMER_OFFSETS)
    CompletableFuture<DeleteConsumerOffsetsResponse> deleteConsumerOffsets(
            DeleteConsumerOffsetsRequest request);

    /**
     * Lists consumer groups currently owned by this tablet server.
     *
     * <p>Cluster {@code DESCRIBE} grants visibility to all locally owned groups; otherwise only
     * groups with Group {@code DESCRIBE} are returned. This is not a cluster-wide listing. Callers
     * that need a cluster-wide view must query every tablet server and merge the responses.
     */
    @RPC(api = ApiKeys.LIST_CONSUMER_GROUPS)
    CompletableFuture<ListConsumerGroupsResponse> listConsumerGroups(
            ListConsumerGroupsRequest request);

    /**
     * Deletes consumer-group metadata and all committed offsets for each requested group. A later
     * offset commit may recreate a deleted group.
     *
     * <p>No source-table permission is required. This is not a cluster-wide request. Callers must
     * route each group to the tablet server that owns the group's consumer-offsets bucket; groups
     * not owned by this server are reported with {@code NOT_CONSUMER_GROUP_OWNER}.
     */
    @RPC(api = ApiKeys.DELETE_CONSUMER_GROUPS)
    CompletableFuture<DeleteConsumerGroupsResponse> deleteConsumerGroups(
            DeleteConsumerGroupsRequest request);

    /**
     * Perform a full KV scan over a primary key table bucket. The first request opens a server-side
     * scanner session backed by a RocksDB point-in-time snapshot; subsequent requests continue the
     * scan using the returned {@code scanner_id}.
     *
     * @return the scan response containing a batch of records and scan state
     */
    @RPC(api = ApiKeys.SCAN_KV)
    CompletableFuture<ScanKvResponse> scanKv(ScanKvRequest request);

    /**
     * Get the deletion vectors of a bucket from its leader.
     *
     * @param request the get deletion vectors request
     * @return the masks, with the lake snapshot and the log range they cover
     */
    @RPC(api = ApiKeys.GET_DELETION_VECTORS)
    CompletableFuture<GetDeletionVectorsResponse> getDeletionVectors(
            GetDeletionVectorsRequest request);
}
