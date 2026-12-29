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

package org.apache.fluss.client.utils;

import org.apache.fluss.client.admin.ClusterDescription;
import org.apache.fluss.client.admin.ClusterHealth;
import org.apache.fluss.client.admin.ClusterHealthStatus;
import org.apache.fluss.client.admin.ConsumerGroupDescription;
import org.apache.fluss.client.admin.ConsumerGroupListing;
import org.apache.fluss.client.admin.MemberDescription;
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.admin.ProducerOffsetsResult;
import org.apache.fluss.client.admin.TabletServerDescription;
import org.apache.fluss.client.lookup.LookupBatch;
import org.apache.fluss.client.lookup.PrefixLookupBatch;
import org.apache.fluss.client.metadata.AcquireKvSnapshotLeaseResult;
import org.apache.fluss.client.metadata.ActiveKvSnapshots;
import org.apache.fluss.client.metadata.BulkLoadHandle;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.metadata.KvSnapshotMetadata;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.metadata.RemoteLogManifestInfo;
import org.apache.fluss.client.write.KvWriteBatch;
import org.apache.fluss.client.write.ReadyWriteBatch;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.cluster.rebalance.RebalancePlanForBucket;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.RebalanceResultForBucket;
import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.cluster.AlterConfigOpType;
import org.apache.fluss.config.cluster.ColumnPositionType;
import org.apache.fluss.config.cluster.ConfigEntry;
import org.apache.fluss.exception.ConsumerGroupOwnerNotAvailableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.FsPathAndFileName;
import org.apache.fluss.fs.token.ObtainedSecurityToken;
import org.apache.fluss.metadata.AggFunction;
import org.apache.fluss.metadata.BucketInfo;
import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.DatabaseChange;
import org.apache.fluss.metadata.DatabaseSummary;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.AcquireKvSnapshotLeaseRequest;
import org.apache.fluss.rpc.messages.AcquireKvSnapshotLeaseResponse;
import org.apache.fluss.rpc.messages.AlterDatabaseRequest;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.CreatePartitionRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DescribeBucketsResponse;
import org.apache.fluss.rpc.messages.DescribeClusterResponse;
import org.apache.fluss.rpc.messages.DropPartitionRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetClusterHealthResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.GetFileSystemSecurityTokenResponse;
import org.apache.fluss.rpc.messages.GetKvSnapshotMetadataResponse;
import org.apache.fluss.rpc.messages.GetLakeSnapshotResponse;
import org.apache.fluss.rpc.messages.GetLatestKvSnapshotsResponse;
import org.apache.fluss.rpc.messages.GetProducerOffsetsResponse;
import org.apache.fluss.rpc.messages.GetTableStatsRequest;
import org.apache.fluss.rpc.messages.ListConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.ListDatabasesResponse;
import org.apache.fluss.rpc.messages.ListKvSnapshotsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.ListRebalanceProgressResponse;
import org.apache.fluss.rpc.messages.ListRemoteLogManifestsResponse;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.PbAddColumn;
import org.apache.fluss.rpc.messages.PbAlterConfig;
import org.apache.fluss.rpc.messages.PbAssignedPartitionBuckets;
import org.apache.fluss.rpc.messages.PbAssignedTableBuckets;
import org.apache.fluss.rpc.messages.PbBucketInfo;
import org.apache.fluss.rpc.messages.PbBucketOffset;
import org.apache.fluss.rpc.messages.PbBulkLoadHandle;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbDatabaseSummary;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbDeletedGroup;
import org.apache.fluss.rpc.messages.PbDescribeConfig;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroup;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroupMember;
import org.apache.fluss.rpc.messages.PbDropColumn;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbKeyValue;
import org.apache.fluss.rpc.messages.PbKvSnapshot;
import org.apache.fluss.rpc.messages.PbKvSnapshotLeaseForBucket;
import org.apache.fluss.rpc.messages.PbKvSnapshotLeaseForTable;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;
import org.apache.fluss.rpc.messages.PbLakeSnapshotForBucket;
import org.apache.fluss.rpc.messages.PbListedGroup;
import org.apache.fluss.rpc.messages.PbLookupReqForBucket;
import org.apache.fluss.rpc.messages.PbModifyBucketCount;
import org.apache.fluss.rpc.messages.PbModifyColumn;
import org.apache.fluss.rpc.messages.PbPartitionSpec;
import org.apache.fluss.rpc.messages.PbPrefixLookupReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.PbProducerTableOffsets;
import org.apache.fluss.rpc.messages.PbPutKvReqForBucket;
import org.apache.fluss.rpc.messages.PbRebalancePlanForBucket;
import org.apache.fluss.rpc.messages.PbRebalanceProgressForBucket;
import org.apache.fluss.rpc.messages.PbRebalanceProgressForTable;
import org.apache.fluss.rpc.messages.PbRemoteLogManifestEntry;
import org.apache.fluss.rpc.messages.PbRemotePathAndLocalFile;
import org.apache.fluss.rpc.messages.PbRenameColumn;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.rpc.messages.PbTableBucket;
import org.apache.fluss.rpc.messages.PbTableInfo;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.rpc.messages.PbTableStatsReqForBucket;
import org.apache.fluss.rpc.messages.PbTabletServerLoad;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.RegisterProducerOffsetsRequest;
import org.apache.fluss.rpc.messages.ReleaseKvSnapshotLeaseRequest;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.cluster.rebalance.RebalanceStatus.FINAL_STATUSES;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toResolvedPartitionSpec;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Utils for making rpc request/response from inner object or convert inner class to rpc
 * request/response for client.
 */
public class ClientRpcMessageUtils {

    private static final Logger LOG = LoggerFactory.getLogger(ClientRpcMessageUtils.class);

    /** Converts a table's RPC metadata into its client representation. */
    public static TableInfo toTableInfo(TablePath tablePath, PbTableInfo table) {
        return TableInfo.of(
                tablePath,
                table.getTableId(),
                table.getSchemaId(),
                TableDescriptor.fromJsonBytes(table.getTableJson()),
                table.hasRemoteDataDir() ? table.getRemoteDataDir() : null,
                table.getCreatedTime(),
                table.getModifiedTime(),
                table.hasBucketCountEpoch() ? table.getBucketCountEpoch() : 0L);
    }

    /** Converts the coordinator's transaction identifier to a client handle. */
    public static BulkLoadHandle toBulkLoadHandle(PbBulkLoadHandle handle) {
        return new BulkLoadHandle(handle.getTableId(), handle.getBulkLoadId());
    }

    /** Fills a request's transaction identifier from a client handle. */
    public static void setBulkLoadHandle(PbBulkLoadHandle target, BulkLoadHandle handle) {
        target.setTableId(handle.getTableId()).setBulkLoadId(handle.getBulkLoadId());
    }

    public static ProduceLogRequest makeProduceLogRequest(
            long tableId, int acks, int maxRequestTimeoutMs, List<ReadyWriteBatch> readyBatches) {
        ProduceLogRequest request =
                new ProduceLogRequest()
                        .setTableId(tableId)
                        .setAcks(acks)
                        .setTimeoutMs(maxRequestTimeoutMs);
        readyBatches.forEach(
                readyBatch -> {
                    TableBucket tableBucket = readyBatch.tableBucket();
                    PbProduceLogReqForBucket pbProduceLogReqForBucket =
                            request.addBucketsReq()
                                    .setBucketId(tableBucket.getBucket())
                                    .setRoutingBucketCount(readyBatch.writeBatch().getBucketCount())
                                    .setRecordsBytesView(readyBatch.writeBatch().build());
                    if (tableBucket.getPartitionId() != null) {
                        pbProduceLogReqForBucket.setPartitionId(tableBucket.getPartitionId());
                    }
                    if (readyBatch.writeBatch().isHistoricalPartition()) {
                        pbProduceLogReqForBucket.setOriginalPartitionName(
                                readyBatch.writeBatch().getOriginalPartitionName());
                    }
                });
        return request;
    }

    public static PutKvRequest makePutKvRequest(
            long tableId,
            int acks,
            int maxRequestTimeoutMs,
            List<ReadyWriteBatch> readyWriteBatches) {
        PutKvRequest request =
                new PutKvRequest()
                        .setTableId(tableId)
                        .setAcks(acks)
                        .setTimeoutMs(maxRequestTimeoutMs);
        // check the target columns in the batch list should be the same. If not same,
        // we throw exception directly currently.
        KvWriteBatch firstBatch = (KvWriteBatch) readyWriteBatches.get(0).writeBatch();
        int[] targetColumns = firstBatch.getTargetColumns();
        MergeMode mergeMode = firstBatch.getMergeMode();
        for (int i = 1; i < readyWriteBatches.size(); i++) {
            KvWriteBatch currentBatch = (KvWriteBatch) readyWriteBatches.get(i).writeBatch();
            int[] currentBatchTargetColumns = currentBatch.getTargetColumns();
            if (!Arrays.equals(targetColumns, currentBatchTargetColumns)) {
                throw new IllegalStateException(
                        String.format(
                                "All the write batches to make put kv request should have the same target columns, "
                                        + "but got %s and %s.",
                                Arrays.toString(targetColumns),
                                Arrays.toString(currentBatchTargetColumns)));
            }
            // Validate mergeMode consistency across batches
            if (currentBatch.getMergeMode() != mergeMode) {
                throw new IllegalStateException(
                        String.format(
                                "All the write batches to make put kv request should have the same mergeMode, "
                                        + "but got %s and %s.",
                                mergeMode, currentBatch.getMergeMode()));
            }
        }
        if (targetColumns != null) {
            request.setTargetColumns(targetColumns);
        }
        // Set mergeMode in the request - this is the proper way to pass mergeMode to server
        request.setAggMode(mergeMode.getProtoValue());

        readyWriteBatches.forEach(
                readyBatch -> {
                    TableBucket tableBucket = readyBatch.tableBucket();
                    PbPutKvReqForBucket pbPutKvReqForBucket =
                            request.addBucketsReq()
                                    .setBucketId(tableBucket.getBucket())
                                    .setRoutingBucketCount(readyBatch.writeBatch().getBucketCount())
                                    .setRecordsBytesView(readyBatch.writeBatch().build());
                    if (tableBucket.getPartitionId() != null) {
                        pbPutKvReqForBucket.setPartitionId(tableBucket.getPartitionId());
                    }
                    KvWriteBatch kvWriteBatch = (KvWriteBatch) readyBatch.writeBatch();
                    if (kvWriteBatch.isHistoricalPartition()) {
                        pbPutKvReqForBucket.setOriginalPartitionName(
                                kvWriteBatch.getOriginalPartitionName());
                    }
                });
        return request;
    }

    public static LookupRequest makeLookupRequest(
            long tableId,
            Collection<LookupBatch> lookupBatches,
            boolean insertIfNotExists,
            short acks,
            int timeoutMs) {
        LookupRequest request = new LookupRequest().setTableId(tableId);
        if (insertIfNotExists) {
            request.setInsertIfNotExists(true);
            request.setAcks(acks);
            request.setTimeoutMs(timeoutMs);
        }
        lookupBatches.forEach(
                (batch) -> {
                    TableBucket tb = batch.tableBucket();
                    PbLookupReqForBucket pbLookupReqForBucket =
                            request.addBucketsReq().setBucketId(tb.getBucket());
                    if (tb.getPartitionId() != null) {
                        pbLookupReqForBucket.setPartitionId(tb.getPartitionId());
                    }
                    // Carry the bucket count the bucketId was calculated with so the server can
                    // validate it; 0 means unknown (legacy) and leaves the field unset.
                    if (batch.getBucketCount() > 0) {
                        pbLookupReqForBucket.setRoutingBucketCount(batch.getBucketCount());
                    }
                    if (batch.originalPartitionName() != null) {
                        pbLookupReqForBucket.setOriginalPartitionName(
                                batch.originalPartitionName());
                    }
                    batch.lookups().forEach(get -> pbLookupReqForBucket.addKey(get.key()));
                });
        return request;
    }

    public static PrefixLookupRequest makePrefixLookupRequest(
            long tableId, Collection<PrefixLookupBatch> lookupBatches, int maxCandidates) {
        PrefixLookupRequest request = new PrefixLookupRequest().setTableId(tableId);
        if (maxCandidates > 0) {
            request.setMaxCandidates(maxCandidates);
        }
        lookupBatches.forEach(
                (batch) -> {
                    TableBucket tb = batch.tableBucket();
                    PbPrefixLookupReqForBucket pbPrefixLookupReqForBucket =
                            request.addBucketsReq().setBucketId(tb.getBucket());
                    if (tb.getPartitionId() != null) {
                        pbPrefixLookupReqForBucket.setPartitionId(tb.getPartitionId());
                    }
                    // Carry the bucket count the bucketId was calculated with so the server can
                    // validate it; 0 means unknown (legacy) and leaves the field unset.
                    if (batch.getBucketCount() > 0) {
                        pbPrefixLookupReqForBucket.setRoutingBucketCount(batch.getBucketCount());
                    }
                    batch.lookups().forEach(get -> pbPrefixLookupReqForBucket.addKey(get.key()));
                });
        return request;
    }

    public static KvSnapshots toKvSnapshots(GetLatestKvSnapshotsResponse response) {
        long tableId = response.getTableId();
        Long partitionId = response.hasPartitionId() ? response.getPartitionId() : null;
        Map<Integer, Long> snapshotIds = new HashMap<>();
        Map<Integer, Long> logOffsets = new HashMap<>();
        for (PbKvSnapshot pbKvSnapshot : response.getLatestSnapshotsList()) {
            int bucketId = pbKvSnapshot.getBucketId();
            Long snapshotId = pbKvSnapshot.hasSnapshotId() ? pbKvSnapshot.getSnapshotId() : null;
            snapshotIds.put(bucketId, snapshotId);
            Long logOffset = pbKvSnapshot.hasLogOffset() ? pbKvSnapshot.getLogOffset() : null;
            logOffsets.put(bucketId, logOffset);
            checkState(
                    snapshotId == null ? logOffset == null || logOffset == 0L : logOffset != null,
                    "Invalid snapshot ID %s and log offset %s for bucket %s",
                    snapshotId,
                    logOffset,
                    bucketId);
        }
        return new KvSnapshots(tableId, partitionId, snapshotIds, logOffsets);
    }

    public static KvSnapshotMetadata toKvSnapshotMetadata(GetKvSnapshotMetadataResponse response) {
        return new KvSnapshotMetadata(
                toFsPathAndFileName(response.getSnapshotFilesList()), response.getLogOffset());
    }

    /**
     * Returns the deletion vectors of a bucket as its leader serves them in {@code response}.
     *
     * @throws IllegalStateException if the response names a data file twice
     */
    public static DeletionVectors toDeletionVectors(GetDeletionVectorsResponse response) {
        Map<String, byte[]> lakeDeletionVectors = new LinkedHashMap<>();
        for (PbLakeDvEntry entry : response.getLakeDvEntriesList()) {
            if (lakeDeletionVectors.put(entry.getFilePath(), entry.getDeletedPositionsBitmap())
                    != null) {
                throw new IllegalStateException(
                        String.format(
                                "The deletion vectors response names data file %s twice.",
                                entry.getFilePath()));
            }
        }
        return new DeletionVectors(
                response.getReadableSnapshotId(),
                response.getLogStartOffset(),
                response.getLogEndOffset(),
                response.hasLogDvBitmap() ? response.getLogDvBitmap() : null,
                lakeDeletionVectors);
    }

    public static LakeSnapshot toLakeTableSnapshotInfo(GetLakeSnapshotResponse response) {
        long tableId = response.getTableId();
        long snapshotId = response.getSnapshotId();
        Map<TableBucket, Long> tableBucketsOffset =
                new HashMap<>(response.getBucketSnapshotsCount());
        for (PbLakeSnapshotForBucket pbLakeSnapshotForBucket : response.getBucketSnapshotsList()) {
            Long partitionId =
                    pbLakeSnapshotForBucket.hasPartitionId()
                            ? pbLakeSnapshotForBucket.getPartitionId()
                            : null;
            TableBucket tableBucket =
                    new TableBucket(tableId, partitionId, pbLakeSnapshotForBucket.getBucketId());
            tableBucketsOffset.put(tableBucket, pbLakeSnapshotForBucket.getLogOffset());
        }
        return new LakeSnapshot(snapshotId, tableBucketsOffset);
    }

    public static List<FsPathAndFileName> toFsPathAndFileName(
            List<PbRemotePathAndLocalFile> pbFileHandles) {
        return pbFileHandles.stream()
                .map(
                        pathAndName ->
                                new FsPathAndFileName(
                                        new FsPath(pathAndName.getRemotePath()),
                                        pathAndName.getLocalFileName()))
                .collect(Collectors.toList());
    }

    public static ObtainedSecurityToken toSecurityToken(
            GetFileSystemSecurityTokenResponse response) {
        String scheme = response.getSchema();
        byte[] tokens = response.getToken();
        Long validUntil = response.hasExpirationTime() ? response.getExpirationTime() : null;

        Map<String, String> additionInfo = toKeyValueMap(response.getAdditionInfosList());
        return new ObtainedSecurityToken(scheme, tokens, validUntil, additionInfo);
    }

    public static MetadataRequest makeMetadataRequest(
            @Nullable Set<TablePath> tablePaths,
            @Nullable Collection<PhysicalTablePath> tablePathPartitionNames,
            @Nullable Collection<Long> tablePathPartitionIds) {
        MetadataRequest metadataRequest = new MetadataRequest();
        if (tablePaths != null) {
            for (TablePath tablePath : tablePaths) {
                metadataRequest
                        .addTablePath()
                        .setDatabaseName(tablePath.getDatabaseName())
                        .setTableName(tablePath.getTableName());
            }
        }
        if (tablePathPartitionNames != null) {
            tablePathPartitionNames.forEach(
                    tablePathPartitionName ->
                            metadataRequest
                                    .addPartitionsPath()
                                    .setDatabaseName(tablePathPartitionName.getDatabaseName())
                                    .setTableName(tablePathPartitionName.getTableName())
                                    .setPartitionName(tablePathPartitionName.getPartitionName()));
        }

        if (tablePathPartitionIds != null) {
            tablePathPartitionIds.forEach(metadataRequest::addPartitionsId);
        }

        return metadataRequest;
    }

    public static ListOffsetsRequest makeListOffsetsRequest(
            long tableId,
            @Nullable Long partitionId,
            List<Integer> bucketIdList,
            OffsetSpec offsetSpec,
            Cluster cluster) {
        ListOffsetsRequest listOffsetsRequest = new ListOffsetsRequest();
        listOffsetsRequest
                .setFollowerServerId(-1) // -1 indicate the request from client.
                .setTableId(tableId)
                .setBucketIds(bucketIdList.stream().mapToInt(Integer::intValue).toArray());
        if (partitionId != null) {
            listOffsetsRequest.setPartitionId(partitionId);
        }
        cluster.getBucketCount(TableOrPartition.of(tableId, partitionId))
                .ifPresent(listOffsetsRequest::setRoutingBucketCount);

        if (offsetSpec instanceof OffsetSpec.EarliestSpec) {
            listOffsetsRequest.setOffsetType(OffsetSpec.LIST_EARLIEST_OFFSET);
        } else if (offsetSpec instanceof OffsetSpec.LatestSpec) {
            listOffsetsRequest.setOffsetType(OffsetSpec.LIST_LATEST_OFFSET);
        } else if (offsetSpec instanceof OffsetSpec.TimestampSpec) {
            listOffsetsRequest.setOffsetType(OffsetSpec.LIST_OFFSET_FROM_TIMESTAMP);
            listOffsetsRequest.setStartTimestamp(
                    ((OffsetSpec.TimestampSpec) offsetSpec).getTimestamp());
        } else {
            throw new IllegalArgumentException("Unsupported offset spec: " + offsetSpec);
        }
        return listOffsetsRequest;
    }

    public static CreatePartitionRequest makeCreatePartitionRequest(
            TablePath tablePath, PartitionSpec partitionSpec, boolean ignoreIfNotExists) {
        CreatePartitionRequest createPartitionRequest =
                new CreatePartitionRequest().setIgnoreIfNotExists(ignoreIfNotExists);
        createPartitionRequest
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        PbPartitionSpec pbPartitionSpec = makePbPartitionSpec(partitionSpec);
        createPartitionRequest.setPartitionSpec(pbPartitionSpec);
        return createPartitionRequest;
    }

    public static DropPartitionRequest makeDropPartitionRequest(
            TablePath tablePath, PartitionSpec partitionSpec, boolean ignoreIfNotExists) {
        DropPartitionRequest dropPartitionRequest =
                new DropPartitionRequest().setIgnoreIfNotExists(ignoreIfNotExists);
        dropPartitionRequest
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        PbPartitionSpec pbPartitionSpec = makePbPartitionSpec(partitionSpec);
        dropPartitionRequest.setPartitionSpec(pbPartitionSpec);
        return dropPartitionRequest;
    }

    public static AlterTableRequest makeAlterTableRequest(
            TablePath tablePath, List<TableChange> tableChanges, boolean ignoreIfNotExists) {
        AlterTableRequest request = new AlterTableRequest();
        request.setIgnoreIfNotExists(ignoreIfNotExists)
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());

        List<PbAddColumn> addColumns = new ArrayList<>();
        List<PbDropColumn> dropColumns = new ArrayList<>();
        List<PbRenameColumn> renameColumns = new ArrayList<>();
        List<PbModifyColumn> modifyColumns = new ArrayList<>();
        List<PbAlterConfig> alterConfigs = new ArrayList<>();
        PbModifyBucketCount modifyBucketCount = null;
        for (TableChange tableChange : tableChanges) {
            if (tableChange instanceof TableChange.AddColumn) {
                addColumns.add(toPbAddColumn((TableChange.AddColumn) tableChange));
            } else if (tableChange instanceof TableChange.DropColumn) {
                dropColumns.add(toPbDropColumn((TableChange.DropColumn) tableChange));
            } else if (tableChange instanceof TableChange.RenameColumn) {
                renameColumns.add(toPbRenameColumn((TableChange.RenameColumn) tableChange));
            } else if (tableChange instanceof TableChange.ModifyColumn) {
                modifyColumns.add(toPbModifyColumn((TableChange.ModifyColumn) tableChange));
            } else if (tableChange instanceof TableChange.ModifyBucketCount) {
                if (modifyBucketCount != null) {
                    throw new IllegalArgumentException(
                            "Only one bucket count change is supported per ALTER TABLE request.");
                }
                modifyBucketCount =
                        new PbModifyBucketCount()
                                .setNewBucketCount(
                                        ((TableChange.ModifyBucketCount) tableChange)
                                                .getNewBucketCount());
            } else if (tableChange instanceof TableChange.SetOption
                    || tableChange instanceof TableChange.ResetOption) {
                alterConfigs.add(toPbAlterConfigs(tableChange));
            } else {
                throw new IllegalArgumentException(
                        "Unsupported table change: " + tableChange.getClass());
            }
        }
        request.addAllConfigChanges(alterConfigs)
                .addAllAddColumns(addColumns)
                .addAllDropColumns(dropColumns)
                .addAllRenameColumns(renameColumns)
                .addAllModifyColumns(modifyColumns);
        if (modifyBucketCount != null) {
            request.setModifyBucketCount(modifyBucketCount);
        }
        return request;
    }

    public static AlterDatabaseRequest makeAlterDatabaseRequest(
            String databaseName, List<DatabaseChange> databaseChanges, boolean ignoreIfNotExists) {
        AlterDatabaseRequest request = new AlterDatabaseRequest();

        List<PbAlterConfig> pbDatabaseChanges = new ArrayList<>(databaseChanges.size());
        String comment = null;
        for (DatabaseChange databaseChange : databaseChanges) {
            PbAlterConfig info = new PbAlterConfig();
            if (databaseChange instanceof DatabaseChange.SetOption) {
                DatabaseChange.SetOption setOption = (DatabaseChange.SetOption) databaseChange;
                info.setConfigKey(setOption.getKey());
                info.setConfigValue(setOption.getValue());
                info.setOpType(AlterConfigOpType.SET.value());
                pbDatabaseChanges.add(info);
            } else if (databaseChange instanceof DatabaseChange.ResetOption) {
                DatabaseChange.ResetOption resetOption =
                        (DatabaseChange.ResetOption) databaseChange;
                info.setConfigKey(resetOption.getKey());
                info.setOpType(AlterConfigOpType.DELETE.value());
                pbDatabaseChanges.add(info);
            } else if (databaseChange instanceof DatabaseChange.UpdateComment) {
                DatabaseChange.UpdateComment updateComment =
                        (DatabaseChange.UpdateComment) databaseChange;
                comment = updateComment.getComment();
            } else {
                throw new IllegalArgumentException(
                        "Unsupported database change: " + databaseChange.getClass());
            }
        }

        request.addAllConfigChanges(pbDatabaseChanges)
                .setDatabaseName(databaseName)
                .setIgnoreIfNotExists(ignoreIfNotExists);

        if (comment != null) {
            request.setComment(comment);
        }

        return request;
    }

    public static AcquireKvSnapshotLeaseRequest makeAcquireKvSnapshotLeaseRequest(
            String leaseId, Map<TableBucket, Long> snapshotIds, long leaseDuration) {
        AcquireKvSnapshotLeaseRequest request = new AcquireKvSnapshotLeaseRequest();
        request.setLeaseId(leaseId).setLeaseDurationMs(leaseDuration);

        Map<Long, List<PbKvSnapshotLeaseForBucket>> pbLeaseForTables = new HashMap<>();
        for (Map.Entry<TableBucket, Long> entry : snapshotIds.entrySet()) {
            TableBucket tableBucket = entry.getKey();
            Long snapshotId = entry.getValue();
            PbKvSnapshotLeaseForBucket pbLeaseForBucket =
                    new PbKvSnapshotLeaseForBucket()
                            .setBucketId(tableBucket.getBucket())
                            .setSnapshotId(snapshotId);
            if (tableBucket.getPartitionId() != null) {
                pbLeaseForBucket.setPartitionId(tableBucket.getPartitionId());
            }
            pbLeaseForTables
                    .computeIfAbsent(tableBucket.getTableId(), k -> new ArrayList<>())
                    .add(pbLeaseForBucket);
        }

        for (Map.Entry<Long, List<PbKvSnapshotLeaseForBucket>> entry :
                pbLeaseForTables.entrySet()) {
            request.addSnapshotsToLease()
                    .setTableId(entry.getKey())
                    .addAllBucketSnapshots(entry.getValue());
        }
        return request;
    }

    public static AcquireKvSnapshotLeaseResult toAcquireKvSnapshotLeaseResult(
            AcquireKvSnapshotLeaseResponse response) {
        Map<TableBucket, Long> unavailableSnapshots = new HashMap<>();
        for (PbKvSnapshotLeaseForTable unavailableSnapshot :
                response.getUnavailableSnapshotsList()) {
            long tableId = unavailableSnapshot.getTableId();
            for (PbKvSnapshotLeaseForBucket leaseForBucket :
                    unavailableSnapshot.getBucketSnapshotsList()) {
                TableBucket tableBucket =
                        new TableBucket(
                                tableId,
                                leaseForBucket.hasPartitionId()
                                        ? leaseForBucket.getPartitionId()
                                        : null,
                                leaseForBucket.getBucketId());
                unavailableSnapshots.put(tableBucket, leaseForBucket.getSnapshotId());
            }
        }
        return new AcquireKvSnapshotLeaseResult(unavailableSnapshots);
    }

    public static ReleaseKvSnapshotLeaseRequest makeReleaseKvSnapshotLeaseRequest(
            String leaseId, Set<TableBucket> bucketsToRelease) {
        ReleaseKvSnapshotLeaseRequest request = new ReleaseKvSnapshotLeaseRequest();
        request.setLeaseId(leaseId);

        List<PbTableBucket> pbTableBuckets = new ArrayList<>();
        for (TableBucket tb : bucketsToRelease) {
            PbTableBucket pbBucket =
                    new PbTableBucket().setTableId(tb.getTableId()).setBucketId(tb.getBucket());
            if (tb.getPartitionId() != null) {
                pbBucket.setPartitionId(tb.getPartitionId());
            }
            pbTableBuckets.add(pbBucket);
        }

        request.addAllBucketsToReleases(pbTableBuckets);
        return request;
    }

    public static List<RemoteLogManifestInfo> toRemoteLogManifestInfos(
            ListRemoteLogManifestsResponse response) {
        List<RemoteLogManifestInfo> result = new ArrayList<>(response.getManifestsCount());
        for (PbRemoteLogManifestEntry entry : response.getManifestsList()) {
            PbTableBucket pb = entry.getTableBucket();
            Long partitionId = pb.hasPartitionId() ? pb.getPartitionId() : null;
            TableBucket tableBucket =
                    new TableBucket(pb.getTableId(), partitionId, pb.getBucketId());
            result.add(
                    new RemoteLogManifestInfo(
                            tableBucket,
                            entry.getRemoteLogManifestPath(),
                            entry.getRemoteLogEndOffset()));
        }
        return result;
    }

    public static ActiveKvSnapshots toActiveKvSnapshots(ListKvSnapshotsResponse response) {
        Map<Integer, Set<Long>> snapshotIdsByBucket = new HashMap<>();
        for (PbKvSnapshot snapshot : response.getActiveSnapshotsList()) {
            snapshotIdsByBucket
                    .computeIfAbsent(snapshot.getBucketId(), k -> new HashSet<>())
                    .add(snapshot.getSnapshotId());
        }
        Long partitionId = response.hasPartitionId() ? response.getPartitionId() : null;
        return new ActiveKvSnapshots(response.getTableId(), partitionId, snapshotIdsByBucket);
    }

    public static Optional<RebalanceProgress> toRebalanceProgress(
            ListRebalanceProgressResponse response) {
        if (!response.hasRebalanceId()) {
            return Optional.empty();
        }

        checkArgument(response.hasRebalanceStatus(), "Rebalance status is not set");
        RebalanceStatus totalRebalanceStatus = RebalanceStatus.of(response.getRebalanceStatus());
        int totalTask = 0;
        int finishedTask = 0;
        Map<TableBucket, RebalanceResultForBucket> rebalanceProgress = new HashMap<>();
        for (PbRebalanceProgressForTable pbTable : response.getTableProgressesList()) {
            long tableId = pbTable.getTableId();
            for (PbRebalanceProgressForBucket pbBucket : pbTable.getBucketsProgressesList()) {
                RebalanceStatus bucketStatus = RebalanceStatus.of(pbBucket.getRebalanceStatus());
                RebalancePlanForBucket planForBucket =
                        toRebalancePlanForBucket(tableId, pbBucket.getRebalancePlan());
                rebalanceProgress.put(
                        planForBucket.getTableBucket(),
                        new RebalanceResultForBucket(planForBucket, bucketStatus));
                if (FINAL_STATUSES.contains(bucketStatus)) {
                    finishedTask++;
                }
                totalTask++;
            }
        }

        // For these rebalance task without only bucket level rebalance tasks, we return -1 as
        // progress.
        double progress = -1d;
        if (totalTask != 0) {
            progress = (double) finishedTask / totalTask;
        }

        return Optional.of(
                new RebalanceProgress(
                        response.getRebalanceId(),
                        totalRebalanceStatus,
                        progress,
                        rebalanceProgress,
                        response.hasStartedAtMs() ? response.getStartedAtMs() : -1,
                        response.hasCompletedAtMs() ? response.getCompletedAtMs() : -1));
    }

    private static RebalancePlanForBucket toRebalancePlanForBucket(
            long tableId, PbRebalancePlanForBucket rebalancePlan) {
        TableBucket tableBucket =
                new TableBucket(
                        tableId,
                        rebalancePlan.hasPartitionId() ? rebalancePlan.getPartitionId() : null,
                        rebalancePlan.getBucketId());
        return new RebalancePlanForBucket(
                tableBucket,
                rebalancePlan.getOriginalLeader(),
                rebalancePlan.getNewLeader(),
                Arrays.stream(rebalancePlan.getOriginalReplicas())
                        .boxed()
                        .collect(Collectors.toList()),
                Arrays.stream(rebalancePlan.getNewReplicas()).boxed().collect(Collectors.toList()));
    }

    public static List<PartitionInfo> toPartitionInfos(
            ListPartitionInfosResponse response, int defaultBucketCount) {
        return response.getPartitionsInfosList().stream()
                .map(
                        pbPartitionInfo ->
                                new PartitionInfo(
                                        pbPartitionInfo.getPartitionId(),
                                        toResolvedPartitionSpec(pbPartitionInfo.getPartitionSpec()),
                                        // For backward compatibility, results returned by old
                                        // clusters do not include the remote data dir
                                        pbPartitionInfo.hasRemoteDataDir()
                                                ? pbPartitionInfo.getRemoteDataDir()
                                                : null,
                                        // old clusters do not send the per-partition bucket count;
                                        // resolve to the table-level count here
                                        pbPartitionInfo.hasBucketCount()
                                                ? pbPartitionInfo.getBucketCount()
                                                : defaultBucketCount))
                .collect(Collectors.toList());
    }

    public static List<BucketInfo> toBucketInfos(DescribeBucketsResponse response) {
        TablePath tablePath =
                TablePath.of(
                        response.getTablePath().getDatabaseName(),
                        response.getTablePath().getTableName());
        long tableId = response.getTableId();
        return response.getBucketInfosList().stream()
                .map(pbBucketInfo -> toBucketInfo(tablePath, tableId, pbBucketInfo))
                .collect(Collectors.toList());
    }

    private static BucketInfo toBucketInfo(
            TablePath tablePath, long tableId, PbBucketInfo pbBucketInfo) {
        return new BucketInfo(
                tablePath,
                tableId,
                pbBucketInfo.hasPartitionId() ? pbBucketInfo.getPartitionId() : null,
                pbBucketInfo.hasPartitionName() ? pbBucketInfo.getPartitionName() : null,
                pbBucketInfo.getBucketId(),
                pbBucketInfo.hasLeaderId() ? pbBucketInfo.getLeaderId() : null,
                pbBucketInfo.hasLeaderEpoch() ? pbBucketInfo.getLeaderEpoch() : null,
                pbBucketInfo.hasBucketEpoch() ? pbBucketInfo.getBucketEpoch() : null,
                Arrays.stream(pbBucketInfo.getReplicaIds()).boxed().collect(Collectors.toList()),
                Arrays.stream(pbBucketInfo.getIsrs()).boxed().collect(Collectors.toList()));
    }

    public static Map<String, String> toKeyValueMap(List<PbKeyValue> pbKeyValues) {
        return pbKeyValues.stream()
                .collect(
                        java.util.stream.Collectors.toMap(
                                PbKeyValue::getKey, PbKeyValue::getValue));
    }

    public static PbPartitionSpec makePbPartitionSpec(PartitionSpec partitionSpec) {
        Map<String, String> partitionSpecMap = partitionSpec.getSpecMap();
        List<PbKeyValue> pbKeyValues = new ArrayList<>(partitionSpecMap.size());
        partitionSpecMap.forEach(
                (key, value) -> pbKeyValues.add(new PbKeyValue().setKey(key).setValue(value)));
        return new PbPartitionSpec().addAllPartitionKeyValues(pbKeyValues);
    }

    public static PbAlterConfig toPbAlterConfigs(TableChange tableChange) {
        PbAlterConfig info = new PbAlterConfig();
        if (tableChange instanceof TableChange.SetOption) {
            TableChange.SetOption setOption = (TableChange.SetOption) tableChange;
            info.setConfigKey(setOption.getKey());
            info.setConfigValue(setOption.getValue());
            info.setOpType(AlterConfigOpType.SET.value());
        } else if (tableChange instanceof TableChange.ResetOption) {
            TableChange.ResetOption resetOption = (TableChange.ResetOption) tableChange;
            info.setConfigKey(resetOption.getKey());
            info.setOpType(AlterConfigOpType.DELETE.value());
        } else {
            throw new IllegalArgumentException(
                    "Unsupported table change: " + tableChange.getClass());
        }
        return info;
    }

    public static PbAddColumn toPbAddColumn(TableChange.AddColumn addColumn) {
        ColumnPositionType columnPositionType = ColumnPositionType.from(addColumn.getPosition());

        PbAddColumn pbAddColumn =
                new PbAddColumn()
                        .setColumnName(addColumn.getName())
                        .setDataTypeJson(
                                JsonSerdeUtils.writeValueAsBytes(
                                        addColumn.getDataType(), DataTypeJsonSerde.INSTANCE))
                        .setColumnPositionType(columnPositionType.value());
        if (addColumn.getComment() != null) {
            pbAddColumn.setComment(addColumn.getComment());
        }
        if (addColumn.getAggFunction().isPresent()) {
            AggFunction aggFunction = addColumn.getAggFunction().get();
            pbAddColumn.setAggFunctionType(aggFunction.getType().toString());
            aggFunction
                    .getParameters()
                    .forEach(
                            (key, value) ->
                                    pbAddColumn.addAggFunctionParam().setKey(key).setValue(value));
        }

        return pbAddColumn;
    }

    public static PbDropColumn toPbDropColumn(TableChange.DropColumn dropColumn) {
        return new PbDropColumn().setColumnName(dropColumn.getName());
    }

    public static PbRenameColumn toPbRenameColumn(TableChange.RenameColumn dropColumn) {
        return new PbRenameColumn()
                .setOldColumnName(dropColumn.getOldColumnName())
                .setNewColumnName(dropColumn.getNewColumnName());
    }

    public static PbModifyColumn toPbModifyColumn(TableChange.ModifyColumn modifyColumn) {
        PbModifyColumn pbModifyColumn =
                new PbModifyColumn()
                        .setColumnName(modifyColumn.getName())
                        .setDataTypeJson(
                                JsonSerdeUtils.writeValueAsBytes(
                                        modifyColumn.getDataType(), DataTypeJsonSerde.INSTANCE));
        if (modifyColumn.getNewPosition() != null) {
            ColumnPositionType columnPositionType =
                    ColumnPositionType.from(modifyColumn.getNewPosition());
            pbModifyColumn.setColumnPositionType(columnPositionType.value());
        }
        if (modifyColumn.getComment() != null) {
            pbModifyColumn.setComment(modifyColumn.getComment());
        }
        return pbModifyColumn;
    }

    public static List<ConfigEntry> toConfigEntries(List<PbDescribeConfig> pbDescribeConfigs) {
        return pbDescribeConfigs.stream()
                .map(
                        pbDescribeConfig ->
                                new ConfigEntry(
                                        pbDescribeConfig.getConfigKey(),
                                        pbDescribeConfig.hasConfigValue()
                                                ? pbDescribeConfig.getConfigValue()
                                                : null,
                                        ConfigEntry.ConfigSource.valueOf(
                                                pbDescribeConfig.getConfigSource())))
                .collect(Collectors.toList());
    }

    /**
     * Parses a PbProducerTableOffsets into a map of TableBucket to offset.
     *
     * @param pbTableOffsets the protobuf producer table offsets
     * @return map of TableBucket to offset
     */
    public static Map<TableBucket, Long> toTableBucketOffsets(
            PbProducerTableOffsets pbTableOffsets) {
        Map<TableBucket, Long> bucketOffsets = new HashMap<>();
        long tableId = pbTableOffsets.getTableId();

        for (PbBucketOffset pbBucketOffset : pbTableOffsets.getBucketOffsetsList()) {
            Long partitionId =
                    pbBucketOffset.hasPartitionId() ? pbBucketOffset.getPartitionId() : null;
            TableBucket bucket =
                    new TableBucket(tableId, partitionId, pbBucketOffset.getBucketId());
            bucketOffsets.put(bucket, pbBucketOffset.getLogEndOffset());
        }

        return bucketOffsets;
    }

    /**
     * Creates a RegisterProducerOffsetsRequest from producer ID and offsets map.
     *
     * @param producerId the producer ID
     * @param offsets map of TableBucket to offset
     * @return the RegisterProducerOffsetsRequest
     */
    public static RegisterProducerOffsetsRequest makeRegisterProducerOffsetsRequest(
            String producerId, Map<TableBucket, Long> offsets) {
        RegisterProducerOffsetsRequest request = new RegisterProducerOffsetsRequest();
        request.setProducerId(producerId);

        // Group offsets by table ID
        Map<Long, List<Map.Entry<TableBucket, Long>>> offsetsByTable = new HashMap<>();
        for (Map.Entry<TableBucket, Long> entry : offsets.entrySet()) {
            offsetsByTable
                    .computeIfAbsent(entry.getKey().getTableId(), k -> new ArrayList<>())
                    .add(entry);
        }

        // Build PbProducerTableOffsets for each table
        for (Map.Entry<Long, List<Map.Entry<TableBucket, Long>>> tableEntry :
                offsetsByTable.entrySet()) {
            PbProducerTableOffsets pbTableOffsets =
                    request.addTableOffset().setTableId(tableEntry.getKey());
            for (Map.Entry<TableBucket, Long> bucketEntry : tableEntry.getValue()) {
                TableBucket bucket = bucketEntry.getKey();
                PbBucketOffset pbBucketOffset =
                        pbTableOffsets
                                .addBucketOffset()
                                .setBucketId(bucket.getBucket())
                                .setLogEndOffset(bucketEntry.getValue());
                if (bucket.getPartitionId() != null) {
                    pbBucketOffset.setPartitionId(bucket.getPartitionId());
                }
            }
        }

        return request;
    }

    /**
     * Converts a GetProducerOffsetsResponse to ProducerOffsetsResult.
     *
     * @param response the GetProducerOffsetsResponse
     * @return the ProducerOffsetsResult, or null if producer not found
     */
    @Nullable
    public static ProducerOffsetsResult toProducerOffsetsResult(
            GetProducerOffsetsResponse response) {
        if (!response.hasProducerId()) {
            return null;
        }

        Map<Long, Map<TableBucket, Long>> tableOffsets = new HashMap<>();
        for (PbProducerTableOffsets pbTableOffsets : response.getTableOffsetsList()) {
            long tableId = pbTableOffsets.getTableId();
            tableOffsets.put(tableId, toTableBucketOffsets(pbTableOffsets));
        }

        long expirationTime = response.hasExpirationTime() ? response.getExpirationTime() : 0;
        return new ProducerOffsetsResult(response.getProducerId(), tableOffsets, expirationTime);
    }

    public static List<DatabaseSummary> toDatabaseSummaries(ListDatabasesResponse response) {
        List<DatabaseSummary> databaseSummaries = new ArrayList<>();
        for (PbDatabaseSummary pbDatabaseSummary : response.getDatabaseSummariesList()) {
            databaseSummaries.add(
                    new DatabaseSummary(
                            pbDatabaseSummary.getDatabaseName(),
                            pbDatabaseSummary.getCreatedTime(),
                            pbDatabaseSummary.getTableCount()));
        }

        if (response.getDatabaseNamesCount() > 0 && response.getDatabaseSummariesCount() == 0) {
            // backward-compatibility for older server versions that only returns database names
            for (String dbName : response.getDatabaseNamesList()) {
                databaseSummaries.add(new DatabaseSummary(dbName, -1L, -1));
            }
        }

        return databaseSummaries;
    }

    public static GetTableStatsRequest makeGetTableStatsRequest(
            List<TableBucket> buckets, Cluster cluster) {
        if (buckets.isEmpty()) {
            throw new IllegalArgumentException("Buckets list cannot be empty");
        }
        long tableId = buckets.get(0).getTableId();
        List<PbTableStatsReqForBucket> pbBuckets =
                buckets.stream()
                        .map(
                                bucket -> {
                                    if (bucket.getTableId() != tableId) {
                                        throw new IllegalArgumentException(
                                                "All buckets should belong to the same table");
                                    }
                                    PbTableStatsReqForBucket pbBucket =
                                            new PbTableStatsReqForBucket()
                                                    .setBucketId(bucket.getBucket());
                                    if (bucket.getPartitionId() != null) {
                                        pbBucket.setPartitionId(bucket.getPartitionId());
                                    }
                                    cluster.getBucketCount(
                                                    TableOrPartition.of(
                                                            bucket.getTableId(),
                                                            bucket.getPartitionId()))
                                            .ifPresent(pbBucket::setRoutingBucketCount);
                                    return pbBucket;
                                })
                        .collect(Collectors.toList());
        return new GetTableStatsRequest().setTableId(tableId).addAllBucketsReqs(pbBuckets);
    }

    public static ClusterHealth toClusterHealth(GetClusterHealthResponse resp) {
        return new ClusterHealth(
                resp.getNumReplicas(),
                resp.getInSyncReplicas(),
                resp.getNumLeaderReplicas(),
                resp.getActiveLeaderReplicas(),
                toClusterHealthStatus(resp.getStatus()));
    }

    private static ClusterHealthStatus toClusterHealthStatus(int pbStatus) {
        switch (pbStatus) {
            case 0:
                return ClusterHealthStatus.GREEN;
            case 1:
                return ClusterHealthStatus.YELLOW;
            case 2:
                return ClusterHealthStatus.RED;
            default:
                return ClusterHealthStatus.UNKNOWN;
        }
    }

    /** Converts cluster information without inferring zero loads for missing entries. */
    public static ClusterDescription toClusterDescription(DescribeClusterResponse response) {
        ServerNode coordinator =
                response.hasCoordinatorServer()
                        ? toServerNode(response.getCoordinatorServer(), ServerType.COORDINATOR)
                        : null;
        List<ServerNode> coordinatorStandbys = new ArrayList<>();
        for (PbServerNode node : response.getCoordinatorStandbysList()) {
            coordinatorStandbys.add(toServerNode(node, ServerType.COORDINATOR));
        }
        Map<Integer, ServerNode> tabletServers = new HashMap<>();
        for (PbServerNode node : response.getTabletServersList()) {
            tabletServers.put(node.getNodeId(), toServerNode(node, ServerType.TABLET_SERVER));
        }
        Map<Integer, TabletServerDescription> loads = new HashMap<>();
        for (PbTabletServerLoad load : response.getTabletServerLoadsList()) {
            loads.put(
                    load.getServerId(),
                    new TabletServerDescription(
                            load.getServerId(),
                            load.getNumReplicas(),
                            load.getInSyncReplicas(),
                            load.getNumLeaderReplicas(),
                            load.getActiveLeaderReplicas(),
                            load.getLeaderlessReplicas()));
        }
        return new ClusterDescription(coordinator, coordinatorStandbys, tabletServers, loads);
    }

    /** Decodes the tablet server owning a consumer group from its discovery response. */
    public static ServerNode toConsumerGroupOwner(FindConsumerGroupOwnerResponse response) {
        if (response == null || !response.hasOwner()) {
            throw new ConsumerGroupOwnerNotAvailableException(
                    "FindConsumerGroupOwner response does not contain an owner");
        }
        PbServerNode owner = response.getOwner();
        if (!owner.hasHost() || !owner.hasPort()) {
            throw new ConsumerGroupOwnerNotAvailableException(
                    "FindConsumerGroupOwner response contains an incomplete owner");
        }
        return toServerNode(owner, ServerType.TABLET_SERVER);
    }

    private static ServerNode toServerNode(PbServerNode node, ServerType type) {
        return new ServerNode(
                node.getNodeId(),
                node.getHost(),
                node.getPort(),
                type,
                node.hasRack() ? node.getRack() : null,
                node.hasServerTag() ? toServerTag(node.getServerTag()) : null,
                node.hasSoftwareVersion() ? node.getSoftwareVersion() : null);
    }

    @Nullable
    private static ServerTag toServerTag(int value) {
        try {
            return ServerTag.valueOf(value);
        } catch (IllegalArgumentException e) {
            LOG.warn(
                    "Ignoring unknown server tag {}, it was probably added by a newer Fluss version.",
                    value);
            return null;
        }
    }

    /**
     * Makes a {@link CommitConsumerOffsetsRequest} for the given group and offsets.
     *
     * @param groupId the consumer group id
     * @param offsets the offsets to commit
     * @return the request
     */
    public static CommitConsumerOffsetsRequest makeCommitConsumerOffsetsRequest(
            String groupId, Map<TableBucket, OffsetMetadata> offsets) {
        Map<Long, List<PbCommitConsumerOffsetsRequestBucket>> bucketsByTable = new HashMap<>();
        for (Map.Entry<TableBucket, OffsetMetadata> entry : offsets.entrySet()) {
            TableBucket tableBucket = entry.getKey();
            OffsetMetadata offsetMetadata = entry.getValue();
            PbCommitConsumerOffsetsRequestBucket bucket =
                    new PbCommitConsumerOffsetsRequestBucket()
                            .setBucketId(tableBucket.getBucket())
                            .setOffset(offsetMetadata.getOffset())
                            .setMetadata(offsetMetadata.getMetadata());
            if (tableBucket.getPartitionId() != null) {
                bucket.setPartitionId(tableBucket.getPartitionId());
            }
            bucketsByTable
                    .computeIfAbsent(tableBucket.getTableId(), ignored -> new ArrayList<>())
                    .add(bucket);
        }

        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId(groupId);
        for (Map.Entry<Long, List<PbCommitConsumerOffsetsRequestBucket>> entry :
                bucketsByTable.entrySet()) {
            request.addAllTables(
                    Collections.singletonList(
                            new PbCommitConsumerOffsetsRequestTable()
                                    .setTableId(entry.getKey())
                                    .addAllBuckets(entry.getValue())));
        }
        return request;
    }

    /**
     * Makes a {@link GetConsumerOffsetsRequest} for the given group and buckets.
     *
     * <p>If {@code tableBuckets} is {@code null}, the request asks for all committed offsets of the
     * group. An empty set selects no buckets.
     *
     * @param groupId the consumer group id
     * @param tableBuckets the buckets whose committed offsets are requested; {@code null} requests
     *     all committed offsets of the group
     * @return the request
     */
    public static GetConsumerOffsetsRequest makeGetConsumerOffsetsRequest(
            String groupId, Set<TableBucket> tableBuckets) {
        GetConsumerOffsetsRequest request = new GetConsumerOffsetsRequest().setGroupId(groupId);
        if (tableBuckets == null) {
            return request.setAllOffsets(true);
        }
        request.setAllOffsets(false);
        Map<Long, List<PbGetConsumerOffsetsRequestBucket>> bucketsByTable = new HashMap<>();
        for (TableBucket tableBucket : tableBuckets) {
            PbGetConsumerOffsetsRequestBucket bucket =
                    new PbGetConsumerOffsetsRequestBucket().setBucketId(tableBucket.getBucket());
            if (tableBucket.getPartitionId() != null) {
                bucket.setPartitionId(tableBucket.getPartitionId());
            }
            bucketsByTable
                    .computeIfAbsent(tableBucket.getTableId(), ignored -> new ArrayList<>())
                    .add(bucket);
        }
        for (Map.Entry<Long, List<PbGetConsumerOffsetsRequestBucket>> entry :
                bucketsByTable.entrySet()) {
            request.addAllTables(
                    Collections.singletonList(
                            new PbGetConsumerOffsetsRequestTable()
                                    .setTableId(entry.getKey())
                                    .addAllBuckets(entry.getValue())));
        }
        return request;
    }

    /**
     * Decodes a {@link GetConsumerOffsetsResponse} into a map of bucket to offset metadata.
     *
     * @param response the response from the tablet server
     * @return an unmodifiable map of committed offsets
     */
    public static Map<TableBucket, OffsetMetadata> toConsumerOffsets(
            GetConsumerOffsetsResponse response) {
        Map<TableBucket, OffsetMetadata> offsets = new HashMap<>();
        for (PbGetConsumerOffsetsResponseTable table : response.getTablesList()) {
            for (PbGetConsumerOffsetsResponseBucket bucket : table.getBucketsList()) {
                Errors error =
                        bucket.hasErrorCode() ? Errors.forCode(bucket.getErrorCode()) : Errors.NONE;
                if (error != Errors.NONE) {
                    throw error.exception(
                            bucket.hasErrorMessage() ? bucket.getErrorMessage() : null);
                }
                if (bucket.hasOffset()) {
                    offsets.put(
                            new TableBucket(
                                    table.getTableId(),
                                    bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                                    bucket.getBucketId()),
                            new OffsetMetadata(
                                    bucket.getOffset(),
                                    bucket.hasMetadata() ? bucket.getMetadata() : ""));
                }
            }
        }
        return Collections.unmodifiableMap(offsets);
    }

    /**
     * Makes a {@link DeleteConsumerOffsetsRequest} for the given group and buckets.
     *
     * @param groupId the consumer group id
     * @param tableBuckets the buckets whose committed offsets should be deleted
     * @return the request
     */
    public static DeleteConsumerOffsetsRequest makeDeleteConsumerOffsetsRequest(
            String groupId, Set<TableBucket> tableBuckets) {
        Map<Long, List<PbDeleteConsumerOffsetsRequestBucket>> bucketsByTable = new HashMap<>();
        for (TableBucket tableBucket : tableBuckets) {
            PbDeleteConsumerOffsetsRequestBucket bucket =
                    new PbDeleteConsumerOffsetsRequestBucket().setBucketId(tableBucket.getBucket());
            if (tableBucket.getPartitionId() != null) {
                bucket.setPartitionId(tableBucket.getPartitionId());
            }
            bucketsByTable
                    .computeIfAbsent(tableBucket.getTableId(), ignored -> new ArrayList<>())
                    .add(bucket);
        }
        DeleteConsumerOffsetsRequest request =
                new DeleteConsumerOffsetsRequest().setGroupId(groupId);
        for (Map.Entry<Long, List<PbDeleteConsumerOffsetsRequestBucket>> entry :
                bucketsByTable.entrySet()) {
            request.addAllTables(
                    Collections.singletonList(
                            new PbDeleteConsumerOffsetsRequestTable()
                                    .setTableId(entry.getKey())
                                    .addAllBuckets(entry.getValue())));
        }
        return request;
    }

    /**
     * Decodes a {@link DeleteConsumerOffsetsResponse} into a map of bucket to error.
     *
     * @param response the response from the tablet server
     * @return a map of table bucket to error, with {@link ApiError#NONE} for successful deletions
     */
    public static Map<TableBucket, ApiError> toDeleteConsumerOffsetsErrors(
            DeleteConsumerOffsetsResponse response) {
        Map<TableBucket, ApiError> errors = new HashMap<>();
        for (PbDeleteConsumerOffsetsResponseTable table : response.getTablesList()) {
            for (PbDeleteConsumerOffsetsResponseBucket bucket : table.getBucketsList()) {
                errors.put(
                        new TableBucket(
                                table.getTableId(),
                                bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                                bucket.getBucketId()),
                        ApiError.fromErrorMessage(bucket));
            }
        }
        return errors;
    }

    /**
     * Decodes a {@link CommitConsumerOffsetsResponse} into per-bucket errors.
     *
     * @param response the response from the tablet server
     * @return a map of table bucket to its error, with {@link ApiError#NONE} for successful commits
     */
    public static Map<TableBucket, ApiError> toCommitConsumerOffsetsErrors(
            CommitConsumerOffsetsResponse response) {
        Map<TableBucket, ApiError> errors = new HashMap<>();
        for (PbCommitConsumerOffsetsResponseTable table : response.getTablesList()) {
            for (PbCommitConsumerOffsetsResponseBucket bucket : table.getBucketsList()) {
                TableBucket tableBucket =
                        new TableBucket(
                                table.getTableId(),
                                bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                                bucket.getBucketId());
                errors.put(tableBucket, ApiError.fromErrorMessage(bucket));
            }
        }
        return Collections.unmodifiableMap(errors);
    }

    /** Decodes listings, preserving IDs even when a legacy owner omits state information. */
    public static List<ConsumerGroupListing> toConsumerGroupListings(
            ListConsumerGroupsResponse response) {
        List<ConsumerGroupListing> groups = new ArrayList<>();
        for (PbListedGroup group : response.getGroupsList()) {
            groups.add(
                    new ConsumerGroupListing(
                            group.getGroupId(),
                            group.hasGroupState()
                                    ? ConsumerGroupState.fromCode(group.getGroupState())
                                    : ConsumerGroupState.UNKNOWN,
                            group.hasIsSimpleConsumerGroup() && group.isIsSimpleConsumerGroup()));
        }
        return groups;
    }

    /** Decodes the complete description of a successfully resolved group. */
    public static ConsumerGroupDescription toConsumerGroupDescription(
            PbDescribedConsumerGroup group) {
        List<MemberDescription> members = new ArrayList<>();
        for (PbDescribedConsumerGroupMember member : group.getMembersList()) {
            Set<TablePath> tables = new HashSet<>();
            for (PbTablePath path : member.getSubscribedTablesList()) {
                tables.add(TablePath.of(path.getDatabaseName(), path.getTableName()));
            }
            members.add(
                    new MemberDescription(
                            member.getMemberId(),
                            member.hasInstanceId() ? member.getInstanceId() : null,
                            member.hasClientId() ? member.getClientId() : null,
                            member.hasClientHost() ? member.getClientHost() : null,
                            member.getMemberEpoch(),
                            tables,
                            member.hasCurrentAssignment()
                                    ? toAssignedBuckets(
                                            member.getCurrentAssignment().getTablesList())
                                    : Collections.emptySet(),
                            member.hasTargetAssignment()
                                    ? toAssignedBuckets(
                                            member.getTargetAssignment().getTablesList())
                                    : Collections.emptySet()));
        }
        return new ConsumerGroupDescription(
                group.getGroupId(),
                ConsumerGroupState.fromCode(group.getGroupState()),
                group.getGroupEpoch(),
                group.getTargetAssignmentEpoch(),
                group.hasAssignorName() ? group.getAssignorName() : null,
                members,
                group.hasIsSimpleConsumerGroup() && group.isIsSimpleConsumerGroup());
    }

    /** Decodes the assigned buckets shared by group descriptions and heartbeat responses. */
    public static Set<TableBucket> toAssignedBuckets(List<PbAssignedTableBuckets> tables) {
        Set<TableBucket> buckets = new HashSet<>();
        for (PbAssignedTableBuckets table : tables) {
            for (int bucket : table.getBucketIds()) {
                buckets.add(new TableBucket(table.getTableId(), bucket));
            }
            for (PbAssignedPartitionBuckets partition : table.getPartitionsList()) {
                for (int bucket : partition.getBucketIds()) {
                    buckets.add(
                            new TableBucket(
                                    table.getTableId(), partition.getPartitionId(), bucket));
                }
            }
        }
        return buckets;
    }

    /**
     * Decodes a {@link DeleteConsumerGroupsResponse} into a map of group id to error.
     *
     * @param response the response from the tablet server
     * @return a map of group id to error, with {@link ApiError#NONE} for successful deletions
     */
    public static Map<String, ApiError> toDeleteConsumerGroupsErrors(
            DeleteConsumerGroupsResponse response) {
        Map<String, ApiError> errors = new HashMap<>();
        for (PbDeletedGroup group : response.getGroupsList()) {
            errors.put(group.getGroupId(), ApiError.fromErrorMessage(group));
        }
        return errors;
    }

    /**
     * Checks a {@link CommitConsumerOffsetsResponse} for per-bucket errors, throwing the first
     * error encountered.
     *
     * @param response the response from the tablet server
     * @return always {@code null}; the method exists to be used as a {@code Function} in {@code
     *     thenApply}
     */
    public static Void checkCommitConsumerOffsetsResponse(CommitConsumerOffsetsResponse response) {
        for (PbCommitConsumerOffsetsResponseTable table : response.getTablesList()) {
            for (PbCommitConsumerOffsetsResponseBucket bucket : table.getBucketsList()) {
                Errors error =
                        bucket.hasErrorCode() ? Errors.forCode(bucket.getErrorCode()) : Errors.NONE;
                if (error != Errors.NONE) {
                    throw error.exception(
                            bucket.hasErrorMessage() ? bucket.getErrorMessage() : null);
                }
            }
        }
        return null;
    }
}
