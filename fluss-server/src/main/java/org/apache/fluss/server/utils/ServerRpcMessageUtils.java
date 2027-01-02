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

package org.apache.fluss.server.utils;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.cluster.rebalance.RebalancePlanForBucket;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.RebalanceResultForBucket;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.cluster.AlterConfigOpType;
import org.apache.fluss.config.cluster.ColumnPositionType;
import org.apache.fluss.config.cluster.ConfigEntry;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.token.ObtainedSecurityToken;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.metadata.AggFunction;
import org.apache.fluss.metadata.AggFunctionType;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.DatabaseChange;
import org.apache.fluss.metadata.DatabaseSummary;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketSnapshot;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.BytesViewLogRecords;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.DefaultValueRecordBatch;
import org.apache.fluss.record.FileChannelChunk;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.LimitScanResultForBucket;
import org.apache.fluss.rpc.entity.ListOffsetsResultForBucket;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.entity.PrefixLookupResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.entity.PutIndexResultForBucket;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.entity.TableStatsResultForBucket;
import org.apache.fluss.rpc.messages.AcquireKvSnapshotLeaseRequest;
import org.apache.fluss.rpc.messages.AcquireKvSnapshotLeaseResponse;
import org.apache.fluss.rpc.messages.AdjustIsrRequest;
import org.apache.fluss.rpc.messages.AdjustIsrResponse;
import org.apache.fluss.rpc.messages.AlterDatabaseRequest;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.CommitKvSnapshotRequest;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.CommitRemoteLogManifestRequest;
import org.apache.fluss.rpc.messages.CreateAclsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DescribeClusterResponse;
import org.apache.fluss.rpc.messages.DropAclsResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.GetFileSystemSecurityTokenResponse;
import org.apache.fluss.rpc.messages.GetKvSnapshotMetadataResponse;
import org.apache.fluss.rpc.messages.GetLakeSnapshotResponse;
import org.apache.fluss.rpc.messages.GetLatestKvSnapshotsResponse;
import org.apache.fluss.rpc.messages.GetProducerOffsetsResponse;
import org.apache.fluss.rpc.messages.GetTableStatsRequest;
import org.apache.fluss.rpc.messages.GetTableStatsResponse;
import org.apache.fluss.rpc.messages.InitWriterResponse;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatResponse;
import org.apache.fluss.rpc.messages.LimitScanResponse;
import org.apache.fluss.rpc.messages.ListAclsResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.ListRebalanceProgressResponse;
import org.apache.fluss.rpc.messages.ListRemoteLogManifestsResponse;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.LookupResponse;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.NotifyKvSnapshotOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.messages.NotifyRemoteLogOffsetsRequest;
import org.apache.fluss.rpc.messages.PbAclInfo;
import org.apache.fluss.rpc.messages.PbAddColumn;
import org.apache.fluss.rpc.messages.PbAdjustIsrReqForBucket;
import org.apache.fluss.rpc.messages.PbAdjustIsrReqForTable;
import org.apache.fluss.rpc.messages.PbAdjustIsrRespForBucket;
import org.apache.fluss.rpc.messages.PbAdjustIsrRespForTable;
import org.apache.fluss.rpc.messages.PbAlterConfig;
import org.apache.fluss.rpc.messages.PbBucketMetadata;
import org.apache.fluss.rpc.messages.PbBucketOffset;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbCreateAclRespInfo;
import org.apache.fluss.rpc.messages.PbDatabaseSummary;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbDeleteConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbDeletedGroup;
import org.apache.fluss.rpc.messages.PbDescribeConfig;
import org.apache.fluss.rpc.messages.PbDropAclsFilterResult;
import org.apache.fluss.rpc.messages.PbDropAclsMatchingAcl;
import org.apache.fluss.rpc.messages.PbDropColumn;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogRespForTable;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsRequestTable;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbGetConsumerOffsetsResponseTable;
import org.apache.fluss.rpc.messages.PbIndexMetadata;
import org.apache.fluss.rpc.messages.PbKeyValue;
import org.apache.fluss.rpc.messages.PbKvSnapshot;
import org.apache.fluss.rpc.messages.PbKvSnapshotLeaseForBucket;
import org.apache.fluss.rpc.messages.PbKvSnapshotLeaseForTable;
import org.apache.fluss.rpc.messages.PbLakeSnapshotForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableOffsetForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotInfo;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotMetadata;
import org.apache.fluss.rpc.messages.PbListOffsetsRespForBucket;
import org.apache.fluss.rpc.messages.PbListedGroup;
import org.apache.fluss.rpc.messages.PbLookupReqForBucket;
import org.apache.fluss.rpc.messages.PbLookupRespForBucket;
import org.apache.fluss.rpc.messages.PbModifyColumn;
import org.apache.fluss.rpc.messages.PbNotifyLakeTableOffsetReqForBucket;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrReqForBucket;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrRespForBucket;
import org.apache.fluss.rpc.messages.PbPartitionMetadata;
import org.apache.fluss.rpc.messages.PbPartitionSpec;
import org.apache.fluss.rpc.messages.PbPhysicalTablePath;
import org.apache.fluss.rpc.messages.PbPrefixLookupReqForBucket;
import org.apache.fluss.rpc.messages.PbPrefixLookupRespForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.PbProducerTableOffsets;
import org.apache.fluss.rpc.messages.PbPutIndexReqForBucket;
import org.apache.fluss.rpc.messages.PbPutIndexRespForBucket;
import org.apache.fluss.rpc.messages.PbPutKvReqForBucket;
import org.apache.fluss.rpc.messages.PbPutKvRespForBucket;
import org.apache.fluss.rpc.messages.PbRebalancePlanForBucket;
import org.apache.fluss.rpc.messages.PbRebalanceProgressForBucket;
import org.apache.fluss.rpc.messages.PbRemoteLogManifestEntry;
import org.apache.fluss.rpc.messages.PbRemoteLogSegment;
import org.apache.fluss.rpc.messages.PbRemotePathAndLocalFile;
import org.apache.fluss.rpc.messages.PbRenameColumn;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.rpc.messages.PbStopReplicaReqForBucket;
import org.apache.fluss.rpc.messages.PbStopReplicaRespForBucket;
import org.apache.fluss.rpc.messages.PbTableBucket;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.messages.PbTableOffsets;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.rpc.messages.PbTableStatsReqForBucket;
import org.apache.fluss.rpc.messages.PbTableStatsRespForBucket;
import org.apache.fluss.rpc.messages.PbValue;
import org.apache.fluss.rpc.messages.PbValueList;
import org.apache.fluss.rpc.messages.PbVariantFieldProjection;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.PrefixLookupResponse;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.messages.RebalanceResponse;
import org.apache.fluss.rpc.messages.ReleaseKvSnapshotLeaseRequest;
import org.apache.fluss.rpc.messages.StopReplicaRequest;
import org.apache.fluss.rpc.messages.StopReplicaResponse;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.protocol.AlterTableRequestCompat;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.fluss.server.authorizer.AclCreateResult;
import org.apache.fluss.server.authorizer.AclDeleteResult;
import org.apache.fluss.server.entity.AdjustIsrResultForBucket;
import org.apache.fluss.server.entity.CommitLakeTableSnapshotsData;
import org.apache.fluss.server.entity.CommitRemoteLogManifestData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.LakeBucketOffset;
import org.apache.fluss.server.entity.LookupDataForBucket;
import org.apache.fluss.server.entity.NotifyKvSnapshotOffsetData;
import org.apache.fluss.server.entity.NotifyLakeTableOffsetData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.entity.NotifyRemoteLogOffsetsData;
import org.apache.fluss.server.entity.ProduceLogDataForBucket;
import org.apache.fluss.server.entity.PutIndexDataForBucket;
import org.apache.fluss.server.entity.PutKvDataForBucket;
import org.apache.fluss.server.entity.StopReplicaData;
import org.apache.fluss.server.entity.StopReplicaResultForBucket;
import org.apache.fluss.server.kv.deletionvectors.BucketDeletionVectors;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshotJsonSerde;
import org.apache.fluss.server.kv.snapshot.KvSnapshotHandle;
import org.apache.fluss.server.log.FetchReaderContext;
import org.apache.fluss.server.log.FilterInfo;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetAndMetadata;
import org.apache.fluss.server.zk.ZooKeeperClient.TableBucketAndManifest;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.roaringbitmap.longlong.Roaring64NavigableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.hasHistoricalProduce;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toByteBuffer;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclInfo;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.NON_PARTITIONED_PARTITION_ID;
import static org.apache.fluss.server.utils.RoaringBitmapUtils.serializePortableRoaringBitmap64;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Utils for making rpc request/response from inner object or convert inner class to rpc
 * request/response.
 */
public class ServerRpcMessageUtils {

    private static final Logger LOG = LoggerFactory.getLogger(ServerRpcMessageUtils.class);

    public static TablePath toTablePath(PbTablePath pbTablePath) {
        return new TablePath(pbTablePath.getDatabaseName(), pbTablePath.getTableName());
    }

    public static PhysicalTablePath toPhysicalTablePath(PbPhysicalTablePath pbPhysicalPath) {
        return PhysicalTablePath.of(
                pbPhysicalPath.getDatabaseName(),
                pbPhysicalPath.getTableName(),
                pbPhysicalPath.hasPartitionName() ? pbPhysicalPath.getPartitionName() : null);
    }

    public static PbPhysicalTablePath fromPhysicalTablePath(PhysicalTablePath physicalPath) {
        PbPhysicalTablePath pbPath =
                new PbPhysicalTablePath()
                        .setDatabaseName(physicalPath.getDatabaseName())
                        .setTableName(physicalPath.getTableName());
        if (physicalPath.getPartitionName() != null) {
            pbPath.setPartitionName(physicalPath.getPartitionName());
        }
        return pbPath;
    }

    public static PbTablePath fromTablePath(TablePath tablePath) {
        return new PbTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
    }

    public static TableBucket toTableBucket(PbTableBucket protoTableBucket) {
        return new TableBucket(
                protoTableBucket.getTableId(),
                protoTableBucket.hasPartitionId() ? protoTableBucket.getPartitionId() : null,
                protoTableBucket.getBucketId());
    }

    public static PbTableBucket fromTableBucket(TableBucket tableBucket) {
        PbTableBucket pbTableBucket =
                new PbTableBucket()
                        .setTableId(tableBucket.getTableId())
                        .setBucketId(tableBucket.getBucket());
        if (tableBucket.getPartitionId() != null) {
            pbTableBucket.setPartitionId(tableBucket.getPartitionId());
        }
        return pbTableBucket;
    }

    public static ServerNode toServerNode(PbServerNode pbServerNode, ServerType serverType) {
        return new ServerNode(
                pbServerNode.getNodeId(),
                pbServerNode.getHost(),
                pbServerNode.getPort(),
                serverType,
                pbServerNode.hasRack() ? pbServerNode.getRack() : null);
    }

    public static DescribeClusterResponse buildDescribeClusterResponse(
            @Nullable ServerNode coordinatorServer,
            List<ServerNode> coordinatorStandbys,
            Collection<ServerNode> aliveTabletServers) {
        DescribeClusterResponse describeClusterResponse = new DescribeClusterResponse();

        if (coordinatorServer != null) {
            describeClusterResponse
                    .setCoordinatorServer()
                    .setNodeId(coordinatorServer.id())
                    .setHost(coordinatorServer.host())
                    .setPort(coordinatorServer.port());
        }

        List<ServerNode> sortedTabletServers = new ArrayList<>(aliveTabletServers);
        sortedTabletServers.sort(Comparator.comparingInt(ServerNode::id));
        List<PbServerNode> pbServerNodeList = new ArrayList<>();
        for (ServerNode serverNode : sortedTabletServers) {
            PbServerNode pbServerNode =
                    new PbServerNode()
                            .setNodeId(serverNode.id())
                            .setHost(serverNode.host())
                            .setPort(serverNode.port());
            if (serverNode.rack() != null) {
                pbServerNode.setRack(serverNode.rack());
            }
            if (serverNode.serverTag() != null) {
                pbServerNode.setServerTag(serverNode.serverTag().value);
            }
            if (serverNode.softwareVersion() != null) {
                pbServerNode.setSoftwareVersion(serverNode.softwareVersion());
            }
            pbServerNodeList.add(pbServerNode);
        }

        describeClusterResponse.addAllTabletServers(pbServerNodeList);

        for (ServerNode standby : coordinatorStandbys) {
            describeClusterResponse
                    .addCoordinatorStandby()
                    .setNodeId(standby.id())
                    .setHost(standby.host())
                    .setPort(standby.port());
        }
        return describeClusterResponse;
    }

    public static TableChange toTableChange(PbAlterConfig pbAlterConfig) {
        AlterConfigOpType opType = AlterConfigOpType.from(pbAlterConfig.getOpType());
        switch (opType) {
            case SET: // SET_OPTION
                return TableChange.set(
                        pbAlterConfig.getConfigKey(), pbAlterConfig.getConfigValue());
            case DELETE: // RESET_OPTION
                return TableChange.reset(pbAlterConfig.getConfigKey());
            case APPEND:
            case SUBTRACT:
            default:
                throw new IllegalArgumentException(
                        "Unsupported alter table configs op type " + pbAlterConfig.getOpType());
        }
    }

    public static List<TableChange> toAlterTableConfigChanges(List<PbAlterConfig> alterConfigs) {
        return alterConfigs.stream()
                .filter(Objects::nonNull)
                .map(ServerRpcMessageUtils::toTableChange)
                .collect(Collectors.toList());
    }

    public static List<TableChange.DistributionChange> toAlterTableDistributionChanges(
            AlterTableRequest request) {
        if (!request.hasModifyBucketCount()) {
            return Collections.emptyList();
        }
        return Collections.singletonList(
                TableChange.modifyBucketCount(request.getModifyBucketCount().getNewBucketCount()));
    }

    private static DatabaseChange toDatabaseChange(PbAlterConfig pbAlterConfig) {
        AlterConfigOpType opType = AlterConfigOpType.from(pbAlterConfig.getOpType());
        String configKey = pbAlterConfig.getConfigKey();
        switch (opType) {
            case SET: // SET_OPTION or SET_COMMENT
                return DatabaseChange.set(configKey, pbAlterConfig.getConfigValue());
            case DELETE: // RESET_OPTION or RESET_COMMENT
                return DatabaseChange.reset(configKey);
            case APPEND:
            case SUBTRACT:
            default:
                throw new IllegalArgumentException(
                        "Unsupported alter database configs op type " + pbAlterConfig.getOpType());
        }
    }

    public static List<DatabaseChange> toDatabaseChanges(AlterDatabaseRequest request) {
        List<DatabaseChange> databaseChanges =
                request.getConfigChangesList().stream()
                        .filter(Objects::nonNull)
                        .map(ServerRpcMessageUtils::toDatabaseChange)
                        .collect(Collectors.toList());

        if (request.hasComment()) {
            databaseChanges.add(DatabaseChange.updateComment(request.getComment()));
        }

        return databaseChanges;
    }

    /** Decodes ordered schema changes or an append-only legacy request. */
    public static List<TableChange> toAlterTableSchemaChanges(AlterTableRequest request) {
        int[] order = request.getSchemaChangeOrders();
        if (order.length == 0) {
            if (!AlterTableRequestCompat.isLegacyAppend(request)) {
                throw new InvalidAlterTableException(
                        "Legacy requests support only top-level ADD COLUMN LAST.");
            }
            return toAddColumns(request.getAddColumnsList());
        }

        Map<Integer, Iterator<? extends TableChange>> operations = new HashMap<>();
        operations.put(
                AlterTableRequestCompat.ADD, toAddColumns(request.getAddColumnsList()).iterator());
        operations.put(
                AlterTableRequestCompat.DROP,
                toDropColumns(request.getDropColumnsList()).iterator());
        operations.put(
                AlterTableRequestCompat.RENAME,
                toRenameColumns(request.getRenameColumnsList()).iterator());
        operations.put(
                AlterTableRequestCompat.MODIFY,
                toModifyColumns(request.getModifyColumnsList()).iterator());
        List<TableChange> changes = new ArrayList<>(order.length);
        for (int operation : order) {
            Iterator<? extends TableChange> next = operations.get(operation);
            if (next == null || !next.hasNext()) {
                throw new InvalidAlterTableException("Invalid schema change order.");
            }
            changes.add(next.next());
        }
        if (operations.values().stream().anyMatch(Iterator::hasNext)) {
            throw new InvalidAlterTableException("Incomplete schema change order.");
        }
        return changes;
    }

    public static List<TableChange> toAddColumns(List<PbAddColumn> addColumns) {
        return addColumns.stream()
                .filter(Objects::nonNull)
                .map(
                        pbAddColumn -> {
                            if (pbAddColumn.getColumnPositionType()
                                    != ColumnPositionType.LAST.value()) {
                                throw new InvalidAlterTableException(
                                        "Unsupported ADD COLUMN position.");
                            }
                            AggFunction aggFunction = toAggFunction(pbAddColumn);
                            return TableChange.addColumn(
                                    pbAddColumn.getColumnName(),
                                    JsonSerdeUtils.readValue(
                                            pbAddColumn.getDataTypeJson(),
                                            DataTypeJsonSerde.INSTANCE),
                                    pbAddColumn.hasComment() ? pbAddColumn.getComment() : null,
                                    pbAddColumn.hasAfterColumn()
                                            ? TableChange.ColumnPosition.after(
                                                    pbAddColumn.getAfterColumn())
                                            : TableChange.ColumnPosition.last(),
                                    aggFunction);
                        })
                .collect(Collectors.toList());
    }

    private static AggFunction toAggFunction(PbAddColumn pbAddColumn) {
        if (!pbAddColumn.hasAggFunctionType()) {
            return null;
        }

        AggFunctionType type = AggFunctionType.fromString(pbAddColumn.getAggFunctionType());
        if (type == null) {
            throw new InvalidConfigException(
                    String.format(
                            "Unknown aggregation function type: %s",
                            pbAddColumn.getAggFunctionType()));
        }

        Map<String, String> parameters = new HashMap<>();
        for (PbKeyValue parameter : pbAddColumn.getAggFunctionParamsList()) {
            parameters.put(parameter.getKey(), parameter.getValue());
        }
        return AggFunctions.of(type, parameters);
    }

    public static List<TableChange.SchemaChange> toDropColumns(List<PbDropColumn> dropColumns) {
        return dropColumns.stream()
                .filter(Objects::nonNull)
                .map(pbDropColumn -> TableChange.dropColumn(pbDropColumn.getColumnName()))
                .collect(Collectors.toList());
    }

    public static List<TableChange.SchemaChange> toRenameColumns(
            List<PbRenameColumn> alterColumns) {
        return alterColumns.stream()
                .filter(Objects::nonNull)
                .map(
                        pbRenameColumn ->
                                TableChange.renameColumn(
                                        pbRenameColumn.getOldColumnName(),
                                        pbRenameColumn.getNewColumnName()))
                .collect(Collectors.toList());
    }

    public static List<TableChange.SchemaChange> toModifyColumns(
            List<PbModifyColumn> modifyColumns) {
        if (modifyColumns.stream()
                .anyMatch(column -> !column.hasDataTypeJson() || column.hasColumnPositionType())) {
            throw new InvalidAlterTableException("MODIFY COLUMN supports only type widening.");
        }
        return modifyColumns.stream()
                .filter(Objects::nonNull)
                .map(
                        pbModifyColumn ->
                                TableChange.modifyColumn(
                                        pbModifyColumn.getColumnName(),
                                        JsonSerdeUtils.readValue(
                                                pbModifyColumn.getDataTypeJson(),
                                                DataTypeJsonSerde.INSTANCE),
                                        pbModifyColumn.hasComment()
                                                ? pbModifyColumn.getComment()
                                                : null,
                                        null))
                .collect(Collectors.toList());
    }

    public static MetadataResponse buildMetadataResponse(
            @Nullable ServerNode coordinatorServer,
            Set<ServerNode> aliveTabletServers,
            List<TableMetadata> tableMetadataList,
            List<PartitionMetadata> partitionMetadataList) {
        MetadataResponse metadataResponse = new MetadataResponse();

        if (coordinatorServer != null) {
            metadataResponse
                    .setCoordinatorServer()
                    .setNodeId(coordinatorServer.id())
                    .setHost(coordinatorServer.host())
                    .setPort(coordinatorServer.port());
        }

        List<PbServerNode> pbServerNodeList = new ArrayList<>();
        for (ServerNode serverNode : aliveTabletServers) {
            PbServerNode pbServerNode =
                    new PbServerNode()
                            .setNodeId(serverNode.id())
                            .setHost(serverNode.host())
                            .setPort(serverNode.port());
            if (serverNode.rack() != null) {
                pbServerNode.setRack(serverNode.rack());
            }
            pbServerNodeList.add(pbServerNode);
        }

        List<PbTableMetadata> pbTableMetadataList = new ArrayList<>();
        tableMetadataList.forEach(
                tableMetadata -> pbTableMetadataList.add(toPbTableMetadata(tableMetadata, false)));

        List<PbPartitionMetadata> pbPartitionMetadataList = new ArrayList<>();
        partitionMetadataList.forEach(
                partitionMetadata ->
                        pbPartitionMetadataList.add(toPbPartitionMetadata(partitionMetadata)));

        metadataResponse.addAllTabletServers(pbServerNodeList);
        metadataResponse.addAllTableMetadatas(pbTableMetadataList);
        metadataResponse.addAllPartitionMetadatas(pbPartitionMetadataList);
        return metadataResponse;
    }

    public static UpdateMetadataRequest makeUpdateMetadataRequest(
            @Nullable ServerInfo coordinatorServer,
            @Nullable Integer coordinatorEpoch,
            Set<ServerInfo> aliveTableServers,
            List<TableMetadata> tableMetadataList,
            List<PartitionMetadata> partitionMetadataList) {
        UpdateMetadataRequest updateMetadataRequest = new UpdateMetadataRequest();
        Set<PbServerNode> aliveTableServerNodes = new HashSet<>();
        for (ServerInfo serverInfo : aliveTableServers) {
            List<Endpoint> endpoints = serverInfo.endpoints();
            PbServerNode pbTabletServerNode =
                    new PbServerNode()
                            .setNodeId(serverInfo.id())
                            .setListeners(Endpoint.toListenersString(endpoints))
                            // for backward compatibility for versions <= 0.6
                            .setHost(endpoints.get(0).getHost())
                            .setPort(endpoints.get(0).getPort());
            if (serverInfo.rack() != null) {
                pbTabletServerNode.setRack(serverInfo.rack());
            }
            aliveTableServerNodes.add(pbTabletServerNode);
        }
        updateMetadataRequest.addAllTabletServers(aliveTableServerNodes);

        if (coordinatorServer != null) {
            updateMetadataRequest
                    .setCoordinatorServer()
                    .setNodeId(coordinatorServer.id())
                    .setListeners(Endpoint.toListenersString(coordinatorServer.endpoints()))
                    // for backward compatibility for versions <= 0.6
                    .setHost(coordinatorServer.endpoints().get(0).getHost())
                    .setPort(coordinatorServer.endpoints().get(0).getPort());
        }

        List<PbTableMetadata> pbTableMetadataList = new ArrayList<>();
        tableMetadataList.forEach(
                tableMetadata -> pbTableMetadataList.add(toPbTableMetadata(tableMetadata, true)));

        List<PbPartitionMetadata> pbPartitionMetadataList = new ArrayList<>();
        partitionMetadataList.forEach(
                partitionMetadata ->
                        pbPartitionMetadataList.add(toPbPartitionMetadata(partitionMetadata)));
        updateMetadataRequest.addAllTableMetadatas(pbTableMetadataList);
        updateMetadataRequest.addAllPartitionMetadatas(pbPartitionMetadataList);

        if (coordinatorEpoch != null) {
            updateMetadataRequest.setCoordinatorEpoch(coordinatorEpoch);
        }
        return updateMetadataRequest;
    }

    public static ClusterMetadata getUpdateMetadataRequestData(UpdateMetadataRequest request) {
        ServerInfo coordinatorServer = null;
        if (request.hasCoordinatorServer()) {
            PbServerNode pbCoordinatorServer = request.getCoordinatorServer();
            List<Endpoint> endpoints =
                    pbCoordinatorServer.hasListeners()
                            ? Endpoint.fromListenersString(pbCoordinatorServer.getListeners())
                            // backward compatible with old version that doesn't have listeners
                            : Collections.singletonList(
                                    new Endpoint(
                                            pbCoordinatorServer.getHost(),
                                            pbCoordinatorServer.getPort(),
                                            // TODO: maybe use internal listener name from conf
                                            ConfigOptions.INTERNAL_LISTENER_NAME.defaultValue()));
            coordinatorServer =
                    new ServerInfo(
                            pbCoordinatorServer.getNodeId(),
                            pbCoordinatorServer.hasRack() ? pbCoordinatorServer.getRack() : null,
                            endpoints,
                            ServerType.COORDINATOR);
        }

        Set<ServerInfo> aliveTabletServers = new HashSet<>();
        for (PbServerNode tabletServer : request.getTabletServersList()) {
            List<Endpoint> endpoints =
                    tabletServer.hasListeners()
                            ? Endpoint.fromListenersString(tabletServer.getListeners())
                            // backward compatible with old version that doesn't have listeners
                            : Collections.singletonList(
                                    new Endpoint(
                                            tabletServer.getHost(),
                                            tabletServer.getPort(),
                                            // TODO: maybe use internal listener name from conf
                                            ConfigOptions.INTERNAL_LISTENER_NAME.defaultValue()));
            aliveTabletServers.add(
                    new ServerInfo(
                            tabletServer.getNodeId(),
                            tabletServer.hasRack() ? tabletServer.getRack() : null,
                            endpoints,
                            ServerType.TABLET_SERVER));
        }

        List<TableMetadata> tableMetadataList = new ArrayList<>();
        request.getTableMetadatasList()
                .forEach(tableMetadata -> tableMetadataList.add(toTableMetaData(tableMetadata)));

        List<PartitionMetadata> partitionMetadataList = new ArrayList<>();
        request.getPartitionMetadatasList()
                .forEach(
                        partitionMetadata ->
                                partitionMetadataList.add(toPartitionMetadata(partitionMetadata)));

        return new ClusterMetadata(
                coordinatorServer, aliveTabletServers, tableMetadataList, partitionMetadataList);
    }

    private static PbTableMetadata toPbTableMetadata(
            TableMetadata tableMetadata, boolean internal) {
        TableInfo tableInfo = tableMetadata.getTableInfo();
        PbTableMetadata pbTableMetadata =
                new PbTableMetadata()
                        .setTableId(tableInfo.getTableId())
                        .setSchemaId(tableInfo.getSchemaId())
                        .setTableJson(tableInfo.toTableDescriptor().toJsonBytes())
                        .setRemoteDataDir(tableInfo.getRemoteDataDir())
                        .setCreatedTime(tableInfo.getCreatedTime())
                        .setModifiedTime(tableInfo.getModifiedTime())
                        .setBucketCountEpoch(tableInfo.getBucketCountEpoch())
                        .setBucketCount(tableInfo.getNumBuckets());
        TablePath tablePath = tableInfo.getTablePath();
        pbTableMetadata
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        pbTableMetadata.addAllBucketMetadatas(
                toPbBucketMetadata(tableMetadata.getBucketMetadataList()));
        for (TableMetadata.IndexMetadata index : tableMetadata.getIndexMetadataList()) {
            if (!internal && index.isDeleted()) {
                continue;
            }
            PbIndexMetadata pbIndexMetadata =
                    pbTableMetadata.addIndexMetadata().setIndexTableId(index.getIndexTableId());
            if (index.getIndexName() != null) {
                pbIndexMetadata.setIndexName(index.getIndexName());
            }
            if (index.getBucketCount() != null) {
                pbIndexMetadata.setBucketCount(index.getBucketCount());
            }
            if (internal) {
                pbIndexMetadata.setDeleted(index.isDeleted());
            }
            pbIndexMetadata.addAllBucketMetadatas(
                    toPbBucketMetadata(index.getBucketMetadataList()));
        }
        if (tableMetadata.isDeleted() && tableInfo.getTableId() != TableMetadata.DELETED_TABLE_ID) {
            pbTableMetadata.setDeleted(true);
        }
        if (internal && tableMetadata.getPartitionTombstone() != null) {
            pbTableMetadata.setDeletedPartitionIdsBitmap(
                    tableMetadata.getPartitionTombstone().toBitmapBytes());
        }
        return pbTableMetadata;
    }

    private static PbPartitionMetadata toPbPartitionMetadata(PartitionMetadata partitionMetadata) {
        PbPartitionMetadata pbPartitionMetadata =
                new PbPartitionMetadata()
                        .setTableId(partitionMetadata.getTableId())
                        .setPartitionId(partitionMetadata.getPartitionId())
                        .setPartitionName(partitionMetadata.getPartitionName());
        pbPartitionMetadata.addAllBucketMetadatas(
                toPbBucketMetadata(partitionMetadata.getBucketMetadataList()));
        Integer bucketCount = partitionMetadata.getBucketCount();
        if (bucketCount != null && bucketCount > 0) {
            pbPartitionMetadata.setBucketCount(bucketCount);
        }
        return pbPartitionMetadata;
    }

    private static List<PbBucketMetadata> toPbBucketMetadata(
            List<BucketMetadata> bucketMetadataList) {
        List<PbBucketMetadata> pbBucketMetadataList = new ArrayList<>();
        for (BucketMetadata bucketMetadata : bucketMetadataList) {
            PbBucketMetadata pbBucketMetadata =
                    new PbBucketMetadata().setBucketId(bucketMetadata.getBucketId());

            OptionalInt leaderEpochOpt = bucketMetadata.getLeaderEpoch();
            if (leaderEpochOpt.isPresent()) {
                pbBucketMetadata.setLeaderEpoch(leaderEpochOpt.getAsInt());
            }

            OptionalInt leaderId = bucketMetadata.getLeaderId();
            if (leaderId.isPresent()) {
                pbBucketMetadata.setLeaderId(leaderId.getAsInt());
            }

            for (Integer replica : bucketMetadata.getReplicas()) {
                pbBucketMetadata.addReplicaId(replica);
            }

            Integer bucketEpoch = bucketMetadata.getBucketEpoch();
            if (bucketEpoch != null) {
                pbBucketMetadata.setBucketEpoch(bucketEpoch);
            }

            for (Integer isrId : bucketMetadata.getIsr()) {
                pbBucketMetadata.addIsr(isrId);
            }

            pbBucketMetadataList.add(pbBucketMetadata);
        }
        return pbBucketMetadataList;
    }

    private static TableMetadata toTableMetaData(PbTableMetadata pbTableMetadata) {
        TableInfo tableInfo =
                TableInfo.of(
                        toTablePath(pbTableMetadata.getTablePath()),
                        pbTableMetadata.getTableId(),
                        pbTableMetadata.getSchemaId(),
                        TableDescriptor.fromJsonBytes(pbTableMetadata.getTableJson()),
                        // For backward capability. When an older Coordinator sends an
                        // UpdateMetadataRequest to a newer TabletServer, the remoteDataDir will be
                        // missing. In this case, setting it to null is acceptable because the
                        // TabletServerMetadataCache does not maintain any remoteDataDir
                        // information.
                        pbTableMetadata.hasRemoteDataDir()
                                ? pbTableMetadata.getRemoteDataDir()
                                : null,
                        pbTableMetadata.getCreatedTime(),
                        pbTableMetadata.getModifiedTime(),
                        // legacy Coordinators predate bucketCountEpoch; read as 0 (never ALTERed)
                        pbTableMetadata.hasBucketCountEpoch()
                                ? pbTableMetadata.getBucketCountEpoch()
                                : 0L);

        List<BucketMetadata> bucketMetadata = new ArrayList<>();
        for (PbBucketMetadata pbBucketMetadata : pbTableMetadata.getBucketMetadatasList()) {
            bucketMetadata.add(toBucketMetadata(pbBucketMetadata));
        }

        List<TableMetadata.IndexMetadata> indexes = new ArrayList<>();
        for (PbIndexMetadata pbIndexMetadata : pbTableMetadata.getIndexMetadatasList()) {
            List<BucketMetadata> indexBuckets = new ArrayList<>();
            for (PbBucketMetadata pbBucketMetadata : pbIndexMetadata.getBucketMetadatasList()) {
                indexBuckets.add(toBucketMetadata(pbBucketMetadata));
            }
            indexes.add(
                    new TableMetadata.IndexMetadata(
                            pbIndexMetadata.getIndexTableId(),
                            pbIndexMetadata.hasIndexName() ? pbIndexMetadata.getIndexName() : null,
                            pbIndexMetadata.hasBucketCount()
                                    ? pbIndexMetadata.getBucketCount()
                                    : null,
                            indexBuckets,
                            pbIndexMetadata.hasDeleted() && pbIndexMetadata.isDeleted()));
        }
        return new TableMetadata(
                tableInfo,
                bucketMetadata,
                pbTableMetadata.hasDeleted() && pbTableMetadata.isDeleted(),
                pbTableMetadata.hasDeletedPartitionIdsBitmap()
                        ? PartitionTombstone.fromBitmapBytes(
                                pbTableMetadata.getDeletedPartitionIdsBitmap())
                        : null,
                indexes);
    }

    private static BucketMetadata toBucketMetadata(PbBucketMetadata pbBucketMetadata) {
        return new BucketMetadata(
                pbBucketMetadata.getBucketId(),
                pbBucketMetadata.hasLeaderId() ? pbBucketMetadata.getLeaderId() : null,
                pbBucketMetadata.hasLeaderEpoch() ? pbBucketMetadata.getLeaderEpoch() : null,
                Arrays.stream(pbBucketMetadata.getReplicaIds())
                        .boxed()
                        .collect(Collectors.toList()),
                Arrays.stream(pbBucketMetadata.getIsrs()).boxed().collect(Collectors.toList()),
                pbBucketMetadata.hasBucketEpoch() ? pbBucketMetadata.getBucketEpoch() : null);
    }

    private static PartitionMetadata toPartitionMetadata(PbPartitionMetadata pbPartitionMetadata) {
        return new PartitionMetadata(
                pbPartitionMetadata.getTableId(),
                pbPartitionMetadata.getPartitionName(),
                pbPartitionMetadata.getPartitionId(),
                pbPartitionMetadata.getBucketMetadatasList().stream()
                        .map(ServerRpcMessageUtils::toBucketMetadata)
                        .collect(Collectors.toList()),
                pbPartitionMetadata.hasBucketCount() ? pbPartitionMetadata.getBucketCount() : null);
    }

    public static NotifyLeaderAndIsrRequest makeNotifyLeaderAndIsrRequest(
            int coordinatorEpoch, Collection<PbNotifyLeaderAndIsrReqForBucket> notifyLeaders) {
        return new NotifyLeaderAndIsrRequest()
                .setCoordinatorEpoch(coordinatorEpoch)
                .addAllNotifyBucketsLeaderReqs(notifyLeaders);
    }

    public static PbNotifyLeaderAndIsrReqForBucket makeNotifyBucketLeaderAndIsr(
            NotifyLeaderAndIsrData notifyLeaderAndIsrData) {
        PbNotifyLeaderAndIsrReqForBucket reqForBucket =
                new PbNotifyLeaderAndIsrReqForBucket()
                        .setLeader(notifyLeaderAndIsrData.getLeader())
                        .setLeaderEpoch(notifyLeaderAndIsrData.getLeaderEpoch())
                        .setBucketEpoch(notifyLeaderAndIsrData.getBucketEpoch())
                        .setStandbyReplicas(notifyLeaderAndIsrData.getStandbyReplicasArray());

        TableBucket tb = notifyLeaderAndIsrData.getTableBucket();
        PbTableBucket pbTableBucket =
                reqForBucket
                        .setTableBucket()
                        .setTableId(tb.getTableId())
                        .setBucketId(tb.getBucket());
        if (tb.getPartitionId() != null) {
            pbTableBucket.setPartitionId(tb.getPartitionId());
        }

        PhysicalTablePath physicalTablePath = notifyLeaderAndIsrData.getPhysicalTablePath();
        reqForBucket
                .setPhysicalTablePath(fromPhysicalTablePath(physicalTablePath))
                .setReplicas(notifyLeaderAndIsrData.getReplicasArray())
                .setIsrs(notifyLeaderAndIsrData.getIsrArray());
        if (notifyLeaderAndIsrData.getBucketCount() != null) {
            reqForBucket.setBucketCount(notifyLeaderAndIsrData.getBucketCount());
        }
        if (notifyLeaderAndIsrData.getBucketCountEpoch() != null) {
            reqForBucket.setBucketCountEpoch(notifyLeaderAndIsrData.getBucketCountEpoch());
        }

        return reqForBucket;
    }

    public static List<NotifyLeaderAndIsrData> getNotifyLeaderAndIsrRequestData(
            NotifyLeaderAndIsrRequest request) {
        List<NotifyLeaderAndIsrData> notifyLeaderAndIsrDataList = new ArrayList<>();
        for (PbNotifyLeaderAndIsrReqForBucket reqForBucket :
                request.getNotifyBucketsLeaderReqsList()) {
            List<Integer> replicas = new ArrayList<>();
            for (int i = 0; i < reqForBucket.getReplicasCount(); i++) {
                replicas.add(reqForBucket.getReplicaAt(i));
            }

            List<Integer> isr = new ArrayList<>();
            for (int i = 0; i < reqForBucket.getIsrsCount(); i++) {
                isr.add(reqForBucket.getIsrAt(i));
            }

            List<Integer> standbyReplicas = new ArrayList<>();
            for (int i = 0; i < reqForBucket.getStandbyReplicasCount(); i++) {
                standbyReplicas.add(reqForBucket.getStandbyReplicaAt(i));
            }

            PbTableBucket pbTableBucket = reqForBucket.getTableBucket();
            notifyLeaderAndIsrDataList.add(
                    new NotifyLeaderAndIsrData(
                            toPhysicalTablePath(reqForBucket.getPhysicalTablePath()),
                            toTableBucket(pbTableBucket),
                            replicas,
                            new LeaderAndIsr(
                                    reqForBucket.getLeader(),
                                    reqForBucket.getLeaderEpoch(),
                                    isr,
                                    standbyReplicas,
                                    request.getCoordinatorEpoch(),
                                    reqForBucket.getBucketEpoch()),
                            reqForBucket.hasBucketCount() ? reqForBucket.getBucketCount() : null,
                            reqForBucket.hasBucketCountEpoch()
                                    ? reqForBucket.getBucketCountEpoch()
                                    : null));
        }
        return notifyLeaderAndIsrDataList;
    }

    public static NotifyLeaderAndIsrResponse makeNotifyLeaderAndIsrResponse(
            List<NotifyLeaderAndIsrResultForBucket> bucketsResult) {
        NotifyLeaderAndIsrResponse notifyLeaderAndIsrResponse = new NotifyLeaderAndIsrResponse();
        List<PbNotifyLeaderAndIsrRespForBucket> respForBuckets = new ArrayList<>();
        for (NotifyLeaderAndIsrResultForBucket bucketResult : bucketsResult) {
            PbNotifyLeaderAndIsrRespForBucket respForBucket =
                    new PbNotifyLeaderAndIsrRespForBucket();
            TableBucket tableBucket = bucketResult.getTableBucket();
            PbTableBucket pbTableBucket =
                    respForBucket
                            .setTableBucket()
                            .setTableId(tableBucket.getTableId())
                            .setBucketId(tableBucket.getBucket());
            if (tableBucket.getPartitionId() != null) {
                pbTableBucket.setPartitionId(tableBucket.getPartitionId());
            }
            if (bucketResult.failed()) {
                respForBucket.setError(bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            }
            respForBuckets.add(respForBucket);
        }
        notifyLeaderAndIsrResponse.addAllNotifyBucketsLeaderResps(respForBuckets);
        return notifyLeaderAndIsrResponse;
    }

    public static List<NotifyLeaderAndIsrResultForBucket> getNotifyLeaderAndIsrResponseData(
            NotifyLeaderAndIsrResponse response) {
        List<NotifyLeaderAndIsrResultForBucket> notifyLeaderAndIsrResultForBuckets =
                new ArrayList<>();
        for (PbNotifyLeaderAndIsrRespForBucket protoNotifyLeaderRespForBucket :
                response.getNotifyBucketsLeaderRespsList()) {
            TableBucket tableBucket =
                    toTableBucket(protoNotifyLeaderRespForBucket.getTableBucket());
            // construct the result for notify bucket leader and isr
            NotifyLeaderAndIsrResultForBucket notifyLeaderAndIsrResultForBucket =
                    protoNotifyLeaderRespForBucket.hasErrorCode()
                            ? new NotifyLeaderAndIsrResultForBucket(
                                    tableBucket,
                                    ApiError.fromErrorMessage(protoNotifyLeaderRespForBucket))
                            : new NotifyLeaderAndIsrResultForBucket(tableBucket);
            notifyLeaderAndIsrResultForBuckets.add(notifyLeaderAndIsrResultForBucket);
        }
        return notifyLeaderAndIsrResultForBuckets;
    }

    /**
     * make stop bucket replica request.
     *
     * @param tableBucket table bucket
     * @param deleteLocal delete local log or kv data
     * @param deleteRemote delete remote log or kv snapshot because of table or partition was
     *     deleted.
     * @param leaderEpoch leader epoch
     * @return stop bucket replica request
     */
    public static PbStopReplicaReqForBucket makeStopBucketReplica(
            TableBucket tableBucket, boolean deleteLocal, boolean deleteRemote, int leaderEpoch) {
        PbStopReplicaReqForBucket stopBucketReplicaRequest = new PbStopReplicaReqForBucket();
        PbTableBucket pbTableBucket =
                stopBucketReplicaRequest
                        .setDelete(deleteLocal)
                        .setDeleteRemote(deleteRemote)
                        .setLeaderEpoch(leaderEpoch)
                        .setTableBucket()
                        .setBucketId(tableBucket.getBucket())
                        .setTableId(tableBucket.getTableId());
        if (tableBucket.getPartitionId() != null) {
            pbTableBucket.setPartitionId(tableBucket.getPartitionId());
        }
        return stopBucketReplicaRequest;
    }

    public static List<StopReplicaData> getStopReplicaData(StopReplicaRequest request) {
        List<StopReplicaData> stopReplicaDataList = new ArrayList<>();
        for (PbStopReplicaReqForBucket reqForBucket : request.getStopReplicasReqsList()) {
            PbTableBucket tableBucket = reqForBucket.getTableBucket();
            // For backward compatibility, if a request does not include the deleteRemote flag, the
            // system treats delete as deleteRemote (i.e., it falls back to remote deletion). This
            // ensures older CoordinatorServer continues to function correctly with newer
            // TabletServers.
            stopReplicaDataList.add(
                    new StopReplicaData(
                            toTableBucket(tableBucket),
                            reqForBucket.isDelete(),
                            reqForBucket.hasDeleteRemote()
                                    ? reqForBucket.isDeleteRemote()
                                    : reqForBucket.isDelete(),
                            request.getCoordinatorEpoch(),
                            reqForBucket.getLeaderEpoch()));
        }

        return stopReplicaDataList;
    }

    public static StopReplicaResponse makeStopReplicaResponse(
            List<StopReplicaResultForBucket> resultForBuckets) {
        StopReplicaResponse stopReplicaResponse = new StopReplicaResponse();
        List<PbStopReplicaRespForBucket> stopReplicaRespForBucketList = new ArrayList<>();
        for (StopReplicaResultForBucket bucketResult : resultForBuckets) {
            PbStopReplicaRespForBucket respForBucket = new PbStopReplicaRespForBucket();
            PbTableBucket pbTableBucket =
                    respForBucket
                            .setTableBucket()
                            .setTableId(bucketResult.getTableId())
                            .setBucketId(bucketResult.getBucketId());
            if (bucketResult.getTableBucket().getPartitionId() != null) {
                pbTableBucket.setPartitionId(bucketResult.getTableBucket().getPartitionId());
            }
            if (bucketResult.failed()) {
                respForBucket.setError(bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            }
            stopReplicaRespForBucketList.add(respForBucket);
        }
        stopReplicaResponse.addAllStopReplicasResps(stopReplicaRespForBucketList);
        return stopReplicaResponse;
    }

    /** Converts produce-log requests while preserving their historical partition context. */
    public static List<ProduceLogDataForBucket> toProduceLogDataForBuckets(
            ProduceLogRequest produceRequest) {
        long tableId = produceRequest.getTableId();
        List<ProduceLogDataForBucket> produceLogData =
                new ArrayList<>(produceRequest.getBucketsReqsCount());
        Map<TableBucket, Set<String>> originalPartitionsByBucket = new HashMap<>();
        boolean historicalWriteRequest = hasHistoricalProduce(produceRequest);
        for (PbProduceLogReqForBucket produceLogReqForBucket :
                produceRequest.getBucketsReqsList()) {
            if (produceLogReqForBucket.hasOriginalPartitionName() != historicalWriteRequest) {
                throw new IllegalArgumentException(
                        "Normal and historical writes cannot be mixed in the same request.");
            }
            ByteBuffer recordBuffer = toByteBuffer(produceLogReqForBucket.getRecordsSlice());
            MemoryLogRecords logRecords = MemoryLogRecords.pointToByteBuffer(recordBuffer);
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            produceLogReqForBucket.hasPartitionId()
                                    ? produceLogReqForBucket.getPartitionId()
                                    : null,
                            produceLogReqForBucket.getBucketId());
            String originalPartitionName =
                    produceLogReqForBucket.hasOriginalPartitionName()
                            ? produceLogReqForBucket.getOriginalPartitionName()
                            : null;
            Set<String> originalPartitions =
                    originalPartitionsByBucket.computeIfAbsent(tb, ignored -> new HashSet<>());
            if (!originalPartitions.add(originalPartitionName)) {
                throw new IllegalArgumentException(
                        "A ProduceLog request contains duplicate table bucket "
                                + tb
                                + " and original partition "
                                + originalPartitionName
                                + '.');
            }
            produceLogData.add(new ProduceLogDataForBucket(tb, logRecords, originalPartitionName));
        }
        return produceLogData;
    }

    public static ProduceLogResponse makeProduceLogResponse(
            Collection<ProduceLogResultForBucket> appendLogResultForBucketList) {
        ProduceLogResponse produceResponse = new ProduceLogResponse();
        List<PbProduceLogRespForBucket> produceLogRespForBucketList = new ArrayList<>();
        for (ProduceLogResultForBucket bucketResult : appendLogResultForBucketList) {
            PbProduceLogRespForBucket producedBucket =
                    new PbProduceLogRespForBucket().setBucketId(bucketResult.getBucketId());
            TableBucket tableBucket = bucketResult.getTableBucket();
            if (tableBucket.getPartitionId() != null) {
                producedBucket.setPartitionId(tableBucket.getPartitionId());
            }
            if (bucketResult.getOriginalPartitionName() != null) {
                producedBucket.setOriginalPartitionName(bucketResult.getOriginalPartitionName());
            }

            if (bucketResult.failed()) {
                producedBucket.setError(
                        bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            } else {
                producedBucket.setBaseOffset(bucketResult.getBaseOffset());
            }
            produceLogRespForBucketList.add(producedBucket);
        }
        produceResponse.addAllBucketsResps(produceLogRespForBucketList);
        return produceResponse;
    }

    public static @Nullable Map<Long, FilterInfo> getTableFilterInfoMap(FetchLogRequest request) {
        Map<Long, FilterInfo> result = null;
        for (PbFetchLogReqForTable tableReq : request.getTablesReqsList()) {
            if (tableReq.hasFilterPredicate()) {
                if (!tableReq.hasFilterSchemaId()) {
                    throw new IllegalArgumentException(
                            "Filter predicate is set but filterSchemaId is missing for table "
                                    + tableReq.getTableId());
                }
                int schemaId = tableReq.getFilterSchemaId();
                if (schemaId < 0) {
                    throw new IllegalArgumentException(
                            "Invalid filterSchemaId ("
                                    + schemaId
                                    + ") for table "
                                    + tableReq.getTableId());
                }
                if (result == null) {
                    result = new HashMap<>();
                }
                result.put(
                        tableReq.getTableId(),
                        new FilterInfo(tableReq.getFilterPredicate(), schemaId));
            }
        }
        return result == null ? null : Collections.unmodifiableMap(result);
    }

    public static Map<TableBucket, FetchReqInfo> getFetchLogData(FetchLogRequest request) {
        // The server consumes the shared fetch budget in request order.
        Map<TableBucket, FetchReqInfo> fetchDataMap = new LinkedHashMap<>();
        for (PbFetchLogReqForTable table : request.getTablesReqsList()) {
            long tableId = table.getTableId();
            boolean pushdown = table.isProjectionPushdownEnabled();
            FetchReaderContext reader = null;
            if (table.hasReaderSchemaId()) {
                if (table.getProjectedFieldsCount() != 0) {
                    throw new InvalidColumnProjectionException(
                            "Cannot combine reader_schema_id with positional projected_fields.");
                }
                int schemaId = table.getReaderSchemaId();
                if (schemaId < 0 || schemaId > Short.MAX_VALUE) {
                    throw new InvalidRequestException("Invalid reader_schema_id " + schemaId);
                }
                int[] fieldIds =
                        table.hasProjection() ? table.getProjection().getProjectedFieldIds() : null;
                reader = new FetchReaderContext(schemaId, fieldIds, pushdown);
            } else if (table.hasProjection()) {
                throw new InvalidColumnProjectionException(
                        "Field ID projection requires reader_schema_id.");
            }
            int[] projectionFields = reader == null && pushdown ? table.getProjectedFields() : null;

            Map<Integer, List<String>> variantFields =
                    table.getVariantFieldProjectionsCount() == 0
                            ? Collections.emptyMap()
                            : new LinkedHashMap<>();
            for (PbVariantFieldProjection hint : table.getVariantFieldProjectionsList()) {
                if (!pushdown
                        || !hint.hasColumnIndex()
                        || hint.getFieldNamesCount() == 0
                        || variantFields.containsKey(hint.getColumnIndex())) {
                    throw new InvalidColumnProjectionException(
                            "Invalid Variant field projection hint.");
                }
                variantFields.put(
                        hint.getColumnIndex(),
                        Collections.unmodifiableList(new ArrayList<>(hint.getFieldNamesList())));
            }
            if (!variantFields.isEmpty()) {
                variantFields = Collections.unmodifiableMap(variantFields);
            }
            for (PbFetchLogReqForBucket bucket : table.getBucketsReqsList()) {
                Long partitionId = bucket.hasPartitionId() ? bucket.getPartitionId() : null;
                fetchDataMap.put(
                        new TableBucket(tableId, partitionId, bucket.getBucketId()),
                        new FetchReqInfo(
                                tableId,
                                bucket.getFetchOffset(),
                                bucket.getMaxFetchBytes(),
                                projectionFields,
                                variantFields,
                                reader));
            }
        }

        return fetchDataMap;
    }

    public static FetchLogResponse makeFetchLogResponse(
            Map<TableBucket, FetchLogResultForBucket> fetchLogResult,
            Map<TableBucket, FetchLogResultForBucket> fetchLogErrors) {
        return makeFetchLogResponse(mergeResponse(fetchLogResult, fetchLogErrors));
    }

    public static FetchLogResponse makeFetchLogResponse(
            Map<TableBucket, FetchLogResultForBucket> fetchLogResult) {
        Map<Long, List<PbFetchLogRespForBucket>> fetchLogRespMap = new HashMap<>();
        for (Map.Entry<TableBucket, FetchLogResultForBucket> entry : fetchLogResult.entrySet()) {
            TableBucket tb = entry.getKey();
            FetchLogResultForBucket bucketResult = entry.getValue();
            PbFetchLogRespForBucket fetchLogRespForBucket =
                    new PbFetchLogRespForBucket().setBucketId(tb.getBucket());
            if (bucketResult.hasFilteredEndOffset()) {
                fetchLogRespForBucket.setFilteredEndOffset(bucketResult.getFilteredEndOffset());
            }
            if (bucketResult.hasMinRetainOffset()) {
                fetchLogRespForBucket.setMinRetainOffset(bucketResult.getMinRetainOffset());
            }
            if (bucketResult.hasAllIndexAckedOffset()) {
                fetchLogRespForBucket.setAllIndexAckedOffset(bucketResult.getAllIndexAckedOffset());
            }
            if (bucketResult.getSyncIndexWatermark() != null) {
                fetchLogRespForBucket.setSyncIndexWatermark(bucketResult.getSyncIndexWatermark());
            }
            if (tb.getPartitionId() != null) {
                fetchLogRespForBucket.setPartitionId(tb.getPartitionId());
            }
            if (bucketResult.failed()) {
                fetchLogRespForBucket.setError(
                        bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            } else {
                fetchLogRespForBucket
                        .setHighWatermark(bucketResult.getHighWatermark())
                        // TODO: set log start offset here if we support log clean.
                        .setLogStartOffset(0L);

                if (bucketResult.fetchFromRemote()) {
                    // set remote log fetch info.
                    RemoteLogFetchInfo rlfInfo = bucketResult.remoteLogFetchInfo();
                    checkNotNull(rlfInfo, "Remote log fetch info is null.");
                    List<PbRemoteLogSegment> remoteLogSegmentList = new ArrayList<>();
                    for (RemoteLogSegment logSegment : rlfInfo.remoteLogSegmentList()) {
                        PbRemoteLogSegment pbRemoteLogSegment =
                                new PbRemoteLogSegment()
                                        .setRemoteLogStartOffset(logSegment.remoteLogStartOffset())
                                        .setRemoteLogSegmentId(
                                                logSegment.remoteLogSegmentId().toString())
                                        .setRemoteLogEndOffset(logSegment.remoteLogEndOffset())
                                        .setSegmentSizeInBytes(logSegment.segmentSizeInBytes())
                                        .setMaxTimestamp(logSegment.maxTimestamp());
                        remoteLogSegmentList.add(pbRemoteLogSegment);
                    }
                    fetchLogRespForBucket
                            .setRemoteLogFetchInfo()
                            .setRemoteLogTabletDir(rlfInfo.remoteLogTabletDir())
                            .addAllRemoteLogSegments(remoteLogSegmentList)
                            .setFirstStartPos(rlfInfo.firstStartPos());
                    if (rlfInfo.partitionName() != null) {
                        fetchLogRespForBucket
                                .setRemoteLogFetchInfo()
                                .setPartitionName(rlfInfo.partitionName());
                    }
                } else {
                    // set records
                    LogRecords records = bucketResult.recordsOrEmpty();
                    if (records instanceof FileLogRecords) {
                        FileChannelChunk chunk = ((FileLogRecords) records).toChunk();
                        // zero-copy optimization for file channel
                        fetchLogRespForBucket.setRecords(
                                chunk.getFileChannel(), chunk.getPosition(), chunk.getSize());
                    } else if (records instanceof MemoryLogRecords) {
                        // this should never happen, but we still support fetch memory log records.
                        if (records == MemoryLogRecords.EMPTY) {
                            fetchLogRespForBucket.setRecords(new byte[0]);
                        } else {
                            MemoryLogRecords logRecords = (MemoryLogRecords) records;
                            fetchLogRespForBucket.setRecords(
                                    logRecords.getMemorySegment(),
                                    logRecords.getPosition(),
                                    logRecords.sizeInBytes());
                        }
                    } else if (records instanceof BytesViewLogRecords) {
                        // zero-copy for project push down.
                        fetchLogRespForBucket.setRecordsBytesView(
                                ((BytesViewLogRecords) records).getBytesView());
                    } else {
                        throw new UnsupportedOperationException(
                                "Not supported log records type: " + records.getClass().getName());
                    }
                }
            }
            if (fetchLogRespMap.containsKey(tb.getTableId())) {
                fetchLogRespMap.get(tb.getTableId()).add(fetchLogRespForBucket);
            } else {
                List<PbFetchLogRespForBucket> fetchLogRespForBuckets = new ArrayList<>();
                fetchLogRespForBuckets.add(fetchLogRespForBucket);
                fetchLogRespMap.put(tb.getTableId(), fetchLogRespForBuckets);
            }
        }

        List<PbFetchLogRespForTable> fetchLogRespForTables = new ArrayList<>();
        for (Map.Entry<Long, List<PbFetchLogRespForBucket>> entry : fetchLogRespMap.entrySet()) {
            PbFetchLogRespForTable fetchLogRespForTable = new PbFetchLogRespForTable();
            fetchLogRespForTable.setTableId(entry.getKey());
            fetchLogRespForTable.addAllBucketsResps(entry.getValue());
            fetchLogRespForTables.add(fetchLogRespForTable);
        }

        FetchLogResponse fetchLogResponse = new FetchLogResponse();
        fetchLogResponse.addAllTablesResps(fetchLogRespForTables);
        return fetchLogResponse;
    }

    /** Decodes the last offset and metadata supplied for each bucket. */
    public static Map<TableBucket, ConsumerOffsetAndMetadata> decodeCommitConsumerOffsetsRequest(
            CommitConsumerOffsetsRequest request) {
        Map<TableBucket, ConsumerOffsetAndMetadata> offsets = new HashMap<>();
        for (PbCommitConsumerOffsetsRequestTable table : request.getTablesList()) {
            for (PbCommitConsumerOffsetsRequestBucket bucket : table.getBucketsList()) {
                Long partitionId = bucket.hasPartitionId() ? bucket.getPartitionId() : null;
                validateOffsetPartitionId(partitionId);
                TableBucket tableBucket =
                        new TableBucket(table.getTableId(), partitionId, bucket.getBucketId());
                offsets.put(
                        tableBucket,
                        new ConsumerOffsetAndMetadata(
                                bucket.getOffset(),
                                bucket.hasMetadata() ? bucket.getMetadata() : null));
            }
        }
        for (Map.Entry<TableBucket, ConsumerOffsetAndMetadata> entry : offsets.entrySet()) {
            if (entry.getValue().getOffset() < 0) {
                throw new InvalidRequestException(
                        "Consumer offset for "
                                + entry.getKey()
                                + " must not be negative: "
                                + entry.getValue().getOffset());
            }
        }
        return offsets;
    }

    /** Decodes the requested table buckets; returns {@code null} for an all-offsets request. */
    @VisibleForTesting
    public static List<TableBucket> decodeGetConsumerOffsetsRequest(
            GetConsumerOffsetsRequest request) {
        boolean allOffsets = request.hasAllOffsets() && request.isAllOffsets();
        if (allOffsets && !request.getTablesList().isEmpty()) {
            throw new InvalidRequestException(
                    "GetConsumerOffsets request cannot specify both all_offsets and buckets");
        }
        if (allOffsets) {
            return null;
        }

        List<TableBucket> requestedBuckets = new ArrayList<>();
        Set<TableBucket> seenBuckets = new HashSet<>();
        for (PbGetConsumerOffsetsRequestTable table : request.getTablesList()) {
            for (PbGetConsumerOffsetsRequestBucket bucket : table.getBucketsList()) {
                Long partitionId = bucket.hasPartitionId() ? bucket.getPartitionId() : null;
                validateOffsetPartitionId(partitionId);
                TableBucket tableBucket =
                        new TableBucket(table.getTableId(), partitionId, bucket.getBucketId());
                if (!seenBuckets.add(tableBucket)) {
                    throw new InvalidRequestException(
                            "Duplicate table bucket in GetConsumerOffsets request: " + tableBucket);
                }
                requestedBuckets.add(tableBucket);
            }
        }
        return requestedBuckets;
    }

    /** Builds a response grouped by table ID from decoded consumer offsets. */
    @VisibleForTesting
    public static GetConsumerOffsetsResponse makeGetConsumerOffsetsResponse(
            Map<TableBucket, ConsumerOffsetAndMetadata> offsets) {
        Map<Long, List<PbGetConsumerOffsetsResponseBucket>> bucketsByTable = new HashMap<>();
        offsets.forEach(
                (tableBucket, offsetAndMetadata) -> {
                    PbGetConsumerOffsetsResponseBucket bucket =
                            new PbGetConsumerOffsetsResponseBucket()
                                    .setBucketId(tableBucket.getBucket());
                    if (tableBucket.getPartitionId() != null) {
                        bucket.setPartitionId(tableBucket.getPartitionId());
                    }
                    if (offsetAndMetadata != null) {
                        bucket.setOffset(offsetAndMetadata.getOffset());
                        BinaryString metadata = offsetAndMetadata.getMetadata();
                        if (metadata != null) {
                            bucket.setMetadata(metadata.toString());
                        }
                    }
                    bucketsByTable
                            .computeIfAbsent(tableBucket.getTableId(), ignored -> new ArrayList<>())
                            .add(bucket);
                });

        GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
        bucketsByTable.forEach(
                (tableId, buckets) ->
                        response.addAllTables(
                                Collections.singletonList(
                                        new PbGetConsumerOffsetsResponseTable()
                                                .setTableId(tableId)
                                                .addAllBuckets(buckets))));
        return response;
    }

    /** Extracts one source window per target index bucket. */
    public static List<PutIndexDataForBucket> toPutIndexDataForBuckets(PutIndexRequest request) {
        Set<Integer> buckets = new HashSet<>();
        List<PutIndexDataForBucket> entries = new ArrayList<>(request.getBucketsReqsCount());
        for (PbPutIndexReqForBucket bucket : request.getBucketsReqsList()) {
            int indexBucketId = bucket.getIndexBucketId();
            if (!buckets.add(indexBucketId)) {
                throw new InvalidRequestException("Duplicate index bucket: " + indexBucketId);
            }
            ByteBuffer recordsBuffer = toByteBuffer(bucket.getRecordsSlice());
            if (recordsBuffer.remaining() < DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE) {
                throw new InvalidRequestException(
                        "PutIndex records batch is shorter than the header size.");
            }
            entries.add(
                    new PutIndexDataForBucket(
                            new TableBucket(request.getIndexTableId(), indexBucketId),
                            request.getMainTableId(),
                            bucket.hasSourcePartitionId() ? bucket.getSourcePartitionId() : null,
                            bucket.getSourceBucketId(),
                            bucket.getWindowEndOffset(),
                            DefaultKvRecordBatch.pointToByteBuffer(recordsBuffer.slice())));
        }
        return entries;
    }

    /**
     * Converts put-KV bucket requests while preserving their historical partition context.
     *
     * <p>The returned original partition name is null for normal writes. Normal and historical
     * writes cannot be mixed in one request. Historical target and partition eligibility are
     * validated by the historical write path.
     */
    public static List<PutKvDataForBucket> toPutKvDataForBuckets(PutKvRequest putKvRequest) {
        long tableId = putKvRequest.getTableId();
        List<PutKvDataForBucket> putKvData = new ArrayList<>(putKvRequest.getBucketsReqsCount());
        Map<TableBucket, Set<String>> originalPartitionsByBucket = new HashMap<>();
        boolean historicalWriteRequest =
                putKvRequest.getBucketsReqsCount() > 0
                        && putKvRequest.getBucketsReqAt(0).hasOriginalPartitionName();
        for (PbPutKvReqForBucket putKvReqForBucket : putKvRequest.getBucketsReqsList()) {
            if (putKvReqForBucket.hasOriginalPartitionName() != historicalWriteRequest) {
                throw new IllegalArgumentException(
                        "Normal and historical writes cannot be mixed in the same request.");
            }
            ByteBuffer recordsBuffer = toByteBuffer(putKvReqForBucket.getRecordsSlice());
            DefaultKvRecordBatch kvRecords = DefaultKvRecordBatch.pointToByteBuffer(recordsBuffer);
            TableBucket tableBucket =
                    new TableBucket(
                            tableId,
                            putKvReqForBucket.hasPartitionId()
                                    ? putKvReqForBucket.getPartitionId()
                                    : null,
                            putKvReqForBucket.getBucketId());
            String originalPartitionName =
                    putKvReqForBucket.hasOriginalPartitionName()
                            ? putKvReqForBucket.getOriginalPartitionName()
                            : null;
            Set<String> originalPartitions =
                    originalPartitionsByBucket.computeIfAbsent(
                            tableBucket, ignored -> new HashSet<>());
            if (!originalPartitions.add(originalPartitionName)) {
                throw new IllegalArgumentException(
                        "A PutKv request contains duplicate table bucket "
                                + tableBucket
                                + " and original partition "
                                + originalPartitionName
                                + '.');
            }
            putKvData.add(new PutKvDataForBucket(tableBucket, kvRecords, originalPartitionName));
        }
        return putKvData;
    }

    public static Map<TableBucket, List<byte[]>> toLookupData(LookupRequest lookupRequest) {
        long tableId = lookupRequest.getTableId();
        Map<TableBucket, List<byte[]>> lookupEntryData = new HashMap<>();
        for (PbLookupReqForBucket lookupReqForBucket : lookupRequest.getBucketsReqsList()) {
            if (lookupReqForBucket.hasOriginalPartitionName()) {
                throw new IllegalArgumentException(
                        "Normal and historical lookups cannot be mixed in the same request.");
            }
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            lookupReqForBucket.hasPartitionId()
                                    ? lookupReqForBucket.getPartitionId()
                                    : null,
                            lookupReqForBucket.getBucketId());
            List<byte[]> keys = new ArrayList<>(lookupReqForBucket.getKeysCount());
            for (int i = 0; i < lookupReqForBucket.getKeysCount(); i++) {
                keys.add(lookupReqForBucket.getKeyAt(i));
            }
            lookupEntryData.put(tb, keys);
        }
        return lookupEntryData;
    }

    /**
     * Converts lookup bucket requests for historical partition lookup.
     *
     * <p>Unlike normal lookup data, historical lookup must keep the original partition name carried
     * by each bucket request. The name is later used to resolve the original partition in lake
     * storage, while the {@link TableBucket} points to the historical system partition.
     */
    public static List<LookupDataForBucket> toHistoricalLookupData(LookupRequest lookupRequest) {
        long tableId = lookupRequest.getTableId();
        List<LookupDataForBucket> lookupEntryData =
                new ArrayList<>(lookupRequest.getBucketsReqsCount());
        for (PbLookupReqForBucket lookupReqForBucket : lookupRequest.getBucketsReqsList()) {
            if (!lookupReqForBucket.hasOriginalPartitionName()) {
                throw new IllegalArgumentException(
                        "Normal and historical lookups cannot be mixed in the same request.");
            }
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            lookupReqForBucket.hasPartitionId()
                                    ? lookupReqForBucket.getPartitionId()
                                    : null,
                            lookupReqForBucket.getBucketId());
            List<byte[]> keys = new ArrayList<>(lookupReqForBucket.getKeysCount());
            for (int i = 0; i < lookupReqForBucket.getKeysCount(); i++) {
                keys.add(lookupReqForBucket.getKeyAt(i));
            }
            lookupEntryData.add(
                    new LookupDataForBucket(
                            tb, keys, lookupReqForBucket.getOriginalPartitionName()));
        }
        return lookupEntryData;
    }

    public static Map<TableBucket, List<byte[]>> toPrefixLookupData(
            PrefixLookupRequest prefixLookupRequest) {
        long tableId = prefixLookupRequest.getTableId();
        Map<TableBucket, List<byte[]>> lookupEntryData = new HashMap<>();
        for (PbPrefixLookupReqForBucket lookupReqForBucket :
                prefixLookupRequest.getBucketsReqsList()) {
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            lookupReqForBucket.hasPartitionId()
                                    ? lookupReqForBucket.getPartitionId()
                                    : null,
                            lookupReqForBucket.getBucketId());
            List<byte[]> keys = new ArrayList<>(lookupReqForBucket.getKeysCount());
            for (int i = 0; i < lookupReqForBucket.getKeysCount(); i++) {
                keys.add(lookupReqForBucket.getKeyAt(i));
            }
            lookupEntryData.put(tb, keys);
        }
        return lookupEntryData;
    }

    public static @Nullable int[] getTargetColumns(PutKvRequest putKvRequest) {
        int[] targetColumns = putKvRequest.getTargetColumns();
        return targetColumns.length == 0 ? null : targetColumns;
    }

    /** Builds the discovery response with the owner's advertised endpoint. */
    public static FindConsumerGroupOwnerResponse makeFindConsumerGroupOwnerResponse(
            ServerNode owner) {
        return new FindConsumerGroupOwnerResponse()
                .setOwner(
                        new PbServerNode()
                                .setNodeId(owner.id())
                                .setHost(owner.host())
                                .setPort(owner.port()));
    }

    /** Groups the per-bucket offset commit results by table. */
    public static CommitConsumerOffsetsResponse makeCommitConsumerOffsetsResponse(
            Map<TableBucket, Errors> results) {
        CommitConsumerOffsetsResponse response = new CommitConsumerOffsetsResponse();
        Map<Long, PbCommitConsumerOffsetsResponseTable> tablesById = new HashMap<>();
        results.forEach(
                (tableBucket, error) -> {
                    PbCommitConsumerOffsetsResponseTable table =
                            tablesById.computeIfAbsent(
                                    tableBucket.getTableId(),
                                    tableId -> response.addTable().setTableId(tableId));
                    PbCommitConsumerOffsetsResponseBucket bucket =
                            table.addBucket().setBucketId(tableBucket.getBucket());
                    if (tableBucket.getPartitionId() != null) {
                        bucket.setPartitionId(tableBucket.getPartitionId());
                    }
                    if (error != Errors.NONE) {
                        bucket.setErrorCode(error.code());
                        if (error.message() != null) {
                            bucket.setErrorMessage(error.message());
                        }
                    }
                });
        return response;
    }

    /** Decodes the buckets whose committed offsets should be deleted. */
    public static List<TableBucket> decodeDeleteConsumerOffsetsRequest(
            DeleteConsumerOffsetsRequest request) {
        List<TableBucket> requestedBuckets = new ArrayList<>();
        Set<TableBucket> seenBuckets = new HashSet<>();
        for (PbDeleteConsumerOffsetsRequestTable table : request.getTablesList()) {
            for (PbDeleteConsumerOffsetsRequestBucket bucket : table.getBucketsList()) {
                Long partitionId = bucket.hasPartitionId() ? bucket.getPartitionId() : null;
                validateOffsetPartitionId(partitionId);
                TableBucket tableBucket =
                        new TableBucket(table.getTableId(), partitionId, bucket.getBucketId());
                if (!seenBuckets.add(tableBucket)) {
                    throw new InvalidRequestException(
                            "Duplicate table bucket in DeleteConsumerOffsets request: "
                                    + tableBucket);
                }
                requestedBuckets.add(tableBucket);
            }
        }
        return requestedBuckets;
    }

    private static void validateOffsetPartitionId(Long partitionId) {
        if (partitionId != null && partitionId == NON_PARTITIONED_PARTITION_ID) {
            throw new InvalidPartitionException(
                    "partition_id="
                            + NON_PARTITIONED_PARTITION_ID
                            + " is reserved for internal offset storage; "
                            + "omit partition_id for non-partitioned tables.");
        }
    }

    /** Builds the list-groups response. */
    public static ListConsumerGroupsResponse makeListConsumerGroupsResponse(List<String> groupIds) {
        ListConsumerGroupsResponse response = new ListConsumerGroupsResponse();
        List<PbListedGroup> groups = new ArrayList<>();
        for (String groupId : groupIds) {
            groups.add(new PbListedGroup().setGroupId(groupId));
        }
        response.addAllGroups(groups);
        return response;
    }

    /** Builds the per-group delete-groups response. */
    public static DeleteConsumerGroupsResponse makeDeleteConsumerGroupsResponse(
            Map<String, Errors> results) {
        DeleteConsumerGroupsResponse response = new DeleteConsumerGroupsResponse();
        List<PbDeletedGroup> groups = new ArrayList<>();
        results.forEach(
                (groupId, error) -> {
                    PbDeletedGroup group = new PbDeletedGroup().setGroupId(groupId);
                    if (error != Errors.NONE) {
                        group.setErrorCode(error.code());
                        if (error.message() != null) {
                            group.setErrorMessage(error.message());
                        }
                    }
                    groups.add(group);
                });
        response.addAllGroups(groups);
        return response;
    }

    /** Builds the delete-offsets response. */
    public static DeleteConsumerOffsetsResponse makeDeleteConsumerOffsetsResponse(
            Map<TableBucket, Errors> bucketErrors) {
        Map<Long, List<PbDeleteConsumerOffsetsResponseBucket>> bucketsByTable = new HashMap<>();
        bucketErrors.forEach(
                (tableBucket, error) -> {
                    PbDeleteConsumerOffsetsResponseBucket bucket =
                            new PbDeleteConsumerOffsetsResponseBucket()
                                    .setBucketId(tableBucket.getBucket());
                    if (tableBucket.getPartitionId() != null) {
                        bucket.setPartitionId(tableBucket.getPartitionId());
                    }
                    if (error != Errors.NONE) {
                        bucket.setErrorCode(error.code());
                        if (error.message() != null) {
                            bucket.setErrorMessage(error.message());
                        }
                    }
                    bucketsByTable
                            .computeIfAbsent(tableBucket.getTableId(), ignored -> new ArrayList<>())
                            .add(bucket);
                });

        DeleteConsumerOffsetsResponse response = new DeleteConsumerOffsetsResponse();
        bucketsByTable.forEach(
                (tableId, buckets) ->
                        response.addAllTables(
                                Collections.singletonList(
                                        new PbDeleteConsumerOffsetsResponseTable()
                                                .setTableId(tableId)
                                                .addAllBuckets(buckets))));
        return response;
    }

    /** Returns the application status of each target bucket. */
    public static PutIndexResponse makePutIndexResponse(
            Collection<PutIndexResultForBucket> results) {
        PutIndexResponse response = new PutIndexResponse();
        for (PutIndexResultForBucket result : results) {
            PbPutIndexRespForBucket bucket =
                    response.addBucketsResp().setIndexBucketId(result.getBucketId());
            if (result.failed()) {
                bucket.setError(result.getErrorCode(), result.getErrorMessage());
            }
        }
        return response;
    }

    public static PutKvResponse makePutKvResponse(Collection<PutKvResultForBucket> kvPutResult) {
        PutKvResponse putKvResponse = new PutKvResponse();
        List<PbPutKvRespForBucket> putKvRespForBucketList = new ArrayList<>();
        for (PutKvResultForBucket bucketResult : kvPutResult) {
            PbPutKvRespForBucket putKvBucket =
                    new PbPutKvRespForBucket().setBucketId(bucketResult.getBucketId());
            TableBucket tableBucket = bucketResult.getTableBucket();
            if (tableBucket.getPartitionId() != null) {
                putKvBucket.setPartitionId(tableBucket.getPartitionId());
            }
            if (bucketResult.getOriginalPartitionName() != null) {
                putKvBucket.setOriginalPartitionName(bucketResult.getOriginalPartitionName());
            }

            if (bucketResult.failed()) {
                putKvBucket.setError(bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            } else {
                // set log end offset for successful writes
                // this is used for exactly-once semantics to track checkpoint offsets
                long logEndOffset = bucketResult.getWriteLogEndOffset();
                if (logEndOffset >= 0) {
                    putKvBucket.setLogEndOffset(logEndOffset);
                }
                // Backpressure signal: only piggyback when there is actual pressure
                // (i.e. L0 has crossed the Fluss-side proactive threshold).
                float pressure = bucketResult.getPressure();
                if (pressure > 0f) {
                    putKvBucket.setPressure(pressure);
                }
            }
            putKvRespForBucketList.add(putKvBucket);
        }
        putKvResponse.addAllBucketsResps(putKvRespForBucketList);
        return putKvResponse;
    }

    public static LimitScanResponse makeLimitScanResponse(LimitScanResultForBucket bucketResult) {
        LimitScanResponse limitScanResponse = new LimitScanResponse();

        if (bucketResult.failed()) {
            limitScanResponse.setError(bucketResult.getErrorCode(), bucketResult.getErrorMessage());
        } else {

            Boolean isLogTable = bucketResult.isLogTable();
            if (isLogTable != null) {
                limitScanResponse.setIsLogTable(isLogTable);
            }

            DefaultValueRecordBatch valueRecords = bucketResult.getValues();
            if (valueRecords != null) {
                limitScanResponse.setRecords(
                        valueRecords.getSegment(),
                        valueRecords.getPosition(),
                        valueRecords.sizeInBytes());
            }

            LogRecords logRecords = bucketResult.getRecords();
            if (logRecords != null) {
                // TODO: code below is duplicated with FetchLogResponse, we should refactor it.
                if (logRecords instanceof FileLogRecords) {
                    FileChannelChunk chunk = ((FileLogRecords) logRecords).toChunk();
                    // zero-copy optimization for file channel
                    limitScanResponse.setRecords(
                            chunk.getFileChannel(), chunk.getPosition(), chunk.getSize());
                } else if (logRecords instanceof MemoryLogRecords) {
                    // this should never happen, but we still support fetch memory log records.
                    if (logRecords == MemoryLogRecords.EMPTY) {
                        limitScanResponse.setRecords(new byte[0]);
                    } else {
                        MemoryLogRecords records = (MemoryLogRecords) logRecords;
                        limitScanResponse.setRecords(
                                records.getMemorySegment(),
                                records.getPosition(),
                                records.sizeInBytes());
                    }
                } else if (logRecords instanceof BytesViewLogRecords) {
                    // zero-copy for project push down.
                    limitScanResponse.setRecordsBytesView(
                            ((BytesViewLogRecords) logRecords).getBytesView());
                } else {
                    throw new UnsupportedOperationException(
                            "Not supported log records type: " + logRecords.getClass().getName());
                }
            }
        }

        return limitScanResponse;
    }

    public static LookupResponse makeLookupResponse(
            Map<TableBucket, LookupResultForBucket> lookupResult,
            Map<TableBucket, LookupResultForBucket> lookupError) {
        return makeLookupResponse(mergeResponse(lookupResult, lookupError));
    }

    public static LookupResponse makeLookupResponse(
            Map<TableBucket, LookupResultForBucket> lookupResult) {
        return makeLookupResponse(lookupResult.values());
    }

    /**
     * Creates a lookup response from results that may contain the same table bucket for different
     * original partitions.
     */
    public static LookupResponse makeLookupResponse(
            Collection<LookupResultForBucket> lookupResults) {
        LookupResponse lookupResponse = new LookupResponse();
        for (LookupResultForBucket bucketResult : lookupResults) {
            TableBucket tb = bucketResult.getTableBucket();
            PbLookupRespForBucket lookupRespForBucket = lookupResponse.addBucketsResp();
            lookupRespForBucket.setBucketId(tb.getBucket());
            if (tb.getPartitionId() != null) {
                lookupRespForBucket.setPartitionId(tb.getPartitionId());
            }
            if (bucketResult.originalPartitionName() != null) {
                lookupRespForBucket.setOriginalPartitionName(bucketResult.originalPartitionName());
            }
            if (bucketResult.failed()) {
                lookupRespForBucket.setError(
                        bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            } else {
                List<ByteArraySlice> values = bucketResult.lookupValues();
                for (ByteArraySlice value : values) {
                    PbValue pbValue = lookupRespForBucket.addValue();
                    if (value != null) {
                        pbValue.setValues(value.array(), value.offset(), value.length());
                    }
                }
            }
        }
        return lookupResponse;
    }

    public static PrefixLookupResponse makePrefixLookupResponse(
            Map<TableBucket, PrefixLookupResultForBucket> prefixLookupResult,
            Map<TableBucket, PrefixLookupResultForBucket> prefixLookupErrors) {
        return makePrefixLookupResponse(mergeResponse(prefixLookupResult, prefixLookupErrors));
    }

    public static PrefixLookupResponse makePrefixLookupResponse(
            Map<TableBucket, PrefixLookupResultForBucket> prefixLookupResult) {
        PrefixLookupResponse prefixLookupResponse = new PrefixLookupResponse();
        List<PbPrefixLookupRespForBucket> resultForAll = new ArrayList<>();
        for (Map.Entry<TableBucket, PrefixLookupResultForBucket> entry :
                prefixLookupResult.entrySet()) {
            PbPrefixLookupRespForBucket respForBucket = new PbPrefixLookupRespForBucket();
            TableBucket tb = entry.getKey();
            respForBucket.setBucketId(tb.getBucket());
            if (tb.getPartitionId() != null) {
                respForBucket.setPartitionId(tb.getPartitionId());
            }

            PrefixLookupResultForBucket bucketResult = entry.getValue();
            if (bucketResult.failed()) {
                respForBucket.setError(bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            } else {
                List<PbValueList> keyResultList = new ArrayList<>();
                for (List<ByteArraySlice> res : bucketResult.prefixLookupValues()) {
                    PbValueList pbValueList = new PbValueList();
                    for (ByteArraySlice value : res) {
                        pbValueList.addValue(value.array(), value.offset(), value.length());
                    }
                    keyResultList.add(pbValueList);
                }
                respForBucket.addAllValueLists(keyResultList);
            }
            resultForAll.add(respForBucket);
        }
        prefixLookupResponse.addAllBucketsResps(resultForAll);
        return prefixLookupResponse;
    }

    public static AdjustIsrRequest makeAdjustIsrRequest(
            int serverId, Map<TableBucket, LeaderAndIsr> leaderAndIsrMap) {
        // group by table id.
        Map<Long, List<PbAdjustIsrReqForBucket>> reqForBucketByTableId = new HashMap<>();
        leaderAndIsrMap.forEach(
                ((tb, leaderAndIsr) -> {
                    PbAdjustIsrReqForBucket reqForBucket =
                            new PbAdjustIsrReqForBucket()
                                    .setBucketId(tb.getBucket())
                                    .setBucketEpoch(leaderAndIsr.bucketEpoch())
                                    .setCoordinatorEpoch(leaderAndIsr.coordinatorEpoch())
                                    .setLeaderEpoch(leaderAndIsr.leaderEpoch());
                    if (tb.getPartitionId() != null) {
                        reqForBucket.setPartitionId(tb.getPartitionId());
                    }
                    leaderAndIsr.isr().forEach(reqForBucket::addNewIsr);
                    leaderAndIsr.standbyReplicas().forEach(reqForBucket::addStandbyReplica);
                    if (reqForBucketByTableId.containsKey(tb.getTableId())) {
                        reqForBucketByTableId.get(tb.getTableId()).add(reqForBucket);
                    } else {
                        List<PbAdjustIsrReqForBucket> list = new ArrayList<>();
                        list.add(reqForBucket);
                        reqForBucketByTableId.put(tb.getTableId(), list);
                    }
                }));

        // make request.
        AdjustIsrRequest adjustIsrRequest = new AdjustIsrRequest().setServerId(serverId);
        List<PbAdjustIsrReqForTable> tablesReqs = new ArrayList<>();
        for (Map.Entry<Long, List<PbAdjustIsrReqForBucket>> entry :
                reqForBucketByTableId.entrySet()) {
            PbAdjustIsrReqForTable reqForTable =
                    new PbAdjustIsrReqForTable().setTableId(entry.getKey());
            reqForTable.addAllBucketsReqs(entry.getValue());
            tablesReqs.add(reqForTable);
        }
        adjustIsrRequest.addAllTablesReqs(tablesReqs);
        return adjustIsrRequest;
    }

    public static Map<TableBucket, LeaderAndIsr> getAdjustIsrData(AdjustIsrRequest request) {
        int leaderId = request.getServerId();
        Map<TableBucket, LeaderAndIsr> leaderAndIsrMap = new HashMap<>();
        for (PbAdjustIsrReqForTable reqForTable : request.getTablesReqsList()) {
            long tableId = reqForTable.getTableId();
            List<PbAdjustIsrReqForBucket> bucketsReqsList = reqForTable.getBucketsReqsList();
            for (PbAdjustIsrReqForBucket reqForBucket : bucketsReqsList) {
                TableBucket tb =
                        new TableBucket(
                                tableId,
                                reqForBucket.hasPartitionId()
                                        ? reqForBucket.getPartitionId()
                                        : null,
                                reqForBucket.getBucketId());
                List<Integer> newIsr = new ArrayList<>();
                for (int i = 0; i < reqForBucket.getNewIsrsCount(); i++) {
                    newIsr.add(reqForBucket.getNewIsrAt(i));
                }
                List<Integer> standbyReplicas = new ArrayList<>();
                for (int i = 0; i < reqForBucket.getStandbyReplicasCount(); i++) {
                    standbyReplicas.add(reqForBucket.getStandbyReplicaAt(i));
                }

                leaderAndIsrMap.put(
                        tb,
                        new LeaderAndIsr(
                                leaderId,
                                reqForBucket.getLeaderEpoch(),
                                newIsr,
                                standbyReplicas,
                                reqForBucket.getCoordinatorEpoch(),
                                reqForBucket.getBucketEpoch()));
            }
        }
        return leaderAndIsrMap;
    }

    public static AdjustIsrResponse makeAdjustIsrResponse(
            List<AdjustIsrResultForBucket> resultForBuckets) {
        Map<Long, List<PbAdjustIsrRespForBucket>> respMap = new HashMap<>();
        for (AdjustIsrResultForBucket bucketResult : resultForBuckets) {
            TableBucket tb = bucketResult.getTableBucket();
            PbAdjustIsrRespForBucket respForBucket =
                    new PbAdjustIsrRespForBucket().setBucketId(tb.getBucket());
            if (tb.getPartitionId() != null) {
                respForBucket.setPartitionId(tb.getPartitionId());
            }
            if (bucketResult.failed()) {
                respForBucket.setError(bucketResult.getErrorCode(), bucketResult.getErrorMessage());
            } else {
                LeaderAndIsr leaderAndIsr = bucketResult.leaderAndIsr();
                respForBucket
                        .setLeaderId(leaderAndIsr.leader())
                        .setLeaderEpoch(leaderAndIsr.leaderEpoch())
                        .setCoordinatorEpoch(leaderAndIsr.coordinatorEpoch())
                        .setBucketEpoch(leaderAndIsr.bucketEpoch())
                        .setIsrs(leaderAndIsr.isrArray())
                        .setStandbyReplicas(leaderAndIsr.standbyReplicasArray());
            }

            if (respMap.containsKey(tb.getTableId())) {
                respMap.get(tb.getTableId()).add(respForBucket);
            } else {
                List<PbAdjustIsrRespForBucket> list = new ArrayList<>();
                list.add(respForBucket);
                respMap.put(tb.getTableId(), list);
            }
        }

        AdjustIsrResponse adjustIsrResponse = new AdjustIsrResponse();
        List<PbAdjustIsrRespForTable> respForTables = new ArrayList<>();
        for (Map.Entry<Long, List<PbAdjustIsrRespForBucket>> entry : respMap.entrySet()) {
            PbAdjustIsrRespForTable respForTable = new PbAdjustIsrRespForTable();
            respForTable.setTableId(entry.getKey());
            respForTable.addAllBucketsResps(entry.getValue());
            respForTables.add(respForTable);
        }
        adjustIsrResponse.addAllTablesResps(respForTables);
        return adjustIsrResponse;
    }

    public static Map<TableBucket, AdjustIsrResultForBucket> getAdjustIsrResponseData(
            AdjustIsrResponse response) {
        Map<TableBucket, AdjustIsrResultForBucket> adjustIsrResult = new HashMap<>();
        for (PbAdjustIsrRespForTable respForTable : response.getTablesRespsList()) {
            long tableId = respForTable.getTableId();
            for (PbAdjustIsrRespForBucket respForBucket : respForTable.getBucketsRespsList()) {
                TableBucket tb =
                        new TableBucket(
                                tableId,
                                respForBucket.hasPartitionId()
                                        ? respForBucket.getPartitionId()
                                        : null,
                                respForBucket.getBucketId());
                if (respForBucket.hasErrorCode()) {
                    adjustIsrResult.put(
                            tb,
                            new AdjustIsrResultForBucket(
                                    tb, ApiError.fromErrorMessage(respForBucket)));
                    continue;
                }

                List<Integer> isr = new ArrayList<>();
                for (int i = 0; i < respForBucket.getIsrsCount(); i++) {
                    isr.add(respForBucket.getIsrAt(i));
                }
                List<Integer> standbyReplicas = new ArrayList<>();
                for (int i = 0; i < respForBucket.getStandbyReplicasCount(); i++) {
                    standbyReplicas.add(respForBucket.getStandbyReplicaAt(i));
                }
                adjustIsrResult.put(
                        tb,
                        new AdjustIsrResultForBucket(
                                tb,
                                new LeaderAndIsr(
                                        respForBucket.getLeaderId(),
                                        respForBucket.getLeaderEpoch(),
                                        isr,
                                        standbyReplicas,
                                        respForBucket.getCoordinatorEpoch(),
                                        respForBucket.getBucketEpoch())));
            }
        }
        return adjustIsrResult;
    }

    public static Set<TableBucket> getListOffsetsData(ListOffsetsRequest request) {
        Set<TableBucket> tableBuckets = new HashSet<>();
        long tableId = request.getTableId();
        Long partitionId = request.hasPartitionId() ? request.getPartitionId() : null;
        for (int i = 0; i < request.getBucketIdsCount(); i++) {
            tableBuckets.add(new TableBucket(tableId, partitionId, request.getBucketIdAt(i)));
        }
        return tableBuckets;
    }

    public static ListOffsetsResponse makeListOffsetsResponse(
            List<ListOffsetsResultForBucket> results) {
        ListOffsetsResponse listOffsetsResponse = new ListOffsetsResponse();
        List<PbListOffsetsRespForBucket> respForBucketList = new ArrayList<>();
        for (ListOffsetsResultForBucket result : results) {
            PbListOffsetsRespForBucket respForBucket =
                    new PbListOffsetsRespForBucket().setBucketId(result.getBucketId());
            if (result.failed()) {
                respForBucket.setError(result.getErrorCode(), result.getErrorMessage());
            } else {
                respForBucket.setOffset(result.getOffset());
            }
            respForBucketList.add(respForBucket);
        }
        listOffsetsResponse.addAllBucketsResps(respForBucketList);
        return listOffsetsResponse;
    }

    public static ListOffsetsRequest makeListOffsetsRequest(
            int followerServerId,
            int offsetType,
            long tableId,
            @Nullable Long partitionId,
            int bucketId) {
        ListOffsetsRequest listOffsetsRequest = new ListOffsetsRequest();
        listOffsetsRequest
                .setFollowerServerId(followerServerId)
                .setOffsetType(offsetType)
                .setTableId(tableId)
                .setBucketIds(new int[] {bucketId});
        if (partitionId != null) {
            listOffsetsRequest.setPartitionId(partitionId);
        }
        return listOffsetsRequest;
    }

    /** Creates a commit with the recovery identity captured by the original KV context. */
    public static CommitKvSnapshotRequest makeCommitKvSnapshotRequest(
            CompletedSnapshot completedSnapshot,
            int coordinatorEpoch,
            int bucketLeaderEpoch,
            @Nullable Long previousRecoverySnapshotId) {
        CommitKvSnapshotRequest request = new CommitKvSnapshotRequest();
        byte[] completedSnapshotBytes = CompletedSnapshotJsonSerde.toJson(completedSnapshot);
        request.setCompletedSnapshot(completedSnapshotBytes)
                .setCoordinatorEpoch(coordinatorEpoch)
                .setBucketLeaderEpoch(bucketLeaderEpoch);
        if (previousRecoverySnapshotId != null) {
            request.setPreviousRecoverySnapshotId(previousRecoverySnapshotId);
        }
        return request;
    }

    public static GetLatestKvSnapshotsResponse makeGetLatestKvSnapshotsResponse(
            long tableId,
            @Nullable Long partitionId,
            Map<Integer, Optional<BucketSnapshot>> latestSnapshots,
            int numBuckets,
            boolean sync) {
        List<PbKvSnapshot> pbSnapshots = makePbKvSnapshots(latestSnapshots, numBuckets, sync);
        GetLatestKvSnapshotsResponse response =
                new GetLatestKvSnapshotsResponse()
                        .setTableId(tableId)
                        .addAllLatestSnapshots(pbSnapshots);
        if (partitionId != null) {
            response.setPartitionId(partitionId);
        }
        return response;
    }

    private static List<PbKvSnapshot> makePbKvSnapshots(
            Map<Integer, Optional<BucketSnapshot>> snapshots, int numBuckets, boolean sync) {
        List<PbKvSnapshot> result = new ArrayList<>();
        for (int bucket = 0; bucket < numBuckets; bucket++) {
            Optional<BucketSnapshot> snapshot = snapshots.get(bucket);
            PbKvSnapshot pbKvSnapshot = new PbKvSnapshot().setBucketId(bucket);
            if (snapshot != null && snapshot.isPresent()) {
                pbKvSnapshot
                        .setSnapshotId(snapshot.get().getSnapshotId())
                        .setLogOffset(snapshot.get().getLogOffset());
            } else if (sync) {
                pbKvSnapshot.setLogOffset(0L);
            }
            result.add(pbKvSnapshot);
        }
        return result;
    }

    public static GetKvSnapshotMetadataResponse makeKvSnapshotMetadataResponse(
            CompletedSnapshot completedSnapshot) {
        return new GetKvSnapshotMetadataResponse()
                .setLogOffset(completedSnapshot.getLogOffset())
                .addAllSnapshotFiles(toPbSnapshotFileHandles(completedSnapshot));
    }

    public static InitWriterResponse makeInitWriterResponse(long writerId) {
        return new InitWriterResponse().setWriterId(writerId);
    }

    private static List<PbRemotePathAndLocalFile> toPbSnapshotFileHandles(
            CompletedSnapshot completedSnapshot) {
        KvSnapshotHandle kvSnapshotHandle = completedSnapshot.getKvSnapshotHandle();
        return Stream.concat(
                        kvSnapshotHandle.getPrivateFileHandles().stream(),
                        kvSnapshotHandle.getSharedKvFileHandles().stream())
                .map(
                        kvFileHandleAndLocalPath -> {
                            // get the remote file path
                            String filePath =
                                    kvFileHandleAndLocalPath.getKvFileHandle().getFilePath();
                            // get the local name for the file
                            String localPath = kvFileHandleAndLocalPath.getLocalPath();
                            return new PbRemotePathAndLocalFile()
                                    .setRemotePath(filePath)
                                    .setLocalFileName(localPath);
                        })
                .collect(Collectors.toList());
    }

    public static GetFileSystemSecurityTokenResponse toGetFileSystemSecurityTokenResponse(
            String filesystemSchema, ObtainedSecurityToken obtainedSecurityToken) {
        GetFileSystemSecurityTokenResponse getFileSystemSecurityTokenResponse =
                new GetFileSystemSecurityTokenResponse()
                        .setToken(obtainedSecurityToken.getToken())
                        .setSchema(filesystemSchema);

        obtainedSecurityToken
                .getValidUntil()
                .ifPresent(getFileSystemSecurityTokenResponse::setExpirationTime);

        List<PbKeyValue> pbKeyValues =
                new ArrayList<>(obtainedSecurityToken.getAdditionInfos().size());
        for (Map.Entry<String, String> entry :
                obtainedSecurityToken.getAdditionInfos().entrySet()) {
            pbKeyValues.add(new PbKeyValue().setKey(entry.getKey()).setValue(entry.getValue()));
        }
        getFileSystemSecurityTokenResponse.addAllAdditionInfos(pbKeyValues);
        return getFileSystemSecurityTokenResponse;
    }

    public static CommitRemoteLogManifestData getCommitRemoteLogManifestData(
            CommitRemoteLogManifestRequest request) {
        return new CommitRemoteLogManifestData(
                new TableBucket(
                        request.getTableId(),
                        request.hasPartitionId() ? request.getPartitionId() : null,
                        request.getBucketId()),
                new FsPath(request.getRemoteLogManifestPath()),
                request.getRemoteLogStartOffset(),
                request.getRemoteLogEndOffset(),
                request.hasHighestCopiedEndOffset()
                        ? request.getHighestCopiedEndOffset()
                        : request.getRemoteLogEndOffset(),
                request.getCoordinatorEpoch(),
                request.getBucketLeaderEpoch());
    }

    public static CommitRemoteLogManifestRequest makeCommitRemoteLogManifestRequest(
            CommitRemoteLogManifestData commitRemoteLogManifestData) {
        CommitRemoteLogManifestRequest request = new CommitRemoteLogManifestRequest();
        TableBucket tb = commitRemoteLogManifestData.getTableBucket();
        if (tb.getPartitionId() != null) {
            request.setPartitionId(tb.getPartitionId());
        }
        request.setTableId(tb.getTableId())
                .setBucketId(tb.getBucket())
                .setRemoteLogManifestPath(
                        commitRemoteLogManifestData.getRemoteLogManifestPath().toString())
                .setRemoteLogStartOffset(commitRemoteLogManifestData.getRemoteLogStartOffset())
                .setRemoteLogEndOffset(commitRemoteLogManifestData.getRemoteLogEndOffset())
                .setHighestCopiedEndOffset(commitRemoteLogManifestData.getHighestCopiedEndOffset())
                .setCoordinatorEpoch(commitRemoteLogManifestData.getCoordinatorEpoch())
                .setBucketLeaderEpoch(commitRemoteLogManifestData.getBucketLeaderEpoch());
        return request;
    }

    public static NotifyRemoteLogOffsetsRequest makeNotifyRemoteLogOffsetsRequest(
            TableBucket tableBucket, long remoteLogStartOffset, long remoteLogEndOffset) {
        return makeNotifyRemoteLogOffsetsRequest(
                tableBucket, remoteLogStartOffset, remoteLogEndOffset, remoteLogEndOffset);
    }

    public static NotifyRemoteLogOffsetsRequest makeNotifyRemoteLogOffsetsRequest(
            TableBucket tableBucket,
            long remoteLogStartOffset,
            long remoteLogEndOffset,
            long highestCopiedEndOffset) {
        NotifyRemoteLogOffsetsRequest request = new NotifyRemoteLogOffsetsRequest();
        if (tableBucket.getPartitionId() != null) {
            request.setPartitionId(tableBucket.getPartitionId());
        }
        request.setTableId(tableBucket.getTableId())
                .setBucketId(tableBucket.getBucket())
                .setRemoteStartOffset(remoteLogStartOffset)
                .setRemoteEndOffset(remoteLogEndOffset)
                .setHighestCopiedEndOffset(highestCopiedEndOffset);
        return request;
    }

    public static NotifyRemoteLogOffsetsData getNotifyRemoteLogOffsetsData(
            NotifyRemoteLogOffsetsRequest request) {
        return new NotifyRemoteLogOffsetsData(
                new TableBucket(
                        request.getTableId(),
                        request.hasPartitionId() ? request.getPartitionId() : null,
                        request.getBucketId()),
                request.getRemoteStartOffset(),
                request.getRemoteEndOffset(),
                request.hasHighestCopiedEndOffset()
                        ? request.getHighestCopiedEndOffset()
                        : request.getRemoteEndOffset(),
                request.getCoordinatorEpoch());
    }

    public static NotifyKvSnapshotOffsetData getNotifySnapshotOffsetData(
            NotifyKvSnapshotOffsetRequest request) {
        return new NotifyKvSnapshotOffsetData(
                new TableBucket(
                        request.getTableId(),
                        request.hasPartitionId() ? request.getPartitionId() : null,
                        request.getBucketId()),
                request.getMinRetainOffset(),
                request.getCoordinatorEpoch());
    }

    public static NotifyKvSnapshotOffsetRequest makeNotifyKvSnapshotOffsetRequest(
            TableBucket tableBucket, long minRetainOffset) {
        NotifyKvSnapshotOffsetRequest request = new NotifyKvSnapshotOffsetRequest();
        if (tableBucket.getPartitionId() != null) {
            request.setPartitionId(tableBucket.getPartitionId());
        }
        request.setTableId(tableBucket.getTableId())
                .setBucketId(tableBucket.getBucket())
                .setMinRetainOffset(minRetainOffset);
        return request;
    }

    public static ListPartitionInfosResponse toListPartitionInfosResponse(
            List<String> partitionKeys,
            Map<String, PartitionRegistration> partitionRegistrations,
            int tableBucketCount,
            long bucketCountEpoch) {
        ListPartitionInfosResponse listPartitionsResponse = new ListPartitionInfosResponse();
        for (Map.Entry<String, PartitionRegistration> partitionRegistration :
                partitionRegistrations.entrySet()) {
            ResolvedPartitionSpec spec =
                    ResolvedPartitionSpec.fromPartitionName(
                            partitionKeys, partitionRegistration.getKey());
            PartitionRegistration partition = partitionRegistration.getValue();
            listPartitionsResponse
                    .addPartitionsInfo()
                    .setPartitionId(partition.getPartitionId())
                    .setPartitionSpec(makePbPartitionSpec(spec))
                    .setRemoteDataDir(partition.getRemoteDataDir())
                    .setBucketCount(
                            partition.getBucketCountOrDefault(tableBucketCount, bucketCountEpoch));
        }
        return listPartitionsResponse;
    }

    public static PbPartitionSpec makePbPartitionSpec(ResolvedPartitionSpec spec) {
        PbPartitionSpec pbPartitionSpec = new PbPartitionSpec();
        for (int i = 0; i < spec.getPartitionKeys().size(); i++) {
            pbPartitionSpec
                    .addPartitionKeyValue()
                    .setKey(spec.getPartitionKeys().get(i))
                    .setValue(spec.getPartitionValues().get(i));
        }
        return pbPartitionSpec;
    }

    public static CommitLakeTableSnapshotsData getCommitLakeTableSnapshotData(
            CommitLakeTableSnapshotRequest request) {
        // handle rpc before 0.9
        Map<Long, LakeTableSnapshot> lakeTableInfoByTableId = new HashMap<>();
        Map<Long, Map<TableBucket, Long>> tableBucketsMaxTimestamp = new HashMap<>();
        for (PbLakeTableSnapshotInfo pbLakeTableSnapshotInfo : request.getTablesReqsList()) {
            long tableId = pbLakeTableSnapshotInfo.getTableId();
            long snapshotId = pbLakeTableSnapshotInfo.getSnapshotId();
            Map<TableBucket, Long> bucketLogEndOffset = new HashMap<>();
            Map<TableBucket, Long> bucketLogMaxTimestamp = new HashMap<>();
            for (PbLakeTableOffsetForBucket lakeTableOffsetForBucket :
                    pbLakeTableSnapshotInfo.getBucketsReqsList()) {
                Long partitionId =
                        lakeTableOffsetForBucket.hasPartitionId()
                                ? lakeTableOffsetForBucket.getPartitionId()
                                : null;
                int bucketId = lakeTableOffsetForBucket.getBucketId();
                TableBucket tableBucket = new TableBucket(tableId, partitionId, bucketId);
                Long logEndOffset =
                        lakeTableOffsetForBucket.hasLogEndOffset()
                                ? lakeTableOffsetForBucket.getLogEndOffset()
                                : null;
                if (lakeTableOffsetForBucket.hasMaxTimestamp()) {
                    bucketLogMaxTimestamp.put(
                            tableBucket, lakeTableOffsetForBucket.getMaxTimestamp());
                }
                bucketLogEndOffset.put(tableBucket, logEndOffset);
            }
            LakeTableSnapshot lakeTableSnapshot =
                    new LakeTableSnapshot(snapshotId, bucketLogEndOffset);
            lakeTableInfoByTableId.put(tableId, lakeTableSnapshot);
            tableBucketsMaxTimestamp.put(tableId, bucketLogMaxTimestamp);
        }

        // Build using Builder pattern for cleaner code
        CommitLakeTableSnapshotsData.Builder builder = CommitLakeTableSnapshotsData.builder();

        // Add V1 format snapshots (legacy)
        for (Map.Entry<Long, LakeTableSnapshot> entry : lakeTableInfoByTableId.entrySet()) {
            long tableId = entry.getKey();
            builder.addTableSnapshot(
                    tableId,
                    entry.getValue(),
                    tableBucketsMaxTimestamp.get(tableId),
                    null, // no metadata for V1
                    LakeCommitResult.KEEP_LATEST, // V1: keep only latest snapshot
                    null);
        }

        // Add V2 format snapshots (current)
        for (PbLakeTableSnapshotMetadata pbLakeTableSnapshotMetadata :
                request.getLakeTableSnapshotMetadatasList()) {
            long tableId = pbLakeTableSnapshotMetadata.getTableId();
            LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata =
                    new LakeTable.LakeSnapshotMetadata(
                            pbLakeTableSnapshotMetadata.getSnapshotId(),
                            new FsPath(
                                    pbLakeTableSnapshotMetadata.getTieredBucketOffsetsFilePath()),
                            pbLakeTableSnapshotMetadata.hasReadableBucketOffsetsFilePath()
                                    ? new FsPath(
                                            pbLakeTableSnapshotMetadata
                                                    .getReadableBucketOffsetsFilePath())
                                    : null);
            Long earliestSnapshotIDToKeep =
                    pbLakeTableSnapshotMetadata.hasEarliestSnapshotIdToKeep()
                            ? pbLakeTableSnapshotMetadata.getEarliestSnapshotIdToKeep()
                            : null;

            // If this table already exists in builder (from V1), update it; otherwise add new
            builder.addTableSnapshot(
                    tableId,
                    lakeTableInfoByTableId.get(tableId), // may be null for V2-only
                    tableBucketsMaxTimestamp.get(tableId), // may be null
                    lakeSnapshotMetadata,
                    earliestSnapshotIDToKeep,
                    pbLakeTableSnapshotMetadata.hasPositionIndexDeltaManifestPath()
                            ? pbLakeTableSnapshotMetadata.getPositionIndexDeltaManifestPath()
                            : null);
        }

        return builder.build();
    }

    public static TableBucketOffsets toTableBucketOffsets(PbTableOffsets pbTableOffsets) {
        Map<TableBucket, Long> bucketOffsets = new HashMap<>();
        long tableId = pbTableOffsets.getTableId();
        for (PbBucketOffset pbBucketOffset : pbTableOffsets.getBucketOffsetsList()) {
            TableBucket tableBucket =
                    new TableBucket(
                            tableId,
                            pbBucketOffset.hasPartitionId()
                                    ? pbBucketOffset.getPartitionId()
                                    : null,
                            pbBucketOffset.getBucketId());
            bucketOffsets.put(tableBucket, pbBucketOffset.getLogEndOffset());
        }
        return new TableBucketOffsets(tableId, bucketOffsets);
    }

    /**
     * Populates a PbTableOffsets with bucket offsets.
     *
     * @param pbTableOffsets the protobuf table offsets to populate
     * @param bucketOffsets map of TableBucket to offset
     */
    public static void populatePbTableOffsets(
            PbTableOffsets pbTableOffsets, Map<TableBucket, Long> bucketOffsets) {
        for (Map.Entry<TableBucket, Long> entry : bucketOffsets.entrySet()) {
            TableBucket bucket = entry.getKey();
            PbBucketOffset pbBucketOffset =
                    pbTableOffsets
                            .addBucketOffset()
                            .setBucketId(bucket.getBucket())
                            .setLogEndOffset(entry.getValue());
            if (bucket.getPartitionId() != null) {
                pbBucketOffset.setPartitionId(bucket.getPartitionId());
            }
        }
    }

    /**
     * Groups offsets by table ID.
     *
     * @param allOffsets map of TableBucket to offset
     * @return map of tableId to (map of TableBucket to offset)
     */
    public static Map<Long, Map<TableBucket, Long>> groupOffsetsByTableId(
            Map<TableBucket, Long> allOffsets) {
        Map<Long, Map<TableBucket, Long>> offsetsByTable = new HashMap<>();
        for (Map.Entry<TableBucket, Long> entry : allOffsets.entrySet()) {
            TableBucket bucket = entry.getKey();
            offsetsByTable
                    .computeIfAbsent(bucket.getTableId(), k -> new HashMap<>())
                    .put(bucket, entry.getValue());
        }
        return offsetsByTable;
    }

    /**
     * Populates a GetProducerOffsetsResponse with table offsets.
     *
     * @param response the response to populate
     * @param tableId the table ID
     * @param bucketOffsets the bucket offsets for this table
     */
    public static void addTableOffsetsToResponse(
            GetProducerOffsetsResponse response,
            long tableId,
            Map<TableBucket, Long> bucketOffsets) {
        PbProducerTableOffsets pbTableOffsets = response.addTableOffset();
        pbTableOffsets.setTableId(tableId);
        for (Map.Entry<TableBucket, Long> entry : bucketOffsets.entrySet()) {
            TableBucket bucket = entry.getKey();
            PbBucketOffset pbBucketOffset =
                    pbTableOffsets
                            .addBucketOffset()
                            .setBucketId(bucket.getBucket())
                            .setLogEndOffset(entry.getValue());
            if (bucket.getPartitionId() != null) {
                pbBucketOffset.setPartitionId(bucket.getPartitionId());
            }
        }
    }

    public static PbNotifyLakeTableOffsetReqForBucket makeNotifyLakeTableOffsetForBucket(
            TableBucket tableBucket,
            LakeTableSnapshot lakeTableSnapshot,
            @Nullable Long maxTimestamp) {
        PbNotifyLakeTableOffsetReqForBucket reqForBucket =
                new PbNotifyLakeTableOffsetReqForBucket();
        if (tableBucket.getPartitionId() != null) {
            reqForBucket.setPartitionId(tableBucket.getPartitionId());
        }
        reqForBucket
                .setTableId(tableBucket.getTableId())
                .setBucketId(tableBucket.getBucket())
                .setSnapshotId(lakeTableSnapshot.getSnapshotId());

        lakeTableSnapshot.getLogEndOffset(tableBucket).ifPresent(reqForBucket::setLogEndOffset);

        if (maxTimestamp != null) {
            reqForBucket.setMaxTimestamp(maxTimestamp);
        }

        return reqForBucket;
    }

    public static NotifyLakeTableOffsetData getNotifyLakeTableOffset(
            NotifyLakeTableOffsetRequest notifyLakeTableOffsetRequest) {
        Map<TableBucket, LakeBucketOffset> lakeBucketOffsetMap = new HashMap<>();
        for (PbNotifyLakeTableOffsetReqForBucket reqForBucket :
                notifyLakeTableOffsetRequest.getNotifyBucketsReqsList()) {
            long tableId = reqForBucket.getTableId();
            Long partitionId = reqForBucket.hasPartitionId() ? reqForBucket.getPartitionId() : null;
            int bucket = reqForBucket.getBucketId();

            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);

            long snapshotId = reqForBucket.getSnapshotId();
            Long logStartOffset =
                    reqForBucket.hasLogStartOffset() ? reqForBucket.getLogStartOffset() : null;
            Long logEndOffset =
                    reqForBucket.hasLogEndOffset() ? reqForBucket.getLogEndOffset() : null;
            Long maxTimestamp =
                    reqForBucket.hasMaxTimestamp() ? reqForBucket.getMaxTimestamp() : null;
            lakeBucketOffsetMap.put(
                    tableBucket,
                    new LakeBucketOffset(snapshotId, logStartOffset, logEndOffset, maxTimestamp));
        }

        return new NotifyLakeTableOffsetData(
                notifyLakeTableOffsetRequest.getCoordinatorEpoch(), lakeBucketOffsetMap);
    }

    public static GetLakeSnapshotResponse makeGetLakeSnapshotResponse(
            long tableId, LakeTableSnapshot lakeTableSnapshot) {
        GetLakeSnapshotResponse getLakeTableSnapshotResponse = new GetLakeSnapshotResponse();

        getLakeTableSnapshotResponse.setTableId(tableId);
        getLakeTableSnapshotResponse.setSnapshotId(lakeTableSnapshot.getSnapshotId());

        for (Map.Entry<TableBucket, Long> logEndLogOffsetEntry :
                lakeTableSnapshot.getBucketLogEndOffset().entrySet()) {
            PbLakeSnapshotForBucket pbLakeSnapshotForBucket =
                    getLakeTableSnapshotResponse.addBucketSnapshot();
            TableBucket tableBucket = logEndLogOffsetEntry.getKey();
            pbLakeSnapshotForBucket
                    .setBucketId(tableBucket.getBucket())
                    .setLogOffset(logEndLogOffsetEntry.getValue());
            if (tableBucket.getPartitionId() != null) {
                pbLakeSnapshotForBucket.setPartitionId(tableBucket.getPartitionId());
            }
        }

        return getLakeTableSnapshotResponse;
    }

    public static PartitionSpec getPartitionSpec(PbPartitionSpec pbPartitionSpec) {
        Map<String, String> partitionKeyAndValues = new HashMap<>();
        for (int i = 0; i < pbPartitionSpec.getPartitionKeyValuesCount(); i++) {
            PbKeyValue pbKeyValue = pbPartitionSpec.getPartitionKeyValueAt(i);
            partitionKeyAndValues.put(pbKeyValue.getKey(), pbKeyValue.getValue());
        }
        return new PartitionSpec(partitionKeyAndValues);
    }

    public static ListAclsResponse makeListAclsResponse(Collection<AclBinding> aclBindings) {
        return makeListAclsResponse(aclBindings, true);
    }

    public static ListAclsResponse makeListAclsResponse(
            Collection<AclBinding> aclBindings, boolean includeGroupAcls) {
        ListAclsResponse listAclsResponse = new ListAclsResponse();
        for (AclBinding aclBinding : aclBindings) {
            if (!includeGroupAcls && aclBinding.getResource().getType() == ResourceType.GROUP) {
                continue;
            }
            PbAclInfo aclInfo = listAclsResponse.addAcl();
            aclInfo.setResourceName(aclBinding.getResource().getName())
                    .setResourceType(aclBinding.getResource().getType().getCode())
                    .setPrincipalName(aclBinding.getAccessControlEntry().getPrincipal().getName())
                    .setPrincipalType(aclBinding.getAccessControlEntry().getPrincipal().getType())
                    .setHost(aclBinding.getAccessControlEntry().getHost())
                    .setOperationType(
                            aclBinding.getAccessControlEntry().getOperationType().getCode())
                    .setPermissionType(
                            aclBinding.getAccessControlEntry().getPermissionType().getCode());
        }
        return listAclsResponse;
    }

    public static CreateAclsResponse makeCreateAclsResponse(
            List<AclCreateResult> aclCreateResults) {
        List<PbCreateAclRespInfo> pbAclRespInfos = new ArrayList<>();

        for (AclCreateResult result : aclCreateResults) {
            PbCreateAclRespInfo pbAclRespInfo = new PbCreateAclRespInfo();
            pbAclRespInfo.setAcl(toPbAclInfo(result.getAclBinding()));
            if (result.exception().isPresent()) {
                ApiError apiError = ApiError.fromThrowable(result.exception().get());
                pbAclRespInfos.add(
                        pbAclRespInfo
                                .setErrorCode(apiError.error().code())
                                .setErrorMessage(apiError.message()));
            } else {
                pbAclRespInfos.add(pbAclRespInfo.setErrorCode(Errors.NONE.code()));
            }
        }
        return new CreateAclsResponse().addAllAclRes(pbAclRespInfos);
    }

    public static DropAclsResponse makeDropAclsResponse(List<AclDeleteResult> aclDeleteResults) {
        return makeDropAclsResponse(aclDeleteResults, true);
    }

    public static DropAclsResponse makeDropAclsResponse(
            List<AclDeleteResult> aclDeleteResults, boolean includeGroupAcls) {
        List<PbDropAclsFilterResult> dropAclsFilterResults = new ArrayList<>();

        for (AclDeleteResult result : aclDeleteResults) {
            if (result.error().isPresent()) {
                ApiError apiError = result.error().get();
                dropAclsFilterResults.add(
                        new PbDropAclsFilterResult()
                                .setErrorCode(apiError.error().code())
                                .setErrorMessage(apiError.message()));
                continue;
            }

            Collection<AclDeleteResult.AclBindingDeleteResult> aclBindingDeleteResults =
                    result.aclBindingDeleteResults();
            List<PbDropAclsMatchingAcl> dropAclsMatchingAcls = new ArrayList<>();
            for (AclDeleteResult.AclBindingDeleteResult aclBindingDeleteResult :
                    aclBindingDeleteResults) {
                if (!includeGroupAcls
                        && aclBindingDeleteResult.aclBinding().getResource().getType()
                                == ResourceType.GROUP) {
                    continue;
                }
                PbDropAclsMatchingAcl dropAclsMatchingAcl = new PbDropAclsMatchingAcl();
                dropAclsMatchingAcl.setAcl(toPbAclInfo(aclBindingDeleteResult.aclBinding()));
                if (aclBindingDeleteResult.error().isPresent()) {
                    ApiError apiError = aclBindingDeleteResult.error().get();
                    dropAclsMatchingAcl.setError(apiError.error().code(), apiError.message());
                }
                dropAclsMatchingAcls.add(dropAclsMatchingAcl);
            }
            dropAclsFilterResults.add(
                    new PbDropAclsFilterResult().addAllMatchingAcls(dropAclsMatchingAcls));
        }
        return new DropAclsResponse().addAllFilterResults(dropAclsFilterResults);
    }

    public static LakeTieringHeartbeatResponse makeLakeTieringHeartbeatResponse(
            int coordinatorEpoch) {
        return new LakeTieringHeartbeatResponse().setCoordinatorEpoch(coordinatorEpoch);
    }

    public static List<PbDescribeConfig> toPbConfigEntries(List<ConfigEntry> describeConfigs) {
        return describeConfigs.stream()
                .map(
                        configEntry -> {
                            PbDescribeConfig pbDescribeConfig =
                                    new PbDescribeConfig()
                                            .setConfigKey(configEntry.key())
                                            .setConfigSource(configEntry.source().name());
                            if (configEntry.value() != null) {
                                pbDescribeConfig.setConfigValue(configEntry.value());
                            }
                            return pbDescribeConfig;
                        })
                .collect(Collectors.toList());
    }

    public static List<PbDatabaseSummary> toPbDatabaseSummary(
            List<DatabaseSummary> databaseSummaries) {
        return databaseSummaries.stream()
                .map(
                        databaseSummary ->
                                new PbDatabaseSummary()
                                        .setDatabaseName(databaseSummary.getDatabaseName())
                                        .setCreatedTime(databaseSummary.getCreatedTime())
                                        .setTableCount(databaseSummary.getTableCount()))
                .collect(Collectors.toList());
    }

    public static RebalanceResponse makeRebalanceResponse(String rebalanceId) {
        return new RebalanceResponse().setRebalanceId(rebalanceId);
    }

    public static ListRebalanceProgressResponse makeListRebalanceProgressResponse(
            @Nullable RebalanceProgress rebalanceProgress) {
        if (rebalanceProgress == null) {
            return new ListRebalanceProgressResponse();
        }

        ListRebalanceProgressResponse response =
                new ListRebalanceProgressResponse()
                        .setRebalanceId(rebalanceProgress.rebalanceId())
                        .setRebalanceStatus(rebalanceProgress.status().getCode());
        if (rebalanceProgress.startedAtMs() >= 0) {
            response.setStartedAtMs(rebalanceProgress.startedAtMs());
        }
        if (rebalanceProgress.completedAtMs() >= 0) {
            response.setCompletedAtMs(rebalanceProgress.completedAtMs());
        }

        Map<Long, List<PbRebalanceProgressForBucket>> tableIdToPbBuckets = new HashMap<>();
        for (Map.Entry<TableBucket, RebalanceResultForBucket> progressForBucket :
                rebalanceProgress.progressForBucketMap().entrySet()) {
            TableBucket tableBucket = progressForBucket.getKey();
            RebalanceResultForBucket rebalanceResultForBucket = progressForBucket.getValue();
            long tableId = tableBucket.getTableId();
            List<PbRebalanceProgressForBucket> pbBuckets =
                    tableIdToPbBuckets.computeIfAbsent(tableId, k -> new ArrayList<>());
            pbBuckets.add(
                    new PbRebalanceProgressForBucket()
                            .setRebalancePlan(
                                    toPbRebalancePlanForBucket(rebalanceResultForBucket.plan()))
                            .setRebalanceStatus(rebalanceResultForBucket.status().getCode()));
        }

        for (Map.Entry<Long, List<PbRebalanceProgressForBucket>> entry :
                tableIdToPbBuckets.entrySet()) {
            response.addTableProgress()
                    .setTableId(entry.getKey())
                    .addAllBucketsProgresses(entry.getValue());
        }

        return response;
    }

    private static PbRebalancePlanForBucket toPbRebalancePlanForBucket(
            RebalancePlanForBucket planForBucket) {
        PbRebalancePlanForBucket pbRebalancePlanForBucket =
                new PbRebalancePlanForBucket()
                        .setBucketId(planForBucket.getBucketId())
                        .setOriginalLeader(planForBucket.getOriginalLeader())
                        .setNewLeader(planForBucket.getNewLeader());

        Long partitionId = planForBucket.getTableBucket().getPartitionId();
        if (partitionId != null) {
            pbRebalancePlanForBucket.setPartitionId(partitionId);
        }

        pbRebalancePlanForBucket
                .setOriginalReplicas(
                        planForBucket.getOriginReplicas().stream()
                                .mapToInt(Integer::intValue)
                                .toArray())
                .setNewReplicas(
                        planForBucket.getNewReplicas().stream()
                                .mapToInt(Integer::intValue)
                                .toArray());
        return pbRebalancePlanForBucket;
    }

    public static Map<Long, List<TableBucketSnapshot>> getAcquireKvSnapshotLeaseData(
            AcquireKvSnapshotLeaseRequest request) {
        Map<Long, List<TableBucketSnapshot>> tableIdToLeasedBucket = new HashMap<>();
        for (PbKvSnapshotLeaseForTable snapshotToLease : request.getSnapshotsToLeasesList()) {
            long tableId = snapshotToLease.getTableId();
            List<TableBucketSnapshot> bucketList = new ArrayList<>();
            for (PbKvSnapshotLeaseForBucket leaseForBucket :
                    snapshotToLease.getBucketSnapshotsList()) {
                bucketList.add(getKvSnapshotLeaseForBucket(tableId, leaseForBucket));
            }
            tableIdToLeasedBucket.put(tableId, bucketList);
        }
        return tableIdToLeasedBucket;
    }

    public static List<TableBucket> getReleaseKvSnapshotLeaseData(
            ReleaseKvSnapshotLeaseRequest request) {
        List<TableBucket> bucketList = new ArrayList<>();
        for (PbTableBucket pbTableBucket : request.getBucketsToReleasesList()) {
            bucketList.add(
                    new TableBucket(
                            pbTableBucket.getTableId(),
                            pbTableBucket.hasPartitionId() ? pbTableBucket.getPartitionId() : null,
                            pbTableBucket.getBucketId()));
        }
        return bucketList;
    }

    public static AcquireKvSnapshotLeaseResponse makeAcquireKvSnapshotLeaseResponse(
            Map<TableBucket, Long> unavailableSnapshots) {
        AcquireKvSnapshotLeaseResponse response = new AcquireKvSnapshotLeaseResponse();
        Map<Long, List<PbKvSnapshotLeaseForBucket>> pbFailedTables = new HashMap<>();
        for (Map.Entry<TableBucket, Long> entry : unavailableSnapshots.entrySet()) {
            TableBucket tb = entry.getKey();
            Long snapshotId = entry.getValue();
            PbKvSnapshotLeaseForBucket pbBucket =
                    new PbKvSnapshotLeaseForBucket().setBucketId(tb.getBucket());
            if (tb.getPartitionId() != null) {
                pbBucket.setPartitionId(tb.getPartitionId());
            }
            pbBucket.setSnapshotId(snapshotId);
            pbFailedTables.computeIfAbsent(tb.getTableId(), k -> new ArrayList<>()).add(pbBucket);
        }

        for (Map.Entry<Long, List<PbKvSnapshotLeaseForBucket>> entry : pbFailedTables.entrySet()) {
            response.addUnavailableSnapshot()
                    .setTableId(entry.getKey())
                    .addAllBucketSnapshots(entry.getValue());
        }
        return response;
    }

    private static TableBucketSnapshot getKvSnapshotLeaseForBucket(
            long tableId, PbKvSnapshotLeaseForBucket leaseForBucket) {
        return new TableBucketSnapshot(
                new TableBucket(
                        tableId,
                        leaseForBucket.hasPartitionId() ? leaseForBucket.getPartitionId() : null,
                        leaseForBucket.getBucketId()),
                leaseForBucket.getSnapshotId());
    }

    // -----------------------------------------------------------------------------------
    // Table Stats Request and Response
    // -----------------------------------------------------------------------------------

    public static List<TableBucket> getTableStatsRequestData(GetTableStatsRequest request) {
        List<TableBucket> tableBuckets = new ArrayList<>();
        long tableId = request.getTableId();
        for (PbTableStatsReqForBucket reqForBucket : request.getBucketsReqsList()) {
            tableBuckets.add(
                    new TableBucket(
                            tableId,
                            reqForBucket.hasPartitionId() ? reqForBucket.getPartitionId() : null,
                            reqForBucket.getBucketId()));
        }
        return tableBuckets;
    }

    public static GetDeletionVectorsResponse makeGetDeletionVectorsResponse(
            BucketDeletionVectors deletionVectors) {
        GetDeletionVectorsResponse response =
                new GetDeletionVectorsResponse()
                        .setReadableSnapshotId(deletionVectors.getLakeSnapshotId())
                        .setLogStartOffset(deletionVectors.getLogStartOffset())
                        .setLogEndOffset(deletionVectors.getLogEndOffset());
        try {
            if (!deletionVectors.getLogDeletionVector().isEmpty()) {
                response.setLogDvBitmap(
                        serializePortableRoaringBitmap64(deletionVectors.getLogDeletionVector()));
            }
            for (Map.Entry<String, Roaring64NavigableMap> entry :
                    deletionVectors.getLakeDeletionVectors().entrySet()) {
                response.addLakeDvEntry()
                        .setFilePath(entry.getKey())
                        .setDeletedPositionsBitmap(
                                serializePortableRoaringBitmap64(entry.getValue()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return response;
    }

    public static GetTableStatsResponse makeGetTableStatsResponse(
            List<TableStatsResultForBucket> stats) {
        GetTableStatsResponse response = new GetTableStatsResponse();
        for (TableStatsResultForBucket statForBucket : stats) {
            TableBucket tb = statForBucket.getTableBucket();
            PbTableStatsRespForBucket respForBucket =
                    response.addBucketsResp().setBucketId(tb.getBucket());
            if (tb.getPartitionId() != null) {
                respForBucket.setPartitionId(tb.getPartitionId());
            }
            if (statForBucket.failed()) {
                respForBucket.setError(
                        statForBucket.getErrorCode(), statForBucket.getErrorMessage());
            } else {
                respForBucket.setRowCount(statForBucket.getRowCount());
            }
        }
        return response;
    }

    // -----------------------------------------------------------------------------------

    private static <T> Map<TableBucket, T> mergeResponse(
            Map<TableBucket, T> response, Map<TableBucket, T> errors) {
        if (errors.isEmpty()) {
            return response;
        }
        Map<TableBucket, T> result = new HashMap<>(response.size() + errors.size());
        result.putAll(response);
        result.putAll(errors);
        return result;
    }

    private static <T> Collection<T> mergeResponse(Collection<T> response, Collection<T> errors) {
        if (errors.isEmpty()) {
            return response;
        }
        Collection<T> result = new ArrayList<>(response.size() + errors.size());
        result.addAll(response);
        result.addAll(errors);
        return result;
    }

    /**
     * Converts a list of PbProducerTableOffsets to a map of TableBucket to offset.
     *
     * @param tableOffsetsList the list of PbProducerTableOffsets
     * @return map of TableBucket to offset
     */
    public static Map<TableBucket, Long> toTableBucketOffsets(
            List<PbProducerTableOffsets> tableOffsetsList) {
        Map<TableBucket, Long> offsets = new HashMap<>();
        for (PbProducerTableOffsets pbTableOffsets : tableOffsetsList) {
            long tableId = pbTableOffsets.getTableId();
            for (PbBucketOffset pbBucketOffset : pbTableOffsets.getBucketOffsetsList()) {
                Long partitionId =
                        pbBucketOffset.hasPartitionId() ? pbBucketOffset.getPartitionId() : null;
                TableBucket bucket =
                        new TableBucket(tableId, partitionId, pbBucketOffset.getBucketId());
                offsets.put(bucket, pbBucketOffset.getLogEndOffset());
            }
        }
        return offsets;
    }

    public static ListRemoteLogManifestsResponse makeListRemoteLogManifestsResponse(
            List<TableBucketAndManifest> remoteLogManifestInfos) {
        ListRemoteLogManifestsResponse response = new ListRemoteLogManifestsResponse();
        for (TableBucketAndManifest entry : remoteLogManifestInfos) {
            PbRemoteLogManifestEntry pb = response.addManifest();
            PbTableBucket pbTb = pb.setTableBucket();
            pbTb.setTableId(entry.getTableBucket().getTableId());
            if (entry.getTableBucket().getPartitionId() != null) {
                pbTb.setPartitionId(entry.getTableBucket().getPartitionId());
            }
            pbTb.setBucketId(entry.getTableBucket().getBucket());
            pb.setRemoteLogManifestPath(
                    entry.getManifestHandle().getRemoteLogManifestPath().toString());
            pb.setRemoteLogEndOffset(entry.getManifestHandle().getRemoteLogEndOffset());
        }
        return response;
    }
}
