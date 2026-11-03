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

package org.apache.fluss.client.admin;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metadata.ActiveKvSnapshots;
import org.apache.fluss.client.metadata.KvSnapshotMetadata;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metadata.RemoteLogManifestInfo;
import org.apache.fluss.client.utils.ClientRpcMessageUtils;
import org.apache.fluss.client.utils.ClientUtils;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.cluster.rebalance.GoalType;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.cluster.AlterConfig;
import org.apache.fluss.config.cluster.ConfigEntry;
import org.apache.fluss.exception.ConsumerGroupOwnerNotAvailableException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidServerTypeException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NotCoordinatorLeaderException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.metadata.BucketInfo;
import org.apache.fluss.metadata.DatabaseChange;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.DatabaseSummary;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metadata.TableStats;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RetryableGatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.AdminGateway;
import org.apache.fluss.rpc.gateway.AdminReadOnlyGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.AddServerTagByRackRequest;
import org.apache.fluss.rpc.messages.AddServerTagRequest;
import org.apache.fluss.rpc.messages.AlterClusterConfigsRequest;
import org.apache.fluss.rpc.messages.AlterDatabaseRequest;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.CancelRebalanceRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CreateAclsRequest;
import org.apache.fluss.rpc.messages.CreateDatabaseRequest;
import org.apache.fluss.rpc.messages.CreateTableFromLakeRequest;
import org.apache.fluss.rpc.messages.CreateTableRequest;
import org.apache.fluss.rpc.messages.DatabaseExistsRequest;
import org.apache.fluss.rpc.messages.DatabaseExistsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerGroupsRequest;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.DeleteProducerOffsetsRequest;
import org.apache.fluss.rpc.messages.DescribeBucketsRequest;
import org.apache.fluss.rpc.messages.DescribeClusterConfigsRequest;
import org.apache.fluss.rpc.messages.DescribeClusterRequest;
import org.apache.fluss.rpc.messages.DropAclsRequest;
import org.apache.fluss.rpc.messages.DropDatabaseRequest;
import org.apache.fluss.rpc.messages.DropTableRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.GetClusterHealthRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetDatabaseInfoRequest;
import org.apache.fluss.rpc.messages.GetKvSnapshotMetadataRequest;
import org.apache.fluss.rpc.messages.GetLakeSnapshotRequest;
import org.apache.fluss.rpc.messages.GetLatestKvSnapshotsRequest;
import org.apache.fluss.rpc.messages.GetLatestKvSnapshotsResponse;
import org.apache.fluss.rpc.messages.GetProducerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetTableInfoRequest;
import org.apache.fluss.rpc.messages.GetTableSchemaRequest;
import org.apache.fluss.rpc.messages.GetTableStatsRequest;
import org.apache.fluss.rpc.messages.GetTableStatsResponse;
import org.apache.fluss.rpc.messages.ListAclsRequest;
import org.apache.fluss.rpc.messages.ListConsumerGroupsRequest;
import org.apache.fluss.rpc.messages.ListDatabasesRequest;
import org.apache.fluss.rpc.messages.ListDatabasesResponse;
import org.apache.fluss.rpc.messages.ListKvSnapshotsRequest;
import org.apache.fluss.rpc.messages.ListKvSnapshotsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.ListPartitionInfosRequest;
import org.apache.fluss.rpc.messages.ListPartitionInfosResponse;
import org.apache.fluss.rpc.messages.ListRebalanceProgressRequest;
import org.apache.fluss.rpc.messages.ListRemoteLogManifestsRequest;
import org.apache.fluss.rpc.messages.ListTablesRequest;
import org.apache.fluss.rpc.messages.ListTablesResponse;
import org.apache.fluss.rpc.messages.PbAlterConfig;
import org.apache.fluss.rpc.messages.PbKeyValue;
import org.apache.fluss.rpc.messages.PbKvSnapshot;
import org.apache.fluss.rpc.messages.PbListOffsetsRespForBucket;
import org.apache.fluss.rpc.messages.PbListedGroup;
import org.apache.fluss.rpc.messages.PbPartitionInfo;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.rpc.messages.PbTableStatsRespForBucket;
import org.apache.fluss.rpc.messages.RebalanceRequest;
import org.apache.fluss.rpc.messages.RebalanceResponse;
import org.apache.fluss.rpc.messages.RemoveServerTagByRackRequest;
import org.apache.fluss.rpc.messages.RemoveServerTagRequest;
import org.apache.fluss.rpc.messages.TableExistsRequest;
import org.apache.fluss.rpc.messages.TableExistsResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeAlterDatabaseRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeAlterTableRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeCreatePartitionRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeDropPartitionRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeGetTableStatsRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeListOffsetsRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makePbPartitionSpec;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeRegisterProducerOffsetsRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.toConfigEntries;
import static org.apache.fluss.client.utils.MetadataUtils.sendMetadataRequestAndRebuildCluster;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toAclBindings;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclBindingFilters;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclFilter;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclInfos;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.StringUtils.isNullOrWhitespaceOnly;

/**
 * The default implementation of {@link Admin}.
 *
 * <p>This class is thread-safe. The API of this class is evolving, see {@link Admin} for details.
 */
public class FlussAdmin implements Admin {

    private final AdminGateway gateway;
    private final AdminReadOnlyGateway readOnlyGateway;

    /**
     * Retries on the coordinator after a metadata refresh, so that a stale coordinator address is
     * recovered. Only use it for idempotent read requests, because it retries on any {@link
     * RetriableException}. Non-idempotent writes go through {@link #gateway}, which only retries
     * errors that are guaranteed to be raised before the request is executed.
     */
    private final AdminGateway retryableCoordinatorGateway;

    private final MetadataUpdater metadataUpdater;

    private final CompletableFuture<KvSnapshots> snapshotSelectionClosed =
            new CompletableFuture<>();

    /**
     * Single-thread executor that runs the metadata-refresh callback for {@link
     * RetryableGatewayClientProxy}.
     */
    private final ExecutorService refreshExecutor =
            Executors.newFixedThreadPool(
                    1, new ExecutorThreadFactory("fluss-admin-metadata-refresh"));

    public FlussAdmin(RpcClient client, MetadataUpdater metadataUpdater) {
        AdminGateway rawGateway =
                GatewayClientProxy.createGatewayProxy(
                        metadataUpdater::getCoordinatorServer, client, AdminGateway.class);
        // Refresh metadata for recoverable failures, but don't retry generic network errors because
        // a non-idempotent write may already have succeeded. NotCoordinatorLeaderException is safe
        // to retry because the standby rejects the request before invoking the coordinator API,
        // and InvalidServerTypeException is raised during the handshake before sending the request.
        this.gateway =
                RetryableGatewayClientProxy.createRetryableGatewayProxy(
                        rawGateway,
                        metadataUpdater::refreshClusterUntilAvailable,
                        refreshExecutor,
                        cause ->
                                cause instanceof NotCoordinatorLeaderException
                                        || cause instanceof RetriableException,
                        cause ->
                                cause instanceof NotCoordinatorLeaderException
                                        || cause instanceof InvalidServerTypeException,
                        AdminGateway.class);
        AdminGateway rawReadOnlyGateway =
                GatewayClientProxy.createGatewayProxy(
                        metadataUpdater::getRandomTabletServer, client, AdminGateway.class);
        this.readOnlyGateway =
                RetryableGatewayClientProxy.createRetryableGatewayProxy(
                        rawReadOnlyGateway,
                        metadataUpdater::refreshClusterUntilAvailable,
                        refreshExecutor,
                        AdminGateway.class);
        this.retryableCoordinatorGateway =
                RetryableGatewayClientProxy.createRetryableGatewayProxy(
                        rawGateway,
                        metadataUpdater::refreshClusterUntilAvailable,
                        refreshExecutor,
                        AdminGateway.class);
        this.metadataUpdater = metadataUpdater;
    }

    @Override
    public CompletableFuture<List<ServerNode>> getServerNodes() {
        CompletableFuture<List<ServerNode>> future = new CompletableFuture<>();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        List<ServerNode> serverNodeList = new ArrayList<>();
                        Cluster cluster =
                                sendMetadataRequestAndRebuildCluster(
                                        readOnlyGateway,
                                        false,
                                        metadataUpdater.getCluster(),
                                        null,
                                        null,
                                        null);
                        serverNodeList.add(cluster.getCoordinatorServer());
                        serverNodeList.addAll(cluster.getAliveTabletServerList());
                        future.complete(serverNodeList);
                    } catch (Throwable t) {
                        future.completeExceptionally(t);
                    }
                });
        return future;
    }

    @Override
    public CompletableFuture<SchemaInfo> getTableSchema(TablePath tablePath) {
        GetTableSchemaRequest request = new GetTableSchemaRequest();
        // requesting the latest schema of the given table by not setting schema id
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return readOnlyGateway
                .getTableSchema(request)
                .thenApply(
                        r ->
                                new SchemaInfo(
                                        Schema.fromJsonBytes(r.getSchemaJson()), r.getSchemaId()));
    }

    @Override
    public CompletableFuture<SchemaInfo> getTableSchema(TablePath tablePath, int schemaId) {
        GetTableSchemaRequest request = new GetTableSchemaRequest();
        // requesting the latest schema of the given table by not setting schema id
        request.setSchemaId(schemaId)
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return readOnlyGateway
                .getTableSchema(request)
                .thenApply(
                        r ->
                                new SchemaInfo(
                                        Schema.fromJsonBytes(r.getSchemaJson()), r.getSchemaId()));
    }

    @Override
    public CompletableFuture<Void> createDatabase(
            String databaseName, DatabaseDescriptor databaseDescriptor, boolean ignoreIfExists) {
        TablePath.validateDatabaseName(databaseName);
        CreateDatabaseRequest request = new CreateDatabaseRequest();
        request.setDatabaseJson(databaseDescriptor.toJsonBytes())
                .setDatabaseName(databaseName)
                .setIgnoreIfExists(ignoreIfExists);
        return gateway.createDatabase(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<DatabaseInfo> getDatabaseInfo(String databaseName) {
        GetDatabaseInfoRequest request = new GetDatabaseInfoRequest();
        request.setDatabaseName(databaseName);
        return readOnlyGateway
                .getDatabaseInfo(request)
                .thenApply(
                        r ->
                                new DatabaseInfo(
                                        databaseName,
                                        DatabaseDescriptor.fromJsonBytes(r.getDatabaseJson()),
                                        r.getCreatedTime(),
                                        r.getModifiedTime()));
    }

    @Override
    public CompletableFuture<Void> dropDatabase(
            String databaseName, boolean ignoreIfNotExists, boolean cascade) {
        DropDatabaseRequest request = new DropDatabaseRequest();

        request.setIgnoreIfNotExists(ignoreIfNotExists)
                .setCascade(cascade)
                .setDatabaseName(databaseName);
        return gateway.dropDatabase(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Boolean> databaseExists(String databaseName) {
        DatabaseExistsRequest request = new DatabaseExistsRequest();
        request.setDatabaseName(databaseName);
        return readOnlyGateway.databaseExists(request).thenApply(DatabaseExistsResponse::isExists);
    }

    @Override
    public CompletableFuture<List<String>> listDatabases() {
        ListDatabasesRequest request = new ListDatabasesRequest();
        return readOnlyGateway
                .listDatabases(request)
                .thenApply(ListDatabasesResponse::getDatabaseNamesList);
    }

    @Override
    public CompletableFuture<List<DatabaseSummary>> listDatabaseSummaries() {
        ListDatabasesRequest request = new ListDatabasesRequest().setIncludeSummary(true);
        return readOnlyGateway
                .listDatabases(request)
                .thenApply(ClientRpcMessageUtils::toDatabaseSummaries);
    }

    @Override
    public CompletableFuture<Void> createTable(
            TablePath tablePath, TableDescriptor tableDescriptor, boolean ignoreIfExists) {
        tablePath.validate();
        CreateTableRequest request = new CreateTableRequest();
        request.setTableJson(tableDescriptor.toJsonBytes())
                .setIgnoreIfExists(ignoreIfExists)
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return gateway.createTable(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<TableInfo> createTableFromLake(
            TablePath tablePath, Map<String, String> options) {
        tablePath.validate();
        checkNotNull(options, "options must not be null");

        List<PbKeyValue> optionList = new ArrayList<>(options.size());
        for (Map.Entry<String, String> option : options.entrySet()) {
            optionList.add(
                    new PbKeyValue()
                            .setKey(checkNotNull(option.getKey(), "option key must not be null"))
                            .setValue(
                                    checkNotNull(
                                            option.getValue(), "option value must not be null")));
        }

        CreateTableFromLakeRequest request = new CreateTableFromLakeRequest();
        request.addAllOptions(optionList)
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return gateway.createTableFromLake(request)
                .thenApply(
                        response ->
                                ClientRpcMessageUtils.toTableInfo(
                                        tablePath, response.getTableInfo()));
    }

    @Override
    public CompletableFuture<Void> alterTable(
            TablePath tablePath, List<TableChange> tableChanges, boolean ignoreIfNotExists) {
        tablePath.validate();
        AlterTableRequest request =
                makeAlterTableRequest(tablePath, tableChanges, ignoreIfNotExists);
        return gateway.alterTable(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Void> alterDatabase(
            String databaseName, List<DatabaseChange> databaseChanges, boolean ignoreIfNotExists) {
        TablePath.validateDatabaseName(databaseName);
        AlterDatabaseRequest request =
                makeAlterDatabaseRequest(databaseName, databaseChanges, ignoreIfNotExists);
        return gateway.alterDatabase(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<TableInfo> getTableInfo(TablePath tablePath) {
        GetTableInfoRequest request = new GetTableInfoRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return readOnlyGateway
                .getTableInfo(request)
                .thenApply(
                        r ->
                                toTableInfo(
                                        tablePath,
                                        r.getTableId(),
                                        r.getSchemaId(),
                                        r.getTableJson(),
                                        // For backward compatibility, results returned by old
                                        // clusters do not include the remote data dir
                                        r.hasRemoteDataDir() ? r.getRemoteDataDir() : null,
                                        r.getCreatedTime(),
                                        r.getModifiedTime(),
                                        r.hasBucketCountEpoch() ? r.getBucketCountEpoch() : 0L));
    }

    @Override
    public CompletableFuture<List<BucketInfo>> describeBuckets(TablePath tablePath) {
        tablePath.validate();
        DescribeBucketsRequest request = new DescribeBucketsRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return readOnlyGateway
                .describeBuckets(request)
                .thenApply(ClientRpcMessageUtils::toBucketInfos);
    }

    @Override
    public CompletableFuture<List<BucketInfo>> describeBuckets(
            TablePath tablePath, PartitionSpec partitionSpec) {
        tablePath.validate();
        checkNotNull(partitionSpec, "partitionSpec must not be null");
        DescribeBucketsRequest request = new DescribeBucketsRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        request.setPartitionSpec(makePbPartitionSpec(partitionSpec));
        return readOnlyGateway
                .describeBuckets(request)
                .thenApply(ClientRpcMessageUtils::toBucketInfos);
    }

    @Override
    public CompletableFuture<Void> dropTable(TablePath tablePath, boolean ignoreIfNotExists) {
        DropTableRequest request = new DropTableRequest();
        request.setIgnoreIfNotExists(ignoreIfNotExists)
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return gateway.dropTable(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Boolean> tableExists(TablePath tablePath) {
        TableExistsRequest request = new TableExistsRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return readOnlyGateway.tableExists(request).thenApply(TableExistsResponse::isExists);
    }

    @Override
    public CompletableFuture<List<String>> listTables(String databaseName) {
        ListTablesRequest request = new ListTablesRequest();
        request.setDatabaseName(databaseName);
        return readOnlyGateway.listTables(request).thenApply(ListTablesResponse::getTableNamesList);
    }

    @Override
    public CompletableFuture<List<PartitionInfo>> listPartitionInfos(TablePath tablePath) {
        return listPartitionInfos(tablePath, null, false);
    }

    @Override
    public CompletableFuture<List<PartitionInfo>> listPartitionInfos(
            TablePath tablePath, boolean includeSystemPartitions) {
        return listPartitionInfos(tablePath, null, includeSystemPartitions);
    }

    @Override
    public CompletableFuture<List<PartitionInfo>> listPartitionInfos(
            TablePath tablePath, PartitionSpec partitionSpec) {
        return listPartitionInfos(tablePath, partitionSpec, false);
    }

    private CompletableFuture<List<PartitionInfo>> listPartitionInfos(
            TablePath tablePath,
            @Nullable PartitionSpec partitionSpec,
            boolean includeSystemPartitions) {
        ListPartitionInfosRequest request = new ListPartitionInfosRequest();
        request.setTablePath(
                new PbTablePath()
                        .setDatabaseName(tablePath.getDatabaseName())
                        .setTableName(tablePath.getTableName()));
        if (partitionSpec != null) {
            request.setPartialPartitionSpec(makePbPartitionSpec(partitionSpec));
        }
        if (includeSystemPartitions) {
            request.setIncludeSystemPartitions(true);
        }

        return readOnlyGateway
                .listPartitionInfos(request)
                .thenCompose(
                        response ->
                                handleListPartitionInfosResponse(
                                        tablePath, includeSystemPartitions, response));
    }

    @VisibleForTesting
    CompletableFuture<List<PartitionInfo>> handleListPartitionInfosResponse(
            TablePath tablePath,
            boolean includeSystemPartitions,
            ListPartitionInfosResponse response) {
        boolean allHaveBucketCount =
                response.getPartitionsInfosList().stream()
                        .allMatch(PbPartitionInfo::hasBucketCount);
        boolean systemPartitionsIncluded =
                response.hasSystemPartitionsIncluded() && response.isSystemPartitionsIncluded();
        if (allHaveBucketCount && (!includeSystemPartitions || systemPartitionsIncluded)) {
            return CompletableFuture.completedFuture(
                    ClientRpcMessageUtils.toPartitionInfos(response, -1));
        }
        return getTableInfo(tablePath)
                .thenCompose(
                        tableInfo -> {
                            int defaultBucketCount =
                                    allHaveBucketCount
                                            ? -1
                                            : ClientUtils.fallbackBucketCountOrFail(
                                                    tableInfo, tablePath);
                            List<PartitionInfo> partitionInfos =
                                    ClientRpcMessageUtils.toPartitionInfos(
                                            response, defaultBucketCount);
                            if (includeSystemPartitions && !systemPartitionsIncluded) {
                                return appendLegacyHistoricalPartition(tableInfo, partitionInfos);
                            }
                            return CompletableFuture.completedFuture(partitionInfos);
                        });
    }

    private CompletableFuture<List<PartitionInfo>> appendLegacyHistoricalPartition(
            TableInfo tableInfo, List<PartitionInfo> partitionInfos) {
        if (!tableInfo.getTableConfig().isHistoricalPartitionEnabled()
                || partitionInfos.stream()
                        .anyMatch(
                                partitionInfo ->
                                        HISTORICAL_PARTITION_VALUE.equals(
                                                partitionInfo.getPartitionName()))) {
            return CompletableFuture.completedFuture(partitionInfos);
        }

        TablePath tablePath = tableInfo.getTablePath();
        PhysicalTablePath historicalPartitionPath =
                PhysicalTablePath.of(tablePath, HISTORICAL_PARTITION_VALUE);
        Cluster cluster = metadataUpdater.getCluster();
        // A cached partition may belong to a previous table with the same name.
        Optional<Long> historicalPartitionId =
                cluster.getTableId(tablePath)
                        .filter(tableId -> tableId == tableInfo.getTableId())
                        .flatMap(ignored -> cluster.getPartitionId(historicalPartitionPath));
        CompletableFuture<Optional<Long>> partitionIdFuture;
        if (historicalPartitionId.isPresent()) {
            partitionIdFuture = CompletableFuture.completedFuture(historicalPartitionId);
        } else {
            partitionIdFuture =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    Cluster refreshedCluster =
                                            sendMetadataRequestAndRebuildCluster(
                                                    readOnlyGateway,
                                                    true,
                                                    cluster,
                                                    Collections.singleton(tablePath),
                                                    Collections.singleton(historicalPartitionPath),
                                                    null);
                                    return refreshedCluster.getPartitionId(historicalPartitionPath);
                                } catch (Exception e) {
                                    Throwable cause = ExceptionUtils.stripExecutionException(e);
                                    if (cause instanceof PartitionNotExistException) {
                                        return Optional.empty();
                                    }
                                    throw new FlussRuntimeException(
                                            "Failed to resolve historical partition for "
                                                    + tablePath,
                                            cause);
                                }
                            },
                            refreshExecutor);
        }
        return partitionIdFuture.thenApply(
                partitionId -> {
                    if (partitionId.isPresent()) {
                        partitionInfos.add(
                                new PartitionInfo(
                                        partitionId.get(),
                                        ResolvedPartitionSpec.fromPartitionName(
                                                tableInfo.getPartitionKeys(),
                                                HISTORICAL_PARTITION_VALUE),
                                        null,
                                        tableInfo.getNumBuckets()));
                    }
                    return partitionInfos;
                });
    }

    /**
     * Returns per-bucket remote log manifest path for the given table or partition.
     *
     * <p>Used by the orphan cleanup action to construct the active manifest path set without
     * relying on FS LIST + mtime selection.
     */
    @Override
    public CompletableFuture<List<RemoteLogManifestInfo>> listRemoteLogManifests(
            long tableId, @Nullable Long partitionId) {
        ListRemoteLogManifestsRequest request = new ListRemoteLogManifestsRequest();
        request.setTableId(tableId);
        if (partitionId != null) {
            request.setPartitionId(partitionId);
        }
        return gateway.listRemoteLogManifests(request)
                .thenApply(ClientRpcMessageUtils::toRemoteLogManifestInfos);
    }

    @Override
    public CompletableFuture<ActiveKvSnapshots> listKvSnapshots(
            long tableId, @Nullable Long partitionId) {
        return listKvSnapshotMetadata(tableId, partitionId, false)
                .thenApply(ClientRpcMessageUtils::toActiveKvSnapshots);
    }

    private CompletableFuture<ListKvSnapshotsResponse> listKvSnapshotMetadata(
            long tableId, @Nullable Long partitionId, boolean includeLogOffsets) {
        ListKvSnapshotsRequest request = new ListKvSnapshotsRequest();
        request.setTableId(tableId);
        if (partitionId != null) {
            request.setPartitionId(partitionId);
        }
        if (includeLogOffsets) {
            request.setIncludeLogOffsets(true);
        }
        return gateway.listKvSnapshots(request);
    }

    @Override
    public CompletableFuture<Void> createPartition(
            TablePath tablePath, PartitionSpec partitionSpec, boolean ignoreIfExists) {
        return gateway.createPartition(
                        makeCreatePartitionRequest(tablePath, partitionSpec, ignoreIfExists))
                .thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Void> dropPartition(
            TablePath tablePath, PartitionSpec partitionSpec, boolean ignoreIfNotExists) {
        return gateway.dropPartition(
                        makeDropPartitionRequest(tablePath, partitionSpec, ignoreIfNotExists))
                .thenApply(r -> null);
    }

    @Override
    public CompletableFuture<KvSnapshots> getLatestKvSnapshots(TablePath tablePath) {
        GetLatestKvSnapshotsRequest request = new GetLatestKvSnapshotsRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        return readOnlyGateway
                .getLatestKvSnapshots(request)
                .thenCompose(response -> selectReadableKvSnapshots(tablePath, response));
    }

    @Override
    public CompletableFuture<KvSnapshots> getLatestKvSnapshots(
            TablePath tablePath, String partitionName) {
        checkNotNull(partitionName, "partitionName");
        GetLatestKvSnapshotsRequest request = new GetLatestKvSnapshotsRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        request.setPartitionName(partitionName);
        return readOnlyGateway
                .getLatestKvSnapshots(request)
                .thenCompose(response -> selectReadableKvSnapshots(tablePath, response));
    }

    private CompletableFuture<KvSnapshots> selectReadableKvSnapshots(
            TablePath tablePath, GetLatestKvSnapshotsResponse response) {
        if (!response.hasHasSyncIndexes() || !response.isHasSyncIndexes()) {
            return CompletableFuture.completedFuture(ClientRpcMessageUtils.toKvSnapshots(response));
        }
        // Routing may refresh metadata synchronously. Keep it off the RPC callback thread and
        // compose the offset RPCs without blocking the metadata-refresh executor on their results.
        return CompletableFuture.completedFuture(response)
                .thenComposeAsync(
                        snapshots -> {
                            List<Integer> buckets =
                                    snapshots.getLatestSnapshotsList().stream()
                                            .map(PbKvSnapshot::getBucketId)
                                            .collect(Collectors.toList());
                            Long partitionId =
                                    snapshots.hasPartitionId() ? snapshots.getPartitionId() : null;
                            ListOffsetsResult latest =
                                    listOffsets(
                                            snapshots.getTableId(),
                                            partitionId,
                                            buckets,
                                            new OffsetSpec.LatestSpec(),
                                            tablePath);
                            ListOffsetsResult earliest =
                                    listOffsets(
                                            snapshots.getTableId(),
                                            partitionId,
                                            buckets,
                                            new OffsetSpec.EarliestSpec(),
                                            tablePath);
                            return latest.all()
                                    .thenCombine(
                                            earliest.all(),
                                            (visibleOffsets, startOffsets) -> {
                                                boolean latestReadable =
                                                        snapshots.getLatestSnapshotsList().stream()
                                                                .allMatch(
                                                                        snapshot -> {
                                                                            int bucket =
                                                                                    snapshot
                                                                                            .getBucketId();
                                                                            long start =
                                                                                    startOffsets
                                                                                            .get(
                                                                                                    bucket);
                                                                            if (!snapshot
                                                                                    .hasSnapshotId()) {
                                                                                return start == 0;
                                                                            }
                                                                            return isSnapshotReadable(
                                                                                    snapshot,
                                                                                    visibleOffsets
                                                                                            .get(
                                                                                                    bucket),
                                                                                    start);
                                                                        });
                                                if (latestReadable) {
                                                    return CompletableFuture.completedFuture(
                                                            ClientRpcMessageUtils.toKvSnapshots(
                                                                    snapshots));
                                                }
                                                return listKvSnapshotMetadata(
                                                                snapshots.getTableId(),
                                                                partitionId,
                                                                true)
                                                        .thenApply(
                                                                retained ->
                                                                        selectReadableKvSnapshots(
                                                                                snapshots,
                                                                                retained
                                                                                        .getActiveSnapshotsList(),
                                                                                visibleOffsets,
                                                                                startOffsets));
                                            })
                                    .thenCompose(selected -> selected);
                        },
                        refreshExecutor)
                .applyToEither(snapshotSelectionClosed, snapshots -> snapshots);
    }

    private static boolean isSnapshotReadable(
            PbKvSnapshot snapshot, long visibleOffset, long startOffset) {
        return snapshot.hasLogOffset()
                && snapshot.getLogOffset() <= visibleOffset
                && snapshot.getLogOffset() >= startOffset;
    }

    private static KvSnapshots selectReadableKvSnapshots(
            GetLatestKvSnapshotsResponse response,
            List<PbKvSnapshot> candidates,
            Map<Integer, Long> visibleOffsets,
            Map<Integer, Long> startOffsets) {
        Map<Integer, PbKvSnapshot> selected = new HashMap<>();
        for (PbKvSnapshot candidate : candidates) {
            int bucket = candidate.getBucketId();
            if (isSnapshotReadable(
                    candidate, visibleOffsets.get(bucket), startOffsets.get(bucket))) {
                PbKvSnapshot previous = selected.get(bucket);
                if (previous == null || candidate.getSnapshotId() > previous.getSnapshotId()) {
                    selected.put(bucket, candidate);
                }
            }
        }
        Map<Integer, Long> snapshotIds = new HashMap<>();
        Map<Integer, Long> logOffsets = new HashMap<>();
        for (PbKvSnapshot bucketSnapshot : response.getLatestSnapshotsList()) {
            int bucket = bucketSnapshot.getBucketId();
            PbKvSnapshot snapshot = selected.get(bucket);
            if (snapshot == null && startOffsets.get(bucket) > 0) {
                // TODO: Improve this rare case where no visible snapshot can bridge retained WAL.
                // Increasing kv.snapshot.num-retained and log TTL can keep a usable read history.
                throw new FlussRuntimeException(
                        "No readable KV snapshot and complete changelog history for bucket "
                                + new TableBucket(
                                        response.getTableId(),
                                        response.hasPartitionId()
                                                ? response.getPartitionId()
                                                : null,
                                        bucket)
                                + ". Increase kv.snapshot.num-retained and log TTL to retain a readable history.");
            }
            snapshotIds.put(bucket, snapshot == null ? null : snapshot.getSnapshotId());
            logOffsets.put(bucket, snapshot == null ? null : snapshot.getLogOffset());
        }
        return new KvSnapshots(
                response.getTableId(),
                response.hasPartitionId() ? response.getPartitionId() : null,
                snapshotIds,
                logOffsets);
    }

    @Override
    public CompletableFuture<KvSnapshotMetadata> getKvSnapshotMetadata(
            TableBucket bucket, long snapshotId) {
        GetKvSnapshotMetadataRequest request = new GetKvSnapshotMetadataRequest();
        if (bucket.getPartitionId() != null) {
            request.setPartitionId(bucket.getPartitionId());
        }
        request.setTableId(bucket.getTableId())
                .setBucketId(bucket.getBucket())
                .setSnapshotId(snapshotId);
        return readOnlyGateway
                .getKvSnapshotMetadata(request)
                .thenApply(ClientRpcMessageUtils::toKvSnapshotMetadata);
    }

    @Override
    public KvSnapshotLease createKvSnapshotLease(String leaseId, long leaseDurationMs) {
        return new KvSnapshotLeaseImpl(
                leaseId,
                leaseDurationMs,
                gateway,
                metadataUpdater::refreshClusterUntilAvailable,
                refreshExecutor);
    }

    @Override
    public CompletableFuture<LakeSnapshot> getLatestLakeSnapshot(TablePath tablePath) {
        GetLakeSnapshotRequest request = new GetLakeSnapshotRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());

        return readOnlyGateway
                .getLakeSnapshot(request)
                .thenApply(ClientRpcMessageUtils::toLakeTableSnapshotInfo);
    }

    @Override
    public CompletableFuture<LakeSnapshot> getLakeSnapshot(TablePath tablePath, long snapshotId) {
        GetLakeSnapshotRequest request = new GetLakeSnapshotRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        request.setSnapshotId(snapshotId);

        return readOnlyGateway
                .getLakeSnapshot(request)
                .thenApply(ClientRpcMessageUtils::toLakeTableSnapshotInfo);
    }

    @Override
    public CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(TablePath tablePath) {
        GetLakeSnapshotRequest request = new GetLakeSnapshotRequest();
        request.setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());
        request.setReadable(true);
        return readOnlyGateway
                .getLakeSnapshot(request)
                .thenApply(ClientRpcMessageUtils::toLakeTableSnapshotInfo);
    }

    @Override
    public ListOffsetsResult listOffsets(
            TablePath tablePath, Collection<Integer> buckets, OffsetSpec offsetSpec) {
        return listOffsets(PhysicalTablePath.of(tablePath), buckets, offsetSpec);
    }

    @Override
    public ListOffsetsResult listOffsets(
            TablePath tablePath,
            String partitionName,
            Collection<Integer> buckets,
            OffsetSpec offsetSpec) {
        return listOffsets(PhysicalTablePath.of(tablePath, partitionName), buckets, offsetSpec);
    }

    @Override
    public AlterConsumerGroupOffsetsResult alterConsumerGroupOffsets(
            String groupId, Map<TableBucket, OffsetMetadata> newOffsets) {
        checkNotNull(groupId, "groupId must not be null");
        checkNotNull(newOffsets, "newOffsets must not be null");
        Map<TableBucket, CompletableFuture<Void>> futures = new HashMap<>();
        for (TableBucket tableBucket : newOffsets.keySet()) {
            futures.put(tableBucket, new CompletableFuture<>());
        }
        if (futures.isEmpty()) {
            return new AlterConsumerGroupOffsetsResult(futures);
        }
        CommitConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeCommitConsumerOffsetsRequest(groupId, newOffsets);
        groupOwnerGateway(groupId)
                .thenCompose(owner -> owner.commitConsumerOffsets(request))
                .whenComplete(
                        (response, failure) -> {
                            if (failure != null) {
                                futures.values()
                                        .forEach(future -> future.completeExceptionally(failure));
                                return;
                            }
                            Map<TableBucket, ApiError> errors =
                                    ClientRpcMessageUtils.toCommitConsumerOffsetsErrors(response);
                            futures.forEach(
                                    (tableBucket, future) -> {
                                        ApiError error = errors.get(tableBucket);
                                        if (error == null) {
                                            future.completeExceptionally(
                                                    new FlussRuntimeException(
                                                            "AlterConsumerOffsets response is "
                                                                    + "missing bucket "
                                                                    + tableBucket));
                                        } else if (error.isFailure()) {
                                            future.completeExceptionally(error.exception());
                                        } else {
                                            future.complete(null);
                                        }
                                    });
                        });
        return new AlterConsumerGroupOffsetsResult(futures);
    }

    @Override
    public CompletableFuture<Map<TableBucket, OffsetMetadata>> listConsumerGroupOffsets(
            String groupId) {
        return listConsumerGroupOffsets(groupId, (Set<TableBucket>) null);
    }

    @Override
    public CompletableFuture<Map<TableBucket, OffsetMetadata>> listConsumerGroupOffsets(
            String groupId, Set<TableBucket> buckets) {
        checkNotNull(groupId, "groupId must not be null");
        if (buckets != null && buckets.isEmpty()) {
            return CompletableFuture.completedFuture(Collections.emptyMap());
        }
        GetConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeGetConsumerOffsetsRequest(groupId, buckets);
        return groupOwnerGateway(groupId)
                .thenCompose(owner -> owner.getConsumerOffsets(request))
                .thenApply(ClientRpcMessageUtils::toConsumerOffsets);
    }

    @Override
    public CompletableFuture<Collection<String>> listConsumerGroups() {
        return getServerNodes().thenCompose(this::listConsumerGroupsOnServers);
    }

    private CompletableFuture<Collection<String>> listConsumerGroupsOnServers(
            List<ServerNode> serverNodes) {
        List<CompletableFuture<List<String>>> requests = new ArrayList<>();
        for (ServerNode server : serverNodes) {
            if (server.serverType() != ServerType.TABLET_SERVER) {
                continue;
            }
            TabletServerGateway tabletServer = metadataUpdater.newTabletServerClientForNode(server);
            requests.add(
                    tabletServer
                            .listConsumerGroups(new ListConsumerGroupsRequest())
                            .thenApply(
                                    response -> {
                                        List<String> groups = new ArrayList<>();
                                        for (PbListedGroup group : response.getGroupsList()) {
                                            groups.add(group.getGroupId());
                                        }
                                        return groups;
                                    }));
        }
        if (requests.isEmpty()) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        return CompletableFuture.allOf(requests.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            Set<String> groups = new HashSet<>();
                            for (CompletableFuture<List<String>> request : requests) {
                                groups.addAll(request.join());
                            }
                            return groups;
                        });
    }

    @Override
    public DeleteConsumerGroupsResult deleteConsumerGroups(Collection<String> groupIds) {
        checkNotNull(groupIds, "groupIds must not be null");
        Set<String> uniqueGroupIds = new HashSet<>();
        for (String groupId : groupIds) {
            uniqueGroupIds.add(GroupId.of(groupId).getGroupId());
        }
        Map<String, CompletableFuture<Void>> results = new HashMap<>();
        for (String groupId : uniqueGroupIds) {
            DeleteConsumerGroupsRequest request = new DeleteConsumerGroupsRequest();
            request.addGroup(groupId);
            CompletableFuture<Void> result =
                    groupOwnerGateway(groupId)
                            .thenCompose(owner -> owner.deleteConsumerGroups(request))
                            .thenApply(
                                    response -> {
                                        Map<String, ApiError> errors =
                                                ClientRpcMessageUtils.toDeleteConsumerGroupsErrors(
                                                        response);
                                        ApiError error = errors.get(groupId);
                                        if (error == null) {
                                            throw new FlussRuntimeException(
                                                    "DeleteConsumerGroups response is missing "
                                                            + "group "
                                                            + groupId);
                                        }
                                        if (error.isFailure()) {
                                            throw error.exception();
                                        }
                                        return null;
                                    });
            results.put(groupId, result);
        }
        return new DeleteConsumerGroupsResult(results);
    }

    @Override
    public DeleteConsumerGroupOffsetsResult deleteConsumerGroupOffsets(
            String groupId, Set<TableBucket> buckets) {
        checkNotNull(groupId, "groupId must not be null");
        checkNotNull(buckets, "buckets must not be null");
        Map<TableBucket, CompletableFuture<Void>> results = new HashMap<>();
        for (TableBucket bucket : buckets) {
            results.put(checkNotNull(bucket, "bucket must not be null"), new CompletableFuture<>());
        }
        if (results.isEmpty()) {
            return new DeleteConsumerGroupOffsetsResult(results);
        }

        DeleteConsumerOffsetsRequest request =
                ClientRpcMessageUtils.makeDeleteConsumerOffsetsRequest(groupId, buckets);
        groupOwnerGateway(groupId)
                .thenCompose(owner -> owner.deleteConsumerOffsets(request))
                .whenComplete(
                        (response, failure) -> {
                            if (failure != null) {
                                results.values()
                                        .forEach(future -> future.completeExceptionally(failure));
                                return;
                            }
                            Map<TableBucket, ApiError> errors =
                                    ClientRpcMessageUtils.toDeleteConsumerOffsetsErrors(response);
                            results.forEach(
                                    (bucket, future) -> {
                                        ApiError error = errors.getOrDefault(bucket, ApiError.NONE);
                                        if (error.isFailure()) {
                                            future.completeExceptionally(error.exception());
                                        } else {
                                            future.complete(null);
                                        }
                                    });
                        });
        return new DeleteConsumerGroupOffsetsResult(results);
    }

    private CompletableFuture<TabletServerGateway> groupOwnerGateway(String groupId) {
        ServerNode discoveryNode = metadataUpdater.getRandomTabletServer();
        if (discoveryNode == null) {
            return failedFuture(
                    new ConsumerGroupOwnerNotAvailableException(
                            "No tablet server is known while discovering owner for " + groupId));
        }
        TabletServerGateway discoveryGateway =
                metadataUpdater.newTabletServerClientForNode(discoveryNode.id());
        if (discoveryGateway == null) {
            return failedFuture(
                    new ConsumerGroupOwnerNotAvailableException(
                            "No gateway is available while discovering owner for " + groupId));
        }
        return discoveryGateway
                .findConsumerGroupOwner(new FindConsumerGroupOwnerRequest().setGroupId(groupId))
                .thenApply(
                        response -> {
                            if (response == null || !response.hasOwner()) {
                                throw new ConsumerGroupOwnerNotAvailableException(
                                        "FindConsumerGroupOwner returned no owner for " + groupId);
                            }
                            ServerNode owner =
                                    new ServerNode(
                                            response.getOwner().getNodeId(),
                                            response.getOwner().getHost(),
                                            response.getOwner().getPort(),
                                            ServerType.TABLET_SERVER);
                            TabletServerGateway gateway =
                                    metadataUpdater.newTabletServerClientForNode(owner);
                            if (gateway == null) {
                                throw new ConsumerGroupOwnerNotAvailableException(
                                        "No gateway is available for group owner " + owner.id());
                            }
                            return gateway;
                        });
    }

    private static <T> CompletableFuture<T> failedFuture(Throwable failure) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(failure);
        return future;
    }

    @Override
    public CompletableFuture<TableStats> getTableStats(TablePath tablePath) {
        metadataUpdater.updateTableOrPartitionMetadata(tablePath, null);
        TableInfo tableInfo = getTableInfo(tablePath).join();
        try {
            int tableBucketCount = tableInfo.getNumBuckets();
            List<PartitionInfo> partitionInfos;
            if (tableInfo.isPartitioned()) {
                partitionInfos = listPartitionInfos(tablePath).get();
            } else {
                partitionInfos = Collections.singletonList(null);
            }

            long tableId = tableInfo.getTableId();
            Map<TableBucket, CompletableFuture<Long>> bucketToRowCountMap = new HashMap<>();
            for (PartitionInfo partitionInfo : partitionInfos) {
                int bucketCount =
                        PartitionInfo.bucketCountOrDefault(partitionInfo, tableBucketCount);
                Long partitionId = partitionInfo == null ? null : partitionInfo.getPartitionId();
                for (int bucket = 0; bucket < bucketCount; bucket++) {
                    TableBucket tableBucket = new TableBucket(tableId, partitionId, bucket);
                    bucketToRowCountMap.put(tableBucket, new CompletableFuture<>());
                }
            }

            Map<Integer, GetTableStatsRequest> requestMap =
                    prepareTableStatsRequests(
                            metadataUpdater, bucketToRowCountMap.keySet(), tablePath);
            sendTableStatsRequest(metadataUpdater, tableId, requestMap, bucketToRowCountMap);
            return FutureUtils.combineAll(bucketToRowCountMap.values())
                    .thenApply(
                            counts -> {
                                long totalRowCount = counts.stream().reduce(0L, Long::sum);
                                return new TableStats(totalRowCount);
                            });
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format("Failed to get row count for the table '%s'.", tablePath), e);
        }
    }

    private ListOffsetsResult listOffsets(
            PhysicalTablePath physicalTablePath,
            Collection<Integer> buckets,
            OffsetSpec offsetSpec) {
        Long partitionId = null;
        metadataUpdater.updateTableOrPartitionMetadata(physicalTablePath.getTablePath(), null);
        TableInfo tableInfo = getTableInfo(physicalTablePath.getTablePath()).join();

        // if partition name is not null, we need to check and update partition metadata
        if (physicalTablePath.getPartitionName() != null) {
            metadataUpdater.updatePhysicalTableMetadata(Collections.singleton(physicalTablePath));
            partitionId = metadataUpdater.getPartitionIdOrElseThrow(physicalTablePath);
        }
        return listOffsets(
                tableInfo.getTableId(), partitionId, buckets, offsetSpec, tableInfo.getTablePath());
    }

    private ListOffsetsResult listOffsets(
            long tableId,
            @Nullable Long partitionId,
            Collection<Integer> buckets,
            OffsetSpec offsetSpec,
            TablePath tablePath) {
        Map<Integer, ListOffsetsRequest> requestMap =
                prepareListOffsetsRequests(
                        metadataUpdater, tableId, partitionId, buckets, offsetSpec, tablePath);

        Map<Integer, CompletableFuture<Long>> resultMap = new ConcurrentHashMap<>();
        for (int bucket : buckets) {
            resultMap.put(bucket, new CompletableFuture<>());
        }
        sendListOffsetsRequest(metadataUpdater, requestMap, resultMap);
        return new ListOffsetsResult(resultMap);
    }

    @Override
    public CompletableFuture<Collection<AclBinding>> listAcls(AclBindingFilter aclBindingFilter) {
        CompletableFuture<Collection<AclBinding>> future = new CompletableFuture<>();
        ListAclsRequest listAclsRequest =
                new ListAclsRequest().setAclFilter(toPbAclFilter(aclBindingFilter));

        gateway.listAcls(listAclsRequest)
                .whenComplete(
                        (r, t) -> {
                            if (t != null) {
                                future.completeExceptionally(t);
                            } else {
                                future.complete(toAclBindings(r.getAclsList()));
                            }
                        });
        return future;
    }

    @Override
    public CreateAclsResult createAcls(Collection<AclBinding> aclBindings) {
        CreateAclsResult result = new CreateAclsResult(aclBindings);
        CreateAclsRequest createAclsRequest =
                new CreateAclsRequest().addAllAcls(toPbAclInfos(aclBindings));

        gateway.createAcls(createAclsRequest)
                .whenComplete(
                        (r, t) -> {
                            if (t != null) {
                                result.completeExceptionally(t);
                            } else {
                                result.complete(r.getAclResList());
                            }
                        });
        return result;
    }

    @Override
    public DropAclsResult dropAcls(Collection<AclBindingFilter> filters) {
        DropAclsResult result = new DropAclsResult(filters);
        DropAclsRequest dropAclsRequest =
                new DropAclsRequest()
                        .addAllAclFilters(toPbAclBindingFilters(result.values().keySet()));
        gateway.dropAcls(dropAclsRequest)
                .whenComplete(
                        (r, t) -> {
                            if (t != null) {
                                result.completeExceptionally(t);
                            } else {
                                result.complete(r.getFilterResultsList());
                            }
                        });
        return result;
    }

    @Override
    public CompletableFuture<Collection<ConfigEntry>> describeClusterConfigs() {
        CompletableFuture<Collection<ConfigEntry>> future = new CompletableFuture<>();
        DescribeClusterConfigsRequest request = new DescribeClusterConfigsRequest();
        gateway.describeClusterConfigs(request)
                .whenComplete(
                        (r, t) -> {
                            if (t != null) {
                                future.completeExceptionally(t);
                            } else {
                                future.complete(toConfigEntries(r.getConfigsList()));
                            }
                        });
        return future;
    }

    @Override
    public CompletableFuture<Void> alterClusterConfigs(Collection<AlterConfig> configs) {
        CompletableFuture<Void> future = new CompletableFuture<>();

        AlterClusterConfigsRequest request = new AlterClusterConfigsRequest();
        for (AlterConfig alterConfig : configs) {
            PbAlterConfig pBAlterConfig =
                    request.addAlterConfig()
                            .setConfigKey(alterConfig.key())
                            .setOpType(alterConfig.opType().value);
            if (alterConfig.value() != null) {
                pBAlterConfig.setConfigValue(alterConfig.value());
            }
        }
        gateway.alterClusterConfigs(request)
                .whenComplete(
                        (r, t) -> {
                            if (t != null) {
                                future.completeExceptionally(t);
                            } else {
                                future.complete(null);
                            }
                        });

        return future;
    }

    @Override
    public CompletableFuture<Void> addServerTag(List<Integer> tabletServers, ServerTag serverTag) {
        AddServerTagRequest request = new AddServerTagRequest().setServerTag(serverTag.value);
        tabletServers.forEach(request::addServerId);
        return gateway.addServerTag(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Void> removeServerTag(
            List<Integer> tabletServers, ServerTag serverTag) {
        RemoveServerTagRequest request = new RemoveServerTagRequest().setServerTag(serverTag.value);
        tabletServers.forEach(request::addServerId);
        return gateway.removeServerTag(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Void> addServerTagByRack(List<String> racks, ServerTag serverTag) {
        validateRackRequest(racks, serverTag);
        AddServerTagByRackRequest request =
                new AddServerTagByRackRequest().addAllRacks(racks).setServerTag(serverTag.value);
        return gateway.addServerTagByRack(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<Void> removeServerTagByRack(List<String> racks, ServerTag serverTag) {
        validateRackRequest(racks, serverTag);
        RemoveServerTagByRackRequest request =
                new RemoveServerTagByRackRequest().addAllRacks(racks).setServerTag(serverTag.value);
        return gateway.removeServerTagByRack(request).thenApply(r -> null);
    }

    @Override
    public CompletableFuture<String> rebalance(List<GoalType> priorityGoals) {
        RebalanceRequest request = new RebalanceRequest();
        priorityGoals.forEach(goal -> request.addGoal(goal.value));
        return gateway.rebalance(request).thenApply(RebalanceResponse::getRebalanceId);
    }

    @Override
    public CompletableFuture<Optional<RebalanceProgress>> listRebalanceProgress(
            @Nullable String rebalanceId) {
        ListRebalanceProgressRequest request = new ListRebalanceProgressRequest();

        if (rebalanceId != null) {
            request.setRebalanceId(rebalanceId);
        }

        return gateway.listRebalanceProgress(request)
                .thenApply(ClientRpcMessageUtils::toRebalanceProgress);
    }

    @Override
    public CompletableFuture<Void> cancelRebalance(@Nullable String rebalanceId) {
        CancelRebalanceRequest request = new CancelRebalanceRequest();

        if (rebalanceId != null) {
            request.setRebalanceId(rebalanceId);
        }

        return gateway.cancelRebalance(request).thenApply(r -> null);
    }

    // ==================================================================================
    // Producer Offset Management APIs (for Exactly-Once Semantics)
    // ==================================================================================

    @Override
    public CompletableFuture<RegisterResult> registerProducerOffsets(
            String producerId, Map<TableBucket, Long> offsets) {
        checkNotNull(producerId, "producerId must not be null");
        checkNotNull(offsets, "offsets must not be null");

        return gateway.registerProducerOffsets(
                        makeRegisterProducerOffsetsRequest(producerId, offsets))
                .thenApply(
                        response -> {
                            int code =
                                    response.hasResult()
                                            ? response.getResult()
                                            : RegisterResult.CREATED.getCode();
                            return RegisterResult.fromCode(code);
                        });
    }

    @Override
    public CompletableFuture<ProducerOffsetsResult> getProducerOffsets(String producerId) {
        checkNotNull(producerId, "producerId must not be null");

        GetProducerOffsetsRequest request = new GetProducerOffsetsRequest();
        request.setProducerId(producerId);

        return gateway.getProducerOffsets(request)
                .thenApply(ClientRpcMessageUtils::toProducerOffsetsResult);
    }

    @Override
    public CompletableFuture<Void> deleteProducerOffsets(String producerId) {
        checkNotNull(producerId, "producerId must not be null");

        DeleteProducerOffsetsRequest request = new DeleteProducerOffsetsRequest();
        request.setProducerId(producerId);

        return gateway.deleteProducerOffsets(request).thenApply(r -> null);
    }

    @Override
    public void close() {
        snapshotSelectionClosed.completeExceptionally(
                new IllegalStateException("Admin closed during KV snapshot selection."));
        // Stop the metadata-refresh executor; any in-flight refresh will be interrupted, which
        // refreshClusterUntilAvailable handles by surfacing the InterruptedException upward.
        refreshExecutor.shutdownNow();
    }

    private static Map<Integer, GetTableStatsRequest> prepareTableStatsRequests(
            MetadataUpdater metadataUpdater, Collection<TableBucket> buckets, TablePath tablePath) {
        Map<Integer, List<TableBucket>> nodeForBucketList = new HashMap<>();
        for (TableBucket tb : buckets) {
            int leader = metadataUpdater.leaderFor(tablePath, tb);
            nodeForBucketList.computeIfAbsent(leader, k -> new ArrayList<>()).add(tb);
        }

        Map<Integer, GetTableStatsRequest> requests = new HashMap<>();
        nodeForBucketList.forEach(
                (leader, tbs) ->
                        requests.put(
                                leader,
                                makeGetTableStatsRequest(tbs, metadataUpdater.getCluster())));
        return requests;
    }

    private static void sendTableStatsRequest(
            MetadataUpdater metadataUpdater,
            long tableId,
            Map<Integer, GetTableStatsRequest> leaderToRequestMap,
            Map<TableBucket, CompletableFuture<Long>> bucketToRowCountMap) {
        leaderToRequestMap.forEach(
                (leader, request) -> {
                    TabletServerGateway gateway =
                            metadataUpdater.newTabletServerClientForNode(leader);
                    if (gateway == null) {
                        throw new LeaderNotAvailableException(
                                "Server " + leader + " is not found in metadata cache.");
                    } else {
                        gateway.getTableStats(request)
                                .whenComplete(
                                        (response, t) ->
                                                handleTableStatsResponse(
                                                        response, t, tableId, bucketToRowCountMap));
                    }
                });
    }

    private static void handleTableStatsResponse(
            GetTableStatsResponse response,
            Throwable t,
            long tableId,
            Map<TableBucket, CompletableFuture<Long>> bucketToRowCountMap) {
        if (t != null) {
            // fail all futures to fail fast
            bucketToRowCountMap.values().forEach(f -> f.completeExceptionally(t));
            return;
        }
        for (PbTableStatsRespForBucket resp : response.getBucketsRespsList()) {
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            resp.hasPartitionId() ? resp.getPartitionId() : null,
                            resp.getBucketId());
            if (resp.hasErrorCode()) {
                bucketToRowCountMap
                        .get(tb)
                        .completeExceptionally(ApiError.fromErrorMessage(resp).exception());
            } else {
                bucketToRowCountMap.get(tb).complete(resp.getRowCount());
            }
        }
    }

    private static Map<Integer, ListOffsetsRequest> prepareListOffsetsRequests(
            MetadataUpdater metadataUpdater,
            long tableId,
            @Nullable Long partitionId,
            Collection<Integer> buckets,
            OffsetSpec offsetSpec,
            TablePath tablePath) {
        Map<Integer, List<Integer>> nodeForBucketList = new HashMap<>();
        for (Integer bucketId : buckets) {
            int leader =
                    metadataUpdater.leaderFor(
                            tablePath, new TableBucket(tableId, partitionId, bucketId));
            nodeForBucketList.computeIfAbsent(leader, k -> new ArrayList<>()).add(bucketId);
        }

        Map<Integer, ListOffsetsRequest> listOffsetsRequests = new HashMap<>();
        nodeForBucketList.forEach(
                (leader, ids) ->
                        listOffsetsRequests.put(
                                leader,
                                makeListOffsetsRequest(
                                        tableId,
                                        partitionId,
                                        ids,
                                        offsetSpec,
                                        metadataUpdater.getCluster())));
        return listOffsetsRequests;
    }

    @VisibleForTesting
    static void sendListOffsetsRequest(
            MetadataUpdater metadataUpdater,
            Map<Integer, ListOffsetsRequest> leaderToRequestMap,
            Map<Integer, CompletableFuture<Long>> bucketToOffsetMap) {
        leaderToRequestMap.forEach(
                (leader, request) -> {
                    TabletServerGateway gateway =
                            metadataUpdater.newTabletServerClientForNode(leader);
                    if (gateway == null) {
                        throw new LeaderNotAvailableException(
                                "Server " + leader + " is not found in metadata cache.");
                    } else {
                        gateway.listOffsets(request)
                                .whenComplete(
                                        (response, t) ->
                                                handleListOffsetsResponse(
                                                        bucketToOffsetMap, response, t));
                    }
                });
    }

    private static void handleListOffsetsResponse(
            Map<Integer, CompletableFuture<Long>> bucketToOffsetMap,
            ListOffsetsResponse response,
            Throwable t) {
        // fail all futures to fail fast
        if (t != null) {
            bucketToOffsetMap.values().forEach(f -> f.completeExceptionally(t));
            return;
        }
        for (PbListOffsetsRespForBucket resp : response.getBucketsRespsList()) {
            if (resp.hasErrorCode()) {
                bucketToOffsetMap
                        .get(resp.getBucketId())
                        .completeExceptionally(ApiError.fromErrorMessage(resp).exception());
            } else {
                bucketToOffsetMap.get(resp.getBucketId()).complete(resp.getOffset());
            }
        }
    }

    private static TableInfo toTableInfo(
            TablePath tablePath,
            long tableId,
            int schemaId,
            byte[] tableJson,
            @Nullable String remoteDataDir,
            long createdTime,
            long modifiedTime,
            long bucketCountEpoch) {
        return TableInfo.of(
                tablePath,
                tableId,
                schemaId,
                TableDescriptor.fromJsonBytes(tableJson),
                remoteDataDir,
                createdTime,
                modifiedTime,
                bucketCountEpoch);
    }

    @Override
    public CompletableFuture<ClusterHealth> getClusterHealth() {
        return gateway.getClusterHealth(new GetClusterHealthRequest())
                .thenApply(ClientRpcMessageUtils::toClusterHealth);
    }

    @Override
    public CompletableFuture<ClusterDescription> describeCluster() {
        return retryableCoordinatorGateway
                .describeCluster(new DescribeClusterRequest())
                .thenApply(ClientRpcMessageUtils::toClusterDescription);
    }

    @VisibleForTesting
    public AdminGateway getAdminGateway() {
        return gateway;
    }

    @VisibleForTesting
    public AdminReadOnlyGateway getAdminReadOnlyGateway() {
        return readOnlyGateway;
    }

    private static void validateRackRequest(List<String> racks, ServerTag serverTag) {
        checkNotNull(serverTag, "serverTag must not be null");
        checkNotNull(racks, "racks must not be null");
        checkArgument(!racks.isEmpty(), "racks must not be empty");
        for (String rack : racks) {
            checkArgument(
                    !isNullOrWhitespaceOnly(rack),
                    "rack element must not be null, empty, or whitespace-only");
        }
    }
}
