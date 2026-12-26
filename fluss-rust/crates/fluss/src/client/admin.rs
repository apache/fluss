// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::admin_gateway::{GatewayTarget, RetryableGateway};
use crate::client::metadata::Metadata;
use crate::cluster::{Cluster, ServerNode};
use crate::metadata::{
    AclFilter, AclInfo, AcquireKvSnapshotLeaseResult, ActiveKvSnapshots, AlterConfig,
    AlterTableChanges, BucketStatsRequest, ClusterHealth, CreateAclResult, DatabaseDescriptor,
    DatabaseInfo, DatabaseSummary, DescribeConfig, DropAclsFilterResult, GoalType, JsonSerde,
    KvSnapshotLeaseForTable, KvSnapshotMetadata, LakeSnapshot, LakeSnapshotInfo, LatestKvSnapshots,
    PartitionInfo, PartitionSpec, PhysicalTablePath, ProducerOffsets, ProducerTableOffsets,
    RebalanceProgress, RegisterProducerResult, RemoteLogManifestEntry, Schema, SchemaInfo,
    ServerTag, TableBucket, TableDescriptor, TableInfo, TableOrPartition, TablePath, TableStats,
};
use crate::rpc::RpcClient;
use crate::rpc::message::{
    AcquireKvSnapshotLeaseRequest, AddServerTagRequest, AlterClusterConfigsRequest,
    AlterDatabaseRequest, AlterTableRequest, CancelRebalanceRequest, CreateAclsRequest,
    CreateDatabaseRequest, CreatePartitionRequest, CreateTableRequest, DatabaseExistsRequest,
    DeleteProducerOffsetsRequest, DescribeClusterConfigsRequest, DropAclsRequest,
    DropDatabaseRequest, DropKvSnapshotLeaseRequest, DropPartitionRequest, DropTableRequest,
    GetClusterHealthRequest, GetDatabaseInfoRequest, GetKvSnapshotMetadataRequest,
    GetLakeSnapshotRequest, GetLatestKvSnapshotsRequest, GetLatestLakeSnapshotRequest,
    GetProducerOffsetsRequest, GetTableRequest, GetTableSchemaRequestMsg, GetTableStatsRequest,
    ListAclsRequest, ListDatabaseSummariesRequest, ListDatabasesRequest, ListKvSnapshotsRequest,
    ListPartitionInfosRequest, ListRebalanceProgressRequest, ListRemoteLogManifestsRequest,
    ListTablesRequest, RebalanceRequest, RegisterProducerOffsetsRequest,
    ReleaseKvSnapshotLeaseRequest, RemoveServerTagRequest, TableExistsRequest,
};
use crate::rpc::message::{ListOffsetsRequest, OffsetSpec};

use crate::error::{Error, Result};
use crate::proto::GetTableInfoResponse;
use crate::{BucketId, PartitionId, SnapshotId, TableId};
use futures::future::try_join_all;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::task::JoinHandle;

fn parse_table_descriptor(bytes: &[u8]) -> Result<TableDescriptor> {
    let node = serde_json::from_slice(bytes).map_err(|e| Error::JsonSerdeError {
        message: format!("Failed to parse table_json: {e}"),
    })?;
    TableDescriptor::deserialize_json(&node)
}

pub struct FlussAdmin {
    pub(super) offset_request_timeout: std::time::Duration,
    metadata: Arc<Metadata>,
    rpc_client: Arc<RpcClient>,
    tablet_gateway: RetryableGateway,
    coordinator_gateway: RetryableGateway,
}

impl FlussAdmin {
    pub fn new(connections: Arc<RpcClient>, metadata: Arc<Metadata>) -> Self {
        FlussAdmin {
            offset_request_timeout: crate::client::consumer_offsets::DEFAULT_OFFSET_REQUEST_TIMEOUT,
            tablet_gateway: RetryableGateway::new(
                GatewayTarget::TabletServer,
                metadata.clone(),
                connections.clone(),
            ),
            coordinator_gateway: RetryableGateway::new(
                GatewayTarget::Coordinator,
                metadata.clone(),
                connections.clone(),
            ),
            metadata,
            rpc_client: connections,
        }
    }

    /// Reads saved next offsets across tables without moving a scanner.
    /// Returns `None` for a bucket with no commit; any bucket error fails the query.
    /// The offset request deadline includes owner discovery and routing retries.
    pub async fn get_consumer_offsets(
        &self,
        group_id: &str,
        buckets: &[TableBucket],
    ) -> Result<HashMap<TableBucket, Option<crate::client::OffsetAndMetadata>>> {
        self.consumer_group(group_id)?.fetch(buckets).await
    }

    fn consumer_group(
        &self,
        group_id: &str,
    ) -> Result<crate::client::consumer_offsets::ConsumerGroupClient> {
        let options = crate::client::ConsumerGroupOptions::new(group_id)
            .with_request_timeout(self.offset_request_timeout);
        options.validate()?;
        Ok(crate::client::consumer_offsets::ConsumerGroupClient::new(
            options,
            self.rpc_client.clone(),
            self.metadata.clone(),
        ))
    }

    /// Lists saved offsets visible to the caller. Unauthorized source tables are omitted
    /// by the server; lack of group DESCRIBE fails the request. Not a consistent snapshot.
    pub async fn list_consumer_group_offsets(
        &self,
        group_id: &str,
    ) -> Result<HashMap<TableBucket, crate::client::OffsetAndMetadata>> {
        self.consumer_group(group_id)?
            .fetch_all()
            .await?
            .into_iter()
            .map(|(bucket, offset)| {
                offset.map(|value| (bucket, value)).ok_or_else(|| {
                    crate::client::consumer_offsets::invalid(
                        "All-offset response contains an absent offset",
                    )
                })
            })
            .collect()
    }

    /// Lists visible groups by querying every current TabletServer. Fails rather than
    /// returning a partial list when a server cannot be queried. Concurrent owner movement
    /// or group creation/deletion can change this non-transactional view.
    pub async fn list_consumer_groups(&self) -> Result<Vec<String>> {
        tokio::time::timeout(self.offset_request_timeout, async {
            let nodes = self.get_server_nodes().await?;
            let tablets = nodes
                .iter()
                .filter(|node| *node.server_type() == crate::cluster::ServerType::TabletServer);
            let responses = try_join_all(tablets.map(|node| async move {
                self.rpc_client
                    .get_connection(node)
                    .await?
                    .request(crate::rpc::message::ListConsumerGroupsRequest {
                        inner_request: crate::proto::ListConsumerGroupsRequest {},
                    })
                    .await
            }))
            .await?;
            let mut groups: Vec<_> = responses
                .into_iter()
                .flat_map(|r| r.groups.into_iter().map(|g| g.group_id))
                .collect();
            groups.sort_unstable();
            groups.dedup();
            Ok(groups)
        })
        .await
        .map_err(|_| super::consumer_offsets::offset_timeout("group listing"))?
    }

    /// Sets explicit next offsets across tables, including rewinds. Quiesce consumers first:
    /// the server provides no fencing against concurrent commits. Unknown writes are not retried.
    /// Any bucket failure returns `BucketFailures` with all outcomes, including successes.
    /// Cancellation after dispatch cannot undo a reset.
    pub async fn alter_consumer_group_offsets(
        &self,
        group_id: &str,
        offsets: HashMap<TableBucket, crate::client::OffsetAndMetadata>,
    ) -> std::result::Result<crate::client::OffsetCommitResult, crate::client::OffsetCommitError>
    {
        let group = self
            .consumer_group(group_id)
            .map_err(crate::client::OffsetCommitError::Rejected)?;
        group.alter_offsets(offsets).await
    }

    /// Deletes selected offsets; missing entries succeed. Requires group WRITE.
    /// A partial failure retains all bucket outcomes. Stop writers first: a timeout after
    /// dispatch may mean deletion took effect and must not be blindly retried.
    pub async fn delete_consumer_group_offsets(
        &self,
        group_id: &str,
        buckets: &[TableBucket],
    ) -> std::result::Result<
        crate::client::DeleteConsumerResult<TableBucket>,
        crate::client::DeleteConsumerError<TableBucket>,
    > {
        self.consumer_group(group_id)
            .map_err(crate::client::OffsetCommitError::Rejected)?
            .delete_offsets(buckets)
            .await
    }

    /// Deletes each group's metadata and all offsets, routing each group to its owner.
    /// Missing groups succeed. Requires group DROP. Quiesce writers to prevent recreation.
    /// All IDs are validated before dispatch and duplicates are deleted once.
    /// A partial failure retains all group outcomes; cancellation can leave some deletions applied.
    pub async fn delete_consumer_groups(
        &self,
        group_ids: &[String],
    ) -> std::result::Result<
        crate::client::DeleteConsumerResult<String>,
        crate::client::DeleteConsumerError<String>,
    > {
        let ids: HashSet<_> = group_ids.iter().collect();
        let groups = ids
            .into_iter()
            .map(|id| {
                if TablePath::detect_invalid_name(id).is_some() || id.starts_with("__") {
                    return Err(crate::client::consumer_offsets::invalid(
                        "Invalid consumer group ID for deletion",
                    ));
                }
                Ok((id, self.consumer_group(id)?))
            })
            .collect::<Result<Vec<_>>>()
            .map_err(crate::client::OffsetCommitError::Rejected)?;
        super::consumer_offsets::all_deleted(
            futures::future::join_all(
                groups
                    .into_iter()
                    .map(|(id, group)| async move { (id.clone(), group.delete_group().await) }),
            )
            .await
            .into_iter()
            .collect(),
        )
    }

    pub async fn create_database(
        &self,
        database_name: &str,
        database_descriptor: Option<&DatabaseDescriptor>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(CreateDatabaseRequest::new(
                database_name,
                database_descriptor,
                ignore_if_exists,
            )?)
            .await?;
        Ok(())
    }

    pub async fn create_table(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(CreateTableRequest::new(
                table_path,
                table_descriptor,
                ignore_if_exists,
            )?)
            .await?;
        Ok(())
    }

    pub async fn drop_table(
        &self,
        table_path: &TablePath,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(DropTableRequest::new(table_path, ignore_if_not_exists))
            .await?;
        Ok(())
    }

    /// Fetch the schema for `table_path` at the given `schema_id`. Pass
    /// `None` to request the latest.
    pub async fn get_table_schema(
        &self,
        table_path: &TablePath,
        schema_id: Option<i32>,
    ) -> Result<SchemaInfo> {
        let response = self
            .tablet_gateway
            .request(GetTableSchemaRequestMsg::new(table_path, schema_id))
            .await?;

        let schema_node: serde_json::Value = serde_json::from_slice(&response.schema_json)
            .map_err(|e| Error::JsonSerdeError {
                message: format!("Failed to parse schema_json: {e}"),
            })?;
        let schema = Schema::deserialize_json(&schema_node)?;
        Ok(SchemaInfo::new(schema, response.schema_id))
    }

    pub async fn get_table_info(&self, table_path: &TablePath) -> Result<TableInfo> {
        let info = self.fetch_table_info(table_path).await?;
        // Refresh bucket routing for callers that use the table id to request table stats.
        self.tablet_gateway
            .refresh_table_routing(table_path)
            .await?;
        Ok(info)
    }

    async fn fetch_table_info(&self, table_path: &TablePath) -> Result<TableInfo> {
        let response = self
            .tablet_gateway
            .request(GetTableRequest::new(table_path))
            .await?;
        let GetTableInfoResponse {
            table_id,
            schema_id,
            table_json,
            created_time,
            modified_time,
            bucket_count_epoch,
            remote_data_dir,
        } = response;
        let table_descriptor = parse_table_descriptor(&table_json)?;
        Ok(TableInfo::of(
            table_path.clone(),
            table_id,
            schema_id,
            table_descriptor,
            created_time,
            modified_time,
        )
        .with_bucket_count_epoch(bucket_count_epoch.unwrap_or(0))
        .with_remote_data_dir(remote_data_dir))
    }

    /// List all tables in the given database
    pub async fn list_tables(&self, database_name: &str) -> Result<Vec<String>> {
        let response = self
            .tablet_gateway
            .request(ListTablesRequest::new(database_name))
            .await?;
        Ok(response.table_name)
    }

    /// List all partitions in the given table.
    pub async fn list_partition_infos(&self, table_path: &TablePath) -> Result<Vec<PartitionInfo>> {
        self.list_partition_infos_with_spec(table_path, None).await
    }

    /// List partitions in the given table that match the partial partition spec.
    pub async fn list_partition_infos_with_spec(
        &self,
        table_path: &TablePath,
        partial_partition_spec: Option<&PartitionSpec>,
    ) -> Result<Vec<PartitionInfo>> {
        let response = self
            .tablet_gateway
            .request(ListPartitionInfosRequest::new(
                table_path,
                partial_partition_spec,
            ))
            .await?;
        let partitions = response.get_partitions_info();
        if partitions
            .iter()
            .all(|partition| partition.get_bucket_count() > 0)
        {
            return Ok(partitions);
        }
        let table_info = self.fetch_table_info(table_path).await?;
        fill_bucket_counts(partitions, &table_info)
    }

    /// Create a new partition for a partitioned table.
    pub async fn create_partition(
        &self,
        table_path: &TablePath,
        partition_spec: &PartitionSpec,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(CreatePartitionRequest::new(
                table_path,
                partition_spec,
                ignore_if_exists,
            ))
            .await?;
        Ok(())
    }

    /// Drop a partition from a partitioned table.
    pub async fn drop_partition(
        &self,
        table_path: &TablePath,
        partition_spec: &PartitionSpec,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(DropPartitionRequest::new(
                table_path,
                partition_spec,
                ignore_if_not_exists,
            ))
            .await?;
        Ok(())
    }

    /// Check if a table exists
    pub async fn table_exists(&self, table_path: &TablePath) -> Result<bool> {
        let response = self
            .tablet_gateway
            .request(TableExistsRequest::new(table_path))
            .await?;
        Ok(response.exists)
    }

    /// Drop a database
    pub async fn drop_database(
        &self,
        database_name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(DropDatabaseRequest::new(
                database_name,
                ignore_if_not_exists,
                cascade,
            ))
            .await?;
        Ok(())
    }

    /// List all databases
    pub async fn list_databases(&self) -> Result<Vec<String>> {
        let response = self
            .tablet_gateway
            .request(ListDatabasesRequest::new())
            .await?;
        Ok(response.database_name)
    }

    /// Check if a database exists
    pub async fn database_exists(&self, database_name: &str) -> Result<bool> {
        let response = self
            .tablet_gateway
            .request(DatabaseExistsRequest::new(database_name))
            .await?;
        Ok(response.exists)
    }

    /// Get database information
    pub async fn get_database_info(&self, database_name: &str) -> Result<DatabaseInfo> {
        let request = GetDatabaseInfoRequest::new(database_name);
        let response = self.tablet_gateway.request(request).await?;

        // Convert proto response to DatabaseInfo
        let database_descriptor = DatabaseDescriptor::from_json_bytes(&response.database_json)?;

        Ok(DatabaseInfo::new(
            database_name.to_string(),
            database_descriptor,
            response.created_time,
            response.modified_time,
        ))
    }

    /// Get all alive server nodes in the cluster, including the coordinator
    /// and all tablet servers. Refreshes cluster metadata before returning.
    pub async fn get_server_nodes(&self) -> Result<Vec<ServerNode>> {
        self.metadata.refresh_server_nodes(None).await?;
        Ok(self.metadata.get_cluster().get_server_nodes())
    }

    /// Get the latest lake snapshot for a table
    pub async fn get_latest_lake_snapshot(&self, table_path: &TablePath) -> Result<LakeSnapshot> {
        let response = self
            .tablet_gateway
            .request(GetLatestLakeSnapshotRequest::new(table_path))
            .await?;

        // Convert proto response to LakeSnapshot
        let mut table_buckets_offset = HashMap::new();
        for bucket_snapshot in response.bucket_snapshots {
            let table_bucket = TableBucket::new_with_partition(
                response.table_id,
                bucket_snapshot.partition_id,
                bucket_snapshot.bucket_id,
            );
            if let Some(log_offset) = bucket_snapshot.log_offset {
                table_buckets_offset.insert(table_bucket, log_offset);
            }
        }

        Ok(LakeSnapshot::new(
            response.snapshot_id,
            table_buckets_offset,
        ))
    }

    /// List offset for the specified buckets. This operation enables to find the beginning offset,
    /// end offset as well as the offset matching a timestamp in buckets.
    pub async fn list_offsets(
        &self,
        table_path: &TablePath,
        buckets_id: &[BucketId],
        offset_spec: OffsetSpec,
    ) -> Result<HashMap<i32, i64>> {
        self.do_list_offsets(table_path, None, buckets_id, offset_spec)
            .await
    }

    /// List offset for the specified buckets in a partition. This operation enables to find
    /// the beginning offset, end offset as well as the offset matching a timestamp in buckets.
    pub async fn list_partition_offsets(
        &self,
        table_path: &TablePath,
        partition_name: &str,
        buckets_id: &[BucketId],
        offset_spec: OffsetSpec,
    ) -> Result<HashMap<i32, i64>> {
        self.do_list_offsets(table_path, Some(partition_name), buckets_id, offset_spec)
            .await
    }

    async fn do_list_offsets(
        &self,
        table_path: &TablePath,
        partition_name: Option<&str>,
        buckets_id: &[BucketId],
        offset_spec: OffsetSpec,
    ) -> Result<HashMap<i32, i64>> {
        if buckets_id.is_empty() {
            return Err(Error::IllegalArgument {
                message: "Buckets are empty.".to_string(),
            });
        }

        // force to update table metadata like java side
        self.metadata.update_table_metadata(table_path).await?;

        let cluster = self.metadata.get_cluster();
        let table_id = cluster.get_table(table_path)?.table_id;

        // Resolve partition_id from partition_name if provided
        let partition_id = if let Some(name) = partition_name {
            let physical_table_path = Arc::new(PhysicalTablePath::of_partitioned(
                Arc::new(table_path.clone()),
                Some(name.to_string()),
            ));

            // Update partition metadata like java side
            self.metadata
                .update_physical_table_metadata(std::slice::from_ref(&physical_table_path))
                .await?;

            let cluster = self.metadata.get_cluster();
            Some(
                cluster
                    .get_partition_id(&physical_table_path)
                    .ok_or_else(|| {
                        Error::partition_not_exist(format!(
                            "Partition '{name}' not found for table '{table_path}'"
                        ))
                    })?,
            )
        } else {
            None
        };

        // Prepare requests
        let requests_by_server =
            self.prepare_list_offsets_requests(table_id, partition_id, buckets_id, offset_spec)?;

        // Send Requests
        let response_futures = self.send_list_offsets_request(requests_by_server).await?;

        let mut results = HashMap::new();

        for response_future in response_futures {
            let offsets = response_future.await.map_err(|e| Error::UnexpectedError {
                message: "Fail to get result for list offsets.".to_string(),
                source: Some(Box::new(e)),
            })?;
            results.extend(offsets?);
        }
        Ok(results)
    }

    fn prepare_list_offsets_requests(
        &self,
        table_id: TableId,
        partition_id: Option<PartitionId>,
        buckets: &[BucketId],
        offset_spec: OffsetSpec,
    ) -> Result<HashMap<i32, ListOffsetsRequest>> {
        let cluster = self.metadata.get_cluster();
        let mut node_for_bucket_list: HashMap<i32, Vec<BucketId>> = HashMap::new();

        for bucket_id in buckets {
            let table_bucket = TableBucket::new_with_partition(table_id, partition_id, *bucket_id);
            let leader = cluster.leader_for(&table_bucket).ok_or_else(|| {
                Error::leader_not_available(format!(
                    "No leader found for table bucket: {table_bucket}."
                ))
            })?;

            node_for_bucket_list
                .entry(leader.id())
                .or_default()
                .push(*bucket_id);
        }

        let routing_bucket_count =
            cluster.bucket_count(TableOrPartition::of(table_id, partition_id));
        let mut list_offsets_requests = HashMap::new();
        for (leader_id, bucket_ids) in node_for_bucket_list {
            let request =
                ListOffsetsRequest::new(table_id, partition_id, bucket_ids, offset_spec.clone())
                    .with_routing_bucket_count(routing_bucket_count);
            list_offsets_requests.insert(leader_id, request);
        }
        Ok(list_offsets_requests)
    }

    async fn send_list_offsets_request(
        &self,
        request_map: HashMap<i32, ListOffsetsRequest>,
    ) -> Result<Vec<JoinHandle<Result<HashMap<i32, i64>>>>> {
        let mut tasks = Vec::new();

        for (leader_id, request) in request_map {
            let rpc_client = self.rpc_client.clone();
            let metadata = self.metadata.clone();

            let task = tokio::spawn(async move {
                let cluster = metadata.get_cluster();
                let tablet_server = cluster.get_tablet_server(leader_id).ok_or_else(|| {
                    Error::leader_not_available(format!(
                        "Tablet server {leader_id} is not found in metadata cache."
                    ))
                })?;
                let connection = rpc_client.get_connection(tablet_server).await?;
                let list_offsets_response = connection.request(request).await?;
                list_offsets_response.offsets()
            });
            tasks.push(task);
        }
        Ok(tasks)
    }

    /// List database summaries (name, created_time, table_count).
    pub async fn list_database_summaries(&self) -> Result<Vec<DatabaseSummary>> {
        let response = self
            .tablet_gateway
            .request(ListDatabaseSummariesRequest::new())
            .await?;
        Ok(response
            .database_summary
            .iter()
            .map(DatabaseSummary::from_pb)
            .collect())
    }

    /// Alter a database: config changes and/or an updated comment.
    pub async fn alter_database(
        &self,
        name: &str,
        config_changes: Vec<AlterConfig>,
        comment: Option<&str>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(AlterDatabaseRequest::new(
                name,
                ignore_if_not_exists,
                config_changes,
                comment,
            ))
            .await?;
        Ok(())
    }

    /// Alter a table: config changes plus any combination of add/drop/rename/modify columns.
    /// Bundle the column-level edits in [`AlterTableChanges`].
    pub async fn alter_table(
        &self,
        table_path: &TablePath,
        ignore_if_not_exists: bool,
        changes: AlterTableChanges,
    ) -> Result<()> {
        changes.validate()?;
        let _response = self
            .coordinator_gateway
            .request(AlterTableRequest::new(
                table_path,
                ignore_if_not_exists,
                changes,
            ))
            .await?;
        Ok(())
    }

    /// Get table statistics for buckets. Pass empty `target_columns` to request stats for all columns.
    ///
    /// The table must be in the metadata cache, as it is after [`Self::get_table_info`].
    pub async fn get_table_stats(
        &self,
        table_id: TableId,
        buckets_req: Vec<BucketStatsRequest>,
        target_columns: Vec<i32>,
    ) -> Result<TableStats> {
        if buckets_req.is_empty() {
            return Ok(TableStats {
                buckets: Vec::new(),
            });
        }
        let table_path = self
            .metadata
            .get_cluster()
            .get_table_path_by_id(table_id)
            .cloned()
            .ok_or_else(|| Error::IllegalArgument {
                message: format!("Table id {table_id} is not in the metadata cache."),
            })?;
        // Nothing else refreshes a cached partition's leaders, so refresh them with the table.
        let partition_ids: Vec<PartitionId> = buckets_req
            .iter()
            .filter_map(|bucket| bucket.partition_id)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        self.metadata
            .update_tables_metadata(
                &HashSet::from([&table_path]),
                &HashSet::new(),
                partition_ids,
            )
            .await?;

        let cluster = self.metadata.get_cluster();
        let mut requests = Vec::new();
        for (leader_id, buckets) in group_stats_requests_by_leader(&cluster, table_id, buckets_req)?
        {
            let tablet_server = cluster
                .get_tablet_server(leader_id)
                .cloned()
                .ok_or_else(|| {
                    Error::leader_not_available(format!(
                        "Tablet server {leader_id} is not found in metadata cache."
                    ))
                })?;
            let request = GetTableStatsRequest::new(table_id, buckets, target_columns.clone())
                .with_routing_bucket_counts(|partition_id| {
                    cluster.bucket_count(TableOrPartition::of(table_id, partition_id))
                });
            requests.push((tablet_server, request));
        }
        let responses = try_join_all(requests.into_iter().map(
            |(tablet_server, request)| async move {
                self.rpc_client
                    .get_connection(&tablet_server)
                    .await?
                    .request(request)
                    .await
            },
        ))
        .await?;
        Ok(TableStats {
            buckets: responses
                .iter()
                .flat_map(|response| TableStats::from_pb(response).buckets)
                .collect(),
        })
    }

    /// Get the latest KV snapshots for a table (optionally scoped to one partition).
    pub async fn get_latest_kv_snapshots(
        &self,
        table_path: &TablePath,
        partition_name: Option<&str>,
    ) -> Result<LatestKvSnapshots> {
        let response = self
            .tablet_gateway
            .request(GetLatestKvSnapshotsRequest::new(table_path, partition_name))
            .await?;
        Ok(LatestKvSnapshots::from_pb(&response))
    }

    /// Get KV snapshot metadata (manifest file list).
    pub async fn get_kv_snapshot_metadata(
        &self,
        table_id: TableId,
        partition_id: Option<PartitionId>,
        bucket_id: BucketId,
        snapshot_id: SnapshotId,
    ) -> Result<KvSnapshotMetadata> {
        let response = self
            .tablet_gateway
            .request(GetKvSnapshotMetadataRequest::new(
                table_id,
                partition_id,
                bucket_id,
                snapshot_id,
            ))
            .await?;
        Ok(KvSnapshotMetadata::from_pb(&response))
    }

    /// Acquire a KV snapshot lease. Returns the snapshots the server could not lease.
    pub async fn create_kv_snapshot_lease(
        &self,
        lease_id: &str,
        lease_duration_ms: i64,
        snapshots_to_lease: Vec<KvSnapshotLeaseForTable>,
    ) -> Result<AcquireKvSnapshotLeaseResult> {
        let response = self
            .coordinator_gateway
            .request(AcquireKvSnapshotLeaseRequest::new(
                lease_id,
                lease_duration_ms,
                snapshots_to_lease,
            ))
            .await?;
        Ok(AcquireKvSnapshotLeaseResult::from_pb(&response))
    }

    /// Get a specific lake snapshot for a table.
    pub async fn get_lake_snapshot(
        &self,
        table_path: &TablePath,
        snapshot_id: Option<SnapshotId>,
        readable: Option<bool>,
    ) -> Result<LakeSnapshotInfo> {
        let response = self
            .tablet_gateway
            .request(GetLakeSnapshotRequest::new(
                table_path,
                snapshot_id,
                readable,
            ))
            .await?;
        Ok(LakeSnapshotInfo::from_pb(&response))
    }

    /// Create ACLs. Returns one result per submitted ACL (success or per-ACL error).
    pub async fn create_acls(&self, acls: Vec<AclInfo>) -> Result<Vec<CreateAclResult>> {
        let response = self
            .coordinator_gateway
            .request(CreateAclsRequest::new(acls))
            .await?;
        response
            .acl_res
            .iter()
            .map(CreateAclResult::from_pb)
            .collect()
    }

    /// List ACLs matching a filter.
    pub async fn list_acls(&self, acl_filter: AclFilter) -> Result<Vec<AclInfo>> {
        let response = self
            .coordinator_gateway
            .request(ListAclsRequest::new(acl_filter))
            .await?;
        response.acl.iter().map(AclInfo::from_pb).collect()
    }

    /// Drop ACLs matching filters. Returns one result per submitted filter.
    pub async fn drop_acls(
        &self,
        acl_filters: Vec<AclFilter>,
    ) -> Result<Vec<DropAclsFilterResult>> {
        let response = self
            .coordinator_gateway
            .request(DropAclsRequest::new(acl_filters))
            .await?;
        response
            .filter_results
            .iter()
            .map(DropAclsFilterResult::from_pb)
            .collect()
    }

    /// Describe cluster configuration.
    pub async fn describe_cluster_configs(&self) -> Result<Vec<DescribeConfig>> {
        let response = self
            .coordinator_gateway
            .request(DescribeClusterConfigsRequest::new())
            .await?;
        Ok(response
            .configs
            .iter()
            .map(DescribeConfig::from_pb)
            .collect())
    }

    /// Alter cluster configuration.
    pub async fn alter_cluster_configs(&self, alter_configs: Vec<AlterConfig>) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(AlterClusterConfigsRequest::new(alter_configs))
            .await?;
        Ok(())
    }

    /// Add a tag to servers.
    pub async fn add_server_tag(&self, server_ids: Vec<i32>, server_tag: ServerTag) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(AddServerTagRequest::new(server_ids, server_tag))
            .await?;
        Ok(())
    }

    /// Remove a tag from servers.
    pub async fn remove_server_tag(
        &self,
        server_ids: Vec<i32>,
        server_tag: ServerTag,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(RemoveServerTagRequest::new(server_ids, server_tag))
            .await?;
        Ok(())
    }

    /// Trigger a rebalance. Returns the rebalance id assigned by the server.
    pub async fn rebalance(&self, goals: Vec<GoalType>) -> Result<String> {
        let response = self
            .coordinator_gateway
            .request(RebalanceRequest::new(goals))
            .await?;
        Ok(response.rebalance_id)
    }

    /// List rebalance progress (for a specific rebalance id, or all in-flight ones if `None`).
    pub async fn list_rebalance_progress(
        &self,
        rebalance_id: Option<&str>,
    ) -> Result<RebalanceProgress> {
        let response = self
            .coordinator_gateway
            .request(ListRebalanceProgressRequest::new(rebalance_id))
            .await?;
        RebalanceProgress::from_pb(&response)
    }

    /// Cancel a rebalance.
    pub async fn cancel_rebalance(&self, rebalance_id: Option<&str>) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(CancelRebalanceRequest::new(rebalance_id))
            .await?;
        Ok(())
    }

    /// Register producer offsets. Returns the server-side registration outcome (if any).
    pub async fn register_producer_offsets(
        &self,
        producer_id: &str,
        table_offsets: Vec<ProducerTableOffsets>,
        ttl_ms: Option<i64>,
    ) -> Result<Option<RegisterProducerResult>> {
        let response = self
            .coordinator_gateway
            .request(RegisterProducerOffsetsRequest::new(
                producer_id,
                table_offsets,
                ttl_ms,
            ))
            .await?;
        response
            .result
            .map(RegisterProducerResult::try_from_i32)
            .transpose()
    }

    /// Get producer offsets.
    pub async fn get_producer_offsets(&self, producer_id: &str) -> Result<ProducerOffsets> {
        let response = self
            .coordinator_gateway
            .request(GetProducerOffsetsRequest::new(producer_id))
            .await?;
        Ok(ProducerOffsets::from_pb(&response))
    }

    /// Delete producer offsets.
    pub async fn delete_producer_offsets(&self, producer_id: &str) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(DeleteProducerOffsetsRequest::new(producer_id))
            .await?;
        Ok(())
    }

    /// Get cluster health status.
    pub async fn get_cluster_health(&self) -> Result<ClusterHealth> {
        let response = self
            .coordinator_gateway
            .request(GetClusterHealthRequest::new())
            .await?;
        ClusterHealth::from_pb(&response)
    }

    /// List remote log manifests for a table (optionally scoped to one partition).
    pub async fn list_remote_log_manifests(
        &self,
        table_id: TableId,
        partition_id: Option<PartitionId>,
    ) -> Result<Vec<RemoteLogManifestEntry>> {
        let response = self
            .coordinator_gateway
            .request(ListRemoteLogManifestsRequest::new(table_id, partition_id))
            .await?;
        Ok(response
            .manifests
            .iter()
            .map(RemoteLogManifestEntry::from_pb)
            .collect())
    }

    /// List active KV snapshots for a table (optionally scoped to one partition).
    pub async fn list_kv_snapshots(
        &self,
        table_id: TableId,
        partition_id: Option<PartitionId>,
    ) -> Result<ActiveKvSnapshots> {
        let response = self
            .coordinator_gateway
            .request(ListKvSnapshotsRequest::new(table_id, partition_id))
            .await?;
        Ok(ActiveKvSnapshots::from_pb(&response))
    }

    /// Release specific bucket snapshots from a KV snapshot lease.
    pub async fn release_kv_snapshot_lease(
        &self,
        lease_id: &str,
        buckets_to_release: Vec<TableBucket>,
    ) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(ReleaseKvSnapshotLeaseRequest::new(
                lease_id,
                buckets_to_release,
            ))
            .await?;
        Ok(())
    }

    /// Drop an entire KV snapshot lease.
    pub async fn drop_kv_snapshot_lease(&self, lease_id: &str) -> Result<()> {
        let _response = self
            .coordinator_gateway
            .request(DropKvSnapshotLeaseRequest::new(lease_id))
            .await?;
        Ok(())
    }
}

fn group_stats_requests_by_leader(
    cluster: &Cluster,
    table_id: TableId,
    buckets: Vec<BucketStatsRequest>,
) -> Result<HashMap<i32, Vec<BucketStatsRequest>>> {
    let mut buckets_by_leader: HashMap<i32, Vec<BucketStatsRequest>> = HashMap::new();
    for bucket in buckets {
        let table_bucket =
            TableBucket::new_with_partition(table_id, bucket.partition_id, bucket.bucket_id);
        let leader = cluster.leader_for(&table_bucket).ok_or_else(|| {
            Error::leader_not_available(format!(
                "No leader found for table bucket: {table_bucket}."
            ))
        })?;
        buckets_by_leader
            .entry(leader.id())
            .or_default()
            .push(bucket);
    }
    Ok(buckets_by_leader)
}

/// Gives the table's bucket count to partitions from a server that sent none, which is only
/// correct while the table has never changed `bucket.num`.
fn fill_bucket_counts(
    partitions: Vec<PartitionInfo>,
    table_info: &TableInfo,
) -> Result<Vec<PartitionInfo>> {
    if table_info.get_bucket_count_epoch() > 0 {
        return Err(Error::UnexpectedError {
            message: format!(
                "The server sent no partition bucket counts for {}, whose bucket count changed.",
                table_info.table_path
            ),
            source: None,
        });
    }
    Ok(partitions
        .into_iter()
        .map(|partition| match partition.get_bucket_count() {
            0 => partition.with_bucket_count(table_info.num_buckets),
            _ => partition,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::{
        FlussAdmin, fill_bucket_counts, group_stats_requests_by_leader, parse_table_descriptor,
    };
    use crate::client::metadata::Metadata;
    use crate::cluster::{BucketLocation, Cluster, ServerNode, ServerType};
    use crate::error::{Error, FlussError};
    use crate::metadata::{
        BucketStatsRequest, PartitionInfo, PhysicalTablePath, ResolvedPartitionSpec, TableBucket,
        TablePath,
    };
    use crate::rpc::RpcClient;
    use crate::rpc::message::OffsetSpec;
    use crate::test_utils::build_table_info;
    use std::collections::HashMap;
    use std::sync::Arc;

    const TABLE_ID: i64 = 1;

    fn cluster(leaders: [Option<i32>; 4]) -> Cluster {
        let table_path = TablePath::new("db", "tbl");
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let servers: HashMap<i32, ServerNode> = (1..=2)
            .map(|id| {
                let node =
                    ServerNode::new(id, "127.0.0.1".to_string(), 9000, ServerType::TabletServer);
                (id, node)
            })
            .collect();
        let locations: Vec<BucketLocation> = leaders
            .iter()
            .enumerate()
            .map(|(bucket, leader)| {
                BucketLocation::new(
                    TableBucket::new(TABLE_ID, bucket as i32),
                    leader.map(|id| servers[&id].clone()),
                    Arc::clone(&physical_path),
                )
            })
            .collect();
        Cluster::new(
            None,
            servers,
            HashMap::from([(physical_path, locations)]),
            HashMap::from([(table_path.clone(), TABLE_ID)]),
            HashMap::from([(
                table_path.clone(),
                build_table_info(table_path, TABLE_ID, 4),
            )]),
            HashMap::new(),
            HashMap::new(),
        )
    }

    fn all_buckets() -> Vec<BucketStatsRequest> {
        (0..4)
            .map(|bucket| BucketStatsRequest::new(None, bucket))
            .collect()
    }

    #[test]
    fn table_stats_requests_are_grouped_by_bucket_leader() {
        let cluster = cluster([Some(1), Some(2), Some(1), Some(2)]);
        let grouped = group_stats_requests_by_leader(&cluster, TABLE_ID, all_buckets()).unwrap();
        let bucket_ids = |leader: i32| -> Vec<i32> {
            grouped[&leader]
                .iter()
                .map(|bucket| bucket.bucket_id)
                .collect()
        };
        assert_eq!(grouped.len(), 2);
        assert_eq!(bucket_ids(1), vec![0, 2]);
        assert_eq!(bucket_ids(2), vec![1, 3]);
    }

    #[test]
    fn a_bucket_without_a_leader_fails_the_table_stats_request() {
        let cluster = cluster([Some(1), None, Some(1), Some(1)]);
        let error = group_stats_requests_by_leader(&cluster, TABLE_ID, all_buckets()).unwrap_err();
        assert_eq!(
            error.api_error(),
            Some(FlussError::LeaderNotAvailableException)
        );
    }

    #[test]
    fn list_offsets_reports_a_missing_bucket_leader() {
        let metadata = Metadata::new_for_test(Arc::new(cluster([None; 4])));
        let admin = FlussAdmin::new(Arc::new(RpcClient::new()), Arc::new(metadata));
        let error = admin
            .prepare_list_offsets_requests(TABLE_ID, None, &[0], OffsetSpec::Earliest)
            .unwrap_err();
        assert_eq!(
            error.api_error(),
            Some(FlussError::LeaderNotAvailableException)
        );
    }

    fn partition(id: i64, bucket_count: i32) -> PartitionInfo {
        let spec = ResolvedPartitionSpec::new(Arc::from(["p".to_string()]), vec![id.to_string()])
            .expect("spec");
        PartitionInfo::new(id, spec).with_bucket_count(bucket_count)
    }

    #[test]
    fn partitions_without_a_count_get_the_table_count_while_never_rescaled() {
        let table_info = build_table_info(TablePath::new("db", "tbl"), 1, 4);
        let filled = fill_bucket_counts(vec![partition(1, 0), partition(2, 8)], &table_info)
            .expect("filled");
        let counts: Vec<i32> = filled.iter().map(|p| p.get_bucket_count()).collect();
        assert_eq!(counts, vec![4, 8]);

        let rescaled = table_info.with_bucket_count_epoch(1);
        assert!(fill_bucket_counts(vec![partition(1, 0)], &rescaled).is_err());
    }

    #[test]
    fn test_parse_table_descriptor_rejects_malformed_json() {
        let error = parse_table_descriptor(b"{not valid json").unwrap_err();

        assert!(matches!(
            error,
            Error::JsonSerdeError { message }
                if message.starts_with("Failed to parse table_json:")
        ));
    }
}
