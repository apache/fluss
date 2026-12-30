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

use super::admin_gateway::GatewayTarget;
use crate::cluster::{Cluster, ServerNode, ServerType};
use crate::error::{Error, FlussError, Result};
use crate::metadata::{PhysicalTablePath, TableBucket, TablePath};
use crate::proto::MetadataResponse;
use crate::rpc::from_pb_table_path;
use crate::rpc::message::{GetTableRequest, UpdateMetadataRequest};
use crate::rpc::{RpcClient, RpcError, ServerConnection};
use crate::{PartitionId, TableId};
use arc_swap::{ArcSwap, Guard};
use log::{info, warn};
use parking_lot::{Mutex, MutexGuard, RwLock};
use rand::seq::SliceRandom;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

const MAX_BOOTSTRAP_RETRIES: usize = 3;
const BOOTSTRAP_RETRY_INTERVAL_MS: u64 = 100;
/// How long a metadata request may go unanswered, matching the Java client.
const METADATA_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub struct Metadata {
    cluster: ArcSwap<Cluster>,
    /// Build the next cluster under it, otherwise concurrent changes get lost.
    changing: Mutex<()>,
    /// Keyed by endpoint, so a failure at an old address does not exclude the server at a new one.
    unavailable_tablet_servers: RwLock<HashSet<ServerNode>>,
    connections: Arc<RpcClient>,
    bootstrap: Arc<str>,
    cluster_version_tx: watch::Sender<u64>,
    request_timeout: Duration,
}

impl Metadata {
    pub async fn new(bootstrap: &str, connections: Arc<RpcClient>) -> Result<Self> {
        let nodes =
            Self::bootstrap_metadata(bootstrap, &connections, METADATA_REQUEST_TIMEOUT, None)
                .await?;
        let cluster = Cluster::from_metadata_response(nodes, None)?;
        let (cluster_version_tx, _) = watch::channel(0);
        Ok(Metadata {
            cluster: ArcSwap::from_pointee(cluster),
            changing: Mutex::new(()),
            unavailable_tablet_servers: RwLock::new(HashSet::new()),
            connections,
            bootstrap: bootstrap.into(),
            cluster_version_tx,
            request_timeout: METADATA_REQUEST_TIMEOUT,
        })
    }

    pub fn subscribe_cluster_changes(&self) -> watch::Receiver<u64> {
        self.cluster_version_tx.subscribe()
    }

    fn notify_cluster_changed(&self) {
        self.cluster_version_tx
            .send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Checks that `bootstrap` resolves, and keeps its host name: TLS checks the server
    /// certificate against the name the user configured. The transport resolves the name again
    /// when it connects.
    async fn resolve_bootstrap(bootstrap: &str) -> Result<ServerNode> {
        let invalid = |reason: String| Error::IllegalArgument {
            message: format!("Invalid bootstrap address '{bootstrap}': {reason}"),
        };
        let addr = tokio::net::lookup_host(bootstrap)
            .await
            .map_err(|e| invalid(e.to_string()))?
            .next()
            .ok_or_else(|| Error::IllegalArgument {
                message: format!("Unable to resolve bootstrap address '{bootstrap}'"),
            })?;
        let (host, _) = bootstrap
            .rsplit_once(':')
            .ok_or_else(|| invalid("missing port".to_string()))?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        Ok(ServerNode::new(
            -1,
            host.to_string(),
            addr.port().into(),
            ServerType::Unknown,
        ))
    }

    fn bootstrap_addresses(bootstrap: &str) -> Result<Vec<&str>> {
        let addresses: Vec<_> = bootstrap
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if addresses.is_empty() {
            return Err(Error::IllegalArgument {
                message: "No bootstrap servers configured".into(),
            });
        }
        Ok(addresses)
    }

    async fn retry_bootstrap<T, Operation, OperationFuture>(
        bootstrap: &str,
        mut operation: Operation,
    ) -> Result<T>
    where
        Operation: FnMut() -> OperationFuture,
        OperationFuture: Future<Output = Result<T>>,
    {
        let mut retry_count = 0;

        loop {
            match operation().await {
                Ok(result) => return Ok(result),
                Err(err) if err.is_retriable() && retry_count < MAX_BOOTSTRAP_RETRIES => {
                    let delay_ms = BOOTSTRAP_RETRY_INTERVAL_MS * (1_u64 << retry_count);
                    retry_count += 1;
                    warn!(
                        "Failed to initialize cluster from bootstrap server '{bootstrap}' \
                         (retry {retry_count}/{MAX_BOOTSTRAP_RETRIES}). Retrying in \
                         {delay_ms} ms: {err}"
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn bootstrap_metadata(
        bootstrap: &str,
        connections: &RpcClient,
        timeout: Duration,
        target: Option<GatewayTarget>,
    ) -> Result<MetadataResponse> {
        let addresses = Self::bootstrap_addresses(bootstrap)?;
        let request = async |server: &ServerNode| {
            Self::request_server_nodes(connections, server, timeout, target)
                .await
                // A load balancer may keep this connection on a stale backend.
                .inspect_err(|_| connections.disconnect_endpoint(server))
        };
        if target.is_none()
            && let [address] = addresses.as_slice()
        {
            let server = Self::resolve_bootstrap(address).await?;
            return Self::retry_bootstrap(address, || request(&server)).await;
        }

        let round = || async {
            let mut errors = Vec::new();
            let mut last_connection_error = None;
            for &address in &addresses {
                let server = match Self::resolve_bootstrap(address).await {
                    Ok(server) => server,
                    Err(error) => {
                        errors.push(format!("{address}: {error}"));
                        continue;
                    }
                };
                match request(&server).await {
                    Ok(nodes) => return Ok(nodes),
                    Err(error) if target.is_some() && !GatewayTarget::needs_refresh(&error) => {
                        return Err(error);
                    }
                    Err(error) => {
                        errors.push(format!("{address}: {error}"));
                        last_connection_error = Some(error);
                    }
                }
            }
            Err(Self::bootstrap_initialization_error(
                bootstrap,
                errors,
                last_connection_error,
            ))
        };

        // Multi-address startup tries one round. Recovery repeats whole rounds so a
        // responsive bootstrap with a stale node list doesn't delay the next address.
        if target.is_some() {
            Self::retry_bootstrap(bootstrap, round).await
        } else {
            round().await
        }
    }

    fn bootstrap_initialization_error(
        bootstrap_servers: &str,
        errors: Vec<String>,
        last_connection_error: Option<Error>,
    ) -> Error {
        if let Some(error) = last_connection_error {
            warn!(
                "Unable to initialize cluster from bootstrap servers '{bootstrap_servers}': {}",
                errors.join("; ")
            );
            return error;
        }

        let message = format!(
            "Unable to initialize cluster from bootstrap servers '{bootstrap_servers}': {}",
            errors.join("; ")
        );
        Error::IllegalArgument { message }
    }

    async fn request_server_nodes(
        connections: &RpcClient,
        server_node: &ServerNode,
        request_timeout: Duration,
        target: Option<GatewayTarget>,
    ) -> Result<MetadataResponse> {
        let response = Self::request_metadata(
            connections,
            server_node,
            UpdateMetadataRequest::new(&HashSet::default(), &HashSet::new(), vec![]),
            request_timeout,
        )
        .await?;
        if let Some(target) = target.filter(|target| !target.is_available(&response)) {
            return Err(RpcError::ConnectionError(format!(
                "Cluster metadata contains no {target:?}"
            ))
            .into());
        }
        Ok(response)
    }

    /// Fails as retriable if `server` does not answer within `timeout`, so the caller can ask
    /// another server instead of waiting until the idle connection is closed.
    async fn request_metadata(
        connections: &RpcClient,
        server: &ServerNode,
        request: UpdateMetadataRequest,
        timeout: Duration,
    ) -> Result<MetadataResponse> {
        let requesting = async {
            let connection = connections.get_connection(server).await?;
            connection.request(request).await
        };
        let response = tokio::time::timeout(timeout, requesting)
            .await
            .unwrap_or_else(|_| {
                Err(Error::FlussAPIError {
                    api_error: FlussError::RequestTimeOut.to_api_error(Some(format!(
                        "No metadata response from server {server:?} within {timeout:?}"
                    ))),
                })
            })?;
        // A tablet server that has just started knows neither the coordinator nor any tablet server.
        if response.coordinator_server.is_none() && response.tablet_servers.is_empty() {
            return Err(RpcError::ConnectionError(format!(
                "Server {server:?} doesn't know the cluster yet"
            ))
            .into());
        }
        Ok(response)
    }

    pub(super) async fn refresh_table_routing(
        &self,
        server: ServerNode,
        table: &TablePath,
    ) -> Result<()> {
        let request = UpdateMetadataRequest::new(&HashSet::from([table]), &HashSet::new(), vec![]);
        let response =
            Self::request_metadata(&self.connections, &server, request, self.request_timeout)
                .await?;
        self.update(response).await
    }

    fn replace_cluster(&self, changing: &MutexGuard<'_, ()>, cluster: Cluster) {
        let cluster = self.swap_cluster(changing, cluster);
        // A successful refresh may advertise new addresses for previously failed servers.
        self.unavailable_tablet_servers
            .write()
            .retain(|server| cluster.get_tablet_server(server.id()).is_none());
        self.connections
            .disconnect_superseded_endpoints(&cluster.get_server_nodes());
        self.notify_cluster_changed();
    }

    /// The cluster a change builds on, readable only under `changing`.
    fn current_cluster(&self, _changing: &MutexGuard<'_, ()>) -> Guard<Arc<Cluster>> {
        self.cluster.load()
    }

    fn swap_cluster(&self, _changing: &MutexGuard<'_, ()>, cluster: Cluster) -> Arc<Cluster> {
        let cluster = Arc::new(cluster);
        self.cluster.store(Arc::clone(&cluster));
        cluster
    }

    fn invalidate(&self, build: impl FnOnce(&Cluster) -> Option<Cluster>) -> bool {
        let changing = self.changing.lock();
        let Some(cluster) = build(&self.current_cluster(&changing)) else {
            return false;
        };
        self.swap_cluster(&changing, cluster);
        self.notify_cluster_changed();
        true
    }

    pub fn invalidate_server(&self, server_id: &i32, table_ids: Vec<i64>) {
        self.invalidate(|cluster| Some(cluster.invalidate_server(server_id, table_ids)));
    }

    pub fn invalidate_physical_table_meta(
        &self,
        physical_tables_to_invalid: &HashSet<PhysicalTablePath>,
    ) {
        self.invalidate(|cluster| {
            // Called for every failed bucket, so mostly the leaders are already dropped.
            let locations = cluster.get_bucket_locations_by_path();
            physical_tables_to_invalid
                .iter()
                .any(|path| locations.contains_key(path))
                .then(|| cluster.invalidate_physical_table_meta(physical_tables_to_invalid))
        });
    }

    /// Drops the cached leaders of those of `table_buckets` that `server_id` still leads, so that a
    /// leader already replaced by a metadata refresh is kept. Leaves the cache as it is, without
    /// notifying a change, if `server_id` leads none of them.
    pub fn invalidate_bucket_leaders(&self, table_buckets: &HashSet<TableBucket>, server_id: i32) {
        self.invalidate(|cluster| cluster.invalidate_bucket_leaders(table_buckets, server_id));
    }

    /// Drops the cached leaders of `partition_path` if it still resolves to `partition_id` of
    /// table `table_id`, and returns whether it does. A partition found missing by a request sent
    /// before the cache learned a newer table or partition under the path says nothing about it.
    pub fn invalidate_partition_if_unchanged(
        &self,
        partition_path: &PhysicalTablePath,
        table_id: Option<TableId>,
        partition_id: Option<PartitionId>,
    ) -> bool {
        self.invalidate(|cluster| {
            if cluster.get_table_id(partition_path.get_table_path()) != table_id
                || cluster.get_partition_id(partition_path) != partition_id
            {
                return None;
            }
            Some(cluster.invalidate_physical_table_meta(&HashSet::from([partition_path.clone()])))
        })
    }

    /// Fetches the table id from the cluster, bypassing the local cache.
    /// Returns `Ok(None)` when the table does not exist. Unlike the metadata
    /// refresh, which wraps a missing table in a generic server error, this
    /// reports `TableNotExist` so callers can tell a dropped table apart from
    /// a transient failure.
    pub async fn fetch_table_id(&self, table_path: &TablePath) -> Result<Option<TableId>> {
        let maybe_server = self.cluster.load().get_one_available_server().cloned();
        let server = maybe_server.ok_or_else(|| Error::UnexpectedError {
            message: "No available server to fetch table metadata".to_string(),
            source: None,
        })?;

        let conn = self.connections.get_connection(&server).await?;
        match conn.request(GetTableRequest::new(table_path)).await {
            Ok(response) => Ok(Some(response.table_id)),
            Err(e) if e.api_error() == Some(FlussError::TableNotExist) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Drops the cached id, info, partitions and bucket locations of `table_path`.
    pub fn evict_table_metadata(&self, table_path: &TablePath) {
        self.invalidate(|cluster| Some(cluster.evict_table(table_path)));
    }

    pub async fn update(&self, metadata_response: MetadataResponse) -> Result<()> {
        let changing = self.changing.lock();
        let cluster = Cluster::from_metadata_response(
            metadata_response,
            Some(&self.current_cluster(&changing)),
        )?;
        self.replace_cluster(&changing, cluster);
        Ok(())
    }

    fn server_for_refresh(&self) -> Option<ServerNode> {
        let cluster = self.cluster.load();
        let excluded: HashSet<i32> = self
            .unavailable_tablet_servers
            .read()
            .iter()
            .filter(|server| cluster.get_tablet_server(server.id()) == Some(*server))
            .map(ServerNode::id)
            .collect();
        cluster
            .get_one_available_server_excluding(&excluded)
            .cloned()
    }

    /// A rolling replacement can invalidate every cached address. Try each known tablet
    /// once, then rediscover nodes from bootstrap using the existing backoff. Returns the
    /// tablet server that answered, or `None` when rediscovered through bootstrap.
    pub(super) async fn refresh_server_nodes(
        &self,
        target: Option<GatewayTarget>,
    ) -> Result<Option<ServerNode>> {
        let mut tablets = self.get_cluster().get_server_nodes();
        tablets.retain(|s| s.server_type() == &ServerType::TabletServer);
        tablets.shuffle(&mut rand::rng());
        for tablet in tablets {
            match Self::request_server_nodes(
                &self.connections,
                &tablet,
                self.request_timeout,
                target,
            )
            .await
            {
                Ok(response) => {
                    self.update(response).await?;
                    return Ok(Some(tablet));
                }
                Err(error) if GatewayTarget::needs_refresh(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        let response = Self::bootstrap_metadata(
            &self.bootstrap,
            &self.connections,
            self.request_timeout,
            target,
        )
        .await?;
        self.update(response).await?;
        Ok(None)
    }

    pub async fn update_tables_metadata(
        &self,
        table_paths: &HashSet<&TablePath>,
        physical_table_paths: &HashSet<&Arc<PhysicalTablePath>>,
        partition_ids: Vec<i64>,
    ) -> Result<()> {
        let response = self
            .fetch_tables_metadata(table_paths, physical_table_paths, partition_ids)
            .await?;
        self.update(response).await
    }

    /// Updates lookup routing and returns the tables omitted from a successful response, which the
    /// server does for tables the client may not describe, even if they are cached.
    pub(crate) async fn update_lookup_metadata(
        &self,
        table_paths: &HashSet<&TablePath>,
        partition_ids: Vec<PartitionId>,
    ) -> Result<HashSet<TablePath>> {
        let response = self
            .fetch_tables_metadata(table_paths, &HashSet::new(), partition_ids)
            .await?;
        let returned_tables: HashSet<TablePath> = response
            .table_metadata
            .iter()
            .map(|table| from_pb_table_path(&table.table_path))
            .collect();
        let missing_tables = table_paths
            .iter()
            .filter(|path| !returned_tables.contains(*path))
            .map(|path| (*path).clone())
            .collect();
        self.update(response).await?;
        Ok(missing_tables)
    }

    async fn fetch_tables_metadata(
        &self,
        table_paths: &HashSet<&TablePath>,
        physical_table_paths: &HashSet<&Arc<PhysicalTablePath>>,
        partition_ids: Vec<PartitionId>,
    ) -> Result<MetadataResponse> {
        let server = match self.server_for_refresh() {
            Some(s) => s,
            None => {
                info!(
                    "No available tablet server to update metadata, attempting to re-initialize cluster using bootstrap server."
                );
                let nodes = Self::bootstrap_metadata(
                    &self.bootstrap,
                    &self.connections,
                    self.request_timeout,
                    None,
                )
                .await?;
                // The response lists only servers, so keep the cached tables: writers look them up
                // on every record.
                self.update(nodes).await?;
                self.server_for_refresh().ok_or_else(|| {
                    RpcError::ConnectionError(
                        "No available tablet server to update metadata".into(),
                    )
                })?
            }
        };

        let result = Self::request_metadata(
            &self.connections,
            &server,
            UpdateMetadataRequest::new(table_paths, physical_table_paths, partition_ids),
            self.request_timeout,
        )
        .await;
        if let Err(err) = &result {
            // A schema that is not visible yet does not make the server unavailable for other
            // tables, or for the individual requests used to isolate a failed combined refresh.
            if GatewayTarget::needs_refresh(err)
                && err.api_error() != Some(FlussError::SchemaNotExist)
            {
                self.unavailable_tablet_servers
                    .write()
                    .insert(server.clone());
                warn!("Tablet server {server:?} is unavailable for updating metadata: {err}");
            }
        }
        result
    }

    pub async fn update_table_metadata(&self, table_path: &TablePath) -> Result<()> {
        self.update_tables_metadata(&HashSet::from([table_path]), &HashSet::new(), vec![])
            .await
    }

    pub async fn update_physical_table_metadata(
        &self,
        physical_table_paths: &[Arc<PhysicalTablePath>],
    ) -> Result<()> {
        let mut update_table_paths = HashSet::new();
        let mut update_partition_paths = HashSet::new();
        for physical_table_path in physical_table_paths {
            match physical_table_path.get_partition_name() {
                Some(_) => {
                    update_partition_paths.insert(physical_table_path);
                }
                None => {
                    update_table_paths.insert(physical_table_path.get_table_path());
                }
            }
        }

        self.update_tables_metadata(&update_table_paths, &update_partition_paths, vec![])
            .await
    }

    pub async fn check_and_update_table_metadata(&self, table_paths: &[TablePath]) -> Result<()> {
        let cluster_binding = self.cluster.load_full();
        let need_update_table_paths: HashSet<&TablePath> = table_paths
            .iter()
            .filter(|table_path| cluster_binding.opt_get_table(table_path).is_none())
            .collect();

        if !need_update_table_paths.is_empty() {
            self.update_tables_metadata(&need_update_table_paths, &HashSet::new(), vec![])
                .await?;
        }
        Ok(())
    }

    /// Checks that the partition ids exist, refreshing metadata for uncached ids.
    pub async fn check_and_update_partition_metadata_by_ids(
        &self,
        table_path: &TablePath,
        partition_ids: &[PartitionId],
    ) -> Result<()> {
        let cluster_binding = self.cluster.load_full();
        let need_update_partition_ids: Vec<PartitionId> = partition_ids
            .iter()
            .filter(|partition_id| cluster_binding.get_partition_name(**partition_id).is_none())
            .copied()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        if !need_update_partition_ids.is_empty() {
            self.update_tables_metadata(
                &HashSet::from([table_path]),
                &HashSet::new(),
                need_update_partition_ids,
            )
            .await?;
        }
        Ok(())
    }

    /// Resolves the partition id, refreshing metadata once if not cached.
    /// Returns `None` when the partition does not exist — `PartitionNotExists`
    /// server errors are swallowed so callers can short-circuit to an empty result.
    pub async fn check_and_update_partition_metadata(
        &self,
        physical_table_path: &PhysicalTablePath,
    ) -> Result<Option<PartitionId>> {
        if let Some(id) = self.get_cluster().get_partition_id(physical_table_path) {
            return Ok(Some(id));
        }
        let path = Arc::new(physical_table_path.clone());
        match self.update_physical_table_metadata(&[path]).await {
            Ok(()) => {}
            Err(e) if matches!(e.api_error(), Some(FlussError::PartitionNotExists)) => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        }
        Ok(self.get_cluster().get_partition_id(physical_table_path))
    }

    pub(crate) async fn get_connection(
        &self,
        server_node: &ServerNode,
    ) -> Result<ServerConnection> {
        let result = self.connections.get_connection(server_node).await?;
        Ok(result)
    }

    pub fn get_cluster(&self) -> Arc<Cluster> {
        self.cluster.load_full()
    }

    /// For short reads on hot paths, unlike `get_cluster` does not clone the `Arc`.
    /// Do not hold it for long, e.g. across `.await`, use `get_cluster` there.
    pub(crate) fn load_cluster(&self) -> Guard<Arc<Cluster>> {
        self.cluster.load()
    }

    const MAX_RETRY_TIMES: u8 = 3;

    pub async fn leader_for(
        &self,
        table_path: &TablePath,
        table_bucket: &TableBucket,
    ) -> Result<Option<ServerNode>> {
        let leader = self.get_leader_for(table_bucket);

        if leader.is_some() {
            Ok(leader)
        } else {
            for _ in 0..Self::MAX_RETRY_TIMES {
                if let Some(partition_id) = table_bucket.partition_id() {
                    self.update_tables_metadata(
                        &HashSet::from([table_path]),
                        &HashSet::new(),
                        vec![partition_id],
                    )
                    .await?;
                } else {
                    self.update_tables_metadata(
                        &HashSet::from([table_path]),
                        &HashSet::new(),
                        vec![],
                    )
                    .await?;
                }

                let cluster = self.cluster.load();
                let leader = cluster.leader_for(table_bucket);

                if leader.is_some() {
                    return Ok(leader.cloned());
                }
            }

            Ok(None)
        }
    }

    fn get_leader_for(&self, table_bucket: &TableBucket) -> Option<ServerNode> {
        self.cluster.load().leader_for(table_bucket).cloned()
    }
}

#[cfg(test)]
impl Metadata {
    pub(crate) fn new_for_test(cluster: Arc<Cluster>) -> Self {
        let (cluster_version_tx, _) = watch::channel(0);
        Metadata {
            cluster: ArcSwap::new(cluster),
            changing: Mutex::new(()),
            unavailable_tablet_servers: RwLock::new(HashSet::new()),
            connections: Arc::new(RpcClient::new()),
            bootstrap: Arc::from(""),
            cluster_version_tx,
            request_timeout: METADATA_REQUEST_TIMEOUT,
        }
    }

    pub(crate) fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.request_timeout = request_timeout;
        self
    }

    pub(crate) fn with_connections(mut self, connections: RpcClient) -> Self {
        self.connections = Arc::new(connections);
        self
    }

    pub(crate) fn with_bootstrap(mut self, bootstrap: &str) -> Self {
        self.bootstrap = bootstrap.into();
        self
    }

    pub(crate) fn with_sasl(mut self, username: &str, password: &str) -> Self {
        self.connections =
            Arc::new(RpcClient::new().with_sasl(username.to_string(), password.to_string()));
        self
    }
}

#[cfg(test)]
mod tests {
    mod admin_gateway;

    use super::*;
    use crate::error::ApiError;
    use crate::metadata::{TableBucket, TableOrPartition, TablePath};
    use crate::proto::{
        ApiVersionsResponse, ErrorResponse, PbApiVersion, PbPartitionMetadata, PbServerNode,
    };
    use crate::rpc::ApiKey;
    use crate::test_utils::{
        build_cluster_arc, build_cluster_with_tables, pb_bucket, pb_metadata_response,
        pb_table_metadata,
    };
    use prost::Message;
    use std::sync::mpsc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    fn server_metadata(ids: &[i32], port: u16) -> MetadataResponse {
        MetadataResponse {
            tablet_servers: ids
                .iter()
                .map(|id| PbServerNode {
                    node_id: *id,
                    host: "127.0.0.1".to_string(),
                    port: i32::from(port),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    // Serve the API-version handshake followed by one metadata response.
    async fn serve_metadata(
        listener: TcpListener,
        response: std::result::Result<MetadataResponse, FlussError>,
    ) {
        serve_metadata_as(listener, ServerType::TabletServer, response).await;
    }

    async fn serve_metadata_as(
        listener: TcpListener,
        server_type: ServerType,
        response: std::result::Result<MetadataResponse, FlussError>,
    ) -> TcpStream {
        let mut stream = accept_handshake(&listener, server_type, &[ApiKey::MetaData]).await;
        let mut reply = read_request(&mut stream, ApiKey::MetaData).await;
        match &response {
            Ok(metadata) => metadata.encode(&mut reply).unwrap(),
            Err(error) => {
                reply[0] = 1;
                ErrorResponse {
                    error_code: error.code(),
                    error_message: Some("metadata request failed".to_string()),
                }
                .encode(&mut reply)
                .unwrap();
            }
        }
        write_reply(&mut stream, &reply).await;
        stream
    }

    // Accept a connection and serve the API-version handshake.
    async fn accept_handshake(
        listener: &TcpListener,
        server_type: ServerType,
        apis: &[ApiKey],
    ) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut reply = read_request(&mut stream, ApiKey::ApiVersion).await;
        ApiVersionsResponse {
            api_versions: apis
                .iter()
                .map(|api| PbApiVersion {
                    api_key: i32::from(i16::from(*api)),
                    min_version: 0,
                    max_version: 0,
                })
                .collect(),
            server_type: Some(server_type.to_type_id()),
        }
        .encode(&mut reply)
        .unwrap();
        write_reply(&mut stream, &reply).await;
        stream
    }

    // Read a request of `api_key` and return the header of its successful reply.
    async fn read_request(stream: &mut TcpStream, api_key: ApiKey) -> Vec<u8> {
        let len = stream.read_u32().await.unwrap() as usize;
        assert!((8..=1024 * 1024).contains(&len));
        let mut request = vec![0; len];
        stream.read_exact(&mut request).await.unwrap();
        assert_eq!(
            i16::from_be_bytes([request[0], request[1]]),
            i16::from(api_key)
        );
        let mut reply = vec![0];
        reply.extend_from_slice(&request[4..8]);
        reply
    }

    async fn write_reply(stream: &mut TcpStream, reply: &[u8]) {
        stream.write_u32(reply.len() as u32).await.unwrap();
        stream.write_all(reply).await.unwrap();
    }

    async fn serve_success(stream: &mut TcpStream, api: ApiKey, response: &impl Message) {
        let mut reply = read_request(stream, api).await;
        response.encode(&mut reply).unwrap();
        write_reply(stream, &reply).await;
    }

    async fn serve_error(stream: &mut TcpStream, api: ApiKey, error: FlussError) {
        let mut reply = read_request(stream, api).await;
        reply[0] = 1;
        ErrorResponse {
            error_code: error.code(),
            error_message: Some(error.message().to_string()),
        }
        .encode(&mut reply)
        .unwrap();
        write_reply(stream, &reply).await;
    }

    #[tokio::test]
    async fn terminal_token_error_fails_fast_and_retries_in_background() {
        use crate::client::SecurityTokenManager;
        use crate::proto::GetFileSystemSecurityTokenResponse;

        let token_api = ApiKey::GetFileSystemSecurityToken;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nodes = server_metadata(&[1], listener.local_addr().unwrap().port());
        let cluster = Arc::new(Cluster::from_metadata_response(nodes, None).unwrap());
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let manager = SecurityTokenManager::new(metadata.connections.clone(), metadata);
        let mut credentials = manager.subscribe_for_download();
        let server = tokio::spawn(async move {
            let mut stream =
                accept_handshake(&listener, ServerType::TabletServer, &[token_api]).await;
            serve_error(&mut stream, token_api, FlussError::SecurityTokenException).await;
            serve_success(
                &mut stream,
                token_api,
                &GetFileSystemSecurityTokenResponse::default(),
            )
            .await;
        });

        manager.start();
        let error = tokio::time::timeout(Duration::from_secs(5), credentials.get())
            .await
            .expect("the credential wait should return the RPC failure without retrying first")
            .unwrap_err();
        assert_eq!(error.api_error(), Some(FlussError::SecurityTokenException));

        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(5), credentials.properties.changed())
            .await
            .expect("the manager should retry before the normal renewal backoff")
            .unwrap();
        let mut later = manager.credentials_for_download();
        assert!(later.get().await.unwrap().is_empty());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn token_manager_recovers_from_a_retriable_error() {
        use crate::client::SecurityTokenManager;
        use crate::proto::GetFileSystemSecurityTokenResponse;

        let token_api = ApiKey::GetFileSystemSecurityToken;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nodes = server_metadata(&[1], listener.local_addr().unwrap().port());
        let cluster = Arc::new(Cluster::from_metadata_response(nodes, None).unwrap());
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let manager = SecurityTokenManager::new(metadata.connections.clone(), metadata)
            .with_config(&crate::config::Config {
                filesystem_security_token_renewal_backoff_ms: 1,
                ..Default::default()
            });
        let mut credentials = manager.subscribe_for_download();
        let mut last_error = credentials.last_error.clone();
        let (allow_success, observed_failure) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut stream =
                accept_handshake(&listener, ServerType::TabletServer, &[token_api]).await;
            serve_error(&mut stream, token_api, FlussError::NetworkException).await;
            observed_failure.await.unwrap();
            serve_success(
                &mut stream,
                token_api,
                &GetFileSystemSecurityTokenResponse {
                    schema: "s3".into(),
                    token: br#"{"access_key_id":"test-key","access_key_secret":"test-secret"}"#
                        .to_vec(),
                    ..Default::default()
                },
            )
            .await;
        });

        manager.start();
        let properties = tokio::time::timeout(Duration::from_secs(5), async {
            let (properties, ()) = tokio::join!(credentials.get(), async {
                let error = last_error.wait_for(Option::is_some).await.unwrap();
                assert_eq!(
                    error.as_ref().unwrap().api_error(),
                    Some(FlussError::NetworkException)
                );
                allow_success.send(()).unwrap();
            });
            properties.unwrap()
        })
        .await
        .expect("the token manager should retry within the credential wait");
        assert_eq!(properties["access_key_id"], "test-key");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn token_manager_uses_configured_backoff_after_failed_renewal() {
        use crate::client::FlussConnection;
        use crate::config::Config;
        use crate::proto::GetFileSystemSecurityTokenResponse;

        let token_api = ApiKey::GetFileSystemSecurityToken;
        let bootstrap = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nodes = server_metadata(&[1], listener.local_addr().unwrap().port());
        let config = Config {
            bootstrap_servers: bootstrap.local_addr().unwrap().to_string(),
            filesystem_security_token_renewal_backoff_ms: 200,
            ..Default::default()
        };
        let backoff = Duration::from_millis(config.filesystem_security_token_renewal_backoff_ms);

        tokio::time::timeout(Duration::from_secs(5), async {
            let (connection, ()) = tokio::join!(
                FlussConnection::new(config),
                serve_metadata(bootstrap, Ok(nodes))
            );
            let connection = connection.unwrap();
            connection.security_token_manager().start();
            let mut stream =
                accept_handshake(&listener, ServerType::TabletServer, &[token_api]).await;
            serve_success(
                &mut stream,
                token_api,
                &GetFileSystemSecurityTokenResponse {
                    expiration_time: Some(1),
                    ..Default::default()
                },
            )
            .await;
            serve_error(&mut stream, token_api, FlussError::NetworkException).await;
            let failed_at = tokio::time::Instant::now();
            read_request(&mut stream, token_api).await;
            assert!(failed_at.elapsed() >= backoff);
        })
        .await
        .expect("renewal should retry at the configured delay");
    }

    fn unavailable_ids(metadata: &Metadata) -> HashSet<i32> {
        metadata
            .unavailable_tablet_servers
            .read()
            .iter()
            .map(ServerNode::id)
            .collect()
    }

    async fn request_coordinator(metadata: &Metadata, listener: TcpListener) -> TcpStream {
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_metadata_as(
            listener,
            ServerType::CoordinatorServer,
            Ok(MetadataResponse::default()),
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            let coordinator = metadata.get_cluster().get_coordinator_server().cloned();
            let connection = metadata
                .get_connection(&coordinator.unwrap())
                .await
                .unwrap();
            connection
                .request(UpdateMetadataRequest::new(
                    &HashSet::new(),
                    &HashSet::new(),
                    vec![],
                ))
                .await
                .unwrap();
            server.await.unwrap()
        })
        .await
        .unwrap_or_else(|_| panic!("the coordinator request did not reach {address}"))
    }

    #[tokio::test]
    async fn partition_listing_uses_an_alive_tablet_even_after_a_failed_metadata_refresh() {
        use crate::client::FlussAdmin;
        use crate::proto::{GetTableInfoResponse, ListPartitionInfosResponse, PbPartitionInfo};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nodes = server_metadata(&[1], listener.local_addr().unwrap().port());
        let cluster = Arc::new(Cluster::from_metadata_response(nodes, None).unwrap());
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        metadata
            .unavailable_tablet_servers
            .write()
            .insert(cluster.get_tablet_server(1).unwrap().clone());
        let admin = FlussAdmin::new(metadata.connections.clone(), metadata);

        let server = tokio::spawn(async move {
            let mut stream = accept_handshake(
                &listener,
                ServerType::TabletServer,
                &[ApiKey::ListPartitionInfos, ApiKey::GetTable],
            )
            .await;
            // A legacy response needs a second Admin read for the table's bucket count.
            serve_success(
                &mut stream,
                ApiKey::ListPartitionInfos,
                &ListPartitionInfosResponse {
                    partitions_info: vec![PbPartitionInfo {
                        partition_id: 42,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await;
            serve_success(
                &mut stream,
                ApiKey::GetTable,
                &GetTableInfoResponse {
                    table_id: 1,
                    table_json: pb_table_metadata("parts", 1, true, vec![]).table_json,
                    ..Default::default()
                },
            )
            .await;
        });

        let partitions = tokio::time::timeout(
            Duration::from_secs(5),
            admin.list_partition_infos(&TablePath::new("db", "parts")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(partitions[0].get_partition_id(), 42);
        assert_eq!(partitions[0].get_bucket_count(), 4);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn metadata_refresh_recovers_when_all_cached_servers_are_unavailable() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // Port zero cannot accept connections, so all cached addresses are stale.
        let stale_cluster =
            Cluster::from_metadata_response(server_metadata(&[1, 2, 3], 0), None).unwrap();
        let mut metadata = Metadata::new_for_test(Arc::new(stale_cluster));
        metadata.bootstrap = address.to_string().into();
        let mut changes = metadata.subscribe_cluster_changes();

        for failed_count in 1..=3 {
            let error = metadata
                .update_tables_metadata(&HashSet::new(), &HashSet::new(), vec![])
                .await
                .unwrap_err();
            assert!(error.is_retriable());
            assert_eq!(
                metadata.unavailable_tablet_servers.read().len(),
                failed_count
            );
            assert!(!changes.has_changed().unwrap());
        }

        let nodes = server_metadata(&[1, 2, 3], address.port());
        let server = tokio::spawn(async move {
            // The bootstrap server lists only servers, then a tablet server returns the table.
            let table = MetadataResponse {
                table_metadata: vec![pb_table_metadata("t", 1, false, vec![])],
                ..nodes.clone()
            };
            for response in [nodes, table] {
                let mut stream =
                    accept_handshake(&listener, ServerType::TabletServer, &[ApiKey::MetaData])
                        .await;
                serve_success(&mut stream, ApiKey::MetaData, &response).await;
            }
        });
        let table_path = TablePath::new("db", "t");
        metadata.update_table_metadata(&table_path).await.unwrap();
        assert_eq!(metadata.get_cluster().get_table_id(&table_path), Some(1));
        server.await.unwrap();
        assert!(metadata.unavailable_tablet_servers.read().is_empty());
        for id in 1..=3 {
            assert_eq!(
                metadata.get_cluster().get_tablet_server(id).unwrap().port(),
                u32::from(address.port())
            );
        }
        assert!(changes.has_changed().unwrap());
        assert_eq!(*changes.borrow_and_update(), 2);
    }

    #[tokio::test]
    async fn bootstrap_refresh_keeps_cached_tables() {
        let table_path = TablePath::new("db", "t");
        let partition_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_path.clone()),
            Some("p1".to_string()),
        ));
        // None of the tablet servers can be reached, also after the bootstrap response.
        let cached = MetadataResponse {
            table_metadata: vec![pb_table_metadata("t", 1, true, vec![])],
            partition_metadata: vec![PbPartitionMetadata {
                table_id: 1,
                partition_name: "p1".to_string(),
                partition_id: 10,
                bucket_metadata: vec![pb_bucket(0)],
                bucket_count: Some(4),
            }],
            ..server_metadata(&[1], 0)
        };
        let same_address = cached.tablet_servers.clone();
        let new_address = server_metadata(&[1], 1).tablet_servers;
        // (tablet servers in the bootstrap response, leader afterwards)
        let cases = [(vec![], None), (new_address, None), (same_address, Some(1))];

        for (tablet_servers, expected_leader) in cases {
            let cluster = Cluster::from_metadata_response(cached.clone(), None).unwrap();
            let failed = cluster.get_tablet_server(1).unwrap().clone();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut metadata = Metadata::new_for_test(Arc::new(cluster));
            metadata.bootstrap = listener.local_addr().unwrap().to_string().into();
            metadata.unavailable_tablet_servers.write().insert(failed);
            let response = MetadataResponse {
                coordinator_server: Some(PbServerNode::default()),
                tablet_servers,
                ..Default::default()
            };
            let server = tokio::spawn(serve_metadata(listener, Ok(response)));

            let error = metadata
                .update_physical_table_metadata(&[Arc::clone(&partition_path)])
                .await
                .unwrap_err();
            assert!(error.is_retriable());
            server.await.unwrap();

            let cluster = metadata.get_cluster();
            assert_eq!(cluster.get_table(&table_path).unwrap().table_id, 1);
            assert_eq!(cluster.get_partition_id(&partition_path), Some(10));
            assert_eq!(
                cluster.bucket_count(TableOrPartition::Partition(10)),
                Some(4)
            );
            let bucket = TableBucket::new_with_partition(1, Some(10), 0);
            assert_eq!(
                cluster.leader_for(&bucket).map(ServerNode::id),
                expected_leader
            );
        }
    }

    #[tokio::test]
    async fn metadata_refresh_only_excludes_servers_on_retriable_request_errors() {
        for error in [FlussError::RequestTimeOut, FlussError::PartitionNotExists] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let cluster =
                Cluster::from_metadata_response(server_metadata(&[1], port), None).unwrap();
            let metadata = Metadata::new_for_test(Arc::new(cluster));
            let server = tokio::spawn(serve_metadata(listener, Err(error)));
            let result = metadata
                .update_tables_metadata(&HashSet::new(), &HashSet::new(), vec![])
                .await
                .unwrap_err();
            server.await.unwrap();
            assert_eq!(result.api_error(), Some(error));
            assert_eq!(
                unavailable_ids(&metadata).contains(&1),
                result.is_retriable()
            );
        }
    }

    #[tokio::test]
    async fn table_refresh_rejects_a_starting_tablet() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nodes = server_metadata(&[1], listener.local_addr().unwrap().port());
        let cluster = Arc::new(Cluster::from_metadata_response(nodes, None).unwrap());
        let metadata = Metadata::new_for_test(cluster.clone());
        // It can read the table from ZooKeeper before it knows any server.
        let response = MetadataResponse {
            table_metadata: vec![pb_table_metadata("t", 1, false, vec![])],
            ..Default::default()
        };
        let server = tokio::spawn(serve_metadata(listener, Ok(response)));
        let error = metadata
            .update_table_metadata(&TablePath::new("db", "t"))
            .await
            .unwrap_err();
        server.await.unwrap();
        assert!(error.is_retriable());
        assert!(Arc::ptr_eq(&metadata.get_cluster(), &cluster));
        assert_eq!(unavailable_ids(&metadata), HashSet::from([1]));
    }

    #[tokio::test]
    async fn metadata_refresh_uses_remaining_server_and_clears_recovered_ids() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut response = server_metadata(&[1, 2], 0);
        response.tablet_servers[1].port = i32::from(port);
        let cluster = Cluster::from_metadata_response(response, None).unwrap();
        let failed = cluster.get_tablet_server(1).unwrap().clone();
        let metadata = Metadata::new_for_test(Arc::new(cluster));
        let gone = ServerNode::new(3, "127.0.0.1".to_string(), 0, ServerType::TabletServer);
        metadata
            .unavailable_tablet_servers
            .write()
            .extend([failed, gone]);
        let server = tokio::spawn(serve_metadata(listener, Ok(server_metadata(&[1, 2], port))));

        metadata
            .update_tables_metadata(&HashSet::new(), &HashSet::new(), vec![])
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(unavailable_ids(&metadata), HashSet::from([3]));
        assert_eq!(
            metadata.get_cluster().get_tablet_server(1).unwrap().port(),
            u32::from(port)
        );
    }

    #[tokio::test]
    async fn metadata_refresh_drops_connections_to_moved_servers() {
        let server_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let old_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let new_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_port = server_listener.local_addr().unwrap().port();
        let coordinator_at = |listener: &TcpListener| PbServerNode {
            node_id: 0,
            host: "127.0.0.1".to_string(),
            port: i32::from(listener.local_addr().unwrap().port()),
            ..Default::default()
        };
        let mut response = server_metadata(&[1], server_port);
        response.coordinator_server = Some(coordinator_at(&old_listener));
        let cluster = Cluster::from_metadata_response(response, None).unwrap();
        let metadata = Metadata::new_for_test(Arc::new(cluster));
        let _old_stream = request_coordinator(&metadata, old_listener).await;

        let mut response = server_metadata(&[1, 2], server_port);
        response.tablet_servers[0].port = 0;
        response.coordinator_server = Some(coordinator_at(&new_listener));
        let server = tokio::spawn(serve_metadata(server_listener, Ok(response)));
        metadata
            .update_tables_metadata(&HashSet::new(), &HashSet::new(), vec![])
            .await
            .unwrap();
        server.await.unwrap();
        assert!(metadata.connections.cached_endpoints().is_empty());
        request_coordinator(&metadata, new_listener).await;
    }

    #[tokio::test]
    async fn failed_bootstrap_preserves_unavailable_servers_and_cached_metadata() {
        let cluster =
            Arc::new(Cluster::from_metadata_response(server_metadata(&[1], 0), None).unwrap());
        let metadata = Metadata::new_for_test(cluster.clone());
        metadata
            .unavailable_tablet_servers
            .write()
            .insert(cluster.get_tablet_server(1).unwrap().clone());
        let changes = metadata.subscribe_cluster_changes();
        let error = metadata
            .update_tables_metadata(&HashSet::new(), &HashSet::new(), vec![])
            .await
            .unwrap_err();
        assert!(matches!(error, Error::IllegalArgument { .. }));
        assert!(Arc::ptr_eq(&metadata.get_cluster(), &cluster));
        assert_eq!(unavailable_ids(&metadata), HashSet::from([1]));
        assert!(!changes.has_changed().unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn bootstrap_retry_succeeds_after_retriable_failures() {
        let mut attempts = 0;
        let started_at = tokio::time::Instant::now();

        let result = Metadata::retry_bootstrap("localhost:9123", || {
            attempts += 1;
            std::future::ready(if attempts < 3 {
                Err(crate::rpc::RpcError::ConnectionError("bootstrap is recovering".into()).into())
            } else {
                Ok(())
            })
        })
        .await;

        assert!(result.is_ok());
        assert_eq!(attempts, 3);
        assert_eq!(
            tokio::time::Instant::now().duration_since(started_at),
            std::time::Duration::from_millis(300)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bootstrap_retry_returns_last_error_after_exhaustion() {
        let mut attempts = 0;
        let started_at = tokio::time::Instant::now();

        let result = Metadata::retry_bootstrap("localhost:9123", || {
            attempts += 1;
            std::future::ready(Err::<(), Error>(
                FlussError::RequestTimeOut
                    .to_api_error(Some("bootstrap is recovering".into()))
                    .into(),
            ))
        })
        .await;

        let error = result.unwrap_err();
        assert_eq!(error.api_error(), Some(FlussError::RequestTimeOut));
        assert_eq!(attempts, 4);
        assert_eq!(
            tokio::time::Instant::now().duration_since(started_at),
            std::time::Duration::from_millis(700)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bootstrap_retry_does_not_retry_non_retriable_error() {
        let mut attempts = 0;

        let result = Metadata::retry_bootstrap("localhost:9123", || {
            attempts += 1;
            std::future::ready(Err::<(), Error>(Error::IllegalArgument {
                message: "invalid bootstrap response".into(),
            }))
        })
        .await;

        assert!(matches!(result, Err(Error::IllegalArgument { .. })));
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn leader_for_returns_server() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Metadata::new_for_test(cluster);
        let leader = metadata
            .leader_for(&table_path, &TableBucket::new(1, 0))
            .await
            .unwrap()
            .expect("leader");
        assert_eq!(leader.id(), 1);
    }

    #[test]
    fn invalidate_server_removes_leader() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Metadata::new_for_test(cluster);
        metadata.invalidate_server(&1, vec![1]);
        let cluster = metadata.get_cluster();
        assert!(cluster.get_tablet_server(1).is_none());
    }

    #[test]
    fn evict_table_metadata_purges_cluster() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Metadata::new_for_test(cluster);
        metadata.evict_table_metadata(&table_path);
        let cluster = metadata.get_cluster();
        assert!(cluster.get_table_id(&table_path).is_none());
        assert!(cluster.opt_get_table(&table_path).is_none());
        assert!(cluster.leader_for(&TableBucket::new(1, 0)).is_none());
    }

    fn moved_to_server_2(table: &str, table_id: TableId) -> MetadataResponse {
        let mut bucket = pb_bucket(0);
        bucket.leader_id = Some(2);
        bucket.replica_id = vec![2];
        bucket.isr = vec![2];
        let table = pb_table_metadata(table, table_id, false, vec![bucket]);
        let mut response = pb_metadata_response(vec![table], vec![]);
        response.tablet_servers.push(PbServerNode {
            node_id: 2,
            host: "ts2".to_string(),
            ..response.tablet_servers[0].clone()
        });
        response
    }

    fn leader(cluster: &Cluster, table_id: TableId) -> Option<i32> {
        cluster
            .leader_for(&TableBucket::new(table_id, 0))
            .map(ServerNode::id)
    }

    #[test]
    fn concurrent_changes_are_not_lost() {
        let tables = ["a", "b", "c"]
            .into_iter()
            .zip(1..)
            .map(|(name, id)| pb_table_metadata(name, id, false, vec![pb_bucket(0)]))
            .collect();
        let cluster = Cluster::from_metadata_response(pb_metadata_response(tables, vec![]), None);
        let metadata = Metadata::new_for_test(Arc::new(cluster.unwrap()));
        let metadata = &metadata;
        let table_c = PhysicalTablePath::of(Arc::new(TablePath::new("db", "c")));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        std::thread::scope(|s| {
            // An invalidation that holds the lock until released.
            let invalidation = s.spawn(move || {
                metadata.invalidate(|cluster| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Some(cluster.invalidate_physical_table_meta(&HashSet::from([table_c])))
                })
            });
            entered_rx.recv().unwrap();
            let updates = [("a", 1), ("b", 2)].map(|(table, id)| {
                s.spawn(move || {
                    futures::executor::block_on(metadata.update(moved_to_server_2(table, id)))
                })
            });
            // Time for a change that reads outside the lock to read the old cluster.
            std::thread::sleep(Duration::from_millis(50));
            // Readers do not wait for a running change.
            assert_eq!(leader(&metadata.load_cluster(), 3), Some(1));
            release_tx.send(()).unwrap();
            assert!(invalidation.join().unwrap());
            for update in updates {
                update.join().unwrap().unwrap();
            }
        });
        let cluster = metadata.get_cluster();
        assert_eq!(leader(&cluster, 1), Some(2));
        assert_eq!(leader(&cluster, 2), Some(2));
        assert_eq!(leader(&cluster, 3), None);
    }

    #[tokio::test]
    async fn a_failure_at_an_old_address_does_not_exclude_the_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let old_port = listener.local_addr().unwrap().port();
        let cluster = Cluster::from_metadata_response(server_metadata(&[1], old_port), None);
        let metadata = Arc::new(Metadata::new_for_test(Arc::new(cluster.unwrap())));
        let (received_tx, received_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        // The old address holds the refresh until released, then drops it.
        let server = tokio::spawn(async move {
            let mut stream =
                accept_handshake(&listener, ServerType::TabletServer, &[ApiKey::MetaData]).await;
            read_request(&mut stream, ApiKey::MetaData).await;
            received_tx.send(()).unwrap();
            release_rx.await.unwrap();
        });
        let refresh = tokio::spawn({
            let metadata = Arc::clone(&metadata);
            async move {
                metadata
                    .update_tables_metadata(&HashSet::new(), &HashSet::new(), vec![])
                    .await
            }
        });
        received_rx.await.unwrap();
        let new_port = 9123;
        metadata
            .update(server_metadata(&[1], new_port))
            .await
            .unwrap();
        release_tx.send(()).unwrap();
        server.await.unwrap();
        assert!(refresh.await.unwrap().unwrap_err().is_retriable());
        assert_eq!(
            metadata.server_for_refresh().map(|server| server.port()),
            Some(u32::from(new_port))
        );
    }

    #[test]
    fn invalidate_physical_table_meta_skips_dropped_leaders() {
        let table_a = TablePath::new("db".to_string(), "a".to_string());
        let table_b = TablePath::new("db".to_string(), "b".to_string());
        let metadata = Metadata::new_for_test(Arc::new(build_cluster_with_tables(
            &[(&table_a, 1, 1), (&table_b, 2, 1)],
            9092,
        )));
        let path_a = PhysicalTablePath::of(Arc::new(table_a));
        let path_b = PhysicalTablePath::of(Arc::new(table_b));
        metadata.invalidate_physical_table_meta(&HashSet::from([path_a.clone()]));
        let cluster = metadata.get_cluster();
        assert_eq!(leader(&cluster, 1), None);
        let changes = metadata.subscribe_cluster_changes();

        metadata.invalidate_physical_table_meta(&HashSet::from([path_a.clone()]));
        assert!(Arc::ptr_eq(&cluster, &metadata.get_cluster()));
        assert!(!changes.has_changed().unwrap());

        metadata.invalidate_physical_table_meta(&HashSet::from([path_a, path_b]));
        assert!(changes.has_changed().unwrap());
        assert_eq!(leader(&metadata.get_cluster(), 2), None);
    }

    #[test]
    fn invalidate_partition_if_unchanged_skips_a_newer_table() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let metadata = Metadata::new_for_test(build_cluster_arc(&table_path, 2, 1));
        let partition_path =
            PhysicalTablePath::of_partitioned(Arc::new(table_path), Some("p1".to_string()));

        assert!(!metadata.invalidate_partition_if_unchanged(&partition_path, Some(1), None));
        assert!(metadata.invalidate_partition_if_unchanged(&partition_path, Some(2), None));
    }

    #[test]
    fn bootstrap_failure_preserves_last_connection_error() {
        let authentication_error = Error::FlussAPIError {
            api_error: ApiError {
                code: FlussError::AuthenticateException.code(),
                message: "Authentication failed".to_string(),
            },
        };

        let error = Metadata::bootstrap_initialization_error(
            "127.0.0.1:9123",
            vec!["127.0.0.1:9123: Authentication failed".to_string()],
            Some(authentication_error),
        );

        assert_eq!(error.api_error(), Some(FlussError::AuthenticateException));
    }

    #[tokio::test]
    async fn bootstrap_keeps_the_configured_host_name() {
        for (address, host) in [
            ("127.0.0.1:8080", "127.0.0.1"),
            ("localhost:8080", "localhost"),
            ("[::1]:8080", "::1"),
        ] {
            let node = Metadata::resolve_bootstrap(address).await.unwrap();
            assert_eq!((node.host(), node.port()), (host, 8080));
        }
        assert!(Metadata::resolve_bootstrap("localhost").await.is_err());
        assert!(
            Metadata::resolve_bootstrap("localhost:99999")
                .await
                .is_err()
        );
    }

    #[test]
    fn bootstrap_list_ignores_empty_entries_and_rejects_an_empty_list() {
        assert_eq!(
            Metadata::bootstrap_addresses("127.0.0.1:8080, ,localhost:9090,").unwrap(),
            ["127.0.0.1:8080", "localhost:9090"]
        );
        assert!(Metadata::bootstrap_addresses(" , ").is_err());
    }
}
