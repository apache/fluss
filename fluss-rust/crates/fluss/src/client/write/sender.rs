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

use crate::client::admin::FlussAdmin;
use crate::client::broadcast;
use crate::client::metadata::Metadata;
use crate::client::write::IdempotenceManager;
use crate::client::write::batch::WriteBatch;
use crate::client::{HistoricalRerouteTarget, ReadyWriteBatch, RecordAccumulator};
use crate::cluster::Cluster;
use crate::error::Error::UnexpectedError;
use crate::error::{Error, FlussError, Result};
use crate::metadata::{
    HISTORICAL_PARTITION_VALUE, PhysicalTablePath, ResolvedPartitionSpec, TableBucket, TableInfo,
    TableOrPartition, TablePath,
};
use crate::metrics::WriterMetrics;
use crate::proto::{
    PbProduceLogRespForBucket, PbPutKvRespForBucket, PbTablePath, ProduceLogResponse, PutKvResponse,
};
use crate::record::{NO_BATCH_SEQUENCE, NO_WRITER_ID};
use crate::rpc::ServerConnection;
use crate::rpc::message::{InitWriterRequest, ProduceLogRequest, PutKvRequest};
use crate::{BucketId, PartitionId, TableId};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use log::{debug, info, warn};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

type SendFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
/// Resolves to the unknown leaders it refreshed and what to do with them next.
type RefreshFuture<'a> =
    Pin<Box<dyn Future<Output = (HashSet<Arc<PhysicalTablePath>>, RefreshOutcome)> + Send + 'a>>;
type CreateFuture<'a> = Pin<Box<dyn Future<Output = Arc<PhysicalTablePath>> + Send + 'a>>;
type DispatchFuture<'a> =
    Pin<Box<dyn Future<Output = (i32, Result<Vec<SendFuture<'a>>>)> + Send + 'a>>;

/// Result of a synchronous drain: batches, optional delay, and unknown leader tables.
type DrainResult = (
    HashMap<i32, Vec<ReadyWriteBatch>>,
    Option<u64>,
    HashSet<Arc<PhysicalTablePath>>,
);

struct DeferredRetryBatch {
    batch: ReadyWriteBatch,
    error: FlussError,
    message: String,
}

/// Correlates a write request entry with its per-bucket response. Different original partitions
/// routed to `__historical__` can share the same `TableBucket` in one request and are
/// distinguished by `original_partition_name`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WriteBatchKey {
    table_bucket: TableBucket,
    original_partition_name: Option<String>,
}

impl WriteBatchKey {
    fn from_batch(batch: &ReadyWriteBatch) -> Self {
        Self {
            table_bucket: batch.table_bucket.clone(),
            original_partition_name: batch
                .write_batch
                .original_partition_name()
                .map(str::to_string),
        }
    }

    #[cfg(test)]
    fn normal(table_bucket: TableBucket) -> Self {
        Self {
            table_bucket,
            original_partition_name: None,
        }
    }
}

/// What a metadata refresh for unknown leaders leaves to the run loop.
#[derive(Clone, Copy, Debug, PartialEq)]
enum RefreshOutcome {
    /// Nothing until the next refresh.
    Done,
    /// The request failed as a whole, e.g. for a missing partition or a table re-created under
    /// the same path, so each path is refreshed again on its own.
    RefreshEach,
    /// The partition is missing and should be created.
    Create,
}

/// At most one drained round per node. Further batches stay in the accumulator, retaining its
/// memory budget and retry ordering. A round holds its node's dispatch slot only while its
/// frames are written; responses never occupy a slot.
#[derive(Default)]
struct SendQueues {
    /// Drained rounds waiting for their node to become idle.
    nodes: HashMap<i32, Vec<ReadyWriteBatch>>,
    /// Nodes whose round is currently being written.
    dispatching: HashSet<i32>,
}

impl SendQueues {
    fn enqueue(&mut self, batches: HashMap<i32, Vec<ReadyWriteBatch>>) {
        for (node, batches) in batches {
            debug_assert!(!self.is_busy(node));
            self.nodes.insert(node, batches);
        }
    }

    fn dispatch<'a>(
        &mut self,
        sender: &'a Sender,
        dispatches: &FuturesUnordered<DispatchFuture<'a>>,
    ) {
        let idle: Vec<i32> = self
            .nodes
            .keys()
            .copied()
            .filter(|node| !self.dispatching.contains(node))
            .collect();
        for node in idle {
            if let Some(batches) = self.nodes.remove(&node) {
                self.dispatching.insert(node);
                dispatches.push(Box::pin(async move {
                    (
                        node,
                        sender.dispatch_node_round(node, sender.ack, batches).await,
                    )
                }));
            }
        }
    }

    fn complete_dispatch(&mut self, node: i32) {
        self.dispatching.remove(&node);
    }

    /// Draining a busy node again would exceed the in-flight window and give up the memory
    /// budget the accumulator still holds for its batches.
    fn is_busy(&self, node: i32) -> bool {
        self.nodes.contains_key(&node) || self.dispatching.contains(&node)
    }

    /// Nothing queued and nothing being written. Shutdown waits for this before finishing.
    fn is_idle(&self) -> bool {
        self.nodes.is_empty() && self.dispatching.is_empty()
    }
}

struct InFlightBatch {
    batch_id: i64,
    write_target_path: Arc<PhysicalTablePath>,
}

#[allow(dead_code)]
pub struct Sender {
    running: AtomicBool,
    metadata: Arc<Metadata>,
    accumulator: Arc<RecordAccumulator>,
    in_flight_batches: Mutex<HashMap<TableBucket, Vec<InFlightBatch>>>,
    max_request_size: i32,
    ack: i16,
    max_request_timeout_ms: i32,
    retries: i32,
    retry_backoff_ms: u64,
    retry_max_backoff_ms: u64,
    idempotence_manager: Arc<IdempotenceManager>,
    metrics: Arc<WriterMetrics>,
    /// Creates the missing partitions that writes target. `None` fails those writes instead.
    partition_creator: Option<Arc<FlussAdmin>>,
    /// Rate-limits repeated retry WARN logs per `(TableBucket, error_code)` to `(last_warn, suppressed)`.
    retry_warn_state: Mutex<HashMap<(TableBucket, i32), (Instant, u64)>>,
}

impl Sender {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        metadata: Arc<Metadata>,
        accumulator: Arc<RecordAccumulator>,
        max_request_size: i32,
        max_request_timeout_ms: i32,
        ack: i16,
        retries: i32,
        retry_backoff_ms: u64,
        retry_max_backoff_ms: u64,
        idempotence_manager: Arc<IdempotenceManager>,
        metrics: Arc<WriterMetrics>,
    ) -> Self {
        Self {
            running: AtomicBool::new(true),
            metadata,
            accumulator,
            in_flight_batches: Default::default(),
            max_request_size,
            ack,
            max_request_timeout_ms,
            retries,
            retry_backoff_ms,
            retry_max_backoff_ms,
            idempotence_manager,
            metrics,
            partition_creator: None,
            retry_warn_state: Default::default(),
        }
    }

    const RETRY_WARN_INTERVAL: Duration = Duration::from_secs(10);

    pub fn with_partition_creator(mut self, admin: Arc<FlussAdmin>) -> Self {
        self.partition_creator = Some(admin);
        self
    }

    const WRITER_ID_RETRY_TIMES: u32 = 3;
    const WRITER_ID_RETRY_INTERVAL_MS: u64 = 100;

    async fn maybe_wait_for_writer_id(&self) -> Result<()> {
        if !self.idempotence_manager.is_enabled() || self.idempotence_manager.has_writer_id() {
            return Ok(());
        }
        let mut retry_count = 0u32;
        loop {
            match self.try_init_writer_id().await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    // Authorization errors are not transient — fail immediately.
                    if e.api_error() == Some(FlussError::AuthorizationException) {
                        return Err(e);
                    }
                    if retry_count >= Self::WRITER_ID_RETRY_TIMES {
                        return Err(e);
                    }
                    if e.api_error().is_some_and(Self::is_invalid_metadata_error) {
                        let physical_paths = self.accumulator.write_target_paths();
                        let physical_refs: HashSet<&Arc<PhysicalTablePath>> =
                            physical_paths.iter().collect();
                        if let Err(meta_err) = self
                            .metadata
                            .update_tables_metadata(&HashSet::new(), &physical_refs, vec![])
                            .await
                        {
                            warn!("Failed to refresh metadata after writer ID error: {meta_err}");
                        }
                    }
                    retry_count += 1;
                    let delay_ms = Self::WRITER_ID_RETRY_INTERVAL_MS * 2u64.pow(retry_count);
                    warn!(
                        "Failed to allocate writer ID (attempt {retry_count}/{}), retrying in {delay_ms}ms: {e}",
                        Self::WRITER_ID_RETRY_TIMES,
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
    }

    async fn try_init_writer_id(&self) -> Result<()> {
        // Deduplicate by (database, table) since multiple physical paths (partitions)
        // may share the same table. Matches Java's Set<TablePath> dedup.
        let mut seen = HashSet::new();
        let table_paths: Vec<PbTablePath> = self
            .accumulator
            .write_target_paths()
            .iter()
            .filter_map(|path| {
                let key = (
                    path.get_database_name().to_string(),
                    path.get_table_name().to_string(),
                );
                if seen.insert(key.clone()) {
                    Some(PbTablePath {
                        database_name: key.0,
                        table_name: key.1,
                    })
                } else {
                    None
                }
            })
            .collect();
        if table_paths.is_empty() {
            debug!("No table paths in batches, skipping writer ID allocation");
            return Ok(());
        }
        let cluster = self.metadata.get_cluster();
        let server = cluster.get_one_available_server().ok_or(UnexpectedError {
            message: "No tablet server available to allocate writer ID".to_string(),
            source: None,
        })?;
        let connection = self.metadata.get_connection(server).await?;
        let response = connection
            .request(InitWriterRequest::new(table_paths))
            .await?;
        self.idempotence_manager.set_writer_id(response.writer_id);
        debug!(
            "Allocated writer ID {} for idempotent writes",
            response.writer_id
        );
        Ok(())
    }

    fn maybe_abort_batches(&self, error: &crate::error::Error) {
        if self.accumulator.has_incomplete() {
            warn!("Aborting write batches due to fatal error: {error}");
            self.accumulator.abort_batches(broadcast::Error::Client {
                message: format!("Writer ID allocation failed: {error}"),
            });
        }
    }

    /// Fully synchronous drain: `ready()` → `drain()` → enqueue ordered requests.
    /// No async work — safe to call on the hot path without starving
    /// `pending.next()`. Returns unknown leader tables so the caller can
    /// schedule a concurrent metadata refresh.
    fn drain_ready_sends(&self, queues: &SendQueues) -> Result<DrainResult> {
        let cluster = self.metadata.get_cluster();
        let mut ready_check_result = self.accumulator.ready(&cluster)?;
        ready_check_result
            .ready_nodes
            .retain(|node| !queues.is_busy(node.id()));

        let unknown_leaders = ready_check_result.unknown_leader_tables;

        if ready_check_result.ready_nodes.is_empty() {
            return Ok((
                HashMap::new(),
                Some(ready_check_result.next_ready_check_delay_ms as u64),
                unknown_leaders,
            ));
        }

        let batches = self.accumulator.drain(
            cluster.clone(),
            &ready_check_result.ready_nodes,
            self.max_request_size,
        )?;

        if !batches.is_empty() {
            self.add_to_inflight_batches(&batches);
        }

        Ok((
            batches,
            Some(ready_check_result.next_ready_check_delay_ms as u64),
            unknown_leaders,
        ))
    }

    /// Refreshes the metadata of unknown leaders in one request. Runs as a concurrent
    /// maintenance task so it never blocks the response-processing hot path. The request is
    /// bounded by the request timeout, so a lost response doesn't keep its paths from later
    /// refreshes.
    async fn refresh_unknown_leaders(
        &self,
        unknown_leaders: &HashSet<Arc<PhysicalTablePath>>,
    ) -> RefreshOutcome {
        let mut table_paths: HashSet<&TablePath> = HashSet::new();
        let mut physical_table_paths: HashSet<&Arc<PhysicalTablePath>> = HashSet::new();

        for path in unknown_leaders {
            if path.get_partition_name().is_some() {
                physical_table_paths.insert(path);
            } else {
                table_paths.insert(path.get_table_path());
            }
        }

        match self
            .with_request_timeout(self.metadata.update_tables_metadata(
                &table_paths,
                &physical_table_paths,
                vec![],
            ))
            .await
        {
            Ok(()) => {
                for path in unknown_leaders {
                    self.accumulator.clear_retirement_check(path);
                }
                debug!("Updated metadata for unknown leader tables: {unknown_leaders:?}");
                RefreshOutcome::Done
            }
            Err(e) if e.is_retriable() => {
                warn!("Metadata refresh for unknown leaders failed: {e}");
                RefreshOutcome::Done
            }
            Err(e) => {
                debug!("Refreshing unknown leaders one by one: {e}");
                RefreshOutcome::RefreshEach
            }
        }
    }

    /// Refreshes unknown leaders whose request failed as a whole: the tables in one request and
    /// each partition on its own.
    fn refresh_each<'a>(
        &'a self,
        unknown_leaders: HashSet<Arc<PhysicalTablePath>>,
    ) -> Vec<RefreshFuture<'a>> {
        let (partitions, tables): (HashSet<_>, HashSet<_>) = unknown_leaders
            .into_iter()
            .partition(|path| path.get_partition_name().is_some());
        let mut refreshes: Vec<RefreshFuture<'a>> = Vec::with_capacity(partitions.len() + 1);
        if !tables.is_empty() {
            refreshes.push(Box::pin(async move {
                let table_paths = tables.iter().map(|path| path.get_table_path()).collect();
                if let Err(e) = self
                    .with_request_timeout(self.metadata.update_tables_metadata(
                        &table_paths,
                        &HashSet::new(),
                        vec![],
                    ))
                    .await
                {
                    warn!("Failed to refresh metadata for unknown leader tables: {e}");
                }
                (tables, RefreshOutcome::Done)
            }));
        }
        for path in partitions {
            refreshes.push(Box::pin(async move {
                let outcome = self.refresh_partition(&path).await;
                (HashSet::from([path]), outcome)
            }));
        }
        refreshes
    }

    /// Refreshes one partition from the server, as a cached partition may be missing a leader or
    /// have been dropped. Non-missing errors or stale missing results superseded by newer metadata
    /// are left to the next refresh.
    ///
    /// For expired partitions on historical-partition-enabled tables, writes cannot reuse a
    /// sequence assigned for the dropped original partition across physical buckets and cannot
    /// reroute safely while requests to the original partition remain in flight (doing so could
    /// reorder or duplicate writes if an in-flight request still succeeds). Such batches fail
    /// with `PartitionNotExists`; otherwise unsequenced writes reroute to `__historical__`.
    /// Missing `__historical__` targets fail dropped-table writes with `TableNotExist` and
    /// current-table writes with `PartitionNotExists`. Non-expired missing partitions keep the
    /// normal dynamic creation / `PartitionNotExists` policy.
    async fn refresh_partition(&self, path: &Arc<PhysicalTablePath>) -> RefreshOutcome {
        // The table goes first, in a request of its own, as a dropped table fails a request as a
        // whole. This finds a table re-created under the same path, whose partitions the metadata
        // can't place otherwise, and a coordinator that moved.
        let table_path = path.get_table_path();
        if let Err(e) = self
            .with_request_timeout(self.metadata.update_table_metadata(table_path))
            .await
        {
            warn!("Failed to refresh table {table_path} of partition {path}: {e}");
        }
        let (table_id, partition_id, table_info) = {
            let cluster = self.metadata.get_cluster();
            (
                cluster.get_table_id(table_path),
                cluster.get_partition_id(path),
                cluster.opt_get_table(table_path).cloned(),
            )
        };
        match self
            .with_request_timeout(
                self.metadata
                    .update_physical_table_metadata(std::slice::from_ref(path)),
            )
            .await
        {
            Ok(()) => {
                self.accumulator.clear_retirement_check(path);
                return RefreshOutcome::Done;
            }
            Err(e) if e.api_error() == Some(FlussError::PartitionNotExists) => {}
            Err(e) => {
                warn!("Failed to refresh metadata for partition {path}: {e}");
                return RefreshOutcome::Done;
            }
        }

        if path.get_partition_name().map(String::as_str) == Some(HISTORICAL_PARTITION_VALUE) {
            if let Some(current_table_id) = table_id {
                self.accumulator
                    .fail_dropped_table_batches_for_target(path, current_table_id);
            }
            if !self
                .metadata
                .evict_partition_if_unchanged(path, table_id, partition_id)
            {
                return RefreshOutcome::Done;
            }
            warn!(
                "Failing pending historical writes to {path}: refreshed metadata confirms the partition no longer exists (table_id={table_id:?}, cached partition_id={partition_id:?})"
            );
            self.accumulator.fail_queued_batches_for_target(
                path,
                table_id,
                broadcast::Error::WriteFailed {
                    code: FlussError::PartitionNotExists.code(),
                    message: format!(
                        "Cannot continue historical writes to {path} because refreshed metadata confirms that the partition no longer exists."
                    ),
                },
            );
            return RefreshOutcome::Done;
        }

        if let Some(table_info) = table_info.as_ref() {
            match table_info
                .get_table_config()
                .is_historical_partition_enabled()
            {
                Ok(true)
                    if RecordAccumulator::original_partition_may_be_expired(
                        path,
                        table_info,
                        jiff::Timestamp::now(),
                    ) =>
                {
                    self.reroute_missing_partition_to_historical(
                        path,
                        table_id,
                        partition_id,
                        table_info,
                    )
                    .await;
                    return RefreshOutcome::Done;
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(
                        "Failing pending writes to {path}: invalid historical partition table configuration: {e}"
                    );
                    self.accumulator.fail_queued_batches_for_partition(
                        path,
                        table_id,
                        broadcast::Error::WriteFailed {
                            code: FlussError::InvalidTableException.code(),
                            message: e.to_string(),
                        },
                    );
                    return RefreshOutcome::Done;
                }
            }
        }

        // Cached leaders of a dropped partition would keep receiving its writes.
        if !self
            .metadata
            .invalidate_partition_leaders_if_unchanged(path, table_id, partition_id)
        {
            let cluster = self.metadata.get_cluster();
            warn!(
                "Ignoring that partition {path} does not exist: requested for table_id={table_id:?}, partition_id={partition_id:?}, but the metadata has since learned table_id={:?}, partition_id={:?}",
                cluster.get_table_id(table_path),
                cluster.get_partition_id(path)
            );
            return RefreshOutcome::Done;
        }

        if self.partition_creator.is_none() {
            warn!(
                "Failing pending writes to {path}: the partition does not exist (table_id={table_id:?}, cached partition_id={partition_id:?})"
            );
            self.accumulator.fail_queued_batches_for_partition(
                path,
                None,
                broadcast::Error::WriteFailed {
                    code: FlussError::PartitionNotExists.code(),
                    message: format!(
                        "Partition {path} does not exist and dynamic partition creation is disabled."
                    ),
                },
            );
            return RefreshOutcome::Done;
        }

        // Re-sequencing a retried write could reorder it with writes still in flight, so it fails
        // here instead of creating a partition it couldn't be sent to.
        self.accumulator.fail_sequenced_batches_for_partition(
            path,
            partition_id,
            broadcast::Error::WriteFailed {
                code: FlussError::PartitionNotExists.code(),
                message: format!(
                    "Partition {path} with partition_id={partition_id:?} was dropped, so this retried write was not sent again."
                ),
            },
        );
        // The partition is created by path, in the table now under it, whose partition keys may
        // differ from those of a dropped table the writes were appended to.
        if let Some(table_id) = table_id {
            self.accumulator
                .fail_dropped_table_batches_for_partition(path, table_id);
        }
        if self
            .accumulator
            .has_queued_batches_for_partition(path, table_id)
        {
            RefreshOutcome::Create
        } else {
            RefreshOutcome::Done
        }
    }

    async fn reroute_missing_partition_to_historical(
        &self,
        path: &Arc<PhysicalTablePath>,
        table_id: Option<TableId>,
        partition_id: Option<PartitionId>,
        table_info: &TableInfo,
    ) {
        let table_path = path.get_table_path();
        if !self
            .metadata
            .evict_partition_if_unchanged(path, table_id, partition_id)
        {
            let cluster = self.metadata.get_cluster();
            warn!(
                "Ignoring that partition {path} does not exist: requested for table_id={table_id:?}, partition_id={partition_id:?}, but the metadata has since learned table_id={:?}, partition_id={:?}",
                cluster.get_table_id(table_path),
                cluster.get_partition_id(path)
            );
            return;
        }

        self.accumulator.fail_sequenced_batches_for_partition(
            path,
            partition_id,
            broadcast::Error::WriteFailed {
                code: FlussError::PartitionNotExists.code(),
                message: format!(
                    "Partition {path} with partition_id={partition_id:?} was dropped, so this retried write was not rerouted to the historical partition."
                ),
            },
        );
        if let Some(table_id) = table_id {
            self.accumulator
                .fail_dropped_table_batches_for_partition(path, table_id);
        }

        if self.has_in_flight_batches_for_target(table_id, path) {
            warn!(
                "Failing queued writes to missing partition {path} while requests to it are still in flight (table_id={table_id:?}, partition_id={partition_id:?})"
            );
            self.accumulator.fail_queued_batches_for_partition(
                path,
                table_id,
                broadcast::Error::WriteFailed {
                    code: FlussError::PartitionNotExists.code(),
                    message: format!(
                        "Cannot safely reroute writes from missing partition {path} while requests to it are still in flight because rerouting them to the historical partition could break idempotence."
                    ),
                },
            );
            return;
        }

        let Some(table_id) = table_id else {
            return;
        };

        let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        let historical_exists = match self
            .with_request_timeout(
                self.metadata
                    .update_physical_table_metadata(std::slice::from_ref(&historical_path)),
            )
            .await
        {
            Ok(()) => true,
            Err(e) if e.api_error() == Some(FlussError::PartitionNotExists) => false,
            Err(e) => {
                warn!("Failed to refresh metadata for historical partition {historical_path}: {e}");
                return;
            }
        };

        let cluster = self.metadata.get_cluster();
        if let Some(current_table_id) = cluster.get_table_id(table_path)
            && current_table_id != table_id
        {
            if current_table_id > table_id {
                self.accumulator
                    .fail_dropped_table_batches_for_partition(path, current_table_id);
            }
            return;
        }
        if let Some(live_partition_id) = cluster.get_partition_id(path)
            && partition_id.is_none_or(|old_id| live_partition_id > old_id)
        {
            // Another metadata refresh already discovered a live original partition while
            // `__historical__` was being fetched; keep writes on the original partition even
            // when `__historical__` does not exist.
            self.accumulator.clear_retirement_check(path);
            debug!(
                "Cancelled historical reroute for {path} (table_id={table_id}, old_partition_id={partition_id:?}): metadata already discovered live partition_id={live_partition_id}."
            );
            return;
        }
        if historical_exists
            && let Some(historical_partition_id) = cluster.get_partition_id(&historical_path)
        {
            let historical_bucket_count = cluster
                .bucket_count(TableOrPartition::Partition(historical_partition_id))
                .unwrap_or(table_info.num_buckets);
            if let Some(moved_batches) = self.accumulator.reroute_queued_writes_to_historical(
                path,
                HistoricalRerouteTarget {
                    historical_path: Arc::clone(&historical_path),
                    table_id,
                    retired_partition_id: partition_id,
                    historical_partition_id,
                    historical_bucket_count,
                    checked_cluster_generation: Some(cluster.snapshot_generation()),
                },
            ) {
                info!(
                    "Switched write route for partition {path} (table_id={table_id}, old_partition_id={partition_id:?}) to {historical_path} (partition_id={historical_partition_id}, moved_batches={moved_batches})."
                );
            }
            return;
        }

        warn!(
            "Failing pending writes to {path}: historical write target {historical_path} does not exist"
        );
        self.accumulator.fail_queued_batches_for_partition(
            path,
            Some(table_id),
            broadcast::Error::WriteFailed {
                code: FlussError::PartitionNotExists.code(),
                message: format!(
                    "Cannot reroute writes from {path} because historical write target {historical_path} does not exist according to refreshed metadata."
                ),
            },
        );
    }

    fn has_in_flight_batches_for_target(
        &self,
        table_id: Option<TableId>,
        target_path: &PhysicalTablePath,
    ) -> bool {
        self.in_flight_batches.lock().iter().any(|(tb, batches)| {
            table_id.is_none_or(|id| tb.table_id() == id)
                && batches
                    .iter()
                    .any(|entry| entry.write_target_path.as_ref() == target_path)
        })
    }

    /// Creates a partition that writes target. Until the tablet servers learn about it, a later
    /// refresh asks to create it again, which the coordinator ignores. Each request is bounded
    /// by the request timeout, so a lost response doesn't block later attempts.
    async fn create_missing_partition(&self, path: &PhysicalTablePath) {
        let Some(admin) = &self.partition_creator else {
            return;
        };
        let cluster = self.metadata.get_cluster();
        let table_id = cluster.get_table_id(path.get_table_path());
        let coordinator = cluster.get_coordinator_server().map(|node| node.url());
        let result = self
            .with_request_timeout(Self::create_partition(admin, path, &cluster))
            .await;
        match result {
            Ok(()) => {
                info!("Partition {path} was created, or already existed, for pending writes")
            }
            Err(e) if coordinator.is_none() || e.is_retriable() => {
                // The next attempt refreshes the table, which finds a coordinator that moved.
                warn!(
                    "Failed to create partition {path} of table_id={table_id:?} on coordinator {}, retrying: {e}",
                    coordinator.as_deref().unwrap_or("unknown")
                );
            }
            Err(e) => {
                // Only the writes of the table the partition was created for, as a table
                // re-created under the same path meanwhile has its own partitions.
                warn!(
                    "Failing pending writes to {path} of table_id={table_id:?}: creating the partition failed: {e}"
                );
                let message = format!("Failed to create partition {path}: {e}");
                let error = match &e {
                    Error::FlussAPIError { api_error } => broadcast::Error::WriteFailed {
                        code: api_error.code,
                        message,
                    },
                    _ => broadcast::Error::Client { message },
                };
                self.accumulator
                    .fail_queued_batches_for_partition(path, table_id, error);
            }
        }
    }

    /// Fails `request` as retriable when it gets no response within the request timeout.
    async fn with_request_timeout<T>(&self, request: impl Future<Output = Result<T>>) -> Result<T> {
        let timeout = Duration::from_millis(self.max_request_timeout_ms as u64);
        tokio::time::timeout(timeout, request)
            .await
            .unwrap_or_else(|_| {
                Err(Error::FlussAPIError {
                    api_error: FlussError::RequestTimeOut
                        .to_api_error(Some(format!("No response within {timeout:?}"))),
                })
            })
    }

    async fn create_partition(
        admin: &FlussAdmin,
        path: &PhysicalTablePath,
        cluster: &Cluster,
    ) -> Result<()> {
        let table_path = path.get_table_path();
        let partition_name = path
            .get_partition_name()
            .ok_or_else(|| Error::IllegalArgument {
                message: format!("{path} is not a partition"),
            })?;
        let partition_keys = Arc::clone(cluster.get_table(table_path)?.get_partition_keys());
        let partition_spec =
            ResolvedPartitionSpec::try_from_partition_name(partition_keys, partition_name)?
                .to_partition_spec();
        admin
            .create_partition(table_path, &partition_spec, true)
            .await
    }

    fn add_to_inflight_batches(&self, batches: &HashMap<i32, Vec<ReadyWriteBatch>>) {
        let mut in_flight = self.in_flight_batches.lock();
        for batch_list in batches.values() {
            for batch in batch_list {
                in_flight
                    .entry(batch.table_bucket.clone())
                    .or_default()
                    .push(InFlightBatch {
                        batch_id: batch.write_batch.batch_id(),
                        write_target_path: batch.write_batch.write_target_path(),
                    });
            }
        }
    }

    #[cfg(test)]
    async fn send_write_request(
        &self,
        destination: i32,
        acks: i16,
        batches: Vec<ReadyWriteBatch>,
    ) -> Result<()> {
        for response in self.dispatch_node_round(destination, acks, batches).await? {
            response.await?;
        }
        Ok(())
    }

    /// Dispatches one node's drained round over a single connection. Acquiring the connection
    /// once per round keeps an unreachable node at one connect timeout instead of one per
    /// table. Frames are written in drain order and each response is awaited separately, so the
    /// slot is released as soon as the round's last frame is on the wire.
    async fn dispatch_node_round(
        &self,
        destination: i32,
        acks: i16,
        batches: Vec<ReadyWriteBatch>,
    ) -> Result<Vec<SendFuture<'_>>> {
        if batches.is_empty() {
            return Ok(Vec::new());
        }

        // Record attempted-send per-batch metrics for the whole drained set
        // up front, before any early return (unknown leader, connection
        // failure) can drop batches. So a leader/connection failure
        // still counts toward `records_send_total` / `bytes_send_total`.
        // Retries re-drain the batch and therefore contribute one sample per
        // send attempt.
        self.record_request_batch_metrics(&batches);

        let cluster = self.metadata.get_cluster();
        let destination_node = match cluster.get_tablet_server(destination) {
            Some(node) => node,
            None => {
                self.handle_batches_with_error(
                    batches,
                    FlussError::LeaderNotAvailableException,
                    format!("Destination node not found in metadata cache {destination}."),
                )
                .await?;
                return Ok(Vec::new());
            }
        };
        let connection = match self.metadata.get_connection(destination_node).await {
            Ok(connection) => connection,
            Err(e) => {
                self.handle_batches_with_error(
                    batches,
                    FlussError::NetworkException,
                    format!("Failed to connect destination node {destination}: {e}"),
                )
                .await?;
                return Ok(Vec::new());
            }
        };

        // Group by table, then send normal and historical batches in separate requests over the
        // connection acquired above. Order within each group follows drain order; across tables it
        // does not matter, because sequences are per bucket and a bucket belongs to one table.
        let mut by_table: HashMap<TableId, Vec<ReadyWriteBatch>> = HashMap::new();
        for batch in batches {
            by_table
                .entry(batch.table_bucket.table_id())
                .or_default()
                .push(batch);
        }

        let mut responses = Vec::with_capacity(by_table.len());
        for (table_id, table_batches) in by_table {
            let (historical_batches, normal_batches): (Vec<_>, Vec<_>) = table_batches
                .into_iter()
                .partition(|batch| batch.write_batch.targets_historical_partition());

            for group_batches in [normal_batches, historical_batches] {
                let mut group_batches = self.prepare_group_batches_for_dispatch(group_batches);
                if group_batches.is_empty() {
                    continue;
                }
                let write_request = match Self::build_write_request(
                    table_id,
                    acks,
                    self.max_request_timeout_ms,
                    &mut group_batches,
                ) {
                    Ok(request) => request,
                    Err(e) => {
                        self.handle_batches_with_local_error(
                            group_batches,
                            format!("Failed to build write request: {e}"),
                        )?;
                        continue;
                    }
                };
                let mut records_by_key = HashMap::with_capacity(group_batches.len());
                for mut batch in group_batches {
                    if self.idempotence_manager.is_enabled()
                        && batch.write_batch.has_batch_sequence()
                    {
                        let last_acked = self
                            .idempotence_manager
                            .last_acked_sequence(&batch.table_bucket);
                        batch
                            .write_batch
                            .set_last_acked_sequence_at_send(last_acked);
                    }
                    let key = WriteBatchKey::from_batch(&batch);
                    let previous = records_by_key.insert(key, batch);
                    debug_assert!(
                        previous.is_none(),
                        "A write request contains a duplicate table bucket and original partition."
                    );
                }
                // A connection poisoned by an earlier table of this round fails the rest fast;
                // those batches are retriable and return to the accumulator.
                if let Some(response) = self
                    .dispatch_and_handle_response(
                        &connection,
                        write_request,
                        table_id,
                        records_by_key,
                    )
                    .await?
                {
                    responses.push(response);
                }
            }
        }
        Ok(responses)
    }

    /// Filters out batches completed or invalidated by a writer reset across connection setup or
    /// an earlier request group's socket write, then resyncs any adjusted retry sequence before
    /// encoding the wire request.
    fn prepare_group_batches_for_dispatch(
        &self,
        group_batches: Vec<ReadyWriteBatch>,
    ) -> Vec<ReadyWriteBatch> {
        let mut ready = Vec::with_capacity(group_batches.len());
        for mut batch in group_batches {
            if batch.write_batch.is_done() {
                self.remove_from_inflight_batches(&batch);
                continue;
            }
            let writer_id = batch.write_batch.writer_id();
            if self.idempotence_manager.is_enabled()
                && writer_id != NO_WRITER_ID
                && writer_id != self.idempotence_manager.writer_id()
            {
                self.fail_batch(
                    batch,
                    broadcast::Error::WriteFailed {
                        code: FlussError::UnknownWriterIdException.code(),
                        message: "Writer ID changed before the queued batch was dispatched".into(),
                    },
                    Some(FlussError::UnknownWriterIdException),
                    false,
                );
                continue;
            }
            self.accumulator
                .sync_adjusted_sequence(&batch.table_bucket, &mut batch.write_batch);
            ready.push(batch);
        }
        ready
    }

    fn build_write_request(
        table_id: TableId,
        acks: i16,
        timeout_ms: i32,
        request_batches: &mut [ReadyWriteBatch],
    ) -> Result<WriteRequest> {
        let first_batch = &request_batches.first().unwrap().write_batch;

        let request = match first_batch {
            WriteBatch::ArrowLog(_) => {
                let req = ProduceLogRequest::new(table_id, acks, timeout_ms, request_batches)?;
                WriteRequest::ProduceLog(req)
            }
            WriteBatch::Kv(kv_write_batch) => {
                let target_columns = kv_write_batch.target_columns();
                for batch in request_batches.iter().skip(1) {
                    match &batch.write_batch {
                        WriteBatch::ArrowLog(_) => {
                            return Err(UnexpectedError {
                                message: "Expecting KvWriteBatch but found ArrowLogWriteBatch"
                                    .to_string(),
                                source: None,
                            });
                        }
                        WriteBatch::Kv(kvb) => {
                            if target_columns != kvb.target_columns() {
                                return Err(UnexpectedError {
                                    message: format!(
                                        "All the write batches to make put kv request should have the same target columns, but got {:?} and {:?}.",
                                        target_columns,
                                        kvb.target_columns()
                                    ),
                                    source: None,
                                });
                            }
                        }
                    }
                }
                let cols = target_columns
                    .map(|arc| arc.iter().map(|&c| c as i32).collect())
                    .unwrap_or_default();
                let req = PutKvRequest::new(table_id, acks, timeout_ms, cols, request_batches)?;
                WriteRequest::PutKv(req)
            }
        };

        Ok(request)
    }

    async fn dispatch_and_handle_response(
        &self,
        connection: &ServerConnection,
        write_request: WriteRequest,
        table_id: TableId,
        mut records_by_key: HashMap<WriteBatchKey, ReadyWriteBatch>,
    ) -> Result<Option<SendFuture<'_>>> {
        macro_rules! send {
            ($request:expr) => {{
                let send_start = Instant::now();
                // Preserve the read task until ACK even if the RPC cache evicts this
                // connection after dispatch (the old request future held this Arc).
                let connection = Arc::clone(connection);
                match connection.dispatch_request($request).await {
                    Ok(pending) => Ok(Some(Box::pin(async move {
                        let _connection = connection;
                        let response_result = pending.receive().await;
                        self.metrics
                            .record_send_latency_ms(send_start.elapsed().as_secs_f64() * 1000.0);
                        match response_result {
                            Ok(response) => {
                                self.handle_write_response(table_id, &mut records_by_key, response)
                                    .await
                            }
                            Err(e) => {
                                let (fluss_error, message) = Self::classify_rpc_error(
                                    &e,
                                    "Failed to receive write response",
                                );
                                self.handle_batches_with_error(
                                    records_by_key.into_values().collect(),
                                    fluss_error,
                                    message,
                                )
                                .await
                            }
                        }
                    }) as SendFuture<'_>)),
                    Err(e) => {
                        self.metrics
                            .record_send_latency_ms(send_start.elapsed().as_secs_f64() * 1000.0);
                        let (fluss_error, message) =
                            Self::classify_rpc_error(&e, "Failed to send write request");
                        self.handle_batches_with_error(
                            records_by_key.into_values().collect(),
                            fluss_error,
                            message,
                        )
                        .await?;
                        Ok(None)
                    }
                }
            }};
        }
        match write_request {
            WriteRequest::ProduceLog(req) => send!(req),
            WriteRequest::PutKv(req) => send!(req),
        }
    }

    fn classify_rpc_error(error: &Error, fallback_prefix: &str) -> (FlussError, String) {
        match error {
            Error::FlussAPIError { api_error } => (
                FlussError::for_code(api_error.code),
                api_error.message.clone(),
            ),
            Error::UnsupportedVersion { message } => {
                (FlussError::UnsupportedVersion, message.clone())
            }
            _ => (
                FlussError::NetworkException,
                format!("{fallback_prefix}: {error}"),
            ),
        }
    }

    async fn handle_write_response<R: WriteResponse>(
        &self,
        table_id: TableId,
        records_by_key: &mut HashMap<WriteBatchKey, ReadyWriteBatch>,
        response: R,
    ) -> Result<()> {
        let mut invalid_metadata_tables: HashSet<TablePath> = HashSet::new();
        let mut invalid_physical_table_paths: HashSet<Arc<PhysicalTablePath>> = HashSet::new();
        let mut batches_to_retry: Vec<DeferredRetryBatch> = Vec::new();
        let mut deferred_unknown_table_batches: Vec<ReadyWriteBatch> = Vec::new();

        for bucket_resp in response.buckets_resp() {
            let tb = TableBucket::new_with_partition(
                table_id,
                bucket_resp.partition_id(),
                bucket_resp.bucket_id(),
            );
            if let Some(pressure) = bucket_resp.pressure() {
                self.accumulator.update_throttle(&tb, pressure);
            }
            let key = WriteBatchKey {
                table_bucket: tb.clone(),
                original_partition_name: bucket_resp.original_partition_name().map(str::to_string),
            };
            let bucket_error = bucket_resp
                .error_code()
                .filter(|&code| code != FlussError::None.code())
                .map(|code| {
                    let error = FlussError::for_code(code);
                    let message = bucket_resp
                        .error_message()
                        .cloned()
                        .unwrap_or_else(|| error.message().to_string());
                    (error, message)
                });

            if let Some(ready_batch) = records_by_key.remove(&key) {
                match bucket_error {
                    Some((error, message)) => {
                        if let Some(write_target_path) = self.handle_write_batch_error_deferred(
                            ready_batch,
                            error,
                            message,
                            &mut batches_to_retry,
                            &mut deferred_unknown_table_batches,
                        )? {
                            invalid_metadata_tables
                                .insert(write_target_path.get_table_path().clone());
                            invalid_physical_table_paths.insert(write_target_path);
                        }
                    }
                    None => self.complete_batch(ready_batch),
                }
                continue;
            }

            // Bucket-level routing errors (e.g. from `TabletService.collectRoutingErrors`) carry
            // no `original_partition_name`, so fan them out to all pending historical batches on
            // the same target bucket.
            if key.original_partition_name.is_none()
                && let Some((error, message)) = bucket_error.as_ref()
                && Self::is_bucket_routing_error(*error)
            {
                let mut matching_keys: Vec<WriteBatchKey> = records_by_key
                    .keys()
                    .filter(|k| k.table_bucket == tb && k.original_partition_name.is_some())
                    .cloned()
                    .collect();
                matching_keys
                    .sort_by(|a, b| a.original_partition_name.cmp(&b.original_partition_name));
                if !matching_keys.is_empty() {
                    for matched_key in matching_keys {
                        if let Some(ready_batch) = records_by_key.remove(&matched_key) {
                            if let Some(write_target_path) = self
                                .handle_write_batch_error_deferred(
                                    ready_batch,
                                    *error,
                                    message.clone(),
                                    &mut batches_to_retry,
                                    &mut deferred_unknown_table_batches,
                                )?
                            {
                                invalid_metadata_tables
                                    .insert(write_target_path.get_table_path().clone());
                                invalid_physical_table_paths.insert(write_target_path);
                            }
                        }
                    }
                    continue;
                }
            }

            warn!(
                "Ignoring unmatched write response entry for table bucket {} (original_partition={:?}, error={:?})",
                key.table_bucket, key.original_partition_name, bucket_error
            );
        }

        for (key, ready_batch) in records_by_key.drain() {
            if let Some(write_target_path) = self.handle_write_batch_error_deferred(
                ready_batch,
                FlussError::UnknownServerError,
                format!(
                    "Missing response for table bucket {} (original_partition={:?})",
                    key.table_bucket, key.original_partition_name
                ),
                &mut batches_to_retry,
                &mut deferred_unknown_table_batches,
            )? {
                invalid_metadata_tables.insert(write_target_path.get_table_path().clone());
                invalid_physical_table_paths.insert(write_target_path);
            }
        }

        self.invalidate_metadata_and_retry(
            invalid_metadata_tables,
            invalid_physical_table_paths,
            batches_to_retry,
            deferred_unknown_table_batches,
        )
        .await;
        Ok(())
    }

    // TODO: Java has a second overload `completeBatch(batch, bucket, logEndOffset)` used for
    // KV responses. When callers need write offset info, change BatchWriteResult to carry
    // optional offset metadata and plumb it through BroadcastOnce → ResultHandle → WriteResultFuture.
    fn complete_batch(&self, ready_write_batch: ReadyWriteBatch) {
        if self.idempotence_manager.is_enabled()
            && ready_write_batch.write_batch.batch_sequence() != NO_BATCH_SEQUENCE
        {
            self.idempotence_manager.handle_completed_batch(
                &ready_write_batch.table_bucket,
                ready_write_batch.write_batch.batch_id(),
                ready_write_batch.write_batch.writer_id(),
            );
        }
        self.finish_batch(ready_write_batch, Ok(()));
    }

    fn fail_batch(
        &self,
        ready_write_batch: ReadyWriteBatch,
        error: broadcast::Error,
        fluss_error: Option<FlussError>,
        adjust_sequences: bool,
    ) {
        if self.idempotence_manager.is_enabled()
            && ready_write_batch.write_batch.batch_sequence() != NO_BATCH_SEQUENCE
        {
            self.idempotence_manager.handle_failed_batch(
                &ready_write_batch.table_bucket,
                ready_write_batch.write_batch.batch_id(),
                ready_write_batch.write_batch.writer_id(),
                fluss_error,
                adjust_sequences,
            );
        }
        self.finish_batch(ready_write_batch, Err(error));
    }

    fn finish_batch(&self, ready_write_batch: ReadyWriteBatch, result: broadcast::Result<()>) {
        // Always remove the attempt, even if the batch was completed while it was in flight.
        self.remove_from_inflight_batches(&ready_write_batch);
        self.retry_warn_state
            .lock()
            .retain(|(bucket, _), _| bucket != &ready_write_batch.table_bucket);
        if ready_write_batch.write_batch.complete(result) {
            // remove from incomplete batches
            self.accumulator
                .remove_incomplete_batches(ready_write_batch.write_batch.batch_id())
        }
    }

    async fn handle_batches_with_error(
        &self,
        batches: Vec<ReadyWriteBatch>,
        error: FlussError,
        message: String,
    ) -> Result<()> {
        let mut invalid_metadata_tables: HashSet<TablePath> = HashSet::new();
        let mut invalid_physical_table_paths: HashSet<Arc<PhysicalTablePath>> = HashSet::new();
        let mut batches_to_retry: Vec<DeferredRetryBatch> = Vec::new();
        let mut deferred_unknown_table_batches: Vec<ReadyWriteBatch> = Vec::new();

        for batch in batches {
            if let Some(physical_table_path) = self.handle_write_batch_error_deferred(
                batch,
                error,
                message.clone(),
                &mut batches_to_retry,
                &mut deferred_unknown_table_batches,
            )? {
                invalid_metadata_tables.insert(physical_table_path.get_table_path().clone());
                invalid_physical_table_paths.insert(physical_table_path);
            }
        }
        self.invalidate_metadata_and_retry(
            invalid_metadata_tables,
            invalid_physical_table_paths,
            batches_to_retry,
            deferred_unknown_table_batches,
        )
        .await;
        Ok(())
    }

    /// Drops stale leaders for affected targets before re-enqueueing retries (matching Java's
    /// `Sender.invalidateMetadataAndRetry`), so a concurrent drain cannot immediately resend a
    /// retried batch to the rejecting server while metadata refresh is still in flight.
    async fn invalidate_metadata_and_retry(
        &self,
        invalid_metadata_tables: HashSet<TablePath>,
        invalid_physical_table_paths: HashSet<Arc<PhysicalTablePath>>,
        batches_to_retry: Vec<DeferredRetryBatch>,
        deferred_unknown_table_batches: Vec<ReadyWriteBatch>,
    ) {
        self.publish_deferred_retries(&invalid_physical_table_paths, batches_to_retry);
        self.update_metadata_if_needed(invalid_metadata_tables, invalid_physical_table_paths)
            .await;
        self.resolve_unknown_table_batches(deferred_unknown_table_batches)
            .await;
    }

    fn publish_deferred_retries(
        &self,
        invalid_physical_table_paths: &HashSet<Arc<PhysicalTablePath>>,
        batches_to_retry: Vec<DeferredRetryBatch>,
    ) {
        if !invalid_physical_table_paths.is_empty() {
            let paths_to_invalidate: HashSet<PhysicalTablePath> = invalid_physical_table_paths
                .iter()
                .map(|path| path.as_ref().clone())
                .collect();
            self.metadata
                .invalidate_physical_table_meta(&paths_to_invalidate);
        }
        for deferred in batches_to_retry {
            self.re_enqueue_checked_batch(deferred.batch, deferred.error, &deferred.message);
        }
    }

    fn handle_batches_with_local_error(
        &self,
        batches: Vec<ReadyWriteBatch>,
        message: String,
    ) -> Result<()> {
        for batch in batches {
            // Local errors (e.g. build failure) — server never saw the batch,
            // so it's always safe to adjust sequences.
            self.fail_batch(
                batch,
                broadcast::Error::Client {
                    message: message.clone(),
                },
                None,
                true,
            );
        }
        Ok(())
    }

    #[cfg(test)]
    fn handle_write_batch_error(
        &self,
        ready_write_batch: ReadyWriteBatch,
        error: FlussError,
        message: String,
        deferred_unknown_table_batches: &mut Vec<ReadyWriteBatch>,
    ) -> Result<Option<Arc<PhysicalTablePath>>> {
        let mut batches_to_retry = Vec::new();
        let invalid = self.handle_write_batch_error_deferred(
            ready_write_batch,
            error,
            message,
            &mut batches_to_retry,
            deferred_unknown_table_batches,
        )?;
        let invalid_paths = invalid.iter().cloned().collect();
        self.publish_deferred_retries(&invalid_paths, batches_to_retry);
        Ok(invalid)
    }

    fn handle_write_batch_error_deferred(
        &self,
        ready_write_batch: ReadyWriteBatch,
        error: FlussError,
        message: String,
        batches_to_retry: &mut Vec<DeferredRetryBatch>,
        deferred_unknown_table_batches: &mut Vec<ReadyWriteBatch>,
    ) -> Result<Option<Arc<PhysicalTablePath>>> {
        let original_path = Arc::clone(ready_write_batch.write_batch.physical_table_path());
        let target_path = ready_write_batch.write_batch.write_target_path();

        if error == FlussError::StorageBackpressureException
            || error == FlussError::HistoricalPartitionThrottled
        {
            self.accumulator
                .update_throttle(&ready_write_batch.table_bucket, 1.0);
        }

        if error == FlussError::DuplicateSequenceException {
            warn!(
                "Duplicate sequence for {} on bucket {}: {message}",
                original_path.as_ref(),
                ready_write_batch.table_bucket.bucket_id()
            );
            self.complete_batch(ready_write_batch);
            return Ok(None);
        }

        if error == FlussError::OutOfOrderSequenceException
            && self.idempotence_manager.is_enabled()
            && self.idempotence_manager.is_already_committed(
                &ready_write_batch.table_bucket,
                ready_write_batch.write_batch.batch_sequence(),
            )
        {
            warn!(
                "Batch for {} on bucket {} with sequence {} received OutOfOrderSequenceException \
                 but has already been committed. Treating as success due to lost response.",
                original_path.as_ref(),
                ready_write_batch.table_bucket.bucket_id(),
                ready_write_batch.write_batch.batch_sequence(),
            );
            self.complete_batch(ready_write_batch);
            return Ok(None);
        }

        if self.can_retry(&ready_write_batch, error) {
            // If idempotence is enabled, only retry if the current writer ID still matches
            // the batch's writer ID. If the writer ID was reset (e.g., by another bucket's
            // error), fail the batch instead of retrying with stale state.
            if self.idempotence_manager.is_enabled() {
                let batch_writer_id = ready_write_batch.write_batch.writer_id();
                if batch_writer_id != NO_WRITER_ID
                    && self.idempotence_manager.writer_id() != batch_writer_id
                {
                    warn!(
                        "Writer ID changed from {} to {} since batch was sent, failing instead of retrying",
                        batch_writer_id,
                        self.idempotence_manager.writer_id()
                    );
                    self.fail_batch(
                        ready_write_batch,
                        broadcast::Error::WriteFailed {
                            code: FlussError::UnknownWriterIdException.code(),
                            message: format!(
                                "Attempted to retry sending a batch but the writer id has changed from {} to {}. This batch will be dropped.",
                                batch_writer_id,
                                self.idempotence_manager.writer_id()
                            ),
                        },
                        Some(FlussError::UnknownWriterIdException),
                        false,
                    );
                    return Ok(Self::is_invalid_metadata_error(error).then_some(target_path));
                }
            }

            if error == FlussError::UnknownTableOrBucketException {
                // Table may be dropped, defer until the identity check runs.
                deferred_unknown_table_batches.push(ready_write_batch);
            } else {
                batches_to_retry.push(DeferredRetryBatch {
                    batch: ready_write_batch,
                    error,
                    message,
                });
            }
            return Ok(Self::is_invalid_metadata_error(error).then_some(target_path));
        }

        if error == FlussError::InvalidBucketRouting {
            self.accumulator.invalidate_routing(&original_path);
        }

        // Generic error path. handle_failed_batch will detect remaining
        // OutOfOrderSequence (not already committed) / UnknownWriterId cases and
        // reset all writer state internally (matching Java).
        // For other errors, only adjust sequences if the batch didn't exhaust its retries.
        // A batch rejected for its routing was never written, so its sequence is always reclaimed.
        let can_adjust = error == FlussError::InvalidBucketRouting
            || error == FlussError::UnsupportedVersion
            || ready_write_batch.write_batch.attempts() < self.retries;
        self.fail_batch(
            ready_write_batch,
            broadcast::Error::WriteFailed {
                code: error.code(),
                message,
            },
            Some(error),
            can_adjust,
        );
        Ok(Self::is_invalid_metadata_error(error).then_some(target_path))
    }

    /// Record per-batch writer throughput/queue metrics for a drained set of
    /// batches. Invoked once at the start of `dispatch_node_round`, before the
    /// leader lookup / connection / serialization steps, so every drained
    /// batch is counted exactly once per send attempt regardless of whether
    /// the send later succeeds. Because this runs before serialization,
    /// `estimated_size_in_bytes` is the pre-serialization estimate rather than  
    /// the final encoded length.
    fn record_request_batch_metrics(&self, request_batches: &[ReadyWriteBatch]) {
        for request_batch in request_batches {
            let batch = &request_batch.write_batch;
            self.metrics.record_sent_batch(
                batch.record_count(),
                batch.estimated_size_in_bytes(),
                batch.queue_time_ms(),
            );
        }
    }

    fn re_enqueue_batch(
        &self,
        ready_write_batch: ReadyWriteBatch,
        error: FlussError,
        message: &str,
    ) {
        self.remove_from_inflight_batches(&ready_write_batch);
        self.metrics
            .record_records_retry(ready_write_batch.write_batch.record_count());
        // Stall the bucket before re-enqueueing: `re_enqueue` bumps `attempts`, so
        // read it here to get the number of attempts already made (0 on the first
        // retry, which yields the initial backoff).
        let attempts = ready_write_batch.write_batch.attempts();
        let backoff_ms = self.retry_backoff_ms(attempts);
        let original_path = ready_write_batch.write_batch.physical_table_path();
        let target_path = ready_write_batch.write_batch.write_target_path();
        let now = Instant::now();
        let warn_suppressed = {
            let mut state = self.retry_warn_state.lock();
            if state.len() > 1024 {
                state.retain(|_, (last_warn, _)| {
                    now.duration_since(*last_warn) < Self::RETRY_WARN_INTERVAL
                });
            }
            match state.entry((ready_write_batch.table_bucket.clone(), error.code())) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert((now, 0));
                    Some(0)
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    let (last_warn, suppressed) = entry.get_mut();
                    if now.duration_since(*last_warn) >= Self::RETRY_WARN_INTERVAL {
                        let count = *suppressed;
                        *last_warn = now;
                        *suppressed = 0;
                        Some(count)
                    } else {
                        *suppressed += 1;
                        None
                    }
                }
            }
        };
        if let Some(suppressed) = warn_suppressed {
            if suppressed > 0 {
                warn!(
                    "Retrying write batch for original={} target={} (partition_id={:?}, bucket={}, batch_id={}, previous_sequence={}, retry_number={}, backoff_ms={}, suppressed_similar_warnings={}) after error {error:?}: {message}",
                    original_path.as_ref(),
                    target_path.as_ref(),
                    ready_write_batch.table_bucket.partition_id(),
                    ready_write_batch.table_bucket.bucket_id(),
                    ready_write_batch.write_batch.batch_id(),
                    ready_write_batch.write_batch.batch_sequence(),
                    attempts + 1,
                    backoff_ms,
                    suppressed,
                );
            } else {
                warn!(
                    "Retrying write batch for original={} target={} (partition_id={:?}, bucket={}, batch_id={}, previous_sequence={}, retry_number={}, backoff_ms={}) after error {error:?}: {message}",
                    original_path.as_ref(),
                    target_path.as_ref(),
                    ready_write_batch.table_bucket.partition_id(),
                    ready_write_batch.table_bucket.bucket_id(),
                    ready_write_batch.write_batch.batch_id(),
                    ready_write_batch.write_batch.batch_sequence(),
                    attempts + 1,
                    backoff_ms,
                );
            }
        } else {
            debug!(
                "Retrying write batch for original={} target={} (partition_id={:?}, bucket={}, batch_id={}, previous_sequence={}, retry_number={}, backoff_ms={}) after error {error:?}: {message}",
                original_path.as_ref(),
                target_path.as_ref(),
                ready_write_batch.table_bucket.partition_id(),
                ready_write_batch.table_bucket.bucket_id(),
                ready_write_batch.write_batch.batch_id(),
                ready_write_batch.write_batch.batch_sequence(),
                attempts + 1,
                backoff_ms,
            );
        }
        self.accumulator
            .set_retry_backoff(&ready_write_batch.table_bucket, backoff_ms);
        self.accumulator.re_enqueue(ready_write_batch);
    }

    /// Exponential backoff with jitter for a batch that has already made
    /// `attempts` send attempts. 0 when backoff is disabled.
    ///
    /// Without it a retriable server-side rejection is resent on every poll cycle,
    /// which turns a transient ISR shrink into a request storm against the
    /// rejecting leader.
    fn retry_backoff_ms(&self, attempts: i32) -> i64 {
        crate::util::retry_backoff_ms(self.retry_backoff_ms, self.retry_max_backoff_ms, attempts)
            as i64
    }

    fn remove_from_inflight_batches(&self, ready_write_batch: &ReadyWriteBatch) {
        let batch_id = ready_write_batch.write_batch.batch_id();
        let mut in_flight_guard = self.in_flight_batches.lock();
        if let Some(in_flight) = in_flight_guard.get_mut(&ready_write_batch.table_bucket) {
            in_flight.retain(|entry| entry.batch_id != batch_id);
            if in_flight.is_empty() {
                in_flight_guard.remove(&ready_write_batch.table_bucket);
            }
        }
    }

    fn can_retry(&self, ready_write_batch: &ReadyWriteBatch, error: FlussError) -> bool {
        if ready_write_batch.write_batch.attempts() >= self.retries
            || ready_write_batch.write_batch.is_done()
        {
            return false;
        }
        if error.is_retriable() {
            return true;
        }
        // Idempotent-specific retry logic
        let seq = ready_write_batch.write_batch.batch_sequence();
        if self.idempotence_manager.is_enabled() && seq != NO_BATCH_SEQUENCE {
            return self.idempotence_manager.can_retry_for_error(
                &ready_write_batch.table_bucket,
                seq,
                ready_write_batch.write_batch.batch_id(),
                ready_write_batch.write_batch.last_acked_sequence_at_send(),
                error,
            );
        }
        false
    }

    async fn update_metadata_if_needed(
        &self,
        table_paths: HashSet<TablePath>,
        physical_table_path: HashSet<Arc<PhysicalTablePath>>,
    ) {
        if table_paths.is_empty() {
            return;
        }
        let table_path_refs: HashSet<&TablePath> = table_paths.iter().collect();
        let physical_table_path_refs: HashSet<&Arc<PhysicalTablePath>> =
            physical_table_path.iter().collect();
        if let Err(e) = self
            .metadata
            .update_tables_metadata(&table_path_refs, &physical_table_path_refs, vec![])
            .await
        {
            if e.api_error() == Some(FlussError::PartitionNotExists) {
                // Without leaders, the partitions are refreshed one by one, which finds the
                // missing one.
                let partitions = physical_table_path
                    .iter()
                    .filter(|path| path.get_partition_name().is_some())
                    .map(|path| path.as_ref().clone())
                    .collect();
                self.metadata.invalidate_physical_table_meta(&partitions);
            }
            warn!("Failed to update metadata after write error: {e:?}");
        }
    }

    /// Decides the fate of batches that failed with UnknownTableOrBucketException
    /// by comparing the cluster's current table id with the id they were sent
    /// under, so a dropped or recreated table stops retrying.
    async fn resolve_unknown_table_batches(&self, deferred: Vec<ReadyWriteBatch>) {
        if deferred.is_empty() {
            return;
        }

        // Keyed by id too, so a recreated path resolves per table instance.
        let mut batches_by_table: HashMap<(TablePath, TableId), Vec<ReadyWriteBatch>> =
            HashMap::new();
        for batch in deferred {
            let table_path = batch
                .write_batch
                .physical_table_path()
                .get_table_path()
                .clone();
            let table_id = batch.table_bucket.table_id();
            batches_by_table
                .entry((table_path, table_id))
                .or_default()
                .push(batch);
        }

        for ((table_path, expected_table_id), batches) in batches_by_table {
            match self.check_table_gone(&table_path, expected_table_id).await {
                Some(reason) => {
                    warn!("Failing pending writes for {table_path}: {reason}");
                    self.metadata.evict_table_metadata(&table_path);
                    let error = broadcast::Error::WriteFailed {
                        code: FlussError::TableNotExist.code(),
                        message: reason,
                    };
                    for batch in batches {
                        self.fail_batch(
                            batch,
                            error.clone(),
                            Some(FlussError::TableNotExist),
                            false,
                        );
                    }
                    // Queued batches would otherwise await a leader forever.
                    self.accumulator
                        .fail_batches_for_table(&table_path, expected_table_id, error);
                }
                None => {
                    for batch in batches {
                        self.re_enqueue_checked_batch(
                            batch,
                            FlussError::UnknownTableOrBucketException,
                            FlussError::UnknownTableOrBucketException.message(),
                        );
                    }
                }
            }
        }
    }

    /// Re-enqueues a deferred retry batch, re-checking the writer id first. Another bucket in
    /// the same response or an awaited check may have reset writer state since the batch was
    /// queued for retry, invalidating its earlier check.
    fn re_enqueue_checked_batch(
        &self,
        ready_write_batch: ReadyWriteBatch,
        error: FlussError,
        message: &str,
    ) {
        if self.idempotence_manager.is_enabled() {
            let batch_writer_id = ready_write_batch.write_batch.writer_id();
            let current_writer_id = self.idempotence_manager.writer_id();
            if batch_writer_id != NO_WRITER_ID && current_writer_id != batch_writer_id {
                warn!(
                    "Writer ID changed from {batch_writer_id} to {current_writer_id} before the deferred retry was enqueued, failing instead of retrying"
                );
                self.fail_batch(
                    ready_write_batch,
                    broadcast::Error::WriteFailed {
                        code: FlussError::UnknownWriterIdException.code(),
                        message: format!(
                            "Attempted to retry sending a batch but the writer id has changed from {batch_writer_id} to {current_writer_id}. This batch will be dropped."
                        ),
                    },
                    Some(FlussError::UnknownWriterIdException),
                    false,
                );
                return;
            }
        }
        self.re_enqueue_batch(ready_write_batch, error, message);
    }

    /// Returns Some(reason) when the table was dropped or recreated under a new
    /// table id, None when the batches should be retried normally.
    async fn check_table_gone(
        &self,
        table_path: &TablePath,
        expected_table_id: TableId,
    ) -> Option<String> {
        match self.metadata.fetch_table_id(table_path).await {
            Ok(None) => Some(format!(
                "Table {table_path} (table_id={expected_table_id}) no longer exists."
            )),
            Ok(Some(table_id)) if table_id == expected_table_id => None,
            Ok(Some(new_table_id)) => Some(format!(
                "Table {table_path} (table_id={expected_table_id}) was dropped and recreated with table_id={new_table_id}."
            )),
            Err(e) => {
                warn!("Table identity check for {table_path} failed, keeping normal retry: {e:?}");
                None
            }
        }
    }

    fn is_bucket_routing_error(error: FlussError) -> bool {
        matches!(
            error,
            FlussError::NotLeaderOrFollower
                | FlussError::UnknownTableOrBucketException
                | FlussError::LeaderNotAvailableException
                | FlussError::InvalidBucketRouting
                | FlussError::StorageException
        )
    }

    fn is_invalid_metadata_error(error: FlussError) -> bool {
        matches!(
            error,
            FlussError::NotLeaderOrFollower
                | FlussError::UnknownTableOrBucketException
                | FlussError::LeaderNotAvailableException
                | FlussError::NetworkException
                | FlussError::InvalidBucketRouting
        )
    }

    /// Event-loop sender: enqueue batches synchronously, dispatch one round per node (each round
    /// can send separate normal and historical requests for each table), and process responses
    /// independently. A node slot is released after writing the round's frames, not after
    /// receiving their ACKs. Other nodes remain independent.
    ///
    /// Slow work (writer-ID init with retry backoff, metadata refresh for
    /// unknown leaders) runs as concurrent maintenance tasks so it never blocks
    /// `pending.next()`. The drain path (`drain_ready_sends`) is fully
    /// synchronous — no `.await` on the hot path. Without this separation,
    /// backoff sleeps during writer-ID init could stall response processing
    /// and cause severe backpressure when the accumulator memory budget is full
    /// (responses not polled → memory not freed → writers block).
    /// Single-select event loop with `need_drain` tick.
    ///
    /// Invariants:
    /// - `need_drain` is a one-shot "try a drain tick ASAP" flag.
    /// - Each iteration either performs a sync drain tick (if flagged) or blocks
    ///   in a single `tokio::select!`.
    /// - `accumulator.notified()` is always listened to (producer wakeups).
    /// - Undrained batches keep their linger/throttle timer even while another
    ///   node is connecting or waiting for a response.
    /// - When writer_id isn't ready, a drain tick is a no-op but the loop stays
    ///   responsive (notified/init/meta can still wake it).
    /// - A metadata refresh for unknown leaders starts at least the retry backoff
    ///   after the last one ended, so a bucket without a leader is not polled
    ///   as fast as the server answers.
    /// - Each path has at most one metadata refresh in flight, and each completion
    ///   is handled on its own. A path whose refresh is slow or lost holds up
    ///   neither the refresh nor the creation of another partition.
    /// - At most one creation per missing partition runs at a time, beside the
    ///   refresh rather than inside it. Shutdown waits for a creation only through
    ///   the writes that need it, so a lost response doesn't hold it up.
    pub async fn run_with_shutdown(&self, mut shutdown_rx: mpsc::Receiver<()>) -> Result<()> {
        let mut pending: FuturesUnordered<SendFuture<'_>> = FuturesUnordered::new();
        let mut dispatches: FuturesUnordered<DispatchFuture<'_>> = FuturesUnordered::new();
        let mut queues = SendQueues::default();
        let mut init_futs: FuturesUnordered<SendFuture<'_>> = FuturesUnordered::new();
        let mut meta_futs: FuturesUnordered<RefreshFuture<'_>> = FuturesUnordered::new();
        let mut create_futs: FuturesUnordered<CreateFuture<'_>> = FuturesUnordered::new();
        let mut creating: HashSet<Arc<PhysicalTablePath>> = HashSet::new();
        let mut refreshing: HashSet<Arc<PhysicalTablePath>> = HashSet::new();
        let mut pending_unknown: HashSet<Arc<PhysicalTablePath>> = HashSet::new();
        let mut next_refresh_at = Instant::now();

        let mut need_drain = true; // drain on first iteration to pick up any pre-existing batches
        let mut next_delay_ms: u64 = 1;
        let mut shutting_down = false;

        loop {
            if shutting_down
                && !self.accumulator.has_undrained()
                && queues.is_idle()
                && pending.is_empty()
                && init_futs.is_empty()
                && meta_futs.is_empty()
                && pending_unknown.is_empty()
            {
                break;
            }
            // Sample buffer-pool gauges once per loop iteration. Cheap (three
            // field reads) and naturally sampled. Java registers these as
            // lazy gauge suppliers on the accumulator; the push model means
            // we refresh them here on the sender's own cadence.
            self.metrics.record_buffer_state(
                self.accumulator.buffer_total_bytes(),
                self.accumulator.buffer_available_bytes(),
                self.accumulator.buffer_waiting_threads(),
            );

            // Spawn writer-ID init task if needed and not already running.
            if init_futs.is_empty()
                && self.idempotence_manager.is_enabled()
                && !self.idempotence_manager.has_writer_id()
                && self.accumulator.has_undrained()
            {
                init_futs.push(Box::pin(self.maybe_wait_for_writer_id()));
            }

            // Spawn metadata refresh if we have accumulated unknown leaders and the
            // backoff has passed.
            if !pending_unknown.is_empty() && Instant::now() >= next_refresh_at {
                let leaders = std::mem::take(&mut pending_unknown);
                refreshing.extend(leaders.iter().cloned());
                meta_futs.push(Box::pin(async move {
                    let outcome = self.refresh_unknown_leaders(&leaders).await;
                    (leaders, outcome)
                }));
            }

            // Drain tick: synchronous, never blocks response processing.
            // Clear unconditionally — "need_drain" means "try", not "must succeed".
            if need_drain {
                need_drain = false;

                if !self.idempotence_manager.is_enabled()
                    || self.idempotence_manager.has_writer_id()
                {
                    match self.drain_ready_sends(&queues) {
                        Ok((batches, delay, unknown_leaders)) => {
                            if let Some(d) = delay {
                                next_delay_ms = d.max(1);
                            }
                            pending_unknown.extend(
                                unknown_leaders
                                    .into_iter()
                                    .filter(|path| !refreshing.contains(path)),
                            );
                            queues.enqueue(batches);
                        }
                        Err(e) => {
                            warn!("Error in drain cycle: {e}");
                        }
                    }
                }
            }

            queues.dispatch(self, &dispatches);
            // A slow node or metadata refresh must not suppress another node's timer.
            let waiting_to_drain = self.accumulator.has_undrained() && init_futs.is_empty();
            let refresh_due = !pending_unknown.is_empty();
            let refresh_at = tokio::time::Instant::from_std(next_refresh_at);
            debug_assert!(next_delay_ms >= 1);

            // One select to rule them all.
            tokio::select! {
                _ = shutdown_rx.recv(), if !shutting_down => {
                    shutting_down = true;
                    self.accumulator.close();
                    need_drain = true;
                }

                // Always listen for producer wakeups.
                _ = self.accumulator.notified() => {
                    need_drain = true;
                }

                Some((node, result)) = dispatches.next(), if !dispatches.is_empty() => {
                    queues.complete_dispatch(node);
                    match result {
                        Ok(responses) => pending.extend(responses),
                        Err(e) => warn!("Uncaught error dispatching write request: {e}"),
                    }
                    need_drain = true;
                }

                // Process in-flight send responses.
                Some(result) = pending.next(), if !pending.is_empty() => {
                    if let Err(e) = result {
                        warn!("Uncaught error in send request, continuing: {e}");
                    }
                    need_drain = true;
                }

                // Writer-ID init completed.
                Some(result) = init_futs.next(), if !init_futs.is_empty() => {
                    match result {
                        Ok(()) => need_drain = true,
                        Err(e) => {
                            warn!("Failed to allocate writer ID after retries: {e}");
                            self.maybe_abort_batches(&e);
                        }
                    }
                }

                // Metadata refresh completed — new leaders may now be known.
                Some((paths, outcome)) = meta_futs.next(), if !meta_futs.is_empty() => {
                    if outcome == RefreshOutcome::RefreshEach {
                        // The paths stay in `refreshing` until their own refreshes complete.
                        meta_futs.extend(self.refresh_each(paths));
                    } else {
                        for path in paths {
                            refreshing.remove(&path);
                            if outcome == RefreshOutcome::Create
                                && creating.insert(Arc::clone(&path))
                            {
                                create_futs.push(Box::pin(async move {
                                    self.create_missing_partition(&path).await;
                                    path
                                }));
                            }
                        }
                        next_refresh_at =
                            Instant::now() + Duration::from_millis(self.retry_backoff_ms);
                        need_drain = true;
                    }
                }

                // Partition creation completed — a later refresh may now find it.
                Some(path) = create_futs.next(), if !create_futs.is_empty() => {
                    creating.remove(&path);
                    need_drain = true;
                }

                // Unknown leaders wait for the refresh backoff.
                _ = tokio::time::sleep_until(refresh_at), if refresh_due => {}

                // Idle timer: batch timeout / linger expiry.
                _ = tokio::time::sleep(Duration::from_millis(next_delay_ms)), if waiting_to_drain => {
                    need_drain = true;
                }
            }
        }

        // Shutdown uses the same dispatch and response loop, including retries. Never
        // await an accumulator drain separately from responses that release its quota.
        self.close();
        Ok(())
    }

    pub fn close(&self) {
        self.running.store(false, Ordering::Relaxed);
    }
}

enum WriteRequest {
    ProduceLog(ProduceLogRequest),
    PutKv(PutKvRequest),
}

trait BucketResponse {
    fn bucket_id(&self) -> BucketId;
    fn error_code(&self) -> Option<i32>;
    fn error_message(&self) -> Option<&String>;

    fn partition_id(&self) -> Option<PartitionId>;

    fn original_partition_name(&self) -> Option<&str>;

    /// Backpressure signal carried by PutKv responses.
    fn pressure(&self) -> Option<f32> {
        None
    }
}

impl BucketResponse for PbProduceLogRespForBucket {
    fn bucket_id(&self) -> BucketId {
        self.bucket_id
    }
    fn error_code(&self) -> Option<i32> {
        self.error_code
    }
    fn error_message(&self) -> Option<&String> {
        self.error_message.as_ref()
    }

    fn partition_id(&self) -> Option<PartitionId> {
        self.partition_id
    }

    fn original_partition_name(&self) -> Option<&str> {
        self.original_partition_name.as_deref()
    }
}

impl BucketResponse for PbPutKvRespForBucket {
    fn bucket_id(&self) -> BucketId {
        self.bucket_id
    }
    fn error_code(&self) -> Option<i32> {
        self.error_code
    }
    fn error_message(&self) -> Option<&String> {
        self.error_message.as_ref()
    }

    fn partition_id(&self) -> Option<PartitionId> {
        self.partition_id
    }

    fn original_partition_name(&self) -> Option<&str> {
        self.original_partition_name.as_deref()
    }

    fn pressure(&self) -> Option<f32> {
        self.pressure
    }
}

trait WriteResponse {
    type BucketResp: BucketResponse;
    fn buckets_resp(&self) -> &[Self::BucketResp];
}

impl WriteResponse for ProduceLogResponse {
    type BucketResp = PbProduceLogRespForBucket;
    fn buckets_resp(&self) -> &[Self::BucketResp] {
        &self.buckets_resp
    }
}

impl WriteResponse for PutKvResponse {
    type BucketResp = PbPutKvRespForBucket;
    fn buckets_resp(&self) -> &[Self::BucketResp] {
        &self.buckets_resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::write::write_format::WriteFormat;
    use crate::client::{ResultHandle, WriteRecord};
    use crate::cluster::ServerType;
    use crate::config::Config;
    use crate::metadata::{PhysicalTablePath, TableInfo, TablePath};
    use crate::proto::{
        ApiVersionsResponse, PbApiVersion, PbProduceLogRespForBucket, ProduceLogResponse,
    };
    use crate::record::LogRecordBatch;
    use crate::record::kv::KvRecordBatch;
    use crate::row::{Datum, GenericRow};
    use crate::rpc::FlussError;
    use crate::rpc::message::REQUEST_HEADER_LENGTH;
    use crate::test_utils::{
        build_cluster_arc, build_cluster_arc_with_port, build_cluster_with_tables, build_table_info,
    };
    use bytes::Bytes;
    use futures::FutureExt;
    use prost::Message;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    mod historical_partition;
    mod partition_creation;

    fn disabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(false, 5))
    }

    fn enabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(true, 5))
    }

    fn build_ready_batch(
        accumulator: &RecordAccumulator,
        cluster: Arc<Cluster>,
        table_path: Arc<TablePath>,
    ) -> Result<(ReadyWriteBatch, crate::client::ResultHandle)> {
        let table_info = Arc::new(build_table_info(table_path.as_ref().clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(table_path));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        let result = accumulator.append(&record, 0, &cluster, false)?;
        let result_handle = result.result_handle.expect("result handle");
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let mut drained = batches.remove(&1).expect("drained batches");
        let batch = drained.pop().expect("batch");
        Ok((batch, result_handle))
    }

    #[tokio::test]
    async fn handle_write_batch_error_retries() -> Result<()> {
        let batch = retried_batch(FlussError::RequestTimeOut, disabled_idempotence()).await?;
        assert_eq!(batch.write_batch.attempts(), 1);
        Ok(())
    }

    /// The tablet server answers `SchemaNotExist` until it gets a new schema, like right
    /// after `ADD COLUMN`. It rejects the batch before recording it, so an idempotent
    /// retry keeps the batch's writer id and sequence.
    #[tokio::test]
    async fn handle_write_batch_error_retries_schema_not_exist() -> Result<()> {
        let batch = retried_batch(FlussError::SchemaNotExist, disabled_idempotence()).await?;
        assert_eq!(batch.write_batch.attempts(), 1);

        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let batch = retried_batch(FlussError::SchemaNotExist, Arc::clone(&idempotence)).await?;
        assert_eq!(batch.write_batch.attempts(), 1);
        assert_eq!(batch.write_batch.batch_sequence(), 0);
        assert_eq!(batch.write_batch.writer_id(), 42);
        assert!(idempotence.has_writer_id());
        Ok(())
    }

    /// Fails a sent batch with `error` and returns it as drained again for the retry.
    async fn retried_batch(
        error: FlussError,
        idempotence: Arc<IdempotenceManager>,
    ) -> Result<ReadyWriteBatch> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            1,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let mut inflight = HashMap::new();
        inflight.insert(1, vec![batch]);
        sender.add_to_inflight_batches(&inflight);
        let batch = inflight.remove(&1).unwrap().pop().unwrap();

        sender.handle_write_batch_error(
            batch,
            error,
            error.message().to_string(),
            &mut Vec::new(),
        )?;

        // Reach past the retry backoff to inspect the re-enqueued batch.
        accumulator.clear_retry_backoff();
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let mut drained = batches
            .remove(&1)
            .expect("batch was not re-enqueued for a retry");
        Ok(drained.pop().expect("batch"))
    }

    /// A retriable error must not put the batch straight back on the wire: the
    /// bucket stays undrainable for the backoff window. Without this the client
    /// resends on every poll cycle, turning a rejecting leader into a request
    /// storm (see the `isr_shrink_flood` integration test).
    #[tokio::test]
    async fn retriable_error_backs_the_bucket_off_before_the_next_send() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            1,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let mut inflight = HashMap::new();
        inflight.insert(1, vec![batch]);
        sender.add_to_inflight_batches(&inflight);
        let batch = inflight.remove(&1).unwrap().pop().unwrap();

        sender.handle_write_batch_error(
            batch,
            FlussError::NotEnoughReplicasException,
            "not enough replicas".to_string(),
            &mut Vec::new(),
        )?;

        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        assert!(
            batches.is_empty(),
            "a re-enqueued batch must stay put until its retry backoff elapses"
        );

        accumulator.clear_retry_backoff();
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let batch = batches
            .remove(&1)
            .expect("drainable once the backoff elapses")
            .pop()
            .expect("batch");
        assert_eq!(batch.write_batch.attempts(), 1);
        Ok(())
    }

    /// A sender whose only interesting property is its retry backoff window.
    fn sender_with_retry_backoff(initial_ms: u64, max_ms: u64) -> Sender {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        Sender::new(
            Arc::new(Metadata::new_for_test(cluster)),
            accumulator,
            1024 * 1024,
            1000,
            1,
            1,
            initial_ms,
            max_ms,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        )
    }

    #[test]
    fn retry_backoff_grows_then_caps() {
        let sender = sender_with_retry_backoff(100, 1000);
        // Jitter is +/-20%, so every bound below is a range around the nominal value.
        let first = sender.retry_backoff_ms(0);
        assert!(
            (80..=120).contains(&first),
            "first retry should be ~100ms, got {first}"
        );
        let second = sender.retry_backoff_ms(1);
        assert!(
            (160..=240).contains(&second),
            "second retry should be ~200ms, got {second}"
        );
        // Past the cap the delay stops growing, so a bucket that keeps failing
        // still retries about once a second and recovers promptly.
        for attempts in [4, 10, 1000, i32::MAX] {
            let capped = sender.retry_backoff_ms(attempts);
            assert!(
                (800..=1200).contains(&capped),
                "retry {attempts} should cap at ~1000ms, got {capped}"
            );
        }
    }

    /// Zero restores the pre-backoff behaviour of resending on the next poll
    /// cycle, which is what the `isr_shrink_flood` baseline measurement needs.
    #[test]
    fn zero_retry_backoff_disables_the_stall() {
        let sender = sender_with_retry_backoff(0, 1000);
        for attempts in [0, 1, 5, i32::MAX] {
            assert_eq!(sender.retry_backoff_ms(attempts), 0);
        }
    }

    #[tokio::test]
    async fn kv_backpressure_throttles_pressure_and_hard_rejection() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            1,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let tb = batch.table_bucket.clone();
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(tb.clone()), batch);

        let response = PutKvResponse {
            buckets_resp: vec![PbPutKvRespForBucket {
                partition_id: None,
                bucket_id: tb.bucket_id(),
                error_code: None,
                error_message: None,
                log_end_offset: None,
                pressure: Some(0.5),
                original_partition_name: None,
            }],
        };
        sender
            .handle_write_response(tb.table_id(), &mut records_by_bucket, response)
            .await?;

        assert!(accumulator.is_throttled(&tb));
        accumulator.update_throttle(&tb, 0.0);

        for error in [
            FlussError::StorageBackpressureException,
            FlussError::HistoricalPartitionThrottled,
        ] {
            let (batch, _handle) =
                build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;

            sender.handle_write_batch_error(
                batch,
                error,
                "throttled".to_string(),
                &mut Vec::new(),
            )?;

            assert!(accumulator.is_throttled(&tb));
            let server = cluster.get_tablet_server(1).expect("server");
            let nodes = HashSet::from([server.clone()]);
            let batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
            assert!(batches.is_empty());

            accumulator.update_throttle(&tb, 0.0);
            // Backpressure is retriable, so the batch is also in retry backoff.
            accumulator.clear_retry_backoff();
            let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
            let batch = batches.remove(&1).expect("drained").pop().expect("batch");
            assert_eq!(batch.write_batch.attempts(), 1);
            batch.write_batch.complete(Ok(()));
            accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
        }
        Ok(())
    }

    #[test]
    fn retriable_error_records_retry_metric() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        let result: Result<()> = metrics::with_local_recorder(&recorder, || {
            let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
            let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
            let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
            let idempotence = disabled_idempotence();
            let accumulator = Arc::new(RecordAccumulator::new(
                Config::default(),
                Arc::clone(&idempotence),
            ));
            // Construct the sender inside the recorder scope so its cached
            // metric handles bind to the local recorder.
            let sender = Sender::new(
                metadata,
                accumulator.clone(),
                1024 * 1024,
                1000,
                1,
                1,
                100,
                1000,
                idempotence,
                Arc::new(crate::metrics::WriterMetrics::new()),
            );

            let (batch, _handle) =
                build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
            let mut inflight = HashMap::new();
            inflight.insert(1, vec![batch]);
            sender.add_to_inflight_batches(&inflight);
            let batch = inflight.remove(&1).unwrap().pop().unwrap();
            let record_count = batch.write_batch.record_count();
            assert_eq!(record_count, 1, "single-record batch expected");

            sender.handle_write_batch_error(
                batch,
                FlussError::RequestTimeOut,
                "timeout".to_string(),
                &mut Vec::new(),
            )?;
            Ok(())
        });
        result.expect("retry handling");

        let entries = snapshotter.snapshot().into_vec();
        let retry_total = entries.iter().find_map(|(key, _, _, val)| {
            if key.key().name() == crate::metrics::WRITER_RECORDS_RETRY_TOTAL {
                match val {
                    DebugValue::Counter(v) => Some(*v),
                    _ => None,
                }
            } else {
                None
            }
        });
        assert_eq!(retry_total, Some(1));
    }

    #[test]
    fn record_request_batch_metrics_emits_per_batch_send_stats() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || -> Result<()> {
            let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
            let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
            let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
            let idempotence = disabled_idempotence();
            let accumulator = Arc::new(RecordAccumulator::new(
                Config::default(),
                Arc::clone(&idempotence),
            ));
            // Construct the sender inside the recorder scope so its cached
            // metric handles bind to the local recorder.
            let sender = Sender::new(
                metadata,
                accumulator.clone(),
                1024 * 1024,
                1000,
                1,
                1,
                100,
                1000,
                idempotence,
                Arc::new(crate::metrics::WriterMetrics::new()),
            );

            // build_ready_batch drains the batch (sets drained_ms) and appends a
            // single record, mirroring the state batches are in when
            // `send_write_request` records their metrics.
            let (batch, _handle) =
                build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
            assert_eq!(batch.write_batch.record_count(), 1);

            sender.record_request_batch_metrics(std::slice::from_ref(&batch));
            Ok(())
        })
        .expect("record batch metrics");

        let entries = snapshotter.snapshot().into_vec();

        let counter = |name: &str| {
            entries.iter().find_map(|(key, _, _, val)| {
                if key.key().name() == name {
                    match val {
                        DebugValue::Counter(v) => Some(*v),
                        _ => None,
                    }
                } else {
                    None
                }
            })
        };
        let histogram = |name: &str| {
            entries.iter().find_map(|(key, _, _, val)| {
                if key.key().name() == name {
                    match val {
                        DebugValue::Histogram(v) => {
                            Some(v.iter().map(|f| f.into_inner()).collect::<Vec<f64>>())
                        }
                        _ => None,
                    }
                } else {
                    None
                }
            })
        };

        // One batch with a single record -> records counter is 1, bytes > 0.
        assert_eq!(counter(crate::metrics::WRITER_RECORDS_SEND_TOTAL), Some(1));
        let bytes_send =
            counter(crate::metrics::WRITER_BYTES_SEND_TOTAL).expect("bytes send counter emitted");
        assert!(
            bytes_send > 0,
            "expected non-zero bytes_send, got {bytes_send}"
        );

        // Each histogram observes exactly one sample for the single batch.
        assert_eq!(
            histogram(crate::metrics::WRITER_RECORDS_PER_BATCH),
            Some(vec![1.0])
        );
        let bytes_per_batch =
            histogram(crate::metrics::WRITER_BYTES_PER_BATCH).expect("bytes_per_batch emitted");
        assert_eq!(bytes_per_batch.len(), 1);
        assert!(bytes_per_batch[0] > 0.0);
        let queue_time =
            histogram(crate::metrics::WRITER_BATCH_QUEUE_TIME_MS).expect("queue_time emitted");
        assert_eq!(queue_time.len(), 1);
        assert!(queue_time[0] >= 0.0);
    }

    #[test]
    fn send_write_request_error_still_records_attempted_send_metrics() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || -> Result<()> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");

            rt.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind mock server");
                let port = listener.local_addr().expect("listener addr").port();

                // Handshake-only mock server:
                // respond to ApiVersions so connection setup succeeds, but do
                // not advertise ProduceLog. That makes produce request fail
                // during version resolution in `connection.request(...)`.
                let server_task = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.expect("accept");
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = i32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; len];
                    if stream.read_exact(&mut payload).await.is_err() {
                        return;
                    }

                    // Header layout: api_key(2) + api_version(2) + request_id(4)
                    let request_id =
                        i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);

                    let mut body = Vec::new();
                    ApiVersionsResponse {
                        api_versions: vec![PbApiVersion {
                            api_key: 1000, // ApiVersion
                            min_version: 0,
                            max_version: 0,
                        }],
                        server_type: Some(ServerType::TabletServer.to_type_id()),
                    }
                    .encode(&mut body)
                    .expect("encode ApiVersionsResponse");

                    let mut resp = Vec::with_capacity(5 + body.len());
                    resp.push(0u8); // success response type
                    resp.extend_from_slice(&request_id.to_be_bytes());
                    resp.extend_from_slice(&body);
                    let resp_len = (resp.len() as i32).to_be_bytes();
                    let _ = stream.write_all(&resp_len).await;
                    let _ = stream.write_all(&resp).await;
                    let _ = stream.flush().await;
                });

                let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
                let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
                let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
                let idempotence = disabled_idempotence();
                let accumulator = Arc::new(RecordAccumulator::new(
                    Config::default(),
                    Arc::clone(&idempotence),
                ));
                let sender = Sender::new(
                    metadata,
                    accumulator.clone(),
                    1024 * 1024,
                    1000,
                    1,
                    1,
                    100,
                    1000,
                    idempotence,
                    Arc::new(crate::metrics::WriterMetrics::new()),
                );

                let (batch, _handle) =
                    build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;
                sender.send_write_request(1, 1, vec![batch]).await?;
                let _ = server_task.await;
                Ok(())
            })
        })
        .expect("sender attempted-send metrics");

        let entries = snapshotter.snapshot().into_vec();

        let send_latency_samples = entries.iter().find_map(|(key, _, _, val)| {
            if key.key().name() == crate::metrics::WRITER_SEND_LATENCY_MS {
                match val {
                    DebugValue::Histogram(v) => Some(v.len()),
                    _ => None,
                }
            } else {
                None
            }
        });
        assert_eq!(
            send_latency_samples,
            Some(1),
            "send latency must be recorded even when request attempt fails"
        );

        let attempted_records = entries.iter().find_map(|(key, _, _, val)| {
            if key.key().name() == crate::metrics::WRITER_RECORDS_SEND_TOTAL {
                match val {
                    DebugValue::Counter(v) => Some(*v),
                    _ => None,
                }
            } else {
                None
            }
        });
        assert_eq!(
            attempted_records,
            Some(1),
            "records_send_total should count attempted sends"
        );
    }

    #[test]
    fn send_write_request_unknown_leader_still_records_attempted_send_metrics() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || -> Result<()> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");

            rt.block_on(async {
                let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
                let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
                let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
                let idempotence = disabled_idempotence();
                let accumulator = Arc::new(RecordAccumulator::new(
                    Config::default(),
                    Arc::clone(&idempotence),
                ));
                let sender = Sender::new(
                    metadata,
                    accumulator.clone(),
                    1024 * 1024,
                    1000,
                    1,
                    1,
                    100,
                    1000,
                    idempotence,
                    Arc::new(crate::metrics::WriterMetrics::new()),
                );

                let (batch, _handle) =
                    build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;
                // Destination 999 is absent from cluster metadata, so the send
                // bails out with LeaderNotAvailableException before the batch is
                // serialized or dispatched. Metrics must still be recorded so the
                // count matches Java, which updates writer metrics over the whole
                // drained set regardless of send outcome.
                sender.send_write_request(999, 1, vec![batch]).await?;
                Ok(())
            })
        })
        .expect("sender attempted-send metrics");

        let entries = snapshotter.snapshot().into_vec();

        let attempted_records = entries.iter().find_map(|(key, _, _, val)| {
            if key.key().name() == crate::metrics::WRITER_RECORDS_SEND_TOTAL {
                match val {
                    DebugValue::Counter(v) => Some(*v),
                    _ => None,
                }
            } else {
                None
            }
        });
        assert_eq!(
            attempted_records,
            Some(1),
            "records_send_total must count batches dropped before send on unknown leader"
        );
    }

    #[tokio::test]
    async fn handle_write_batch_error_fails() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            0,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, handle) = build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;
        sender.handle_write_batch_error(
            batch,
            FlussError::InvalidTableException,
            "invalid".to_string(),
            &mut Vec::new(),
        )?;

        let batch_result = handle.wait().await?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::InvalidTableException.code()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn handle_produce_response_duplicate_sequence_completes() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            0,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, handle) = build_ready_batch(accumulator.as_ref(), cluster, table_path)?;
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(batch.table_bucket.clone()), batch);

        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: 0,
                error_code: Some(FlussError::DuplicateSequenceException.code()),
                error_message: Some("dup".to_string()),
                ..Default::default()
            }],
        };

        sender
            .handle_write_response(1, &mut records_by_bucket, response)
            .await?;

        let batch_result = handle.wait().await?;
        assert!(matches!(batch_result, Ok(())));
        Ok(())
    }

    #[tokio::test]
    async fn test_unknown_writer_id_resets() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(42);
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            -1,
            i32::MAX,
            100,
            1000,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        // build_ready_batch drains the batch, which assigns seq=0 and adds in-flight
        let (batch, handle) = build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;
        assert_eq!(batch.write_batch.batch_sequence(), 0);
        assert_eq!(batch.write_batch.writer_id(), 42);

        sender.handle_write_batch_error(
            batch,
            FlussError::UnknownWriterIdException,
            "unknown writer".to_string(),
            &mut Vec::new(),
        )?;

        // Writer ID should be reset
        assert!(!idempotence.has_writer_id());

        // Batch should be failed (not retried)
        let batch_result = handle.wait().await?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::UnknownWriterIdException.code()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn invalid_bucket_routing_reclaims_the_batch_sequence() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(42);
        // retries=0, so no other error would give the sequence back.
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            -1,
            0,
            100,
            1000,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, handle) = build_ready_batch(
            accumulator.as_ref(),
            cluster.clone(),
            Arc::clone(&table_path),
        )?;
        assert_eq!(batch.write_batch.batch_sequence(), 0);

        sender.handle_write_batch_error(
            batch,
            FlussError::InvalidBucketRouting,
            "invalid routing".to_string(),
            &mut Vec::new(),
        )?;
        assert!(handle.wait().await?.is_err());
        assert!(idempotence.has_writer_id());

        // The next batch reuses the sequence, leaving no hole the server would reject.
        accumulator.ready(&cluster)?;
        let (next, _) = build_ready_batch(accumulator.as_ref(), cluster, table_path)?;
        assert_eq!(next.write_batch.batch_sequence(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_out_of_order_sequence_non_retriable_resets() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(42);
        // retries=0 means can_retry returns false immediately (attempts >= retries)
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            -1,
            0,
            100,
            1000,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        // build_ready_batch drains the batch, which assigns seq=0 and adds in-flight
        let (batch, handle) = build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;
        assert_eq!(batch.write_batch.batch_sequence(), 0);

        // OutOfOrderSequence with retries exhausted → non-retriable → resets writer ID
        sender.handle_write_batch_error(
            batch,
            FlussError::OutOfOrderSequenceException,
            "out of order".to_string(),
            &mut Vec::new(),
        )?;

        // Writer ID should be reset (matching Java behavior)
        assert!(!idempotence.has_writer_id());

        // Batch should be failed
        let batch_result = handle.wait().await?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::OutOfOrderSequenceException.code()
        ));
        Ok(())
    }

    /// Reads one raw request frame as `(api_key, request_id, body)`.
    async fn read_request_frame(stream: &mut TcpStream) -> (i16, i32, Vec<u8>) {
        let len = stream.read_i32().await.expect("request length");
        let mut payload = vec![0u8; len as usize];
        stream.read_exact(&mut payload).await.expect("request");
        (
            i16::from_be_bytes(payload[..2].try_into().unwrap()),
            i32::from_be_bytes(payload[4..8].try_into().unwrap()),
            payload[REQUEST_HEADER_LENGTH..].to_vec(),
        )
    }

    /// ApiVersions reply covering the handshake plus both write APIs.
    fn api_versions_response() -> ApiVersionsResponse {
        let version = |api_key| PbApiVersion {
            api_key,
            min_version: 0,
            max_version: 0,
        };
        ApiVersionsResponse {
            api_versions: vec![version(1000), version(1014), version(1016)],
            server_type: Some(ServerType::TabletServer.to_type_id()),
        }
    }

    async fn answer_api_versions(stream: &mut TcpStream) {
        let (api_key, request_id, _) = read_request_frame(stream).await;
        assert_eq!(api_key, 1000, "expected the ApiVersions handshake");
        write_controlled_response(stream, request_id, api_versions_response()).await;
    }

    /// Answers a pending handshake, then returns the next write request.
    async fn read_write_request(stream: &mut TcpStream) -> (i16, i32, Vec<u8>) {
        loop {
            let (api_key, request_id, body) = read_request_frame(stream).await;
            if api_key != 1000 {
                return (api_key, request_id, body);
            }
            write_controlled_response(stream, request_id, api_versions_response()).await;
        }
    }

    /// Handle the handshake, then let the test choose when to respond to each produce request.
    async fn read_produce_request(stream: &mut TcpStream) -> i32 {
        let (api_key, request_id, _) = read_write_request(stream).await;
        assert_eq!(api_key, 1014, "expected ProduceLog or ApiVersions");
        request_id
    }

    /// `(request_id, batch_sequence)` of the next ProduceLog frame.
    async fn read_produce_sequence(stream: &mut TcpStream) -> (i32, i32) {
        let (api_key, request_id, body) = read_write_request(stream).await;
        assert_eq!(api_key, 1014, "expected a ProduceLog request");
        let request = crate::proto::ProduceLogRequest::decode(&body[..]).expect("produce body");
        let batch = LogRecordBatch::new(Bytes::copy_from_slice(&request.buckets_req[0].records));
        assert_eq!(batch.writer_id(), 42);
        (request_id, batch.batch_sequence())
    }

    /// `(request_id, batch_sequence)` of the next PutKv frame.
    async fn read_kv_sequence(stream: &mut TcpStream) -> (i32, i32) {
        let (api_key, request_id, body) = read_write_request(stream).await;
        assert_eq!(api_key, 1016, "expected a PutKv request");
        let request = crate::proto::PutKvRequest::decode(&body[..]).expect("put kv body");
        let batch = KvRecordBatch::new(Bytes::copy_from_slice(&request.buckets_req[0].records), 0);
        (request_id, batch.batch_sequence().expect("kv sequence"))
    }

    async fn respond_kv(stream: &mut TcpStream, request_id: i32) {
        write_controlled_response(
            stream,
            request_id,
            PutKvResponse {
                buckets_resp: vec![PbPutKvRespForBucket {
                    bucket_id: 0,
                    ..Default::default()
                }],
            },
        )
        .await;
    }

    async fn write_controlled_response(
        stream: &mut TcpStream,
        request_id: i32,
        response: impl Message,
    ) {
        let body = response.encode_to_vec();
        stream
            .write_i32((5 + body.len()) as i32)
            .await
            .expect("response length");
        stream.write_u8(0).await.expect("success response type");
        stream.write_i32(request_id).await.expect("request id");
        stream.write_all(&body).await.expect("response body");
    }

    async fn respond_produce(stream: &mut TcpStream, request_id: i32, error: FlussError) {
        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: 0,
                error_code: Some(error.code()),
                ..Default::default()
            }],
        };
        write_controlled_response(stream, request_id, response).await;
    }

    fn send_controlled_batch(
        sender: &Arc<Sender>,
        batch: ReadyWriteBatch,
    ) -> tokio::task::JoinHandle<Result<()>> {
        let mut batches = HashMap::from([(1, vec![batch])]);
        sender.add_to_inflight_batches(&batches);
        let batches = batches.remove(&1).unwrap();
        let sender = Arc::clone(sender);
        tokio::spawn(async move { sender.send_write_request(1, -1, batches).await })
    }

    #[derive(Clone, Copy)]
    enum OutOfOrderScenario {
        Stale,
        Genuine,
        Repeated,
    }

    async fn check_out_of_order_response(scenario: OutOfOrderScenario) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Arc::new(Sender::new(
            Arc::new(Metadata::new_for_test(cluster.clone())),
            accumulator.clone(),
            1024 * 1024,
            10_000,
            -1,
            i32::MAX,
            100,
            1000,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        ));
        let (batch0, handle0) =
            build_ready_batch(&accumulator, cluster.clone(), table_path.clone())?;
        let bucket = batch0.table_bucket.clone();
        assert_eq!(batch0.write_batch.batch_sequence(), 0);
        let send0 = send_controlled_batch(&sender, batch0);
        let (mut stream, _) = listener.accept().await.expect("accept");
        let request0 = read_produce_request(&mut stream).await;
        let mut pending_first_send = Some(send0);

        if matches!(scenario, OutOfOrderScenario::Genuine) {
            // No predecessor is pending when seq1 is sent: an OOO must still reset.
            let send = pending_first_send.take().unwrap();
            respond_produce(&mut stream, request0, FlussError::None).await;
            send.await.expect("send seq0")?;
        }

        let (batch1, handle1) = build_ready_batch(&accumulator, cluster.clone(), table_path)?;
        assert_eq!(batch1.write_batch.batch_sequence(), 1);
        let send1 = send_controlled_batch(&sender, batch1);
        let request1 = read_produce_request(&mut stream).await;

        if let Some(send) = pending_first_send {
            // Both sends saw last_acked=-1. Process seq0's ACK before seq1's old error.
            respond_produce(&mut stream, request0, FlussError::None).await;
            send.await.expect("send seq0")?;
        }
        assert!(handle0.wait().await?.is_ok());
        assert!(idempotence.is_next_sequence(&bucket, 1));
        respond_produce(
            &mut stream,
            request1,
            FlussError::OutOfOrderSequenceException,
        )
        .await;
        send1.await.expect("send seq1")?;

        if !matches!(scenario, OutOfOrderScenario::Genuine) {
            assert_eq!(
                idempotence.writer_id(),
                42,
                "stale error must not reset writer"
            );
            assert!(
                handle1.wait().now_or_never().is_none(),
                "batch must remain pending"
            );
            assert_eq!(idempotence.in_flight_count(&bucket), 1);

            let node = cluster.get_tablet_server(1).expect("server").clone();
            // Reach past the retry backoff to inspect the re-enqueued batch.
            accumulator.clear_retry_backoff();
            let mut batches =
                accumulator.drain(cluster.clone(), &HashSet::from([node]), 1024 * 1024)?;
            let retry = batches.remove(&1).expect("retry queued").pop().unwrap();
            assert_eq!(retry.write_batch.batch_sequence(), 1);
            assert_eq!(retry.write_batch.attempts(), 1);
            let send_retry = send_controlled_batch(&sender, retry);
            let retry_request = read_produce_request(&mut stream).await;
            let error = if matches!(scenario, OutOfOrderScenario::Repeated) {
                // No new ACK since the resend: the refreshed snapshot must prevent retry.
                FlussError::OutOfOrderSequenceException
            } else {
                FlussError::None
            };
            respond_produce(&mut stream, retry_request, error).await;
            send_retry.await.expect("send retry")?;
        }

        let result = handle1.wait().now_or_never().expect("batch completed")?;
        if matches!(scenario, OutOfOrderScenario::Stale) {
            assert!(result.is_ok());
            assert_eq!(idempotence.writer_id(), 42);
            assert!(idempotence.is_next_sequence(&bucket, 2));
        } else {
            assert!(!idempotence.has_writer_id());
            assert!(matches!(
                result,
                Err(broadcast::Error::WriteFailed { code, .. })
                    if code == FlussError::OutOfOrderSequenceException.code()
            ));
        }
        assert_eq!(idempotence.in_flight_count(&bucket), 0);
        assert!(sender.in_flight_batches.lock().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_stale_out_of_order_response_retries_without_reset() -> Result<()> {
        check_out_of_order_response(OutOfOrderScenario::Stale).await
    }

    #[tokio::test]
    async fn test_genuine_out_of_order_response_resets_writer() -> Result<()> {
        check_out_of_order_response(OutOfOrderScenario::Genuine).await
    }

    #[tokio::test]
    async fn test_repeated_out_of_order_response_refreshes_snapshot() -> Result<()> {
        check_out_of_order_response(OutOfOrderScenario::Repeated).await
    }

    #[tokio::test]
    async fn test_stale_writer_id_prevents_retry() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(42);
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            -1,
            i32::MAX,
            100,
            1000,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        // build_ready_batch drains the batch, which assigns seq=0 and adds in-flight
        let (batch, handle) = build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;
        assert_eq!(batch.write_batch.writer_id(), 42);
        let mut inflight = HashMap::new();
        inflight.insert(1, vec![batch]);
        sender.add_to_inflight_batches(&inflight);
        let batch = inflight.remove(&1).unwrap().pop().unwrap();

        // Simulate writer ID reset (e.g., another bucket got UnknownWriterIdException)
        idempotence.reset_writer_id();
        idempotence.set_writer_id(99); // new writer ID allocated

        // NetworkException is normally retriable, but writer ID changed
        sender.handle_write_batch_error(
            batch,
            FlussError::NetworkException,
            "connection reset".to_string(),
            &mut Vec::new(),
        )?;

        // Batch should be failed (not retried) because writer ID is stale
        let batch_result = handle.wait().await?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::UnknownWriterIdException.code()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_state_assigned_on_drain() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(99);

        // Append a record to the accumulator
        let table_info = Arc::new(build_table_info(table_path.as_ref().clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(table_path));
        let row = GenericRow {
            values: vec![Datum::Int32(42)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        accumulator.append(&record, 0, &cluster, false)?;

        // Drain the batches — accumulator now assigns writer state during drain
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;

        // Verify the batch got writer state assigned by the accumulator
        let batch_list = batches.values().next().unwrap();
        let batch = &batch_list[0];
        assert_eq!(batch.write_batch.batch_sequence(), 0);
        assert_eq!(batch.write_batch.writer_id(), 99);
        Ok(())
    }

    #[tokio::test]
    async fn test_reenqueued_batch_keeps_sequence_on_redrain() -> Result<()> {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(99);

        // build_ready_batch drains the batch, which now assigns writer state
        // (seq=0) during drain since idempotence is enabled.
        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;

        let writer_id = idempotence.writer_id();
        assert_eq!(batch.write_batch.batch_sequence(), 0);
        assert!(batch.write_batch.has_batch_sequence());
        assert_eq!(batch.write_batch.writer_id(), writer_id);

        // Re-enqueue the batch (simulating a retriable error)
        accumulator.re_enqueue(batch);

        // Drain again
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let batch_list = batches.values_mut().next().unwrap();
        let ready_batch = &mut batch_list[0];

        // Re-enqueued batch keeps its original sequence
        assert!(ready_batch.write_batch.has_batch_sequence());
        assert_eq!(ready_batch.write_batch.writer_id(), writer_id);
        assert_eq!(ready_batch.write_batch.batch_sequence(), 0);
        // Only one sequence was allocated (during the first drain)
        assert_eq!(
            idempotence.next_sequence_and_increment(&ready_batch.table_bucket),
            1
        );
        Ok(())
    }

    /// How the mock server answers a GetTable request.
    #[derive(Clone, Copy)]
    enum GetTableReply {
        /// The table is gone, answered as TableNotExist.
        Dropped,
        /// The path currently resolves to this table id.
        Exists(TableId),
        /// The request failed for an unrelated reason.
        ServerError,
    }

    /// Mock tablet server answering ApiVersions and GetTable, the latter per
    /// `reply`. The returned counter tracks how many GetTable requests it
    /// served, so tests can assert the identity check actually ran.
    fn spawn_get_table_server(
        listener: TcpListener,
        reply: GetTableReply,
    ) -> (tokio::task::JoinHandle<()>, Arc<AtomicUsize>) {
        let get_table_requests = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&get_table_requests);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let counter = Arc::clone(&counter);
                tokio::spawn(async move {
                    loop {
                        let mut len_buf = [0u8; 4];
                        if stream.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let len = i32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; len];
                        if stream.read_exact(&mut payload).await.is_err() {
                            return;
                        }

                        // Header layout: api_key(2) + api_version(2) + request_id(4)
                        let api_key = i16::from_be_bytes([payload[0], payload[1]]);
                        let request_id =
                            i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                        if api_key == 1007 {
                            counter.fetch_add(1, Ordering::SeqCst);
                        }

                        let mut body = Vec::new();
                        let response_type = match (api_key, reply) {
                            // ApiVersions, advertising the keys the sender needs.
                            (1000, _) => {
                                ApiVersionsResponse {
                                    api_versions: vec![
                                        PbApiVersion {
                                            api_key: 1000, // ApiVersion
                                            min_version: 0,
                                            max_version: 0,
                                        },
                                        PbApiVersion {
                                            api_key: 1007, // GetTable
                                            min_version: 0,
                                            max_version: 0,
                                        },
                                        PbApiVersion {
                                            api_key: 1012, // MetaData
                                            min_version: 0,
                                            max_version: 0,
                                        },
                                    ],
                                    server_type: Some(ServerType::TabletServer.to_type_id()),
                                }
                                .encode(&mut body)
                                .expect("encode ApiVersionsResponse");
                                0u8
                            }
                            // GetTable for a table that still exists.
                            (1007, GetTableReply::Exists(table_id)) => {
                                crate::proto::GetTableInfoResponse {
                                    table_id,
                                    schema_id: 1,
                                    table_json: Vec::new(),
                                    created_time: 0,
                                    modified_time: 0,
                                    remote_data_dir: None,
                                    bucket_count_epoch: None,
                                }
                                .encode(&mut body)
                                .expect("encode GetTableInfoResponse");
                                0u8
                            }
                            // GetTable for a dropped table.
                            (1007, GetTableReply::Dropped) => {
                                crate::proto::ErrorResponse {
                                    error_code: FlussError::TableNotExist.code(),
                                    error_message: Some("table does not exist".to_string()),
                                }
                                .encode(&mut body)
                                .expect("encode ErrorResponse");
                                1u8
                            }
                            _ => {
                                crate::proto::ErrorResponse {
                                    error_code: FlussError::UnknownServerError.code(),
                                    error_message: Some("mock error".to_string()),
                                }
                                .encode(&mut body)
                                .expect("encode ErrorResponse");
                                1u8
                            }
                        };

                        let mut resp = Vec::with_capacity(5 + body.len());
                        resp.push(response_type);
                        resp.extend_from_slice(&request_id.to_be_bytes());
                        resp.extend_from_slice(&body);

                        let resp_len = (resp.len() as i32).to_be_bytes();
                        if stream.write_all(&resp_len).await.is_err()
                            || stream.write_all(&resp).await.is_err()
                            || stream.flush().await.is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
        (handle, get_table_requests)
    }

    #[tokio::test]
    async fn unknown_table_error_fails_batch_when_table_dropped() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        // The identity check answers TableNotExist: the table was dropped.
        let (server_task, get_table_requests) =
            spawn_get_table_server(listener, GetTableReply::Dropped);

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata.clone(),
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            100,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;

        // A second record stays queued, so the sweep has something to fail.
        let queued_row = GenericRow {
            values: vec![Datum::Int32(2)],
        };
        let queued_record = WriteRecord::for_append(
            Arc::new(build_table_info(table_path.as_ref().clone(), 1, 1)),
            Arc::new(PhysicalTablePath::of(Arc::clone(&table_path))),
            1,
            &queued_row,
        );
        let queued_handle = accumulator
            .append(&queued_record, 0, &cluster, false)?
            .result_handle
            .expect("queued handle");

        let tb = batch.table_bucket.clone();
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(tb.clone()), batch);

        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: tb.bucket_id(),
                error_code: Some(FlussError::UnknownTableOrBucketException.code()),
                error_message: Some("unknown table or bucket".to_string()),
                ..Default::default()
            }],
        };
        sender
            .handle_write_response(tb.table_id(), &mut records_by_bucket, response)
            .await?;

        // The table identity was checked against the cluster.
        assert_eq!(get_table_requests.load(Ordering::SeqCst), 1);
        // The queued batch is failed by the sweep.
        let queued_result = tokio::time::timeout(Duration::from_secs(10), queued_handle.wait())
            .await
            .expect("the queued write must be failed by the sweep")?;
        assert!(matches!(
            queued_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::TableNotExist.code()
        ));
        // The stale table metadata is evicted.
        assert!(
            metadata
                .get_cluster()
                .get_table_id(table_path.as_ref())
                .is_none()
        );
        // The pending write completes with TableNotExist instead of retrying.
        let batch_result = tokio::time::timeout(Duration::from_secs(10), handle.wait())
            .await
            .expect("write must be completed, not left retrying")?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::TableNotExist.code()
        ));
        // Nothing is left to retry.
        assert!(!accumulator.has_incomplete());
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        assert!(batches.is_empty());

        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn unknown_table_error_fails_batch_when_table_recreated() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        // The path resolves to a different id: dropped and recreated.
        let (server_task, get_table_requests) =
            spawn_get_table_server(listener, GetTableReply::Exists(2));

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata.clone(),
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            100,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let tb = batch.table_bucket.clone();
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(tb.clone()), batch);

        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: tb.bucket_id(),
                error_code: Some(FlussError::UnknownTableOrBucketException.code()),
                error_message: Some("unknown table or bucket".to_string()),
                ..Default::default()
            }],
        };
        sender
            .handle_write_response(tb.table_id(), &mut records_by_bucket, response)
            .await?;

        assert_eq!(get_table_requests.load(Ordering::SeqCst), 1);
        assert!(
            metadata
                .get_cluster()
                .get_table_id(table_path.as_ref())
                .is_none()
        );
        let batch_result = tokio::time::timeout(Duration::from_secs(10), handle.wait())
            .await
            .expect("write must be completed, not left retrying")?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::TableNotExist.code()
        ));

        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn unknown_table_error_reenqueues_when_table_is_unchanged() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        // Same id, so the error is transient and the retry continues.
        let (server_task, get_table_requests) =
            spawn_get_table_server(listener, GetTableReply::Exists(1));

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata.clone(),
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            100,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let tb = batch.table_bucket.clone();
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(tb.clone()), batch);

        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: tb.bucket_id(),
                error_code: Some(FlussError::UnknownTableOrBucketException.code()),
                error_message: Some("unknown table or bucket".to_string()),
                ..Default::default()
            }],
        };
        sender
            .handle_write_response(tb.table_id(), &mut records_by_bucket, response)
            .await?;

        // Unchanged, so the metadata stays cached and the batch retries.
        assert_eq!(get_table_requests.load(Ordering::SeqCst), 1);
        assert!(
            metadata
                .get_cluster()
                .get_table_id(table_path.as_ref())
                .is_some()
        );
        // Reach past the retry backoff to inspect the re-enqueued batch.
        accumulator.clear_retry_backoff();
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let batch = batches
            .remove(&1)
            .expect("drained batches")
            .pop()
            .expect("batch");
        assert_eq!(batch.write_batch.attempts(), 1);

        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn deferred_batch_is_not_reenqueued_with_a_stale_writer_id() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        // The table is unchanged, so the batch would normally be retried.
        let (server_task, _) = spawn_get_table_server(listener, GetTableReply::Exists(1));

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = enabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        idempotence.set_writer_id(42);
        let sender = Sender::new(
            metadata,
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            100,
            100,
            1000,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        assert_eq!(batch.write_batch.writer_id(), 42);

        // The reset lands after the caller's own check, while the identity
        // check is awaiting, so only a re-check at the point of use sees it.
        idempotence.set_writer_id(99);
        sender.resolve_unknown_table_batches(vec![batch]).await;

        let batch_result = tokio::time::timeout(Duration::from_secs(10), handle.wait())
            .await
            .expect("the batch must be failed, not re-enqueued with stale state")?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::UnknownWriterIdException.code()
        ));

        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn unknown_table_error_reenqueues_when_check_returns_server_error() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        // Only TableNotExist means gone, so this must retry.
        let (server_task, get_table_requests) =
            spawn_get_table_server(listener, GetTableReply::ServerError);

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata.clone(),
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            100,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let tb = batch.table_bucket.clone();
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(tb.clone()), batch);

        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: tb.bucket_id(),
                error_code: Some(FlussError::UnknownTableOrBucketException.code()),
                error_message: Some("unknown table or bucket".to_string()),
                ..Default::default()
            }],
        };
        sender
            .handle_write_response(tb.table_id(), &mut records_by_bucket, response)
            .await?;

        assert_eq!(get_table_requests.load(Ordering::SeqCst), 1);
        // The metadata stays cached and the batch is retried.
        assert!(
            metadata
                .get_cluster()
                .get_table_id(table_path.as_ref())
                .is_some()
        );
        // Reach past the retry backoff to inspect the re-enqueued batch.
        accumulator.clear_retry_backoff();
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let batch = batches
            .remove(&1)
            .expect("drained batches")
            .pop()
            .expect("batch");
        assert_eq!(batch.write_batch.attempts(), 1);

        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn unknown_table_error_reenqueues_when_check_fails_transiently() -> Result<()> {
        // Nothing listening, so the check fails with a connection error.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 1, port as u32);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let idempotence = disabled_idempotence();
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata.clone(),
            accumulator.clone(),
            1024 * 1024,
            1000,
            1,
            100,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path.clone())?;
        let tb = batch.table_bucket.clone();
        let mut records_by_bucket = HashMap::new();
        records_by_bucket.insert(WriteBatchKey::normal(tb.clone()), batch);

        let response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                bucket_id: tb.bucket_id(),
                error_code: Some(FlussError::UnknownTableOrBucketException.code()),
                error_message: Some("unknown table or bucket".to_string()),
                ..Default::default()
            }],
        };
        sender
            .handle_write_response(tb.table_id(), &mut records_by_bucket, response)
            .await?;

        // Unchecked, so the batch retries and the metadata stays cached.
        assert!(
            metadata
                .get_cluster()
                .get_table_id(table_path.as_ref())
                .is_some()
        );
        // Reach past the retry backoff to inspect the re-enqueued batch.
        accumulator.clear_retry_backoff();
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let batch = batches
            .remove(&1)
            .expect("drained batches")
            .pop()
            .expect("batch");
        assert_eq!(batch.write_batch.attempts(), 1);
        Ok(())
    }

    // -- Ordered dispatch ------------------------------------------------
    //
    // These drive the real event loop against a mock tablet server and assert what reaches the
    // wire: the regression guarded here is dispatch order, not a return value.

    /// Real sender over a single-node mock cluster whose tablet server listens on the given port.
    /// Sender stack over an existing cluster; the table layout comes from the cluster.
    fn write_stack_over(cluster: Arc<Cluster>, linger_ms: i64, max_inflight: usize) -> Arc<Sender> {
        let idempotence = Arc::new(IdempotenceManager::new(true, max_inflight));
        idempotence.set_writer_id(42);
        let config = Config {
            writer_batch_timeout_ms: linger_ms,
            writer_max_inflight_requests_per_bucket: max_inflight,
            ..Config::default()
        };
        let accumulator = Arc::new(RecordAccumulator::new(config, Arc::clone(&idempotence)));
        Arc::new(Sender::new(
            Arc::new(Metadata::new_for_test(cluster)),
            accumulator,
            1024 * 1024,
            10_000,
            -1,
            i32::MAX,
            100,
            1000,
            idempotence,
            Arc::new(WriterMetrics::new()),
        ))
    }

    fn ordered_write_stack(
        port: u32,
        linger_ms: i64,
        max_inflight: usize,
    ) -> (Arc<Sender>, Arc<Cluster>, Arc<TableInfo>) {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = build_cluster_arc_with_port(&table_path, 1, 1, port);
        let sender = write_stack_over(Arc::clone(&cluster), linger_ms, max_inflight);
        (
            sender,
            cluster,
            Arc::new(build_table_info(table_path, 1, 1)),
        )
    }

    /// Appends one record and returns its handle; the flag picks the KV upsert path.
    fn append_write(
        sender: &Sender,
        cluster: &Arc<Cluster>,
        table: &Arc<TableInfo>,
        kv: bool,
    ) -> ResultHandle {
        let path = Arc::new(PhysicalTablePath::of(Arc::new(table.table_path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(7)],
        };
        let record = if kv {
            WriteRecord::for_upsert(
                Arc::clone(table),
                path,
                1,
                Bytes::from_static(b"key"),
                None,
                WriteFormat::CompactedKv,
                None,
                None,
            )
        } else {
            WriteRecord::for_append(Arc::clone(table), path, 1, &row)
        };
        let appended = sender
            .accumulator
            .append(&record, 0, cluster, false)
            .expect("append");
        sender.accumulator.wakeup_sender();
        appended.result_handle.expect("result handle")
    }

    fn run_sender(sender: &Arc<Sender>) -> (mpsc::Sender<()>, JoinHandle<Result<()>>) {
        let (tx, rx) = mpsc::channel(1);
        let sender = Arc::clone(sender);
        (
            tx,
            tokio::spawn(async move { sender.run_with_shutdown(rx).await }),
        )
    }

    /// Closes the loop and asserts every writer resource was released.
    async fn finish_sender(sender: &Sender, tx: mpsc::Sender<()>, task: JoinHandle<Result<()>>) {
        drop(tx);
        task.await.expect("sender task").expect("sender result");
        assert!(!sender.accumulator.has_incomplete());
        assert!(sender.in_flight_batches.lock().is_empty());
        assert_eq!(
            sender.accumulator.buffer_available_bytes(),
            sender.accumulator.buffer_total_bytes()
        );
    }

    /// Keeps a stalled mock server from hanging the test binary.
    async fn bounded(future: impl Future<Output = ()>) {
        tokio::time::timeout(Duration::from_secs(10), future)
            .await
            .expect("sender made no progress");
    }

    fn listener_port(listener: &TcpListener) -> u32 {
        listener.local_addr().expect("address").port() as u32
    }

    #[tokio::test]
    async fn cold_connection_cannot_overtake_predecessor() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let first = append_write(&sender, &cluster, &table, false);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.expect("accept");
            let (api_key, handshake_id, _) = read_request_frame(&mut stream).await;
            assert_eq!(api_key, 1000);
            // Already drained, so this append takes the next sequence.
            let second = append_write(&sender, &cluster, &table, false);
            // While the head waits for its handshake the successor must not connect: before the
            // fix it opened a second connection and put sequence 1 on the wire first.
            assert!(
                tokio::time::timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err(),
                "successor opened its own connection"
            );
            write_controlled_response(&mut stream, handshake_id, api_versions_response()).await;
            let (id0, seq0) = read_produce_sequence(&mut stream).await;
            let (id1, seq1) = read_produce_sequence(&mut stream).await;
            assert_eq!((seq0, seq1), (0, 1), "successor overtook predecessor");
            // Both frames are on the wire before any ACK, so dispatch still pipelines.
            assert!(first.wait().now_or_never().is_none());
            assert!(second.wait().now_or_never().is_none());
            // Out-of-order ACK delivery must not stall dispatch or lose registrations.
            respond_produce(&mut stream, id1, FlussError::None).await;
            assert!(second.wait().await.expect("wait").is_ok());
            respond_produce(&mut stream, id0, FlussError::None).await;
            assert!(first.wait().await.expect("wait").is_ok());
            finish_sender(&sender, tx, task).await;
        })
        .await;
    }

    #[tokio::test]
    async fn kv_requests_preserve_order_without_waiting_for_ack() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let first = append_write(&sender, &cluster, &table, true);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.expect("accept");
            // Answering the handshake proves the first batch was already drained, so the next
            // append starts a second batch instead of joining the first one.
            answer_api_versions(&mut stream).await;
            let second = append_write(&sender, &cluster, &table, true);
            let (id0, seq0) = read_kv_sequence(&mut stream).await;
            let (id1, seq1) = read_kv_sequence(&mut stream).await;
            assert_eq!((seq0, seq1), (0, 1));
            assert!(
                first.wait().now_or_never().is_none(),
                "dispatch waited for the previous ACK"
            );
            respond_kv(&mut stream, id1).await;
            respond_kv(&mut stream, id0).await;
            assert!(first.wait().await.expect("wait").is_ok());
            assert!(second.wait().await.expect("wait").is_ok());
            finish_sender(&sender, tx, task).await;
        })
        .await;
    }

    #[tokio::test]
    async fn writer_reset_during_handshake_fails_unsent_batch() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let handle = append_write(&sender, &cluster, &table, false);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.expect("accept");
            let (api_key, handshake_id, _) = read_request_frame(&mut stream).await;
            assert_eq!(api_key, 1000);
            sender.idempotence_manager.reset_writer_id();
            sender.idempotence_manager.set_writer_id(99);
            write_controlled_response(&mut stream, handshake_id, api_versions_response()).await;
            assert!(matches!(handle.wait().await.expect("wait"),
                    Err(broadcast::Error::WriteFailed { code, .. })
                        if code == FlussError::UnknownWriterIdException.code()));
            finish_sender(&sender, tx, task).await;
            assert!(
                read_request_frame(&mut stream).now_or_never().is_none(),
                "a batch from the old writer must not be sent"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn shutdown_processes_responses_and_retries_before_finishing() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            // max_inflight=1, so draining B needs A to complete even during close.
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 1);
            let a = append_write(&sender, &cluster, &table, false);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.expect("accept");
            let (id0, _) = read_produce_sequence(&mut stream).await;
            let b = append_write(&sender, &cluster, &table, false);
            drop(tx);
            respond_produce(&mut stream, id0, FlussError::RequestTimeOut).await;
            let (retry_id, seq) = read_produce_sequence(&mut stream).await;
            assert_eq!(seq, 0, "the retry lost its sequence");
            respond_produce(&mut stream, retry_id, FlussError::None).await;
            let (id1, seq) = read_produce_sequence(&mut stream).await;
            assert_eq!(seq, 1);
            respond_produce(&mut stream, id1, FlussError::None).await;
            assert!(a.wait().await.expect("wait").is_ok());
            assert!(b.wait().await.expect("wait").is_ok());
            task.await.expect("sender task").expect("sender result");
            assert!(!sender.accumulator.has_incomplete());
            assert!(sender.in_flight_batches.lock().is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn response_keeps_evicted_connection_alive_until_ack() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let handle = append_write(&sender, &cluster, &table, false);
            let mut batches = sender
                .drain_ready_sends(&SendQueues::default())
                .expect("drain")
                .0
                .remove(&1)
                .expect("node batches");
            let request = Sender::build_write_request(1, -1, 10_000, &mut batches).expect("build");
            let records = batches
                .into_iter()
                .map(|batch| (WriteBatchKey::from_batch(&batch), batch))
                .collect();
            let client = crate::rpc::RpcClient::new();
            let node = cluster.get_tablet_server(1).expect("server");
            let (connection, mut stream) = tokio::join!(client.get_connection(node), async {
                let (mut stream, _) = listener.accept().await.expect("accept");
                answer_api_versions(&mut stream).await;
                stream
            });
            let connection = connection.expect("connection");
            let weak = Arc::downgrade(&connection);
            let response = sender
                .dispatch_and_handle_response(&connection, request, 1, records)
                .await
                .expect("dispatch")
                .expect("response");
            // Evicting the connection must not abort the read task before the ACK arrives.
            client.disconnect(node.uid());
            drop(connection);
            assert!(weak.upgrade().is_some(), "pending ACK lost its read task");
            let (id, _) = read_produce_sequence(&mut stream).await;
            respond_produce(&mut stream, id, FlussError::None).await;
            response.await.expect("response");
            assert!(handle.wait().await.expect("wait").is_ok());
            assert!(weak.upgrade().is_none());
        })
        .await;
    }

    #[test]
    fn queued_node_is_not_drained_again_before_dispatch_completes() {
        let (sender, cluster, table) = ordered_write_stack(9092, 0, 5);
        append_write(&sender, &cluster, &table, false);
        let mut queues = SendQueues::default();
        let (batches, _, _) = sender.drain_ready_sends(&queues).expect("drain");
        queues.enqueue(batches);
        append_write(&sender, &cluster, &table, false);
        let (later, _, _) = sender.drain_ready_sends(&queues).expect("drain");
        assert!(later.is_empty(), "a queued node was drained twice");
        assert!(sender.accumulator.has_undrained());
        assert_eq!(
            sender
                .idempotence_manager
                .in_flight_count(&TableBucket::new(1, 0)),
            1
        );

        // A node whose round is being written is skipped as well: its batches are already out
        // of the accumulator, so draining it again would exceed the in-flight window.
        let mut writing = SendQueues::default();
        writing.dispatching.insert(1);
        let (skipped, _, _) = sender.drain_ready_sends(&writing).expect("drain");
        assert!(skipped.is_empty(), "a dispatching node was drained again");
    }

    #[test]
    fn already_completed_batch_releases_its_in_flight_attempt() {
        let (sender, cluster, table) = ordered_write_stack(9092, 0, 5);
        append_write(&sender, &cluster, &table, false);
        let mut batches = sender
            .drain_ready_sends(&SendQueues::default())
            .expect("drain")
            .0;
        let batch = batches
            .remove(&1)
            .expect("node batches")
            .pop()
            .expect("batch");
        assert!(batch.write_batch.complete(Ok(())));
        sender
            .accumulator
            .remove_incomplete_batches(batch.write_batch.batch_id());
        sender.complete_batch(batch);
        assert!(sender.in_flight_batches.lock().is_empty());
        assert!(!sender.accumulator.has_incomplete());
        assert_eq!(
            sender
                .idempotence_manager
                .in_flight_count(&TableBucket::new(1, 0)),
            0
        );
    }

    #[tokio::test]
    async fn unreachable_node_connects_once_for_its_whole_round() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let port = listener_port(&listener);
            let attempts = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&attempts);
            // Accepts and drops every connection, so the handshake fails fast instead of hanging.
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    counted.fetch_add(1, Ordering::SeqCst);
                    drop(stream);
                }
            });

            let paths = [
                TablePath::new("db".to_string(), "tbl_a".to_string()),
                TablePath::new("db".to_string(), "tbl_b".to_string()),
                TablePath::new("db".to_string(), "tbl_c".to_string()),
            ];
            let cluster = Arc::new(build_cluster_with_tables(
                &[(&paths[0], 1, 1), (&paths[1], 2, 1), (&paths[2], 3, 1)],
                port,
            ));
            let sender = write_stack_over(Arc::clone(&cluster), 0, 5);
            for (path, table_id) in paths.iter().zip(1i64..=3) {
                let table = Arc::new(build_table_info(path.clone(), table_id, 1));
                append_write(&sender, &cluster, &table, false);
            }

            let mut batches = sender
                .drain_ready_sends(&SendQueues::default())
                .expect("drain")
                .0;
            let round = batches.remove(&1).expect("node round");
            assert_eq!(round.len(), 3, "one batch per table in a single round");

            let responses = sender
                .dispatch_node_round(1, -1, round)
                .await
                .expect("dispatch");
            assert!(
                responses.is_empty(),
                "a failed connection yields no response"
            );
            // The round's three table requests share one connection attempt; the failure then
            // triggers one metadata refresh, which connects again. Per-table connects would make
            // this at least four, i.e. scale with the table count instead of the round count.
            assert!(
                attempts.load(Ordering::SeqCst) <= 2,
                "connect attempts scaled with tables instead of rounds"
            );
            assert!(
                sender.accumulator.has_undrained(),
                "failed batches return to the accumulator for retry"
            );
        })
        .await;
    }
}
