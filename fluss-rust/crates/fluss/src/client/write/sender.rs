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
use crate::client::{ReadyWriteBatch, RecordAccumulator};
use crate::cluster::Cluster;
use crate::error::Error::UnexpectedError;
use crate::error::{ApiError, Error, FlussError, Result};
use crate::metadata::{PhysicalTablePath, ResolvedPartitionSpec, TableBucket, TablePath};
use crate::metrics::WriterMetrics;
use crate::proto::{
    PbProduceLogRespForBucket, PbPutKvRespForBucket, ProduceLogResponse, PutKvResponse,
};
use crate::record::{NO_BATCH_SEQUENCE, NO_WRITER_ID};
use crate::rpc::message::{InitWriterRequest, ProduceLogRequest, PutKvRequest};
use crate::rpc::{RequestFailure, ServerConnection, to_table_path};
use crate::{BucketId, PartitionId, TableId};
use futures::StreamExt;
use futures::future::join_all;
use futures::stream::FuturesUnordered;
use log::{debug, error, info, warn};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

type SendFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
/// Resolves to the unknown leaders it refreshed and what to do with them next.
type RefreshFuture<'a> =
    Pin<Box<dyn Future<Output = (HashSet<Arc<PhysicalTablePath>>, RefreshOutcome)> + Send + 'a>>;
type CreateFuture<'a> = Pin<Box<dyn Future<Output = Arc<PhysicalTablePath>> + Send + 'a>>;
type DispatchFuture<'a> = Pin<
    Box<dyn Future<Output = (i32, Result<(Vec<SendFuture<'a>>, Vec<SendFuture<'a>>)>)> + Send + 'a>,
>;

/// Result of a synchronous drain: batches, optional delay, and unknown leader tables.
type DrainResult = (
    HashMap<i32, Vec<ReadyWriteBatch>>,
    Option<u64>,
    HashSet<Arc<PhysicalTablePath>>,
);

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
                        sender
                            .dispatch_node_round_with_followups(node, sender.ack, batches)
                            .await,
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

#[allow(dead_code)]
pub struct Sender {
    running: AtomicBool,
    metadata: Arc<Metadata>,
    accumulator: Arc<RecordAccumulator>,
    in_flight_batches: Mutex<HashMap<TableBucket, Vec<i64>>>,
    outstanding_write_responses: AtomicUsize,
    fatal_is_recovery_failure: AtomicBool,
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
            outstanding_write_responses: AtomicUsize::new(0),
            fatal_is_recovery_failure: AtomicBool::new(false),
            max_request_size,
            ack,
            max_request_timeout_ms,
            retries,
            retry_backoff_ms,
            retry_max_backoff_ms,
            idempotence_manager,
            metrics,
            partition_creator: None,
        }
    }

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
        if let Some(writer_id) = self
            .request_writer_id_with_retries(WriterIdRequestMode::Initial)
            .await?
        {
            self.idempotence_manager.set_writer_id(writer_id);
            debug!("Allocated writer ID {writer_id} for idempotent writes");
        }
        Ok(())
    }

    async fn recover_writer_id(&self) -> Result<()> {
        self.idempotence_manager
            .check_can_recover_writer_id()
            .map_err(|cause| cause.into_error())?;
        let Some(new_writer_id) = self
            .request_writer_id_with_retries(WriterIdRequestMode::Recovery)
            .await?
        else {
            let cause = self.idempotence_manager.recovery_cause().unwrap_or(
                crate::client::write::idempotence::RecoveryCause {
                    error: FlussError::OutOfOrderSequenceException,
                    message: "No table paths available for writer ID recovery".to_string(),
                },
            );
            return Err(cause.into_error());
        };
        self.idempotence_manager
            .complete_writer_id_recovery(new_writer_id)
            .map_err(|cause| cause.into_error())?;
        Ok(())
    }

    async fn request_writer_id_with_retries(
        &self,
        mode: WriterIdRequestMode,
    ) -> Result<Option<i64>> {
        let mut retry_count = 0u32;
        loop {
            match self.try_init_writer_id(mode).await {
                Ok(writer_id) => return Ok(writer_id),
                Err(e) => {
                    // A denial during connection setup is not scoped to an InitWriter request.
                    if e.api_error() == Some(FlussError::AuthorizationException) {
                        return Err(e);
                    }
                    if retry_count >= Self::WRITER_ID_RETRY_TIMES {
                        return Err(e);
                    }
                    if e.api_error().is_some_and(Self::is_invalid_metadata_error) {
                        let physical_paths = self.accumulator.get_physical_table_paths_in_batches();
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

    async fn try_init_writer_id(&self, mode: WriterIdRequestMode) -> Result<Option<i64>> {
        let paths = self.accumulator.get_physical_table_paths_in_batches();
        let tables: HashSet<_> = paths.iter().map(|path| path.get_table_path()).collect();
        if tables.is_empty() {
            debug!("No table paths in batches, skipping writer ID allocation");
            return Ok(None);
        }
        let cluster = self.metadata.get_cluster();
        let server = cluster.get_one_available_server().ok_or(UnexpectedError {
            message: "No tablet server available to allocate writer ID".to_string(),
            source: None,
        })?;
        let init_fut = async {
            let connection = self.metadata.get_connection(server).await?;
            let request =
                InitWriterRequest::new(tables.iter().copied().map(to_table_path).collect());
            let response = match connection.request(request).await {
                Ok(response) => response,
                Err(Error::FlussAPIError { api_error })
                    if mode == WriterIdRequestMode::Initial
                        && api_error.code == FlussError::AuthorizationException.code() =>
                {
                    // Only queued writes for these tables were denied. Other tables can
                    // trigger another InitWriter, and sent writes keep their own RPC result.
                    warn!("InitWriter denied for the requested tables: {api_error}");
                    self.accumulator.fail_queued_batches_for_tables(
                        &tables,
                        broadcast::Error::WriteFailed {
                            code: api_error.code,
                            message: api_error.message,
                        },
                    );
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            Ok(Some(response.writer_id))
        };
        match mode {
            WriterIdRequestMode::Recovery => self.with_request_timeout(init_fut).await,
            WriterIdRequestMode::Initial => init_fut.await,
        }
    }

    fn record_recovery_fatal_error(&self, error: broadcast::Error) -> bool {
        self.fatal_is_recovery_failure
            .store(true, Ordering::Release);
        let recorded = self.record_fatal_error_with_context(None, error);
        if !recorded {
            self.fatal_is_recovery_failure
                .store(false, Ordering::Release);
        }
        recorded
    }

    fn record_fatal_error_for_batch(
        &self,
        batch: &ReadyWriteBatch,
        error: broadcast::Error,
    ) -> bool {
        self.record_fatal_error_with_context(Some(batch), error)
    }

    fn record_fatal_error_with_context(
        &self,
        batch: Option<&ReadyWriteBatch>,
        error: broadcast::Error,
    ) -> bool {
        let recorded = self.accumulator.record_fatal_error(error.clone());
        if recorded {
            if let Some(batch) = batch {
                error!(
                    "Fatal error in write sender for {} on bucket {} (writer_id={}, batch_sequence={}): {error}",
                    batch.write_batch.physical_table_path().as_ref(),
                    batch.table_bucket,
                    batch.write_batch.writer_id(),
                    batch.write_batch.batch_sequence(),
                );
            } else {
                error!(
                    "Fatal error in write sender (writer_id={}): {error}",
                    self.idempotence_manager.writer_id()
                );
            }
        }
        recorded
    }

    fn fatal_error(&self) -> Option<broadcast::Error> {
        self.accumulator.fatal_error()
    }

    fn has_fatal_error(&self) -> bool {
        self.accumulator.has_fatal_error()
    }

    fn in_flight_batch_count(&self) -> usize {
        self.in_flight_batches.lock().values().map(Vec::len).sum()
    }

    fn has_in_flight_batches(&self) -> bool {
        !self.in_flight_batches.lock().is_empty()
    }

    fn outstanding_write_response_count(&self) -> usize {
        self.outstanding_write_responses.load(Ordering::Acquire)
    }

    fn has_outstanding_write_responses(&self) -> bool {
        self.outstanding_write_response_count() > 0
    }

    fn track_outstanding_write_response(&self) -> OutstandingWriteResponseGuard<'_> {
        self.outstanding_write_responses
            .fetch_add(1, Ordering::AcqRel);
        OutstandingWriteResponseGuard { sender: self }
    }

    fn broadcast_error_from_client_error(error: &Error, fallback_prefix: &str) -> broadcast::Error {
        match error {
            Error::FlussAPIError { api_error } => broadcast::Error::WriteFailed {
                code: api_error.code,
                message: api_error.message.clone(),
            },
            other => broadcast::Error::Client {
                message: format!("{fallback_prefix}: {other}"),
            },
        }
    }

    fn abort_on_init_failure(&self, error: Error) {
        let batch_error =
            Self::broadcast_error_from_client_error(&error, "Writer ID allocation failed");
        self.accumulator.abort_batches(batch_error);
        self.in_flight_batches.lock().clear();
    }

    fn abort_batches_on_fatal(&self, error: &broadcast::Error) {
        if self.accumulator.has_incomplete() {
            warn!("Aborting write batches due to fatal error: {error}");
        }
        // Always lock every deque so concurrent appends that passed the fatal check
        // before it was published are observed and failed before the sender exits.
        let recovery_failure = self.fatal_is_recovery_failure.load(Ordering::Acquire);
        self.accumulator
            .abort_batches_on_fatal(error, recovery_failure);
        self.in_flight_batches.lock().clear();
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
                let table_paths: HashSet<_> =
                    tables.iter().map(|path| path.get_table_path()).collect();
                if let Err(e) = self
                    .with_request_timeout(self.metadata.update_tables_metadata(
                        &table_paths,
                        &HashSet::new(),
                        vec![],
                    ))
                    .await
                {
                    warn!("Failed to refresh metadata for unknown leader tables: {e}");
                    // A dropped table fails the request for all of them.
                    join_all(
                        table_paths
                            .into_iter()
                            .map(|path| self.fail_if_dropped(path)),
                    )
                    .await;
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

    /// Fails the queued writes of a table without a known leader if the table no longer exists.
    /// They are not sent while the leader is unknown, so no write response can report that.
    /// Skipped if the metadata learned another table under the path meanwhile.
    async fn fail_if_dropped(&self, table_path: &TablePath) {
        let table_id = self.metadata.get_cluster().get_table_id(table_path);
        match self
            .with_request_timeout(self.metadata.fetch_table_id(table_path))
            .await
        {
            Ok(None) => {}
            Ok(Some(_)) => return,
            Err(e) => {
                warn!("Failed to check whether table {table_path} still exists: {e}");
                return;
            }
        }
        if self.metadata.get_cluster().get_table_id(table_path) != table_id {
            return;
        }
        let message = format!("Table {table_path} no longer exists.");
        warn!("Failing pending writes: {message}");
        self.metadata.evict_table_metadata(table_path);
        self.accumulator.fail_queued_batches_for_tables(
            &HashSet::from([table_path]),
            broadcast::Error::WriteFailed {
                code: FlussError::TableNotExist.code(),
                message,
            },
        );
    }

    /// Refreshes one partition from the server, as a cached partition may be missing a leader or
    /// have been dropped. Errors other than a missing partition are left to the next refresh, and
    /// so is a missing partition if the metadata learned a newer table or partition under the
    /// path meanwhile. Otherwise the partition fails the queued writes that can't use a new one:
    /// all of them without a partition creator, otherwise those already sent to it or appended
    /// to a dropped table. Returns `Create` if others remain.
    async fn refresh_partition(&self, path: &Arc<PhysicalTablePath>) -> RefreshOutcome {
        if self.idempotence_manager.is_recovering_writer_id() {
            return RefreshOutcome::Done;
        }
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
        let (table_id, partition_id) = {
            let cluster = self.metadata.get_cluster();
            (
                cluster.get_table_id(table_path),
                cluster.get_partition_id(path),
            )
        };
        match self
            .with_request_timeout(
                self.metadata
                    .update_physical_table_metadata(std::slice::from_ref(path)),
            )
            .await
        {
            Ok(()) => return RefreshOutcome::Done,
            Err(e) if e.api_error() == Some(FlussError::PartitionNotExists) => {}
            Err(e) => {
                warn!("Failed to refresh metadata for partition {path}: {e}");
                return RefreshOutcome::Done;
            }
        }
        if self.idempotence_manager.is_recovering_writer_id() {
            return RefreshOutcome::Done;
        }
        // Cached leaders of a dropped partition would keep receiving its writes.
        if !self
            .metadata
            .invalidate_partition_if_unchanged(path, table_id, partition_id)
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
        let timeout = Duration::from_millis(self.max_request_timeout_ms.max(0) as u64);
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
                    .push(batch.write_batch.batch_id());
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

    #[cfg(test)]
    async fn dispatch_node_round(
        &self,
        destination: i32,
        acks: i16,
        batches: Vec<ReadyWriteBatch>,
    ) -> Result<Vec<SendFuture<'_>>> {
        let (responses, followups) = self
            .dispatch_node_round_with_followups(destination, acks, batches)
            .await?;
        for followup in followups {
            followup.await?;
        }
        Ok(responses)
    }

    /// Dispatches one node's drained round over a single connection. Acquiring the connection
    /// once per round keeps an unreachable node at one connect timeout instead of one per
    /// table. Frames are written in drain order and each response is awaited separately, so the
    /// slot is released as soon as the round's last frame is on the wire.
    async fn dispatch_node_round_with_followups(
        &self,
        destination: i32,
        acks: i16,
        batches: Vec<ReadyWriteBatch>,
    ) -> Result<(Vec<SendFuture<'_>>, Vec<SendFuture<'_>>)> {
        if batches.is_empty() {
            return Ok((Vec::new(), Vec::new()));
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
                let outcomes = self.process_batches_with_error(
                    batches,
                    ApiError {
                        code: FlussError::LeaderNotAvailableException.code(),
                        message: format!(
                            "Destination node not found in metadata cache {destination}."
                        ),
                    },
                    false,
                );
                return Ok((
                    Vec::new(),
                    self.publish_and_followup(outcomes).into_iter().collect(),
                ));
            }
        };
        let connection = match self.metadata.get_connection(destination_node).await {
            Ok(connection) => connection,
            Err(e) => {
                let outcomes = self.process_rpc_error(
                    batches,
                    &e,
                    &format!("Failed to connect destination node {destination}"),
                    false,
                );
                return Ok((
                    Vec::new(),
                    self.publish_and_followup(outcomes).into_iter().collect(),
                ));
            }
        };

        // One request per table, all written over the connection acquired above. Order within a
        // table follows drain order; across tables it does not matter, because sequences are per
        // bucket and a bucket belongs to one table.
        let mut by_table: HashMap<TableId, Vec<ReadyWriteBatch>> = HashMap::new();
        for batch in batches {
            by_table
                .entry(batch.table_bucket.table_id())
                .or_default()
                .push(batch);
        }

        let mut responses = Vec::with_capacity(by_table.len());
        let mut followups = Vec::new();
        for (table_id, table_batches) in by_table {
            // Connection setup or an earlier table's frame write may have yielded to
            // response processing, writer reset, or a fatal error. Revalidate every
            // batch and sync any adjusted writer state right before encoding.
            let mut valid_batches = Vec::with_capacity(table_batches.len());
            for mut batch in table_batches {
                if let Some(fatal) = self.fatal_error() {
                    self.fail_with_fatal(batch, fatal);
                    continue;
                }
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
                            message: "Writer ID changed before the queued batch was dispatched"
                                .into(),
                        },
                        Some(FlussError::UnknownWriterIdException),
                        false,
                    );
                    continue;
                }
                self.idempotence_manager
                    .prepare_batch_for_send(&batch.table_bucket, &mut batch.write_batch);
                valid_batches.push(batch);
            }
            if valid_batches.is_empty() {
                continue;
            }

            let write_request = match Self::build_write_request(
                table_id,
                acks,
                self.max_request_timeout_ms,
                &mut valid_batches,
            ) {
                Ok(request) => request,
                Err(e) => {
                    self.handle_batches_with_local_error(
                        valid_batches,
                        format!("Failed to build write request: {e}"),
                        false,
                    );
                    continue;
                }
            };
            let records_by_bucket: HashMap<_, _> = valid_batches
                .into_iter()
                .map(|batch| (batch.table_bucket.clone(), batch))
                .collect();
            // A connection poisoned by an earlier table of this round fails the rest fast; those
            // batches are retriable and return to the accumulator.
            match self
                .dispatch_and_handle_response(
                    &connection,
                    write_request,
                    table_id,
                    records_by_bucket,
                )
                .await?
            {
                DispatchOutcome::Response(response) => responses.push(response),
                DispatchOutcome::Followup(followup) => followups.push(followup),
                DispatchOutcome::None => {}
            }
        }
        Ok((responses, followups))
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
        mut records_by_bucket: HashMap<TableBucket, ReadyWriteBatch>,
    ) -> Result<DispatchOutcome<'_>> {
        macro_rules! send {
            ($request:expr) => {{
                let send_start = Instant::now();
                // Preserve the read task until ACK even if the RPC cache evicts this
                // connection after dispatch (the old request future held this Arc).
                let connection = Arc::clone(connection);
                match connection.dispatch_request($request).await {
                    Ok(pending) => {
                        let response_guard = self.track_outstanding_write_response();
                        Ok(DispatchOutcome::Response(Box::pin(async move {
                            let _connection = connection;
                            let response_result = pending.receive().await;
                            self.metrics.record_send_latency_ms(
                                send_start.elapsed().as_secs_f64() * 1000.0,
                            );
                            let outcomes = match response_result {
                                Ok(response) => self.process_write_response(
                                    table_id,
                                    &mut records_by_bucket,
                                    response,
                                ),
                                Err(e) => self.process_rpc_error(
                                    records_by_bucket.into_values().collect(),
                                    &e,
                                    "Failed to receive write response",
                                    true,
                                ),
                            };
                            let (invalid_paths, deferred_unknown) =
                                self.publish_deferred_retries(outcomes);
                            drop(response_guard);
                            self.finish_write_response_followups(invalid_paths, deferred_unknown)
                                .await;
                            Ok(())
                        })
                            as SendFuture<'_>))
                    }
                    Err(failure) => {
                        self.metrics
                            .record_send_latency_ms(send_start.elapsed().as_secs_f64() * 1000.0);
                        let (error, may_have_been_sent) = match failure {
                            RequestFailure::NotSent(e) => (e, false),
                            RequestFailure::MaybeSent(e) => (e, true),
                        };
                        let outcomes = self.process_rpc_error(
                            records_by_bucket.into_values().collect(),
                            &error,
                            "Failed to send write request",
                            may_have_been_sent,
                        );
                        Ok(match self.publish_and_followup(outcomes) {
                            Some(followup) => DispatchOutcome::Followup(followup),
                            None => DispatchOutcome::None,
                        })
                    }
                }
            }};
        }
        match write_request {
            WriteRequest::ProduceLog(req) => send!(req),
            WriteRequest::PutKv(req) => send!(req),
        }
    }

    fn classify_rpc_error(error: &Error, fallback_prefix: &str) -> Option<ApiError> {
        match error {
            Error::FlussAPIError { api_error } => Some(api_error.clone()),
            Error::UnsupportedVersion { message } => Some(ApiError {
                code: FlussError::UnsupportedVersion.code(),
                message: message.clone(),
            }),
            Error::RpcError { source, .. } if !source.is_transport_failure() => None,
            Error::RpcError { .. }
            | Error::IoUnexpectedError { .. }
            | Error::InvalidServerType { .. } => Some(ApiError {
                code: FlussError::NetworkException.code(),
                message: format!("{fallback_prefix}: {error}"),
            }),
            Error::UnexpectedError {
                source: Some(source),
                ..
            } if source.is::<tokio::sync::oneshot::error::RecvError>() => Some(ApiError {
                code: FlussError::NetworkException.code(),
                message: format!("{fallback_prefix}: {error}"),
            }),
            _ => None,
        }
    }

    #[cfg(test)]
    async fn handle_rpc_error(
        &self,
        batches: Vec<ReadyWriteBatch>,
        error: &Error,
        fallback_prefix: &str,
        may_have_been_sent: bool,
    ) {
        let outcomes = self.process_rpc_error(batches, error, fallback_prefix, may_have_been_sent);
        self.invalidate_metadata_and_retry(outcomes).await;
    }

    fn process_rpc_error(
        &self,
        batches: Vec<ReadyWriteBatch>,
        error: &Error,
        fallback_prefix: &str,
        may_have_been_sent: bool,
    ) -> WriteErrorOutcomes {
        match Self::classify_rpc_error(error, fallback_prefix) {
            Some(api_error) => {
                self.process_batches_with_error(batches, api_error, may_have_been_sent)
            }
            None => {
                self.handle_batches_with_local_error(
                    batches,
                    format!("{fallback_prefix}: {error}"),
                    may_have_been_sent,
                );
                WriteErrorOutcomes::default()
            }
        }
    }

    // Sequence-reuse guard (#5851): wider than Java #5382's `FailedAttempt::is_rejected_before_append`
    // because non-retriable pre-append rejections (e.g. RecordTooLargeException, AuthorizationException)
    // can safely adjust sequences, whereas writer ID recovery only treats DiskWriteLocked and
    // HistoricalPartitionThrottled as guaranteed pre-append rejections matching Java.
    // A leader change or missing replica can surface from DelayedWrite after the local append,
    // so NotLeaderOrFollower and UnknownTableOrBucketException remain uncertain.
    fn prevents_sequence_reuse(error: FlussError, may_have_been_sent: bool) -> bool {
        may_have_been_sent
            && !matches!(
                error,
                FlussError::LeaderNotAvailableException
                    | FlussError::NotEnoughReplicasException
                    | FlussError::RecordTooLargeException
                    | FlussError::InvalidTargetColumn
                    | FlussError::DeletionDisabledException
                    | FlussError::SchemaNotExist
                    | FlussError::CorruptMessage
                    | FlussError::CorruptRecordException
                    | FlussError::DiskWriteLocked
                    | FlussError::StorageBackpressureException
                    | FlussError::HistoricalPartitionThrottled
                    | FlussError::OutOfOrderSequenceException
                    | FlussError::InvalidBucketRouting
                    | FlussError::UnsupportedVersion
                    | FlussError::AuthorizationException
                    | FlussError::AuthenticateException
            )
    }

    #[cfg(test)]
    async fn handle_write_response<R: WriteResponse>(
        &self,
        table_id: TableId,
        records_by_bucket: &mut HashMap<TableBucket, ReadyWriteBatch>,
        response: R,
    ) {
        let outcomes = self.process_write_response(table_id, records_by_bucket, response);
        self.invalidate_metadata_and_retry(outcomes).await;
    }

    fn process_write_response<R: WriteResponse>(
        &self,
        table_id: TableId,
        records_by_bucket: &mut HashMap<TableBucket, ReadyWriteBatch>,
        response: R,
    ) -> WriteErrorOutcomes {
        let mut outcomes = WriteErrorOutcomes::default();

        for bucket_resp in response.buckets_resp() {
            let tb = TableBucket::new_with_partition(
                table_id,
                bucket_resp.partition_id(),
                bucket_resp.bucket_id(),
            );
            let Some(ready_batch) = records_by_bucket.remove(&tb) else {
                warn!(
                    "Ignoring unmatched write response entry for table bucket {tb} (error_code={:?})",
                    bucket_resp.error_code()
                );
                continue;
            };
            if let Some(pressure) = bucket_resp.pressure() {
                self.accumulator.update_throttle(&tb, pressure);
            }

            match bucket_resp.error_code() {
                Some(code) if code != FlussError::None.code() => {
                    let api_error = ApiError::from_code(code, bucket_resp.error_message().cloned());
                    let error = FlussError::for_code(api_error.code);
                    self.handle_write_batch_error(
                        ready_batch,
                        api_error,
                        FailedAttempt::bucket_error(error),
                        &mut outcomes,
                    );
                }
                _ => self.complete_batch(ready_batch),
            }
        }

        for (bucket, ready_batch) in records_by_bucket.drain() {
            self.handle_write_batch_error(
                ready_batch,
                ApiError {
                    code: FlussError::UnknownServerError.code(),
                    message: format!("Missing response for table bucket {bucket}"),
                },
                FailedAttempt::OutcomeUnknown,
                &mut outcomes,
            );
        }

        outcomes
    }

    // TODO: Java has a second overload `completeBatch(batch, bucket, logEndOffset)` used for
    // KV responses. When callers need write offset info, change BatchWriteResult to carry
    // optional offset metadata and plumb it through BroadcastOnce → ResultHandle → WriteResultFuture.
    fn complete_batch(&self, ready_write_batch: ReadyWriteBatch) {
        if ready_write_batch.write_batch.is_done() {
            if self.idempotence_manager.is_enabled()
                && ready_write_batch.write_batch.batch_sequence() != NO_BATCH_SEQUENCE
            {
                self.idempotence_manager
                    .remove_in_flight_batch_by_id(ready_write_batch.write_batch.batch_id());
            }
            self.remove_from_inflight_batches(&ready_write_batch);
            return;
        }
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
            && !self.has_fatal_error()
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

    fn fail_with_fatal(&self, ready_write_batch: ReadyWriteBatch, fatal: broadcast::Error) {
        let err = RecordAccumulator::writer_closed_broadcast_error(
            &ready_write_batch.write_batch,
            &fatal,
        );
        self.finish_batch(ready_write_batch, Err(err));
    }

    fn finish_batch(&self, ready_write_batch: ReadyWriteBatch, result: broadcast::Result<()>) {
        // Always remove the attempt, even if the batch was completed while it was in flight.
        self.remove_from_inflight_batches(&ready_write_batch);
        if ready_write_batch.write_batch.complete(result) {
            // remove from incomplete batches
            self.accumulator
                .remove_incomplete_batches(ready_write_batch.write_batch.batch_id())
        }
    }

    fn process_batches_with_error(
        &self,
        batches: Vec<ReadyWriteBatch>,
        api_error: ApiError,
        may_have_been_sent: bool,
    ) -> WriteErrorOutcomes {
        let mut outcomes = WriteErrorOutcomes::default();
        let error = FlussError::for_code(api_error.code);
        let attempt = if may_have_been_sent {
            FailedAttempt::request_error(error)
        } else {
            FailedAttempt::not_sent()
        };
        for batch in batches {
            self.handle_write_batch_error(batch, api_error.clone(), attempt, &mut outcomes);
        }
        outcomes
    }

    #[cfg(test)]
    async fn invalidate_metadata_and_retry(&self, outcomes: WriteErrorOutcomes) {
        let (invalid_paths, deferred_unknown) = self.publish_deferred_retries(outcomes);
        self.finish_write_response_followups(invalid_paths, deferred_unknown)
            .await;
    }

    fn publish_and_followup(&self, outcomes: WriteErrorOutcomes) -> Option<SendFuture<'_>> {
        let (invalid_paths, deferred_unknown) = self.publish_deferred_retries(outcomes);
        if invalid_paths.is_empty() && deferred_unknown.is_empty() {
            return None;
        }
        Some(Box::pin(async move {
            self.finish_write_response_followups(invalid_paths, deferred_unknown)
                .await;
            Ok(())
        }))
    }

    /// Drops stale cached leaders before publishing retries so the sender loop cannot
    /// immediately resend a retry to the old leader while metadata refresh is pending.
    fn publish_deferred_retries(
        &self,
        outcomes: WriteErrorOutcomes,
    ) -> (HashSet<Arc<PhysicalTablePath>>, Vec<(ReadyWriteBatch, i64)>) {
        if let Some(fatal) = self.fatal_error() {
            for (batch, _) in outcomes.batches_to_retry {
                self.fail_with_fatal(batch, fatal.clone());
            }
            for batch in outcomes.recovery_batches_to_retry {
                self.fail_with_fatal(batch, fatal.clone());
            }
            for (batch, _) in outcomes.deferred_unknown_table_batches {
                self.fail_with_fatal(batch, fatal.clone());
            }
            return (HashSet::new(), Vec::new());
        }
        if !outcomes.invalid_physical_table_paths.is_empty() {
            let paths_to_invalidate: HashSet<PhysicalTablePath> = outcomes
                .invalid_physical_table_paths
                .iter()
                .map(|path| path.as_ref().clone())
                .collect();
            self.metadata
                .invalidate_physical_table_meta(&paths_to_invalidate);
        }
        for (batch, backoff_ms) in outcomes.batches_to_retry {
            self.re_enqueue_checked_batch(batch, backoff_ms);
        }
        for batch in outcomes.recovery_batches_to_retry {
            self.re_enqueue_batch_for_recovery(batch);
        }
        (
            outcomes.invalid_physical_table_paths,
            outcomes.deferred_unknown_table_batches,
        )
    }

    async fn finish_write_response_followups(
        &self,
        invalid_physical_table_paths: HashSet<Arc<PhysicalTablePath>>,
        deferred_unknown_table_batches: Vec<(ReadyWriteBatch, i64)>,
    ) {
        self.update_metadata_if_needed(&invalid_physical_table_paths)
            .await;
        self.resolve_unknown_table_batches(deferred_unknown_table_batches)
            .await;
    }

    fn handle_batches_with_local_error(
        &self,
        batches: Vec<ReadyWriteBatch>,
        message: String,
        may_have_been_sent: bool,
    ) {
        for batch in batches {
            if let Some(fatal) = self.fatal_error() {
                self.fail_with_fatal(batch, fatal);
                continue;
            }
            if batch.write_batch.is_done() {
                self.remove_from_inflight_batches(&batch);
                continue;
            }
            let had_uncertain = self
                .idempotence_manager
                .has_uncertain_delivery(&batch.table_bucket, &batch.write_batch);
            let delivery = if may_have_been_sent || had_uncertain {
                "delivery outcome is unknown"
            } else {
                "batch was not sent"
            };
            let broadcast_err = broadcast::Error::Client {
                message: format!("{message}; {delivery}"),
            };
            if self.idempotence_manager.recovery_enabled() && (may_have_been_sent || had_uncertain)
            {
                self.record_fatal_error_for_batch(&batch, broadcast_err.clone());
                self.fail_batch(batch, broadcast_err, None, false);
            } else if self.idempotence_manager.recovery_enabled()
                && (!batch.write_batch.has_batch_sequence()
                    || self
                        .idempotence_manager
                        .try_reclaim_rejected_sequence(&batch.table_bucket, &batch.write_batch))
            {
                self.finish_batch(batch, Err(broadcast_err));
            } else {
                // A local response decoding failure can follow a successful append.
                let can_adjust = !may_have_been_sent && !had_uncertain;
                self.fail_batch(batch, broadcast_err, None, can_adjust);
            }
        }
    }

    fn handle_write_batch_error(
        &self,
        ready_write_batch: ReadyWriteBatch,
        api_error: ApiError,
        attempt: FailedAttempt,
        outcomes: &mut WriteErrorOutcomes,
    ) {
        if ready_write_batch.write_batch.is_done() {
            self.remove_from_inflight_batches(&ready_write_batch);
            return;
        }
        let error = FlussError::for_code(api_error.code);
        let message = api_error.message;
        let physical_table_path = Arc::clone(ready_write_batch.write_batch.physical_table_path());

        if error == FlussError::DuplicateSequenceException {
            warn!(
                "Duplicate sequence for {} on bucket {}: {message}",
                physical_table_path.as_ref(),
                ready_write_batch.table_bucket.bucket_id()
            );
            self.complete_batch(ready_write_batch);
            return;
        }

        let had_uncertain_attempt = self.idempotence_manager.has_uncertain_delivery(
            &ready_write_batch.table_bucket,
            &ready_write_batch.write_batch,
        );
        let attempt_prevents_sequence_reuse =
            Self::prevents_sequence_reuse(error, !attempt.rejected_without_append());
        if let Some(fatal) = self.fatal_error() {
            // Preserve a terminal pre-append rejection regardless of batch order:
            // retriable rejections once retries are exhausted, non-retriable ones immediately.
            let terminal_rejection = match attempt {
                FailedAttempt::RejectedBeforeAppend => {
                    FailedAttempt::is_rejected_before_append(error)
                        && ready_write_batch.write_batch.attempts() >= self.retries
                }
                FailedAttempt::MayHaveBeenAppended => {
                    !error.is_retriable() && !attempt_prevents_sequence_reuse
                }
                FailedAttempt::SequenceRejected | FailedAttempt::OutcomeUnknown => false,
            };
            if terminal_rejection && !had_uncertain_attempt {
                self.finish_batch(
                    ready_write_batch,
                    Err(broadcast::Error::WriteFailed {
                        code: api_error.code,
                        message,
                    }),
                );
            } else {
                self.fail_with_fatal(ready_write_batch, fatal);
            }
            return;
        }

        if attempt_prevents_sequence_reuse {
            self.idempotence_manager.mark_uncertain_delivery(
                &ready_write_batch.table_bucket,
                &ready_write_batch.write_batch,
            );
        }

        if error == FlussError::StorageBackpressureException {
            self.accumulator
                .update_throttle(&ready_write_batch.table_bucket, 1.0);
        }

        if error == FlussError::OutOfOrderSequenceException
            && self.idempotence_manager.is_enabled()
            && self.idempotence_manager.has_covering_ack(
                &ready_write_batch.table_bucket,
                ready_write_batch.write_batch.writer_id(),
                ready_write_batch.write_batch.batch_sequence(),
            )
        {
            if self.idempotence_manager.recovery_enabled() {
                // After expiry, the leader can ACK a later batch even if this one was never appended.
                let broadcast_err = broadcast::Error::WriteFailed {
                    code: api_error.code,
                    message,
                };
                self.record_fatal_error_for_batch(&ready_write_batch, broadcast_err.clone());
                self.fail_batch(ready_write_batch, broadcast_err, Some(error), false);
                return;
            }
            warn!(
                "Received OutOfOrderSequenceException for {} (writer_id={}, sequence={}) \
                 after a covering ACK. Treating the batch as successful.",
                ready_write_batch.table_bucket,
                ready_write_batch.write_batch.writer_id(),
                ready_write_batch.write_batch.batch_sequence(),
            );
            self.complete_batch(ready_write_batch);
            return;
        }

        if Self::is_invalid_metadata_error(error) {
            outcomes
                .invalid_physical_table_paths
                .insert(physical_table_path.clone());
        }

        if self.can_retry(&ready_write_batch, error) {
            let attempts = ready_write_batch.write_batch.attempts();
            let backoff_ms = self.retry_backoff_ms(attempts);
            warn!(
                "Retrying write batch for {} on bucket {} (attempt {}/{}, backoff={}ms) after error {error:?}: {message}",
                physical_table_path.as_ref(),
                ready_write_batch.table_bucket.bucket_id(),
                attempts + 1,
                self.retries,
                backoff_ms,
            );

            if self.idempotence_manager.recovery_enabled() {
                if attempt.may_have_been_appended() {
                    self.idempotence_manager.record_uncertain_attempt(
                        &ready_write_batch.table_bucket,
                        &ready_write_batch.write_batch,
                        attempt.request_may_still_arrive(),
                        error,
                    );
                }
                if attempt.sequence_rejected() {
                    self.idempotence_manager
                        .mark_sequence_rejected_batch(ready_write_batch.write_batch.batch_id());
                } else {
                    self.idempotence_manager
                        .unmark_sequence_rejected_batch(ready_write_batch.write_batch.batch_id());
                }
            }

            if error == FlussError::UnknownTableOrBucketException {
                // Table may be dropped, defer until the identity check runs.
                outcomes
                    .deferred_unknown_table_batches
                    .push((ready_write_batch, backoff_ms));
            } else {
                outcomes
                    .batches_to_retry
                    .push((ready_write_batch, backoff_ms));
            }
            return;
        }

        if attempt.sequence_rejected()
            && ready_write_batch.write_batch.attempts() < self.retries
            && self.idempotence_manager.request_writer_id_recovery(
                &ready_write_batch.table_bucket,
                &ready_write_batch.write_batch,
                error,
                message.clone(),
            )
        {
            warn!(
                "Requesting writer ID recovery for {} on bucket {} (writer_id={}, sequence={}) after {error:?}: {message}",
                physical_table_path.as_ref(),
                ready_write_batch.table_bucket.bucket_id(),
                ready_write_batch.write_batch.writer_id(),
                ready_write_batch.write_batch.batch_sequence(),
            );
            outcomes.recovery_batches_to_retry.push(ready_write_batch);
            return;
        }

        let broadcast_err = broadcast::Error::WriteFailed {
            code: api_error.code,
            message,
        };

        if error == FlussError::InvalidBucketRouting {
            self.accumulator.invalidate_routing(&physical_table_path);
            if self.idempotence_manager.recovery_enabled() {
                self.record_fatal_error_for_batch(&ready_write_batch, broadcast_err.clone());
                self.fail_batch(ready_write_batch, broadcast_err, Some(error), false);
                return;
            }
        }

        if attempt.rejected_without_append()
            && self.idempotence_manager.recovery_enabled()
            && (!ready_write_batch.write_batch.has_batch_sequence()
                || self.idempotence_manager.try_reclaim_rejected_sequence(
                    &ready_write_batch.table_bucket,
                    &ready_write_batch.write_batch,
                ))
        {
            self.finish_batch(ready_write_batch, Err(broadcast_err));
            return;
        }

        if self.idempotence_manager.recovery_enabled()
            && (attempt.request_may_still_arrive()
                || had_uncertain_attempt
                || error.is_retriable()
                || attempt.sequence_rejected())
        {
            // During active recovery, a concurrent UnknownWriterIdException blocks recovery in
            // `handle_failed_batch` so waiting buckets still fail with the initial recovery cause.
            if !(self.idempotence_manager.is_recovering_writer_id()
                && error == FlussError::UnknownWriterIdException)
            {
                self.record_fatal_error_for_batch(&ready_write_batch, broadcast_err.clone());
            }
            self.fail_batch(ready_write_batch, broadcast_err, Some(error), false);
            return;
        }

        // Even on the last retry the server still expects this sequence if every attempt
        // was rejected before append. Any uncertain attempt makes reuse unsafe.
        let can_adjust = !had_uncertain_attempt && !attempt_prevents_sequence_reuse;
        self.fail_batch(ready_write_batch, broadcast_err, Some(error), can_adjust);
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

    fn re_enqueue_batch_with_backoff(&self, ready_write_batch: ReadyWriteBatch, backoff_ms: i64) {
        self.remove_from_inflight_batches(&ready_write_batch);
        self.metrics
            .record_records_retry(ready_write_batch.write_batch.record_count());
        self.accumulator
            .set_retry_backoff(&ready_write_batch.table_bucket, backoff_ms);
        self.accumulator.re_enqueue(ready_write_batch);
        self.accumulator.wakeup_sender();
    }

    fn re_enqueue_batch_for_recovery(&self, ready_write_batch: ReadyWriteBatch) {
        self.remove_from_inflight_batches(&ready_write_batch);
        self.metrics
            .record_records_retry(ready_write_batch.write_batch.record_count());
        self.accumulator.re_enqueue(ready_write_batch);
        self.accumulator.wakeup_sender();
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
            in_flight.retain(|id| *id != batch_id);
            if in_flight.is_empty() {
                in_flight_guard.remove(&ready_write_batch.table_bucket);
                if in_flight_guard.is_empty() && self.idempotence_manager.is_recovering_writer_id()
                {
                    drop(in_flight_guard);
                    self.accumulator.wakeup_sender();
                }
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
        invalid_physical_table_paths: &HashSet<Arc<PhysicalTablePath>>,
    ) {
        if invalid_physical_table_paths.is_empty() {
            return;
        }
        let tables_to_refresh: HashSet<&TablePath> = invalid_physical_table_paths
            .iter()
            .map(|path| path.get_table_path())
            .collect();
        let physical_table_path_refs: HashSet<&Arc<PhysicalTablePath>> =
            invalid_physical_table_paths.iter().collect();
        if let Err(e) = self
            .metadata
            .update_tables_metadata(&tables_to_refresh, &physical_table_path_refs, vec![])
            .await
        {
            if e.api_error() == Some(FlussError::PartitionNotExists) {
                // Without leaders, the partitions are refreshed one by one, which finds the
                // missing one.
                let partitions = invalid_physical_table_paths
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
    async fn resolve_unknown_table_batches(&self, deferred: Vec<(ReadyWriteBatch, i64)>) {
        if deferred.is_empty() {
            return;
        }

        // Keyed by id too, so a recreated path resolves per table instance.
        let mut batches_by_table: HashMap<(TablePath, TableId), Vec<(ReadyWriteBatch, i64)>> =
            HashMap::new();
        for (batch, backoff_ms) in deferred {
            let table_path = batch
                .write_batch
                .physical_table_path()
                .get_table_path()
                .clone();
            let table_id = batch.table_bucket.table_id();
            batches_by_table
                .entry((table_path, table_id))
                .or_default()
                .push((batch, backoff_ms));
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
                    for (batch, _) in batches {
                        if self.idempotence_manager.recovery_enabled()
                            && batch.write_batch.has_batch_sequence()
                        {
                            self.idempotence_manager
                                .prevent_writer_id_recovery_for_batch(
                                    &batch.write_batch,
                                    "aborted stale table batch",
                                );
                        }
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
                    for (batch, backoff_ms) in batches {
                        self.re_enqueue_checked_batch(batch, backoff_ms);
                    }
                }
            }
        }
    }

    /// Re-enqueues a deferred retry batch after re-checking its writer ID, since another bucket
    /// in the same response or an awaited check may have reset writer state meanwhile.
    fn re_enqueue_checked_batch(&self, ready_write_batch: ReadyWriteBatch, backoff_ms: i64) {
        if let Some(fatal) = self.fatal_error() {
            self.fail_with_fatal(ready_write_batch, fatal);
            return;
        }
        if ready_write_batch.write_batch.is_done() {
            self.remove_from_inflight_batches(&ready_write_batch);
            return;
        }
        if self.idempotence_manager.is_enabled() {
            let batch_writer_id = ready_write_batch.write_batch.writer_id();
            let current_writer_id = self.idempotence_manager.writer_id();
            if batch_writer_id != NO_WRITER_ID && current_writer_id != batch_writer_id {
                warn!(
                    "Writer ID changed from {batch_writer_id} to {current_writer_id} for {} (sequence={}), failing instead of retrying",
                    ready_write_batch.table_bucket,
                    ready_write_batch.write_batch.batch_sequence()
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
        self.re_enqueue_batch_with_backoff(ready_write_batch, backoff_ms);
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

    /// Event-loop sender: enqueue batches synchronously, dispatch one request per node,
    /// and process responses independently. A node slot is released after writing the
    /// frame, not after receiving its ACK. Other nodes remain independent.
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
        let mut recovery_deadline: Option<tokio::time::Instant> = None;

        let mut need_drain = true; // drain on first iteration to pick up any pre-existing batches
        let mut next_delay_ms: u64 = 1;
        let mut shutting_down = false;

        loop {
            if let Some(fatal) = self.fatal_error() {
                self.abort_batches_on_fatal(&fatal);
                break;
            }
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

            let recovering = self.idempotence_manager.is_recovering_writer_id();
            if recovering {
                if init_futs.is_empty() {
                    let has_outstanding_writes = !queues.is_idle()
                        || self.has_in_flight_batches()
                        || self.has_outstanding_write_responses();
                    if has_outstanding_writes {
                        let deadline = *recovery_deadline.get_or_insert_with(|| {
                            tokio::time::Instant::now()
                                + Duration::from_millis(self.max_request_timeout_ms.max(0) as u64)
                        });
                        if tokio::time::Instant::now() >= deadline {
                            let cause = self.idempotence_manager.recovery_cause();
                            let in_flight = self.in_flight_batch_count();
                            let outstanding_responses = self.outstanding_write_response_count();
                            let timeout_err = broadcast::Error::WriteFailed {
                                code: FlussError::RequestTimeOut.code(),
                                message: format!(
                                    "Timed out after {} ms waiting for in-flight writes to complete before recovering the writer ID (in_flight={}, outstanding_responses={}, cause={:?}).",
                                    self.max_request_timeout_ms,
                                    in_flight,
                                    outstanding_responses,
                                    cause.as_ref().map(|c| c.error),
                                ),
                            };
                            self.record_recovery_fatal_error(timeout_err);
                            continue;
                        }
                    } else {
                        init_futs.push(Box::pin(self.recover_writer_id()));
                    }
                }
            } else {
                recovery_deadline = None;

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
            }

            queues.dispatch(self, &dispatches);
            // A slow node or metadata refresh must not suppress another node's timer.
            let waiting_to_drain =
                !recovering && self.accumulator.has_undrained() && init_futs.is_empty();
            let refresh_due = !recovering && !pending_unknown.is_empty();
            let refresh_at = tokio::time::Instant::from_std(next_refresh_at);
            let recovery_wait_deadline =
                recovery_deadline.unwrap_or_else(tokio::time::Instant::now);
            let waiting_for_recovery =
                recovering && init_futs.is_empty() && recovery_deadline.is_some();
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
                        Ok((responses, followups)) => {
                            pending.extend(responses);
                            pending.extend(followups);
                        }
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

                // Writer-ID init or recovery completed.
                Some(result) = init_futs.next(), if !init_futs.is_empty() => {
                    match result {
                        Ok(()) => {
                            recovery_deadline = None;
                            need_drain = true;
                        }
                        Err(e) => {
                            if self.idempotence_manager.is_recovering_writer_id() {
                                let fatal = Self::broadcast_error_from_client_error(
                                    &e,
                                    "Writer ID recovery failed",
                                );
                                self.record_recovery_fatal_error(fatal);
                            } else {
                                warn!("Failed to allocate writer ID, aborting pending batches: {e}");
                                self.abort_on_init_failure(e);
                            }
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

                _ = tokio::time::sleep_until(recovery_wait_deadline), if waiting_for_recovery => {}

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

struct OutstandingWriteResponseGuard<'a> {
    sender: &'a Sender,
}

impl Drop for OutstandingWriteResponseGuard<'_> {
    fn drop(&mut self) {
        if self
            .sender
            .outstanding_write_responses
            .fetch_sub(1, Ordering::AcqRel)
            == 1
            && self.sender.idempotence_manager.is_recovering_writer_id()
        {
            self.sender.accumulator.wakeup_sender();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriterIdRequestMode {
    Initial,
    Recovery,
}

/// Classifies what a failed write attempt may have done on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailedAttempt {
    /// Never sent to a server or rejected before any batch could be appended.
    RejectedBeforeAppend,
    /// The server rejected the batch's sequence (`OutOfOrderSequenceException`).
    SequenceRejected,
    /// The server handled the request, so the batch may have been appended before failing.
    MayHaveBeenAppended,
    /// Transport or request-level failure; the request may still arrive and append later.
    OutcomeUnknown,
}

impl FailedAttempt {
    fn not_sent() -> Self {
        Self::RejectedBeforeAppend
    }

    fn bucket_error(error: FlussError) -> Self {
        if error == FlussError::OutOfOrderSequenceException {
            return Self::SequenceRejected;
        }
        if Self::is_rejected_before_append(error) {
            Self::RejectedBeforeAppend
        } else {
            Self::MayHaveBeenAppended
        }
    }

    fn request_error(error: FlussError) -> Self {
        if Self::is_rejected_before_append(error) {
            Self::RejectedBeforeAppend
        } else {
            Self::OutcomeUnknown
        }
    }

    fn rejected_without_append(self) -> bool {
        self == Self::RejectedBeforeAppend
    }

    fn may_have_been_appended(self) -> bool {
        matches!(self, Self::MayHaveBeenAppended | Self::OutcomeUnknown)
    }

    fn request_may_still_arrive(self) -> bool {
        self == Self::OutcomeUnknown
    }

    fn sequence_rejected(self) -> bool {
        self == Self::SequenceRejected
    }

    /// Errors the server only returns before appending any batch (matching Java).
    fn is_rejected_before_append(error: FlussError) -> bool {
        matches!(
            error,
            FlussError::DiskWriteLocked | FlussError::HistoricalPartitionThrottled
        )
    }
}

enum DispatchOutcome<'a> {
    Response(SendFuture<'a>),
    Followup(SendFuture<'a>),
    None,
}

#[cfg(test)]
impl<'a> DispatchOutcome<'a> {
    fn expect(self, msg: &str) -> SendFuture<'a> {
        match self {
            Self::Response(fut) => fut,
            _ => panic!("{msg}"),
        }
    }
}

enum WriteRequest {
    ProduceLog(ProduceLogRequest),
    PutKv(PutKvRequest),
}

#[derive(Default)]
struct WriteErrorOutcomes {
    invalid_physical_table_paths: HashSet<Arc<PhysicalTablePath>>,
    batches_to_retry: Vec<(ReadyWriteBatch, i64)>,
    recovery_batches_to_retry: Vec<ReadyWriteBatch>,
    deferred_unknown_table_batches: Vec<(ReadyWriteBatch, i64)>,
}

trait BucketResponse {
    fn bucket_id(&self) -> BucketId;
    fn error_code(&self) -> Option<i32>;
    fn error_message(&self) -> Option<&String>;

    fn partition_id(&self) -> Option<PartitionId>;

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
    use crate::client::{ResultHandle, WriteCallbackBatch, WriteRecord, WriteResultFuture};
    use crate::cluster::ServerType;
    use crate::config::Config;
    use crate::metadata::{PhysicalTablePath, TableInfo, TablePath};
    use crate::proto::{
        ApiVersionsResponse, ErrorResponse, InitWriterResponse, PbApiVersion,
        PbProduceLogRespForBucket, PbTablePath, ProduceLogResponse,
    };
    use crate::record::LogRecordBatch;
    use crate::record::kv::KvRecordBatch;
    use crate::row::{Datum, GenericRow};
    use crate::rpc::message::REQUEST_HEADER_LENGTH;
    use crate::rpc::{ApiKey, FlussError};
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

    mod partition_creation;
    mod rpc_errors;
    mod writer_id_recovery;

    fn disabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(false, 5, false))
    }

    fn enabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(true, 5, false))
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

    fn test_sender(
        cluster: Arc<Cluster>,
        idempotence: Arc<IdempotenceManager>,
        retries: i32,
    ) -> Sender {
        let acks = if idempotence.is_enabled() { -1 } else { 1 };
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        Sender::new(
            Arc::new(Metadata::new_for_test(cluster)),
            accumulator,
            1024 * 1024,
            1000,
            acks,
            retries,
            100,
            1000,
            idempotence,
            Arc::new(crate::metrics::WriterMetrics::new()),
        )
    }

    fn handle_batch_error_and_publish(
        sender: &Sender,
        batch: ReadyWriteBatch,
        error: FlussError,
        message: &str,
    ) {
        let mut outcomes = WriteErrorOutcomes::default();
        sender.handle_write_batch_error(
            batch,
            ApiError::from_code(error.code(), Some(message.to_string())),
            FailedAttempt::bucket_error(error),
            &mut outcomes,
        );
        sender.publish_deferred_retries(outcomes);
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

        handle_batch_error_and_publish(&sender, batch, error, error.message());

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

        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::NotEnoughReplicasException,
            "not enough replicas",
        );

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
        records_by_bucket.insert(tb.clone(), batch);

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
            .await;

        assert!(accumulator.is_throttled(&tb));
        accumulator.update_throttle(&tb, 0.0);

        let (batch, _handle) =
            build_ready_batch(accumulator.as_ref(), cluster.clone(), table_path)?;

        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::StorageBackpressureException,
            "backpressure",
        );

        assert!(accumulator.is_throttled(&tb));
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        assert!(batches.is_empty());

        accumulator.update_throttle(&tb, 0.0);
        // Backpressure is retriable, so the batch is also in retry backoff.
        accumulator.clear_retry_backoff();
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let batch = batches.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(batch.write_batch.attempts(), 1);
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

            handle_batch_error_and_publish(&sender, batch, FlussError::RequestTimeOut, "timeout");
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
        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::InvalidTableException,
            "invalid",
        );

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
        records_by_bucket.insert(batch.table_bucket.clone(), batch);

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
            .await;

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

        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::UnknownWriterIdException,
            "unknown writer",
        );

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
    async fn pre_write_rejection_reclaims_the_batch_sequence() -> Result<()> {
        let pre_append_errors = [
            FlussError::LeaderNotAvailableException,
            FlussError::NotEnoughReplicasException,
            FlussError::InvalidTargetColumn,
            FlussError::DeletionDisabledException,
            FlussError::SchemaNotExist,
            FlussError::CorruptMessage,
            FlussError::CorruptRecordException,
            FlussError::DiskWriteLocked,
            FlussError::StorageBackpressureException,
            FlussError::HistoricalPartitionThrottled,
            FlussError::InvalidBucketRouting,
            FlussError::UnsupportedVersion,
            FlussError::AuthorizationException,
            FlussError::AuthenticateException,
        ];
        let uncertain_errors = [
            FlussError::NotLeaderOrFollower,
            FlussError::UnknownTableOrBucketException,
            FlussError::NotEnoughReplicasAfterAppendException,
            FlussError::NetworkException,
            FlussError::RequestTimeOut,
            FlussError::UnknownServerError,
        ];

        for (error, expected_next_seq) in pre_append_errors
            .into_iter()
            .map(|e| (e, 0))
            .chain(uncertain_errors.into_iter().map(|e| (e, 1)))
        {
            let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
            let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
            let idempotence = enabled_idempotence();
            idempotence.set_writer_id(42);
            // Exercise the sender directly with no remaining retry budget.
            let sender = test_sender(cluster.clone(), Arc::clone(&idempotence), 0);

            let (batch, handle) = build_ready_batch(
                sender.accumulator.as_ref(),
                cluster.clone(),
                Arc::clone(&table_path),
            )?;
            let tb = batch.table_bucket.clone();
            assert_eq!(batch.write_batch.batch_sequence(), 0);

            handle_batch_error_and_publish(&sender, batch, error, error.message());
            assert!(matches!(
                handle.wait().await?,
                Err(broadcast::Error::WriteFailed { code, .. }) if code == error.code()
            ));
            assert!(idempotence.has_writer_id());

            sender.accumulator.update_throttle(&tb, 0.0);
            sender.accumulator.ready(&cluster)?;
            let (next, next_handle) =
                build_ready_batch(sender.accumulator.as_ref(), cluster, table_path)?;
            assert_eq!(
                next.write_batch.batch_sequence(),
                expected_next_seq,
                "unexpected next sequence after {error:?}"
            );
            if expected_next_seq == 1 {
                handle_batch_error_and_publish(
                    &sender,
                    next,
                    FlussError::OutOfOrderSequenceException,
                    "out of order",
                );
                assert!(matches!(
                    next_handle.wait().await?,
                    Err(broadcast::Error::WriteFailed { code, .. })
                        if code == FlussError::OutOfOrderSequenceException.code()
                ));
                assert!(!idempotence.has_writer_id());
            }
        }

        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let sender = test_sender(cluster.clone(), Arc::clone(&idempotence), 1);
        let (batch, handle) = build_ready_batch(
            sender.accumulator.as_ref(),
            cluster.clone(),
            Arc::clone(&table_path),
        )?;
        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::NotEnoughReplicasException,
            "low isr",
        );
        sender.accumulator.clear_retry_backoff();
        let server = cluster.get_tablet_server(1).expect("server").clone();
        let retried = sender
            .accumulator
            .drain(cluster.clone(), &HashSet::from([server]), 1024 * 1024)?
            .remove(&1)
            .expect("retried")
            .pop()
            .expect("batch");
        assert_eq!(retried.write_batch.attempts(), 1);
        handle_batch_error_and_publish(
            &sender,
            retried,
            FlussError::AuthorizationException,
            "denied",
        );
        assert!(matches!(
            handle.wait().await?,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::AuthorizationException.code()
        ));
        let (next, _) = build_ready_batch(sender.accumulator.as_ref(), cluster, table_path)?;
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
        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::OutOfOrderSequenceException,
            "out of order",
        );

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

    /// ApiVersions reply covering the handshake, both write APIs and InitWriter.
    fn api_versions_response() -> ApiVersionsResponse {
        let version = |api_key| PbApiVersion {
            api_key,
            min_version: 0,
            max_version: 0,
        };
        ApiVersionsResponse {
            api_versions: vec![
                version(1000),
                version(1007),
                version(1012),
                version(1014),
                version(1016),
                version(1026),
            ],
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

    async fn read_produce_batch(stream: &mut TcpStream) -> (i32, LogRecordBatch) {
        let (api_key, request_id, body) = read_write_request(stream).await;
        assert_eq!(api_key, 1014, "expected a ProduceLog request");
        let request = crate::proto::ProduceLogRequest::decode(&body[..]).expect("produce body");
        assert_eq!(request.buckets_req.len(), 1);
        let batch = LogRecordBatch::new(request.buckets_req[0].records.clone());
        batch.ensure_valid().expect("valid log batch");
        assert_eq!(batch.writer_id(), 42);
        (request_id, batch)
    }

    /// `(request_id, batch_sequence)` of the next ProduceLog frame.
    async fn read_produce_sequence(stream: &mut TcpStream) -> (i32, i32) {
        let (request_id, batch) = read_produce_batch(stream).await;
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
        handle_batch_error_and_publish(
            &sender,
            batch,
            FlussError::NetworkException,
            "connection reset",
        );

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
        records_by_bucket.insert(tb.clone(), batch);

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
            .await;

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
        records_by_bucket.insert(tb.clone(), batch);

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
            .await;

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
        records_by_bucket.insert(tb.clone(), batch);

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
            .await;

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
        sender.resolve_unknown_table_batches(vec![(batch, 0)]).await;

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
        records_by_bucket.insert(tb.clone(), batch);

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
            .await;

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
        records_by_bucket.insert(tb.clone(), batch);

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
            .await;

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
        let idempotence = Arc::new(IdempotenceManager::new(true, max_inflight, false));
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
        assert_batches_released(sender);
    }

    fn assert_batches_released(sender: &Sender) {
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

    fn two_table_write_stack(port: u32) -> (Arc<Sender>, Arc<Cluster>, [Arc<TableInfo>; 2]) {
        let first = Arc::new(build_table_info(TablePath::new("db", "first"), 1, 1));
        let second = Arc::new(build_table_info(TablePath::new("db", "second"), 2, 1));
        let cluster = Arc::new(build_cluster_with_tables(
            &[(&first.table_path, 1, 1), (&second.table_path, 2, 1)],
            port,
        ));
        let sender = write_stack_over(Arc::clone(&cluster), 0, 5);
        (sender, cluster, [first, second])
    }

    async fn read_init_writer(stream: &mut TcpStream) -> (i32, Vec<PbTablePath>) {
        let (api, id, body) = read_write_request(stream).await;
        assert_eq!(api, i16::from(ApiKey::InitWriter));
        let request = crate::proto::InitWriterRequest::decode(&body[..]).unwrap();
        (id, request.table_path)
    }

    async fn write_error_response(stream: &mut TcpStream, id: i32, error_code: i32, message: &str) {
        let body = ErrorResponse {
            error_code,
            error_message: Some(message.into()),
        }
        .encode_to_vec();
        stream.write_i32((5 + body.len()) as i32).await.unwrap();
        stream.write_u8(1).await.unwrap();
        stream.write_i32(id).await.unwrap();
        stream.write_all(&body).await.unwrap();
    }

    async fn respond_init_error(stream: &mut TcpStream, id: i32, error: FlussError) {
        write_error_response(stream, id, error.code(), "InitWriter failed").await;
    }

    async fn assert_init_error(handle: ResultHandle, expected: FlussError) {
        let error = WriteResultFuture::new(handle).await.unwrap_err();
        let Error::FlussAPIError { api_error } = error else {
            panic!("expected a structured InitWriter error, got {error:?}");
        };
        assert_eq!(api_error.code, expected.code());
        assert_eq!(api_error.message, "InitWriter failed");
    }

    async fn complete_kv_after_init(stream: &mut TcpStream, table: &TableInfo) {
        let (id, tables) = read_init_writer(stream).await;
        assert!(tables.contains(&to_table_path(&table.table_path)));
        write_controlled_response(stream, id, InitWriterResponse { writer_id: 43 }).await;
        let (id, sequence) = read_kv_sequence(stream).await;
        assert_eq!(sequence, 0);
        respond_kv(stream, id).await;
    }

    #[tokio::test]
    async fn init_denial_preserves_writes_to_tables_outside_the_request() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (sender, cluster, [first, second]) =
                two_table_write_stack(listener_port(&listener));
            sender.idempotence_manager.reset_writer_id();
            let denied = append_write(&sender, &cluster, &first, false);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.unwrap();
            let (id, tables) = read_init_writer(&mut stream).await;
            assert_eq!(tables, [to_table_path(&first.table_path)]);

            let allowed = append_write(&sender, &cluster, &second, true);
            let error = FlussError::AuthorizationException;
            respond_init_error(&mut stream, id, error).await;
            assert_init_error(denied, error).await;
            assert!(allowed.wait().now_or_never().is_none());

            complete_kv_after_init(&mut stream, &second).await;
            WriteResultFuture::new(allowed).await.unwrap();
            finish_sender(&sender, tx, task).await;
        })
        .await;
    }

    #[tokio::test]
    async fn init_denial_preserves_in_flight_writes() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (sender, cluster, tables) = two_table_write_stack(listener_port(&listener));
            let sent = append_write(&sender, &cluster, &tables[0], false);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.unwrap();
            let produce_id = read_produce_request(&mut stream).await;

            sender.idempotence_manager.reset_writer_id();
            let queued = tables.map(|table| append_write(&sender, &cluster, &table, false));
            let (id, paths) = read_init_writer(&mut stream).await;
            assert_eq!(paths.len(), 2);
            let error = FlussError::AuthorizationException;
            respond_init_error(&mut stream, id, error).await;
            for handle in queued {
                assert_init_error(handle, error).await;
            }
            respond_produce(&mut stream, produce_id, FlussError::None).await;
            WriteResultFuture::new(sent).await.unwrap();
            finish_sender(&sender, tx, task).await;
        })
        .await;
    }

    #[tokio::test]
    async fn init_retry_exhaustion_aborts_all_batches_and_allows_new_writes() {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (sender, cluster, [first, second]) =
                two_table_write_stack(listener_port(&listener));

            // Hold an old writer's batch across reinitialization on another table.
            let in_flight = append_write(&sender, &cluster, &first, false);
            let mut drained = sender.drain_ready_sends(&SendQueues::default()).unwrap().0;
            let old_batch = drained.remove(&1).unwrap().pop().unwrap();
            sender.idempotence_manager.reset_writer_id();
            let queued = append_write(&sender, &cluster, &second, false);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.unwrap();
            for _ in 0..=Sender::WRITER_ID_RETRY_TIMES {
                let (id, _) = read_init_writer(&mut stream).await;
                respond_init_error(&mut stream, id, FlussError::RequestTimeOut).await;
            }

            for handle in [queued, in_flight] {
                assert_init_error(handle, FlussError::RequestTimeOut).await;
            }
            assert_batches_released(&sender);
            assert!(!sender.accumulator.has_undrained());
            assert!(old_batch.write_batch.is_done());
            // A late success must not publish a second result.
            sender.complete_batch(old_batch);

            let next = append_write(&sender, &cluster, &second, true);
            complete_kv_after_init(&mut stream, &second).await;
            WriteResultFuture::new(next).await.unwrap();
            finish_sender(&sender, tx, task).await;
        })
        .await;
    }

    #[test]
    fn abort_preserves_a_batch_registered_during_completion() {
        let (sender, cluster, table) = ordered_write_stack(9092, 0, 5);
        sender.idempotence_manager.reset_writer_id();
        let handle = append_write(&sender, &cluster, &table, false);

        // Run the dispatcher inline to submit the next write before abort finishes cleanup.
        let (tx, rx) = std::sync::mpsc::channel();
        let producer = Arc::clone(&sender);
        assert!(
            WriteResultFuture::new(handle)
                .try_on_complete(
                    move |result| {
                        let next = append_write(&producer, &cluster, &table, false);
                        tx.send((result, next)).unwrap();
                    },
                    WriteCallbackBatch::run,
                )
                .is_ok()
        );

        let aborter = Arc::clone(&sender);
        let task = std::thread::spawn(move || {
            aborter.abort_on_init_failure(Error::UnexpectedError {
                message: "No tablet server available".into(),
                source: None,
            });
        });
        let (result, next) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        task.join().unwrap();
        assert!(matches!(result, Err(Error::UnexpectedError { message, .. })
            if message.contains("No tablet server available")));
        assert!(sender.accumulator.has_incomplete());
        assert!(next.wait().now_or_never().is_none());

        sender.idempotence_manager.set_writer_id(43);
        let mut drained = sender.drain_ready_sends(&SendQueues::default()).unwrap().0;
        sender.complete_batch(drained.remove(&1).unwrap().pop().unwrap());
        assert!(WriteResultFuture::new(next).now_or_never().unwrap().is_ok());
        assert_batches_released(&sender);
    }

    #[tokio::test]
    async fn retried_log_batch_preserves_rows_after_sequence_adjustment() {
        use crate::record::{ReadContext, to_arrow_schema};
        use crate::row::DataGetters;

        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 2);
            let path = Arc::new(PhysicalTablePath::of(Arc::new(table.table_path.clone())));
            let append = |id: i32| {
                let row = GenericRow::from_data(vec![id]);
                let record = WriteRecord::for_append(table.clone(), path.clone(), 1, &row);
                let result = sender
                    .accumulator
                    .append(&record, 0, &cluster, false)
                    .unwrap();
                sender.accumulator.wakeup_sender();
                result.result_handle.unwrap()
            };

            let first = append(1);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.expect("accept");
            let (first_id, first_seq) = read_produce_sequence(&mut stream).await;
            let second = append(2);
            let (second_id, second_seq) = read_produce_sequence(&mut stream).await;
            assert_eq!((first_seq, second_seq), (0, 1));

            respond_produce(&mut stream, first_id, FlussError::AuthorizationException).await;
            assert!(matches!(
                first.wait().await.unwrap(),
                Err(broadcast::Error::WriteFailed { code, .. })
                    if code == FlussError::AuthorizationException.code()
            ));
            respond_produce(
                &mut stream,
                second_id,
                FlussError::OutOfOrderSequenceException,
            )
            .await;

            let (retry_id, retry) = read_produce_batch(&mut stream).await;
            assert_eq!(retry.batch_sequence(), 0);
            assert_eq!(retry.record_count(), 1);
            let row_type = Arc::new(table.get_row_type().clone());
            let context = ReadContext::new(to_arrow_schema(&row_type).unwrap(), row_type, false);
            let ids: Vec<_> = retry
                .records(&context)
                .expect("decode retried rows")
                .map(|record| record.row().get_int(0).unwrap())
                .collect();
            assert_eq!(ids, [2]);
            assert!(second.wait().now_or_never().is_none());

            respond_produce(&mut stream, retry_id, FlussError::None).await;
            assert!(second.wait().await.unwrap().is_ok());
            assert_eq!(
                sender
                    .idempotence_manager
                    .in_flight_count(&TableBucket::new(1, 0)),
                0
            );
            finish_sender(&sender, tx, task).await;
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
                .map(|batch| (batch.table_bucket.clone(), batch))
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
