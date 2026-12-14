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
use crate::client::Metadata;
use crate::cluster::{ServerNode, ServerType};
use crate::error::{Error, Result};
use crate::metadata::TableBucket;
use crate::proto;
use crate::rpc::{ApiError, FlussError, RequestFailure, RpcClient, message};
use futures::FutureExt;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

/// Where to start when a subscribed bucket has no committed offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::EnumString)]
#[strum(ascii_case_insensitive)]
pub enum ConsumerOffsetReset {
    /// Read from the earliest available record (default).
    Earliest,
    /// Read records appended after resolving the bucket's end offset.
    Latest,
    /// Return a poll error identifying the missing bucket.
    None,
}

pub(crate) const DEFAULT_OFFSET_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Consumer group configuration for a manually assigned scanner.
#[derive(Debug, Clone)]
pub struct ConsumerGroupOptions {
    /// Nonempty group ID, sent unchanged and subject to the server's naming rules.
    pub group_id: String,
    /// Offset request timeout. The commit deadline includes queueing, discovery and retries;
    /// latest lookups and routing refreshes each use this timeout.
    pub timeout: Duration,
    /// Enables poll-driven automatic commits (default: true).
    pub auto_commit_enabled: bool,
    /// Interval between periodic commits; ignored when disabled.
    pub auto_commit_interval: Duration,
    /// Starting position for a bucket without a saved offset.
    pub auto_offset_reset: ConsumerOffsetReset,
}

impl ConsumerGroupOptions {
    /// Creates options with a 30-second operation deadline.
    pub fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            timeout: DEFAULT_OFFSET_REQUEST_TIMEOUT,
            auto_commit_enabled: true,
            auto_commit_interval: Duration::from_secs(5),
            auto_offset_reset: ConsumerOffsetReset::Earliest,
        }
    }

    /// Sets the deadline for offset operations, including queueing, owner discovery and retries.
    pub fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.timeout = request_timeout;
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.auto_commit_enabled && self.auto_commit_interval.is_zero() {
            return Err(invalid("Auto-commit interval must be positive"));
        }
        if self.group_id.is_empty() || self.timeout.is_zero() {
            return Err(invalid(
                "Consumer group ID and operation timeout must be nonempty/nonzero",
            ));
        }
        Ok(())
    }
}

/// The next offset to consume, and optional application metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetAndMetadata {
    /// Next record to consume, not the last processed record's offset.
    pub offset: i64,
    /// `None` and an empty string are distinct stored values.
    pub metadata: Option<String>,
}

impl OffsetAndMetadata {
    /// Creates an offset without application metadata.
    pub fn new(offset: i64) -> Self {
        Self {
            offset,
            metadata: None,
        }
    }
}

/// Result for a single bucket. A successful RPC may contain failed buckets.
#[derive(Debug)]
pub enum OffsetCommitOutcome {
    /// The server acknowledged persistence to all in-sync replicas.
    Committed,
    /// The server rejected this bucket before writing it.
    Rejected(ApiError),
    /// The write may have taken effect. Do not blindly retry an older offset.
    Unknown(ApiError),
}

/// Per-bucket commit outcomes; contains exactly the requested buckets.
pub type OffsetCommitResult = HashMap<TableBucket, OffsetCommitOutcome>;

type CommitResult = std::result::Result<OffsetCommitResult, OffsetCommitError>;
type CommitCallback = Box<dyn FnOnce(CommitResult) + Send>;

#[derive(Debug)]
struct PendingCommit(tokio::sync::oneshot::Receiver<CommitResult>);

impl Future for PendingCommit {
    type Output = std::result::Result<OffsetCommitResult, OffsetCommitError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(ready!(Pin::new(&mut self.0).poll(cx)).map_err(|error| {
            OffsetCommitError::Unknown(Error::UnexpectedError {
                message: "Offset commit task failed".into(),
                source: Some(Box::new(error)),
            })
        })?)
    }
}

/// Failure to commit all requested offsets.
#[derive(Debug, thiserror::Error)]
pub enum OffsetCommitError {
    /// At least one bucket was rejected or has an unknown outcome. Includes successful buckets.
    #[error("Not all consumer offsets were committed: {0:?}")]
    BucketFailures(OffsetCommitResult),
    /// No write was dispatched, or the server explicitly rejected the request.
    #[error("Offset commit rejected: {0}")]
    Rejected(#[source] Error),
    /// The request may have been applied. A late write can cause replay on recovery.
    #[error("Offset commit outcome unknown: {0}")]
    Unknown(#[source] Error),
    /// A late write could undo the requested rewind or replace metadata at the same offset.
    /// Fetching offsets does not fence a late write. Settle the previous writer
    /// before resuming with a new scanner.
    #[error(
        "A late offset commit could overwrite this position or its metadata; settle it before rewinding"
    )]
    NeedsRecovery,
}

pub(crate) fn invalid(message: &str) -> Error {
    Error::IllegalArgument {
        message: message.to_owned(),
    }
}

pub(super) fn offset_timeout(operation: &str) -> Error {
    FlussError::RequestTimeOut
        .to_api_error(Some(format!("Consumer {operation} deadline exceeded")))
        .into()
}

fn routing_error(error: &Error) -> bool {
    error.api_error().is_some_and(is_owner_error)
}

fn is_owner_error(error: FlussError) -> bool {
    matches!(
        error,
        FlussError::ConsumerGroupOwnerLoading
            | FlussError::ConsumerGroupOwnerNotAvailable
            | FlussError::NotConsumerGroupOwner
    )
}

fn definite_rejection(error: &Error) -> bool {
    // Only known validation/authentication failures establish that no write occurred.
    // A future, unrecognized error code must not silently clear uncertainty.
    matches!(
        error.api_error(),
        Some(
            FlussError::UnsupportedVersion
                | FlussError::DatabaseNotExist
                | FlussError::TableNotExist
                | FlussError::InvalidTableException
                | FlussError::InvalidDatabaseException
                | FlussError::PartitionNotExists
                | FlussError::TableNotPartitionedException
                | FlussError::PartitionSpecInvalidException
                | FlussError::AuthenticateException
                | FlussError::SecurityDisabledException
                | FlussError::AuthorizationException
                | FlussError::InvalidConsumerGroupId
                | FlussError::ConsumerGroupIdNotFound
                | FlussError::ConsumerOffsetMetadataTooLarge
                | FlussError::InvalidRequest
        )
    ) || matches!(
        error,
        Error::UnsupportedOperation { .. }
            | Error::UnsupportedVersion { .. }
            | Error::IllegalArgument { .. }
    )
}

const MAX_PENDING_COMMITS: usize = 64;

pub(crate) struct ConsumerGroup {
    slots: Arc<tokio::sync::Semaphore>,
    client: ConsumerGroupClient,
    // Held through the response, not just dispatch: the server may reorder concurrent commits.
    late_writes: tokio::sync::Mutex<HashMap<TableBucket, OffsetAndMetadata>>,
    callbacks: Mutex<VecDeque<(PendingCommit, CommitCallback)>>,
    tail: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    pub(crate) delivered: Mutex<HashMap<TableBucket, OffsetAndMetadata>>,
}

impl ConsumerGroup {
    pub(crate) fn new(
        options: ConsumerGroupOptions,
        connections: Arc<RpcClient>,
        metadata: Arc<Metadata>,
    ) -> Self {
        Self {
            slots: Arc::new(tokio::sync::Semaphore::new(MAX_PENDING_COMMITS)),
            client: ConsumerGroupClient::new(options, connections, metadata),
            late_writes: tokio::sync::Mutex::new(HashMap::new()),
            callbacks: Mutex::default(),
            tail: Mutex::new(None),
            delivered: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn request_timeout(&self) -> Duration {
        self.client.options.timeout
    }

    pub(crate) fn enqueue_callback(
        self: &Arc<Self>,
        offsets: HashMap<TableBucket, OffsetAndMetadata>,
        callback: impl FnOnce(CommitResult) + Send + 'static,
    ) -> Result<()> {
        let mut callbacks = self.callbacks.lock();
        callbacks.push_back((self.enqueue(offsets)?, Box::new(callback)));
        Ok(())
    }

    pub(crate) fn invoke_callbacks(&self) {
        loop {
            let (callback, result) = {
                let mut callbacks = self.callbacks.lock();
                let Some((pending, _)) = callbacks.front_mut() else {
                    return;
                };
                let Some(result) = pending.now_or_never() else {
                    return;
                };
                (callbacks.pop_front().unwrap().1, result)
            };
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(result))).is_err()
            {
                log::error!("Consumer offset commit callback panicked");
            }
        }
    }

    pub(crate) async fn commit_sync(
        self: &Arc<Self>,
        offsets: HashMap<TableBucket, OffsetAndMetadata>,
    ) -> CommitResult {
        self.invoke_callbacks();
        let result = self
            .enqueue(offsets)
            .map_err(OffsetCommitError::Rejected)?
            .await;
        self.invoke_callbacks();
        result
    }

    pub(crate) async fn await_pending_commits(&self) -> Result<()> {
        let drain = self.slots.acquire_many(MAX_PENDING_COMMITS as u32);
        tokio::pin!(drain);
        let expired = tokio::time::timeout(self.client.options.timeout, &mut drain)
            .await
            .is_err();
        if expired {
            // All admitted deadlines have passed. Let the workers publish their actual
            // outcomes before delivering callbacks; this does not start another RPC budget.
            let _ = drain.await;
        }
        self.invoke_callbacks();
        if expired {
            Err(offset_timeout("offset commit"))
        } else {
            Ok(())
        }
    }

    pub(crate) async fn restore_positions(
        &self,
        buckets: &[TableBucket],
    ) -> Result<HashMap<TableBucket, i64>> {
        let mut positions = HashMap::with_capacity(buckets.len());
        let mut missing = Vec::new();
        for (bucket, saved) in self.client.fetch(buckets).await? {
            let offset = match (saved, self.client.options.auto_offset_reset) {
                (Some(saved), _) => saved.offset,
                (None, ConsumerOffsetReset::Earliest) => crate::client::EARLIEST_OFFSET,
                (None, ConsumerOffsetReset::Latest) => crate::client::LATEST_OFFSET,
                (None, ConsumerOffsetReset::None) => {
                    missing.push(bucket);
                    continue;
                }
            };
            positions.insert(bucket, offset);
        }
        if !missing.is_empty() {
            missing.sort_unstable_by_key(|b| (b.table_id(), b.partition_id(), b.bucket_id()));
            return Err(invalid(&format!(
                "No committed offset for group {} and buckets {missing:?}",
                self.client.options.group_id
            )));
        }
        Ok(positions)
    }

    fn enqueue(
        self: &Arc<Self>,
        offsets: HashMap<TableBucket, OffsetAndMetadata>,
    ) -> Result<PendingCommit> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| invalid("Consumer offset commits require a Tokio runtime"))?;
        let slot = self.slots.clone().try_acquire_owned().map_err(|_| Error::BufferExhausted {
            message: format!("All {MAX_PENDING_COMMITS} consumer commit slots are occupied; wait for a pending commit before retrying"),
        })?;
        let (done, next) = tokio::sync::oneshot::channel();
        let deadline = tokio::time::Instant::now() + self.client.options.timeout;
        let previous = self.tail.lock().replace(next);
        let group = self.clone();
        let (reply, response) = tokio::sync::oneshot::channel();
        runtime.spawn(async move {
            if let Some(mut previous) = previous {
                if tokio::time::timeout_at(deadline, &mut previous)
                    .await
                    .is_err()
                {
                    let _ = reply.send(Err(OffsetCommitError::Rejected(offset_timeout(
                        "offset commit",
                    ))));
                    drop(slot);
                    // Keep the chain intact for later submissions even after reporting this timeout.
                    let _ = previous.await;
                    return;
                }
            }
            let result = if tokio::time::Instant::now() >= deadline {
                Err(OffsetCommitError::Rejected(offset_timeout("offset commit")))
            } else {
                group.commit(offsets, deadline).await
            };
            let _ = reply.send(result);
            drop(slot);
            let _ = done.send(());
        });
        Ok(PendingCommit(response))
    }

    async fn commit(
        &self,
        offsets: HashMap<TableBucket, OffsetAndMetadata>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<OffsetCommitResult, OffsetCommitError> {
        if offsets.is_empty() {
            return Ok(HashMap::new());
        }
        let mut request = self
            .client
            .commit_request(&offsets)
            .map_err(OffsetCommitError::Rejected)?;
        let mut late = self.late_writes.lock().await;
        if offsets.iter().any(|(bucket, next)| {
            late.get(bucket).is_some_and(|old| {
                next.offset < old.offset
                    || (next.offset == old.offset && next.metadata != old.metadata)
            })
        }) {
            return Err(OffsetCommitError::NeedsRecovery);
        }
        let mut attempt = CommitAttempt {
            offsets,
            late: &mut late,
            started: false,
        };
        let mut outcomes = HashMap::new();
        let mut lost_reply = false;
        let result = tokio::time::timeout_at(deadline, async {
            loop {
                let owner = self.client.owner().await?;
                let response = match self.client.connections.get_connection(&owner).await {
                    Ok(connection) => {
                        connection
                            .request_with_send_status(
                                message::CommitConsumerOffsetsRequest {
                                    inner_request: request.clone(),
                                },
                                &mut attempt.started,
                                Some(deadline),
                            )
                            .await
                    }
                    Err(error) => Err(RequestFailure::NotSent(error)),
                };
                let mut rediscover = true;
                match response {
                    Ok(response) => {
                        let results = decode_commit(response, &attempt.offsets)?;
                        attempt.started = false;
                        rediscover = false;
                        for (bucket, mut outcome) in results {
                            let retry = match &outcome {
                                OffsetCommitOutcome::Unknown(e)
                                    if is_owner_error(FlussError::for_code(e.code)) =>
                                {
                                    rediscover = true;
                                    true
                                }
                                OffsetCommitOutcome::Rejected(e) => e.is_retriable(),
                                _ => false,
                            };
                            // A rejection only describes this attempt. An earlier reply may have
                            // been lost, or leadership may have changed after the local append.
                            if let OffsetCommitOutcome::Rejected(e) = &outcome {
                                if lost_reply
                                    || matches!(
                                        outcomes.get(&bucket),
                                        Some(OffsetCommitOutcome::Unknown(_))
                                    )
                                {
                                    outcome = OffsetCommitOutcome::Unknown(e.clone());
                                }
                            }
                            if !retry {
                                if matches!(outcome, OffsetCommitOutcome::Unknown(_)) {
                                    attempt.remember(&bucket);
                                }
                                attempt.offsets.remove(&bucket);
                            }
                            outcomes.insert(bucket, outcome);
                        }
                        if attempt.offsets.is_empty() {
                            return Ok(());
                        }
                        request = self.client.commit_request(&attempt.offsets)?;
                    }
                    Err(RequestFailure::NotSent(error)) => {
                        attempt.started = false;
                        if !error.is_retriable() {
                            return Err(error);
                        }
                    }
                    Err(RequestFailure::MaybeSent(error)) if routing_error(&error) => {
                        attempt.started = false;
                    }
                    Err(RequestFailure::MaybeSent(error)) if definite_rejection(&error) => {
                        attempt.started = false;
                        return Err(error);
                    }
                    Err(RequestFailure::MaybeSent(Error::RpcError { source, .. }))
                        if source.is_transport_failure() =>
                    {
                        // A successful replay cannot rule out a late copy of the first attempt.
                        if !lost_reply {
                            attempt.remember_all();
                        }
                        attempt.started = false;
                        lost_reply = true;
                    }
                    Err(RequestFailure::MaybeSent(error)) => return Err(error),
                }
                if rediscover {
                    self.client.invalidate_owner();
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        let timed_out = result.is_err();
        let result = result.unwrap_or_else(|_| {
            self.client.invalidate_owner();
            Err(offset_timeout("offset commit"))
        });
        if let Err(error) = result {
            let uncertain = attempt.started || lost_reply;
            if uncertain {
                self.client.invalidate_owner();
            }
            if outcomes.is_empty() {
                return Err(if uncertain {
                    OffsetCommitError::Unknown(error)
                } else {
                    OffsetCommitError::Rejected(error)
                });
            }
            // A retry failed at request level. Keep the outcomes already returned for other buckets.
            let cause = match error {
                Error::FlussAPIError { api_error } => api_error,
                other => FlussError::UnknownServerError.to_api_error(Some(other.to_string())),
            };
            for (bucket, offset) in &attempt.offsets {
                let prior_unknown =
                    matches!(outcomes.get(bucket), Some(OffsetCommitOutcome::Unknown(_)));
                if uncertain || prior_unknown {
                    attempt.late.insert(bucket.clone(), offset.clone());
                }
                // Between attempts the last bucket response is more useful than a local timeout.
                if timed_out && !uncertain {
                    continue;
                }
                let outcome = if uncertain || prior_unknown {
                    OffsetCommitOutcome::Unknown(cause.clone())
                } else {
                    OffsetCommitOutcome::Rejected(cause.clone())
                };
                outcomes.insert(bucket.clone(), outcome);
            }
        }
        all_committed(outcomes)
    }
}

fn all_committed(
    outcomes: OffsetCommitResult,
) -> std::result::Result<OffsetCommitResult, OffsetCommitError> {
    if outcomes
        .values()
        .all(|v| matches!(v, OffsetCommitOutcome::Committed))
    {
        Ok(outcomes)
    } else {
        Err(OffsetCommitError::BucketFailures(outcomes))
    }
}

pub(crate) struct ConsumerGroupClient {
    options: ConsumerGroupOptions,
    connections: Arc<RpcClient>,
    metadata: Arc<Metadata>,
    owner: Mutex<Option<ServerNode>>,
}

impl ConsumerGroupClient {
    pub(crate) fn new(
        options: ConsumerGroupOptions,
        connections: Arc<RpcClient>,
        metadata: Arc<Metadata>,
    ) -> Self {
        Self {
            options,
            connections,
            metadata,
            owner: Mutex::new(None),
        }
    }

    async fn owner(&self) -> Result<ServerNode> {
        if let Some(owner) = self.owner.lock().clone() {
            return Ok(owner);
        }
        loop {
            let node = self
                .metadata
                .get_cluster()
                .get_one_available_server()
                .cloned();
            if let Some(node) = node {
                let response = async {
                    self.connections
                        .get_connection(&node)
                        .await?
                        .request(message::FindConsumerGroupOwnerRequest {
                            inner_request: proto::FindConsumerGroupOwnerRequest {
                                group_id: self.options.group_id.clone(),
                            },
                        })
                        .await
                }
                .await;
                match response {
                    Ok(response) => {
                        let pb = response.owner;
                        if pb.host.is_empty() || !(1..=65535).contains(&pb.port) {
                            return Err(invalid("Invalid consumer group owner endpoint"));
                        }
                        let owner = ServerNode::new(
                            pb.node_id,
                            pb.host,
                            pb.port as u32,
                            ServerType::TabletServer,
                        );
                        *self.owner.lock() = Some(owner.clone());
                        return Ok(owner);
                    }
                    Err(error) if error.is_retriable() || routing_error(&error) => {}
                    Err(error) => return Err(error),
                }
            }
            match self
                .metadata
                .refresh_server_nodes(Some(GatewayTarget::TabletServer))
                .await
            {
                Err(error) if !error.is_retriable() => return Err(error),
                _ => {}
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn invalidate_owner(&self) {
        *self.owner.lock() = None;
    }

    pub(crate) async fn fetch(
        &self,
        buckets: &[TableBucket],
    ) -> Result<HashMap<TableBucket, Option<OffsetAndMetadata>>> {
        if buckets.is_empty() {
            return Ok(HashMap::new());
        }
        self.fetch_offsets(buckets, false).await
    }

    pub(crate) async fn fetch_all(
        &self,
    ) -> Result<HashMap<TableBucket, Option<OffsetAndMetadata>>> {
        self.fetch_offsets(&[], true).await
    }

    async fn fetch_offsets(
        &self,
        buckets: &[TableBucket],
        all: bool,
    ) -> Result<HashMap<TableBucket, Option<OffsetAndMetadata>>> {
        let mut requested: HashMap<i64, Vec<proto::PbGetConsumerOffsetsRequestBucket>> =
            HashMap::new();
        let expected: HashSet<_> = buckets.iter().cloned().collect();
        if expected.len() != buckets.len() {
            return Err(invalid("Duplicate requested consumer offset bucket"));
        }
        for bucket in buckets {
            validate_bucket(bucket)?;
            requested.entry(bucket.table_id()).or_default().push(
                proto::PbGetConsumerOffsetsRequestBucket {
                    partition_id: bucket.partition_id(),
                    bucket_id: bucket.bucket_id(),
                },
            );
        }
        let request = proto::GetConsumerOffsetsRequest {
            group_id: self.options.group_id.clone(),
            all_offsets: Some(all),
            tables: requested
                .into_iter()
                .map(
                    |(table_id, buckets)| proto::PbGetConsumerOffsetsRequestTable {
                        table_id,
                        buckets,
                    },
                )
                .collect(),
        };
        tokio::time::timeout(self.options.timeout, async {
            loop {
                let owner = self.owner().await?;
                let response = async {
                    self.connections
                        .get_connection(&owner)
                        .await?
                        .request(message::GetConsumerOffsetsRequest {
                            inner_request: request.clone(),
                        })
                        .await
                }
                .await;
                match response.and_then(|response| {
                    decode_fetch(response, if all { None } else { Some(&expected) })
                }) {
                    Err(error) if error.is_retriable() || routing_error(&error) => {
                        self.invalidate_owner();
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    result => return result,
                }
            }
        })
        .await
        .map_err(|_| {
            self.invalidate_owner();
            offset_timeout("offset fetch")
        })?
    }

    fn commit_request(
        &self,
        offsets: &HashMap<TableBucket, OffsetAndMetadata>,
    ) -> Result<proto::CommitConsumerOffsetsRequest> {
        let mut requested: HashMap<i64, Vec<proto::PbCommitConsumerOffsetsRequestBucket>> =
            HashMap::new();
        for (bucket, value) in offsets {
            validate_bucket(bucket)?;
            if value.offset < 0 {
                return Err(invalid("Committed offset must be nonnegative"));
            }
            requested.entry(bucket.table_id()).or_default().push(
                proto::PbCommitConsumerOffsetsRequestBucket {
                    partition_id: bucket.partition_id(),
                    bucket_id: bucket.bucket_id(),
                    offset: value.offset,
                    metadata: value.metadata.clone(),
                },
            );
        }
        Ok(proto::CommitConsumerOffsetsRequest {
            group_id: self.options.group_id.clone(),
            tables: requested
                .into_iter()
                .map(
                    |(table_id, buckets)| proto::PbCommitConsumerOffsetsRequestTable {
                        table_id,
                        buckets,
                    },
                )
                .collect(),
        })
    }

    pub(crate) async fn alter_offsets(
        &self,
        offsets: HashMap<TableBucket, OffsetAndMetadata>,
    ) -> std::result::Result<OffsetCommitResult, OffsetCommitError> {
        if offsets.is_empty() {
            return Ok(HashMap::new());
        }
        let request = self
            .commit_request(&offsets)
            .map_err(OffsetCommitError::Rejected)?;
        let response = self
            .mutate(|| message::CommitConsumerOffsetsRequest {
                inner_request: request.clone(),
            })
            .await?;
        all_committed(decode_commit(response, &offsets).map_err(OffsetCommitError::Unknown)?)
    }
}

// Retain only the highest potentially late position per affected bucket. A later ACK
// is not a fence. Dropping a request after its socket write began is ambiguous too.
struct CommitAttempt<'a> {
    offsets: HashMap<TableBucket, OffsetAndMetadata>,
    late: &'a mut HashMap<TableBucket, OffsetAndMetadata>,
    started: bool,
}

impl CommitAttempt<'_> {
    fn remember(&mut self, bucket: &TableBucket) {
        self.late
            .insert(bucket.clone(), self.offsets[bucket].clone());
    }

    fn remember_all(&mut self) {
        self.late
            .extend(self.offsets.iter().map(|(b, v)| (b.clone(), v.clone())));
    }
}

impl Drop for CommitAttempt<'_> {
    fn drop(&mut self) {
        if self.started {
            self.remember_all();
        }
    }
}

fn validate_bucket(bucket: &TableBucket) -> Result<()> {
    if bucket.bucket_id() < 0 || bucket.partition_id().is_some_and(|id| id < 0) {
        return Err(invalid(
            "Bucket and explicit partition IDs must be nonnegative; omit partition ID for nonpartitioned tables",
        ));
    }
    Ok(())
}

fn decode_fetch(
    response: proto::GetConsumerOffsetsResponse,
    expected: Option<&HashSet<TableBucket>>,
) -> Result<HashMap<TableBucket, Option<OffsetAndMetadata>>> {
    let mut result = HashMap::new();
    for table in response.tables {
        for bucket in table.buckets {
            let key = TableBucket::new_with_partition(
                table.table_id,
                bucket.partition_id,
                bucket.bucket_id,
            );
            if expected.is_some_and(|keys| !keys.contains(&key)) || result.contains_key(&key) {
                return Err(invalid(
                    "Unexpected or duplicate consumer offset response bucket",
                ));
            }
            if let Some(code) = bucket.error_code.filter(|code| *code != 0) {
                return Err(Error::FlussAPIError {
                    api_error: ApiError::from_code(code, bucket.error_message),
                });
            }
            if bucket.offset.is_some_and(|offset| offset < 0) {
                return Err(invalid("Negative committed offset in server response"));
            }
            result.insert(
                key,
                bucket.offset.map(|offset| OffsetAndMetadata {
                    offset,
                    metadata: bucket.metadata,
                }),
            );
        }
    }
    if expected.is_some_and(|keys| result.len() != keys.len()) {
        return Err(invalid("Missing consumer offset response bucket"));
    }
    Ok(result)
}

fn rejected_before_append(code: i32) -> bool {
    matches!(
        FlussError::for_code(code),
        FlussError::ConsumerOffsetMetadataTooLarge
            | FlussError::NotEnoughReplicasException
            | FlussError::DiskWriteLocked
            | FlussError::StorageBackpressureException
    )
}

fn decode_commit(
    response: proto::CommitConsumerOffsetsResponse,
    expected: &HashMap<TableBucket, OffsetAndMetadata>,
) -> Result<OffsetCommitResult> {
    let mut result = HashMap::new();
    for table in response.tables {
        for bucket in table.buckets {
            let key = TableBucket::new_with_partition(
                table.table_id,
                bucket.partition_id,
                bucket.bucket_id,
            );
            if !expected.contains_key(&key) || result.contains_key(&key) {
                return Err(invalid(
                    "Unexpected or duplicate consumer commit response bucket",
                ));
            }
            let outcome = match bucket.error_code.filter(|code| *code != 0) {
                None => OffsetCommitOutcome::Committed,
                Some(code) => {
                    let error = ApiError::from_code(code, bucket.error_message);
                    // These gates reject the batch before append; replication and storage
                    // errors from later stages do not establish that the offset was not written.
                    if rejected_before_append(code) {
                        OffsetCommitOutcome::Rejected(error)
                    } else {
                        OffsetCommitOutcome::Unknown(error)
                    }
                }
            };
            result.insert(key, outcome);
        }
    }
    if result.len() != expected.len() {
        return Err(invalid("Missing consumer commit response bucket"));
    }
    Ok(result)
}

/// Outcomes for all requested buckets or groups, including successfully deleted items.
pub type DeleteConsumerResult<K> = HashMap<K, std::result::Result<(), OffsetCommitError>>;

/// A request failure or the individual outcomes of a partially successful deletion.
#[derive(Debug, thiserror::Error)]
pub enum DeleteConsumerError<K: std::fmt::Debug> {
    /// The request failed before individual results could be obtained.
    #[error(transparent)]
    Request(#[from] OffsetCommitError),
    /// At least one item was rejected or has an unknown outcome. Includes successful items.
    #[error("Not all consumer items were deleted: {0:?}")]
    ItemFailures(DeleteConsumerResult<K>),
}

pub(super) fn all_deleted<K: std::fmt::Debug>(
    outcomes: DeleteConsumerResult<K>,
) -> std::result::Result<DeleteConsumerResult<K>, DeleteConsumerError<K>> {
    if outcomes.values().all(std::result::Result::is_ok) {
        Ok(outcomes)
    } else {
        Err(DeleteConsumerError::ItemFailures(outcomes))
    }
}

impl ConsumerGroupClient {
    // A mutation can be repeated only with proof that the previous attempt did not write.
    async fn mutate<R>(
        &self,
        make_request: impl Fn() -> R,
    ) -> std::result::Result<R::ResponseBody, OffsetCommitError>
    where
        R: message::RequestBody + Send + message::WriteType<Vec<u8>>,
        R::ResponseBody: message::ReadType<std::io::Cursor<Vec<u8>>>,
    {
        let deadline = tokio::time::Instant::now() + self.options.timeout;
        let mut sent = false;
        let operation = tokio::time::timeout_at(deadline, async {
            loop {
                let owner = self.owner().await.map_err(OffsetCommitError::Rejected)?;
                let connection = match self.connections.get_connection(&owner).await {
                    Ok(connection) => connection,
                    Err(error) if error.is_retriable() => {
                        self.invalidate_owner();
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(error) => return Err(OffsetCommitError::Rejected(error)),
                };
                match connection
                    .request_with_send_status(make_request(), &mut sent, Some(deadline))
                    .await
                {
                    Ok(response) => return Ok(response),
                    Err(RequestFailure::NotSent(error)) => {
                        sent = false;
                        if !error.is_retriable() {
                            return Err(OffsetCommitError::Rejected(error));
                        }
                    }
                    Err(RequestFailure::MaybeSent(error)) if routing_error(&error) => {
                        sent = false;
                    }
                    Err(RequestFailure::MaybeSent(error)) if definite_rejection(&error) => {
                        return Err(OffsetCommitError::Rejected(error));
                    }
                    Err(RequestFailure::MaybeSent(error)) => {
                        return Err(OffsetCommitError::Unknown(error));
                    }
                }
                self.invalidate_owner();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        operation.unwrap_or_else(|_| {
            Err(if sent {
                OffsetCommitError::Unknown(offset_timeout("offset mutation"))
            } else {
                OffsetCommitError::Rejected(offset_timeout("offset mutation"))
            })
        })
    }

    pub(crate) async fn delete_offsets(
        &self,
        buckets: &[TableBucket],
    ) -> std::result::Result<DeleteConsumerResult<TableBucket>, DeleteConsumerError<TableBucket>>
    {
        if buckets.is_empty() {
            return Ok(HashMap::new());
        }
        let mut tables: HashMap<i64, Vec<proto::PbDeleteConsumerOffsetsRequestBucket>> =
            HashMap::new();
        let expected: HashSet<_> = buckets.iter().cloned().collect();
        if expected.len() != buckets.len() {
            return Err(
                OffsetCommitError::Rejected(invalid("Duplicate consumer offset bucket")).into(),
            );
        }
        for bucket in buckets {
            validate_bucket(bucket).map_err(OffsetCommitError::Rejected)?;
            tables.entry(bucket.table_id()).or_default().push(
                proto::PbDeleteConsumerOffsetsRequestBucket {
                    partition_id: bucket.partition_id(),
                    bucket_id: bucket.bucket_id(),
                },
            );
        }
        let request = proto::DeleteConsumerOffsetsRequest {
            group_id: self.options.group_id.clone(),
            tables: tables
                .into_iter()
                .map(
                    |(table_id, buckets)| proto::PbDeleteConsumerOffsetsRequestTable {
                        table_id,
                        buckets,
                    },
                )
                .collect(),
        };
        let response = self
            .mutate(|| message::DeleteConsumerOffsetsRequest {
                inner_request: request.clone(),
            })
            .await?;
        let mut result = HashMap::new();
        for table in response.tables {
            for bucket in table.buckets {
                let key = TableBucket::new_with_partition(
                    table.table_id,
                    bucket.partition_id,
                    bucket.bucket_id,
                );
                if !expected.contains(&key) || result.contains_key(&key) {
                    return Err(OffsetCommitError::Unknown(invalid(
                        "Unexpected or duplicate delete response bucket",
                    ))
                    .into());
                }
                result.insert(
                    key,
                    deletion_result(bucket.error_code, bucket.error_message),
                );
            }
        }
        if result.len() != expected.len() {
            return Err(
                OffsetCommitError::Unknown(invalid("Missing delete response bucket")).into(),
            );
        }
        all_deleted(result)
    }

    pub(crate) async fn delete_group(&self) -> std::result::Result<(), OffsetCommitError> {
        let response = self
            .mutate(|| message::DeleteConsumerGroupsRequest {
                inner_request: proto::DeleteConsumerGroupsRequest {
                    groups: vec![self.options.group_id.clone()],
                },
            })
            .await?;
        if response.groups.len() != 1 || response.groups[0].group_id != self.options.group_id {
            return Err(OffsetCommitError::Unknown(invalid(
                "Invalid delete group response",
            )));
        }
        let group = response.groups.into_iter().next().unwrap();
        deletion_result(group.error_code, group.error_message)
    }
}

fn deletion_result(
    code: Option<i32>,
    message: Option<String>,
) -> std::result::Result<(), OffsetCommitError> {
    match code.filter(|code| *code != 0) {
        None => Ok(()),
        Some(code) => {
            let error = Error::FlussAPIError {
                api_error: ApiError::from_code(code, message),
            };
            Err(
                if rejected_before_append(code) || definite_rejection(&error) {
                    OffsetCommitError::Rejected(error)
                } else {
                    OffsetCommitError::Unknown(error)
                },
            )
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
