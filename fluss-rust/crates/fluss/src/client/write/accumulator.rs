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

use crate::client::broadcast;
use crate::client::write::IdempotenceManager;
use crate::client::write::batch::WriteBatch::{ArrowLog, Kv};
use crate::client::write::batch::{ArrowLogWriteBatch, KvWriteBatch, WriteBatch};
use crate::client::write::dynamic_batch_size::DynamicWriteBatchSizeEstimator;
use crate::client::{LogWriteRecord, Record, ResultHandle, WriteRecord};
use crate::cluster::{BucketLocation, Cluster, ServerNode};
use crate::compression::ArrowCompressionRatioEstimator;
use crate::config::Config;
use crate::error::{Error, FlussError, Result};
use crate::metadata::{
    PhysicalTablePath, ResolvedPartitionSpec, TableBucket, TableInfo, TableOrPartition, TablePath,
};
use crate::record::ArrowBatchConfig;
use crate::util::current_time_ms;
use crate::{BucketId, PartitionId, TableId};
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::DerefMut;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Byte-counting semaphore that blocks producers when total buffered memory
/// exceeds the configured limit. Matches Java's `LazyMemorySegmentPool` behavior.
///
/// TODO: Replace `notify_all()` with per-waiter FIFO signaling (Java uses per-request
/// Condition objects in a Deque) to avoid thundering herd under high contention.
///
/// TODO: Track actual batch memory usage instead of reserving a fixed `writer_batch_size`
/// per batch. This over-counts when batches don't fill completely, reducing effective
/// throughput. Requires tighter coupling with batch internals.
pub(crate) struct MemoryLimiter {
    state: Mutex<usize>,
    cond: Condvar,
    max_memory: usize,
    wait_timeout: Duration,
    closed: AtomicBool,
    waiting_count: AtomicUsize,
}

impl MemoryLimiter {
    pub fn new(max_memory: usize, wait_timeout: Duration) -> Self {
        Self {
            state: Mutex::new(0),
            cond: Condvar::new(),
            max_memory,
            wait_timeout,
            closed: AtomicBool::new(false),
            waiting_count: AtomicUsize::new(0),
        }
    }

    /// Try to acquire `size` bytes. Blocks until memory is available,
    /// the timeout expires, or the limiter is closed.
    /// Returns a `MemoryPermit` on success.
    #[cfg(test)]
    pub fn acquire(self: &Arc<Self>, size: usize) -> Result<MemoryPermit> {
        self.acquire_within(size, None)
    }

    /// Like [`acquire`], but bounds the wait by `deadline` when provided instead of
    /// the limiter's configured `wait_timeout`. A deadline already in the past makes
    /// this non-blocking (fail fast if memory is unavailable), which callers use to
    /// share the buffer wait budget with callback admission, not bound the whole API call.
    pub fn acquire_within(
        self: &Arc<Self>,
        size: usize,
        deadline: Option<Instant>,
    ) -> Result<MemoryPermit> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::WriterClosed {
                message: "Memory limiter is closed".to_string(),
            });
        }

        if size > self.max_memory {
            return Err(Error::IllegalArgument {
                message: format!(
                    "Batch size {} exceeds total buffer memory limit {}",
                    size, self.max_memory
                ),
            });
        }

        let mut used = self.state.lock();
        let deadline = deadline.unwrap_or_else(|| Instant::now() + self.wait_timeout);
        while *used + size > self.max_memory {
            self.waiting_count.fetch_add(1, Ordering::Relaxed);
            let result = self.cond.wait_until(&mut used, deadline);
            self.waiting_count.fetch_sub(1, Ordering::Relaxed);

            if self.closed.load(Ordering::Acquire) {
                return Err(Error::WriterClosed {
                    message: "Memory limiter is closed".to_string(),
                });
            }
            if result.timed_out() && *used + size > self.max_memory {
                return Err(Error::BufferExhausted {
                    message: format!(
                        "Failed to allocate {} bytes for write batch within the buffer wait budget. \
                         {} of {} bytes in use, {} threads waiting",
                        size,
                        *used,
                        self.max_memory,
                        self.waiting_count.load(Ordering::Relaxed),
                    ),
                });
            }
        }

        *used += size;
        Ok(MemoryPermit {
            limiter: Arc::clone(self),
            size,
        })
    }

    fn release(&self, size: usize) {
        let mut used = self.state.lock();
        *used = used.saturating_sub(size);
        self.cond.notify_all();
    }

    /// Returns true if any producers are currently blocked waiting for memory.
    /// Used by `ready()` to mark all batches as immediately sendable when
    /// memory is exhausted (matching Java's `exhausted` flag).
    pub fn has_waiters(&self) -> bool {
        self.waiting_count.load(Ordering::Relaxed) > 0
    }

    /// Total buffer memory in bytes (constant)
    pub(crate) fn total_bytes(&self) -> usize {
        self.max_memory
    }

    /// Currently-available buffer memory in bytes
    pub(crate) fn available_bytes(&self) -> usize {
        self.max_memory.saturating_sub(*self.state.lock())
    }

    /// Number of producer threads currently blocked waiting for buffer memory.
    pub(crate) fn waiting_threads(&self) -> usize {
        self.waiting_count.load(Ordering::Relaxed)
    }

    /// Mark the limiter as closed and wake all blocked producers.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.cond.notify_all();
    }
}

/// RAII guard that releases memory back to the `MemoryLimiter` on drop.
pub(crate) struct MemoryPermit {
    limiter: Arc<MemoryLimiter>,
    size: usize,
}

impl std::fmt::Debug for MemoryPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryPermit")
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl Drop for MemoryPermit {
    fn drop(&mut self) {
        if self.size > 0 {
            self.limiter.release(self.size);
        }
    }
}

// Type alias to simplify complex nested types
type BucketBatches = Vec<(BucketId, Arc<Mutex<VecDeque<WriteBatch>>>)>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum DequeuedBatchAbortPolicy {
    /// Aborting a sequenced batch for a dropped/recreated table instance blocks
    /// future writer ID recovery (matching Java `RecordAccumulator.abortBatch`).
    BlockWriterIdRecovery,
    /// Aborting a retried batch targeting a recreated partition only releases the
    /// old partition's in-flight slot; no RPC was sent to the new partition.
    PreserveWriterIdRecovery,
}

#[allow(dead_code)]
pub struct RecordAccumulator {
    config: Config,
    write_batches: DashMap<Arc<PhysicalTablePath>, BucketAndWriteBatches>,
    // batch_id -> (complete callback, memory permit)
    incomplete_batches: RwLock<HashMap<i64, (ResultHandle, MemoryPermit)>>,
    batch_timeout_ms: i64,
    closed: AtomicBool,
    flushes_in_progress: AtomicI32,
    appends_in_progress: i32,
    nodes_drain_index: Mutex<HashMap<i32, usize>>,
    batch_id: AtomicI64,
    idempotence_manager: Arc<IdempotenceManager>,
    memory_limiter: Arc<MemoryLimiter>,
    /// Wakes the sender task when new batches are created or existing batches
    /// become full, so the sender can drain them immediately instead of waiting
    /// for its next poll cycle. This is the Rust equivalent of Java's
    /// `Sender.wakeup()` / Kafka's `RecordAccumulator.wakeup()`.
    sender_wakeup: Notify,
    /// Per-bucket backpressure throttle expiry timestamps in milliseconds.
    throttle_expiry_ms: DashMap<TableBucket, i64>,
    max_throttle_ms: i64,
    /// Per-bucket retry backoff expiry timestamps in milliseconds. Kept separate
    /// from `throttle_expiry_ms` so that a short retry backoff can never shorten a
    /// server-driven backpressure throttle, nor the other way round.
    retry_backoff_expiry_ms: DashMap<TableBucket, i64>,
    /// Fatal writer error recorded by the sender when idempotent recovery can no
    /// longer guarantee ordering or exactly-once delivery.
    fatal_error: OnceLock<broadcast::Error>,
}

impl RecordAccumulator {
    pub fn new(config: Config, idempotence_manager: Arc<IdempotenceManager>) -> Self {
        let batch_timeout_ms = config.writer_batch_timeout_ms;
        let max_throttle_ms = config
            .writer_kv_backpressure_max_throttle_ms
            .min(i64::MAX as u64) as i64;
        let memory_limiter = Arc::new(MemoryLimiter::new(
            config.writer_buffer_memory_size,
            Duration::from_millis(config.writer_buffer_wait_timeout_ms),
        ));
        RecordAccumulator {
            config,
            write_batches: Default::default(),
            incomplete_batches: Default::default(),
            batch_timeout_ms,
            closed: Default::default(),
            flushes_in_progress: Default::default(),
            appends_in_progress: Default::default(),
            nodes_drain_index: Default::default(),
            batch_id: Default::default(),
            idempotence_manager,
            memory_limiter,
            sender_wakeup: Notify::new(),
            throttle_expiry_ms: Default::default(),
            max_throttle_ms,
            retry_backoff_expiry_ms: Default::default(),
            fatal_error: OnceLock::new(),
        }
    }

    pub(crate) fn record_fatal_error(&self, error: broadcast::Error) -> bool {
        if self.fatal_error.set(error).is_ok() {
            // Publish the cause before closing appends and waking blocked producers.
            self.closed.store(true, Ordering::Release);
            self.memory_limiter.close();
            self.wakeup_sender();
            true
        } else {
            false
        }
    }

    pub(crate) fn fatal_error(&self) -> Option<broadcast::Error> {
        self.fatal_error.get().cloned()
    }

    pub(crate) fn fatal_closed_error(&self) -> Option<Error> {
        self.fatal_error.get().map(|fatal| Error::WriterClosed {
            message: format!(
                "An earlier failure closed the writer ({fatal}), so this write was not sent"
            ),
        })
    }

    pub(crate) fn has_fatal_error(&self) -> bool {
        self.fatal_error.get().is_some()
    }

    /// Total writer buffer memory in bytes (constant).
    pub(crate) fn buffer_total_bytes(&self) -> usize {
        self.memory_limiter.total_bytes()
    }

    /// Currently-available writer buffer memory in bytes.
    pub(crate) fn buffer_available_bytes(&self) -> usize {
        self.memory_limiter.available_bytes()
    }

    /// Number of producer threads blocked waiting for buffer memory.
    pub(crate) fn buffer_waiting_threads(&self) -> usize {
        self.memory_limiter.waiting_threads()
    }

    fn try_append(
        &self,
        record: &WriteRecord,
        bucket_count: i32,
        dq: &mut VecDeque<WriteBatch>,
    ) -> Result<Option<RecordAppendResult>> {
        let dq_size = dq.len();
        if let Some(last_batch) = dq.back_mut() {
            // A recreated path shares one queue, so keep table instances apart.
            if last_batch.table_id() != record.table_info.table_id {
                return Ok(None);
            }
            if last_batch.routing_bucket_count() != Some(bucket_count) {
                return Ok(None);
            }
            return if let Some(result_handle) = last_batch.try_append(record)? {
                Ok(Some(RecordAppendResult::new(
                    result_handle,
                    dq_size > 1 || last_batch.is_closed(),
                    false,
                    false,
                )))
            } else {
                Ok(None)
            };
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn append_new_batch(
        &self,
        cluster: &Cluster,
        record: &WriteRecord,
        dq: &mut VecDeque<WriteBatch>,
        permit: MemoryPermit,
        alloc_size: usize,
        bucket_count: i32,
        compression_ratio_estimator: Arc<ArrowCompressionRatioEstimator>,
    ) -> Result<RecordAppendResult> {
        let physical_table_path = &record.physical_table_path;
        let table_path = physical_table_path.get_table_path();
        let table_info = cluster.get_table(table_path)?;
        let arrow_compression_info = table_info.get_table_config().get_arrow_compression_info()?;
        let row_type = &table_info.row_type;

        let schema_id = table_info.schema_id;

        let stats_index_mapping = if table_info
            .get_table_config()
            .get_statistics_columns()
            .is_enabled()
        {
            Some(table_info.get_stats_index_mapping()?.to_vec())
        } else {
            None
        };

        let mut batch: WriteBatch = match record.record() {
            Record::Log(_) => ArrowLog(ArrowLogWriteBatch::new(
                self.batch_id.fetch_add(1, Ordering::Relaxed),
                Arc::clone(physical_table_path),
                record.table_info.table_id,
                ArrowBatchConfig {
                    schema_id,
                    row_type: row_type.clone(),
                    stats_index_mapping,
                    compression: arrow_compression_info,
                    write_limit: alloc_size,
                    compression_ratio_estimator,
                },
                current_time_ms(),
                matches!(&record.record, Record::Log(LogWriteRecord::RecordBatch(_))),
            )?),
            Record::Kv(kv_record) => Kv(KvWriteBatch::new(
                self.batch_id.fetch_add(1, Ordering::Relaxed),
                Arc::clone(physical_table_path),
                record.table_info.table_id,
                schema_id,
                alloc_size,
                record.write_format.to_kv_format()?,
                kv_record.target_columns.clone(),
                current_time_ms(),
            )),
        };

        batch.set_routing_bucket_count(bucket_count);
        let batch_id = batch.batch_id();

        let result_handle = batch
            .try_append(record)?
            .expect("must append to a new batch");

        let batch_is_closed = batch.is_closed();
        dq.push_back(batch);

        self.incomplete_batches
            .write()
            .insert(batch_id, (result_handle.clone(), permit));
        Ok(RecordAppendResult::new(
            result_handle,
            dq.len() > 1 || batch_is_closed,
            true,
            false,
        ))
    }

    /// Returns the bucket count that routes `physical_table_path` for `table_info`'s table,
    /// creating its write context.
    pub fn routing_bucket_count(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        table_info: &TableInfo,
        cluster: &Cluster,
    ) -> Result<i32> {
        if let Some(err) = self.fatal_closed_error() {
            return Err(err);
        }
        let cached = self
            .write_batches
            .get(physical_table_path)
            .map(|context| (context.table_id, context.routing.current()));
        match cached {
            Some((table_id, bucket_count)) if table_info.table_id <= table_id => {
                return Ok(bucket_count);
            }
            Some(_) => {}
            None => {
                let context = self.new_context(physical_table_path, cluster)?;
                self.write_batches
                    .entry(Arc::clone(physical_table_path))
                    .or_insert(context);
            }
        }
        self.adopt_recreated_table(physical_table_path, table_info);
        Ok(self
            .write_batches
            .get(physical_table_path)
            .map(|context| context.routing.current())
            .unwrap_or(table_info.num_buckets))
    }

    /// Moves the write context to a table recreated under the same path before any of its
    /// records is routed with the dropped table's bucket count. Batches of the dropped table
    /// are left for `drain`, which fails them.
    fn adopt_recreated_table(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        table_info: &TableInfo,
    ) {
        let routing = {
            let Some(mut context) = self.write_batches.get_mut(physical_table_path) else {
                return;
            };
            if table_info.table_id <= context.table_id {
                return;
            }
            context.table_id = table_info.table_id;
            context.has_bucket_key = table_info.has_bucket_key();
            Arc::clone(&context.routing)
        };
        if table_info.is_partitioned() {
            // Each partition's own count is resolved by `ready`.
            routing.reprovision(table_info.num_buckets);
        } else {
            // A non-partitioned table's bucket count never changes.
            routing.invalidate();
            self.resolve_routing(
                physical_table_path,
                &routing,
                table_info.num_buckets,
                table_info.table_id,
            );
        }
    }

    fn new_context(
        &self,
        physical_table_path: &PhysicalTablePath,
        cluster: &Cluster,
    ) -> Result<BucketAndWriteBatches> {
        let table_info = cluster.get_table(physical_table_path.get_table_path())?;
        let table_bucket_count = cluster
            .bucket_count(TableOrPartition::Table(table_info.table_id))
            .unwrap_or(table_info.num_buckets);
        if !table_info.is_partitioned() {
            return Ok(BucketAndWriteBatches::new(
                table_info.table_id,
                false,
                None,
                BucketRouting::resolved(table_bucket_count),
                table_info.has_bucket_key(),
                &self.config,
            ));
        }
        // A value containing the separator would name, and create, another partition.
        if let Some(partition_name) = physical_table_path.get_partition_name() {
            ResolvedPartitionSpec::try_from_partition_name(
                Arc::clone(table_info.get_partition_keys()),
                partition_name,
            )?;
        }
        let partition_id = cluster.get_partition_id(physical_table_path);
        let routing = match partition_id
            .and_then(|id| cluster.bucket_count(TableOrPartition::Partition(id)))
        {
            Some(count) => BucketRouting::resolved(count),
            None => BucketRouting::provisional(table_bucket_count),
        };
        Ok(BucketAndWriteBatches::new(
            table_info.table_id,
            true,
            partition_id,
            routing,
            table_info.has_bucket_key(),
            &self.config,
        ))
    }

    /// Appends `record` to `bucket_id`, routed with the table's current bucket count.
    pub fn append(
        &self,
        record: &WriteRecord<'_>,
        bucket_id: BucketId,
        cluster: &Cluster,
        abort_if_batch_full: bool,
    ) -> Result<RecordAppendResult> {
        let bucket_count =
            self.routing_bucket_count(&record.physical_table_path, &record.table_info, cluster)?;
        self.append_with_bucket_count(
            record,
            bucket_id,
            bucket_count,
            cluster,
            abort_if_batch_full,
        )
    }

    /// Sets `routing_changed` and appends nothing when the count is no longer `bucket_count`,
    /// or when `routing_bucket_count` has not created the write context yet.
    pub fn append_with_bucket_count(
        &self,
        record: &WriteRecord<'_>,
        bucket_id: BucketId,
        bucket_count: i32,
        cluster: &Cluster,
        abort_if_batch_full: bool,
    ) -> Result<RecordAppendResult> {
        if let Some(err) = self.fatal_closed_error() {
            return Err(err);
        }
        let physical_table_path = &record.physical_table_path;
        let (dq, routing, compression_ratio_estimator, dynamic_target) = {
            let Some(mut binding) = self.write_batches.get_mut(physical_table_path) else {
                return Ok(RecordAppendResult::routing_changed());
            };
            let bucket_and_batches = binding.value_mut();
            let dq = bucket_and_batches
                .batches
                .entry(bucket_id)
                .or_insert_with(|| Arc::new(Mutex::new(VecDeque::new())))
                .clone();
            let dynamic_target = bucket_and_batches
                .dynamic_batch_size
                .as_ref()
                .map(|est| est.current());
            (
                dq,
                Arc::clone(&bucket_and_batches.routing),
                Arc::clone(&bucket_and_batches.compression_ratio_estimator),
                dynamic_target,
            )
        };

        let mut dq_guard = dq.lock();
        // Recheck under the deque lock so any batch accepted before a fatal error is
        // guaranteed to be observed by `abort_batches` when it locks the same deque.
        if let Some(err) = self.fatal_closed_error() {
            return Err(err);
        }
        // Under the deque lock, so `resolve_routing` sees every batch built with an older count.
        if routing.current() != bucket_count {
            return Ok(RecordAppendResult::routing_changed());
        }
        if let Some(append_result) = self.try_append(record, bucket_count, &mut dq_guard)? {
            return Ok(append_result);
        }

        if abort_if_batch_full {
            return Ok(RecordAppendResult::new_without_result_handle(
                true, false, true,
            ));
        }

        // Drop dq lock before blocking on memory to prevent deadlock:
        // producer holds dq + blocks on memory, while sender needs dq to drain.
        drop(dq_guard);

        let batch_size = dynamic_target.unwrap_or(self.config.writer_batch_size as usize);
        let record_size = record.estimated_record_size();
        let alloc_size = batch_size.max(record_size);
        let permit = match self
            .memory_limiter
            .acquire_within(alloc_size, record.submit_deadline)
        {
            Ok(permit) => permit,
            Err(e) => {
                if let Some(err) = self.fatal_closed_error() {
                    return Err(err);
                }
                return Err(e);
            }
        };

        // Re-acquire dq lock after memory is available
        let mut dq_guard = dq.lock();
        if let Some(err) = self.fatal_closed_error() {
            return Err(err);
        }
        // A producer that obtained a permit just before shutdown must not register a
        // batch after the sender has finished draining this queue.
        if self.is_closed() {
            return Err(Error::WriterClosed {
                message: "Cannot send: writer is closed".to_string(),
            });
        }
        if routing.current() != bucket_count {
            return Ok(RecordAppendResult::routing_changed());
        }
        // Re-try: another thread may have created a batch while we waited
        if let Some(append_result) = self.try_append(record, bucket_count, &mut dq_guard)? {
            return Ok(append_result); // permit drops here, memory released
        }

        self.append_new_batch(
            cluster,
            record,
            &mut dq_guard,
            permit,
            alloc_size,
            bucket_count,
            compression_ratio_estimator,
        )
    }

    pub fn ready(&self, cluster: &Arc<Cluster>) -> Result<ReadyCheckResult> {
        let now = current_time_ms();
        self.throttle_expiry_ms.retain(|_, expiry| *expiry > now);
        self.retry_backoff_expiry_ms
            .retain(|_, expiry| *expiry > now);

        // Snapshot just the Arcs we need, avoiding cloning the entire BucketAndWriteBatches struct
        let entries: Vec<ReadyEntry> = self
            .write_batches
            .iter()
            .map(|entry| {
                let context = entry.value();
                let bucket_batches: Vec<_> = context
                    .batches
                    .iter()
                    .map(|(bucket_id, batch_arc)| (*bucket_id, batch_arc.clone()))
                    .collect();
                ReadyEntry {
                    physical_table_path: Arc::clone(entry.key()),
                    partition_id: context.partition_id,
                    routing: Arc::clone(&context.routing),
                    bucket_batches,
                }
            })
            .collect();

        let mut ready_nodes = HashSet::new();
        let mut next_ready_check_delay_ms = self.batch_timeout_ms;
        let mut unknown_leader_tables = HashSet::new();
        let exhausted = self.memory_limiter.has_waiters();

        for mut entry in entries {
            next_ready_check_delay_ms = self.bucket_ready(
                &mut entry,
                &mut ready_nodes,
                &mut unknown_leader_tables,
                cluster,
                next_ready_check_delay_ms,
                exhausted,
            )?
        }

        Ok(ReadyCheckResult {
            ready_nodes,
            next_ready_check_delay_ms,
            unknown_leader_tables,
        })
    }

    fn bucket_ready(
        &self,
        entry: &mut ReadyEntry,
        ready_nodes: &mut HashSet<ServerNode>,
        unknown_leader_tables: &mut HashSet<Arc<PhysicalTablePath>>,
        cluster: &Cluster,
        next_ready_check_delay_ms: i64,
        exhausted: bool,
    ) -> Result<i64> {
        let mut next_delay = next_ready_check_delay_ms;
        let physical_table_path = &entry.physical_table_path;
        let is_partitioned_table = physical_table_path.get_partition_name().is_some();
        let partition_id = &mut entry.partition_id;

        // First check this table has partitionId.
        let current_partition_id = if is_partitioned_table {
            cluster.get_partition_id(physical_table_path)
        } else {
            None
        };
        if current_partition_id.is_some() && *partition_id != current_partition_id {
            // A recreated partition has its own bucket count.
            if partition_id.is_some() {
                entry.routing.invalidate();
            }
            *partition_id = current_partition_id;
            if let Some(mut context) = self.write_batches.get_mut(physical_table_path) {
                context.partition_id = *partition_id;
            }
        }
        // Nothing is queued, e.g. after its batches failed, so there is nothing to refresh for.
        let has_queued_batches = |bucket_batches: &BucketBatches| {
            bucket_batches
                .iter()
                .any(|(_, batch)| !batch.lock().is_empty())
        };
        if is_partitioned_table && partition_id.is_none() {
            if !has_queued_batches(&entry.bucket_batches) {
                return Ok(next_delay);
            }
            log::debug!(
                "Partition does not exist for {}, bucket will not be set to ready",
                physical_table_path.as_ref()
            );

            // The sender's refresh finds the partition, creates it or fails its batches.
            unknown_leader_tables.insert(Arc::clone(physical_table_path));
            return Ok(next_delay);
        }

        // Resolved even when nothing is queued, so later appends route with the right count.
        if !entry.routing.is_resolved() {
            let resolved = cluster
                .get_table_id(physical_table_path.get_table_path())
                .and_then(|table_id| {
                    cluster
                        .bucket_count(TableOrPartition::of(table_id, *partition_id))
                        .map(|bucket_count| (table_id, bucket_count))
                });
            let Some((table_id, bucket_count)) = resolved else {
                if has_queued_batches(&entry.bucket_batches) {
                    unknown_leader_tables.insert(Arc::clone(physical_table_path));
                }
                return Ok(next_delay);
            };
            self.resolve_routing(physical_table_path, &entry.routing, bucket_count, table_id);
        }

        for (bucket_id, batch) in std::mem::take(&mut entry.bucket_batches) {
            let batch_guard = batch.lock();
            if batch_guard.is_empty() {
                continue;
            }

            let batch = batch_guard.front().unwrap();
            let waited_time_ms = batch.waited_time_ms(current_time_ms());
            let deque_size = batch_guard.len();
            let full = deque_size > 1 || batch.is_closed();
            // An evicted table must not stall the check every table shares.
            let Ok(table_bucket) = cluster.get_table_bucket(physical_table_path, bucket_id) else {
                unknown_leader_tables.insert(Arc::clone(physical_table_path));
                return Ok(next_delay);
            };
            if let Some(expiry) = self.throttle_expiry_ms.get(&table_bucket).map(|e| *e) {
                let remaining = expiry.saturating_sub(current_time_ms());
                if remaining > 0 {
                    next_delay = next_delay.min(remaining);
                    continue;
                }
            }
            let retry_backoff_remaining = self.retry_backoff_remaining_ms(&table_bucket);
            if retry_backoff_remaining > 0 {
                next_delay = next_delay.min(retry_backoff_remaining);
                continue;
            }
            if let Some(leader) = cluster.leader_for(&table_bucket) {
                next_delay = self.batch_ready(
                    leader,
                    waited_time_ms,
                    full,
                    exhausted,
                    ready_nodes,
                    next_delay,
                );
            } else {
                unknown_leader_tables.insert(Arc::clone(physical_table_path));
            }
        }
        Ok(next_delay)
    }

    /// Relabels batches routed with the provisional count, or fails them when their buckets moved.
    fn resolve_routing(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        routing: &BucketRouting,
        bucket_count: i32,
        table_id: TableId,
    ) {
        let Some(provisional) = routing.resolve(bucket_count) else {
            return;
        };
        if provisional == bucket_count {
            return;
        }
        // Read after `resolve`, so a deque created later only holds batches with the new count,
        // and a recreated table's records were routed after its bucket key was set.
        let (deques, has_bucket_key): (BucketBatches, bool) =
            match self.write_batches.get(physical_table_path) {
                Some(context) => (
                    context
                        .batches
                        .iter()
                        .map(|(bucket_id, dq)| (*bucket_id, Arc::clone(dq)))
                        .collect(),
                    context.has_bucket_key,
                ),
                None => return,
            };
        // Batches of a dropped table are failed by `drain` instead.
        let routed_with_provisional = |batch: &WriteBatch| {
            batch.table_id() == table_id && batch.routing_bucket_count() == Some(provisional)
        };
        let fail = has_bucket_key
            || deques.iter().any(|(bucket_id, dq)| {
                *bucket_id >= bucket_count && dq.lock().iter().any(routed_with_provisional)
            });
        let mut failed = Vec::new();
        for (_, dq) in &deques {
            let mut dq = dq.lock();
            if fail {
                let mut kept = VecDeque::with_capacity(dq.len());
                while let Some(batch) = dq.pop_front() {
                    if routed_with_provisional(&batch) {
                        failed.push(batch);
                    } else {
                        kept.push_back(batch);
                    }
                }
                *dq = kept;
            } else {
                for batch in dq.iter_mut() {
                    if routed_with_provisional(batch) {
                        batch.set_routing_bucket_count(bucket_count);
                    }
                }
            }
        }
        if failed.is_empty() {
            return;
        }
        log::warn!(
            "{} has {bucket_count} buckets, but {} batches were routed with {provisional} before its layout was known. Failing them.",
            physical_table_path.as_ref(),
            failed.len()
        );
        let error = broadcast::Error::WriteFailed {
            code: FlussError::InvalidBucketRouting.code(),
            message: format!(
                "{} has {bucket_count} buckets, but these records were routed with {provisional} before its layout was known. Retry them with the same writer.",
                physical_table_path.as_ref()
            ),
        };
        for batch in failed {
            if batch.complete(Err(error.clone())) {
                self.release_idempotence_slot(&batch);
                self.incomplete_batches.write().remove(&batch.batch_id());
            }
        }
    }

    pub(crate) fn invalidate_routing(&self, physical_table_path: &PhysicalTablePath) {
        if let Some(context) = self.write_batches.get(physical_table_path) {
            context.routing.invalidate();
        }
    }

    fn batch_ready(
        &self,
        leader: &ServerNode,
        waited_time_ms: i64,
        full: bool,
        exhausted: bool,
        ready_nodes: &mut HashSet<ServerNode>,
        next_ready_check_delay_ms: i64,
    ) -> i64 {
        if !ready_nodes.contains(leader) {
            let expired = waited_time_ms >= self.batch_timeout_ms;
            let sendable = full
                || expired
                || exhausted
                || self.closed.load(Ordering::Acquire)
                || self.flush_in_progress();

            if sendable {
                ready_nodes.insert(leader.clone());
            } else {
                let time_left_ms = self.batch_timeout_ms.saturating_sub(waited_time_ms);
                return next_ready_check_delay_ms.min(time_left_ms);
            }
        }
        next_ready_check_delay_ms
    }

    pub fn drain(
        &self,
        cluster: Arc<Cluster>,
        nodes: &HashSet<ServerNode>,
        max_size: i32,
    ) -> Result<HashMap<i32, Vec<ReadyWriteBatch>>> {
        if nodes.is_empty() {
            return Ok(HashMap::new());
        }
        let mut batches = HashMap::new();
        for node in nodes {
            let ready = self.drain_batches_for_one_node(&cluster, node, max_size)?;
            if !ready.is_empty() {
                batches.insert(node.id(), ready);
            }
        }

        Ok(batches)
    }

    /// Matches Java's `shouldStopDrainBatchesForBucket`. Returns true if
    /// this bucket should be skipped during drain.
    fn should_stop_drain_batches_for_bucket(
        &self,
        first: &WriteBatch,
        table_bucket: &TableBucket,
    ) -> bool {
        if self.is_throttled(table_bucket) {
            return true;
        }
        if self.retry_backoff_remaining_ms(table_bucket) > 0 {
            return true;
        }
        if !self.idempotence_manager.is_enabled() {
            return false;
        }
        if !self.idempotence_manager.is_writer_id_valid()
            || self.idempotence_manager.is_recovering_writer_id()
        {
            return true;
        }

        // A predecessor can fail while this retry waits in the queue. Its batch ID
        // remains stable even when the idempotence manager adjusts its sequence.
        let is_first_in_flight = self.idempotence_manager.in_flight_count(table_bucket) == 0
            || (first.has_batch_sequence()
                && self
                    .idempotence_manager
                    .is_first_in_flight_batch(table_bucket, first.batch_id()));

        if is_first_in_flight {
            return false;
        }

        if !first.has_batch_sequence() {
            // Fresh batch: respect max in-flight limit
            !self
                .idempotence_manager
                .can_send_more_requests(table_bucket)
        } else {
            // Re-enqueued batch that's NOT first in-flight: stop
            true
        }
    }

    /// Returns whether the bucket is currently throttled.
    pub(crate) fn is_throttled(&self, table_bucket: &TableBucket) -> bool {
        let expiry = match self.throttle_expiry_ms.get(table_bucket) {
            Some(entry) => *entry,
            None => return false,
        };
        if current_time_ms() < expiry {
            return true;
        }
        self.throttle_expiry_ms.remove(table_bucket);
        false
    }

    /// Stalls a bucket for `delay_ms` so the sender spaces out retries of a failed
    /// batch instead of resending it on every poll cycle. The batch keeps its place
    /// at the head of the bucket deque, so batch sequence ordering -- and therefore
    /// idempotence -- is unaffected.
    ///
    /// The window is keyed per bucket, but several batches can be in flight for one
    /// bucket and a node-level failure re-enqueues all of them, each with its own
    /// per-batch backoff. We keep the latest expiry so a fresh batch's short backoff
    /// can never shorten an escalated one already set for the bucket.
    pub(crate) fn set_retry_backoff(&self, table_bucket: &TableBucket, delay_ms: i64) {
        if delay_ms <= 0 {
            return;
        }
        let expiry = current_time_ms().saturating_add(delay_ms);
        self.retry_backoff_expiry_ms
            .entry(table_bucket.clone())
            .and_modify(|current| *current = (*current).max(expiry))
            .or_insert(expiry);
    }

    /// Milliseconds left in `table_bucket`'s retry backoff window, 0 when the
    /// bucket is not currently backed off.
    fn retry_backoff_remaining_ms(&self, table_bucket: &TableBucket) -> i64 {
        self.retry_backoff_expiry_ms
            .get(table_bucket)
            .map(|expiry| expiry.saturating_sub(current_time_ms()))
            .unwrap_or(0)
            .max(0)
    }

    /// Drops every pending retry backoff so re-enqueued batches are immediately
    /// drainable again. Tests use this to reach a re-enqueued batch without
    /// waiting out the backoff, mirroring `update_throttle(bucket, 0.0)`.
    #[cfg(test)]
    pub(crate) fn clear_retry_backoff(&self) {
        self.retry_backoff_expiry_ms.clear();
    }

    /// Updates the bucket throttle using `max_throttle * pressure²`.
    /// Pressure `1.0` represents a hard rejection and applies the full window.
    pub(crate) fn update_throttle(&self, table_bucket: &TableBucket, pressure: f32) {
        if pressure >= 1f32 {
            self.throttle_expiry_ms.insert(
                table_bucket.clone(),
                current_time_ms().saturating_add(self.max_throttle_ms),
            );
            return;
        }
        if pressure > 0f32 {
            let delay = (self.max_throttle_ms as f64 * pressure as f64 * pressure as f64) as i64;
            if delay > 0 {
                self.throttle_expiry_ms.insert(
                    table_bucket.clone(),
                    current_time_ms().saturating_add(delay),
                );
                return;
            }
        }
        self.throttle_expiry_ms.remove(table_bucket);
    }

    fn drain_batches_for_one_node(
        &self,
        cluster: &Cluster,
        node: &ServerNode,
        max_size: i32,
    ) -> Result<Vec<ReadyWriteBatch>> {
        let mut size: usize = 0;
        let buckets = self.get_all_buckets_in_current_node(node, cluster);
        let mut ready = Vec::new();

        if buckets.is_empty() {
            return Ok(ready);
        }

        let start = {
            let mut nodes_drain_index_guard = self.nodes_drain_index.lock();
            let drain_index = nodes_drain_index_guard.entry(node.id()).or_insert(0);
            *drain_index % buckets.len()
        };

        let mut current_index = start;
        let mut last_processed_index;

        loop {
            let bucket = &buckets[current_index];
            let table_path = bucket.physical_table_path();
            let table_bucket = bucket.table_bucket.clone();
            last_processed_index = current_index;
            current_index = (current_index + 1) % buckets.len();

            // An unresolved routing count may still fail its batches in `ready`.
            let deque = self
                .write_batches
                .get(table_path)
                .filter(|bucket_and_write_batches| bucket_and_write_batches.routing.is_resolved())
                .and_then(|bucket_and_write_batches| {
                    bucket_and_write_batches
                        .batches
                        .get(&table_bucket.bucket_id())
                        .cloned()
                });

            if let Some(deque) = deque {
                let mut maybe_batch = None;
                let mut stale_batches = Vec::new();
                let mut dropped_partition_batches = Vec::new();
                {
                    let mut batch_lock = deque.lock();
                    let head = batch_lock.front().map(|batch| {
                        (
                            batch.table_id(),
                            Self::sequence_partition_order(batch, &table_bucket),
                            batch.has_batch_sequence()
                                && batch
                                    .sequenced_bucket()
                                    .is_some_and(|sequenced| sequenced != &table_bucket),
                        )
                    });
                    if let Some((
                        head_table_id,
                        head_partition_order,
                        head_sequenced_for_other_bucket,
                    )) = head
                    {
                        if head_table_id < table_bucket.table_id() {
                            // Table ids only ever grow, so a lower one means these belong to
                            // a dropped table. Take every consecutive stale head batch in one
                            // pass, ahead of the checks that gate batches actually being sent.
                            while batch_lock
                                .front()
                                .is_some_and(|batch| batch.table_id() == head_table_id)
                            {
                                stale_batches.push(batch_lock.pop_front().unwrap());
                            }
                        } else if head_table_id > table_bucket.table_id() {
                            // This snapshot predates a recreate the appender already saw.
                            // Sending under the old id would write to the dropped table, so
                            // leave the batch for a cycle with fresher metadata.
                            if current_index == start {
                                break;
                            }
                            continue;
                        } else if head_partition_order.is_gt() {
                            // This snapshot predates the partition a retried batch was sequenced
                            // in, so leave the batch for a cycle with fresher metadata.
                            if current_index == start {
                                break;
                            }
                            continue;
                        } else if head_partition_order.is_lt() || head_sequenced_for_other_bucket {
                            // A re-created partition starts its sequences over, so resending these
                            // could be deduplicated against its new batches and silently lost.
                            while batch_lock.front().is_some_and(|batch| {
                                let order = Self::sequence_partition_order(batch, &table_bucket);
                                order.is_lt()
                                    || (!order.is_gt()
                                        && batch.has_batch_sequence()
                                        && batch
                                            .sequenced_bucket()
                                            .is_some_and(|sequenced| sequenced != &table_bucket))
                            }) {
                                dropped_partition_batches.push(batch_lock.pop_front().unwrap());
                            }
                        } else {
                            let first_batch = batch_lock.front().unwrap();

                            if size + first_batch.estimated_size_in_bytes() > max_size as usize
                                && !ready.is_empty()
                            {
                                // there is a rare case that a single batch size is larger than the request size
                                // due to compression; in this case we will still eventually send this batch in
                                // a single request.
                                break;
                            }

                            // Improvement: `continue` instead of `break` to skip
                            // only this bucket, not all buckets for the node.
                            if self.should_stop_drain_batches_for_bucket(first_batch, &table_bucket)
                            {
                                if current_index == start {
                                    break;
                                }
                                continue;
                            }

                            if self.idempotence_manager.is_enabled() {
                                let first_batch_mut = batch_lock.front_mut().unwrap();
                                if !first_batch_mut.has_batch_sequence() {
                                    if !self
                                        .idempotence_manager
                                        .try_assign_sequence(first_batch_mut, &table_bucket)
                                    {
                                        if current_index == start {
                                            break;
                                        }
                                        continue;
                                    }
                                } else {
                                    self.sync_writer_state(&table_bucket, first_batch_mut);
                                }
                            }

                            maybe_batch = Some(batch_lock.pop_front().unwrap());
                        }
                    }
                }

                // Outside the deque lock, so waking a writer never runs under it.
                self.fail_stale_batches(table_path, &table_bucket, stale_batches);
                self.fail_dropped_partition_batches(
                    table_path,
                    &table_bucket,
                    dropped_partition_batches,
                );

                if let Some(mut batch) = maybe_batch {
                    // A drained batch must not accept new records when re-enqueued for retry.
                    batch.close()?;
                    let current_batch_size = batch.estimated_size_in_bytes();
                    size += current_batch_size;

                    self.record_actual_batch_size(table_path, current_batch_size);

                    // mark the batch as drained.
                    batch.drained(current_time_ms());
                    ready.push(ReadyWriteBatch {
                        table_bucket,
                        write_batch: batch,
                    });
                }
            }
            if current_index == start {
                break;
            }
        }

        // Store the last processed index to maintain round-robin fairness
        {
            let mut nodes_drain_index_guard = self.nodes_drain_index.lock();
            nodes_drain_index_guard.insert(node.id(), last_processed_index);
        }

        Ok(ready)
    }

    pub fn remove_incomplete_batches(&self, batch_id: i64) {
        self.incomplete_batches.write().remove(&batch_id);
    }

    fn record_actual_batch_size(&self, table_path: &Arc<PhysicalTablePath>, actual: usize) {
        let Some(entry) = self.write_batches.get(table_path) else {
            return;
        };
        let Some(estimator) = entry.dynamic_batch_size.as_ref() else {
            return;
        };
        let prev = estimator.current();
        let next = estimator.update(actual);
        if next != prev {
            log::debug!(
                "Set estimated batch size for {} from {} to {}",
                table_path.as_ref(),
                prev,
                next
            );
        }
    }

    #[cfg(any(test, feature = "integration_tests"))]
    pub(crate) fn estimated_batch_size(
        &self,
        table_path: &Arc<PhysicalTablePath>,
    ) -> Option<usize> {
        self.write_batches
            .get(table_path)?
            .dynamic_batch_size
            .as_ref()
            .map(|est| est.current())
    }

    #[cfg(feature = "integration_tests")]
    pub(crate) fn writer_id(&self) -> Option<i64> {
        let id = self.idempotence_manager.writer_id();
        (id != crate::record::NO_WRITER_ID).then_some(id)
    }

    pub(crate) fn sync_writer_state(&self, table_bucket: &TableBucket, batch: &mut WriteBatch) {
        if !self.idempotence_manager.is_enabled() || !batch.has_batch_sequence() {
            return;
        }
        if let Some((writer_id, adjusted_seq)) = self
            .idempotence_manager
            .in_flight_writer_state(table_bucket, batch.batch_id())
        {
            if writer_id != batch.writer_id() || adjusted_seq != batch.batch_sequence() {
                log::debug!(
                    "Adjusting writer state for batch {} on {table_bucket} from ({}, {}) to ({writer_id}, {adjusted_seq})",
                    batch.batch_id(),
                    batch.writer_id(),
                    batch.batch_sequence()
                );
                batch.set_writer_state(writer_id, adjusted_seq);
            }
        }
    }

    pub fn re_enqueue(&self, ready_write_batch: ReadyWriteBatch) {
        let deque = self.get_or_create_deque(&ready_write_batch);
        let ReadyWriteBatch {
            table_bucket,
            write_batch,
        } = ready_write_batch;
        write_batch.re_enqueued();

        let idempotent = self.idempotence_manager.is_enabled();
        debug_assert!(!idempotent || write_batch.has_batch_sequence());
        debug_assert!(
            !idempotent
                || self
                    .idempotence_manager
                    .in_flight_sequence(&table_bucket, write_batch.batch_id())
                    .is_some(),
            "Re-enqueuing batch {} without an in-flight entry for {table_bucket}",
            write_batch.batch_id()
        );

        let mut queue = deque.lock();
        let position = if idempotent && !queue.is_empty() {
            self.idempotence_manager.retry_position(
                &table_bucket,
                write_batch.batch_id(),
                queue.iter().map(WriteBatch::batch_id),
            )
        } else {
            0
        };
        queue.insert(position, write_batch);
    }

    fn get_or_create_deque(
        &self,
        ready_write_batch: &ReadyWriteBatch,
    ) -> Arc<Mutex<VecDeque<WriteBatch>>> {
        let physical_table_path = ready_write_batch.write_batch.physical_table_path();
        let bucket_id = ready_write_batch.table_bucket.bucket_id();
        let partition_id = ready_write_batch.table_bucket.partition_id();
        let is_partitioned_table = partition_id.is_some();
        let bucket_count = ready_write_batch
            .write_batch
            .routing_bucket_count()
            .unwrap_or(bucket_id + 1);

        let mut binding = self
            .write_batches
            .entry(Arc::clone(physical_table_path))
            .or_insert_with(|| {
                BucketAndWriteBatches::new(
                    ready_write_batch.write_batch.table_id(),
                    is_partitioned_table,
                    partition_id,
                    BucketRouting::resolved(bucket_count),
                    false,
                    &self.config,
                )
            });
        let bucket_and_batches = binding.value_mut();
        bucket_and_batches
            .batches
            .entry(bucket_id)
            .or_insert_with(|| Arc::new(Mutex::new(VecDeque::new())))
            .clone()
    }

    /// Mark the accumulator as closed. All batches become immediately ready
    /// (sendable) in `batch_ready`, triggering a full drain without waiting
    /// for `batch_timeout_ms`. Matches Java's `RecordAccumulator.close()`.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.wakeup_sender();
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Stop blocked producers when the sender can no longer drain the accumulator.
    pub(super) fn force_close(&self) {
        self.memory_limiter.close();
        self.abort_batches(broadcast::Error::Client {
            message: "Writer force closed (shutdown timeout exceeded)".to_string(),
        });
    }

    pub(crate) fn abort_batches_on_fatal(&self, fatal: &broadcast::Error, recovery_failure: bool) {
        let sequence_rejected_batch_ids = if recovery_failure {
            self.idempotence_manager.take_sequence_rejected_batch_ids()
        } else {
            HashSet::new()
        };
        self.abort_batches_with(
            |batch| {
                if sequence_rejected_batch_ids.contains(&batch.batch_id()) {
                    fatal.clone()
                } else {
                    Self::writer_closed_broadcast_error(batch, fatal)
                }
            },
            broadcast::Error::WriterClosed {
                message: format!(
                    "Writer closed due to fatal error ({fatal}); batch may have been sent; delivery outcome is unknown"
                ),
            },
        );
    }

    pub(crate) fn writer_closed_broadcast_error(
        batch: &WriteBatch,
        fatal: &broadcast::Error,
    ) -> broadcast::Error {
        let delivery = if batch.has_batch_sequence() || batch.attempts() > 0 {
            "batch may have been sent; delivery outcome is unknown"
        } else {
            "batch was not sent"
        };
        broadcast::Error::WriterClosed {
            message: format!("Writer closed due to fatal error ({fatal}); {delivery}"),
        }
    }

    /// Abort all outstanding batches without preventing the next writer ID allocation.
    pub fn abort_batches(&self, error: broadcast::Error) {
        self.abort_batches_with(|_| error.clone(), error.clone());
    }

    fn abort_batches_with(
        &self,
        queued_error: impl Fn(&WriteBatch) -> broadcast::Error,
        in_flight_error: broadcast::Error,
    ) {
        let closed = self.is_closed();
        // Snapshot at failure time. Producers can register new batches while we visit the
        // queues, and flush must still see each old handle until it has been completed.
        let mut pending: HashMap<_, _> = self
            .incomplete_batches
            .read()
            .iter()
            .map(|(&id, (handle, _))| (id, handle.clone()))
            .collect();
        self.fail_queued_batches_with(
            self.write_batches.iter_mut(),
            // On shutdown also catch producers that were already inside the deque lock.
            |batch| pending.remove(&batch.batch_id()).is_some() || closed,
            queued_error,
        );
        // Drained batches are owned by the sender and may still receive a response.
        for (id, handle) in pending {
            handle.fail(in_flight_error.clone());
            self.remove_incomplete_batches(id);
        }
    }

    pub(super) fn fail_queued_batches_for_tables(
        &self,
        tables: &HashSet<&TablePath>,
        error: broadcast::Error,
    ) {
        self.fail_queued_batches(
            self.write_batches
                .iter_mut()
                .filter(|entry| tables.contains(entry.key().get_table_path())),
            |_| true,
            error,
        );
    }

    /// Fails the queued batches of `table_path` that were appended under
    /// `table_id`, so a dropped table's pending writes complete instead of
    /// waiting on a leader that never arrives. Batches belonging to another
    /// table instance of the same path are kept, in order, since a drop and
    /// recreate leaves both sharing one queue. In-flight batches are failed by
    /// the sender. The map entries are kept, as in `abort_batches`, so a
    /// concurrent `append` cannot strand a batch in a deque nothing owns.
    pub fn fail_batches_for_table(
        &self,
        table_path: &TablePath,
        table_id: TableId,
        error: broadcast::Error,
    ) {
        self.fail_queued_batches(
            self.write_batches
                .iter_mut()
                .filter(|entry| entry.key().get_table_path() == table_path),
            |batch| batch.table_id() == table_id,
            error,
        );
    }

    /// Fails the queued batches of a partition that does not exist, or only those of table
    /// `table_id` when given. A batch still in flight is completed by its response.
    pub fn fail_queued_batches_for_partition(
        &self,
        physical_table_path: &PhysicalTablePath,
        table_id: Option<TableId>,
        error: broadcast::Error,
    ) {
        self.fail_queued_batches(
            self.write_batches.get_mut(physical_table_path),
            |batch| table_id.is_none_or(|table_id| batch.table_id() == table_id),
            error,
        );
    }

    /// Fails the queued batches already sent to dropped partition `partition_id`, or to an older
    /// one under the same path, as their sequences can't be used in a new partition. Without a
    /// partition id, all batches already sent fail.
    pub fn fail_sequenced_batches_for_partition(
        &self,
        physical_table_path: &PhysicalTablePath,
        partition_id: Option<PartitionId>,
        error: broadcast::Error,
    ) {
        let failed = self.fail_queued_batches(
            self.write_batches.get_mut(physical_table_path),
            |batch| {
                batch.has_batch_sequence()
                    && partition_id.is_none_or(|partition_id| {
                        batch.sequence_partition_id() <= Some(partition_id)
                    })
            },
            error,
        );
        if failed > 0 {
            log::warn!(
                "Partition {physical_table_path} with partition_id={partition_id:?} was dropped. Failing {failed} retried batches sent to it or an older partition."
            );
        }
    }

    /// Fails the queued batches of `physical_table_path` appended to a table that was dropped
    /// before table `table_id` was created under the same path. Table ids only ever grow.
    pub fn fail_dropped_table_batches_for_partition(
        &self,
        physical_table_path: &PhysicalTablePath,
        table_id: TableId,
    ) {
        let table_path = physical_table_path.get_table_path();
        let failed = self.fail_queued_batches(
            self.write_batches.get_mut(physical_table_path),
            |batch| batch.table_id() < table_id,
            broadcast::Error::WriteFailed {
                code: FlussError::TableNotExist.code(),
                message: format!(
                    "Table {table_path} now resolves to table_id={table_id}, so this write to a dropped table instance was not sent."
                ),
            },
        );
        if failed > 0 {
            log::warn!(
                "Table {table_path} was dropped and re-created with table_id={table_id}. Failing {failed} pending batches of {physical_table_path} for the old table instance."
            );
        }
    }

    /// Whether any batch of `physical_table_path`, or of table `table_id` when given, is queued.
    pub fn has_queued_batches_for_partition(
        &self,
        physical_table_path: &PhysicalTablePath,
        table_id: Option<TableId>,
    ) -> bool {
        self.write_batches
            .get(physical_table_path)
            .is_some_and(|entry| {
                entry.batches.values().any(|deque| {
                    deque
                        .lock()
                        .iter()
                        .any(|batch| table_id.is_none_or(|table_id| batch.table_id() == table_id))
                })
            })
    }

    fn fail_queued_batches(
        &self,
        entries: impl IntoIterator<Item = impl DerefMut<Target = BucketAndWriteBatches>>,
        matches_batch: impl FnMut(&WriteBatch) -> bool,
        error: broadcast::Error,
    ) -> usize {
        self.fail_queued_batches_with(entries, matches_batch, |_| error.clone())
    }

    fn fail_queued_batches_with(
        &self,
        entries: impl IntoIterator<Item = impl DerefMut<Target = BucketAndWriteBatches>>,
        mut matches_batch: impl FnMut(&WriteBatch) -> bool,
        error_for_batch: impl Fn(&WriteBatch) -> broadcast::Error,
    ) -> usize {
        let mut failed = Vec::new();
        for mut entry in entries {
            for deque in entry.batches.values_mut() {
                let mut dq = deque.lock();
                for _ in 0..dq.len() {
                    let batch = dq.pop_front().unwrap();
                    if matches_batch(&batch) {
                        failed.push(batch);
                    } else {
                        dq.push_back(batch);
                    }
                }
            }
        }

        // A woken producer can append to the same queue. Release both the deque and
        // the DashMap shard before publishing any results.
        for batch in &failed {
            if !self.has_fatal_error()
                && self.idempotence_manager.recovery_enabled()
                && batch.has_batch_sequence()
            {
                self.idempotence_manager
                    .prevent_writer_id_recovery_for_batch(batch, "failed queued batch");
            }
            batch.complete(Err(error_for_batch(batch)));
            self.release_idempotence_slot(batch);
        }
        let mut incomplete = self.incomplete_batches.write();
        for batch in &failed {
            incomplete.remove(&batch.batch_id());
        }
        failed.len()
    }

    /// Fails batches whose table instance no longer matches the bucket they would
    /// be sent to. Call outside the deque lock.
    fn fail_stale_batches(
        &self,
        table_path: &Arc<PhysicalTablePath>,
        table_bucket: &TableBucket,
        stale_batches: Vec<WriteBatch>,
    ) {
        let Some(stale_table_id) = stale_batches.first().map(|batch| batch.table_id()) else {
            return;
        };
        log::warn!(
            "Table {} was dropped and re-created with a new table id. Old id: {}, new id: {}. Failing {} pending batches for the old table instance.",
            table_path.as_ref(),
            stale_table_id,
            table_bucket.table_id(),
            stale_batches.len()
        );
        let error = broadcast::Error::WriteFailed {
            code: FlussError::TableNotExist.code(),
            message: format!(
                "Table {} now resolves to table_id={}. The pending write to the previous table instance (table_id={}) will not be retried.",
                table_path.as_ref(),
                table_bucket.table_id(),
                stale_table_id
            ),
        };
        self.fail_dequeued_batches(
            stale_batches,
            error,
            DequeuedBatchAbortPolicy::BlockWriterIdRecovery,
        );
    }

    /// Orders the partition a retried batch was sequenced in against the one `table_bucket`
    /// resolves to now. Partition ids only ever grow, so `Less` means the batch's partition was
    /// dropped and `Greater` means `table_bucket` comes from older metadata than the batch.
    fn sequence_partition_order(
        batch: &WriteBatch,
        table_bucket: &TableBucket,
    ) -> std::cmp::Ordering {
        if !batch.has_batch_sequence() {
            return std::cmp::Ordering::Equal;
        }
        batch
            .sequence_partition_id()
            .cmp(&table_bucket.partition_id())
    }

    /// Fails retried batches whose sequence was assigned in a partition since dropped and
    /// re-created under the same path. Call outside the deque lock.
    fn fail_dropped_partition_batches(
        &self,
        table_path: &Arc<PhysicalTablePath>,
        table_bucket: &TableBucket,
        batches: Vec<WriteBatch>,
    ) {
        let Some(dropped_partition_id) = batches.first().map(|batch| batch.sequence_partition_id())
        else {
            return;
        };
        log::warn!(
            "Partition {} was dropped and re-created. Old id: {:?}, new id: {:?}. Failing {} retried batches sent to the old partition.",
            table_path.as_ref(),
            dropped_partition_id,
            table_bucket.partition_id(),
            batches.len()
        );
        let error = broadcast::Error::WriteFailed {
            code: FlussError::PartitionNotExists.code(),
            message: format!(
                "Partition {} now resolves to partition_id={:?}, so this retried write to partition_id={:?} was not sent again.",
                table_path.as_ref(),
                table_bucket.partition_id(),
                dropped_partition_id
            ),
        };
        self.fail_dequeued_batches(
            batches,
            error,
            DequeuedBatchAbortPolicy::PreserveWriterIdRecovery,
        );
    }

    /// Fails batches detached from their queue. Call outside the deque lock.
    fn fail_dequeued_batches(
        &self,
        batches: Vec<WriteBatch>,
        error: broadcast::Error,
        abort_policy: DequeuedBatchAbortPolicy,
    ) {
        for batch in batches {
            if batch.complete(Err(error.clone())) {
                if abort_policy == DequeuedBatchAbortPolicy::BlockWriterIdRecovery
                    && self.idempotence_manager.recovery_enabled()
                    && batch.has_batch_sequence()
                {
                    self.idempotence_manager
                        .prevent_writer_id_recovery_for_batch(&batch, "aborted stale table batch");
                }
                self.release_idempotence_slot(&batch);
                self.incomplete_batches.write().remove(&batch.batch_id());
            }
        }
    }

    /// Releases the in-flight slot a batch failed here still holds. A batch that
    /// was never drained has no sequence and holds none.
    fn release_idempotence_slot(&self, batch: &WriteBatch) {
        if !self.idempotence_manager.is_enabled() || !batch.has_batch_sequence() {
            return;
        }
        self.idempotence_manager
            .remove_in_flight_batch_by_id(batch.batch_id());
    }

    pub fn has_incomplete(&self) -> bool {
        !self.incomplete_batches.read().is_empty()
    }

    /// Wake the sender task so it can drain ready batches immediately.
    pub fn wakeup_sender(&self) {
        self.sender_wakeup.notify_one();
    }

    /// Returns a future that completes when `wakeup_sender()` is called.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.sender_wakeup.notified()
    }

    fn get_all_buckets_in_current_node(
        &self,
        current: &ServerNode,
        cluster: &Cluster,
    ) -> Vec<BucketLocation> {
        let mut buckets = vec![];
        for bucket_locations in cluster.get_bucket_locations_by_path().values() {
            for bucket_location in bucket_locations {
                if let Some(leader) = bucket_location.leader() {
                    if current.id() == leader.id() {
                        buckets.push(bucket_location.clone());
                    }
                }
            }
        }
        buckets
    }

    pub fn has_undrained(&self) -> bool {
        for entry in self.write_batches.iter() {
            for batch_deque in entry.value().batches.values() {
                if !batch_deque.lock().is_empty() {
                    return true;
                }
            }
        }
        false
    }

    pub fn get_physical_table_paths_in_batches(&self) -> Vec<Arc<PhysicalTablePath>> {
        self.write_batches
            .iter()
            .map(|entry| Arc::clone(entry.key()))
            .collect()
    }

    fn flush_in_progress(&self) -> bool {
        self.flushes_in_progress.load(Ordering::SeqCst) > 0
    }

    pub fn begin_flush(&self) {
        self.flushes_in_progress.fetch_add(1, Ordering::SeqCst);
        self.wakeup_sender();
    }

    #[allow(unused_must_use)]
    pub async fn await_flush_completion(&self) -> Result<()> {
        // Clone handles before awaiting to avoid holding RwLock read guard across await points
        let handles: Vec<_> = self
            .incomplete_batches
            .read()
            .values()
            .map(|(h, _)| h.clone())
            .collect();

        // Await on all handles
        let result = async {
            for result_handle in handles {
                result_handle.wait().await?;
            }
            Ok(())
        }
        .await;

        // Always decrement flushes_in_progress, even if an error occurred
        // This mimics the Java finally block behavior
        self.flushes_in_progress.fetch_sub(1, Ordering::SeqCst);

        result
    }
}

pub struct ReadyWriteBatch {
    pub table_bucket: TableBucket,
    pub write_batch: WriteBatch,
}

impl ReadyWriteBatch {
    pub fn write_batch(&self) -> &WriteBatch {
        &self.write_batch
    }
}

/// A partition whose layout is not cached routes with a provisional count until `ready` resolves
/// it. A resolved count of 0 means unresolved.
struct BucketRouting {
    provisional: AtomicI32,
    resolved: AtomicI32,
}

impl BucketRouting {
    fn resolved(bucket_count: i32) -> Arc<Self> {
        Arc::new(Self {
            provisional: AtomicI32::new(bucket_count),
            resolved: AtomicI32::new(bucket_count),
        })
    }

    fn provisional(bucket_count: i32) -> Arc<Self> {
        Arc::new(Self {
            provisional: AtomicI32::new(bucket_count),
            resolved: AtomicI32::new(0),
        })
    }

    fn current(&self) -> i32 {
        match self.resolved.load(Ordering::Acquire) {
            0 => self.provisional.load(Ordering::Acquire),
            resolved => resolved,
        }
    }

    fn is_resolved(&self) -> bool {
        self.resolved.load(Ordering::Acquire) > 0
    }

    /// Returns the provisional count it replaces, or `None` if already resolved.
    fn resolve(&self, bucket_count: i32) -> Option<i32> {
        self.resolved
            .compare_exchange(0, bucket_count, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| self.provisional.load(Ordering::Acquire))
    }

    /// Routes with `bucket_count` as a provisional count that `ready` resolves.
    fn reprovision(&self, bucket_count: i32) {
        self.provisional.store(bucket_count, Ordering::Release);
        self.resolved.store(0, Ordering::Release);
    }

    fn invalidate(&self) {
        let current = self.current();
        self.provisional.store(current, Ordering::Release);
        self.resolved.store(0, Ordering::Release);
    }
}

/// A snapshot of one write context taken by `ready`.
struct ReadyEntry {
    physical_table_path: Arc<PhysicalTablePath>,
    partition_id: Option<PartitionId>,
    routing: Arc<BucketRouting>,
    bucket_batches: BucketBatches,
}

struct BucketAndWriteBatches {
    /// The table the routing count belongs to; a higher id means the table was recreated.
    table_id: TableId,
    // Kept for symmetry with the Java accumulator; `ready` derives this from the path.
    #[allow(dead_code)]
    is_partitioned_table: bool,
    partition_id: Option<PartitionId>,
    routing: Arc<BucketRouting>,
    has_bucket_key: bool,
    batches: HashMap<BucketId, Arc<Mutex<VecDeque<WriteBatch>>>>,
    /// Compression ratio estimator shared across Arrow log batches for this table.
    compression_ratio_estimator: Arc<ArrowCompressionRatioEstimator>,
    /// `None` when `writer_dynamic_batch_size_enabled` is false.
    dynamic_batch_size: Option<DynamicWriteBatchSizeEstimator>,
}

impl BucketAndWriteBatches {
    fn new(
        table_id: TableId,
        is_partitioned_table: bool,
        partition_id: Option<PartitionId>,
        routing: Arc<BucketRouting>,
        has_bucket_key: bool,
        config: &Config,
    ) -> Self {
        let dynamic_batch_size = config.writer_dynamic_batch_size_enabled.then(|| {
            DynamicWriteBatchSizeEstimator::new(
                config.writer_dynamic_batch_size_min as usize,
                config.writer_batch_size as usize,
            )
        });
        Self {
            table_id,
            is_partitioned_table,
            partition_id,
            routing,
            has_bucket_key,
            batches: Default::default(),
            compression_ratio_estimator: Arc::new(ArrowCompressionRatioEstimator::default()),
            dynamic_batch_size,
        }
    }
}

pub struct RecordAppendResult {
    pub batch_is_full: bool,
    pub new_batch_created: bool,
    pub abort_record_for_new_batch: bool,
    pub routing_changed: bool,
    pub result_handle: Option<ResultHandle>,
}

impl RecordAppendResult {
    fn new(
        result_handle: ResultHandle,
        batch_is_full: bool,
        new_batch_created: bool,
        abort_record_for_new_batch: bool,
    ) -> Self {
        Self {
            batch_is_full,
            new_batch_created,
            abort_record_for_new_batch,
            routing_changed: false,
            result_handle: Some(result_handle),
        }
    }

    fn new_without_result_handle(
        batch_is_full: bool,
        new_batch_created: bool,
        abort_record_for_new_batch: bool,
    ) -> Self {
        Self {
            batch_is_full,
            new_batch_created,
            abort_record_for_new_batch,
            routing_changed: false,
            result_handle: None,
        }
    }

    fn routing_changed() -> Self {
        Self {
            batch_is_full: false,
            new_batch_created: false,
            abort_record_for_new_batch: false,
            routing_changed: true,
            result_handle: None,
        }
    }
}

pub struct ReadyCheckResult {
    pub ready_nodes: HashSet<ServerNode>,
    pub next_ready_check_delay_ms: i64,
    pub unknown_leader_tables: HashSet<Arc<PhysicalTablePath>>,
}

impl ReadyCheckResult {
    pub fn new(
        ready_nodes: HashSet<ServerNode>,
        next_ready_check_delay_ms: i64,
        unknown_leader_tables: HashSet<Arc<PhysicalTablePath>>,
    ) -> Self {
        ReadyCheckResult {
            ready_nodes,
            next_ready_check_delay_ms,
            unknown_leader_tables,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::write::bucket_assigner::{BucketAssigner, StickyBucketAssigner};
    use crate::client::write::write_format::WriteFormat;
    use crate::client::write::{RowBytes, WriteRecord};
    use crate::metadata::{DataTypes, Schema, TableDescriptor, TableInfo, TablePath};
    use crate::row::{Datum, GenericRow};
    use crate::test_utils::{build_cluster, build_table_info};
    use bytes::Bytes;
    use futures::FutureExt;
    use std::sync::Arc;

    fn disabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(false, 5, false))
    }

    #[test]
    fn test_update_throttle() {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let tb = TableBucket::new(1, 0);

        let before = current_time_ms();
        accumulator.update_throttle(&tb, 0.5);
        let expiry = *accumulator.throttle_expiry_ms.get(&tb).expect("entry");
        assert!((750..=800).contains(&(expiry - before)));

        let before = current_time_ms();
        accumulator.update_throttle(&tb, 1.0);
        let expiry = *accumulator.throttle_expiry_ms.get(&tb).expect("entry");
        assert!((3_000..=3_050).contains(&(expiry - before)));

        accumulator.update_throttle(&tb, 0.0);
        assert!(!accumulator.is_throttled(&tb));

        accumulator
            .throttle_expiry_ms
            .insert(tb.clone(), current_time_ms() - 1);
        assert!(!accumulator.is_throttled(&tb));
        assert!(!accumulator.throttle_expiry_ms.contains_key(&tb));
    }

    #[test]
    fn test_throttle_blocks_ready_and_drain() -> Result<()> {
        let config = Config {
            writer_batch_timeout_ms: 10_000,
            ..Config::default()
        };
        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        accumulator.append(&record, 0, &cluster, false)?;

        let tb = TableBucket::new(1, 0);
        accumulator.update_throttle(&tb, 1.0);
        let ready = accumulator.ready(&cluster)?;
        assert!(ready.ready_nodes.is_empty());
        assert!((1..=3_000).contains(&ready.next_ready_check_delay_ms));

        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        assert!(
            accumulator
                .drain(cluster.clone(), &nodes, 1024 * 1024)?
                .is_empty()
        );

        accumulator.update_throttle(&tb, 0.0);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        assert_eq!(batches.remove(&1).expect("drained").len(), 1);
        Ok(())
    }

    fn enabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(true, 5, false))
    }

    #[tokio::test]
    async fn test_retry_keeps_new_records_in_a_separate_batch() -> Result<()> {
        for idempotent in [false, true] {
            for kv in [false, true] {
                let idempotence = Arc::new(IdempotenceManager::new(idempotent, 5, false));
                idempotence.set_writer_id(42);
                let accumulator =
                    RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));
                let table_path = TablePath::new("db".to_string(), "tbl".to_string());
                let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
                let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
                let cluster = Arc::new(build_cluster(&table_path, 1, 1));
                let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
                let row = GenericRow {
                    values: vec![Datum::Int32(1)],
                };
                let record = if kv {
                    WriteRecord::for_upsert(
                        table_info,
                        physical_path,
                        1,
                        Bytes::from_static(b"key"),
                        None,
                        WriteFormat::CompactedKv,
                        None,
                        Some(RowBytes::Owned(Bytes::from_static(b"value"))),
                    )
                } else {
                    WriteRecord::for_append(table_info, physical_path, 1, &row)
                };
                let first = accumulator
                    .append(&record, 0, &cluster, false)?
                    .result_handle
                    .unwrap();
                let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
                let mut batch = batches.remove(&1).unwrap().pop().unwrap();
                let batch_id = batch.write_batch.batch_id();
                let original = batch.write_batch.build()?;
                accumulator.re_enqueue(batch);

                let appended = accumulator.append(&record, 0, &cluster, false)?;
                assert!(
                    appended.new_batch_created,
                    "a retry must not accept additional records (kv={kv}, idempotent={idempotent})"
                );
                let second = appended.result_handle.unwrap();
                let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
                let mut retry = batches.remove(&1).unwrap().pop().unwrap();
                assert_eq!(retry.write_batch.batch_id(), batch_id);
                assert!(retry.write_batch.is_closed());
                assert_eq!(retry.write_batch.record_count(), 1);
                assert_eq!(retry.write_batch.build()?, original);
                assert!(retry.write_batch.complete(Ok(())));
                idempotence.handle_completed_batch(&retry.table_bucket, batch_id, 42);
                assert!(first.wait().await?.is_ok());
                assert!(
                    second.wait().now_or_never().is_none(),
                    "the old batch ACK must not complete the new record"
                );

                let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
                let next = batches.remove(&1).unwrap().pop().unwrap();
                assert_ne!(next.write_batch.batch_id(), batch_id);
                assert_eq!(next.write_batch.record_count(), 1);
                assert!(next.write_batch.complete(Ok(())));
                assert!(second.wait().await?.is_ok());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_retries_drain_before_fresh_batches() -> Result<()> {
        let idempotence = Arc::new(IdempotenceManager::new(true, 2, false));
        idempotence.set_writer_id(42);
        let accumulator = RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 2));
        let cluster = Arc::new(build_cluster(&table_path, 1, 2));
        let first = append_and_drain(&accumulator, &cluster, &table_path, 0)?;
        let second = append_and_drain(&accumulator, &cluster, &table_path, 0)?;
        let second_id = second.write_batch.batch_id();
        let bucket = first.table_bucket.clone();
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, Arc::clone(&physical_path), 1, &row);
        let mut fresh_ids = Vec::new();
        for _ in 0..2 {
            accumulator.append(&record, 0, &cluster, false)?;
            let entry = accumulator.write_batches.get(&physical_path).unwrap();
            let mut queue = entry.batches.get(&0).unwrap().lock();
            let batch = queue.back_mut().unwrap();
            fresh_ids.push(batch.batch_id());
            // Keep two distinct fresh batches queued while both slots are occupied.
            batch.close()?;
        }
        accumulator.re_enqueue(second);
        let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
        assert!(
            accumulator
                .drain(cluster.clone(), &nodes, 1024 * 1024)?
                .is_empty()
        );
        idempotence.handle_completed_batch(&bucket, first.write_batch.batch_id(), 42);

        // The retry must precede both fresh batches, even with a free in-flight slot.
        for (expected_seq, expected_id) in [second_id, fresh_ids[0], fresh_ids[1]]
            .into_iter()
            .enumerate()
        {
            let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
            let batch = batches.remove(&1).unwrap().pop().unwrap();
            assert_eq!(batch.write_batch.batch_id(), expected_id);
            assert_eq!(batch.write_batch.batch_sequence(), expected_seq as i32 + 1);
            idempotence.handle_completed_batch(&bucket, expected_id, 42);
        }
        assert_eq!(idempotence.in_flight_count(&bucket), 0);
        assert!(accumulator.drain(cluster, &nodes, 1024 * 1024)?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn re_enqueue_increments_attempts() -> Result<()> {
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);

        accumulator.append(&record, 0, &cluster, false)?;

        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        let mut drained = batches.remove(&1).expect("drained batches");
        let batch = drained.pop().expect("batch");
        assert_eq!(batch.write_batch.attempts(), 0);

        accumulator.re_enqueue(batch);

        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let mut drained = batches.remove(&1).expect("drained batches");
        let batch = drained.pop().expect("batch");
        assert_eq!(batch.write_batch.attempts(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn flush_counter_decremented_on_error() -> Result<()> {
        use crate::client::write::broadcast::BroadcastOnce;
        use std::sync::atomic::Ordering;

        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, disabled_idempotence());

        accumulator.begin_flush();
        assert_eq!(accumulator.flushes_in_progress.load(Ordering::SeqCst), 1);

        // Create a failing batch by dropping the BroadcastOnce without broadcasting
        {
            let broadcast = BroadcastOnce::default();
            let receiver = broadcast.receiver();
            let handle = ResultHandle::new(receiver);
            let permit = accumulator.memory_limiter.acquire(1024).unwrap();
            accumulator
                .incomplete_batches
                .write()
                .insert(1, (handle, permit));
            // broadcast is dropped here, causing an error
        }

        // Await flush completion should fail but still decrement counter
        let result = accumulator.await_flush_completion().await;
        assert!(result.is_err());

        // Counter should still be decremented (this is the critical fix!)
        assert_eq!(accumulator.flushes_in_progress.load(Ordering::SeqCst), 0);
        assert!(!accumulator.flush_in_progress());

        Ok(())
    }

    fn append_and_drain(
        accumulator: &RecordAccumulator,
        cluster: &Arc<crate::cluster::Cluster>,
        table_path: &TablePath,
        bucket_id: BucketId,
    ) -> Result<ReadyWriteBatch> {
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 2));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        accumulator.append(&record, bucket_id, cluster, false)?;
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        let mut drained = batches.remove(&1).expect("drained batches");
        Ok(drained.pop().expect("batch"))
    }

    #[test]
    fn test_should_stop_drain_for_fresh_batch_over_limit() {
        let idempotence = Arc::new(IdempotenceManager::new(true, 2, false));
        idempotence.set_writer_id(42);
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        accumulator
            .append(&record, 0, &cluster, false)
            .expect("append");

        let table_bucket = TableBucket::new(1, 0);

        // Add 2 in-flight batches (reaching the max_in_flight=2)
        idempotence.add_in_flight_batch(&table_bucket, 0, 100);
        idempotence.add_in_flight_batch(&table_bucket, 1, 101);

        // Get the front batch from the deque
        let entry = accumulator
            .write_batches
            .get(&PhysicalTablePath::of(Arc::new(table_path)))
            .unwrap();
        let dq = entry.batches.get(&0).unwrap();
        let dq_guard = dq.lock();
        let first_batch = dq_guard.front().unwrap();

        // Fresh batch (no batch_sequence) with in-flight at limit → should stop
        assert!(!first_batch.has_batch_sequence());
        assert!(accumulator.should_stop_drain_batches_for_bucket(first_batch, &table_bucket));

        // Remove one in-flight → under limit → should not stop
        drop(dq_guard);
        idempotence.remove_in_flight_batch(&table_bucket, 101);
        let dq_guard = entry.batches.get(&0).unwrap().lock();
        let first_batch = dq_guard.front().unwrap();
        assert!(!accumulator.should_stop_drain_batches_for_bucket(first_batch, &table_bucket));
    }

    #[test]
    fn test_should_stop_drain_for_retry_not_first_inflight() {
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));

        // Drain two separate batches to get batch0(seq=0) and batch1(seq=1)
        let batch0 =
            append_and_drain(&accumulator, &cluster, &table_path, 0).expect("drain batch0");
        let batch1 =
            append_and_drain(&accumulator, &cluster, &table_path, 0).expect("drain batch1");

        assert_eq!(batch0.write_batch.batch_sequence(), 0);
        assert_eq!(batch1.write_batch.batch_sequence(), 1);

        let batch1_id = batch1.write_batch.batch_id();
        let table_bucket = batch0.table_bucket.clone();

        // Re-enqueue only batch1 (simulating batch0 still in-flight, batch1 got error)
        accumulator.re_enqueue(batch1);

        let entry = accumulator
            .write_batches
            .get(&PhysicalTablePath::of(Arc::new(table_path)))
            .unwrap();
        let dq = entry.batches.get(&0).unwrap();
        let dq_guard = dq.lock();
        let first_batch = dq_guard.front().unwrap();

        // Batch1 is re-enqueued with seq=1, but batch0 (seq=0) is the first in-flight.
        // batch1's batch_id != first in-flight batch_id → should stop.
        assert!(first_batch.has_batch_sequence());
        assert_eq!(first_batch.batch_id(), batch1_id);
        assert!(accumulator.should_stop_drain_batches_for_bucket(first_batch, &table_bucket));
    }

    #[test]
    fn retries_use_sequences_adjusted_while_queued() -> Result<()> {
        use crate::record::{LogRecordBatch, RECORDS_COUNT_OFFSET};

        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let accumulator = RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));
        let path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&path, 1, 2));
        let append = || append_and_drain(&accumulator, &cluster, &path, 0);
        let first = append()?;
        let rejected = [append()?, append()?];
        let mut earlier = append()?;
        let mut later = append()?;
        let bucket = &first.table_bucket;
        let expected = [
            (earlier.write_batch.batch_id(), earlier.write_batch.build()?),
            (later.write_batch.batch_id(), later.write_batch.build()?),
        ];

        accumulator.re_enqueue(earlier);
        for failed in rejected {
            idempotence.handle_failed_batch(bucket, failed.write_batch.batch_id(), 42, None, true);
        }
        accumulator.re_enqueue(later);
        idempotence.handle_completed_batch(bucket, first.write_batch.batch_id(), 42);

        let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
        for (sequence, (id, original)) in [1, 2].into_iter().zip(expected) {
            let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
            let mut retry = batches.remove(&1).expect("retry must drain").pop().unwrap();
            assert_eq!(retry.write_batch.batch_id(), id);
            assert_eq!(retry.write_batch.batch_sequence(), sequence);
            let bytes = retry.write_batch.build()?;
            assert_eq!(
                &bytes[RECORDS_COUNT_OFFSET..],
                &original[RECORDS_COUNT_OFFSET..]
            );
            let batch = LogRecordBatch::new(bytes);
            batch.ensure_valid()?;
            assert_eq!(batch.batch_sequence(), sequence);
            idempotence.handle_completed_batch(bucket, id, 42);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_insert_in_sequence_order() -> Result<()> {
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&table_path, 1, 2));

        // Create and drain 3 batches to get them with sequences 0, 1, 2
        let batch0 = append_and_drain(&accumulator, &cluster, &table_path, 0)?;
        let batch1 = append_and_drain(&accumulator, &cluster, &table_path, 0)?;
        let batch2 = append_and_drain(&accumulator, &cluster, &table_path, 0)?;

        assert_eq!(batch0.write_batch.batch_sequence(), 0);
        assert_eq!(batch1.write_batch.batch_sequence(), 1);
        assert_eq!(batch2.write_batch.batch_sequence(), 2);

        let batch0_id = batch0.write_batch.batch_id();
        let batch1_id = batch1.write_batch.batch_id();
        let batch2_id = batch2.write_batch.batch_id();
        let table_bucket = batch0.table_bucket.clone();

        // Responses arrive out of order, but retries must drain in sequence.
        accumulator.re_enqueue(batch2);
        accumulator.re_enqueue(batch0);
        accumulator.re_enqueue(batch1);

        // Verify the deque order directly
        let entry = accumulator
            .write_batches
            .get(&PhysicalTablePath::of(Arc::new(table_path)))
            .unwrap();
        let dq = entry.batches.get(&0).unwrap();
        let dq_guard = dq.lock();
        assert_eq!(dq_guard.len(), 3);
        // batch0 (seq=0) is the first in-flight, so it should be at front
        assert_eq!(dq_guard[0].batch_id(), batch0_id);
        assert_eq!(dq_guard[0].batch_sequence(), 0);
        assert_eq!(dq_guard[1].batch_id(), batch1_id);
        assert_eq!(dq_guard[1].batch_sequence(), 1);
        assert_eq!(dq_guard[2].batch_id(), batch2_id);
        assert_eq!(dq_guard[2].batch_sequence(), 2);
        drop(dq_guard);

        // Drain: first in-flight is seq=0, so batch0 passes should_stop check
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        let drained = batches.remove(&1).expect("drained batches");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].write_batch.batch_sequence(), 0);

        // Complete batch0 so batch1 becomes first in-flight
        idempotence.handle_completed_batch(&table_bucket, batch0_id, 42);

        let mut batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        let drained = batches.remove(&1).expect("drained");
        assert_eq!(drained[0].write_batch.batch_sequence(), 1);

        idempotence.handle_completed_batch(&table_bucket, batch1_id, 42);

        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let drained = batches.remove(&1).expect("drained");
        assert_eq!(drained[0].write_batch.batch_sequence(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_abort_batches() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);

        let result = accumulator.append(&record, 0, &cluster, false)?;
        let handle = result.result_handle.expect("handle");
        assert!(accumulator.has_incomplete());

        accumulator.abort_batches(broadcast::Error::Client {
            message: "test abort".to_string(),
        });

        assert!(!accumulator.has_incomplete());
        assert!(!accumulator.has_undrained());

        // The handle should receive the error
        let batch_result = handle.wait().await?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::Client { message }) if message == "test abort"
        ));
        assert_eq!(
            accumulator.buffer_available_bytes(),
            accumulator.buffer_total_bytes()
        );
        let next = accumulator.append(&record, 0, &cluster, false)?;
        assert!(next.new_batch_created);
        accumulator.close();
        accumulator.force_close();
        assert!(next.result_handle.unwrap().wait().await?.is_err());
        assert!(matches!(
            accumulator.memory_limiter.acquire(1),
            Err(Error::WriterClosed { .. })
        ));
        assert!(!accumulator.has_incomplete());
        Ok(())
    }

    #[tokio::test]
    async fn test_fail_batches_for_table_only_fails_target_table() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };

        let table_path_a = TablePath::new("db".to_string(), "tbl_a".to_string());
        let physical_path_a = Arc::new(PhysicalTablePath::of(Arc::new(table_path_a.clone())));
        let table_info_a = Arc::new(build_table_info(table_path_a.clone(), 1, 1));
        let cluster_a = Arc::new(build_cluster(&table_path_a, 1, 1));
        let record_a = WriteRecord::for_append(table_info_a, physical_path_a, 1, &row);
        let result_a = accumulator.append(&record_a, 0, &cluster_a, false)?;
        let handle_a = result_a.result_handle.expect("handle");

        let table_path_b = TablePath::new("db".to_string(), "tbl_b".to_string());
        let physical_path_b = Arc::new(PhysicalTablePath::of(Arc::new(table_path_b.clone())));
        let table_info_b = Arc::new(build_table_info(table_path_b.clone(), 2, 1));
        let cluster_b = Arc::new(build_cluster(&table_path_b, 2, 1));
        let record_b = WriteRecord::for_append(table_info_b, physical_path_b, 1, &row);
        accumulator.append(&record_b, 0, &cluster_b, false)?;

        accumulator.fail_batches_for_table(
            &table_path_a,
            1,
            broadcast::Error::WriteFailed {
                code: 7,
                message: "table dropped".to_string(),
            },
        );

        // The target table's handle receives the error.
        let batch_result = tokio::time::timeout(Duration::from_secs(10), handle_a.wait())
            .await
            .expect("the swept write must be failed, not left pending")?;
        assert!(matches!(
            batch_result,
            Err(broadcast::Error::WriteFailed { code, .. }) if code == 7
        ));

        // The other table's batch is untouched and still drains.
        assert!(accumulator.has_incomplete());
        assert!(accumulator.has_undrained());
        let server = cluster_b.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster_b, &nodes, 1024 * 1024)?;
        let drained = batches.remove(&1).expect("drained");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].table_bucket.table_id(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_fail_batches_for_table_releases_the_idempotence_slot() -> Result<()> {
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let accumulator = RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));

        // Only a drained batch holds a slot, so drain it and put it back.
        let batch = append_and_drain(&accumulator, &cluster, &table_path, 0)?;
        let table_bucket = batch.table_bucket.clone();
        accumulator.re_enqueue(batch);
        assert_eq!(idempotence.in_flight_count(&table_bucket), 1);

        accumulator.fail_batches_for_table(
            &table_path,
            1,
            broadcast::Error::WriteFailed {
                code: FlussError::TableNotExist.code(),
                message: "table dropped".to_string(),
            },
        );

        assert_eq!(
            idempotence.in_flight_count(&table_bucket),
            0,
            "the swept batch must not leave its in-flight slot behind"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_fail_batches_for_table_spares_a_newer_table_instance() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };

        // Dropped and recreated: queued batches are id 2, the sweep is id 1.
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let table_info = Arc::new(build_table_info(table_path.clone(), 2, 1));
        let cluster = Arc::new(build_cluster(&table_path, 2, 1));
        let record = WriteRecord::for_append(table_info, physical_path, 1, &row);
        accumulator.append(&record, 0, &cluster, false)?;

        accumulator.fail_batches_for_table(
            &table_path,
            1,
            broadcast::Error::WriteFailed {
                code: 7,
                message: "table dropped".to_string(),
            },
        );

        // The recreated table's batch survives and still drains.
        assert!(accumulator.has_incomplete());
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let drained = batches.remove(&1).expect("drained");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].table_bucket.table_id(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_fail_batches_for_table_splits_a_shared_queue_by_table_instance() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));

        // One record per table instance, both in the same bucket deque.
        let cluster_old = Arc::new(build_cluster(&table_path, 1, 1));
        let record_old = WriteRecord::for_append(
            Arc::new(build_table_info(table_path.clone(), 1, 1)),
            Arc::clone(&physical_path),
            1,
            &row,
        );
        let old_handle = accumulator
            .append(&record_old, 0, &cluster_old, false)?
            .result_handle
            .expect("old handle");

        let cluster_new = Arc::new(build_cluster(&table_path, 2, 1));
        let record_new = WriteRecord::for_append(
            Arc::new(build_table_info(table_path.clone(), 2, 1)),
            physical_path,
            1,
            &row,
        );
        let new_handle = accumulator
            .append(&record_new, 0, &cluster_new, false)?
            .result_handle
            .expect("new handle");

        accumulator.fail_batches_for_table(
            &table_path,
            1,
            broadcast::Error::WriteFailed {
                code: 7,
                message: "table dropped".to_string(),
            },
        );

        // The dropped table instance's record is failed, not carried over.
        let old_result = tokio::time::timeout(Duration::from_secs(10), old_handle.wait())
            .await
            .expect("the dropped table instance's write must be failed")?;
        assert!(matches!(
            old_result,
            Err(broadcast::Error::WriteFailed { code, .. }) if code == 7
        ));

        // The recreated table's record is untouched and still drains.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), new_handle.wait())
                .await
                .is_err(),
            "the recreated table's write must survive the stale sweep"
        );
        let server = cluster_new.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut batches = accumulator.drain(cluster_new, &nodes, 1024 * 1024)?;
        let drained = batches.remove(&1).expect("drained");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].write_batch.table_id(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_drain_fails_every_stale_batch_in_one_pass() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster_old = Arc::new(build_cluster(&table_path, 1, 1));

        // Two batches queued under table id 1, drained and put back.
        let first = append_and_drain(&accumulator, &cluster_old, &table_path, 0)?;
        let second = append_and_drain(&accumulator, &cluster_old, &table_path, 0)?;
        accumulator.re_enqueue(second);
        accumulator.re_enqueue(first);

        let cluster_new = Arc::new(build_cluster(&table_path, 2, 1));
        let server = cluster_new.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster_new, &nodes, 1024 * 1024)?;

        assert!(batches.values().all(|drained| drained.is_empty()));
        let physical_path = PhysicalTablePath::of(Arc::new(table_path));
        let entry = accumulator
            .write_batches
            .get(&physical_path)
            .expect("entry");
        let remaining = entry.batches.get(&0).expect("deque").lock().len();
        assert_eq!(
            remaining, 0,
            "a single drain must clear every consecutive stale batch, not just the head"
        );
        assert!(!accumulator.has_incomplete());
        Ok(())
    }

    #[tokio::test]
    async fn test_drain_keeps_a_batch_newer_than_the_cluster_snapshot() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());

        // Appended against the recreated table while the sender still holds a
        // snapshot pinned before the recreate.
        let cluster_new = Arc::new(build_cluster(&table_path, 2, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(
            Arc::new(build_table_info(table_path.clone(), 2, 1)),
            Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone()))),
            1,
            &row,
        );
        let handle = accumulator
            .append(&record, 0, &cluster_new, false)?
            .result_handle
            .expect("handle");

        let cluster_old = Arc::new(build_cluster(&table_path, 1, 1));
        let server = cluster_old.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster_old, &nodes, 1024 * 1024)?;

        // Neither sent under the stale id nor failed as though it were dropped.
        assert!(batches.values().all(|drained| drained.is_empty()));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), handle.wait())
                .await
                .is_err(),
            "a batch newer than the snapshot must wait, not be failed"
        );
        assert!(accumulator.has_incomplete());
        Ok(())
    }

    #[tokio::test]
    async fn test_drain_fails_a_batch_whose_table_instance_is_gone() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());

        // Queued under table id 1, but the cache now resolves the path to 2.
        let cluster_old = Arc::new(build_cluster(&table_path, 1, 1));
        let record = WriteRecord::for_append(
            Arc::new(build_table_info(table_path.clone(), 1, 1)),
            Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone()))),
            1,
            &row,
        );
        let handle = accumulator
            .append(&record, 0, &cluster_old, false)?
            .result_handle
            .expect("handle");

        let cluster_new = Arc::new(build_cluster(&table_path, 2, 1));
        let server = cluster_new.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster_new, &nodes, 1024 * 1024)?;

        // The batch is failed rather than written into the new table instance.
        assert!(batches.values().all(|drained| drained.is_empty()));
        let result = tokio::time::timeout(Duration::from_secs(10), handle.wait())
            .await
            .expect("the stale batch must be failed at drain")?;
        assert!(matches!(
            result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::TableNotExist.code()
        ));
        assert!(!accumulator.has_incomplete());
        Ok(())
    }

    #[tokio::test]
    async fn test_ready_skips_a_table_whose_metadata_was_evicted() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };

        let evicted_path = TablePath::new("db".to_string(), "evicted".to_string());
        let evicted_cluster = Arc::new(build_cluster(&evicted_path, 1, 1));
        let record_evicted = WriteRecord::for_append(
            Arc::new(build_table_info(evicted_path.clone(), 1, 1)),
            Arc::new(PhysicalTablePath::of(Arc::new(evicted_path.clone()))),
            1,
            &row,
        );
        accumulator.append(&record_evicted, 0, &evicted_cluster, false)?;

        let live_path = TablePath::new("db".to_string(), "live".to_string());
        let live_cluster = Arc::new(build_cluster(&live_path, 2, 1));
        let record_live = WriteRecord::for_append(
            Arc::new(build_table_info(live_path.clone(), 2, 1)),
            Arc::new(PhysicalTablePath::of(Arc::new(live_path.clone()))),
            1,
            &row,
        );
        accumulator.append(&record_live, 0, &live_cluster, false)?;

        // Only the live table is known, as after an eviction.
        let result = accumulator.ready(&live_cluster)?;
        assert!(
            result
                .unknown_leader_tables
                .iter()
                .any(|path| path.get_table_path() == &evicted_path)
        );
        assert!(
            !result
                .unknown_leader_tables
                .iter()
                .any(|path| path.get_table_path() == &live_path),
            "the live table must still be checked normally"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_reenqueue_does_not_expose_newer_table_instance_to_stale_sweep() -> Result<()> {
        let idempotence = disabled_idempotence();
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));

        // Drained under id 1, before the drop and recreate.
        let cluster_old = Arc::new(build_cluster(&table_path, 1, 1));
        let table_info_old = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let record_old =
            WriteRecord::for_append(table_info_old, Arc::clone(&physical_path), 1, &row);
        accumulator.append(&record_old, 0, &cluster_old, false)?;
        let server_old = cluster_old.get_tablet_server(1).expect("server");
        let nodes_old = HashSet::from([server_old.clone()]);
        let mut drained = accumulator.drain(cluster_old, &nodes_old, 1024 * 1024)?;
        let old_batch = drained.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(old_batch.table_bucket.table_id(), 1);

        // The path is recreated as table id 2 and a new record is queued.
        let cluster_new = Arc::new(build_cluster(&table_path, 2, 1));
        let table_info_new = Arc::new(build_table_info(table_path.clone(), 2, 1));
        let record_new = WriteRecord::for_append(table_info_new, physical_path, 1, &row);
        let result_new = accumulator.append(&record_new, 0, &cluster_new, false)?;
        let handle_new = result_new.result_handle.expect("handle");

        // The stale batch is retried after the recreate.
        accumulator.re_enqueue(old_batch);

        accumulator.fail_batches_for_table(
            &table_path,
            1,
            broadcast::Error::WriteFailed {
                code: 7,
                message: "table dropped".to_string(),
            },
        );

        // The recreated table's write is untouched by the stale sweep.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), handle_new.wait())
                .await
                .is_err(),
            "a write to the recreated table must not be failed by the stale sweep"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_drain_skips_blocked_bucket_continues_others() -> Result<()> {
        // Use max_in_flight=1 so that one in-flight batch blocks further draining
        let idempotence = Arc::new(IdempotenceManager::new(true, 1, false));
        idempotence.set_writer_id(42);
        let config = Config::default();
        let accumulator = RecordAccumulator::new(config, Arc::clone(&idempotence));
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = Arc::new(build_cluster(&table_path, 1, 2));

        // Append to both buckets
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 2));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };

        // Append to bucket 0
        let record =
            WriteRecord::for_append(table_info.clone(), physical_table_path.clone(), 1, &row);
        accumulator.append(&record, 0, &cluster, false)?;

        // Append to bucket 1
        let record =
            WriteRecord::for_append(table_info.clone(), physical_table_path.clone(), 1, &row);
        accumulator.append(&record, 1, &cluster, false)?;

        // Drain once — both buckets get batches assigned with sequences
        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let batches = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        let drained = batches.get(&1).expect("drained");
        // Both buckets should produce batches
        assert_eq!(drained.len(), 2);

        // Now: both buckets have 1 in-flight each (added during drain).
        // Append another record to each bucket.
        let record =
            WriteRecord::for_append(table_info.clone(), physical_table_path.clone(), 1, &row);
        accumulator.append(&record, 0, &cluster, false)?;
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        accumulator.append(&record, 1, &cluster, false)?;

        // With max_in_flight=1, both buckets are at limit → should_stop returns true
        // for fresh batches. The drain should skip both (continue, not break).
        let batches2 = accumulator.drain(cluster.clone(), &nodes, 1024 * 1024)?;
        // No batches should be drained (both blocked)
        assert!(
            batches2.is_empty() || batches2.get(&1).is_none_or(|b| b.is_empty()),
            "Expected no batches when all buckets are blocked"
        );

        // Complete the in-flight for bucket 0
        let bucket0_batch = &drained[0];
        idempotence.handle_completed_batch(
            &bucket0_batch.table_bucket,
            bucket0_batch.write_batch.batch_id(),
            42,
        );

        // Now bucket 0 is unblocked but bucket 1 is still blocked
        let batches3 = accumulator.drain(cluster, &nodes, 1024 * 1024)?;
        let drained3 = batches3.get(&1).expect("some drained");
        // Only bucket 0 should produce a batch (continue skipped bucket 1)
        assert_eq!(drained3.len(), 1);
        assert_eq!(drained3[0].table_bucket.bucket_id(), 0);

        Ok(())
    }

    #[test]
    fn test_memory_limiter_acquire_release() {
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(1)));

        let permit1 = limiter.acquire(512).unwrap();
        let permit2 = limiter.acquire(512).unwrap();

        // At capacity — verify used is 1024
        assert_eq!(*limiter.state.lock(), 1024);

        // Release one permit, verify used drops
        drop(permit1);
        assert_eq!(*limiter.state.lock(), 512);

        drop(permit2);
        assert_eq!(*limiter.state.lock(), 0);
    }

    #[test]
    fn test_memory_limiter_oversized_batch_fails_immediately() {
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(60)));

        let result = limiter.acquire(2048);
        assert!(matches!(result.unwrap_err(), Error::IllegalArgument { .. }));
    }

    #[test]
    fn test_memory_limiter_blocks_then_unblocks() {
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(5)));

        let permit = limiter.acquire(1024).unwrap();
        assert_eq!(*limiter.state.lock(), 1024);

        // Spawn a thread that tries to acquire — it should block
        let limiter2 = Arc::clone(&limiter);
        let handle = std::thread::spawn(move || limiter2.acquire(512));

        // Give the thread time to block
        std::thread::sleep(Duration::from_millis(50));
        // Still at capacity (thread is blocked)
        assert_eq!(*limiter.state.lock(), 1024);

        // Release the permit — thread should unblock
        drop(permit);

        let result = handle.join().unwrap();
        assert!(result.is_ok());
        let _permit2 = result.unwrap();
        assert_eq!(*limiter.state.lock(), 512);
    }

    #[test]
    fn test_memory_limiter_timeout() {
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_millis(100)));

        let _permit = limiter.acquire(1024).unwrap();

        // This should timeout
        let start = Instant::now();
        let result = limiter.acquire(512);
        let elapsed = start.elapsed();

        assert!(matches!(result.unwrap_err(), Error::BufferExhausted { .. }));
        assert!(elapsed >= Duration::from_millis(80)); // allow some timing slack
    }

    #[test]
    fn test_memory_limiter_acquire_within_bounds_wait_by_deadline() {
        // Writer default wait is effectively unbounded; a caller deadline must win.
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(3600)));
        let _permit = limiter.acquire(1024).unwrap();

        let start = Instant::now();
        let result = limiter.acquire_within(512, Some(Instant::now() + Duration::from_millis(100)));
        let elapsed = start.elapsed();

        // Returns within the caller budget, not the 1h configured wait_timeout.
        assert!(matches!(result.unwrap_err(), Error::BufferExhausted { .. }));
        assert!(elapsed >= Duration::from_millis(80));
        assert!(elapsed < Duration::from_secs(2));
    }

    #[test]
    fn test_memory_limiter_acquire_within_past_deadline_is_nonblocking() {
        // A deadline already in the past = try semantics (zero submit budget).
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(3600)));
        let _permit = limiter.acquire(1024).unwrap();

        let start = Instant::now();
        let result = limiter.acquire_within(512, Some(Instant::now() - Duration::from_millis(1)));
        let elapsed = start.elapsed();

        assert!(matches!(result.unwrap_err(), Error::BufferExhausted { .. }));
        assert!(elapsed < Duration::from_millis(50));
    }

    #[test]
    fn test_memory_limiter_acquire_within_succeeds_when_capacity_available() {
        // A bounded deadline must not prevent an allocation that fits right away.
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(3600)));

        let start = Instant::now();
        let permit = limiter
            .acquire_within(512, Some(Instant::now() + Duration::from_millis(100)))
            .unwrap();
        assert!(start.elapsed() < Duration::from_millis(50));
        assert_eq!(*limiter.state.lock(), 512);
        drop(permit);
        assert_eq!(*limiter.state.lock(), 0);
    }

    #[test]
    fn test_memory_limiter_close_fails_immediately() {
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(60)));

        let _permit = limiter.acquire(512).unwrap();

        limiter.close();

        // New acquire should fail immediately, not block for 60s
        let start = Instant::now();
        let result = limiter.acquire(256);
        let elapsed = start.elapsed();

        assert!(matches!(result.unwrap_err(), Error::WriterClosed { .. }));
        assert!(elapsed < Duration::from_millis(50));
    }

    #[test]
    fn test_memory_limiter_close_unblocks_waiting_threads() {
        let limiter = Arc::new(MemoryLimiter::new(1024, Duration::from_secs(60)));

        // Fill the limiter completely
        let _permit = limiter.acquire(1024).unwrap();

        // Spawn a thread that blocks waiting for memory
        let limiter2 = Arc::clone(&limiter);
        let handle = std::thread::spawn(move || {
            let start = Instant::now();
            let result = limiter2.acquire(512);
            (result, start.elapsed())
        });

        // Give the thread time to block
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(limiter.waiting_count.load(Ordering::Relaxed), 1);

        // Close the limiter — should unblock the waiting thread
        limiter.close();

        let (result, elapsed) = handle.join().unwrap();
        assert!(matches!(result.unwrap_err(), Error::WriterClosed { .. }));
        assert!(elapsed < Duration::from_secs(5)); // should not wait the full 60s
    }

    #[test]
    fn test_oversized_kv_record_does_not_panic() {
        use crate::client::write::write_format::WriteFormat;
        use crate::client::write::{RowBytes, WriteRecord};
        use bytes::Bytes;

        // Use a tiny batch size so the KV record exceeds it
        let config = Config {
            writer_batch_size: 64,
            writer_buffer_memory_size: 1024 * 1024,
            ..Config::default()
        };

        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));

        // Create a KV record larger than batch_size (64 bytes)
        let key = Bytes::from(vec![0u8; 32]);
        let value = vec![0u8; 256];
        let record = WriteRecord::for_upsert(
            table_info,
            physical_table_path,
            1,
            key,
            None,
            WriteFormat::CompactedKv,
            None,
            Some(RowBytes::Owned(Bytes::from(value))),
        );

        // This used to panic with "must append to a new batch" because
        // the KV write limit was hardcoded to DEFAULT_WRITE_LIMIT (256 bytes)
        // instead of using alloc_size = max(batch_size, record_size).
        let result = accumulator.append(&record, 0, &cluster, false);
        assert!(result.is_ok(), "oversized KV record should not panic");
    }

    #[test]
    fn test_memory_permit_accounts_for_oversized_record() {
        use crate::client::write::write_format::WriteFormat;
        use crate::client::write::{RowBytes, WriteRecord};
        use bytes::Bytes;

        let config = Config {
            writer_batch_size: 64,
            writer_buffer_memory_size: 1024 * 1024,
            ..Config::default()
        };

        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));

        let key = Bytes::from(vec![0u8; 32]);
        let value = vec![0u8; 256];
        let record = WriteRecord::for_upsert(
            table_info,
            physical_table_path,
            1,
            key,
            None,
            WriteFormat::CompactedKv,
            None,
            Some(RowBytes::Owned(Bytes::from(value))),
        );

        // estimated_record_size includes batch header overhead
        let expected_alloc = record.estimated_record_size();
        assert!(expected_alloc > 64, "record should exceed batch_size=64");

        accumulator.append(&record, 0, &cluster, false).unwrap();

        // The permit should reserve max(batch_size, estimated_record_size) bytes.
        let used = *accumulator.memory_limiter.state.lock();
        assert_eq!(
            used, expected_alloc,
            "memory limiter should reserve max(batch_size, estimated_record_size)"
        );
    }

    #[tokio::test]
    async fn test_sender_wakeup_notifies() {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());

        // notified() should complete when wakeup_sender() is called
        let notified = accumulator.notified();
        accumulator.wakeup_sender();
        // If wakeup doesn't work, this would hang forever.
        tokio::time::timeout(Duration::from_millis(100), notified)
            .await
            .expect("notified should complete after wakeup_sender");
    }

    #[test]
    fn dynamic_batch_size_shrinks_after_small_drained_batch() {
        let target = 256 * 1024;
        let config = Config {
            writer_dynamic_batch_size_enabled: true,
            writer_batch_size: target,
            writer_dynamic_batch_size_min: 4 * 1024,
            writer_buffer_memory_size: 1024 * 1024,
            ..Config::default()
        };
        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);

        accumulator.append(&record, 0, &cluster, false).unwrap();
        assert_eq!(*accumulator.memory_limiter.state.lock(), target as usize);

        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        let mut drained = accumulator
            .drain(cluster.clone(), &nodes, 1024 * 1024)
            .unwrap();
        let mut batches = drained.remove(&1).expect("drained batches");
        let batch = batches.pop().expect("batch");
        accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
        assert_eq!(*accumulator.memory_limiter.state.lock(), 0);

        accumulator.append(&record, 0, &cluster, false).unwrap();
        let second = *accumulator.memory_limiter.state.lock();
        assert!(second < target as usize, "{second} >= {target}");
    }

    #[test]
    fn dynamic_batch_size_grows_after_full_drained_batch() {
        let max = 256 * 1024;
        let config = Config {
            writer_dynamic_batch_size_enabled: true,
            writer_batch_size: max,
            writer_dynamic_batch_size_min: 4 * 1024,
            writer_buffer_memory_size: 4 * 1024 * 1024,
            ..Config::default()
        };
        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);

        let kv = |size: usize| {
            WriteRecord::for_upsert(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                Bytes::from(vec![0u8; 32]),
                None,
                WriteFormat::CompactedKv,
                None,
                Some(RowBytes::Owned(Bytes::from(vec![0u8; size]))),
            )
        };
        let drain_one = || {
            let mut d = accumulator.drain(cluster.clone(), &nodes, max).unwrap();
            let b = d.remove(&1).unwrap().pop().unwrap();
            accumulator.remove_incomplete_batches(b.write_batch.batch_id());
        };
        let target = || {
            accumulator
                .estimated_batch_size(&physical_table_path)
                .unwrap()
        };

        accumulator.append(&kv(1), 0, &cluster, false).unwrap();
        drain_one();
        let after_shrink = target();
        assert!(
            after_shrink < max as usize,
            "shrink failed: after_shrink={after_shrink} max={max}"
        );

        // 0.9 sits safely above GROW_THRESHOLD (0.8) to avoid f64 boundary noise.
        accumulator
            .append(&kv(after_shrink * 9 / 10), 0, &cluster, false)
            .unwrap();
        drain_one();
        let after_grow = target();
        assert!(
            after_grow > after_shrink,
            "grow failed: after_grow={after_grow} after_shrink={after_shrink}"
        );
    }

    #[test]
    fn dynamic_batch_size_disabled_keeps_static_target() {
        let target = 256 * 1024;
        let config = Config {
            writer_dynamic_batch_size_enabled: false,
            writer_batch_size: target,
            writer_dynamic_batch_size_min: 4 * 1024,
            writer_buffer_memory_size: 1024 * 1024,
            ..Config::default()
        };
        let accumulator = RecordAccumulator::new(config, disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let cluster = Arc::new(build_cluster(&table_path, 1, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);

        let server = cluster.get_tablet_server(1).expect("server");
        let nodes = HashSet::from([server.clone()]);
        for _ in 0..3 {
            accumulator.append(&record, 0, &cluster, false).unwrap();
            assert_eq!(*accumulator.memory_limiter.state.lock(), target as usize);

            let mut drained = accumulator
                .drain(cluster.clone(), &nodes, 1024 * 1024)
                .unwrap();
            let mut batches = drained.remove(&1).expect("drained batches");
            let batch = batches.pop().expect("batch");
            accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
        }
    }

    fn partitioned_table(
        table_buckets: i32,
        bucket_key: bool,
    ) -> (Arc<crate::metadata::TableInfo>, Arc<PhysicalTablePath>) {
        let table_path = TablePath::new("db".to_string(), "parts".to_string());
        let schema = Schema::builder()
            .column("id", DataTypes::int())
            .column("p", DataTypes::string())
            .build()
            .expect("schema");
        let bucket_keys = if bucket_key {
            vec!["id".to_string()]
        } else {
            vec![]
        };
        let descriptor = TableDescriptor::builder()
            .schema(schema)
            .partitioned_by(vec!["p"])
            .distributed_by(Some(table_buckets), bucket_keys)
            .build()
            .expect("descriptor");
        let table_info = TableInfo::of(table_path.clone(), 1, 1, descriptor, 0, 0);
        let partition_path =
            PhysicalTablePath::of_partitioned(Arc::new(table_path), Some("p1".to_string()));
        (Arc::new(table_info), Arc::new(partition_path))
    }

    fn partitioned_cluster(
        table_info: &crate::metadata::TableInfo,
        partition_path: &Arc<PhysicalTablePath>,
        partition_buckets: Option<i32>,
    ) -> Arc<Cluster> {
        partitioned_cluster_with_id(table_info, partition_path, 10, partition_buckets)
    }

    fn partitioned_cluster_with_id(
        table_info: &crate::metadata::TableInfo,
        partition_path: &Arc<PhysicalTablePath>,
        partition_id: PartitionId,
        partition_buckets: Option<i32>,
    ) -> Arc<Cluster> {
        let server = ServerNode::new(
            1,
            "127.0.0.1".to_string(),
            9092,
            crate::cluster::ServerType::TabletServer,
        );
        let mut locations_by_path = HashMap::new();
        let mut partitions = HashMap::new();
        let mut bucket_counts = HashMap::new();
        if let Some(buckets) = partition_buckets {
            let locations: Vec<BucketLocation> = (0..buckets)
                .map(|bucket_id| {
                    BucketLocation::new(
                        TableBucket::new_with_partition(
                            table_info.table_id,
                            Some(partition_id),
                            bucket_id,
                        ),
                        Some(server.clone()),
                        Arc::clone(partition_path),
                    )
                })
                .collect();
            locations_by_path.insert(Arc::clone(partition_path), locations);
            partitions.insert(Arc::clone(partition_path), partition_id);
            bucket_counts.insert(TableOrPartition::Partition(partition_id), buckets);
        }
        Arc::new(Cluster::new(
            None,
            HashMap::from([(server.id(), server)]),
            locations_by_path,
            HashMap::from([(table_info.table_path.clone(), table_info.table_id)]),
            HashMap::from([(table_info.table_path.clone(), table_info.clone())]),
            partitions,
            bucket_counts,
        ))
    }

    fn partition_row() -> GenericRow<'static> {
        GenericRow {
            values: vec![Datum::Int32(1), Datum::String("p1".into())],
        }
    }

    #[test]
    fn provisional_hash_routing_fails_when_the_partition_count_differs() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(8, true);
        let cold = partitioned_cluster(&table_info, &partition_path, None);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let row = partition_row();
        let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);

        assert_eq!(
            accumulator.routing_bucket_count(&partition_path, &record.table_info, &cold)?,
            8
        );
        let handle = accumulator
            .append(&record, 1, &cold, false)?
            .result_handle
            .expect("appended");

        accumulator.ready(&warm)?;

        assert_eq!(
            accumulator.routing_bucket_count(&partition_path, &record.table_info, &warm)?,
            4
        );
        assert!(matches!(
            handle.wait().now_or_never().expect("failed by ready")?,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::InvalidBucketRouting.code()
        ));
        assert!(!accumulator.has_undrained());
        assert!(!accumulator.has_incomplete());
        Ok(())
    }

    #[test]
    fn provisional_keyless_routing_is_relabelled_when_its_buckets_still_exist() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(8, false);
        let cold = partitioned_cluster(&table_info, &partition_path, None);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let row = partition_row();
        let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);
        accumulator.append(&record, 3, &cold, false)?;

        accumulator.ready(&warm)?;
        let nodes = HashSet::from([warm.get_tablet_server(1).expect("server").clone()]);
        let mut drained = accumulator.drain(Arc::clone(&warm), &nodes, 1024 * 1024)?;

        let batch = drained.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(batch.table_bucket.bucket_id(), 3);
        assert_eq!(batch.write_batch.routing_bucket_count(), Some(4));
        Ok(())
    }

    #[test]
    fn provisional_keyless_routing_fails_when_a_bucket_disappears() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(8, false);
        let cold = partitioned_cluster(&table_info, &partition_path, None);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let row = partition_row();
        let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);
        let in_range = accumulator
            .append(&record, 1, &cold, false)?
            .result_handle
            .expect("appended");
        let out_of_range = accumulator
            .append(&record, 6, &cold, false)?
            .result_handle
            .expect("appended");

        accumulator.ready(&warm)?;

        for handle in [in_range, out_of_range] {
            assert!(matches!(
                handle.wait().now_or_never().expect("failed by ready")?,
                Err(broadcast::Error::WriteFailed { code, .. })
                    if code == FlussError::InvalidBucketRouting.code()
            ));
        }
        Ok(())
    }

    #[test]
    fn append_with_a_stale_bucket_count_appends_nothing() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(8, true);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let row = partition_row();
        let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);
        assert_eq!(
            accumulator.routing_bucket_count(&partition_path, &record.table_info, &warm)?,
            4
        );

        let result = accumulator.append_with_bucket_count(&record, 5, 8, &warm, false)?;

        assert!(result.routing_changed);
        assert!(result.result_handle.is_none());
        assert!(!accumulator.has_undrained());
        Ok(())
    }

    #[test]
    fn drain_waits_for_the_routing_count_to_resolve() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(4, false);
        let cold = partitioned_cluster(&table_info, &partition_path, None);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let row = partition_row();
        let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);
        accumulator.append(&record, 0, &cold, false)?;

        let nodes = HashSet::from([warm.get_tablet_server(1).expect("server").clone()]);
        assert!(
            accumulator
                .drain(Arc::clone(&warm), &nodes, 1024 * 1024)?
                .is_empty()
        );

        accumulator.ready(&warm)?;
        let mut drained = accumulator.drain(warm, &nodes, 1024 * 1024)?;
        let batch = drained.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(batch.write_batch.routing_bucket_count(), Some(4));
        Ok(())
    }

    #[test]
    fn a_recreated_partition_relabels_keyless_batches_with_its_count() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(8, false);
        let dropped = partitioned_cluster_with_id(&table_info, &partition_path, 10, Some(4));
        let recreated = partitioned_cluster_with_id(&table_info, &partition_path, 11, Some(8));
        let row = partition_row();
        let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);
        accumulator.append(&record, 1, &dropped, false)?;
        accumulator.ready(&dropped)?;

        accumulator.ready(&recreated)?;
        let nodes = HashSet::from([recreated.get_tablet_server(1).expect("server").clone()]);
        let mut drained = accumulator.drain(Arc::clone(&recreated), &nodes, 1024 * 1024)?;

        let batch = drained.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(batch.table_bucket.partition_id(), Some(11));
        assert_eq!(batch.write_batch.routing_bucket_count(), Some(8));
        Ok(())
    }

    #[test]
    fn a_recreated_partition_fails_keyed_batches_routed_with_the_old_count() -> Result<()> {
        for recover_enabled in [false, true] {
            let accumulator = if recover_enabled {
                let manager = Arc::new(IdempotenceManager::new(true, 5, true));
                manager.set_writer_id(100);
                RecordAccumulator::new(
                    Config {
                        writer_recover_on_out_of_order_sequence: true,
                        ..Config::default()
                    },
                    manager,
                )
            } else {
                RecordAccumulator::new(Config::default(), disabled_idempotence())
            };
            let (table_info, partition_path) = partitioned_table(8, true);
            let dropped = partitioned_cluster_with_id(&table_info, &partition_path, 10, Some(4));
            let recreated = partitioned_cluster_with_id(&table_info, &partition_path, 11, Some(8));
            let row = partition_row();
            let record = WriteRecord::for_append(table_info, Arc::clone(&partition_path), 1, &row);
            let handle = accumulator
                .append(&record, 1, &dropped, false)?
                .result_handle
                .expect("appended");
            accumulator.ready(&dropped)?;

            accumulator.ready(&recreated)?;
            let result = handle.wait().now_or_never().expect("failed by ready")?;
            assert_eq!(
                handle.result(result).unwrap_err().api_error(),
                Some(FlussError::InvalidBucketRouting)
            );
            assert!(!accumulator.has_fatal_error());
            assert!(!accumulator.has_incomplete());
            assert_eq!(
                accumulator.routing_bucket_count(
                    &partition_path,
                    &record.table_info,
                    &recreated
                )?,
                8
            );
        }
        Ok(())
    }

    #[test]
    fn non_partitioned_routing_resolves_again_after_invalidation() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let cluster = Arc::new(build_cluster(&table_path, 1, 2));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let table_info = Arc::new(build_table_info(table_path, 1, 2));
        let record = WriteRecord::for_append(table_info, Arc::clone(&physical_table_path), 1, &row);
        accumulator.append(&record, 1, &cluster, false)?;

        // The server rejected a batch's routing.
        accumulator.invalidate_routing(&physical_table_path);
        accumulator.ready(&cluster)?;
        let nodes = HashSet::from([cluster.get_tablet_server(1).expect("server").clone()]);
        let mut drained = accumulator.drain(cluster, &nodes, 1024 * 1024)?;

        let batch = drained.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(batch.write_batch.routing_bucket_count(), Some(2));
        Ok(())
    }

    #[test]
    fn a_recreated_table_routes_its_first_write_with_its_own_count() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let dropped = Arc::new(build_cluster(&table_path, 1, 1));
        let dropped_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let dropped_record =
            WriteRecord::for_append(dropped_info, Arc::clone(&physical_table_path), 1, &row);
        let dropped_handle = accumulator
            .append(&dropped_record, 0, &dropped, false)?
            .result_handle
            .expect("appended");

        let recreated = Arc::new(build_cluster(&table_path, 2, 2));
        // Keyed, so re-resolving fails every batch routed with the old count; the dropped
        // table's batch must still be left alone.
        let recreated_info = {
            let descriptor = TableDescriptor::builder()
                .schema(
                    Schema::builder()
                        .column("id", DataTypes::int())
                        .build()
                        .expect("schema"),
                )
                .distributed_by(Some(2), vec!["id".to_string()])
                .build()
                .expect("descriptor");
            Arc::new(TableInfo::of(table_path, 2, 1, descriptor, 0, 0))
        };
        assert_eq!(
            accumulator.routing_bucket_count(&physical_table_path, &recreated_info, &recreated)?,
            2
        );
        // The dropped table's batch is left for `drain`.
        assert!(dropped_handle.wait().now_or_never().is_none());

        let record =
            WriteRecord::for_append(recreated_info, Arc::clone(&physical_table_path), 1, &row);
        let result = accumulator.append_with_bucket_count(&record, 1, 2, &recreated, false)?;
        assert!(!result.routing_changed);
        Ok(())
    }

    #[test]
    fn a_recreated_partitioned_table_routes_with_its_default_count() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (dropped_info, partition_path) = partitioned_table(8, true);
        let dropped = partitioned_cluster(&dropped_info, &partition_path, Some(4));
        assert_eq!(
            accumulator.routing_bucket_count(&partition_path, &dropped_info, &dropped)?,
            4
        );

        let mut recreated_info = dropped_info.as_ref().clone();
        recreated_info.table_id = 2;
        assert_eq!(
            accumulator.routing_bucket_count(&partition_path, &recreated_info, &dropped)?,
            8
        );
        Ok(())
    }

    #[test]
    fn failed_writes_of_a_recreated_table_leave_no_partition_to_refresh() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (dropped_info, partition_path) = partitioned_table(4, false);
        let dropped = partitioned_cluster(&dropped_info, &partition_path, Some(4));
        accumulator.routing_bucket_count(&partition_path, &dropped_info, &dropped)?;

        let mut recreated_info = dropped_info.as_ref().clone();
        recreated_info.table_id = 2;
        let recreated_info = Arc::new(recreated_info);
        let recreated = partitioned_cluster(&recreated_info, &partition_path, None);
        let row = partition_row();
        let record = WriteRecord::for_append(
            Arc::clone(&recreated_info),
            Arc::clone(&partition_path),
            1,
            &row,
        );
        accumulator.append(&record, 0, &recreated, false)?;
        assert!(
            accumulator
                .ready(&recreated)?
                .unknown_leader_tables
                .contains(&partition_path)
        );

        accumulator.fail_queued_batches_for_partition(
            &partition_path,
            Some(recreated_info.table_id),
            broadcast::Error::WriteFailed {
                code: FlussError::PartitionSpecInvalidException.code(),
                message: "creating the partition failed".to_string(),
            },
        );
        assert!(
            !accumulator
                .ready(&recreated)?
                .unknown_leader_tables
                .contains(&partition_path)
        );
        Ok(())
    }

    #[test]
    fn appends_racing_resolution_never_drain_with_the_provisional_count() -> Result<()> {
        const RECORDS: usize = 50;
        for _ in 0..300 {
            let accumulator = Arc::new(RecordAccumulator::new(
                Config::default(),
                disabled_idempotence(),
            ));
            let (table_info, partition_path) = partitioned_table(8, false);
            let cold = partitioned_cluster(&table_info, &partition_path, None);
            let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
            let producer = {
                let (accumulator, partition_path, cold) = (
                    Arc::clone(&accumulator),
                    Arc::clone(&partition_path),
                    Arc::clone(&cold),
                );
                std::thread::spawn(move || -> Result<Vec<crate::client::ResultHandle>> {
                    let assigner = StickyBucketAssigner::new(Arc::clone(&partition_path));
                    let row = partition_row();
                    let record = WriteRecord::for_append(table_info, partition_path, 1, &row);
                    let mut handles = Vec::with_capacity(RECORDS);
                    while handles.len() < RECORDS {
                        let path = &record.physical_table_path;
                        let count =
                            accumulator.routing_bucket_count(path, &record.table_info, &cold)?;
                        let bucket = assigner.assign_bucket(None, &cold, count)?;
                        let result = accumulator
                            .append_with_bucket_count(&record, bucket, count, &cold, false)?;
                        if let Some(handle) = result.result_handle {
                            handles.push(handle);
                        }
                    }
                    Ok(handles)
                })
            };
            accumulator.ready(&warm)?;
            let handles = producer.join().expect("producer")?;
            accumulator.ready(&warm)?;

            let nodes = HashSet::from([warm.get_tablet_server(1).expect("server").clone()]);
            let mut drained_records = 0;
            // A drain takes one batch per bucket, and a bucket can hold several.
            loop {
                let batches: Vec<_> = accumulator
                    .drain(Arc::clone(&warm), &nodes, i32::MAX)?
                    .into_values()
                    .flatten()
                    .collect();
                if batches.is_empty() {
                    break;
                }
                for batch in batches {
                    assert_eq!(batch.write_batch.routing_bucket_count(), Some(4));
                    assert!(batch.table_bucket.bucket_id() < 4);
                    drained_records += batch.write_batch.record_count() as usize;
                }
            }
            let failed = handles
                .into_iter()
                .filter(|handle| {
                    matches!(
                        handle.wait().now_or_never(),
                        Some(Ok(Err(broadcast::Error::WriteFailed { code: 74, .. })))
                    )
                })
                .count();
            assert_eq!(drained_records + failed, RECORDS);
        }
        Ok(())
    }

    #[test]
    fn a_table_recreated_with_a_bucket_key_never_relabels_its_keyed_batches() -> Result<()> {
        for _ in 0..2000 {
            let accumulator = Arc::new(RecordAccumulator::new(
                Config::default(),
                disabled_idempotence(),
            ));
            let (dropped_info, partition_path) = partitioned_table(8, false);
            let mut recreated_info = partitioned_table(8, true).0.as_ref().clone();
            recreated_info.table_id = 2;
            let recreated_info = Arc::new(recreated_info);
            let cold = partitioned_cluster(&dropped_info, &partition_path, None);
            let warm = partitioned_cluster(&recreated_info, &partition_path, Some(16));
            accumulator.routing_bucket_count(&partition_path, &dropped_info, &cold)?;
            let producer = {
                let (accumulator, partition_path, warm) = (
                    Arc::clone(&accumulator),
                    Arc::clone(&partition_path),
                    Arc::clone(&warm),
                );
                std::thread::spawn(move || -> Result<(i32, crate::client::ResultHandle)> {
                    let row = partition_row();
                    let record = WriteRecord::for_append(recreated_info, partition_path, 1, &row);
                    loop {
                        let path = &record.physical_table_path;
                        let count =
                            accumulator.routing_bucket_count(path, &record.table_info, &warm)?;
                        let result = accumulator
                            .append_with_bucket_count(&record, 3, count, &warm, false)?;
                        if let Some(handle) = result.result_handle {
                            return Ok((count, handle));
                        }
                    }
                })
            };
            accumulator.ready(&warm)?;
            let (count, handle) = producer.join().expect("producer")?;
            accumulator.ready(&warm)?;

            // Keyed records hashed with the provisional count are in the wrong bucket for 16.
            if count == 8 {
                assert!(matches!(
                    handle.wait().now_or_never(),
                    Some(Ok(Err(broadcast::Error::WriteFailed { code: 74, .. })))
                ));
            } else {
                assert_eq!(count, 16);
            }
        }
        Ok(())
    }

    fn append_with_full_buffer(
        while_waiting: impl FnOnce(&RecordAccumulator, &Arc<Cluster>) -> Result<()>,
    ) -> Result<RecordAppendResult> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(8, false);
        let cold = partitioned_cluster(&table_info, &partition_path, None);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let result = std::thread::scope(|scope| {
            let permit = accumulator
                .memory_limiter
                .acquire(accumulator.buffer_total_bytes())?;
            let producer = scope.spawn(|| {
                let row = partition_row();
                let record = WriteRecord::for_append(table_info, partition_path, 1, &row);
                accumulator.append(&record, 0, &cold, false)
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while accumulator.buffer_waiting_threads() == 0 {
                assert!(Instant::now() < deadline, "append did not block on memory");
                std::thread::yield_now();
            }

            while_waiting(&accumulator, &warm)?;
            drop(permit);
            producer.join().expect("producer")
        });
        assert!(!accumulator.has_undrained());
        assert!(!accumulator.has_incomplete());
        assert_eq!(
            accumulator.buffer_available_bytes(),
            accumulator.buffer_total_bytes()
        );
        result
    }

    #[test]
    fn an_append_waiting_for_memory_checks_the_routing_count_again() -> Result<()> {
        let result = append_with_full_buffer(|accumulator, warm| {
            accumulator.ready(warm)?;
            Ok(())
        })?;
        assert!(result.routing_changed);
        Ok(())
    }

    #[test]
    fn an_append_waiting_for_memory_fails_when_closed() {
        let result = append_with_full_buffer(|accumulator, _| {
            accumulator.close();
            Ok(())
        });
        assert!(matches!(result, Err(Error::WriterClosed { .. })));
    }

    #[test]
    fn non_partitioned_routing_uses_the_table_bucket_count() -> Result<()> {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster = build_cluster(&table_path, 1, 3);
        let table_info = build_table_info(table_path.clone(), 1, 3);
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        assert_eq!(
            accumulator.routing_bucket_count(&physical_table_path, &table_info, &cluster)?,
            3
        );
        Ok(())
    }

    #[tokio::test]
    async fn drain_fails_a_retried_batch_only_once_its_partition_is_re_created() -> Result<()> {
        for recover_enabled in [false, true] {
            let idempotence = Arc::new(IdempotenceManager::new(true, 5, recover_enabled));
            idempotence.set_writer_id(42);
            let accumulator = RecordAccumulator::new(
                Config {
                    writer_recover_on_out_of_order_sequence: recover_enabled,
                    ..Config::default()
                },
                Arc::clone(&idempotence),
            );
            let (table_info, partition_path) = partitioned_table(1, false);
            let row = partition_row();
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                Arc::clone(&partition_path),
                1,
                &row,
            );
            let sequenced = partitioned_cluster_with_id(&table_info, &partition_path, 11, Some(1));
            let nodes = HashSet::from([sequenced.get_tablet_server(1).expect("server").clone()]);
            let drain_one = |cluster: &Arc<Cluster>| -> Result<(ReadyWriteBatch, ResultHandle)> {
                let handle = accumulator
                    .append(&record, 0, cluster, false)?
                    .result_handle
                    .expect("handle");
                let mut sent = accumulator.drain(Arc::clone(cluster), &nodes, i32::MAX)?;
                Ok((
                    sent.remove(&1).expect("drained").pop().expect("batch"),
                    handle,
                ))
            };
            if recover_enabled {
                let (first, first_handle) = drain_one(&sequenced)?;
                idempotence.handle_completed_batch(
                    &first.table_bucket,
                    first.write_batch.batch_id(),
                    42,
                );
                first.write_batch.complete(Ok(()));
                accumulator.remove_incomplete_batches(first.write_batch.batch_id());
                first_handle.wait().await?.unwrap();
            }
            let (retried, retried_handle) = drain_one(&sequenced)?;
            let old_bucket = retried.table_bucket.clone();
            if recover_enabled {
                assert!(idempotence.request_writer_id_recovery(
                    &retried.table_bucket,
                    &retried.write_batch,
                    FlussError::OutOfOrderSequenceException,
                    "expired".to_string(),
                ));
            }
            accumulator.re_enqueue(retried);
            if recover_enabled {
                idempotence.complete_writer_id_recovery(99).unwrap();
            }

            let stale = partitioned_cluster_with_id(&table_info, &partition_path, 10, Some(1));
            accumulator.ready(&stale)?;
            assert!(accumulator.drain(stale, &nodes, i32::MAX)?.is_empty());
            assert!(retried_handle.wait().now_or_never().is_none());

            let re_created = partitioned_cluster_with_id(&table_info, &partition_path, 12, Some(1));
            accumulator.append(&record, 0, &re_created, false)?;
            accumulator.ready(&re_created)?;
            assert!(
                accumulator
                    .drain(Arc::clone(&re_created), &nodes, i32::MAX)?
                    .is_empty()
            );
            let result = tokio::time::timeout(Duration::from_secs(10), retried_handle.wait())
                .await
                .expect("the retried write must be failed")?;
            assert!(matches!(
                result,
                Err(broadcast::Error::WriteFailed { code, .. })
                    if code == FlussError::PartitionNotExists.code()
            ));
            assert_eq!(idempotence.in_flight_count(&old_bucket), 0);
            assert!(!accumulator.has_fatal_error());

            let mut drained = accumulator.drain(Arc::clone(&re_created), &nodes, i32::MAX)?;
            let batch = drained.remove(&1).expect("drained").pop().expect("batch");
            assert_eq!(batch.table_bucket.partition_id(), Some(12));
            assert_eq!(batch.write_batch.batch_sequence(), 0);
            if recover_enabled {
                assert_eq!(batch.write_batch.writer_id(), 99);
                idempotence.handle_completed_batch(
                    &batch.table_bucket,
                    batch.write_batch.batch_id(),
                    99,
                );
                batch.write_batch.complete(Ok(()));
                accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
                let (next, _) = drain_one(&re_created)?;
                assert!(idempotence.request_writer_id_recovery(
                    &next.table_bucket,
                    &next.write_batch,
                    FlussError::OutOfOrderSequenceException,
                    "expired again".to_string(),
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn a_partition_value_containing_the_separator_is_rejected() {
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
        let (table_info, partition_path) = partitioned_table(1, false);
        let cluster = partitioned_cluster(&table_info, &partition_path, None);
        let path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_info.table_path.clone()),
            Some("US$$EU".to_string()),
        ));
        let row = GenericRow {
            values: vec![Datum::Int32(1), Datum::String("US$$EU".into())],
        };
        let record = WriteRecord::for_append(Arc::clone(&table_info), path, 1, &row);

        let error = accumulator
            .append(&record, 0, &cluster, false)
            .err()
            .expect("the write must be rejected");

        assert!(matches!(error, Error::IllegalArgument { .. }), "{error}");
        assert!(!accumulator.has_undrained());
    }

    #[tokio::test]
    async fn failing_a_dropped_partition_keeps_writes_sent_to_a_newer_one() -> Result<()> {
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let accumulator = RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));
        let (table_info, partition_path) = partitioned_table(1, false);
        let row = partition_row();
        let record = WriteRecord::for_append(
            Arc::clone(&table_info),
            Arc::clone(&partition_path),
            1,
            &row,
        );
        let cluster = partitioned_cluster_with_id(&table_info, &partition_path, 20, Some(1));
        let handle = accumulator
            .append(&record, 0, &cluster, false)?
            .result_handle
            .expect("handle");
        let nodes = HashSet::from([cluster.get_tablet_server(1).expect("server").clone()]);
        let mut sent = accumulator.drain(cluster, &nodes, i32::MAX)?;
        accumulator.re_enqueue(sent.remove(&1).expect("drained").pop().expect("batch"));
        let error = || broadcast::Error::WriteFailed {
            code: FlussError::PartitionNotExists.code(),
            message: "dropped".to_string(),
        };

        accumulator.fail_sequenced_batches_for_partition(&partition_path, Some(10), error());
        assert!(handle.wait().now_or_never().is_none());

        accumulator.fail_sequenced_batches_for_partition(&partition_path, Some(20), error());
        let result = tokio::time::timeout(Duration::from_secs(10), handle.wait())
            .await
            .expect("the retried write must be failed")?;
        assert!(matches!(
            result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::PartitionNotExists.code()
        ));
        assert!(!accumulator.has_incomplete());
        Ok(())
    }
}
