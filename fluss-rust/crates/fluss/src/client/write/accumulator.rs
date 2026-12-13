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
    HISTORICAL_PARTITION_VALUE, PhysicalTablePath, ResolvedPartitionSpec, TableBucket, TableInfo,
    TableOrPartition, TablePath,
};
use crate::record::{ArrowBatchConfig, NO_BATCH_SEQUENCE, NO_WRITER_ID};
use crate::util::current_time_ms;
use crate::{BucketId, PartitionId, TableId};
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::DerefMut;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicUsize, Ordering};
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

#[cfg(test)]
type BeforeDrainDequeLockHook = Arc<dyn Fn(&PhysicalTablePath) + Send + Sync>;

#[cfg(test)]
type BeforeRerouteDequeUpdateHook = Arc<dyn Fn(&PhysicalTablePath) + Send + Sync>;

struct ActiveHistoricalBatchGuard {
    flags: Arc<HistoricalTargetFlags>,
}

impl Drop for ActiveHistoricalBatchGuard {
    fn drop(&mut self) {
        let mut state = self.flags.state.lock();
        state.active_historical_batches = state.active_historical_batches.saturating_sub(1);
    }
}

struct IncompleteBatch {
    handle: ResultHandle,
    _permit: MemoryPermit,
    historical_guard: Option<ActiveHistoricalBatchGuard>,
}

#[allow(dead_code)]
pub struct RecordAccumulator {
    config: Config,
    write_batches: DashMap<Arc<PhysicalTablePath>, BucketAndWriteBatches>,
    // batch_id -> incomplete batch tracking (handle, memory permit, optional historical guard)
    incomplete_batches: RwLock<HashMap<i64, IncompleteBatch>>,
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
    /// Number of partition queues currently routing writes to `__historical__`.
    /// Lets `ready` and `get_all_buckets_in_current_node` skip historical scans on normal tables.
    historical_queue_count: AtomicUsize,
    #[cfg(test)]
    before_drain_deque_lock: Mutex<Option<BeforeDrainDequeLockHook>>,
    #[cfg(test)]
    before_reroute_deque_update: Mutex<Option<BeforeRerouteDequeUpdateHook>>,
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
            historical_queue_count: AtomicUsize::new(0),
            #[cfg(test)]
            before_drain_deque_lock: Mutex::new(None),
            #[cfg(test)]
            before_reroute_deque_update: Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn set_before_drain_deque_lock_hook(&self, hook: Option<BeforeDrainDequeLockHook>) {
        *self.before_drain_deque_lock.lock() = hook;
    }

    #[cfg(test)]
    fn set_before_reroute_deque_update_hook(&self, hook: Option<BeforeRerouteDequeUpdateHook>) {
        *self.before_reroute_deque_update.lock() = hook;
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
        is_historical_target: bool,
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
            if last_batch.targets_historical_partition() != is_historical_target {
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
        historical_flags: &HistoricalTargetFlags,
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
        if let Some(target_path) = historical_flags.historical_target_path() {
            batch.reroute_to_historical_target(target_path);
        } else if historical_flags.is_historical_partition_enabled()
            && dq.is_empty()
            && Self::original_partition_may_be_expired(
                physical_table_path,
                &record.table_info,
                jiff::Timestamp::now(),
            )
        {
            // Confirm with the server whether this partition has already retired before sending
            // a fresh unsequenced batch to a possibly stale cached route.
            historical_flags.mark_retirement_check_needed();
        }
        let batch_id = batch.batch_id();

        let result_handle = batch
            .try_append(record)?
            .expect("must append to a new batch");

        let batch_is_closed = batch.is_closed();
        dq.push_back(batch);

        self.incomplete_batches.write().insert(
            batch_id,
            IncompleteBatch {
                handle: result_handle.clone(),
                _permit: permit,
                historical_guard: None,
            },
        );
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
        let cached = self.write_batches.get(physical_table_path).map(|context| {
            (
                context.table_id,
                context.routing.current(),
                context.is_historical_target(),
            )
        });
        match cached {
            Some((table_id, bucket_count, is_historical)) if table_info.table_id <= table_id => {
                if is_historical
                    && self.restore_original_partition_if_recreated(physical_table_path, cluster)
                {
                    return Ok(self
                        .write_batches
                        .get(physical_table_path)
                        .map(|context| context.routing.current())
                        .unwrap_or(table_info.num_buckets));
                }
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
        self.adopt_recreated_table(physical_table_path, table_info)?;
        Ok(self
            .write_batches
            .get(physical_table_path)
            .map(|context| context.routing.current())
            .unwrap_or(table_info.num_buckets))
    }

    /// If a queue previously rerouted to `__historical__` now has a newer live replacement
    /// partition under the original path in the same table, restores its RPC target back to the
    /// original path and clears the historical marker on queued fresh (never-sent) batches.
    ///
    /// Restoration is deferred while any historical batch for this queue is still active
    /// (in flight or queued for retry, including non-idempotent retries without a sequence), so
    /// active batches finish on the shared `__historical__` bucket without leaving a sequence gap
    /// or moving already-sent batches to the new partition.
    fn restore_original_partition_if_recreated(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        cluster: &Cluster,
    ) -> bool {
        let Some(replacement_partition_id) = cluster.get_partition_id(physical_table_path) else {
            return false;
        };
        let table_path = physical_table_path.get_table_path();
        let Some(cluster_table_id) = cluster.get_table_id(table_path) else {
            return false;
        };
        let cluster_generation = cluster.snapshot_generation();
        let (table_id, previous_target_partition_id, routing, flags, target_generation) = {
            let Some(mut context) = self.write_batches.get_mut(physical_table_path) else {
                return false;
            };
            if !context
                .historical_target
                .is_recreated_partition(replacement_partition_id, cluster_generation)
                || context.table_id != cluster_table_id
            {
                return false;
            }
            let Some(target_generation) = context
                .historical_target
                .try_restore_original(Arc::clone(physical_table_path), cluster_generation)
            else {
                return false;
            };
            self.historical_queue_count.fetch_sub(1, Ordering::AcqRel);
            let previous_target_partition_id = context.partition_id;
            context.partition_id = Some(replacement_partition_id);
            context.routing.invalidate();
            (
                context.table_id,
                previous_target_partition_id,
                Arc::clone(&context.routing),
                Arc::clone(&context.historical_target.flags),
                target_generation,
            )
        };

        if let Some(bucket_count) =
            cluster.bucket_count(TableOrPartition::Partition(replacement_partition_id))
        {
            self.resolve_routing_for_route(
                physical_table_path,
                &routing,
                bucket_count,
                table_id,
                Some((&flags, target_generation)),
            );
        }

        let deques: Vec<Arc<Mutex<VecDeque<WriteBatch>>>> = self
            .write_batches
            .get(physical_table_path)
            .map(|context| context.batches.values().cloned().collect())
            .unwrap_or_default();
        let mut restored_batches = 0usize;
        let mut superseded = false;
        for dq in deques {
            let mut dq_guard = dq.lock();
            let route = flags.state.lock();
            if route.route_generation != target_generation || route.is_historical_target() {
                superseded = true;
                break;
            }
            for batch in dq_guard.iter_mut() {
                if batch.table_id() == table_id && batch.targets_historical_partition() {
                    debug_assert!(
                        !batch.has_batch_sequence() && batch.attempts() == 0,
                        "restoration must be deferred while active historical batches exist"
                    );
                    batch.clear_historical_partition();
                    restored_batches += 1;
                }
            }
        }
        if !superseded {
            log::debug!(
                "Restored write route for partition {} (table_id={}, previous_target_partition_id={:?}, replacement_partition_id={}, restored_batches={}).",
                physical_table_path.as_ref(),
                table_id,
                previous_target_partition_id,
                replacement_partition_id,
                restored_batches
            );
        }
        true
    }

    /// Moves the write context to a table recreated under the same path before any of its
    /// records is routed with the dropped table's bucket count. Batches of the dropped table
    /// are left for `drain`, which fails them.
    fn adopt_recreated_table(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        table_info: &TableInfo,
    ) -> Result<()> {
        let historical_partition_enabled = table_info
            .get_table_config()
            .is_historical_partition_enabled()?;
        let routing = {
            let Some(mut context) = self.write_batches.get_mut(physical_table_path) else {
                return Ok(());
            };
            if table_info.table_id <= context.table_id {
                return Ok(());
            }
            context.table_id = table_info.table_id;
            context.has_bucket_key = table_info.has_bucket_key();
            context.partition_id = None;
            let was_historical = context.historical_target.reset_for_table(
                Arc::clone(physical_table_path),
                historical_partition_enabled,
            );
            if was_historical {
                self.historical_queue_count.fetch_sub(1, Ordering::AcqRel);
            }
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
        Ok(())
    }

    fn new_context(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        cluster: &Cluster,
    ) -> Result<BucketAndWriteBatches> {
        let table_info = cluster.get_table(physical_table_path.get_table_path())?;
        let table_bucket_count = cluster
            .bucket_count(TableOrPartition::Table(table_info.table_id))
            .unwrap_or(table_info.num_buckets);
        let historical_partition_enabled = table_info
            .get_table_config()
            .is_historical_partition_enabled()?;
        if !table_info.is_partitioned() {
            return Ok(BucketAndWriteBatches::new(
                table_info.table_id,
                false,
                None,
                HistoricalTargetState::for_original(
                    Arc::clone(physical_table_path),
                    historical_partition_enabled,
                    false,
                ),
                BucketRouting::resolved(table_bucket_count),
                table_info.has_bucket_key(),
                &self.config,
            ));
        }
        if let Some(partition_name) = physical_table_path.get_partition_name() {
            if partition_name == HISTORICAL_PARTITION_VALUE {
                return Err(Error::IllegalArgument {
                    message: format!(
                        "Partition value '{HISTORICAL_PARTITION_VALUE}' is reserved for internal historical partition routing."
                    ),
                });
            }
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
        let needs_retirement_check = historical_partition_enabled
            && partition_id.is_some()
            && Self::original_partition_may_be_expired(
                physical_table_path,
                table_info,
                jiff::Timestamp::now(),
            );
        Ok(BucketAndWriteBatches::new(
            table_info.table_id,
            true,
            partition_id,
            HistoricalTargetState::for_original(
                Arc::clone(physical_table_path),
                historical_partition_enabled,
                needs_retirement_check,
            ),
            routing,
            table_info.has_bucket_key(),
            &self.config,
        ))
    }

    pub(crate) fn original_partition_may_be_expired(
        physical_table_path: &PhysicalTablePath,
        table_info: &TableInfo,
        now: jiff::Timestamp,
    ) -> bool {
        let Some(partition_name) = physical_table_path.get_partition_name() else {
            return false;
        };
        table_info
            .get_table_config()
            .get_auto_partition_strategy()
            .may_be_expired_partition(partition_name, now)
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
        let physical_table_path = &record.physical_table_path;
        let (dq, routing, compression_ratio_estimator, dynamic_target, historical_flags) = {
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
                Arc::clone(&bucket_and_batches.historical_target.flags),
            )
        };

        let mut dq_guard = dq.lock();
        // Under the deque lock, so `resolve_routing` sees every batch built with an older count.
        if routing.current() != bucket_count {
            return Ok(RecordAppendResult::routing_changed());
        }
        if let Some(append_result) = self.try_append(
            record,
            bucket_count,
            historical_flags.is_historical_target(),
            &mut dq_guard,
        )? {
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
        let permit = self
            .memory_limiter
            .acquire_within(alloc_size, record.submit_deadline)?;

        // Re-acquire dq lock after memory is available
        let mut dq_guard = dq.lock();
        if routing.current() != bucket_count {
            return Ok(RecordAppendResult::routing_changed());
        }
        // Re-try: another thread may have created a batch while we waited
        if let Some(append_result) = self.try_append(
            record,
            bucket_count,
            historical_flags.is_historical_target(),
            &mut dq_guard,
        )? {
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
            &historical_flags,
        )
    }

    pub fn ready(&self, cluster: &Arc<Cluster>) -> Result<ReadyCheckResult> {
        let now = current_time_ms();
        self.throttle_expiry_ms.retain(|_, expiry| *expiry > now);
        self.retry_backoff_expiry_ms
            .retain(|_, expiry| *expiry > now);

        if self.historical_queue_count.load(Ordering::Acquire) > 0 {
            let cluster_generation = cluster.snapshot_generation();
            let recreated_historical_paths: Vec<Arc<PhysicalTablePath>> = self
                .write_batches
                .iter()
                .filter_map(|entry| {
                    let context = entry.value();
                    if !context.is_historical_target() {
                        return None;
                    }
                    if cluster.get_table_id(entry.key().get_table_path()) == Some(context.table_id)
                        && cluster.get_partition_id(entry.key()).is_some_and(|pid| {
                            context
                                .historical_target
                                .is_recreated_partition(pid, cluster_generation)
                        })
                    {
                        Some(Arc::clone(entry.key()))
                    } else {
                        context
                            .historical_target
                            .flags
                            .clear_stale_pending_restore(cluster_generation);
                        None
                    }
                })
                .collect();
            for path in recreated_historical_paths {
                self.restore_original_partition_if_recreated(&path, cluster);
            }
        }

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
                let (is_historical_target, pending_restore, needs_retirement_check) =
                    context.historical_target.flags.snapshot_for_ready();
                ReadyEntry {
                    physical_table_path: Arc::clone(entry.key()),
                    target_path: Arc::clone(&context.historical_target.target_path),
                    is_historical_target,
                    pending_restore,
                    needs_retirement_check,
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
        let target_path = &entry.target_path;
        let is_partitioned_table = target_path.get_partition_name().is_some();
        let partition_id = &mut entry.partition_id;

        // Nothing is queued, e.g. after its batches failed, so there is nothing to refresh for.
        let has_queued_batches = |bucket_batches: &BucketBatches| {
            bucket_batches
                .iter()
                .any(|(_, batch)| !batch.lock().is_empty())
        };

        if entry.needs_retirement_check && !entry.is_historical_target {
            if has_queued_batches(&entry.bucket_batches) {
                unknown_leader_tables.insert(Arc::clone(physical_table_path));
            }
            return Ok(next_delay);
        }

        // First check this table has partitionId.
        let current_partition_id = if is_partitioned_table {
            cluster.get_partition_id(target_path)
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
                if context.historical_target.target_path == *target_path {
                    context.partition_id = *partition_id;
                }
            }
        }
        if is_partitioned_table && partition_id.is_none() {
            if !has_queued_batches(&entry.bucket_batches) {
                return Ok(next_delay);
            }
            log::debug!(
                "Partition does not exist for {}, bucket will not be set to ready",
                target_path.as_ref()
            );

            // The sender's refresh finds the partition, creates it, reroutes it, or fails its batches.
            unknown_leader_tables.insert(Arc::clone(target_path));
            return Ok(next_delay);
        }

        // Resolved even when nothing is queued, so later appends route with the right count.
        if !entry.routing.is_resolved() {
            let resolved =
                cluster
                    .get_table_id(target_path.get_table_path())
                    .and_then(|table_id| {
                        cluster
                            .bucket_count(TableOrPartition::of(table_id, *partition_id))
                            .or_else(|| {
                                if entry.is_historical_target {
                                    cluster
                                        .opt_get_table(target_path.get_table_path())
                                        .map(|table| table.num_buckets)
                                } else {
                                    None
                                }
                            })
                            .map(|bucket_count| (table_id, bucket_count))
                    });
            let Some((table_id, bucket_count)) = resolved else {
                if has_queued_batches(&entry.bucket_batches) {
                    unknown_leader_tables.insert(Arc::clone(target_path));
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
            if Self::should_hold_for_restore(
                entry.is_historical_target,
                entry.pending_restore,
                batch,
            ) {
                continue;
            }
            let waited_time_ms = batch.waited_time_ms(current_time_ms());
            let deque_size = batch_guard.len();
            let full = deque_size > 1 || batch.is_closed();
            // An evicted table must not stall the check every table shares.
            let Ok(table_bucket) = cluster.get_table_bucket(target_path, bucket_id) else {
                unknown_leader_tables.insert(Arc::clone(target_path));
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
                unknown_leader_tables.insert(Arc::clone(target_path));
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
        self.resolve_routing_for_route(physical_table_path, routing, bucket_count, table_id, None);
    }

    fn resolve_routing_for_route(
        &self,
        physical_table_path: &Arc<PhysicalTablePath>,
        routing: &BucketRouting,
        bucket_count: i32,
        table_id: TableId,
        expected_route: Option<(&HistoricalTargetFlags, u64)>,
    ) {
        let provisional = match expected_route {
            Some((flags, expected_generation)) => {
                let route = flags.state.lock();
                if route.route_generation != expected_generation {
                    return;
                }
                let Some(provisional) = routing.resolve(bucket_count) else {
                    return;
                };
                provisional
            }
            None => {
                let Some(provisional) = routing.resolve(bucket_count) else {
                    return;
                };
                provisional
            }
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
            if let Some((flags, expected_generation)) = expected_route {
                if flags.state.lock().route_generation != expected_generation {
                    break;
                }
            }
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
                self.remove_incomplete_batches(batch.batch_id());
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
        if !self.idempotence_manager.is_writer_id_valid() {
            return true;
        }

        // Use batch_id comparison instead of sequence comparison. After
        // handle_failed_batch adjusts InFlightBatch sequences, the WriteBatch's
        // stored sequence may be stale (re_enqueue syncs it, but this is more
        // robust). Java can compare sequences because resetWriterState mutates
        // the batch directly; Rust uses lightweight InFlightBatch proxies.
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
        let mut last_processed_index = start;

        for _ in 0..buckets.len() {
            let candidate = &buckets[current_index];
            let bucket = &candidate.bucket_location;
            let table_path = bucket.physical_table_path();
            let table_bucket = bucket.table_bucket.clone();
            last_processed_index = current_index;
            current_index = (current_index + 1) % buckets.len();

            // An unresolved routing count or pending historical-retirement check must settle
            // in `ready` before draining a batch and assigning a sequence. Carry the shared flags
            // and re-validate both the retirement flag and the captured route generation under
            // the deque lock before dequeuing.
            let deque_and_flags = self
                .write_batches
                .get(table_path)
                .filter(|bucket_and_write_batches| {
                    bucket_and_write_batches.routing.is_resolved()
                        && !bucket_and_write_batches.needs_retirement_check()
                })
                .and_then(|bucket_and_write_batches| {
                    let historical_flags =
                        Arc::clone(&bucket_and_write_batches.historical_target.flags);
                    bucket_and_write_batches
                        .batches
                        .get(&table_bucket.bucket_id())
                        .cloned()
                        .map(|deque| (deque, historical_flags))
                });

            if let Some((deque, historical_flags)) = deque_and_flags {
                #[cfg(test)]
                if let Some(hook) = self.before_drain_deque_lock.lock().clone() {
                    hook(table_path);
                }
                let mut maybe_batch = None;
                let mut stale_batches = Vec::new();
                let mut dropped_partition_batches = Vec::new();
                let mut hit_max_size = false;
                {
                    let mut batch_lock = deque.lock();
                    let mut route = historical_flags.state.lock();
                    if route.needs_retirement_check()
                        || candidate
                            .expected_route_generation
                            .is_some_and(|expected| route.route_generation != expected)
                        || route.is_historical_target() != candidate.expected_is_historical
                    {
                        continue;
                    }
                    if candidate.expected_is_historical {
                        while batch_lock.front().is_some_and(|batch| {
                            batch.table_id() == table_bucket.table_id()
                                && !batch.targets_historical_partition()
                                && batch.has_batch_sequence()
                        }) {
                            dropped_partition_batches.push(batch_lock.pop_front().unwrap());
                        }
                        if batch_lock.front().is_some_and(|batch| {
                            Self::should_hold_for_restore(true, route.is_pending_restore(), batch)
                        }) {
                            // A newer incarnation of this original partition is already visible;
                            // hold fresh never-sent batches so already-sent historical batches
                            // (including non-idempotent retries) can finish and restore the route
                            // without starvation.
                            continue;
                        }
                        if let Some(front) = batch_lock.front_mut()
                            && front.table_id() == table_bucket.table_id()
                            && !front.targets_historical_partition()
                            && let Some(target_path) = route.historical_target_path.as_ref()
                        {
                            front.reroute_to_historical_target(Arc::clone(target_path));
                        }
                    } else if batch_lock.front().is_some_and(|batch| {
                        batch.table_id() == table_bucket.table_id()
                            && batch.targets_historical_partition()
                    }) {
                        // A concurrent restoration already updated the route generation and is
                        // clearing unsequenced historical markers; defer until the next drain.
                        continue;
                    }
                    let head = batch_lock.front().map(|batch| {
                        (
                            batch.table_id(),
                            Self::sequence_partition_order(batch, &table_bucket),
                        )
                    });
                    if dropped_partition_batches.is_empty()
                        && let Some((head_table_id, head_partition_order)) = head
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
                            continue;
                        } else if head_partition_order.is_gt() {
                            // This snapshot predates the partition a retried batch was sequenced
                            // in, so leave the batch for a cycle with fresher metadata.
                            continue;
                        } else if head_partition_order.is_lt() {
                            // A re-created partition starts its sequences over, so resending these
                            // could be deduplicated against its new batches and silently lost.
                            while batch_lock.front().is_some_and(|batch| {
                                Self::sequence_partition_order(batch, &table_bucket).is_lt()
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
                                hit_max_size = true;
                            } else if !self
                                .should_stop_drain_batches_for_bucket(first_batch, &table_bucket)
                            {
                                let popped = batch_lock.pop_front().unwrap();
                                if candidate.expected_is_historical {
                                    self.mark_active_historical_batch(
                                        popped.batch_id(),
                                        &historical_flags,
                                        &mut route,
                                    );
                                }
                                maybe_batch = Some(popped);
                            }
                        }
                    }
                }
                if hit_max_size {
                    break;
                }

                // Outside the deque lock, so waking a writer never runs under it.
                self.fail_stale_batches(table_path, &table_bucket, stale_batches);
                self.fail_dropped_partition_batches(
                    table_path,
                    &table_bucket,
                    dropped_partition_batches,
                );

                if let Some(ref mut batch) = maybe_batch {
                    // Assign writer state to fresh batches (matching Java's drain loop) and
                    // resync retried batches whose tracked sequence was decremented after a
                    // prior batch on the same physical bucket failed pre-append.
                    let writer_id = if self.idempotence_manager.is_enabled() {
                        self.idempotence_manager.writer_id()
                    } else {
                        NO_WRITER_ID
                    };
                    if writer_id != NO_WRITER_ID {
                        if !batch.has_batch_sequence() {
                            self.idempotence_manager
                                .maybe_update_writer_id(&table_bucket);
                            let seq = self
                                .idempotence_manager
                                .next_sequence_and_increment(&table_bucket);
                            batch.set_writer_state(writer_id, seq);
                            batch.set_sequence_partition_id(table_bucket.partition_id());
                            self.idempotence_manager.add_in_flight_batch(
                                &table_bucket,
                                seq,
                                batch.batch_id(),
                            );
                        } else {
                            self.sync_adjusted_sequence(&table_bucket, batch);
                        }
                    }
                }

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
        }

        // Store the last processed index to maintain round-robin fairness
        {
            let mut nodes_drain_index_guard = self.nodes_drain_index.lock();
            nodes_drain_index_guard.insert(node.id(), last_processed_index);
        }

        Ok(ready)
    }

    fn mark_active_historical_batch(
        &self,
        batch_id: i64,
        flags: &Arc<HistoricalTargetFlags>,
        route: &mut HistoricalRouteState,
    ) {
        if let Some(entry) = self.incomplete_batches.write().get_mut(&batch_id) {
            if entry.historical_guard.is_none() {
                route.active_historical_batches += 1;
                entry.historical_guard = Some(ActiveHistoricalBatchGuard {
                    flags: Arc::clone(flags),
                });
            }
        }
    }

    pub fn remove_incomplete_batches(&self, batch_id: i64) {
        let removed = self.incomplete_batches.write().remove(&batch_id);
        let historical_flags = removed
            .as_ref()
            .and_then(|entry| entry.historical_guard.as_ref())
            .map(|guard| Arc::clone(&guard.flags));
        drop(removed);
        if let Some(flags) = historical_flags {
            let wake_sender = {
                let state = flags.state.lock();
                state.is_pending_restore() && state.active_historical_batches == 0
            };
            if wake_sender {
                self.wakeup_sender();
            }
        }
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

    /// Holds fresh never-sent batches while a historical queue is pending restoration to a
    /// recreated original partition, while allowing already-sent historical retries (both
    /// sequenced idempotent retries and unsequenced non-idempotent retries with `attempts > 0`)
    /// to finish on `__historical__`.
    fn should_hold_for_restore(
        is_historical_target: bool,
        pending_restore: bool,
        batch: &WriteBatch,
    ) -> bool {
        is_historical_target
            && pending_restore
            && !batch.has_batch_sequence()
            && batch.attempts() == 0
    }

    /// Resyncs `batch`'s sequence with `IdempotenceManager`'s adjusted sequence if a prior batch
    /// on the same physical bucket failed pre-append and decremented in-flight sequences.
    pub(crate) fn sync_adjusted_sequence(
        &self,
        table_bucket: &TableBucket,
        batch: &mut WriteBatch,
    ) {
        if self.idempotence_manager.is_enabled()
            && batch.has_batch_sequence()
            && let Some(adjusted_seq) = self
                .idempotence_manager
                .get_adjusted_sequence(table_bucket, batch.batch_id())
            && adjusted_seq != batch.batch_sequence()
        {
            let writer_id = batch.writer_id();
            batch.set_writer_state(writer_id, adjusted_seq);
        }
    }

    pub fn re_enqueue(&self, mut ready_write_batch: ReadyWriteBatch) {
        ready_write_batch.write_batch.re_enqueued();

        // Sync WriteBatch sequence with IdempotenceManager's adjusted sequence.
        // When handle_failed_batch adjusts InFlightBatch sequences (after a prior
        // batch fails), the WriteBatch is not updated in place (unlike Java's
        // resetWriterState). Syncing here keeps queue ordering and drain gates
        // accurate, while drain_batches_for_one_node and Sender::dispatch_node_round
        // resync again in case another batch on the same physical bucket (including
        // another original partition sharing `__historical__`) fails pre-append after
        // this batch was already re-enqueued.
        self.sync_adjusted_sequence(
            &ready_write_batch.table_bucket,
            &mut ready_write_batch.write_batch,
        );

        let dq = self.get_or_create_deque(&ready_write_batch);
        let mut dq_guard = dq.lock();
        if self.idempotence_manager.is_enabled() {
            self.insert_in_sequence_order(&mut dq_guard, ready_write_batch);
        } else {
            dq_guard.push_front(ready_write_batch.write_batch);
        }
    }

    /// Insert a re-enqueued batch in sequence order. Matches Java's
    /// `insertInSequenceOrder`. If the batch is the next expected in-flight,
    /// push to front; otherwise, find the correct sorted position.
    fn insert_in_sequence_order(
        &self,
        dq: &mut VecDeque<WriteBatch>,
        ready_write_batch: ReadyWriteBatch,
    ) {
        debug_assert!(
            ready_write_batch.write_batch.batch_sequence() != NO_BATCH_SEQUENCE,
            "Re-enqueuing a batch without a sequence (batch_id={})",
            ready_write_batch.write_batch.batch_id()
        );
        debug_assert!(
            self.idempotence_manager
                .in_flight_count(&ready_write_batch.table_bucket)
                > 0,
            "Re-enqueuing a batch not tracked in in-flight (batch_id={}, bucket={})",
            ready_write_batch.write_batch.batch_id(),
            ready_write_batch.table_bucket
        );

        if dq.is_empty() {
            dq.push_front(ready_write_batch.write_batch);
            return;
        }

        // If it's the first in-flight batch for its bucket, push to front
        if self.idempotence_manager.is_first_in_flight_batch(
            &ready_write_batch.table_bucket,
            ready_write_batch.write_batch.batch_id(),
        ) {
            dq.push_front(ready_write_batch.write_batch);
            return;
        }

        // Compare retries against one consistent snapshot of live effective sequences in
        // `IdempotenceManager` (also resyncing older queued retries whose cached sequence is
        // stale after a prior batch on the same physical bucket failed pre-append), while always
        // placing retries ahead of fresh never-sent batches.
        let live_sequences = self
            .idempotence_manager
            .in_flight_sequences(&ready_write_batch.table_bucket);
        let mut ready_write_batch = ready_write_batch;
        let batch_seq = live_sequences
            .get(&ready_write_batch.write_batch.batch_id())
            .copied()
            .unwrap_or_else(|| ready_write_batch.write_batch.batch_sequence());
        if batch_seq != ready_write_batch.write_batch.batch_sequence() {
            let writer_id = ready_write_batch.write_batch.writer_id();
            ready_write_batch
                .write_batch
                .set_writer_state(writer_id, batch_seq);
        }
        let mut insert_pos = dq.len();
        for (i, existing) in dq.iter_mut().enumerate() {
            if !existing.has_batch_sequence() {
                insert_pos = i;
                break;
            }
            let existing_seq = live_sequences
                .get(&existing.batch_id())
                .copied()
                .unwrap_or_else(|| existing.batch_sequence());
            if existing_seq != existing.batch_sequence() {
                let writer_id = existing.writer_id();
                existing.set_writer_state(writer_id, existing_seq);
            }
            if existing_seq > batch_seq {
                insert_pos = i;
                break;
            }
        }
        dq.insert(insert_pos, ready_write_batch.write_batch);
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
                let target_state = if ready_write_batch.write_batch.targets_historical_partition() {
                    self.historical_queue_count.fetch_add(1, Ordering::AcqRel);
                    HistoricalTargetState::for_historical(
                        ready_write_batch.write_batch.write_target_path(),
                        true,
                    )
                } else {
                    HistoricalTargetState::for_original(
                        ready_write_batch.write_batch.write_target_path(),
                        false,
                        false,
                    )
                };
                BucketAndWriteBatches::new(
                    ready_write_batch.write_batch.table_id(),
                    is_partitioned_table,
                    partition_id,
                    target_state,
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

    pub fn abort_batches(&self, error: broadcast::Error) {
        self.memory_limiter.close();
        // Complete batches still in deques (not yet drained).
        for mut entry in self.write_batches.iter_mut() {
            for deque in entry.value_mut().batches.values_mut() {
                let mut dq = deque.lock();
                while let Some(batch) = dq.pop_front() {
                    batch.complete(Err(error.clone()));
                }
            }
        }
        // Fail any remaining handles (including in-flight batches that were
        // drained but not yet completed). This is a no-op for handles already
        // completed above via WriteBatch::complete.
        let removed: Vec<IncompleteBatch> = {
            let mut incomplete = self.incomplete_batches.write();
            for entry in incomplete.values() {
                entry.handle.fail(error.clone());
            }
            incomplete.drain().map(|(_, entry)| entry).collect()
        };
        drop(removed);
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

    /// Clears the pending historical-retirement check after refreshed metadata confirmed
    /// `physical_table_path` still exists on the server.
    pub fn clear_retirement_check(&self, physical_table_path: &PhysicalTablePath) {
        if let Some(entry) = self.write_batches.get(physical_table_path) {
            entry.historical_target.clear_retirement_check();
        }
    }

    /// Fails all queued batches whose current RPC target is `target_path` and that belong to a
    /// table dropped before table `table_id` was created under the same path.
    pub fn fail_dropped_table_batches_for_target(
        &self,
        target_path: &PhysicalTablePath,
        table_id: TableId,
    ) {
        let table_path = target_path.get_table_path();
        let failed = self.fail_queued_batches(
            self.write_batches
                .iter_mut()
                .filter(|entry| entry.value().historical_target.target_path.as_ref() == target_path),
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
                "Table {table_path} was dropped and re-created with table_id={table_id}. Failing {failed} pending batches targeting {target_path} for the old table instance."
            );
        }
    }

    /// Fails all queued batches whose current RPC target is `target_path` (matching `table_id`
    /// when given). Used when a `__historical__` partition target itself no longer exists.
    pub fn fail_queued_batches_for_target(
        &self,
        target_path: &PhysicalTablePath,
        table_id: Option<TableId>,
        error: broadcast::Error,
    ) {
        self.fail_queued_batches(
            self.write_batches.iter_mut().filter(|entry| {
                entry.value().historical_target.target_path.as_ref() == target_path
            }),
            |batch| table_id.is_none_or(|table_id| batch.table_id() == table_id),
            error,
        );
    }

    /// Switches `original_path`'s write target to `target.historical_path` (`__historical__`) and
    /// marks its queued unsequenced batches of `target.table_id` as historical. Any queued batch
    /// that already received a sequence for the original partition is failed instead of moved.
    /// Returns `Some(moved_batches)` if this transition remained active through completion, or
    /// `None` if `original_path` is absent, belongs to a different table instance, or was
    /// superseded by a newer route transition before batch updates ran.
    pub fn reroute_queued_writes_to_historical(
        &self,
        original_path: &Arc<PhysicalTablePath>,
        target: HistoricalRerouteTarget,
    ) -> Option<usize> {
        let HistoricalRerouteTarget {
            historical_path,
            table_id,
            retired_partition_id,
            historical_partition_id,
            historical_bucket_count,
            checked_cluster_generation,
        } = target;
        // Require a strictly newer snapshot than the one already verified to have no live
        // original partition before switching, so the checked snapshot cannot immediately undo
        // this transition when `retired_partition_id` is `None`.
        let min_restore_generation = checked_cluster_generation
            .map(|generation| generation.saturating_add(1))
            .unwrap_or_else(Cluster::next_snapshot_generation);
        let (routing, flags, target_generation) = {
            let mut context = self.write_batches.get_mut(original_path)?;
            if context.table_id != table_id {
                return None;
            }
            let retired_partition_id = if context.is_historical_target() {
                context
                    .historical_target
                    .retired_partition_id
                    .max(retired_partition_id)
            } else {
                context.partition_id.max(retired_partition_id)
            };
            context.partition_id = Some(historical_partition_id);
            let (was_historical, target_generation) =
                context.historical_target.switch_to_historical(
                    historical_path,
                    retired_partition_id,
                    min_restore_generation,
                );
            if !was_historical {
                self.historical_queue_count.fetch_add(1, Ordering::AcqRel);
            }
            context.routing.invalidate();
            (
                Arc::clone(&context.routing),
                Arc::clone(&context.historical_target.flags),
                target_generation,
            )
        };

        #[cfg(test)]
        if let Some(hook) = self.before_reroute_deque_update.lock().clone() {
            hook(original_path);
        }

        self.resolve_routing_for_route(
            original_path,
            &routing,
            historical_bucket_count,
            table_id,
            Some((&flags, target_generation)),
        );

        let deques: Vec<Arc<Mutex<VecDeque<WriteBatch>>>> = self
            .write_batches
            .get(original_path)
            .map(|context| context.batches.values().cloned().collect())
            .unwrap_or_default();

        let mut moved_batches = 0;
        let mut sequenced_to_fail = Vec::new();
        let mut superseded = false;
        for dq in deques {
            let mut dq_guard = dq.lock();
            let route = flags.state.lock();
            if route.route_generation != target_generation || !route.is_historical_target() {
                superseded = true;
                break;
            }
            let target_path = route
                .historical_target_path
                .as_ref()
                .expect("historical target path must be set");
            let mut kept = VecDeque::with_capacity(dq_guard.len());
            while let Some(mut batch) = dq_guard.pop_front() {
                if batch.table_id() == table_id {
                    if batch.has_batch_sequence() && !batch.targets_historical_partition() {
                        sequenced_to_fail.push(batch);
                        continue;
                    }
                    if !batch.targets_historical_partition() {
                        batch.reroute_to_historical_target(Arc::clone(target_path));
                        moved_batches += 1;
                    }
                }
                kept.push_back(batch);
            }
            *dq_guard = kept;
        }

        if !sequenced_to_fail.is_empty() {
            let error = broadcast::Error::WriteFailed {
                code: FlussError::PartitionNotExists.code(),
                message: format!(
                    "Partition {original_path} was dropped, so this retried write was not rerouted to the historical partition."
                ),
            };
            self.fail_dequeued_batches(sequenced_to_fail, error);
        }
        if superseded {
            log::debug!(
                "Cancelled stale historical reroute batch updates for {} (table_id={}, retired_partition_id={:?}, historical_partition_id={}) after a newer route transition.",
                original_path.as_ref(),
                table_id,
                retired_partition_id,
                historical_partition_id
            );
            return None;
        }
        Some(moved_batches)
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
        matches_batch: impl Fn(&WriteBatch) -> bool,
        error: broadcast::Error,
    ) -> usize {
        let mut completed_batch_ids = Vec::new();
        for mut entry in entries {
            for deque in entry.batches.values_mut() {
                let stale: Vec<WriteBatch> = {
                    let mut dq = deque.lock();
                    let mut kept = VecDeque::with_capacity(dq.len());
                    let mut stale = Vec::new();
                    while let Some(batch) = dq.pop_front() {
                        if matches_batch(&batch) {
                            stale.push(batch);
                        } else {
                            kept.push_back(batch);
                        }
                    }
                    *dq = kept;
                    stale
                };
                // Outside the deque lock, as the Java accumulator does, so waking
                // a writer never runs under it.
                for batch in stale {
                    completed_batch_ids.push(batch.batch_id());
                    batch.complete(Err(error.clone()));
                    self.release_idempotence_slot(&batch);
                }
            }
        }

        // Drop the completed batches' handles, memory permits, and historical guards outside the map lock.
        let failed = completed_batch_ids.len();
        let removed: Vec<IncompleteBatch> = {
            let mut incomplete = self.incomplete_batches.write();
            completed_batch_ids
                .into_iter()
                .filter_map(|batch_id| incomplete.remove(&batch_id))
                .collect()
        };
        drop(removed);
        failed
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
                "Table {} now resolves to table_id={}, so this write to table_id={} was not sent.",
                table_path.as_ref(),
                table_bucket.table_id(),
                stale_table_id
            ),
        };
        self.fail_dequeued_batches(stale_batches, error);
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
        self.fail_dequeued_batches(batches, error);
    }

    /// Fails batches that `drain` took out of their queue.
    fn fail_dequeued_batches(&self, batches: Vec<WriteBatch>, error: broadcast::Error) {
        for batch in batches {
            if batch.complete(Err(error.clone())) {
                self.release_idempotence_slot(&batch);
                self.remove_incomplete_batches(batch.batch_id());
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
    ) -> Vec<DrainCandidate> {
        let has_historical_queues = self.historical_queue_count.load(Ordering::Acquire) > 0;
        let mut buckets = vec![];
        for (path, bucket_locations) in cluster.get_bucket_locations_by_path() {
            let expected_route_generation = if has_historical_queues {
                match self.write_batches.get(path) {
                    Some(context) => {
                        let (is_historical, route_generation) =
                            context.historical_target.flags.snapshot_for_drain();
                        if is_historical {
                            continue;
                        }
                        Some(route_generation)
                    }
                    None => None,
                }
            } else {
                None
            };
            for bucket_location in bucket_locations {
                if let Some(leader) = bucket_location.leader() {
                    if current.id() == leader.id() {
                        buckets.push(DrainCandidate {
                            bucket_location: bucket_location.clone(),
                            expected_route_generation,
                            expected_is_historical: false,
                        });
                    }
                }
            }
        }

        if !has_historical_queues {
            return buckets;
        }

        // Historical queues stay keyed by their original partition path, while their RPC target
        // `TableBucket` and leader come from the shared `__historical__` partition. Capture the
        // queue's route generation so `drain` defers any candidate invalidated by a concurrent
        // route transition before taking the deque lock.
        for entry in self.write_batches.iter() {
            let context = entry.value();
            let (is_historical, route_generation) =
                context.historical_target.flags.snapshot_for_drain();
            if !is_historical {
                continue;
            }
            let original_path = entry.key();
            for bucket_location in
                cluster.get_available_buckets_for_table_path(&context.historical_target.target_path)
            {
                if let Some(leader) = bucket_location.leader()
                    && current.id() == leader.id()
                    && context
                        .batches
                        .get(&bucket_location.table_bucket.bucket_id())
                        .is_some_and(|dq| !dq.lock().is_empty())
                {
                    buckets.push(DrainCandidate {
                        bucket_location: BucketLocation::new(
                            bucket_location.table_bucket.clone(),
                            Some(leader.clone()),
                            Arc::clone(original_path),
                        ),
                        expected_route_generation: Some(route_generation),
                        expected_is_historical: true,
                    });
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

    /// Returns the active RPC write target paths across all queues (may contain repeated
    /// `__historical__` entries when multiple original partitions route to the same historical
    /// target). Queue ownership stays keyed by the original path while leader discovery and
    /// sequencing follow the target bucket.
    pub fn write_target_paths(&self) -> Vec<Arc<PhysicalTablePath>> {
        self.write_batches
            .iter()
            .map(|entry| Arc::clone(&entry.value().historical_target.target_path))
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
            .map(|entry| entry.handle.clone())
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

/// Parameters describing the verified `__historical__` target for a rerouted partition queue.
pub struct HistoricalRerouteTarget {
    pub historical_path: Arc<PhysicalTablePath>,
    pub table_id: TableId,
    pub retired_partition_id: Option<PartitionId>,
    pub historical_partition_id: PartitionId,
    pub historical_bucket_count: i32,
    pub checked_cluster_generation: Option<u64>,
}

/// A snapshot of one write context taken by `ready`.
struct ReadyEntry {
    physical_table_path: Arc<PhysicalTablePath>,
    target_path: Arc<PhysicalTablePath>,
    is_historical_target: bool,
    pending_restore: bool,
    needs_retirement_check: bool,
    partition_id: Option<PartitionId>,
    routing: Arc<BucketRouting>,
    bucket_batches: BucketBatches,
}

struct DrainCandidate {
    bucket_location: BucketLocation,
    expected_route_generation: Option<u64>,
    expected_is_historical: bool,
}

struct HistoricalRouteState {
    historical_target_path: Option<Arc<PhysicalTablePath>>,
    historical_partition_enabled: bool,
    retirement_check_needed: bool,
    route_generation: u64,
    active_historical_batches: usize,
    pending_restore_generation: Option<u64>,
}

impl HistoricalRouteState {
    fn is_historical_target(&self) -> bool {
        self.historical_target_path.is_some()
    }

    fn needs_retirement_check(&self) -> bool {
        self.retirement_check_needed && !self.is_historical_target()
    }

    fn is_pending_restore(&self) -> bool {
        self.pending_restore_generation.is_some()
    }
}

/// Shared route-transition state synchronized with bucket selection and deque drainage.
///
/// The queue map key (`original_path`) remains stable across transitions. Every change to the
/// physical target (`switch_to_historical`, `try_restore_original`, `reset_for_table`) increments
/// `route_generation`. `drain_batches_for_one_node` validates `route_generation`, pops the batch,
/// and registers its active historical guard under the deque and `state` locks; sequence
/// assignment runs after releasing both locks.
struct HistoricalTargetFlags {
    state: Mutex<HistoricalRouteState>,
}

impl HistoricalTargetFlags {
    fn for_original(historical_partition_enabled: bool, retirement_check_needed: bool) -> Self {
        Self {
            state: Mutex::new(HistoricalRouteState {
                historical_target_path: None,
                historical_partition_enabled,
                retirement_check_needed,
                route_generation: 0,
                active_historical_batches: 0,
                pending_restore_generation: None,
            }),
        }
    }

    fn for_historical(
        historical_path: Arc<PhysicalTablePath>,
        historical_partition_enabled: bool,
    ) -> Self {
        Self {
            state: Mutex::new(HistoricalRouteState {
                historical_target_path: Some(historical_path),
                historical_partition_enabled,
                retirement_check_needed: false,
                route_generation: 0,
                active_historical_batches: 0,
                pending_restore_generation: None,
            }),
        }
    }

    fn is_historical_target(&self) -> bool {
        self.state.lock().is_historical_target()
    }

    fn historical_target_path(&self) -> Option<Arc<PhysicalTablePath>> {
        self.state.lock().historical_target_path.clone()
    }

    fn snapshot_for_ready(&self) -> (bool, bool, bool) {
        let state = self.state.lock();
        (
            state.is_historical_target(),
            state.is_pending_restore(),
            state.needs_retirement_check(),
        )
    }

    fn clear_stale_pending_restore(&self, cluster_generation: u64) {
        let mut state = self.state.lock();
        if state.active_historical_batches == 0
            && state
                .pending_restore_generation
                .is_some_and(|pending_gen| cluster_generation >= pending_gen)
        {
            state.pending_restore_generation = None;
        }
    }

    fn is_historical_partition_enabled(&self) -> bool {
        self.state.lock().historical_partition_enabled
    }

    fn needs_retirement_check(&self) -> bool {
        self.state.lock().needs_retirement_check()
    }

    fn mark_retirement_check_needed(&self) {
        self.state.lock().retirement_check_needed = true;
    }

    fn clear_retirement_check(&self) {
        self.state.lock().retirement_check_needed = false;
    }

    fn snapshot_for_drain(&self) -> (bool, u64) {
        let state = self.state.lock();
        (state.is_historical_target(), state.route_generation)
    }
}

/// Physical RPC target and retirement-check state for one partition queue.
struct HistoricalTargetState {
    /// Physical partition used for metadata lookup, leader discovery, and write RPCs.
    /// Equals the map key (`original_path`) for normal writes, or `__historical__` once rerouted.
    target_path: Arc<PhysicalTablePath>,
    /// Highest partition ID observed as retired before switching to `__historical__`, if any.
    /// Restoration requires a strictly newer partition ID (`> retired_partition_id`).
    retired_partition_id: Option<PartitionId>,
    /// Minimum `Cluster::snapshot_generation()` required to restore when `retired_partition_id`
    /// is `None`, preventing stale snapshots taken before the historical switch from undoing it.
    switched_at_generation: u64,
    flags: Arc<HistoricalTargetFlags>,
}

impl HistoricalTargetState {
    fn for_original(
        original_path: Arc<PhysicalTablePath>,
        historical_partition_enabled: bool,
        needs_retirement_check: bool,
    ) -> Self {
        Self {
            target_path: original_path,
            retired_partition_id: None,
            switched_at_generation: 0,
            flags: Arc::new(HistoricalTargetFlags::for_original(
                historical_partition_enabled,
                needs_retirement_check,
            )),
        }
    }

    fn for_historical(
        historical_path: Arc<PhysicalTablePath>,
        historical_partition_enabled: bool,
    ) -> Self {
        Self {
            flags: Arc::new(HistoricalTargetFlags::for_historical(
                Arc::clone(&historical_path),
                historical_partition_enabled,
            )),
            target_path: historical_path,
            retired_partition_id: None,
            switched_at_generation: Cluster::next_snapshot_generation(),
        }
    }

    fn is_historical_target(&self) -> bool {
        self.flags.is_historical_target()
    }

    fn is_recreated_partition(&self, partition_id: PartitionId, cluster_generation: u64) -> bool {
        if !self.is_historical_target() {
            return false;
        }
        match self.retired_partition_id {
            Some(retired) => partition_id > retired,
            None => cluster_generation >= self.switched_at_generation,
        }
    }

    fn needs_retirement_check(&self) -> bool {
        self.flags.needs_retirement_check()
    }

    fn switch_to_historical(
        &mut self,
        historical_path: Arc<PhysicalTablePath>,
        retired_partition_id: Option<PartitionId>,
        switched_at_generation: u64,
    ) -> (bool, u64) {
        self.target_path = Arc::clone(&historical_path);
        self.retired_partition_id = retired_partition_id;
        self.switched_at_generation = switched_at_generation;
        let mut state = self.flags.state.lock();
        let was_historical = state.is_historical_target();
        state.historical_target_path = Some(historical_path);
        state.retirement_check_needed = false;
        state.pending_restore_generation = None;
        state.route_generation = state.route_generation.wrapping_add(1);
        (was_historical, state.route_generation)
    }

    fn try_restore_original(
        &mut self,
        original_path: Arc<PhysicalTablePath>,
        cluster_generation: u64,
    ) -> Option<u64> {
        let mut state = self.flags.state.lock();
        if !state.is_historical_target() {
            return None;
        }
        if state.active_historical_batches > 0 {
            state.pending_restore_generation = Some(
                state
                    .pending_restore_generation
                    .map_or(cluster_generation, |existing| {
                        existing.max(cluster_generation)
                    }),
            );
            return None;
        }
        state.historical_target_path = None;
        state.retirement_check_needed = false;
        state.pending_restore_generation = None;
        state.route_generation = state.route_generation.wrapping_add(1);
        let new_generation = state.route_generation;
        drop(state);
        self.target_path = original_path;
        self.retired_partition_id = None;
        self.switched_at_generation = 0;
        Some(new_generation)
    }

    fn reset_for_table(
        &mut self,
        original_path: Arc<PhysicalTablePath>,
        historical_partition_enabled: bool,
    ) -> bool {
        self.target_path = original_path;
        self.retired_partition_id = None;
        self.switched_at_generation = 0;
        let mut state = self.flags.state.lock();
        let was_historical = state.is_historical_target();
        state.historical_target_path = None;
        state.historical_partition_enabled = historical_partition_enabled;
        state.retirement_check_needed = false;
        state.pending_restore_generation = None;
        state.route_generation = state.route_generation.wrapping_add(1);
        was_historical
    }

    fn clear_retirement_check(&self) {
        self.flags.clear_retirement_check();
    }
}

struct BucketAndWriteBatches {
    /// The table the routing count belongs to; a higher id means the table was recreated.
    table_id: TableId,
    // Kept for symmetry with the Java accumulator; `ready` derives this from the path.
    #[allow(dead_code)]
    is_partitioned_table: bool,
    partition_id: Option<PartitionId>,
    historical_target: HistoricalTargetState,
    routing: Arc<BucketRouting>,
    has_bucket_key: bool,
    batches: HashMap<BucketId, Arc<Mutex<VecDeque<WriteBatch>>>>,
    /// Compression ratio estimator shared across Arrow log batches for this table.
    compression_ratio_estimator: Arc<ArrowCompressionRatioEstimator>,
    /// `None` when `writer_dynamic_batch_size_enabled` is false.
    dynamic_batch_size: Option<DynamicWriteBatchSizeEstimator>,
}

impl BucketAndWriteBatches {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table_id: TableId,
        is_partitioned_table: bool,
        partition_id: Option<PartitionId>,
        historical_target: HistoricalTargetState,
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
            historical_target,
            routing,
            has_bucket_key,
            batches: Default::default(),
            compression_ratio_estimator: Arc::new(ArrowCompressionRatioEstimator::default()),
            dynamic_batch_size,
        }
    }

    fn is_historical_target(&self) -> bool {
        self.historical_target.is_historical_target()
    }

    fn needs_retirement_check(&self) -> bool {
        self.historical_target.needs_retirement_check()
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

    mod historical_partition;

    fn disabled_idempotence() -> Arc<IdempotenceManager> {
        Arc::new(IdempotenceManager::new(false, 5))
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
        Arc::new(IdempotenceManager::new(true, 5))
    }

    #[tokio::test]
    async fn test_retry_keeps_new_records_in_a_separate_batch() -> Result<()> {
        for idempotent in [false, true] {
            for kv in [false, true] {
                let idempotence = Arc::new(IdempotenceManager::new(idempotent, 5));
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
        let idempotence = Arc::new(IdempotenceManager::new(true, 2));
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
            accumulator.incomplete_batches.write().insert(
                1,
                IncompleteBatch {
                    handle,
                    _permit: permit,
                    historical_guard: None,
                },
            );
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
        let idempotence = Arc::new(IdempotenceManager::new(true, 2));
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

        // Re-enqueue in reverse order: 2, 0, 1
        // insert_in_sequence_order should sort them as: 0, 1, 2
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
        let idempotence = Arc::new(IdempotenceManager::new(true, 1));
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
        let accumulator = RecordAccumulator::new(Config::default(), disabled_idempotence());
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
        assert!(matches!(
            handle.wait().now_or_never().expect("failed by ready"),
            Ok(Err(broadcast::Error::WriteFailed { code: 74, .. }))
        ));
        assert_eq!(
            accumulator.routing_bucket_count(&partition_path, &record.table_info, &recreated)?,
            8
        );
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

    #[test]
    fn an_append_waiting_for_memory_checks_the_routing_count_again() -> Result<()> {
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            disabled_idempotence(),
        ));
        let (table_info, partition_path) = partitioned_table(8, false);
        let cold = partitioned_cluster(&table_info, &partition_path, None);
        let warm = partitioned_cluster(&table_info, &partition_path, Some(4));
        let permit = accumulator
            .memory_limiter
            .acquire(accumulator.buffer_total_bytes())?;
        let producer = {
            let (accumulator, partition_path) =
                (Arc::clone(&accumulator), Arc::clone(&partition_path));
            std::thread::spawn(move || -> Result<RecordAppendResult> {
                let row = partition_row();
                let record = WriteRecord::for_append(table_info, partition_path, 1, &row);
                let path = &record.physical_table_path;
                let count = accumulator.routing_bucket_count(path, &record.table_info, &cold)?;
                accumulator.append_with_bucket_count(&record, 0, count, &cold, false)
            })
        };
        while accumulator.buffer_waiting_threads() == 0 {
            std::thread::yield_now();
        }

        accumulator.ready(&warm)?;
        drop(permit);

        assert!(producer.join().expect("producer")?.routing_changed);
        assert!(!accumulator.has_undrained());
        Ok(())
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

        let sequenced = partitioned_cluster_with_id(&table_info, &partition_path, 11, Some(1));
        let retried_handle = accumulator
            .append(&record, 0, &sequenced, false)?
            .result_handle
            .expect("handle");
        let nodes = HashSet::from([sequenced.get_tablet_server(1).expect("server").clone()]);
        let mut sent = accumulator.drain(Arc::clone(&sequenced), &nodes, i32::MAX)?;
        accumulator.re_enqueue(sent.remove(&1).expect("drained").pop().expect("batch"));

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

        let mut drained = accumulator.drain(re_created, &nodes, i32::MAX)?;
        let batch = drained.remove(&1).expect("drained").pop().expect("batch");
        assert_eq!(batch.table_bucket.partition_id(), Some(12));
        assert_eq!(batch.write_batch.batch_sequence(), 0);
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
