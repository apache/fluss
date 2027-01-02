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

use arrow::array::RecordBatch;
use parking_lot::Mutex;

use crate::client::table::read_context_resolver::ReadContextResolver;
use crate::client::table::remote_log::{
    PrefetchPermit, RemoteLogDownloadFuture, RemoteLogFile, RemoteLogSegment,
};
use crate::client::table::scanner::BucketScanStatus;
use crate::error::{ApiError, Error, Result};
use crate::metadata::TableBucket;
use crate::record::{
    BatchChangeTypes, ChangeType, LogRecordBatch, LogRecordIterator, LogRecordsBatches,
    ReadContext, ScanRecord,
};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchErrorAction {
    Ignore,
    LogOffsetOutOfRange,
    Authorization,
    CorruptMessage,
    Unexpected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchErrorLogLevel {
    Debug,
    Warn,
}

#[derive(Clone, Debug)]
pub(crate) struct FetchErrorContext {
    pub(crate) action: FetchErrorAction,
    pub(crate) log_level: FetchErrorLogLevel,
    pub(crate) log_message: String,
}

/// One Arrow batch decoded from a single log batch, together with the log
/// metadata the scanner needs to turn it into a [`ScanBatch`].
///
/// [`ScanBatch`]: crate::record::ScanBatch
#[derive(Debug)]
pub(crate) struct FetchedBatch {
    /// The decoded Arrow data, already sliced to the rows the caller asked for.
    pub(crate) batch: RecordBatch,
    pub(crate) change_types: Option<Vec<ChangeType>>,
    /// Offset of the first record in [`Self::batch`], which is the log batch's
    /// base offset unless leading rows were sliced off.
    pub(crate) base_offset: i64,
    /// Commit timestamp of the log batch this Arrow batch was decoded from.
    pub(crate) commit_timestamp: i64,
    /// Schema ID from the source log batch header, before projection or alignment.
    pub(crate) schema_id: i32,
}

/// Represents a completed fetch that can be consumed
pub(crate) trait CompletedFetch: Send + Sync {
    fn table_bucket(&self) -> &TableBucket;
    fn api_error(&self) -> Option<&ApiError>;
    fn fetch_error_context(&self) -> Option<&FetchErrorContext>;
    fn take_error(&mut self) -> Option<Error>;
    /// Whether a previous fetch initialization or batch read failed.
    fn has_pending_error(&self) -> bool;
    fn has_stale_batch_failure(&self, subscription: &Arc<BucketScanStatus>) -> bool;
    /// Retain an error for the next poll without discarding earlier results.
    fn defer_error(&mut self, error: Error);
    fn fetch_records(&mut self, max_records: usize) -> Result<FetchResult<Vec<ScanRecord>>>;
    fn fetch_batches(&mut self, max_batches: usize) -> Result<FetchResult<Vec<FetchedBatch>>>;
    fn is_consumed(&self) -> bool;
    fn records_read(&self) -> usize;
    fn drain(&mut self);
    fn size_in_bytes(&self) -> usize;
    fn high_watermark(&self) -> i64;
    fn is_initialized(&self) -> bool;
    fn set_initialized(&mut self, subscription: Option<Arc<BucketScanStatus>>);
    fn next_fetch_offset(&self) -> i64;
}

/// Result of synchronously decoding data already available in a completed
/// fetch. Missing schemas are surfaced to the async scanner layer instead of
/// blocking the current Tokio worker from inside this synchronous trait.
pub(crate) enum FetchResult<T> {
    /// Decoded data which is ready to return. The value may be empty when the
    /// completed fetch has reached its end.
    Data(T),
    /// Decoding is paused on the current raw batch. The async scanner must
    /// fetch/register this schema and then retry the same completed fetch.
    SchemaRequired(i16),
}
enum FetchStep<T> {
    /// The current raw batch cannot be decoded until this schema ID is loaded.
    SchemaRequired(i16),

    /// One record or Arrow batch was produced, and this completed fetch may
    /// still contain more data to read.
    InProgress(T),
    /// The completed fetch has no more raw batches or records.
    End,
}

/// Represents a pending fetch that is waiting to be completed
pub trait PendingFetch: Send + Sync {
    fn table_bucket(&self) -> &TableBucket;
    fn fetch_offset(&self) -> i64;
    fn is_completed(&self) -> bool;
    fn to_completed_fetch(self: Box<Self>) -> Result<Box<dyn CompletedFetch>>;
}

/// Thread-safe buffer for completed fetches
pub struct LogFetchBuffer {
    resolver: Arc<ReadContextResolver>,
    completed_fetches: Mutex<VecDeque<Box<dyn CompletedFetch>>>,
    pending_fetches: Mutex<HashMap<TableBucket, VecDeque<Box<dyn PendingFetch>>>>,
    next_in_line_fetch: Mutex<Option<Box<dyn CompletedFetch>>>,
    not_empty_notify: Notify,
    woken_up: Arc<AtomicBool>,
}

impl LogFetchBuffer {
    pub fn new(resolver: Arc<ReadContextResolver>) -> Self {
        Self {
            resolver,
            completed_fetches: Mutex::new(VecDeque::new()),
            pending_fetches: Mutex::new(HashMap::new()),
            next_in_line_fetch: Mutex::new(None),
            not_empty_notify: Notify::new(),
            woken_up: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Check if the buffer is empty
    pub fn is_empty(&self) -> bool {
        self.completed_fetches.lock().is_empty()
    }

    /// Wait for the buffer to become non-empty, with timeout.
    /// Returns true if data became available, false if timeout.
    pub async fn await_not_empty(&self, timeout: Duration) -> Result<bool> {
        let deadline = Instant::now() + timeout;

        // Arm before checking: notify_waiters() stores no permit and only wakes already-armed
        // waiters, so arming late would drop a notification that races the emptiness check.
        let notified = self.not_empty_notify.notified();
        tokio::pin!(notified);

        loop {
            notified.as_mut().enable();

            if !self.is_empty() {
                return Ok(true);
            }

            if self.woken_up.swap(false, Ordering::Acquire) {
                return Err(Error::WakeupError {
                    message: "The await operation was interrupted by wakeup.".to_string(),
                });
            }

            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }

            let remaining = deadline - now;
            tokio::select! {
                _ = tokio::time::sleep(remaining) => return Ok(false),
                _ = notified.as_mut() => {
                    notified.set(self.not_empty_notify.notified()); // re-arm
                }
            }
        }
    }

    #[allow(dead_code)]
    /// Wake up any waiting threads
    pub fn wakeup(&self) {
        self.woken_up.store(true, Ordering::Release);
        self.not_empty_notify.notify_waiters();
    }

    pub(crate) fn add_api_error(
        &self,
        table_bucket: TableBucket,
        api_error: ApiError,
        fetch_error_context: FetchErrorContext,
        fetch_offset: i64,
    ) {
        let error_fetch = DefaultCompletedFetch::from_api_error(
            table_bucket,
            api_error,
            fetch_error_context,
            fetch_offset,
            Arc::clone(&self.resolver),
        );
        self.completed_fetches
            .lock()
            .push_back(Box::new(error_fetch));
        self.not_empty_notify.notify_waiters();
    }

    /// Add a pending fetch to the buffer
    pub fn pend(&self, pending_fetch: Box<dyn PendingFetch>) {
        let table_bucket = pending_fetch.table_bucket().clone();
        self.pending_fetches
            .lock()
            .entry(table_bucket)
            .or_default()
            .push_back(pending_fetch);
    }

    /// Try to complete pending fetches in order, converting them to completed fetches
    pub fn try_complete(&self, table_bucket: &TableBucket) {
        // Lock pending before completed, as add and discard_buckets do. A seek must
        // not slip between removing a remote result here and publishing it below.
        let mut completed_to_push: Vec<Box<dyn CompletedFetch>> = Vec::new();
        let mut has_completed = false;
        let mut pending_error: Option<(Error, i64)> = None;
        let mut pending_map = self.pending_fetches.lock();
        {
            if let Some(pendings) = pending_map.get_mut(table_bucket) {
                while let Some(front) = pendings.front() {
                    if front.is_completed() {
                        let pending = pendings.pop_front().unwrap();
                        let fetch_offset = pending.fetch_offset();
                        match pending.to_completed_fetch() {
                            Ok(completed) => {
                                completed_to_push.push(completed);
                                has_completed = true;
                            }
                            Err(e) => {
                                pending_error = Some((e, fetch_offset));
                                has_completed = true;
                                // Pending fetches keep a bucket from being fetched again.
                                pendings.clear();
                                break;
                            }
                        }
                    } else {
                        break;
                    }
                }
                if has_completed && pendings.is_empty() {
                    pending_map.remove(table_bucket);
                }
            }
        }

        if let Some((error, fetch_offset)) = pending_error {
            let error_fetch = DefaultCompletedFetch::from_error(
                table_bucket.clone(),
                error,
                fetch_offset,
                Arc::clone(&self.resolver),
            );
            completed_to_push.push(Box::new(error_fetch));
        }

        if !completed_to_push.is_empty() {
            let mut completed_queue = self.completed_fetches.lock();
            for completed in completed_to_push {
                completed_queue.push_back(completed);
            }
            has_completed = true;
        }

        if has_completed {
            // Signal that buffer is not empty
            self.not_empty_notify.notify_waiters();
        }
    }

    /// Add a completed fetch to the buffer
    pub fn add(&self, completed_fetch: Box<dyn CompletedFetch>) {
        let table_bucket = completed_fetch.table_bucket();
        let mut pending_map = self.pending_fetches.lock();

        if let Some(pendings) = pending_map.get_mut(table_bucket)
            && !pendings.is_empty()
        {
            pendings.push_back(Box::new(CompletedPendingFetch::new(completed_fetch)));
            return;
        }
        // If there's no pending fetch for this table_bucket,
        // directly add to completed_fetches
        self.completed_fetches.lock().push_back(completed_fetch);
        self.not_empty_notify.notify_waiters();
    }

    pub(super) fn discard_buckets(&self, remove: impl Fn(&TableBucket) -> bool) {
        let mut pending = self.pending_fetches.lock();
        pending.retain(|bucket, _| !remove(bucket));
        self.completed_fetches
            .lock()
            .retain(|f| !remove(f.table_bucket()));
        let mut next = self.next_in_line_fetch.lock();
        if next.as_ref().is_some_and(|f| remove(f.table_bucket())) {
            *next = None;
        }
    }

    /// Poll the next completed fetch
    pub fn poll(&self) -> Option<Box<dyn CompletedFetch>> {
        self.completed_fetches.lock().pop_front()
    }

    /// Get the next in line fetch
    pub fn next_in_line_fetch(&self) -> Option<Box<dyn CompletedFetch>> {
        self.next_in_line_fetch.lock().take()
    }

    /// Set the next in line fetch
    pub fn set_next_in_line_fetch(&self, fetch: Option<Box<dyn CompletedFetch>>) {
        *self.next_in_line_fetch.lock() = fetch;
    }

    /// Get the set of buckets that have buffered data
    pub fn buffered_buckets(&self) -> Vec<TableBucket> {
        let mut buckets = Vec::new();

        // Avoid holding multiple locks at once to prevent lock-order inversion.
        {
            let next_in_line_fetch = self.next_in_line_fetch.lock();
            if let Some(complete_fetch) = next_in_line_fetch.as_ref() {
                if !complete_fetch.is_consumed() {
                    buckets.push(complete_fetch.table_bucket().clone());
                }
            }
        }

        {
            let completed = self.completed_fetches.lock();
            for fetch in completed.iter() {
                buckets.push(fetch.table_bucket().clone());
            }
        }

        {
            let pending = self.pending_fetches.lock();
            buckets.extend(pending.keys().cloned());
        }
        buckets
    }
}

/// A wrapper that makes a completed fetch look like a pending fetch
struct CompletedPendingFetch {
    completed_fetch: Box<dyn CompletedFetch>,
}

impl CompletedPendingFetch {
    fn new(completed_fetch: Box<dyn CompletedFetch>) -> Self {
        Self { completed_fetch }
    }
}

impl PendingFetch for CompletedPendingFetch {
    fn table_bucket(&self) -> &TableBucket {
        self.completed_fetch.table_bucket()
    }

    fn fetch_offset(&self) -> i64 {
        self.completed_fetch.next_fetch_offset()
    }

    fn is_completed(&self) -> bool {
        true
    }

    fn to_completed_fetch(self: Box<Self>) -> Result<Box<dyn CompletedFetch>> {
        Ok(self.completed_fetch)
    }
}

/// Sentinel for a fetch whose response carried no `filtered_end_offset`.
pub(crate) const NO_FILTERED_END_OFFSET: i64 = -1;

struct BatchReadFailure {
    cause: Arc<Error>,
    /// Batch base offset when it matches the expected batch start.
    batch_offset: Option<i64>,
    next_offset: Option<i64>,
}

impl BatchReadFailure {
    fn before_batch(cause: Error) -> Self {
        Self {
            cause: Arc::new(cause),
            batch_offset: None,
            next_offset: None,
        }
    }

    fn new(cause: Error, batch_offset: Option<i64>, next_offset: Option<i64>) -> Self {
        Self {
            cause: Arc::new(cause),
            batch_offset,
            next_offset,
        }
    }
}

/// Default implementation of CompletedFetch for in-memory log records
/// Used for local fetches from tablet server
pub struct DefaultCompletedFetch {
    table_bucket: TableBucket,
    api_error: Option<ApiError>,
    fetch_error_context: Option<FetchErrorContext>,
    error: Option<Error>,
    batches: LogRecordsBatches,
    resolver: Arc<ReadContextResolver>,
    is_remote: bool,
    next_fetch_offset: i64,
    /// Offset the server scanned up to while pruning batches by their
    /// statistics, or [`NO_FILTERED_END_OFFSET`] when it sent no filtered range.
    filtered_end_offset: i64,
    high_watermark: i64,
    size_in_bytes: usize,
    consumed: bool,
    initialized: bool,
    subscription: Option<Arc<BucketScanStatus>>,
    records_read: usize,
    current_record_iterator: Option<LogRecordIterator>,
    last_decoded_batch_end_offset: Option<i64>,
    /// A raw batch which has been read from memory/the remote file but cannot
    /// yet be decoded because its schema is not cached. Keeping it here makes
    /// schema fetching cancellation-safe and avoids advancing through the
    /// rest of a remote segment.
    pending_record_batch: Option<LogRecordBatch>,
    /// Records decoded before discovering that the matching `+U` needs a
    /// schema which is not cached yet. They remain uncommitted until the pair
    /// can be returned together.
    pending_records: Vec<ScanRecord>,
    cached_batch_failure: Option<BatchReadFailure>,
}

impl DefaultCompletedFetch {
    pub fn new(
        table_bucket: TableBucket,
        batches: LogRecordsBatches,
        size_in_bytes: usize,
        resolver: Arc<ReadContextResolver>,
        is_remote: bool,
        fetch_offset: i64,
        high_watermark: i64,
    ) -> Self {
        Self {
            table_bucket,
            api_error: None,
            fetch_error_context: None,
            error: None,
            batches,
            resolver,
            is_remote,
            next_fetch_offset: fetch_offset,
            filtered_end_offset: NO_FILTERED_END_OFFSET,
            high_watermark,
            size_in_bytes,
            consumed: false,
            initialized: false,
            subscription: None,
            records_read: 0,
            current_record_iterator: None,
            last_decoded_batch_end_offset: None,
            pending_record_batch: None,
            pending_records: Vec::new(),
            cached_batch_failure: None,
        }
    }

    pub(crate) fn from_error(
        table_bucket: TableBucket,
        error: Error,
        fetch_offset: i64,
        resolver: Arc<ReadContextResolver>,
    ) -> Self {
        Self {
            table_bucket,
            api_error: None,
            fetch_error_context: None,
            error: Some(error),
            batches: LogRecordsBatches::new(Vec::new()),
            resolver,
            is_remote: false,
            next_fetch_offset: fetch_offset,
            filtered_end_offset: NO_FILTERED_END_OFFSET,
            high_watermark: -1,
            size_in_bytes: 0,
            consumed: false,
            initialized: false,
            subscription: None,
            records_read: 0,
            current_record_iterator: None,
            last_decoded_batch_end_offset: None,
            pending_record_batch: None,
            pending_records: Vec::new(),
            cached_batch_failure: None,
        }
    }

    pub(crate) fn from_api_error(
        table_bucket: TableBucket,
        api_error: ApiError,
        fetch_error_context: FetchErrorContext,
        fetch_offset: i64,
        resolver: Arc<ReadContextResolver>,
    ) -> Self {
        Self {
            table_bucket,
            api_error: Some(api_error),
            fetch_error_context: Some(fetch_error_context),
            error: None,
            batches: LogRecordsBatches::new(Vec::new()),
            resolver,
            is_remote: false,
            next_fetch_offset: fetch_offset,
            filtered_end_offset: NO_FILTERED_END_OFFSET,
            high_watermark: -1,
            size_in_bytes: 0,
            consumed: false,
            initialized: false,
            subscription: None,
            records_read: 0,
            current_record_iterator: None,
            last_decoded_batch_end_offset: None,
            pending_record_batch: None,
            pending_records: Vec::new(),
            cached_batch_failure: None,
        }
    }

    /// Records how far the server scanned while pruning batches, which it
    /// reports both for a fetch it emptied and for one whose tail it pruned.
    ///
    /// `next_fetch_offset` is left alone so the fetch still passes the
    /// next-in-line check; it jumps past the range once drained.
    pub(crate) fn with_filtered_end_offset(mut self, filtered_end_offset: i64) -> Self {
        debug_assert!(
            filtered_end_offset == NO_FILTERED_END_OFFSET
                || filtered_end_offset >= self.next_fetch_offset,
            "filtered_end_offset ({filtered_end_offset}) must be >= fetch offset ({}) for bucket {}",
            self.next_fetch_offset,
            self.table_bucket
        );
        self.filtered_end_offset = filtered_end_offset;
        self
    }

    fn next_fetched_record(
        &mut self,
    ) -> std::result::Result<FetchStep<ScanRecord>, BatchReadFailure> {
        loop {
            if let Some(record) = self
                .current_record_iterator
                .as_mut()
                .and_then(Iterator::next)
            {
                if record.offset() >= self.next_fetch_offset {
                    return Ok(FetchStep::InProgress(record));
                }
            } else {
                if self.pending_record_batch.is_none() {
                    let Some(batch_result) = self.next_log_batch() else {
                        if let Some(end_offset) = self.last_decoded_batch_end_offset.take() {
                            self.next_fetch_offset = end_offset;
                        }
                        self.skip_filtered_range();
                        self.drain();
                        return Ok(FetchStep::End);
                    };
                    self.pending_record_batch = Some(batch_result?);
                }

                let batch = self
                    .pending_record_batch
                    .as_ref()
                    .expect("pending batch must be set before schema resolution");
                let Some(read_context) = self.resolve_context_for_batch(batch) else {
                    return Ok(FetchStep::SchemaRequired(batch.schema_id()));
                };

                let batch = self
                    .pending_record_batch
                    .take()
                    .expect("pending batch must still be present after schema resolution");
                let records = batch
                    .records_with_projection(
                        &read_context,
                        self.resolver.variant_projection.as_ref(),
                    )
                    .map_err(|error| self.batch_decode_failure(&batch, error))?;
                self.current_record_iterator = Some(records);
                self.last_decoded_batch_end_offset = Some(batch.next_log_offset());
            }
        }
    }

    fn fetch_one_record(&mut self, out: &mut Vec<ScanRecord>) -> FetchStep<()> {
        if self.cached_batch_failure.is_some() {
            return FetchStep::End;
        }
        match self.next_fetched_record() {
            Ok(FetchStep::InProgress(record)) => {
                out.push(record);
                FetchStep::InProgress(())
            }
            Ok(FetchStep::End) => FetchStep::End,
            Ok(FetchStep::SchemaRequired(schema_id)) => FetchStep::SchemaRequired(schema_id),
            Err(failure) => {
                self.cached_batch_failure = Some(failure);
                FetchStep::End
            }
        }
    }

    fn finish_records(&mut self, records: Vec<ScanRecord>) -> FetchResult<Vec<ScanRecord>> {
        if let Some(last) = records.last() {
            // Reaching the end of the underlying fetch may advance past the
            // last visible record (for example over an empty/control tail).
            // Preserve that terminal offset instead of moving it backwards.
            if !self.consumed {
                self.next_fetch_offset = last.offset() + 1;
            }
            self.records_read += records.len();
        }
        FetchResult::Data(records)
    }

    fn cached_batch_error(&self) -> Option<Error> {
        let failure = self.cached_batch_failure.as_ref()?;
        if matches!(failure.cause.as_ref(), Error::IoUnexpectedError { .. }) {
            return Some(Error::UnexpectedError {
                message: format!(
                    "Failed to read log data at offset {} for bucket {}",
                    self.next_fetch_offset, self.table_bucket
                ),
                source: Some(Box::new(Arc::clone(&failure.cause))),
            });
        }
        let offset = failure.batch_offset.unwrap_or(self.next_fetch_offset);
        // Returning partial results can advance the scan before this error is reported.
        let next_offset = failure
            .next_offset
            .filter(|&next_offset| next_offset > self.next_fetch_offset);
        let message = match next_offset {
            Some(next_offset) => format!(
                "Failed to decode the log batch of bucket {} at offset {offset}. \
                 Subscribe the bucket at offset {next_offset} to skip the batch",
                self.table_bucket
            ),
            None => format!(
                "Failed to decode the log batch of bucket {} at offset {offset}. \
                 Resume offset unavailable",
                self.table_bucket
            ),
        };
        Some(Error::LogDecodeError {
            message,
            table_bucket: self.table_bucket.clone(),
            offset,
            next_offset,
            source: Arc::clone(&failure.cause),
        })
    }

    fn next_fetched_batch(
        &mut self,
    ) -> std::result::Result<FetchStep<FetchedBatch>, BatchReadFailure> {
        loop {
            if self.pending_record_batch.is_none() {
                let Some(log_batch_result) = self.next_log_batch() else {
                    self.skip_filtered_range();
                    self.drain();
                    return Ok(FetchStep::End);
                };
                self.pending_record_batch = Some(log_batch_result?);
            }

            let log_batch = self
                .pending_record_batch
                .as_ref()
                .expect("pending batch must be set before schema resolution");
            let Some(read_context) = self.resolve_context_for_batch(log_batch) else {
                return Ok(FetchStep::SchemaRequired(log_batch.schema_id()));
            };

            let log_batch = self
                .pending_record_batch
                .take()
                .expect("pending batch must still be present after schema resolution");
            let (batch, changes) = log_batch
                .record_batch_with_changes(&read_context)
                .map_err(|error| self.batch_decode_failure(&log_batch, error))?;
            let start = self.next_fetch_offset.max(log_batch.base_log_offset());
            let next_offset = log_batch.next_log_offset();
            self.last_decoded_batch_end_offset = Some(next_offset);
            if next_offset <= self.next_fetch_offset {
                continue;
            }
            self.next_fetch_offset = next_offset;
            // A header-only CDC batch advances the scan without producing any rows.
            let skip = ((start - log_batch.base_log_offset()) as usize).min(batch.num_rows());
            let record_batch = if skip == 0 {
                batch
            } else {
                batch.slice(skip, batch.num_rows() - skip)
            };
            let change_types = match changes {
                BatchChangeTypes::Uniform(_) => None,
                BatchChangeTypes::PerRecord(mut types) => {
                    types.drain(..skip);
                    Some(types)
                }
            };
            self.records_read += record_batch.num_rows();
            return Ok(FetchStep::InProgress(FetchedBatch {
                batch: record_batch,
                base_offset: start,
                change_types,
                commit_timestamp: log_batch.commit_timestamp(),
                schema_id: i32::from(log_batch.schema_id()),
            }));
        }
    }

    fn next_log_batch(&mut self) -> Option<std::result::Result<LogRecordBatch, BatchReadFailure>> {
        let batch = self
            .batches
            .next_for_scan(self.resolver.checks_crc(self.is_remote), |schema_id| {
                self.resolver.may_prune_remote_file(schema_id)
            })?;
        Some(
            batch
                .map_err(BatchReadFailure::before_batch)
                .and_then(|batch| {
                    self.validate_batch(&batch)?;
                    Ok(batch)
                }),
        )
    }

    fn expected_batch_base_offset(&self) -> i64 {
        self.last_decoded_batch_end_offset
            .unwrap_or(self.next_fetch_offset)
    }

    fn anchored_batch_offset(&self, batch: &LogRecordBatch) -> Option<i64> {
        let base_offset = batch.base_log_offset();
        (base_offset >= 0 && base_offset == self.expected_batch_base_offset())
            .then_some(base_offset)
    }

    fn batch_failure(
        &self,
        batch: &LogRecordBatch,
        error: Error,
        next_offset: Option<i64>,
    ) -> BatchReadFailure {
        BatchReadFailure::new(error, self.anchored_batch_offset(batch), next_offset)
    }

    fn batch_decode_failure(&mut self, batch: &LogRecordBatch, error: Error) -> BatchReadFailure {
        if matches!(error, Error::IoUnexpectedError { .. }) {
            return BatchReadFailure::before_batch(error);
        }
        let crc_valid = self.resolver.checks_crc(self.is_remote).then_some(true);
        let next_offset = self.verified_next_offset(batch, crc_valid);
        self.batch_failure(batch, error, next_offset)
    }

    fn verified_next_offset(
        &mut self,
        batch: &LogRecordBatch,
        crc_valid: Option<bool>,
    ) -> Option<i64> {
        let next_offset = batch.checked_next_log_offset()?;

        let following = self.batches.peek_next_batch_base_offset().ok()?;
        match following {
            Some(base_offset) => (base_offset == next_offset).then_some(next_offset),
            // The CRC excludes the base offset. Before any batch decodes, the
            // scan position is still the requested fetch offset.
            None => (self.expected_batch_base_offset() == batch.base_log_offset()
                && crc_valid.unwrap_or_else(|| batch.is_valid()))
            .then_some(next_offset),
        }
    }

    fn validate_batch(
        &mut self,
        batch: &LogRecordBatch,
    ) -> std::result::Result<(), BatchReadFailure> {
        if let Err(error) = batch.ensure_header_complete() {
            return Err(self.batch_failure(batch, error, None));
        }
        let crc_error = if self.resolver.checks_crc(self.is_remote) {
            batch.ensure_valid().err()
        } else {
            None
        };
        let offset_range_result = Self::validate_batch_offset_range(batch);
        if let Some(error) = crc_error {
            let next_offset = if offset_range_result.is_ok() {
                self.verified_next_offset(batch, Some(false))
            } else {
                None
            };
            return Err(self.batch_failure(batch, error, next_offset));
        }
        if let Err(error) = offset_range_result {
            return Err(self.batch_failure(batch, error, None));
        }
        Ok(())
    }

    fn validate_batch_offset_range(batch: &LogRecordBatch) -> Result<()> {
        let base_offset = batch.base_log_offset();
        let record_count = i64::from(batch.record_count());
        // Empty CDC batches can occupy an offset without emitting a record.
        if record_count < 0
            || batch
                .checked_next_log_offset()
                .is_none_or(|next_offset| record_count > next_offset - base_offset)
        {
            return Err(Error::corrupt_message(format!(
                "Invalid log batch offset range at {base_offset}"
            )));
        }
        Ok(())
    }

    /// Advances past the range the server scanned and pruned, guarding on the
    /// sentinel since an unfetched bucket sits at `EARLIEST_OFFSET` (-2) < -1.
    fn skip_filtered_range(&mut self) {
        if self.filtered_end_offset != NO_FILTERED_END_OFFSET {
            self.next_fetch_offset = self.next_fetch_offset.max(self.filtered_end_offset);
        }
    }

    /// Resolve the ReadContext for a given batch based on its schema_id.
    fn resolve_context_for_batch(&self, batch: &LogRecordBatch) -> Option<Arc<ReadContext>> {
        let schema_id = batch.schema_id();
        self.resolver.resolve(schema_id, self.is_remote)
    }
}

impl CompletedFetch for DefaultCompletedFetch {
    fn table_bucket(&self) -> &TableBucket {
        &self.table_bucket
    }

    fn api_error(&self) -> Option<&ApiError> {
        self.api_error.as_ref()
    }

    fn fetch_error_context(&self) -> Option<&FetchErrorContext> {
        self.fetch_error_context.as_ref()
    }

    fn take_error(&mut self) -> Option<Error> {
        self.error.take()
    }

    fn has_pending_error(&self) -> bool {
        self.error.is_some() || self.cached_batch_failure.is_some()
    }

    fn has_stale_batch_failure(&self, subscription: &Arc<BucketScanStatus>) -> bool {
        self.cached_batch_failure.is_some()
            && self
                .subscription
                .as_ref()
                .is_some_and(|previous| !Arc::ptr_eq(previous, subscription))
    }

    fn defer_error(&mut self, error: Error) {
        if self.cached_batch_failure.is_some() {
            // Reporting a deferred error would drain the fetch and clear the cached failure.
            return;
        }
        self.error = Some(error);
        self.consumed = false;
    }

    fn fetch_records(&mut self, max_records: usize) -> Result<FetchResult<Vec<ScanRecord>>> {
        if let Some(error) = self.error.take() {
            self.drain();
            return Err(error);
        }

        if let Some(api_error) = self.api_error.as_ref() {
            return Err(Error::FlussAPIError {
                api_error: ApiError {
                    code: api_error.code,
                    message: api_error.message.clone(),
                },
            });
        }

        if let Some(error) = self.cached_batch_error() {
            return Err(error);
        }

        if self.consumed {
            return Ok(FetchResult::Data(Vec::new()));
        }

        let mut scan_records = std::mem::take(&mut self.pending_records);

        while scan_records.len() < max_records {
            match self.fetch_one_record(&mut scan_records) {
                FetchStep::InProgress(()) => {}
                FetchStep::End => break,
                FetchStep::SchemaRequired(schema_id) => {
                    if scan_records.is_empty()
                        || scan_records
                            .last()
                            .is_some_and(|record| *record.change_type() == ChangeType::UpdateBefore)
                    {
                        self.pending_records = scan_records;
                        return Ok(FetchResult::SchemaRequired(schema_id));
                    }
                    return Ok(self.finish_records(scan_records));
                }
            }
        }

        // Keep a -U paired with its +U in the same poll batch: a KV changelog
        // writes the pair as consecutive records, and splitting it across polls
        // would expose an orphaned -U to retract-based CDC consumers. Mirrors
        // Java's `CompletedFetch.fetchRecords`.
        if scan_records
            .last()
            .is_some_and(|record| *record.change_type() == ChangeType::UpdateBefore)
        {
            match self.fetch_one_record(&mut scan_records) {
                FetchStep::InProgress(()) | FetchStep::End => {}
                FetchStep::SchemaRequired(schema_id) => {
                    self.pending_records = scan_records;
                    return Ok(FetchResult::SchemaRequired(schema_id));
                }
            }
        }

        if scan_records.is_empty()
            && let Some(error) = self.cached_batch_error()
        {
            return Err(error);
        }

        Ok(self.finish_records(scan_records))
    }

    fn fetch_batches(&mut self, max_batches: usize) -> Result<FetchResult<Vec<FetchedBatch>>> {
        if let Some(error) = self.error.take() {
            self.drain();
            return Err(error);
        }

        if let Some(error) = self.cached_batch_error() {
            return Err(error);
        }

        if let Some(api_error) = self.api_error.as_ref() {
            return Err(Error::FlussAPIError {
                api_error: ApiError {
                    code: api_error.code,
                    message: api_error.message.clone(),
                },
            });
        }

        if self.consumed {
            return Ok(FetchResult::Data(Vec::new()));
        }

        let mut batches = Vec::with_capacity(max_batches.min(16));

        for _ in 0..max_batches {
            let step = match self.next_fetched_batch() {
                Ok(step) => step,
                Err(failure) => {
                    self.cached_batch_failure = Some(failure);
                    break;
                }
            };
            match step {
                FetchStep::InProgress(fetched_batch) => batches.push(fetched_batch),
                FetchStep::End => break,
                FetchStep::SchemaRequired(schema_id) => {
                    if batches.is_empty() {
                        return Ok(FetchResult::SchemaRequired(schema_id));
                    }
                    return Ok(FetchResult::Data(batches));
                }
            }
        }

        if batches.is_empty()
            && let Some(error) = self.cached_batch_error()
        {
            return Err(error);
        }
        Ok(FetchResult::Data(batches))
    }

    fn is_consumed(&self) -> bool {
        self.consumed
    }

    fn records_read(&self) -> usize {
        self.records_read
    }

    fn drain(&mut self) {
        self.consumed = true;
        self.subscription = None;
        self.api_error = None;
        self.fetch_error_context = None;
        self.error = None;
        self.cached_batch_failure = None;
        self.pending_record_batch = None;
        self.pending_records.clear();
    }

    fn size_in_bytes(&self) -> usize {
        self.size_in_bytes
    }

    fn high_watermark(&self) -> i64 {
        self.high_watermark
    }

    fn is_initialized(&self) -> bool {
        self.initialized
    }

    fn set_initialized(&mut self, subscription: Option<Arc<BucketScanStatus>>) {
        self.initialized = true;
        self.subscription = subscription;
    }

    fn next_fetch_offset(&self) -> i64 {
        self.next_fetch_offset
    }
}

/// Completed fetch for remote log segments
/// Matches Java's RemoteCompletedFetch design - separate class for remote vs local
/// Holds RAII permit until consumed (data is in inner)
pub struct RemoteCompletedFetch {
    inner: DefaultCompletedFetch,
    permit: Option<PrefetchPermit>,
}

impl RemoteCompletedFetch {
    pub fn new(inner: DefaultCompletedFetch, permit: PrefetchPermit) -> Self {
        Self {
            inner,
            permit: Some(permit),
        }
    }
}

impl CompletedFetch for RemoteCompletedFetch {
    fn table_bucket(&self) -> &TableBucket {
        self.inner.table_bucket()
    }

    fn api_error(&self) -> Option<&ApiError> {
        self.inner.api_error()
    }

    fn fetch_error_context(&self) -> Option<&FetchErrorContext> {
        self.inner.fetch_error_context()
    }

    fn take_error(&mut self) -> Option<Error> {
        self.inner.take_error()
    }

    fn has_pending_error(&self) -> bool {
        self.inner.has_pending_error()
    }

    fn has_stale_batch_failure(&self, subscription: &Arc<BucketScanStatus>) -> bool {
        self.inner.has_stale_batch_failure(subscription)
    }

    fn defer_error(&mut self, error: Error) {
        self.inner.defer_error(error);
    }

    fn fetch_records(&mut self, max_records: usize) -> Result<FetchResult<Vec<ScanRecord>>> {
        self.inner.fetch_records(max_records)
    }

    fn fetch_batches(&mut self, max_batches: usize) -> Result<FetchResult<Vec<FetchedBatch>>> {
        self.inner.fetch_batches(max_batches)
    }

    fn is_consumed(&self) -> bool {
        self.inner.is_consumed()
    }

    fn records_read(&self) -> usize {
        self.inner.records_read()
    }

    fn drain(&mut self) {
        self.inner.drain();
        // Release permit immediately (don't wait for struct drop)
        // Critical: allows prefetch to continue even if Box<dyn CompletedFetch> kept around
        self.permit.take(); // drops permit here, triggers recycle notification
    }

    fn size_in_bytes(&self) -> usize {
        self.inner.size_in_bytes()
    }

    fn high_watermark(&self) -> i64 {
        self.inner.high_watermark()
    }

    fn is_initialized(&self) -> bool {
        self.inner.is_initialized()
    }

    fn set_initialized(&mut self, subscription: Option<Arc<BucketScanStatus>>) {
        self.inner.set_initialized(subscription)
    }

    fn next_fetch_offset(&self) -> i64 {
        self.inner.next_fetch_offset()
    }
}
// Permit released explicitly in drain() or automatically when struct drops

/// Pending fetch that waits for remote log file to be downloaded
pub struct RemotePendingFetch {
    segment: RemoteLogSegment,
    download_future: RemoteLogDownloadFuture,
    pos_in_log_segment: i32,
    fetch_offset: i64,
    high_watermark: i64,
    resolver: Arc<ReadContextResolver>,
}

impl RemotePendingFetch {
    pub fn new(
        segment: RemoteLogSegment,
        download_future: RemoteLogDownloadFuture,
        pos_in_log_segment: i32,
        fetch_offset: i64,
        high_watermark: i64,
        resolver: Arc<ReadContextResolver>,
    ) -> Self {
        Self {
            segment,
            download_future,
            pos_in_log_segment,
            fetch_offset,
            high_watermark,
            resolver,
        }
    }
}

impl PendingFetch for RemotePendingFetch {
    fn table_bucket(&self) -> &TableBucket {
        &self.segment.table_bucket
    }

    fn fetch_offset(&self) -> i64 {
        self.fetch_offset
    }

    fn is_completed(&self) -> bool {
        self.download_future.is_done()
    }

    fn to_completed_fetch(self: Box<Self>) -> Result<Box<dyn CompletedFetch>> {
        // Take the RemoteLogFile and destructure
        let remote_log_file = self.download_future.take_remote_log_file()?;
        let RemoteLogFile {
            file_path,
            file_size: _,
            permit,
        } = remote_log_file;

        // Open file for streaming (no memory allocation for entire file)
        let file = std::fs::File::open(&file_path)?;
        let file_size = file.metadata()?.len() as usize;

        // Create file-backed LogRecordsBatches with cleanup (streaming!)
        // Data will be read batch-by-batch on-demand, not all at once
        // FileSource will delete the file when dropped (after file is closed)
        let batches =
            LogRecordsBatches::from_file(file, self.pos_in_log_segment as usize, file_path)?;

        // Calculate size based on position offset
        let size_in_bytes = if self.pos_in_log_segment > 0 {
            let pos = self.pos_in_log_segment as usize;
            if pos >= file_size {
                return Err(Error::UnexpectedError {
                    message: format!("Position {pos} exceeds file size {file_size}"),
                    source: None,
                });
            }
            file_size - pos
        } else {
            file_size
        };

        // Create DefaultCompletedFetch
        let inner_fetch = DefaultCompletedFetch::new(
            self.segment.table_bucket.clone(),
            batches,
            size_in_bytes,
            self.resolver,
            true, // is_remote
            self.fetch_offset,
            self.high_watermark,
        );

        // Wrap it with RemoteCompletedFetch to hold the permit
        // Permit manages the prefetch slot (releases semaphore and notifies coordinator) when dropped;
        // file deletion is handled by FileCleanupGuard in the file-backed source created via from_file
        Ok(Box::new(RemoteCompletedFetch::new(inner_fetch, permit)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::table::read_context_resolver::ReadContextResolver;
    use crate::client::table::remote_log::{
        FetchError, FetchResult as DownloadResult, RemoteLogDownloadRequest, RemoteLogDownloader,
        RemoteLogFetcher,
    };
    use crate::client::{EARLIEST_OFFSET, WriteRecord};
    use crate::metadata::{
        Column, DataField, DataTypes, PhysicalTablePath, RowType, Schema, TableDescriptor,
        TableInfo, TablePath,
    };
    use crate::record::{
        BASE_OFFSET_LENGTH, BASE_OFFSET_OFFSET, COMMIT_TIMESTAMP_LENGTH, COMMIT_TIMESTAMP_OFFSET,
        LAST_OFFSET_DELTA_LENGTH, LAST_OFFSET_DELTA_OFFSET, LENGTH_LENGTH, LENGTH_OFFSET,
        LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2, LOG_OVERHEAD, MAGIC_OFFSET,
        MemoryLogRecordsArrowBuilder, RECORDS_OFFSET, ReadContext, SCHEMA_ID_OFFSET,
        record_batch_header_size, to_arrow_schema,
    };
    use crate::row::{DataGetters, GenericRow};
    use crate::test_utils::{
        build_append_only_batch, build_table_info, build_table_info_with_columns,
        header_field_shift, splice_change_type_vector, uncompressed_arrow_batch_config, update_crc,
        with_magic,
    };
    use arrow::array::{Array, Int32Array, StringArray};
    use std::future::Future;
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::Arc;

    fn expect_data<T>(result: FetchResult<T>) -> T {
        match result {
            FetchResult::Data(data) => data,
            FetchResult::SchemaRequired(schema_id) => {
                panic!("unexpected missing schema {schema_id}")
            }
        }
    }

    #[test]
    fn remote_read_failure_remains_a_fetch_error() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("remote.log");
        let data = batch_with_values(&[42])?;
        std::fs::write(&path, &data)?;
        let records = LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path.clone())?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .set_len(0)?;
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            records,
            data.len(),
            test_resolver()?,
            true,
            0,
            1,
        );

        let error = fetch_one(&mut fetch, true).expect_err("expected a file read failure");
        assert!(
            matches!(
                error,
                Error::UnexpectedError {
                    source: Some(_),
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(fetch.next_fetch_offset(), 0);
        Ok(())
    }

    #[test]
    fn file_body_io_failure_does_not_verify_a_resume_offset() -> Result<()> {
        let (row_type, data) = build_append_only_batch(&[(1, &"x".repeat(64 * 1024))]);
        let context = Arc::new(ReadContext::with_projection_pushdown(
            to_arrow_schema(&row_type)?,
            Arc::new(row_type.project(&[0])?),
            vec![0],
            true,
        )?);
        let resolver = ReadContextResolver::new(1, context.clone(), context, Some(vec![0]))
            .with_check_crc(false);
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("remote.log");
        std::fs::write(&path, &data)?;
        let records = LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path)?;
        let bytes_read = records.file_bytes_read();
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            records,
            data.len(),
            Arc::new(resolver),
            true,
            0,
            1,
        );
        let Some(Ok(batch)) = fetch.next_log_batch() else {
            panic!("expected a valid projected file batch");
        };
        let before = bytes_read.load(std::sync::atomic::Ordering::Relaxed);
        assert!(before < data.len());

        let io_error = std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
        let failure = fetch.batch_decode_failure(&batch, io_error.into());
        assert!(matches!(
            failure.cause.as_ref(),
            Error::IoUnexpectedError { .. }
        ));
        assert_eq!(failure.next_offset, None);
        assert_eq!(
            bytes_read.load(std::sync::atomic::Ordering::Relaxed),
            before
        );
        Ok(())
    }

    fn batch_with_values(values: &[i32]) -> Result<Vec<u8>> {
        let table_path = TablePath::new("db", "tbl");
        let table_info = Arc::new(build_table_info_with_columns(
            table_path.clone(),
            1,
            1,
            vec![DataField::new("id", DataTypes::int(), None)],
        ));
        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(1, table_info.get_row_type(), usize::MAX),
            false,
        )?;
        let mut row = GenericRow::new(1);
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));
        for &value in values {
            row.set_field(0, value);
            builder.append(&WriteRecord::for_append(
                table_info.clone(),
                physical_path.clone(),
                1,
                &row,
            ))?;
        }
        builder.build()
    }

    fn batch_header(base_offset: i64, length: i32) -> Vec<u8> {
        let mut header = vec![0_u8; LOG_OVERHEAD];
        header[BASE_OFFSET_OFFSET..BASE_OFFSET_OFFSET + BASE_OFFSET_LENGTH]
            .copy_from_slice(&base_offset.to_le_bytes());
        header[LENGTH_OFFSET..LENGTH_OFFSET + LENGTH_LENGTH].copy_from_slice(&length.to_le_bytes());
        header
    }

    fn undecodable_batch(
        magic: u8,
        base_offset: i64,
        last_offset_delta: i32,
        valid_crc: bool,
    ) -> Result<Vec<u8>> {
        let mut batch = with_magic(batch_with_values(&[42])?, magic);
        set_batch_offsets(&mut batch, base_offset, last_offset_delta);
        batch[record_batch_header_size(magic)?..].fill(0);
        if valid_crc {
            update_crc(&mut batch);
        }
        Ok(batch)
    }

    fn set_batch_offsets(batch: &mut [u8], base_offset: i64, last_offset_delta: i32) {
        batch[..8].copy_from_slice(&base_offset.to_le_bytes());
        let delta_offset = LAST_OFFSET_DELTA_OFFSET + header_field_shift(batch[MAGIC_OFFSET]);
        batch[delta_offset..delta_offset + LAST_OFFSET_DELTA_LENGTH]
            .copy_from_slice(&last_offset_delta.to_le_bytes());
    }

    fn incomplete_header(magic: u8) -> Result<Vec<u8>> {
        let size = record_batch_header_size(magic)? - 1;
        let mut batch = batch_header(1, (size - LOG_OVERHEAD) as i32);
        batch.resize(size, 0);
        batch[MAGIC_OFFSET] = magic;
        Ok(batch)
    }

    #[test]
    fn decode_error_reports_offsets_for_malformed_batches() -> Result<()> {
        let mut cases = vec![
            (1, batch_header(1, 0), "does not reach the magic byte", None),
            (1, batch_header(7, -1), "Invalid negative batch size", None),
        ];
        for magic in [LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2] {
            cases.extend([
                (
                    1,
                    undecodable_batch(magic, 1, 2, true)?,
                    "Invalid continuation marker",
                    Some(4),
                ),
                (1, incomplete_header(magic)?, "header size", None),
            ]);
        }
        for (base_offset, delta, values) in [
            (1, -1, &[42][..]),
            (i64::MAX, 0, &[42][..]),
            (-3, 0, &[42][..]),
            (EARLIEST_OFFSET, 0, &[42][..]),
            (1, 0, &[42, 43][..]),
        ] {
            let mut batch = with_magic(batch_with_values(values)?, LOG_MAGIC_VALUE_V2);
            set_batch_offsets(&mut batch, base_offset, delta);
            update_crc(&mut batch);
            cases.push((1, batch, "Invalid log batch offset range", None));
        }

        let bucket = TableBucket::new(1, 0);
        for (expected_offset, corrupt, expected_cause, expected_next_offset) in cases {
            for batch_mode in [false, true] {
                let mut fetch = DefaultCompletedFetch::new(
                    bucket.clone(),
                    LogRecordsBatches::new(corrupt.clone()),
                    corrupt.len(),
                    test_resolver_with_check_crc(false)?,
                    false,
                    1,
                    0,
                );
                let error = fetch_one(&mut fetch, batch_mode).expect_err("expected a decode error");
                let Error::LogDecodeError {
                    table_bucket,
                    offset,
                    next_offset,
                    source,
                    ..
                } = error
                else {
                    panic!("expected LogDecodeError, got {error:?}");
                };
                assert_eq!(
                    (table_bucket, offset, next_offset),
                    (bucket.clone(), expected_offset, expected_next_offset)
                );
                assert!(source.to_string().contains(expected_cause), "{source}");
            }
        }
        Ok(())
    }

    #[test]
    fn decode_error_checks_fetch_batch_boundaries() -> Result<()> {
        for (
            check_crc,
            projected,
            valid_crc,
            fetch_offset,
            has_preceding_batch,
            failed_base,
            following,
            expected,
        ) in [
            (false, true, false, 1, false, 1_i64, Some(4_i64), Some(4)),
            (false, true, false, 1, false, 1, Some(5), None),
            (false, true, true, 1, false, 1, Some(3), None),
            (false, true, false, 0, true, 1, None, None),
            (false, true, true, 0, true, 1, None, Some(4)),
            (false, false, true, 0, true, 1, None, Some(4)),
            (false, false, true, 1, false, 100, None, None),
            (false, false, true, 0, true, 2, None, None),
            (false, false, false, 1, false, 1, None, None),
            (false, true, false, 1, false, 1, None, None),
            (false, false, true, 2, false, 1, None, None),
            (false, false, true, 1, false, 1, Some(3), None),
            (false, false, false, 1, false, 1, Some(4), Some(4)),
            (true, false, false, 1, false, 1, Some(4), Some(4)),
            (true, false, false, 1, false, 1, Some(5), None),
            (true, false, false, 1, false, 1, None, None),
            (true, false, false, 0, true, 1, Some(4), Some(4)),
            (true, false, false, 0, true, 1, None, None),
            (false, false, true, 4, false, 1, Some(4), None),
        ] {
            let mut failed = undecodable_batch(LOG_MAGIC_VALUE_V1, 1, 2, valid_crc)?;
            failed[..8].copy_from_slice(&failed_base.to_le_bytes());
            let mut data = if has_preceding_batch {
                batch_with_values(&[42])?
            } else {
                Vec::new()
            };
            data.extend(failed);
            if let Some(following_offset) = following {
                let mut following = batch_with_values(&[42])?;
                following[..8].copy_from_slice(&following_offset.to_le_bytes());
                data.extend(following);
            }
            let expected_offset = if has_preceding_batch { 1 } else { fetch_offset };
            for batch_mode in [false, true] {
                let mut fetch = DefaultCompletedFetch::new(
                    TableBucket::new(1, 0),
                    LogRecordsBatches::new(data.clone()),
                    data.len(),
                    test_resolver_with_projection(check_crc, projected.then(|| vec![0]))?,
                    false,
                    fetch_offset,
                    10,
                );
                if has_preceding_batch {
                    assert_eq!(fetch_one(&mut fetch, batch_mode)?, 1);
                }
                let error = fetch_one(&mut fetch, batch_mode).expect_err("expected a decode error");
                let Error::LogDecodeError {
                    offset,
                    next_offset,
                    ..
                } = error
                else {
                    panic!("expected LogDecodeError, got {error:?}");
                };
                assert_eq!((offset, next_offset), (expected_offset, expected));
            }
        }

        let mut bad_range_and_crc = with_magic(batch_with_values(&[42, 43])?, LOG_MAGIC_VALUE_V2);
        set_batch_offsets(&mut bad_range_and_crc, 1, 0);
        let mut following_at_2 = batch_with_values(&[42])?;
        following_at_2[..8].copy_from_slice(&2_i64.to_le_bytes());
        bad_range_and_crc.extend(following_at_2);

        let mut corrupt_following = undecodable_batch(LOG_MAGIC_VALUE_V1, 1, 2, false)?;
        let mut incomplete_following = incomplete_header(LOG_MAGIC_VALUE_V1)?;
        incomplete_following[..8].copy_from_slice(&4_i64.to_le_bytes());
        corrupt_following.extend(incomplete_following);

        for data in [bad_range_and_crc, corrupt_following] {
            for batch_mode in [false, true] {
                let mut fetch = DefaultCompletedFetch::new(
                    TableBucket::new(1, 0),
                    LogRecordsBatches::new(data.clone()),
                    data.len(),
                    test_resolver()?,
                    false,
                    1,
                    10,
                );
                let error = fetch_one(&mut fetch, batch_mode).expect_err("expected a decode error");
                let Error::LogDecodeError {
                    offset,
                    next_offset,
                    source,
                    ..
                } = error
                else {
                    panic!("expected LogDecodeError, got {error:?}");
                };
                assert_eq!((offset, next_offset), (1, None));
                assert!(
                    source
                        .to_string()
                        .contains("Record batch is corrupt (stored crc = "),
                    "{source}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn corrupted_batch_fails_the_crc_check() -> Result<()> {
        let value = 0x0BAD_F00D_i32;
        let mut data = batch_with_values(&[value])?;
        let position = data[RECORDS_OFFSET..]
            .windows(4)
            .position(|bytes| bytes == value.to_le_bytes())
            .expect("the value is in the Arrow body");
        data[RECORDS_OFFSET + position] ^= 1;

        let directory = tempfile::tempdir()?;
        let path = directory.path().join("remote.log");
        std::fs::write(&path, &data)?;
        let fetch = |resolver, is_remote: bool| -> Result<DefaultCompletedFetch> {
            let records = if is_remote {
                LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path.clone())?
            } else {
                LogRecordsBatches::new(data.clone())
            };
            Ok(DefaultCompletedFetch::new(
                TableBucket::new(1, 0),
                records,
                data.len(),
                resolver,
                is_remote,
                0,
                0,
            ))
        };
        for is_remote in [false, true] {
            let error = fetch(test_resolver()?, is_remote)?
                .fetch_batches(1)
                .err()
                .expect("a corrupted batch must fail the fetch");
            let Error::LogDecodeError {
                offset,
                next_offset,
                source,
                ..
            } = &error
            else {
                panic!("unexpected error {error}");
            };
            assert_eq!(*offset, 0);
            assert_eq!(*next_offset, None);
            let cause = source.to_string();
            assert!(
                cause.contains("Record batch is corrupt (stored crc = "),
                "{cause}"
            );
        }

        let mut unchecked = fetch(test_resolver_with_check_crc(false)?, false)?;
        let batches = expect_data(unchecked.fetch_batches(1)?);
        let ids = batches[0]
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column");
        assert_eq!(ids.value(0), value ^ 1);
        assert!(LogRecordBatch::new(data.into()).ensure_valid().is_err());
        Ok(())
    }

    #[test]
    fn crc_is_checked_before_schema_resolution() -> Result<()> {
        let (_, mut data) = build_append_only_batch(&[(1, "a")]);
        data[SCHEMA_ID_OFFSET..SCHEMA_ID_OFFSET + 2].copy_from_slice(&99_i16.to_le_bytes());
        for batches in [false, true] {
            let mut fetch = DefaultCompletedFetch::new(
                TableBucket::new(1, 0),
                LogRecordsBatches::new(data.clone()),
                data.len(),
                test_resolver()?,
                false,
                0,
                1,
            );
            let error = fetch_one(&mut fetch, batches).expect_err("expected a CRC error");
            let cause = fetch_error_cause(&error);
            assert!(
                cause.contains("Record batch is corrupt (stored crc = "),
                "{cause}"
            );
        }
        Ok(())
    }

    fn fetch_one(fetch: &mut DefaultCompletedFetch, batches: bool) -> Result<usize> {
        if batches {
            Ok(expect_data(fetch.fetch_batches(1)?).len())
        } else {
            Ok(expect_data(fetch.fetch_records(1)?).len())
        }
    }

    fn fetch_error_cause(error: &Error) -> String {
        let Error::LogDecodeError { source: cause, .. } = error else {
            panic!("unexpected error {error}");
        };
        cause.to_string()
    }
    fn test_resolver() -> Result<Arc<ReadContextResolver>> {
        test_resolver_with_check_crc(true)
    }

    fn test_resolver_with_check_crc(check_crc: bool) -> Result<Arc<ReadContextResolver>> {
        test_resolver_with_projection(check_crc, None)
    }

    fn test_resolver_with_projection(
        check_crc: bool,
        projected_fields: Option<Vec<usize>>,
    ) -> Result<Arc<ReadContextResolver>> {
        let row_type = RowType::new(vec![DataField::new("id", DataTypes::int(), None)]);
        let arrow_schema = to_arrow_schema(&row_type)?;
        let row_type_arc = Arc::new(row_type);
        let local_ctx = Arc::new(ReadContext::new(
            arrow_schema.clone(),
            row_type_arc.clone(),
            false,
        ));
        let remote_ctx = Arc::new(ReadContext::new(arrow_schema, row_type_arc, true));
        Ok(Arc::new(
            ReadContextResolver::new(1, local_ctx, remote_ctx, projected_fields)
                .with_check_crc(check_crc),
        ))
    }

    fn table_info_with_column_ids(
        table_path: TablePath,
        schema_id: i32,
        columns: Vec<Column>,
    ) -> Result<TableInfo> {
        let schema = Schema::builder().with_columns(columns).build()?;
        let descriptor = TableDescriptor::builder()
            .schema(schema)
            .distributed_by(Some(1), vec![])
            .build()?;
        Ok(TableInfo::of(table_path, 1, schema_id, descriptor, 0, 0))
    }

    fn fetch_fixed_schema_batch(
        source_table_info: Arc<TableInfo>,
        target_table_info: &TableInfo,
        row: &GenericRow,
        is_remote: bool,
    ) -> Result<RecordBatch> {
        let source_schema_id = source_table_info.get_schema_id();
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(
            source_table_info.get_table_path().clone(),
        )));
        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(
                source_schema_id,
                source_table_info.get_row_type(),
                usize::MAX,
            ),
            false,
        )?;
        let record = WriteRecord::for_append(
            Arc::clone(&source_table_info),
            physical_table_path,
            source_schema_id,
            row,
        );
        builder.append(&record)?;
        let data = builder.build()?;

        let target_arrow_schema = to_arrow_schema(target_table_info.get_row_type())?;
        let target_row_type = Arc::new(target_table_info.get_row_type().clone());
        let local_ctx = Arc::new(
            ReadContext::new(
                target_arrow_schema.clone(),
                Arc::clone(&target_row_type),
                false,
            )
            .with_fluss_row_type(Arc::clone(&target_row_type)),
        );
        let remote_ctx = Arc::new(
            ReadContext::new(target_arrow_schema, Arc::clone(&target_row_type), true)
                .with_fluss_row_type(target_row_type),
        );
        let resolver = Arc::new(
            ReadContextResolver::new(
                target_table_info.get_schema_id() as i16,
                local_ctx,
                remote_ctx,
                None,
            )
            .with_fixed_schema(target_table_info.get_schema()),
        );
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(data.clone()),
            data.len(),
            Arc::clone(&resolver),
            is_remote,
            0,
            0,
        );

        assert!(matches!(
            fetch.fetch_batches(1)?,
            FetchResult::SchemaRequired(schema_id) if schema_id == source_schema_id as i16
        ));
        resolver.register_schema(source_schema_id as i16, source_table_info.get_schema())?;
        let fetched = expect_data(fetch.fetch_batches(1)?)
            .into_iter()
            .next()
            .expect("one fixed-schema batch");
        assert_eq!(fetched.schema_id, source_schema_id);
        assert_ne!(fetched.schema_id, target_table_info.get_schema_id());
        Ok(fetched.batch)
    }

    struct ErrorPendingFetch {
        table_bucket: TableBucket,
    }

    impl PendingFetch for ErrorPendingFetch {
        fn table_bucket(&self) -> &TableBucket {
            &self.table_bucket
        }

        fn fetch_offset(&self) -> i64 {
            5
        }

        fn is_completed(&self) -> bool {
            true
        }

        fn to_completed_fetch(self: Box<Self>) -> Result<Box<dyn CompletedFetch>> {
            Err(Error::UnexpectedError {
                message: "pending fetch failure".to_string(),
                source: None,
            })
        }
    }

    #[tokio::test]
    async fn await_not_empty_returns_wakeup_error() {
        let buffer = LogFetchBuffer::new(test_resolver().unwrap());
        buffer.wakeup();

        let result = buffer.await_not_empty(Duration::from_millis(10)).await;
        assert!(matches!(result, Err(Error::WakeupError { .. })));
    }

    #[tokio::test]
    async fn pending_file_open_failure_preserves_offset_and_releases_permit() -> Result<()> {
        struct MissingFileFetcher(PathBuf);
        impl RemoteLogFetcher for MissingFileFetcher {
            fn fetch(
                &self,
                _: &RemoteLogDownloadRequest,
            ) -> Pin<Box<dyn Future<Output = std::result::Result<DownloadResult, FetchError>> + Send>>
            {
                let file_path = self.0.clone();
                Box::pin(async move {
                    Ok(DownloadResult {
                        file_path,
                        file_size: 0,
                    })
                })
            }
        }
        let directory = tempfile::tempdir()?;
        let downloader = RemoteLogDownloader::new_with_fetcher(
            Arc::new(MissingFileFetcher(directory.path().join("missing.log"))),
            1,
            1,
            crate::test_utils::test_scanner_metrics(&TablePath::new("db", "tbl")),
        )?;
        let segment = RemoteLogSegment {
            segment_id: "missing".to_string(),
            start_offset: 0,
            end_offset: 10,
            size_in_bytes: 0,
            table_bucket: TableBucket::new(1, 0),
            max_timestamp: 0,
        };
        let buffer = LogFetchBuffer::new(test_resolver()?);
        // The second download needs the sole permit released by the first failure.
        for offset in [5, 6] {
            let download = downloader.request_remote_log("unused", &segment);
            let ready = Arc::new(Notify::new());
            let notification = ready.clone();
            download.on_complete(move || notification.notify_one());
            buffer.pend(Box::new(RemotePendingFetch::new(
                segment.clone(),
                download,
                0,
                offset,
                10,
                test_resolver()?,
            )));
            tokio::time::timeout(Duration::from_secs(5), ready.notified())
                .await
                .unwrap();
            buffer.try_complete(&segment.table_bucket);
            let mut failed = buffer.poll().expect("file-open error");
            assert_eq!(failed.next_fetch_offset(), offset);
            assert!(failed.take_error().is_some());
            assert!(buffer.poll().is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn await_not_empty_returns_pending_error() {
        let buffer = LogFetchBuffer::new(test_resolver().unwrap());
        let table_bucket = TableBucket::new(1, 0);
        buffer.pend(Box::new(ErrorPendingFetch {
            table_bucket: table_bucket.clone(),
        }));
        buffer.try_complete(&table_bucket);

        let result = buffer.await_not_empty(Duration::from_millis(10)).await;
        assert!(matches!(result, Ok(true)));

        let mut completed = buffer.poll().expect("completed fetch");
        assert_eq!(completed.next_fetch_offset(), 5);
        assert!(completed.take_error().is_some());
    }

    #[test]
    fn failed_fetch_discards_later_pending_fetches() {
        let buffer = LogFetchBuffer::new(test_resolver().unwrap());
        let table_bucket = TableBucket::new(1, 0);
        for _ in 0..2 {
            buffer.pend(Box::new(ErrorPendingFetch {
                table_bucket: table_bucket.clone(),
            }));
        }

        buffer.try_complete(&table_bucket);

        let mut failed = buffer.poll().expect("completed fetch");
        assert!(failed.take_error().is_some());
        // Nothing is left that keeps the bucket from being fetched again.
        assert!(buffer.buffered_buckets().is_empty());
    }

    #[tokio::test]
    async fn await_not_empty_returns_true_when_data_arrives_during_wait() {
        let buffer = Arc::new(LogFetchBuffer::new(test_resolver().unwrap()));
        let table_bucket = TableBucket::new(1, 0);

        let producer = Arc::clone(&buffer);
        let producer_bucket = table_bucket.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            producer.pend(Box::new(ErrorPendingFetch {
                table_bucket: producer_bucket.clone(),
            }));
            producer.try_complete(&producer_bucket);
        });

        // Timeout far exceeds the producer delay: must return as soon as data lands, and must
        // not strand until the deadline even if the notification races with the internal check.
        let start = Instant::now();
        let result = buffer.await_not_empty(Duration::from_secs(5)).await;
        assert!(matches!(result, Ok(true)));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn large_full_column_file_batches_use_two_reads() -> Result<()> {
        let (row_type, data) = build_append_only_batch(&[(7, &"x".repeat(64 * 1024))]);
        let schema = Schema::builder()
            .column("id", DataTypes::int())
            .column("name", DataTypes::string())
            .build()?;
        let row_type = Arc::new(row_type);
        let context = Arc::new(ReadContext::new(
            to_arrow_schema(&row_type)?,
            row_type,
            true,
        ));
        let resolver = Arc::new(
            ReadContextResolver::new(1, context.clone(), context, None)
                .with_fixed_schema(&schema)
                .with_check_crc(false),
        );
        let cdc = with_magic(
            splice_change_type_vector(&data, &[ChangeType::Insert]),
            LOG_MAGIC_VALUE_V2,
        );
        let dir = tempfile::tempdir()?;
        for bytes in [&data, &cdc] {
            for batches in [false, true] {
                let path = dir.path().join("remote.log");
                std::fs::write(&path, bytes)?;
                let records = LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path)?;
                let mut fetch = DefaultCompletedFetch::new(
                    TableBucket::new(1, 0),
                    records,
                    bytes.len(),
                    resolver.clone(),
                    true,
                    0,
                    1,
                );
                assert_eq!(fetch_one(&mut fetch, batches)?, 1);
                assert_eq!(fetch.batches.file_read_calls(), 2);
            }
        }
        Ok(())
    }

    #[test]
    fn default_completed_fetch_reads_records() -> Result<()> {
        let row_type = RowType::new(vec![
            DataField::new("id", DataTypes::int(), None),
            DataField::new("name", DataTypes::string(), None),
        ]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(1, &row_type, usize::MAX),
            false,
        )?;

        let mut row = GenericRow::new(2);
        row.set_field(0, 1_i32);
        row.set_field(1, "alice");
        let record = WriteRecord::for_append(table_info, physical_table_path, 1, &row);
        builder.append(&record)?;

        let data = builder.build()?;
        let log_records = LogRecordsBatches::new(data.clone());
        let arrow_schema = to_arrow_schema(&row_type)?;
        let row_type_arc = Arc::new(row_type);
        let local_ctx = Arc::new(ReadContext::new(
            arrow_schema.clone(),
            row_type_arc.clone(),
            false,
        ));
        let remote_ctx = Arc::new(ReadContext::new(arrow_schema, row_type_arc, true));
        let resolver = Arc::new(ReadContextResolver::new(1, local_ctx, remote_ctx, None));
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            log_records,
            data.len(),
            resolver,
            false,
            0,
            0,
        );

        let records = expect_data(fetch.fetch_records(10)?);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].offset(), 0);

        let empty = expect_data(fetch.fetch_records(10)?);
        assert!(empty.is_empty());

        Ok(())
    }

    #[test]
    fn fetch_batches_preserves_each_log_batch_metadata_after_slicing() -> Result<()> {
        let row_type = RowType::new(vec![DataField::new("id", DataTypes::int(), None)]);
        let table_path = TablePath::new("db", "tbl");
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));
        let mut data = Vec::new();

        for (offset, values, timestamp, schema_id) in [
            (0_i64, &[0_i32, 1][..], 1234_i64, 1),
            (2, &[2_i32][..], 5678, 2),
        ] {
            let mut builder = MemoryLogRecordsArrowBuilder::new(
                uncompressed_arrow_batch_config(schema_id, &row_type, usize::MAX),
                false,
            )?;
            for &value in values {
                let mut row = GenericRow::new(1);
                row.set_field(0, value);
                builder.append(&WriteRecord::for_append(
                    Arc::clone(&table_info),
                    Arc::clone(&physical_path),
                    schema_id,
                    &row,
                ))?;
            }
            let mut bytes = builder.build()?;
            if offset == 0 {
                bytes =
                    splice_change_type_vector(&bytes, &[ChangeType::Insert, ChangeType::Delete]);
            }
            // Stamp the header fields a leader assigns, which the client-side
            // builder leaves zeroed. Both of them sit before `CRC_OFFSET` and
            // the checksum only covers `SCHEMA_ID_OFFSET` onwards, so the batch
            // stays checksum-valid; the assertion below pins that.
            bytes[BASE_OFFSET_OFFSET..BASE_OFFSET_OFFSET + BASE_OFFSET_LENGTH]
                .copy_from_slice(&offset.to_le_bytes());
            bytes[COMMIT_TIMESTAMP_OFFSET..COMMIT_TIMESTAMP_OFFSET + COMMIT_TIMESTAMP_LENGTH]
                .copy_from_slice(&timestamp.to_le_bytes());
            data.extend(bytes);
        }

        // Guard the assumption above so this test cannot silently decode
        // corrupt input if the header layout or checksum coverage changes.
        for log_batch in LogRecordsBatches::new(data.clone()) {
            assert!(
                log_batch?.is_valid(),
                "the patched log batch should still pass its checksum"
            );
        }

        let schema = to_arrow_schema(&row_type)?;
        let row_type = Arc::new(row_type);
        let resolver = Arc::new(ReadContextResolver::new(
            1,
            Arc::new(ReadContext::new(
                schema.clone(),
                Arc::clone(&row_type),
                false,
            )),
            Arc::new(ReadContext::new(schema, row_type, true)),
            None,
        ));
        resolver.register_schema(2, table_info.get_schema())?;
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(data.clone()),
            data.len(),
            resolver,
            false,
            1,
            3,
        );

        let batches = expect_data(fetch.fetch_batches(10)?);
        assert_eq!(batches.len(), 2);
        assert_eq!(
            batches[0].change_types.as_deref(),
            Some([ChangeType::Delete].as_slice())
        );
        assert_eq!(batches[0].schema_id, 1);
        assert_eq!(batches[1].schema_id, 2);
        assert_eq!(
            (batches[0].base_offset, batches[0].commit_timestamp),
            (1, 1234)
        );
        assert_eq!(
            (batches[1].base_offset, batches[1].commit_timestamp),
            (2, 5678)
        );
        for (fetched, expected) in batches.iter().zip([1, 2]) {
            assert_eq!(fetched.batch.num_rows(), 1);
            let ids = fetched
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(ids.value(0), expected);
        }
        Ok(())
    }

    /// An empty fetch carrying only a filtered range, as the server sends when
    /// it prunes every batch it scanned.
    fn filtered_empty_fetch(
        fetch_offset: i64,
        filtered_end_offset: i64,
    ) -> Result<DefaultCompletedFetch> {
        Ok(DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(Vec::new()),
            0,
            test_resolver()?,
            false,
            fetch_offset,
            9,
        )
        .with_filtered_end_offset(filtered_end_offset))
    }

    #[test]
    fn filtered_empty_fetch_advances_past_the_filtered_range() -> Result<()> {
        let mut fetch = filtered_empty_fetch(4, 7)?;

        // Stays put until drained so the fetch still passes the next-in-line check.
        assert_eq!(fetch.next_fetch_offset(), 4);
        assert_eq!(fetch.high_watermark(), 9);

        let records = expect_data(fetch.fetch_records(10)?);
        assert!(records.is_empty());
        assert_eq!(fetch.next_fetch_offset(), 7);
        assert!(fetch.is_consumed());
        assert_eq!(fetch.records_read(), 0);
        Ok(())
    }

    #[test]
    fn filtered_empty_fetch_advances_the_batch_path_too() -> Result<()> {
        let mut fetch = filtered_empty_fetch(4, 7)?;

        let batches = expect_data(fetch.fetch_batches(10)?);
        assert!(batches.is_empty());
        assert_eq!(fetch.next_fetch_offset(), 7);
        assert!(fetch.is_consumed());
        Ok(())
    }

    /// The server also reports a filtered range alongside records when it prunes
    /// only the tail of what it scanned.
    #[test]
    fn fetch_with_records_still_skips_a_pruned_tail() -> Result<()> {
        let row_type = RowType::new(vec![
            DataField::new("id", DataTypes::int(), None),
            DataField::new("name", DataTypes::string(), None),
        ]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(1, &row_type, usize::MAX),
            false,
        )?;
        let mut row = GenericRow::new(2);
        row.set_field(0, 1_i32);
        row.set_field(1, "alice");
        builder.append(&WriteRecord::for_append(
            table_info,
            physical_table_path,
            1,
            &row,
        ))?;
        let data = builder.build()?;

        let arrow_schema = to_arrow_schema(&row_type)?;
        let row_type_arc = Arc::new(row_type);
        let local_ctx = Arc::new(ReadContext::new(
            arrow_schema.clone(),
            row_type_arc.clone(),
            false,
        ));
        let remote_ctx = Arc::new(ReadContext::new(arrow_schema, row_type_arc, true));
        let resolver = Arc::new(ReadContextResolver::new(1, local_ctx, remote_ctx, None));
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(data.clone()),
            data.len(),
            resolver,
            false,
            0,
            9,
        )
        .with_filtered_end_offset(5);

        let records = expect_data(fetch.fetch_records(10)?);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].offset(), 0);
        // The record ends at offset 1, but the server already scanned through 5.
        assert_eq!(fetch.next_fetch_offset(), 5);
        Ok(())
    }

    #[test]
    fn fetch_without_a_filtered_range_keeps_its_offset() -> Result<()> {
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(Vec::new()),
            0,
            test_resolver()?,
            false,
            4,
            9,
        );

        let records = expect_data(fetch.fetch_records(10)?);
        assert!(records.is_empty());
        assert_eq!(fetch.next_fetch_offset(), 4);
        Ok(())
    }

    /// A bucket subscribed at [`EARLIEST_OFFSET`] (-2) still holds that sentinel
    /// when its first fetch is drained, and -1 must not outrank it.
    #[test]
    fn fetch_without_a_filtered_range_keeps_a_sentinel_offset() -> Result<()> {
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(Vec::new()),
            0,
            test_resolver()?,
            false,
            EARLIEST_OFFSET,
            9,
        );

        let records = expect_data(fetch.fetch_records(10)?);
        assert!(records.is_empty());
        assert_eq!(fetch.next_fetch_offset(), EARLIEST_OFFSET);
        Ok(())
    }

    #[test]
    fn remote_projection_reads_historical_records() -> Result<()> {
        check_remote_projection(false)
    }

    #[test]
    fn remote_projection_reads_historical_batches() -> Result<()> {
        check_remote_projection(true)
    }

    fn check_remote_projection(batch_mode: bool) -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let mut tables = Vec::new();
        let mut data = Vec::new();
        for version in 0..3 {
            let fields = ["id", "middle", "added"]
                .iter()
                .take(version + 1)
                .map(|name| DataField::new(*name, DataTypes::int(), None))
                .collect();
            let mut table = build_table_info_with_columns(table_path.clone(), 1, 1, fields);
            table.schema_id = version as i32;
            let table = Arc::new(table);
            let mut builder = MemoryLogRecordsArrowBuilder::new(
                uncompressed_arrow_batch_config(version as i32, table.get_row_type(), usize::MAX),
                false,
            )?;
            for row_index in 0..2 {
                let mut row = GenericRow::new(version + 1);
                for field in 0..=version {
                    row.set_field(field, (version * 100 + row_index * 10 + field) as i32);
                }
                builder.append(&WriteRecord::for_append(
                    Arc::clone(&table),
                    Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone()))),
                    version as i32,
                    &row,
                ))?;
            }
            let mut bytes = builder.build()?;
            bytes[BASE_OFFSET_OFFSET..BASE_OFFSET_OFFSET + BASE_OFFSET_LENGTH]
                .copy_from_slice(&(version as i64 * 2).to_le_bytes());
            bytes[COMMIT_TIMESTAMP_OFFSET..COMMIT_TIMESTAMP_OFFSET + COMMIT_TIMESTAMP_LENGTH]
                .copy_from_slice(&(1000 + version as i64).to_le_bytes());
            data.extend(bytes);
            tables.push(table);
        }
        let target = &tables[2];
        for fields in [
            vec![0],
            vec![2],
            vec![2, 0],
            vec![1, 0],
            vec![2, 1, 0],
            vec![2, 0, 2],
        ] {
            let full_schema = to_arrow_schema(target.get_row_type())?;
            let output_schema = ReadContext::project_schema(full_schema.clone(), &fields)?;
            let row_type = Arc::new(target.get_row_type().project(&fields)?);
            let local = Arc::new(
                ReadContext::with_projection_pushdown(
                    full_schema.clone(),
                    Arc::clone(&row_type),
                    fields.clone(),
                    false,
                )?
                .with_fluss_row_type(Arc::clone(&row_type)),
            );
            let remote = Arc::new(
                ReadContext::with_projection_pushdown(
                    full_schema,
                    Arc::clone(&row_type),
                    fields.clone(),
                    true,
                )?
                .with_fluss_row_type(row_type),
            );
            let resolver = Arc::new(
                ReadContextResolver::new(2, local, remote, Some(fields.clone()))
                    .with_fixed_schema(target.get_schema()),
            );
            let directory = tempfile::tempdir()?;
            let path = directory.path().join("remote.log");
            std::fs::write(&path, &data)?;
            let log_batches = LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path)?;
            let mut fetch = DefaultCompletedFetch::new(
                TableBucket::new(1, 0),
                log_batches,
                data.len(),
                Arc::clone(&resolver),
                true,
                1,
                6,
            );
            let mut offsets = Vec::new();
            for _ in 0..16 {
                if fetch.is_consumed() {
                    break;
                }
                if batch_mode {
                    match fetch.fetch_batches(1)? {
                        FetchResult::SchemaRequired(id) => {
                            resolver.register_schema(id, tables[id as usize].get_schema())?
                        }
                        FetchResult::Data(batches) => {
                            for fetched in batches {
                                assert_eq!(fetched.batch.schema(), output_schema);
                                for row in 0..fetched.batch.num_rows() {
                                    let offset = fetched.base_offset + row as i64;
                                    let version = offset as usize / 2;
                                    assert_eq!(fetched.commit_timestamp, 1000 + version as i64);
                                    for (column, field) in fields.iter().enumerate() {
                                        let values = fetched
                                            .batch
                                            .column(column)
                                            .as_any()
                                            .downcast_ref::<Int32Array>()
                                            .unwrap();
                                        assert_eq!(values.is_null(row), *field > version);
                                        if *field <= version {
                                            assert_eq!(
                                                values.value(row),
                                                (version * 100 + offset as usize % 2 * 10 + field)
                                                    as i32
                                            );
                                        }
                                    }
                                    offsets.push(offset);
                                }
                            }
                        }
                    }
                } else {
                    match fetch.fetch_records(1)? {
                        FetchResult::SchemaRequired(id) => {
                            resolver.register_schema(id, tables[id as usize].get_schema())?
                        }
                        FetchResult::Data(records) => {
                            for record in records {
                                let offset = record.offset();
                                let version = offset as usize / 2;
                                assert_eq!(record.timestamp(), 1000 + version as i64);
                                for (column, field) in fields.iter().enumerate() {
                                    assert_eq!(record.row.is_null_at(column)?, *field > version);
                                    if *field <= version {
                                        assert_eq!(
                                            record.row.get_int(column)?,
                                            (version * 100 + offset as usize % 2 * 10 + field)
                                                as i32
                                        );
                                    }
                                }
                                offsets.push(offset);
                            }
                        }
                    }
                }
            }
            assert!(fetch.is_consumed(), "projected fetch did not finish");
            assert_eq!(offsets, vec![1, 2, 3, 4, 5]);
            assert_eq!(fetch.next_fetch_offset(), 6);
            // For both projections the server sends only id from the oldest batch.
            // Reuse the resolver populated by the remote read above.
            if fields == [0] || fields == [2, 0] {
                let id = fields.len() - 1;
                let length = i32::from_le_bytes(
                    data[LENGTH_OFFSET..LENGTH_OFFSET + LENGTH_LENGTH]
                        .try_into()
                        .unwrap(),
                ) as usize
                    + LOG_OVERHEAD;
                let mut local_fetch = DefaultCompletedFetch::new(
                    TableBucket::new(1, 0),
                    LogRecordsBatches::new(data[..length].to_vec()),
                    length,
                    Arc::clone(&resolver),
                    false,
                    0,
                    2,
                );
                if batch_mode {
                    let batches = expect_data(local_fetch.fetch_batches(1)?);
                    assert_eq!(batches[0].batch.schema(), output_schema);
                    assert_eq!(batches[0].batch.num_rows(), 2);
                    if id == 1 {
                        assert_eq!(batches[0].batch.column(0).null_count(), 2);
                    }
                    assert_eq!(
                        batches[0]
                            .batch
                            .column(id)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .values()
                            .as_ref(),
                        &[0, 10]
                    );
                } else {
                    let records = expect_data(local_fetch.fetch_records(2)?);
                    assert_eq!(records.len(), 2);
                    if id == 1 {
                        assert!(records[0].row.is_null_at(0)?);
                    }
                    assert_eq!(records[0].row.get_int(id)?, 0);
                    assert_eq!(records[1].row.get_int(id)?, 10);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn fixed_schema_fetch_batches_pads_missing_columns() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let old_fields = vec![DataField::new("id", DataTypes::int(), None)];
        let new_fields = vec![
            DataField::new("id", DataTypes::int(), None),
            DataField::new("name", DataTypes::string(), None),
        ];
        let old_table_info = Arc::new(build_table_info_with_columns(
            table_path.clone(),
            1,
            1,
            old_fields,
        ));
        let old_row_type = old_table_info.get_row_type().clone();
        let new_table_info = build_table_info_with_columns(table_path.clone(), 1, 1, new_fields);
        let new_row_type = new_table_info.get_row_type().clone();
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(0, &old_row_type, usize::MAX),
            false,
        )?;

        let mut row = GenericRow::new(1);
        row.set_field(0, 1_i32);
        let record = WriteRecord::for_append(old_table_info.clone(), physical_table_path, 1, &row);
        builder.append(&record)?;

        let data = builder.build()?;
        let new_arrow_schema = to_arrow_schema(&new_row_type)?;
        let new_row_type_arc = Arc::new(new_row_type);
        let local_ctx = Arc::new(
            ReadContext::new(new_arrow_schema.clone(), new_row_type_arc.clone(), false)
                .with_fluss_row_type(new_row_type_arc.clone()),
        );
        let remote_ctx = Arc::new(
            ReadContext::new(new_arrow_schema.clone(), new_row_type_arc.clone(), true)
                .with_fluss_row_type(new_row_type_arc),
        );
        let resolver = Arc::new(
            ReadContextResolver::new(1, local_ctx, remote_ctx, None)
                .with_fixed_schema(new_table_info.get_schema()),
        );

        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(data.clone()),
            data.len(),
            Arc::clone(&resolver),
            false,
            0,
            0,
        );

        assert!(matches!(
            fetch.fetch_batches(10)?,
            FetchResult::SchemaRequired(0)
        ));
        resolver.register_schema(0, old_table_info.get_schema())?;

        let batches = expect_data(fetch.fetch_batches(10)?);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0].batch;
        assert_eq!(batch.schema(), new_arrow_schema);
        assert_eq!(batches[0].schema_id, 0);
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.column(1).null_count(), 1);

        Ok(())
    }

    #[test]
    fn fixed_schema_fetch_batches_preserves_renamed_column_by_id() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let source_table_info = Arc::new(table_info_with_column_ids(
            table_path.clone(),
            0,
            vec![
                Column::new("id", DataTypes::int()).with_id(0),
                Column::new("old_name", DataTypes::string()).with_id(1),
            ],
        )?);
        let target_table_info = table_info_with_column_ids(
            table_path,
            1,
            vec![
                Column::new("id", DataTypes::int()).with_id(0),
                Column::new("new_name", DataTypes::string()).with_id(1),
            ],
        )?;
        let mut row = GenericRow::new(2);
        row.set_field(0, 1_i32);
        row.set_field(1, "alice");

        for is_remote in [false, true] {
            let batch = fetch_fixed_schema_batch(
                Arc::clone(&source_table_info),
                &target_table_info,
                &row,
                is_remote,
            )?;
            assert_eq!(batch.schema().field(1).name(), "new_name");
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("renamed string column");
            assert_eq!(names.null_count(), 0);
            assert_eq!(names.value(0), "alice");
        }
        Ok(())
    }

    #[test]
    fn fixed_schema_fetch_batches_does_not_alias_same_name_with_different_id() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let source_table_info = Arc::new(table_info_with_column_ids(
            table_path.clone(),
            0,
            vec![
                Column::new("id", DataTypes::int()).with_id(0),
                Column::new("name", DataTypes::string()).with_id(1),
            ],
        )?);
        let target_table_info = table_info_with_column_ids(
            table_path,
            1,
            vec![
                Column::new("id", DataTypes::int()).with_id(0),
                Column::new("name", DataTypes::string()).with_id(2),
            ],
        )?;
        let mut row = GenericRow::new(2);
        row.set_field(0, 1_i32);
        row.set_field(1, "alice");

        for is_remote in [false, true] {
            let batch = fetch_fixed_schema_batch(
                Arc::clone(&source_table_info),
                &target_table_info,
                &row,
                is_remote,
            )?;
            assert_eq!(batch.column(1).null_count(), 1);
        }
        Ok(())
    }

    /// A `-U`/`+U` pair must not be split across polls: even when `max_records`
    /// falls between them, `fetch_records` pulls the matching `+U` so the batch
    /// ends on a complete pair (mirrors Java `CompletedFetch.fetchRecords`).
    #[test]
    fn fetch_records_keeps_update_before_after_pair_together() -> Result<()> {
        let row_type = RowType::new(vec![DataField::new("id", DataTypes::int(), None)]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(1, &row_type, usize::MAX),
            false,
        )?;
        for id in [10_i32, 20, 20] {
            let mut row = GenericRow::new(1);
            row.set_field(0, id);
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                physical_table_path.clone(),
                1,
                &row,
            );
            builder.append(&record)?;
        }
        let append_only = builder.build()?;

        // Synthesize a changelog batch carrying +I, -U, +U.
        let change_types = [
            ChangeType::Insert,
            ChangeType::UpdateBefore,
            ChangeType::UpdateAfter,
        ];
        let data = splice_change_type_vector(&append_only, &change_types);

        let read_context = Arc::new(ReadContext::new(
            to_arrow_schema(&row_type)?,
            Arc::new(row_type.clone()),
            false,
        ));
        let remote_ctx = Arc::new(ReadContext::new(
            to_arrow_schema(&row_type)?,
            Arc::new(row_type),
            true,
        ));
        let resolver = Arc::new(ReadContextResolver::new(1, read_context, remote_ctx, None));
        let mut fetch = DefaultCompletedFetch::new(
            TableBucket::new(1, 0),
            LogRecordsBatches::new(data.clone()),
            data.len(),
            resolver,
            false,
            0,
            0,
        );

        // max_records=2 cuts between -U (offset 1) and +U (offset 2); the pairing
        // guard pulls the +U so the batch ends on a complete pair.
        let records = expect_data(fetch.fetch_records(2)?);
        assert_eq!(records.len(), 3, "pair guard should append the matching +U");
        assert_eq!(*records[0].change_type(), ChangeType::Insert);
        assert_eq!(*records[1].change_type(), ChangeType::UpdateBefore);
        assert_eq!(*records[2].change_type(), ChangeType::UpdateAfter);

        let rest = expect_data(fetch.fetch_records(10)?);
        assert!(rest.is_empty(), "all records consumed");

        Ok(())
    }
}
