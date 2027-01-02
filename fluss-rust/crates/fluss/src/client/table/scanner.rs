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

use crate::client::connection::FlussConnection;
use crate::client::credentials::SecurityTokenManager;
use crate::client::metadata::Metadata;
use crate::client::table::batch_scanner::LimitBatchScanner;
use crate::client::table::log_fetch_buffer::{
    CompletedFetch, DefaultCompletedFetch, FetchErrorAction, FetchErrorContext, FetchErrorLogLevel,
    FetchResult, LogFetchBuffer, NO_FILTERED_END_OFFSET, RemotePendingFetch,
};
use crate::client::table::read_context_resolver::ReadContextResolver;
use crate::client::table::remote_log::{
    RemoteLogDirectory, RemoteLogDownloader, RemoteLogFetchInfo,
};
use crate::client::{BoundedLogReadRange, ClientSchemaGetter, RecordBatchLogReader};
use crate::config::Config;
use crate::error::Error::UnsupportedOperation;
use crate::error::{ApiError, Error, FlussError, Result};
use crate::metadata::{
    LogFormat, PhysicalTablePath, RowType, SchemaInfo, TableBucket, TableInfo, TableOrPartition,
    TablePath,
};
use crate::metrics::ScannerMetrics;
use crate::predicate::{Predicate, to_pb_predicate};
use crate::proto::{
    ErrorResponse, FetchLogRequest, FetchLogResponse, PbFetchLogReqForBucket,
    PbFetchLogReqForTable, PbPredicate,
};
pub use crate::record::variant_projection::ScanProjection;
use crate::record::{
    LogRecordsBatches, ReadContext, ScanBatch, ScanColumns, ScanRecord, ScanRecords,
    VariantProjection, to_arrow_schema,
};
use crate::rpc::{RpcClient, RpcError, message};
use crate::util::FairBucketStatusMap;
use crate::{PartitionId, TableId};
use arrow_schema::SchemaRef;
use log::{debug, warn};
use parking_lot::{Mutex, RwLock};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    slice::from_ref,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;

use crate::client::consumer_offsets::ConsumerGroup;
use crate::client::{ConsumerGroupOptions, OffsetAndMetadata};

mod consumer_group;
mod offset_fetcher;

pub(super) const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_millis(500);

pub struct TableScan<'a> {
    conn: &'a FlussConnection,
    consumer_group: Option<ConsumerGroupOptions>,
    table_info: TableInfo,
    metadata: Arc<Metadata>,
    /// Column indices to project. None means all columns, Some(vec) means only the specified columns (non-empty).
    projected_fields: Option<ScanColumns>,
    /// Whether to align evolved schemas back to the scanner creation schema.
    fixed_schema: bool,
    /// Optional row limit. When set, callers may construct a [`BatchScanner`] for a one-shot bounded scan.
    limit: Option<i32>,
    /// Filter pushed down to the server, encoded eagerly so that an unresolvable
    /// column is reported by [`Self::filter`] rather than at scanner creation.
    filter: Option<PbPredicate>,
}

/// Internal bridge for language bindings that need the output layout before polling.
#[doc(hidden)]
pub mod bindings {
    use super::{ScanColumns, TableScan};
    use crate::metadata::Column;

    pub fn projected_columns(scan: &TableScan<'_>) -> Vec<Column> {
        let columns = scan.table_info.get_schema().columns();
        match &scan.projected_fields {
            None => columns.to_vec(),
            Some(ScanColumns {
                variant: Some(plan),
                ..
            }) => plan.output.clone(),
            Some(plan) => plan.indices.iter().map(|&i| columns[i].clone()).collect(),
        }
    }
}

impl<'a> TableScan<'a> {
    pub fn new(conn: &'a FlussConnection, table_info: TableInfo, metadata: Arc<Metadata>) -> Self {
        Self {
            conn,
            consumer_group: None,
            table_info,
            metadata,
            projected_fields: None,
            fixed_schema: true,
            limit: None,
            filter: None,
        }
    }

    /// Enables persisted offsets for a manually assigned consumer group.
    /// Existing subscriptions still use their explicit starting offsets; use
    /// `subscribe_from_committed` to restore them. By default, poll triggers an asynchronous commit when the five-second interval is due.
    pub fn with_consumer_group(mut self, options: ConsumerGroupOptions) -> Result<Self> {
        options.validate()?;
        self.consumer_group = Some(options);
        Ok(self)
    }

    /// Controls how log scanners handle schema evolution.
    ///
    /// When enabled, batches written with older schemas are decoded with their
    /// write-time schema and then aligned to the schema captured when the
    /// scanner is created; missing columns are returned as nulls. This is the
    /// default for both row and batch log scanners, ensuring that a scan exposes
    /// one stable schema. When explicitly disabled, records and batches keep
    /// their write-time schema and may have different column counts across
    /// schema changes. Log-table [`LimitBatchScanner`]s require fixed-schema mode
    /// because they return all decoded log batches as one `RecordBatch`.
    pub fn with_fixed_schema(mut self, fixed_schema: bool) -> Self {
        self.fixed_schema = fixed_schema;
        self
    }

    /// Sets a row limit for the scan, enabling [`Self::create_bucket_batch_scanner`].
    ///
    /// The limit must be positive. A limit is incompatible with the log
    /// scanners, which reject it.
    pub fn limit(mut self, n: i32) -> Result<Self> {
        if n <= 0 {
            return Err(Error::IllegalArgument {
                message: format!("Scan limit must be positive, got {n}"),
            });
        }
        self.limit = Some(n);
        Ok(self)
    }

    /// Pushes `predicate` down to the log scanners, which skip whole record
    /// batches whose statistics cannot match.
    ///
    /// This only reduces what is fetched, so a scan still returns a superset of
    /// the matching rows and callers needing exact results must filter again.
    ///
    /// # Errors
    /// Returns an error if a column is missing from the table, has no schema
    /// field id, or holds a literal its declared type cannot represent exactly.
    pub fn filter(mut self, predicate: Predicate) -> Result<Self> {
        // Resolve against the full row type: the server evaluates the filter
        // before projection, so projected indices would name the wrong columns.
        self.filter = Some(to_pb_predicate(&predicate, self.table_info.get_row_type())?);
        Ok(self)
    }

    /// Batch scanners have no predicate field in their request; reject a
    /// configured filter rather than silently ignoring it.
    fn reject_filter(&self, scanner: &str) -> Result<()> {
        if self.filter.is_some() {
            return Err(Error::UnsupportedOperation {
                message: format!(
                    "{scanner} doesn't support filter pushdown. Table: {}",
                    self.table_info.table_path
                ),
            });
        }
        Ok(())
    }

    /// Log scanners don't support limit pushdown; reject a configured limit
    /// rather than silently ignoring it.
    fn reject_limit(&self, scanner: &str) -> Result<()> {
        if let Some(limit) = self.limit {
            return Err(Error::UnsupportedOperation {
                message: format!(
                    "{scanner} doesn't support limit pushdown. Table: {}, requested limit: {limit}",
                    self.table_info.table_path
                ),
            });
        }
        Ok(())
    }

    /// Creates a one-shot bounded scan of `table_bucket`.
    ///
    /// Requires a previously-configured limit via [`Self::limit`]. Creation is
    /// cheap; the `LimitScanRequest` runs on the first
    /// [`LimitBatchScanner::next_batch`].
    pub fn create_bucket_batch_scanner(
        self,
        table_bucket: TableBucket,
    ) -> Result<LimitBatchScanner> {
        if self.consumer_group.is_some() {
            return Err(Error::UnsupportedOperation {
                message: "Consumer offsets require a log scanner".into(),
            });
        }
        self.reject_filter("BatchScanner")?;
        self.reject_variant_fields()?;
        let limit = self.limit.ok_or_else(|| Error::IllegalArgument {
            message: "create_bucket_batch_scanner requires a limit configured via .limit(n)"
                .to_string(),
        })?;
        validate_limit_scan_fixed_schema(&self.table_info, self.fixed_schema)?;
        if table_bucket.table_id() != self.table_info.table_id {
            return Err(Error::IllegalArgument {
                message: format!(
                    "Bucket table_id {} does not match scan table_id {}",
                    table_bucket.table_id(),
                    self.table_info.table_id
                ),
            });
        }
        // An uncached count is checked by the scan once it fetches the partition's metadata.
        let bucket_count = self
            .metadata
            .get_cluster()
            .bucket_count(table_bucket.table_or_partition());
        if table_bucket.bucket_id() < 0
            || bucket_count.is_some_and(|bucket_count| table_bucket.bucket_id() >= bucket_count)
        {
            return Err(Error::IllegalArgument {
                message: format!(
                    "Bucket id {} out of range{}",
                    table_bucket.bucket_id(),
                    bucket_count
                        .map(|count| format!(" for {count} buckets"))
                        .unwrap_or_default()
                ),
            });
        }
        // Log tables decode as Arrow IPC, so only ARROW format is supported (KV
        // tables use the value-record path and are exempt).
        if !self.table_info.has_primary_key() {
            validate_scan_support(&self.table_info.table_path, &self.table_info)?;
        }
        // Pre-seed the current schema; older versions are fetched lazily while
        // decoding log or KV batches. Mirrors `Table::new_lookup`.
        let latest = SchemaInfo::new(
            self.table_info.get_schema().clone(),
            self.table_info.get_schema_id(),
        );
        let schema_getter = Arc::new(ClientSchemaGetter::new(
            self.table_info.table_path.clone(),
            self.conn.get_admin()?,
            latest,
        ));
        Ok(LimitBatchScanner::new(
            self.conn.get_connections(),
            self.metadata.clone(),
            self.table_info,
            schema_getter,
            self.projected_fields.map(|p| p.indices),
            table_bucket,
            limit,
        ))
    }

    /// Projects the scan to only include specified columns by their indices.
    ///
    /// # Arguments
    /// * `column_indices` - Zero-based indices of columns to include in the scan
    ///
    /// # Errors
    /// Returns an error if `column_indices` is empty, contains duplicates, or has an out-of-range index.
    ///
    /// # Example
    /// ```
    /// # use fluss::client::FlussConnection;
    /// # use fluss::config::Config;
    /// # use fluss::error::Result;
    /// # use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};
    /// # use fluss::row::{DataGetters, InternalRow};
    /// # use std::time::Duration;
    ///
    /// # pub async fn example() -> Result<()> {
    ///     let mut config = Config::default();
    ///     config.bootstrap_servers = "127.0.0.1:9123".to_string();
    ///     let conn = FlussConnection::new(config).await?;
    ///
    ///     let table_descriptor = TableDescriptor::builder()
    ///         .schema(
    ///             Schema::builder()
    ///                 .column("col1", DataTypes::int())
    ///                 .column("col2", DataTypes::string())
    ///                 .column("col3", DataTypes::string())
    ///                 .column("col4", DataTypes::string())
    ///             .build()?,
    ///         ).build()?;
    ///     let table_path = TablePath::new("fluss".to_owned(), "rust_test_long".to_owned());
    ///     let admin = conn.get_admin()?;
    ///     admin.create_table(&table_path, &table_descriptor, true)
    ///         .await?;
    ///     let table_info = admin.get_table_info(&table_path).await?;
    ///     let table = conn.get_table(&table_path).await?;
    ///
    ///     // Project columns by indices
    ///     let scanner = table.new_scan().project(&[0, 2, 3])?.create_log_scanner()?;
    ///     let scan_records = scanner.poll(Duration::from_secs(10)).await?;
    ///     for record in scan_records {
    ///         let row = record.row();
    ///         println!(
    ///             "{{{}, {}, {}}}@{}",
    ///             row.get_int(0)?,
    ///             row.get_string(2)?,
    ///             row.get_string(3)?,
    ///             record.offset()
    ///         );
    ///     }
    ///     # Ok(())
    /// # }
    /// ```
    pub fn project(mut self, column_indices: &[usize]) -> Result<Self> {
        if column_indices.is_empty() {
            return Err(Error::IllegalArgument {
                message: "Column indices cannot be empty".to_string(),
            });
        }
        let field_count = self.table_info.row_type().fields().len();
        let mut seen = HashSet::with_capacity(column_indices.len());
        for &idx in column_indices {
            if idx >= field_count {
                return Err(Error::IllegalArgument {
                    message: format!(
                        "Column index {} out of range (max: {})",
                        idx,
                        field_count - 1
                    ),
                });
            }
            if !seen.insert(idx) {
                return Err(Error::IllegalArgument {
                    message: format!("Duplicate column index: {idx}"),
                });
            }
        }
        self.projected_fields = Some(ScanColumns {
            indices: column_indices.to_vec(),
            variant: None,
        });
        Ok(self)
    }

    /// Select literal columns and VARIANT fields separately, in output order.
    /// Field selections require a record-mode log scan. Use positional access
    /// when multiple selections produce the same name.
    pub fn project_fields(self, fields: &[ScanProjection<'_>]) -> Result<Self> {
        let plan = VariantProjection::plan(
            self.table_info.get_schema().columns(),
            fields.iter().cloned(),
            false,
        )?;
        self.apply_projection(plan)
    }

    fn apply_projection(mut self, plan: ScanColumns) -> Result<Self> {
        if plan.variant.is_none() {
            return self.project(&plan.indices);
        }
        self.projected_fields = Some(plan);
        Ok(self)
    }

    fn reject_variant_fields(&self) -> Result<()> {
        if self
            .projected_fields
            .as_ref()
            .is_some_and(|p| p.variant.is_some())
        {
            return Err(UnsupportedOperation {
                message: "VARIANT field projection requires a record-mode log scanner".into(),
            });
        }
        Ok(())
    }

    /// Projects columns by name. Record-mode log scans also accept a top-level
    /// VARIANT field (`v:key`) or a nullable cast (`v:key::INT`). Exact column names
    /// take precedence. Missing fields and failed casts yield SQL NULL.
    ///
    /// # Arguments
    /// * `column_names` - Names of columns to include in the scan
    ///
    /// # Errors
    /// Returns an error for an empty selection, unknown names or invalid fields.
    /// Whole-column-only scans reject duplicates. Mixed projections preserve repeats.
    ///
    /// # Example
    /// ```
    /// # use fluss::client::FlussConnection;
    /// # use fluss::config::Config;
    /// # use fluss::error::Result;
    /// # use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};
    /// # use fluss::row::{DataGetters, InternalRow};
    /// # use std::time::Duration;
    ///
    /// # pub async fn example() -> Result<()> {
    ///     let mut config = Config::default();
    ///     config.bootstrap_servers = "127.0.0.1:9123".to_string();
    ///     let conn = FlussConnection::new(config).await?;
    ///
    ///     let table_descriptor = TableDescriptor::builder()
    ///         .schema(
    ///             Schema::builder()
    ///                 .column("col1", DataTypes::int())
    ///                 .column("col2", DataTypes::string())
    ///                 .column("col3", DataTypes::string())
    ///             .build()?,
    ///         ).build()?;
    ///     let table_path = TablePath::new("fluss".to_owned(), "rust_test_long".to_owned());
    ///     let admin = conn.get_admin()?;
    ///     admin.create_table(&table_path, &table_descriptor, true)
    ///         .await?;
    ///     let table = conn.get_table(&table_path).await?;
    ///
    ///     // Project columns by column names
    ///     let scanner = table.new_scan().project_by_name(&["col1", "col3"])?.create_log_scanner()?;
    ///     let scan_records = scanner.poll(Duration::from_secs(10)).await?;
    ///     for record in scan_records {
    ///         let row = record.row();
    ///         println!(
    ///             "{{{}, {}}}@{}",
    ///             row.get_int(0)?,
    ///             row.get_string(1)?,
    ///             record.offset()
    ///         );
    ///     }
    ///     # Ok(())
    /// # }
    /// ```
    pub fn project_by_name(self, column_names: &[&str]) -> Result<Self> {
        if column_names.is_empty() {
            return Err(Error::IllegalArgument {
                message: "Column names cannot be empty".to_string(),
            });
        }
        let plan = VariantProjection::parse(self.table_info.get_schema().columns(), column_names)?;
        if plan.variant.is_none() {
            let mut seen = HashSet::with_capacity(column_names.len());
            for &name in column_names {
                if !seen.insert(name) {
                    return Err(Error::IllegalArgument {
                        message: format!("Duplicate column name: '{name}'"),
                    });
                }
            }
        }
        self.apply_projection(plan)
    }

    /// Creates a record-mode log scanner, polled for individual [`ScanRecord`]s.
    ///
    /// Works on log tables and on primary-key (KV) tables. For a primary-key
    /// table this subscribes to its CDC changelog: each [`ScanRecord`] carries a
    /// [`ChangeType`](crate::record::ChangeType) — `+I` (insert), `-U`
    /// (update-before), `+U` (update-after) or `-D` (delete). A log table yields
    /// `+A` (append-only) for every record. Requires the ARROW log format.
    pub fn create_log_scanner(self) -> Result<LogScanner> {
        self.reject_limit("LogScanner")?;
        validate_scan_support_inner(&self.table_info.table_path, &self.table_info, true)?;
        let admin = self.conn.get_admin()?;
        let mut inner = LogScannerInner::new(
            &self.table_info,
            self.metadata.clone(),
            self.conn.get_connections(),
            self.conn.config(),
            self.projected_fields,
            self.fixed_schema,
            self.filter,
            admin,
            self.conn.security_token_manager(),
        )?;
        inner.auto_commit = self
            .consumer_group
            .as_ref()
            .and_then(consumer_group::AutoCommit::from_options);
        inner.consumer_group = self.consumer_group.map(|options| {
            Arc::new(ConsumerGroup::new(
                options,
                self.conn.get_connections(),
                self.metadata.clone(),
            ))
        });
        Ok(LogScanner {
            inner: Arc::new(inner),
        })
    }

    /// Creates a batch-mode log scanner that yields Arrow `RecordBatch`es.
    ///
    /// Log tables only. To preserve primary-key change types when consuming a bounded
    /// range, use [`Self::create_bounded_log_reader`]. Requires the ARROW log format.
    pub fn create_record_batch_log_scanner(self) -> Result<RecordBatchLogScanner> {
        self.batch_log_scanner(false)
    }

    /// Reads frozen log ranges up to their exclusive stops. On primary-key tables,
    /// each returned [`ScanBatch`] carries the row-aligned CDC change types.
    pub async fn create_bounded_log_reader(
        self,
        ranges: Vec<BoundedLogReadRange>,
    ) -> Result<RecordBatchLogReader> {
        RecordBatchLogReader::new_from_ranges(self.batch_log_scanner(true)?, ranges).await
    }

    /// Follow a fixed set of buckets from exclusive checkpoint positions, retaining
    /// batch change types and progress even when the source has no visible rows.
    pub fn create_follow_log_reader(
        self,
        offsets: HashMap<TableBucket, i64>,
    ) -> Result<super::FollowLogReader> {
        let admin = self.conn.get_admin()?;
        super::FollowLogReader::new(self.batch_log_scanner(true)?, admin, offsets)
    }

    fn batch_log_scanner(self, allow_primary_key: bool) -> Result<RecordBatchLogScanner> {
        self.reject_limit("RecordBatchLogScanner")?;
        self.reject_variant_fields()?;
        validate_scan_support_inner(
            &self.table_info.table_path,
            &self.table_info,
            allow_primary_key,
        )?;
        let admin = self.conn.get_admin()?;
        let mut inner = LogScannerInner::new(
            &self.table_info,
            self.metadata.clone(),
            self.conn.get_connections(),
            self.conn.config(),
            self.projected_fields,
            self.fixed_schema,
            self.filter,
            admin,
            self.conn.security_token_manager(),
        )?;
        inner.auto_commit = self
            .consumer_group
            .as_ref()
            .and_then(consumer_group::AutoCommit::from_options);
        inner.consumer_group = self.consumer_group.map(|options| {
            Arc::new(ConsumerGroup::new(
                options,
                self.conn.get_connections(),
                self.metadata.clone(),
            ))
        });
        Ok(RecordBatchLogScanner {
            inner: Arc::new(inner),
        })
    }
}

/// Scanner for reading log records one at a time with per-record metadata.
///
/// Use this scanner when you need access to individual record offsets and timestamps.
/// For batch-level access, use [`RecordBatchLogScanner`] instead.
pub struct LogScanner {
    inner: Arc<LogScannerInner>,
}

/// Scanner for reading log data as Arrow RecordBatches.
///
/// More efficient than [`LogScanner`] for batch-level analytics where per-record
/// metadata (offsets, timestamps) is not needed.
///
/// This type is intentionally **not** `Clone`. To perform a bounded read, move
/// the scanner into a [`crate::client::RecordBatchLogReader`] — the compiler
/// then prevents concurrent polls by construction.
pub struct RecordBatchLogScanner {
    inner: Arc<LogScannerInner>,
}

#[derive(Default)]
pub(super) struct PolledBatches {
    pub(super) batches: Vec<ScanBatch>,
    pub(super) consumed_up_to_offsets: HashMap<TableBucket, i64>,
}

impl PolledBatches {
    fn is_empty(&self) -> bool {
        self.batches.is_empty() && self.consumed_up_to_offsets.is_empty()
    }
}

/// Private shared implementation for both scanner types
struct LogScannerInner {
    consumer_group: Option<Arc<ConsumerGroup>>,
    auto_commit: Option<consumer_group::AutoCommit>,
    pending_offset_restore: Mutex<consumer_group::PendingOffsetRestore>,
    offset_fetcher: Mutex<offset_fetcher::OffsetFetcher>,
    table_path: TablePath,
    table_id: TableId,
    table_info: TableInfo,
    metadata: Arc<Metadata>,
    log_scanner_status: Arc<LogScannerStatus>,
    log_fetcher: LogFetcher,
    is_partitioned_table: bool,
    arrow_schema: SchemaRef,
    /// Guards against subscription changes while a
    /// [`crate::client::RecordBatchLogReader`] is iterating.
    reader_active: std::sync::atomic::AtomicBool,
    /// Serializes the active-reader transition with subscription mutations.
    ///
    /// Public subscribe methods await metadata before changing the status map.
    /// Without this lock, a subscribe call that passed the initial
    /// `reader_active` check could finish after a bounded reader became active.
    subscription_lock: Mutex<()>,
    /// Holds the snapshot fields used by [`PollGuard`] to derive the
    /// scanner poll-timing metrics. The mutex makes the state updates
    /// in `record_poll_start` / `record_poll_end` atomic; metric
    /// emission and `log::warn!` calls happen after the lock is
    /// released. The start↔end pairing depends on the single-consumer
    /// contract documented on [`LogScanner::poll`] and
    /// [`RecordBatchLogScanner::poll`] (mirrors Java's
    /// `LogScannerImpl.acquire()`). Overlapping polls on the same
    /// scanner trip a `debug_assert!` in `record_poll_start` (debug
    /// builds) or emit a `log::warn!` (release builds).
    poll_state: Mutex<PollState>,
    /// Per-table scanner metric handles, pre-bound with `database`/`table`
    /// labels.
    metrics: Arc<ScannerMetrics>,
    /// Wall-clock millis (since `UNIX_EPOCH`) of the most recent
    /// `record_poll_start`. Sentinel `0` means "no poll yet" — the
    /// `last_poll_seconds_ago` ticker skips emission while this is `0`,
    /// deviating from Java's unguarded `(now - 0)/1000` startup value.
    ///
    /// Written by `record_poll_start` with `Release` ordering, read by
    /// the ticker task with `Acquire` ordering. Cloned (`Arc`) into the
    /// ticker so the task does not hold a back-reference to
    /// `LogScannerInner` (avoids a reference cycle that would block
    /// `Drop`, and hence the ticker abort, until tokio runtime
    /// shutdown).
    last_poll_unix_ms: Arc<AtomicI64>,
    /// Handle to the 1-second background tokio task that pushes
    /// `last_poll_seconds_ago` into the gauge. Aborted from
    /// `impl Drop for LogScannerInner` so the gauge stops emitting once
    /// the scanner is closed.
    last_poll_seconds_ago_task: JoinHandle<()>,
}

/// Snapshot state used to derive the scanner poll-timing metrics.
///
/// The mutex makes the state updates in `record_poll_start` /
/// `record_poll_end` atomic with respect to themselves; metric
/// emission (`metrics::gauge!(...).set(...)`) and `log::warn!` calls
/// happen after the lock is released so a user-installed recorder or
/// logger cannot stall the critical section. The mutex does **not** by
/// itself preserve start↔end pairing across overlapping `poll()` calls
/// — that invariant relies on the single-consumer contract that
/// mirrors Java's `LogScannerImpl.acquire()`. Concurrent polls on the
/// same scanner are detected by a `debug_assert!` in
/// `record_poll_start` (panics in debug / tests) and a `log::warn!` on
/// both anomalous paths (`record_poll_start` sees a stale `Some`;
/// `record_poll_end` sees `None`) for release-build observability.
#[derive(Default, Debug)]
struct PollState {
    /// Instant captured at the most recent `record_poll_start()`. `None`
    /// before the first poll.
    last_poll_at: Option<Instant>,
    /// Instant captured at the start of the in-flight poll. `None` after
    /// the last `record_poll_end()`.
    poll_start_at: Option<Instant>,
    /// Cached ms between the two most recent poll starts, used to compute
    /// `poll_idle_ratio` in `record_poll_end`.
    time_between_poll_ms: f64,
}

/// Pairs `record_poll_start` with `record_poll_end`. Created
/// at the top of `poll_records` / `poll_batches`; `record_poll_end` runs on
/// drop, including the cancellation path (caller drops the future).
struct PollGuard<'a> {
    inner: &'a LogScannerInner,
}

impl<'a> PollGuard<'a> {
    fn new(inner: &'a LogScannerInner) -> Self {
        inner.record_poll_start();
        Self { inner }
    }
}

impl Drop for PollGuard<'_> {
    fn drop(&mut self) {
        self.inner.record_poll_end();
    }
}

/// Single-tick emission for the `last_poll_seconds_ago` gauge. Reads the
/// last-poll timestamp from the shared atomic and pushes the elapsed
/// integer-seconds into the gauge.
///
/// Emission is skipped while the atomic still holds the sentinel `0` (no
/// `record_poll_start` yet) — Java's `(System.currentTimeMillis() - 0) /
/// 1000` startup nonsense (see `ScannerMetricGroup.java:121`) would trip
/// every consumer-liveness alert on startup. Java parity note: Java's
/// expression is integer-truncating (`long / long`); we preserve that with
/// `i64` division before the `f64` cast so dashboards built against Java
/// behave the same.
///
/// Extracted from the ticker loop so unit tests can exercise the emission
/// logic without depending on real-time scheduling.
fn emit_last_poll_seconds_ago_once(last_poll_unix_ms: &AtomicI64, metrics: &ScannerMetrics) {
    let stored = last_poll_unix_ms.load(Ordering::Acquire);
    if stored == 0 {
        return;
    }
    let Ok(now_ms) = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
    else {
        return;
    };
    let seconds = ((now_ms - stored).max(0) / 1000) as f64;
    metrics.record_last_poll_seconds_ago(seconds);
}

/// Spawn the 1-second background tokio task that pushes
/// `last_poll_seconds_ago` into the gauge. The task holds only the shared
/// atomic timestamp and the metric handle — never an `Arc<LogScannerInner>`
/// — so it does not create a reference cycle that would block the scanner's
/// `Drop` (and hence the abort that stops this task).
///
/// `MissedTickBehavior::Delay` is used so a stalled runtime (e.g. test
/// pausing/advancing time) does not produce a burst of catch-up ticks when
/// it resumes.
fn spawn_last_poll_seconds_ago_ticker(
    last_poll_unix_ms: Arc<AtomicI64>,
    metrics: Arc<ScannerMetrics>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            emit_last_poll_seconds_ago_once(&last_poll_unix_ms, &metrics);
        }
    })
}

impl Drop for LogScannerInner {
    fn drop(&mut self) {
        self.last_poll_seconds_ago_task.abort();
    }
}

impl LogScannerInner {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table_info: &TableInfo,
        metadata: Arc<Metadata>,
        connections: Arc<RpcClient>,
        config: &Config,
        projection: Option<ScanColumns>,
        fixed_schema: bool,
        filter: Option<PbPredicate>,
        admin: Arc<crate::client::admin::FlussAdmin>,
        security_token_manager: Arc<SecurityTokenManager>,
    ) -> Result<Self> {
        let log_scanner_status = Arc::new(LogScannerStatus::new());

        let full_row_type = table_info.get_row_type();
        let arrow_schema = match projection.as_ref().map(|p| &p.indices) {
            Some(indices) => {
                let projected_fields_vec: Vec<_> = indices
                    .iter()
                    .map(|&i| full_row_type.fields()[i].clone())
                    .collect();
                let projected_row_type = crate::metadata::RowType::new(projected_fields_vec);
                to_arrow_schema(&projected_row_type)?
            }
            None => to_arrow_schema(full_row_type)?,
        };

        // Create schema getter for schema evolution support
        let latest_schema =
            SchemaInfo::new(table_info.get_schema().clone(), table_info.get_schema_id());
        let schema_getter = Arc::new(ClientSchemaGetter::new(
            table_info.table_path.clone(),
            admin,
            latest_schema,
        ));

        let metrics = Arc::new(ScannerMetrics::new(&table_info.table_path));
        let last_poll_unix_ms = Arc::new(AtomicI64::new(0));
        let last_poll_seconds_ago_task = spawn_last_poll_seconds_ago_ticker(
            Arc::clone(&last_poll_unix_ms),
            Arc::clone(&metrics),
        );
        Ok(Self {
            consumer_group: None,
            auto_commit: None,
            pending_offset_restore: Default::default(),
            offset_fetcher: Default::default(),
            table_path: table_info.table_path.clone(),
            table_id: table_info.table_id,
            table_info: table_info.clone(),
            is_partitioned_table: table_info.is_partitioned(),
            metadata: metadata.clone(),
            log_scanner_status: log_scanner_status.clone(),
            log_fetcher: LogFetcher::new(
                table_info.clone(),
                connections,
                metadata,
                log_scanner_status.clone(),
                config,
                projection,
                fixed_schema,
                filter,
                Arc::clone(&metrics),
                schema_getter,
                security_token_manager,
            )?,
            arrow_schema,
            reader_active: std::sync::atomic::AtomicBool::new(false),
            subscription_lock: Mutex::new(()),
            poll_state: Mutex::new(PollState::default()),
            metrics,
            last_poll_unix_ms,
            last_poll_seconds_ago_task,
        })
    }

    fn check_no_active_reader(&self) -> Result<()> {
        if self
            .reader_active
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Error::IllegalArgument {
                message: "Cannot modify subscriptions while a RecordBatchLogReader is active. \
                          Drop the reader first."
                    .to_string(),
            });
        }
        Ok(())
    }

    async fn poll_records(self: &Arc<Self>, timeout: Duration) -> Result<ScanRecords> {
        // Pairs record_poll_start (now) with record_poll_end
        // (drop). Runs on every exit, including the cancellation path
        // where the caller drops this future.
        let _poll_guard = PollGuard::new(self);
        let deadline = tokio::time::Instant::now() + timeout;
        if let Some(group) = &self.consumer_group {
            group.invoke_callbacks();
        }
        if !self.restore_committed_offsets(deadline).await? {
            return Ok(ScanRecords::empty());
        }
        self.maybe_auto_commit();

        loop {
            self.reset_positions_if_needed()?;
            let progress = self.arm_poll_progress_wait(deadline);
            let fetch_result = self.poll_for_fetches().await?;

            if !fetch_result.is_empty() {
                // We have data, send next round of fetches and return
                // This enables pipelining while user processes the data
                self.log_fetcher.refresh_metadata_in_background();
                self.log_fetcher.send_fetches_without_metadata_refresh();
                self.record_poll_progress(fetch_result.consumed_up_to_offsets());
                return Ok(fetch_result);
            }

            if !progress.await? {
                return Ok(ScanRecords::empty());
            }
        }
    }

    /// Records the start of a `poll()` call and emits
    /// `SCANNER_TIME_BETWEEN_POLL_MS`. The first poll emits `0.0`,
    /// matching Java's `ScannerMetricGroup.recordPollStart`
    /// (`timeMsBetweenPoll = lastPollMs != 0L ? pollStartMs - lastPollMs : 0L`).
    ///
    /// Single-consumer contract: a previous poll must have recorded its
    /// end before the next start. Java enforces this with
    /// `LogScannerImpl.acquire()` (throws `ConcurrentModificationException`).
    /// Rust surfaces violations as:
    /// - debug builds: `debug_assert!` panics (caught by tests),
    /// - release builds: `log::warn!` + the in-flight `poll_start_at` is
    ///   overwritten so the metric series keeps moving; the resulting
    ///   `time_between_poll_ms` / `poll_idle_ratio` values for the
    ///   overlapping polls are not meaningful until the overlap clears.
    fn record_poll_start(&self) {
        let now = Instant::now();
        // Compute under the lock; emit the metric outside the critical
        // section so a user-installed recorder cannot stall the next poll.
        let (between_ms, overlap) = {
            let mut state = self.poll_state.lock();
            let overlap = state.poll_start_at.is_some();
            debug_assert!(
                !overlap,
                "concurrent poll() detected on the same scanner; \
                 LogScanner / RecordBatchLogScanner are single-consumer \
                 (see LogScannerImpl.acquire() for Java parity)"
            );
            let between_ms = match state.last_poll_at {
                Some(prev) => now.duration_since(prev).as_secs_f64() * 1000.0,
                None => 0.0,
            };
            state.time_between_poll_ms = between_ms;
            state.last_poll_at = Some(now);
            state.poll_start_at = Some(now);
            (between_ms, overlap)
        };
        if overlap {
            warn!(
                "concurrent poll() detected on scanner; single-consumer \
                 contract violated, poll-timing metrics will be inaccurate \
                 until the overlap clears"
            );
        }
        self.metrics.record_time_between_poll_ms(between_ms);

        // Publish the wall-clock timestamp the ticker uses to compute
        // `last_poll_seconds_ago`. Use `SystemTime` rather than `Instant`
        // because the ticker needs an absolute clock to diff against
        // `SystemTime::now()` at arbitrary moments. `Release` pairs with the
        // ticker's `Acquire` load. If the system clock is somehow before
        // `UNIX_EPOCH` (vanishingly rare; pre-1970 wall clock), we keep the
        // existing value so we never publish a negative timestamp that would
        // produce a bogus gauge reading on the next tick.
        if let Ok(unix_ms) = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
        {
            self.last_poll_unix_ms.store(unix_ms, Ordering::Release);
        }
    }

    /// Computes `poll_idle_ratio = poll_time / (poll_time + between_time)`.
    /// On the first poll, `between_time` is 0 so the ratio is 1.0
    /// (poll-bound).
    ///
    /// Orphan call: if no matching `record_poll_start` is in flight,
    /// emits a `log::warn!` (single-consumer contract may have been
    /// violated, e.g. in release builds where the start-side
    /// `debug_assert!` is compiled out) and skips the metric update.
    fn record_poll_end(&self) {
        let now = Instant::now();
        // Compute under the lock; emit metric / warn outside the critical
        // section so neither the user-installed recorder nor the logger
        // can stall the next poll.
        let (orphan, ratio) = {
            let mut state = self.poll_state.lock();
            match state.poll_start_at.take() {
                None => (true, None),
                Some(start) => {
                    let poll_time_ms = now.duration_since(start).as_secs_f64() * 1000.0;
                    let total = poll_time_ms + state.time_between_poll_ms;
                    let r = (total > 0.0).then_some(poll_time_ms / total);
                    (false, r)
                }
            }
        };
        if orphan {
            warn!(
                "record_poll_end called without a matching record_poll_start; \
                 single-consumer contract may have been violated, idle ratio \
                 for this poll is not emitted"
            );
            return;
        }
        if let Some(r) = ratio {
            self.metrics.record_poll_idle_ratio(r);
        }
    }

    async fn subscribe(&self, bucket: i32, offset: i64) -> Result<()> {
        self.check_no_active_reader()?;
        if self.is_partitioned_table {
            return Err(Error::UnsupportedOperation {
                message: "The table is a partitioned table, please use \"subscribe_partition\" to \
                subscribe a partitioned bucket instead."
                    .to_string(),
            });
        }
        let table_bucket = TableBucket::new(self.table_id, bucket);
        self.metadata
            .check_and_update_table_metadata(from_ref(&self.table_path))
            .await?;
        let _subscription_guard = self.subscription_lock.lock();
        self.check_no_active_reader()?;
        self.assign_buckets_at_offsets(HashMap::from([(table_bucket, offset)]));
        Ok(())
    }

    async fn subscribe_buckets(&self, bucket_offsets: &HashMap<i32, i64>) -> Result<()> {
        self.subscribe_buckets_internal(bucket_offsets, false).await
    }

    async fn subscribe_buckets_for_reader(&self, bucket_offsets: &HashMap<i32, i64>) -> Result<()> {
        self.subscribe_buckets_internal(bucket_offsets, true).await
    }

    /// `reader_is_active` is `false` for subscriptions initiated through the
    /// scanner API, which must reject an active reader, and `true` during reader
    /// construction, which already holds the active-reader guard.
    async fn subscribe_buckets_internal(
        &self,
        bucket_offsets: &HashMap<i32, i64>,
        reader_is_active: bool,
    ) -> Result<()> {
        if !reader_is_active {
            self.check_no_active_reader()?;
        }
        if self.is_partitioned_table {
            return Err(Error::UnsupportedOperation {
                message:
                    "The table is a partitioned table, please use \"subscribe_partition_buckets\" instead."
                        .to_string(),
            });
        }

        let mut scan_bucket_offsets = HashMap::new();
        for (bucket_id, offset) in bucket_offsets {
            let table_bucket = TableBucket::new(self.table_id, *bucket_id);
            scan_bucket_offsets.insert(table_bucket, *offset);
        }
        self.do_subscribe_buckets(scan_bucket_offsets, reader_is_active)
            .await
    }

    async fn subscribe_partition(
        &self,
        partition_id: PartitionId,
        bucket: i32,
        offset: i64,
    ) -> Result<()> {
        self.check_no_active_reader()?;
        if !self.is_partitioned_table {
            return Err(Error::UnsupportedOperation {
                message: "The table is not a partitioned table, please use \"subscribe\" to \
                subscribe a non-partitioned bucket instead."
                    .to_string(),
            });
        }
        let table_bucket =
            TableBucket::new_with_partition(self.table_id, Some(partition_id), bucket);
        self.metadata
            .check_and_update_partition_metadata_by_ids(&self.table_path, &[partition_id])
            .await?;
        let _subscription_guard = self.subscription_lock.lock();
        self.check_no_active_reader()?;
        self.assign_buckets_at_offsets(HashMap::from([(table_bucket, offset)]));
        Ok(())
    }

    async fn subscribe_partition_buckets(
        &self,
        partition_bucket_offsets: &HashMap<(PartitionId, i32), i64>,
    ) -> Result<()> {
        self.subscribe_partition_buckets_internal(partition_bucket_offsets, false)
            .await
    }

    async fn subscribe_partition_buckets_for_reader(
        &self,
        partition_bucket_offsets: &HashMap<(PartitionId, i32), i64>,
    ) -> Result<()> {
        self.subscribe_partition_buckets_internal(partition_bucket_offsets, true)
            .await
    }

    /// `reader_is_active` is `false` for subscriptions initiated through the
    /// scanner API, which must reject an active reader, and `true` during reader
    /// construction, which already holds the active-reader guard.
    async fn subscribe_partition_buckets_internal(
        &self,
        partition_bucket_offsets: &HashMap<(PartitionId, i32), i64>,
        reader_is_active: bool,
    ) -> Result<()> {
        if !reader_is_active {
            self.check_no_active_reader()?;
        }
        if !self.is_partitioned_table {
            return Err(UnsupportedOperation {
                message: "The table is not a partitioned table, please use \"subscribe_buckets\" \
                    to subscribe to non-partitioned buckets instead."
                    .to_string(),
            });
        }

        let mut scan_bucket_offsets = HashMap::new();
        for (&(partition_id, bucket_id), &offset) in partition_bucket_offsets {
            let table_bucket =
                TableBucket::new_with_partition(self.table_id, Some(partition_id), bucket_id);
            scan_bucket_offsets.insert(table_bucket, offset);
        }
        self.do_subscribe_buckets(scan_bucket_offsets, reader_is_active)
            .await
    }

    async fn prepare_bucket_metadata(
        &self,
        bucket_offsets: &HashMap<TableBucket, i64>,
    ) -> Result<()> {
        if self.is_partitioned_table {
            let partition_ids: Vec<PartitionId> = bucket_offsets
                .keys()
                .filter_map(TableBucket::partition_id)
                .collect();
            self.metadata
                .check_and_update_partition_metadata_by_ids(&self.table_path, &partition_ids)
                .await?;
        } else {
            self.metadata
                .check_and_update_table_metadata(from_ref(&self.table_path))
                .await?;
        }

        Ok(())
    }

    async fn do_subscribe_buckets(
        &self,
        bucket_offsets: HashMap<TableBucket, i64>,
        reader_is_active: bool,
    ) -> Result<()> {
        if bucket_offsets.is_empty() {
            return Err(Error::UnexpectedError {
                message: "Bucket offsets are empty.".to_string(),
                source: None,
            });
        }

        self.prepare_bucket_metadata(&bucket_offsets).await?;

        let _subscription_guard = self.subscription_lock.lock();
        if reader_is_active {
            debug_assert!(
                self.reader_active
                    .load(std::sync::atomic::Ordering::Acquire),
                "reader-only subscription helper called without an active reader"
            );
        } else {
            self.check_no_active_reader()?;
        }
        self.assign_buckets_at_offsets(bucket_offsets);
        Ok(())
    }

    fn assign_buckets_at_offsets(&self, bucket_offsets: HashMap<TableBucket, i64>) {
        let mut assignment_version = self.log_scanner_status.assignment_version.write();
        *assignment_version += 1;
        self.log_fetcher
            .log_fetch_buffer
            .discard_buckets(|b| bucket_offsets.contains_key(b));
        {
            let mut resets = self.offset_fetcher.lock();
            for (bucket, offset) in &bucket_offsets {
                resets.forget(bucket);
                if *offset == crate::client::LATEST_OFFSET {
                    resets.queue(bucket.clone());
                }
            }
        }
        if let Some(group) = &self.consumer_group {
            let mut delivered = group.delivered.lock();
            let mut pending = self.pending_offset_restore.lock();
            for (bucket, &offset) in &bucket_offsets {
                pending.remove_bucket(bucket);
                if offset >= 0 {
                    delivered.insert(bucket.clone(), OffsetAndMetadata::new(offset));
                } else {
                    delivered.remove(bucket);
                }
            }
        }
        self.log_scanner_status
            .assign_at(bucket_offsets, *assignment_version);
    }

    fn unassign_bucket(&self, bucket: &TableBucket) {
        let _assignment = self.log_scanner_status.assignment_version.write();
        self.log_fetcher
            .log_fetch_buffer
            .discard_buckets(|b| b == bucket);
        self.offset_fetcher.lock().forget(bucket);
        self.log_scanner_status
            .unassign_scan_buckets(from_ref(bucket));
        if let Some(group) = &self.consumer_group {
            group.delivered.lock().remove(bucket);
            self.pending_offset_restore.lock().remove_bucket(bucket);
        }
    }

    fn record_poll_progress(&self, offsets: &HashMap<TableBucket, i64>) {
        if let Some(group) = &self.consumer_group {
            group.delivered.lock().extend(
                offsets
                    .iter()
                    .map(|(bucket, &end)| (bucket.clone(), OffsetAndMetadata::new(end))),
            );
        }
    }

    async fn unsubscribe(&self, bucket: i32) -> Result<()> {
        let _subscription_guard = self.subscription_lock.lock();
        self.check_no_active_reader()?;
        if self.is_partitioned_table {
            return Err(Error::UnsupportedOperation {
                message:
                    "The table is a partitioned table, please use \"unsubscribe_partition\" to \
                    unsubscribe a partitioned bucket instead."
                        .to_string(),
            });
        }
        let table_bucket = TableBucket::new(self.table_id, bucket);
        self.unassign_bucket(&table_bucket);
        Ok(())
    }

    async fn unsubscribe_partition(&self, partition_id: PartitionId, bucket: i32) -> Result<()> {
        let _subscription_guard = self.subscription_lock.lock();
        self.check_no_active_reader()?;
        if !self.is_partitioned_table {
            return Err(Error::UnsupportedOperation {
                message: "Can't unsubscribe a partition for a non-partitioned table.".to_string(),
            });
        }
        let table_bucket =
            TableBucket::new_with_partition(self.table_id, Some(partition_id), bucket);
        self.unassign_bucket(&table_bucket);
        Ok(())
    }

    async fn poll_for_fetches(&self) -> Result<ScanRecords> {
        let result = self.log_fetcher.collect_fetches().await?;
        if !result.is_empty() {
            return Ok(result);
        }

        // send any new fetches (won't resend pending fetches).
        self.log_fetcher.send_fetches(None).await?;

        // Collect completed fetches from buffer
        self.log_fetcher.collect_fetches().await
    }

    async fn poll_batches(self: &Arc<Self>, timeout: Duration) -> Result<PolledBatches> {
        let _poll_guard = PollGuard::new(self);
        let deadline = tokio::time::Instant::now() + timeout;
        if let Some(group) = &self.consumer_group {
            group.invoke_callbacks();
        }
        if !self.restore_committed_offsets(deadline).await? {
            return Ok(PolledBatches::default());
        }
        self.maybe_auto_commit();

        loop {
            self.reset_positions_if_needed()?;
            let progress = self.arm_poll_progress_wait(deadline);
            let batches = self.poll_for_batches().await?;

            if !batches.is_empty() {
                // Pipeline known leaders without awaiting metadata after advancing offsets.
                self.log_fetcher.refresh_metadata_in_background();
                self.log_fetcher.send_fetches_without_metadata_refresh();
                self.record_poll_progress(&batches.consumed_up_to_offsets);
                return Ok(batches);
            }

            if !progress.await? {
                return Ok(PolledBatches::default());
            }
        }
    }

    async fn poll_for_batches(&self) -> Result<PolledBatches> {
        let result = self.log_fetcher.collect_batches().await?;
        if !result.is_empty() {
            return Ok(result);
        }

        let bounded_table = self
            .reader_active
            .load(std::sync::atomic::Ordering::Acquire)
            .then_some(self.table_id);
        self.log_fetcher.send_fetches(bounded_table).await?;
        self.log_fetcher.collect_batches().await
    }
}

// Implementation for LogScanner (records mode)
impl LogScanner {
    /// Poll for records, returning collected records before a later fetch error.
    /// Changing the bucket's subscription discards its pending error.
    ///
    /// [`Error::LogDecodeError`] provides a verified resume offset when available.
    pub async fn poll(&self, timeout: Duration) -> Result<ScanRecords> {
        self.inner.poll_records(timeout).await
    }

    pub async fn subscribe(&self, bucket: i32, offset: i64) -> Result<()> {
        self.inner.subscribe(bucket, offset).await
    }

    pub async fn subscribe_buckets(&self, bucket_offsets: &HashMap<i32, i64>) -> Result<()> {
        self.inner.subscribe_buckets(bucket_offsets).await
    }

    pub async fn subscribe_partition(
        &self,
        partition_id: PartitionId,
        bucket: i32,
        offset: i64,
    ) -> Result<()> {
        self.inner
            .subscribe_partition(partition_id, bucket, offset)
            .await
    }

    pub async fn subscribe_partition_buckets(
        &self,
        partition_bucket_offsets: &HashMap<(PartitionId, i32), i64>,
    ) -> Result<()> {
        self.inner
            .subscribe_partition_buckets(partition_bucket_offsets)
            .await
    }

    pub async fn unsubscribe(&self, bucket: i32) -> Result<()> {
        self.inner.unsubscribe(bucket).await
    }

    pub async fn unsubscribe_partition(
        &self,
        partition_id: PartitionId,
        bucket: i32,
    ) -> Result<()> {
        self.inner.unsubscribe_partition(partition_id, bucket).await
    }
}

// Implementation for RecordBatchLogScanner (batches mode)
impl RecordBatchLogScanner {
    /// Poll for batches with bucket and offset metadata, returning decoded batches before a later
    /// fetch error. Changing the bucket's subscription discards its pending error.
    ///
    /// [`Error::LogDecodeError`] provides a verified resume offset when available.
    pub async fn poll(&self, timeout: Duration) -> Result<Vec<ScanBatch>> {
        Ok(self.poll_with_progress(timeout).await?.batches)
    }

    pub(super) async fn poll_follow(&self) -> Result<PolledBatches> {
        // Surface missing leaders even when another bucket keeps the fetch buffer full.
        let fetcher = &self.inner.log_fetcher;
        fetcher
            .check_and_update_metadata(&fetcher.fetchable_buckets(), Some(self.table_id()))
            .await?;
        self.poll_with_progress(DEFAULT_POLL_TIMEOUT).await
    }

    pub(super) async fn poll_with_progress(&self, timeout: Duration) -> Result<PolledBatches> {
        self.inner.poll_batches(timeout).await
    }

    pub async fn subscribe(&self, bucket: i32, offset: i64) -> Result<()> {
        self.inner.subscribe(bucket, offset).await
    }

    pub async fn subscribe_buckets(&self, bucket_offsets: &HashMap<i32, i64>) -> Result<()> {
        self.inner.subscribe_buckets(bucket_offsets).await
    }

    pub async fn subscribe_partition(
        &self,
        partition_id: PartitionId,
        bucket: i32,
        offset: i64,
    ) -> Result<()> {
        self.inner
            .subscribe_partition(partition_id, bucket, offset)
            .await
    }

    /// Returns whether the table is partitioned
    pub fn is_partitioned(&self) -> bool {
        self.inner.is_partitioned_table
    }

    /// Returns all subscribed buckets with their current offsets
    pub fn get_subscribed_buckets(&self) -> Vec<(TableBucket, i64)> {
        self.inner.log_scanner_status.get_all_subscriptions()
    }

    pub async fn subscribe_partition_buckets(
        &self,
        partition_bucket_offsets: &HashMap<(PartitionId, i32), i64>,
    ) -> Result<()> {
        self.inner
            .subscribe_partition_buckets(partition_bucket_offsets)
            .await
    }

    pub async fn unsubscribe(&self, bucket: i32) -> Result<()> {
        self.inner.unsubscribe(bucket).await
    }

    pub async fn unsubscribe_partition(
        &self,
        partition_id: PartitionId,
        bucket: i32,
    ) -> Result<()> {
        self.inner.unsubscribe_partition(partition_id, bucket).await
    }

    /// Returns the Arrow schema for batches produced by this scanner.
    pub fn schema(&self) -> SchemaRef {
        self.inner.arrow_schema.clone()
    }

    pub fn table_path(&self) -> &TablePath {
        &self.inner.table_path
    }

    pub fn table_id(&self) -> TableId {
        self.inner.table_id
    }

    pub(crate) fn bucket_count(&self, partition_id: Option<PartitionId>) -> Option<i32> {
        self.inner
            .metadata
            .get_cluster()
            .bucket_count(TableOrPartition::of(
                self.inner.table_info.table_id,
                partition_id,
            ))
    }

    /// Fetches the metadata of the partitions of `buckets` whose bucket count is not cached.
    pub(crate) async fn cache_bucket_counts<'a>(
        &self,
        buckets: impl IntoIterator<Item = &'a TableBucket>,
    ) -> Result<()> {
        let cluster = self.inner.metadata.get_cluster();
        let partition_ids: Vec<PartitionId> = buckets
            .into_iter()
            .filter(|bucket| {
                bucket.table_id() == self.inner.table_info.table_id
                    && cluster.bucket_count(bucket.table_or_partition()).is_none()
            })
            .filter_map(|bucket| bucket.partition_id())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        if partition_ids.is_empty() {
            return Ok(());
        }
        self.inner
            .metadata
            .update_tables_metadata(
                &HashSet::from([&self.inner.table_path]),
                &HashSet::new(),
                partition_ids,
            )
            .await
    }

    /// Subscribes non-partitioned ranges while the caller holds the active
    /// reader guard.
    pub(crate) async fn subscribe_buckets_for_reader(
        &self,
        bucket_offsets: &HashMap<i32, i64>,
    ) -> Result<()> {
        self.inner
            .subscribe_buckets_for_reader(bucket_offsets)
            .await
    }

    /// Subscribes partitioned ranges while the caller holds the active reader
    /// guard.
    pub(crate) async fn subscribe_partition_buckets_for_reader(
        &self,
        partition_bucket_offsets: &HashMap<(PartitionId, i32), i64>,
    ) -> Result<()> {
        self.inner
            .subscribe_partition_buckets_for_reader(partition_bucket_offsets)
            .await
    }

    /// Creates a new handle to the same underlying scanner state.
    ///
    /// Binding layers (Python, C++) that hold the scanner behind shared
    /// ownership (`Arc`) cannot move it into a [`crate::client::RecordBatchLogReader`].
    /// This method produces a second handle so the reader can take ownership
    /// while the binding retains its reference for subscription management.
    ///
    /// **Not intended for general use** — prefer moving the scanner directly.
    #[doc(hidden)]
    pub fn new_shared_handle(&self) -> Self {
        RecordBatchLogScanner {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Atomically marks the scanner as having an active reader.
    ///
    /// Returns `Err(IllegalArgument)` if another reader is already active on
    /// this scanner — only one [`crate::client::RecordBatchLogReader`] may
    /// iterate per scanner at a time. This mirrors Java's
    /// `LogScannerImpl.acquire()` single-consumer guard.
    pub(crate) fn try_set_reader_active(&self) -> Result<()> {
        // A bounded reader can trim a polled batch; its scanner position is not a delivery receipt.
        if self.inner.consumer_group.is_some() {
            return Err(crate::client::consumer_offsets::invalid(
                "Use a separate scanner without a consumer group for bounded reads",
            ));
        }
        use std::sync::atomic::Ordering;
        let _subscription_guard = self.inner.subscription_lock.lock();
        self.inner
            .reader_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| Error::IllegalArgument {
                message: "Another RecordBatchLogReader is already active on this scanner. \
                          Drop the existing reader first."
                    .to_string(),
            })
    }

    /// Clears the active-reader guard, re-enabling subscription changes.
    pub(crate) fn clear_reader_active(&self) {
        let _subscription_guard = self.inner.subscription_lock.lock();
        self.inner
            .reader_active
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Synchronous, infallible counterpart to [`unsubscribe`](Self::unsubscribe).
    ///
    /// Exists so [`crate::client::RecordBatchLogReader`]'s `Drop` impl can
    /// release lingering subscriptions without `.await`. The async version is
    /// also synchronous under the hood (it only acquires a lock and removes
    /// from a map — no IO), so this exposes the same work without the
    /// async wrapper. Silently no-ops on partitioned/non-partitioned mismatch
    /// because `Drop` cannot return errors; callers must pick the correct
    /// variant.
    ///
    /// **Not intended for general use** — prefer the async [`unsubscribe`].
    pub(crate) fn unsubscribe_sync(&self, bucket: i32) {
        let _subscription_guard = self.inner.subscription_lock.lock();
        if self.inner.is_partitioned_table {
            return;
        }
        let table_bucket = TableBucket::new(self.inner.table_id, bucket);
        self.inner.unassign_bucket(&table_bucket);
    }

    /// Synchronous, infallible counterpart to
    /// [`unsubscribe_partition`](Self::unsubscribe_partition). See
    /// [`unsubscribe_sync`](Self::unsubscribe_sync) for rationale.
    pub(crate) fn unsubscribe_partition_sync(&self, partition_id: PartitionId, bucket: i32) {
        let _subscription_guard = self.inner.subscription_lock.lock();
        if !self.inner.is_partitioned_table {
            return;
        }
        let table_bucket =
            TableBucket::new_with_partition(self.inner.table_id, Some(partition_id), bucket);
        self.inner.unassign_bucket(&table_bucket);
    }
}

struct LogFetcher {
    conns: Arc<RpcClient>,
    metadata: Arc<Metadata>,
    table_path: TablePath,
    is_partitioned: bool,
    log_scanner_status: Arc<LogScannerStatus>,
    resolver: Arc<ReadContextResolver>,
    remote_log_downloader: Arc<RemoteLogDownloader>,
    log_fetch_buffer: Arc<LogFetchBuffer>,
    nodes_with_pending_fetch_requests: Arc<Mutex<HashSet<i32>>>,
    fetch_completed: Arc<Notify>,
    /// Fetches in flight, aborted once the fetcher is dropped. A request has no deadline, so a
    /// server that keeps the connection open without answering would otherwise keep each task,
    /// and the connections, buffer and remote log directory it holds, alive.
    fetch_tasks: Mutex<JoinSet<()>>,
    metadata_refresh_task: Mutex<Option<JoinHandle<()>>>,
    /// Per-table scanner metric handles shared with the owning
    /// `LogScannerInner` and `RemoteLogDownloader`.
    metrics: Arc<ScannerMetrics>,
    /// Projection and predicate are fixed at scanner creation. Only buckets vary per fetch.
    table_request_template: PbFetchLogReqForTable,
    max_poll_records: usize,
    fetch_max_bytes: i32,
    fetch_min_bytes: i32,
    fetch_wait_max_time_ms: i32,
    fetch_max_bytes_for_bucket: i32,
}

struct FetchResponseContext {
    assignment_version: u64,
    metadata: Arc<Metadata>,
    log_fetch_buffer: Arc<LogFetchBuffer>,
    log_scanner_status: Arc<LogScannerStatus>,
    resolver: Arc<ReadContextResolver>,
    remote_log_downloader: Arc<RemoteLogDownloader>,
    /// Per-table scanner metric handles for `scanner.fetch_*` recording.
    metrics: Arc<ScannerMetrics>,
    /// `Instant` captured immediately before the FetchLog RPC; used to compute
    /// `scanner.fetch_latency_ms` on a successful response.
    request_start_time: Instant,
}

impl Drop for LogFetcher {
    fn drop(&mut self) {
        if let Some(task) = self.metadata_refresh_task.get_mut().take() {
            task.abort();
        }
    }
}

impl LogFetcher {
    const MAX_BATCHES_PER_POLL: usize = 100;

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_info: TableInfo,
        conns: Arc<RpcClient>,
        metadata: Arc<Metadata>,
        log_scanner_status: Arc<LogScannerStatus>,
        config: &Config,
        projection: Option<ScanColumns>,
        fixed_schema: bool,
        filter: Option<PbPredicate>,
        metrics: Arc<ScannerMetrics>,
        schema_getter: Arc<ClientSchemaGetter>,
        security_token_manager: Arc<SecurityTokenManager>,
    ) -> Result<Self> {
        let full_row_type = table_info.get_row_type();
        let full_arrow_schema = to_arrow_schema(full_row_type)?;
        let (projected_fields, variant_projection) = match projection {
            None => (None, None),
            Some(plan) => (Some(plan.indices), plan.variant),
        };
        let projected_row_type = match &projected_fields {
            None => Arc::new(full_row_type.clone()),
            Some(fields) => Arc::new(RowType::new(
                fields
                    .iter()
                    .map(|&i| full_row_type.fields()[i].clone())
                    .collect(),
            )),
        };
        let read_context = Arc::new(
            Self::create_read_context(
                full_arrow_schema.clone(),
                projected_row_type.clone(),
                projected_fields.clone(),
                false,
            )?
            .with_fluss_row_type(projected_row_type.clone()),
        );
        let remote_read_context = Arc::new(
            Self::create_read_context(
                full_arrow_schema,
                projected_row_type.clone(),
                projected_fields.clone(),
                true,
            )?
            .with_fluss_row_type(projected_row_type),
        );

        let ordered_fields = read_context.project_fields_in_order();
        let table_request_template = PbFetchLogReqForTable {
            table_id: table_info.get_table_id(),
            projection_pushdown_enabled: ordered_fields.is_some(),
            projected_fields: ordered_fields
                .unwrap_or_default()
                .iter()
                .map(|&index| index as i32)
                .collect(),
            variant_field_projections: variant_projection
                .as_ref()
                .map(|plan| plan.hints.clone())
                .unwrap_or_default(),
            filter_schema_id: filter.as_ref().map(|_| table_info.get_schema_id()),
            filter_predicate: filter,
            buckets_req: Vec::new(),
        };
        let initial_schema_id = table_info.get_schema_id() as i16;
        let mut resolver = ReadContextResolver::new(
            initial_schema_id,
            read_context,
            remote_read_context,
            projected_fields,
        )
        .with_schema_getter(Arc::clone(&schema_getter))
        .with_check_crc(config.scanner_log_check_crc);
        resolver.variant_projection = variant_projection;
        if fixed_schema || resolver.projected_fields().is_some() {
            resolver = resolver.with_fixed_schema(table_info.get_schema());
        }
        let resolver = Arc::new(resolver);

        let tmp_dir = RemoteLogDirectory::new(config);
        let log_fetch_buffer = Arc::new(LogFetchBuffer::new(Arc::clone(&resolver)));

        let remote_log_downloader = Arc::new(RemoteLogDownloader::new(
            tmp_dir,
            config.scanner_remote_log_prefetch_num,
            config.remote_file_download_thread_num,
            config.scanner_remote_log_read_concurrency,
            security_token_manager,
            Arc::clone(&metrics),
        )?);

        Ok(LogFetcher {
            conns: conns.clone(),
            metadata: metadata.clone(),
            table_path: table_info.table_path.clone(),
            is_partitioned: table_info.is_partitioned(),
            log_scanner_status,
            resolver,
            remote_log_downloader,
            log_fetch_buffer,
            nodes_with_pending_fetch_requests: Arc::new(Mutex::new(HashSet::new())),
            fetch_completed: Arc::new(Notify::new()),
            fetch_tasks: Mutex::new(JoinSet::new()),
            metadata_refresh_task: Mutex::new(None),
            metrics,
            table_request_template,
            max_poll_records: config.scanner_log_max_poll_records,
            fetch_max_bytes: config.scanner_log_fetch_max_bytes,
            fetch_min_bytes: config.scanner_log_fetch_min_bytes,
            fetch_wait_max_time_ms: config.scanner_log_fetch_wait_max_time_ms,
            fetch_max_bytes_for_bucket: config.scanner_log_fetch_max_bytes_for_bucket,
        })
    }

    fn create_read_context(
        full_arrow_schema: SchemaRef,
        row_type: Arc<RowType>,
        projected_fields: Option<Vec<usize>>,
        is_from_remote: bool,
    ) -> Result<ReadContext> {
        match projected_fields {
            None => Ok(ReadContext::new(
                full_arrow_schema,
                row_type,
                is_from_remote,
            )),
            Some(fields) => ReadContext::with_projection_pushdown(
                full_arrow_schema,
                row_type,
                fields,
                is_from_remote,
            ),
        }
    }

    fn describe_fetch_error(
        error: FlussError,
        table_bucket: &TableBucket,
        fetch_offset: i64,
        error_message: &str,
    ) -> FetchErrorContext {
        match error {
            FlussError::NotLeaderOrFollower
            | FlussError::LogStorageException
            | FlussError::KvStorageException
            | FlussError::StorageException
            | FlussError::FencedLeaderEpochException
            | FlussError::LeaderNotAvailableException => FetchErrorContext {
                action: FetchErrorAction::Ignore,
                log_level: FetchErrorLogLevel::Debug,
                log_message: format!(
                    "Error in fetch for bucket {table_bucket}: {error:?}: {error_message}"
                ),
            },
            FlussError::UnknownTableOrBucketException => FetchErrorContext {
                action: FetchErrorAction::Ignore,
                log_level: FetchErrorLogLevel::Warn,
                log_message: format!(
                    "Received unknown table or bucket error in fetch for bucket {table_bucket}"
                ),
            },
            FlussError::InvalidBucketRouting => FetchErrorContext {
                action: FetchErrorAction::Ignore,
                log_level: FetchErrorLogLevel::Warn,
                log_message: format!(
                    "Invalid bucket routing in fetch for bucket {table_bucket}, refreshing metadata: {error_message}"
                ),
            },
            FlussError::LogOffsetOutOfRangeException => FetchErrorContext {
                action: FetchErrorAction::LogOffsetOutOfRange,
                log_level: FetchErrorLogLevel::Debug,
                log_message: format!(
                    "The fetching offset {fetch_offset} is out of range for bucket {table_bucket}: {error_message}"
                ),
            },
            FlussError::AuthorizationException => FetchErrorContext {
                action: FetchErrorAction::Authorization,
                log_level: FetchErrorLogLevel::Debug,
                log_message: format!(
                    "Authorization error while fetching offset {fetch_offset} for bucket {table_bucket}: {error_message}"
                ),
            },
            FlussError::UnknownServerError => FetchErrorContext {
                action: FetchErrorAction::Ignore,
                log_level: FetchErrorLogLevel::Warn,
                log_message: format!(
                    "Unknown server error while fetching offset {fetch_offset} for bucket {table_bucket}: {error_message}"
                ),
            },
            FlussError::CorruptMessage => FetchErrorContext {
                action: FetchErrorAction::CorruptMessage,
                log_level: FetchErrorLogLevel::Debug,
                log_message: format!(
                    "Encountered corrupt message when fetching offset {fetch_offset} for bucket {table_bucket}: {error_message}"
                ),
            },
            _ => FetchErrorContext {
                action: FetchErrorAction::Unexpected,
                log_level: FetchErrorLogLevel::Debug,
                log_message: format!(
                    "Unexpected error code {error:?} while fetching at offset {fetch_offset} from bucket {table_bucket}: {error_message}"
                ),
            },
        }
    }

    async fn check_and_update_metadata(
        &self,
        table_buckets: &[TableBucket],
        bounded_table: Option<TableId>,
    ) -> Result<()> {
        let mut partition_ids = Vec::new();
        let mut need_update = false;

        for tb in table_buckets {
            if self.get_table_bucket_leader(tb).is_some() {
                continue;
            }

            if self.is_partitioned {
                partition_ids.push(tb.partition_id().unwrap());
            } else {
                need_update = true;
                break;
            }
        }

        if !need_update && partition_ids.is_empty() {
            return Ok(());
        }
        let update_result = if self.is_partitioned {
            self.metadata
                .update_tables_metadata(
                    &HashSet::from([&self.table_path]),
                    &HashSet::new(),
                    partition_ids,
                )
                .await
        } else {
            self.metadata.update_table_metadata(&self.table_path).await
        };
        if update_result.is_ok()
            && let Some(expected) = bounded_table
            && self
                .metadata
                .get_cluster()
                .get_table_id(&self.table_path)
                .is_some_and(|live| live != expected)
        {
            return Err(Error::table_not_exist(format!(
                "frozen table {} (id {expected}) no longer exists",
                self.table_path
            )));
        }

        update_result.or_else(|error| {
            if bounded_table.is_none() && matches!(error.api_error(), Some(FlussError::PartitionNotExists)) {
                warn!(
                    "Received PartitionNotExists while updating scanner metadata; ignoring it: {error}"
                );
                Ok(())
            } else if let Error::RpcError { source, .. } = &error
                && matches!(source, RpcError::ConnectionError(_) | RpcError::Poisoned(_))
            {
                warn!(
                    "Retrying after encountering error while updating table metadata: {error}"
                );
                Ok(())
            } else {
                Err(error)
            }
        })?;
        Ok(())
    }

    fn refresh_metadata_in_background(&self) {
        let mut task = self.metadata_refresh_task.lock();
        if task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let missing: Vec<_> = self
            .fetchable_buckets()
            .into_iter()
            .filter(|bucket| self.get_table_bucket_leader(bucket).is_none())
            .collect();
        if missing.is_empty() {
            return;
        }
        let partition_ids = missing
            .iter()
            .filter_map(TableBucket::partition_id)
            .collect();
        let metadata = self.metadata.clone();
        let table_path = self.table_path.clone();
        // Data delivery must not wait for a missing leader, but busy partitions must
        // not prevent other partitions from discovering their new leaders.
        *task = Some(tokio::spawn(async move {
            if let Err(error) = metadata
                .update_tables_metadata(
                    &HashSet::from([&table_path]),
                    &HashSet::new(),
                    partition_ids,
                )
                .await
            {
                warn!("Failed to refresh scanner metadata in background: {error}");
            }
        }));
    }

    /// Send fetch requests asynchronously without waiting for responses
    async fn send_fetches(&self, bounded_table: Option<TableId>) -> Result<()> {
        self.check_and_update_metadata(self.fetchable_buckets().as_slice(), bounded_table)
            .await?;
        self.send_fetches_without_metadata_refresh();
        Ok(())
    }

    // Scheduling with cached metadata cannot suspend or fail after data has been collected.
    fn send_fetches_without_metadata_refresh(&self) {
        let (assignment_version, requests_by_leader) = {
            let assignment_version = self.log_scanner_status.assignment_version.read();
            (*assignment_version, self.prepare_fetch_log_requests())
        };

        let mut fetch_tasks = self.fetch_tasks.lock();
        // Reap the finished tasks so the set does not grow with every fetch.
        while fetch_tasks.try_join_next().is_some() {}
        for (leader, fetch_request) in requests_by_leader {
            debug!("Adding pending request for node id {leader}");
            self.nodes_with_pending_fetch_requests.lock().insert(leader);

            let cluster = self.metadata.get_cluster();
            let conns = Arc::clone(&self.conns);
            let log_fetch_buffer = self.log_fetch_buffer.clone();
            let log_scanner_status = self.log_scanner_status.clone();
            let resolver = Arc::clone(&self.resolver);
            let remote_log_downloader = Arc::clone(&self.remote_log_downloader);
            let nodes_with_pending = self.nodes_with_pending_fetch_requests.clone();
            let fetch_completed = Arc::clone(&self.fetch_completed);
            let metadata = self.metadata.clone();
            let metrics = Arc::clone(&self.metrics);
            fetch_tasks.spawn(async move {
                let pending_request = scopeguard::guard((), |_| {
                    nodes_with_pending.lock().remove(&leader);
                });

                let table_ids: Vec<_> = fetch_request
                    .tables_req
                    .iter()
                    .map(|r| r.table_id)
                    .collect();

                let server_node = match cluster.get_tablet_server(leader) {
                    Some(node) => node,
                    None => {
                        warn!("No server node found for leader {leader}, retrying");
                        metadata.invalidate_server(&leader, table_ids);
                        return;
                    }
                };

                let con = match conns.get_connection(server_node).await {
                    Ok(con) => con,
                    Err(e) => {
                        warn!(
                            "Retrying after error getting connection to destination node {server_node:?}: {e:?}"
                        );
                        metadata.invalidate_server(&leader, table_ids);
                        return;
                    }
                };

                // Match Java's fetch metrics by excluding connection acquisition.
                let request_start_time = Instant::now();
                metrics.record_fetch_request();

                let fetch_response = match con
                    .request(message::FetchLogRequest::new(fetch_request))
                    .await
                {
                    Ok(resp) => resp,
                    Err(e) => {
                        warn!(
                            "Retrying after error fetching log from destination node {server_node:?}: {e:?}"
                        );
                        metadata.invalidate_server(&leader, table_ids);
                        return;
                    }
                };

                let response_context = FetchResponseContext {
                    assignment_version,
                    metadata,
                    log_fetch_buffer,
                    log_scanner_status,
                    resolver,
                    remote_log_downloader,
                    metrics,
                    request_start_time,
                };
                Self::handle_fetch_response(fetch_response, response_context).await;
                // Poll can drain a retriable error without advancing any offset. A nonempty
                // buffer here doesn't guarantee progress once the leader becomes available.
                drop(pending_request);
                fetch_completed.notify_waiters();
            });
        }
    }

    async fn handle_fetch_response(
        fetch_response: FetchLogResponse,
        context: FetchResponseContext,
    ) {
        let FetchResponseContext {
            assignment_version,
            metadata,
            log_fetch_buffer,
            log_scanner_status,
            resolver,
            remote_log_downloader,
            metrics,
            request_start_time,
        } = context;

        // `encoded_len()` mirrors Java's `fetchLogResponse.totalSize()`:
        // both report the serialized API message body size, excluding protocol
        // headers and framing. Recorded unconditionally (including zero-record
        // responses) to match Java's histogram semantics.
        metrics.record_fetch_latency_ms(request_start_time.elapsed().as_secs_f64() * 1000.0);
        metrics.record_bytes_per_request(fetch_response.encoded_len() as f64);

        for pb_fetch_log_resp in fetch_response.tables_resp {
            let table_id = pb_fetch_log_resp.table_id;
            let fetch_log_for_buckets = pb_fetch_log_resp.buckets_resp;

            for fetch_log_for_bucket in fetch_log_for_buckets {
                let bucket: i32 = fetch_log_for_bucket.bucket_id;
                let table_bucket = TableBucket::new_with_partition(
                    table_id,
                    fetch_log_for_bucket.partition_id,
                    bucket,
                );

                // Keep validation and enqueue atomic with a seek that clears the old buffer.
                let _assignment = log_scanner_status.assignment_version.read();
                let Some(status) = log_scanner_status
                    .get_status(&table_bucket)
                    .filter(|s| s.assignment_version <= assignment_version)
                else {
                    debug!(
                        "Ignoring stale fetch response for {table_bucket} from assignment {assignment_version}"
                    );
                    continue;
                };

                let fetch_offset = status.offset();
                if let Some(error_code) = fetch_log_for_bucket.error_code
                    && error_code != FlussError::None.code()
                {
                    let api_error: ApiError = ErrorResponse {
                        error_code,
                        error_message: fetch_log_for_bucket.error_message.clone(),
                    }
                    .into();

                    let error = FlussError::for_code(error_code);
                    if error.invalidates_metadata() {
                        let table_id = table_bucket.table_id();
                        let cluster = metadata.get_cluster();
                        if let Some(table_path) = cluster.get_table_path_by_id(table_id) {
                            let physical_table_path = match table_bucket.partition_id() {
                                Some(partition_id) => {
                                    match cluster.get_partition_name(partition_id) {
                                        Some(partition_name) => {
                                            Some(PhysicalTablePath::of_partitioned(
                                                Arc::new(table_path.clone()),
                                                Some(partition_name.clone()),
                                            ))
                                        }
                                        None => {
                                            warn!(
                                                "Partition id {partition_id} is missing from partition_name_by_id while invalidating metadata for table {table_path}"
                                            );
                                            None
                                        }
                                    }
                                }
                                None => Some(PhysicalTablePath::of(Arc::new(table_path.clone()))),
                            };
                            if let Some(physical_table_path) = physical_table_path {
                                metadata.invalidate_physical_table_meta(&HashSet::from([
                                    physical_table_path,
                                ]));
                            }
                        } else {
                            warn!(
                                "Table id {table_id} is missing from table_path_by_id while invalidating table metadata"
                            );
                        }
                    }
                    let error_context = Self::describe_fetch_error(
                        error,
                        &table_bucket,
                        fetch_offset,
                        api_error.message.as_str(),
                    );
                    match error_context.log_level {
                        FetchErrorLogLevel::Debug => {
                            debug!("{}", error_context.log_message);
                        }
                        FetchErrorLogLevel::Warn => {
                            warn!("{}", error_context.log_message);
                        }
                    }
                    log_fetch_buffer.add_api_error(
                        table_bucket,
                        api_error,
                        error_context,
                        fetch_offset,
                    );
                    continue;
                }

                // Check if this is a remote log fetch
                if let Some(ref remote_log_fetch_info) = fetch_log_for_bucket.remote_log_fetch_info
                {
                    let remote_fetch_info =
                        RemoteLogFetchInfo::from_proto(remote_log_fetch_info, table_bucket.clone());

                    let high_watermark = fetch_log_for_bucket.high_watermark.unwrap_or(-1);
                    Self::pending_remote_fetches(
                        remote_log_downloader.clone(),
                        log_fetch_buffer.clone(),
                        Arc::clone(&resolver),
                        &table_bucket,
                        remote_fetch_info,
                        fetch_offset,
                        high_watermark,
                    );
                } else {
                    let records = fetch_log_for_bucket.records.unwrap_or_default();
                    // A bucket cut off by the request budget must stay fetchable. A
                    // filtered range can advance its offset even without any records.
                    if records.is_empty() && fetch_log_for_bucket.filtered_end_offset.is_none() {
                        continue;
                    }
                    let high_watermark = fetch_log_for_bucket.high_watermark.unwrap_or(-1);
                    let filtered_end_offset = Self::validate_filtered_end_offset(
                        fetch_log_for_bucket.filtered_end_offset,
                        fetch_offset,
                        &table_bucket,
                    );
                    let size_in_bytes = records.len();

                    let log_record_batch = LogRecordsBatches::new(records);
                    let completed_fetch = DefaultCompletedFetch::new(
                        table_bucket,
                        log_record_batch,
                        size_in_bytes,
                        Arc::clone(&resolver),
                        false, // is_remote
                        fetch_offset,
                        high_watermark,
                    )
                    .with_filtered_end_offset(filtered_end_offset);
                    log_fetch_buffer.add(Box::new(completed_fetch));
                }
            }
        }
    }

    /// Drops a filtered end offset that would move the bucket backwards, since
    /// the server is only ever meant to report a range it has already scanned.
    fn validate_filtered_end_offset(
        filtered_end_offset: Option<i64>,
        fetch_offset: i64,
        table_bucket: &TableBucket,
    ) -> i64 {
        match filtered_end_offset {
            Some(end) if end >= fetch_offset => end,
            Some(end) => {
                warn!(
                    "Ignoring filtered end offset {end} for bucket {table_bucket} because it precedes the fetch offset {fetch_offset}"
                );
                NO_FILTERED_END_OFFSET
            }
            None => NO_FILTERED_END_OFFSET,
        }
    }

    fn pending_remote_fetches(
        remote_log_downloader: Arc<RemoteLogDownloader>,
        log_fetch_buffer: Arc<LogFetchBuffer>,
        resolver: Arc<ReadContextResolver>,
        table_bucket: &TableBucket,
        remote_fetch_info: RemoteLogFetchInfo,
        fetch_offset: i64,
        high_watermark: i64,
    ) {
        // Download and process remote log segments
        let mut pos_in_log_segment = remote_fetch_info.first_start_pos;
        let mut current_fetch_offset = fetch_offset;
        for (i, segment) in remote_fetch_info.remote_log_segments.iter().enumerate() {
            if i > 0 {
                pos_in_log_segment = 0;
                current_fetch_offset = segment.start_offset;
            }

            // todo:
            // 1: control the max threads to download remote segment
            // 2: introduce priority queue to priority highest for earliest segment
            let download_future = remote_log_downloader
                .request_remote_log(&remote_fetch_info.remote_log_tablet_dir, segment);

            // Register callback to be called when download completes
            // (similar to Java's downloadFuture.onComplete)
            // This must be done before creating RemotePendingFetch to avoid move issues
            let table_bucket = table_bucket.clone();
            let log_fetch_buffer_clone = log_fetch_buffer.clone();
            download_future.on_complete(move || {
                log_fetch_buffer_clone.try_complete(&table_bucket);
            });

            let pending_fetch = RemotePendingFetch::new(
                segment.clone(),
                download_future,
                pos_in_log_segment,
                current_fetch_offset,
                high_watermark,
                Arc::clone(&resolver),
            );
            // Add to pending fetches in buffer (similar to Java's logFetchBuffer.pend)
            log_fetch_buffer.pend(Box::new(pending_fetch));
        }
    }

    /// Collect completed fetches from buffer
    /// Reference: LogFetchCollector.collectFetch in Java
    async fn collect_fetches(&self) -> Result<ScanRecords> {
        let mut result = ScanRecords::empty();
        let mut records_remaining = self.max_poll_records;

        let collect_result: Result<()> = {
            while records_remaining > 0 {
                // Get the next in line fetch, or get a new one from buffer
                let next_in_line = self.log_fetch_buffer.next_in_line_fetch();

                if next_in_line.is_none() || next_in_line.as_ref().unwrap().is_consumed() {
                    // Get a new fetch from buffer
                    if let Some(mut completed_fetch) = self.log_fetch_buffer.poll() {
                        // Initialize the fetch if not already initialized
                        if !completed_fetch.is_initialized() {
                            match self.initialize_fetch(completed_fetch.as_mut()) {
                                Ok(initialized) => {
                                    self.log_fetch_buffer.set_next_in_line_fetch(
                                        initialized.then_some(completed_fetch),
                                    );
                                    continue;
                                }
                                Err(error) if !result.is_empty() => {
                                    completed_fetch.defer_error(error);
                                    completed_fetch.set_initialized(None);
                                    self.log_fetch_buffer
                                        .set_next_in_line_fetch(Some(completed_fetch));
                                    return Ok(result);
                                }
                                Err(error) => return Err(error),
                            }
                        } else {
                            self.log_fetch_buffer
                                .set_next_in_line_fetch(Some(completed_fetch));
                        }
                        // Note: poll() already removed the fetch from buffer, so no need to call poll()
                    } else {
                        // No more fetches available
                        break;
                    }
                } else {
                    // Fetch records from next_in_line
                    if let Some(mut next_fetch) = next_in_line {
                        if !result.is_empty() && next_fetch.has_pending_error() {
                            self.log_fetch_buffer
                                .set_next_in_line_fetch(Some(next_fetch));
                            return Ok(result);
                        }
                        let previous = next_fetch.next_fetch_offset();
                        let fetch_result = match self
                            .fetch_records_from_fetch(&mut next_fetch, records_remaining)
                        {
                            Ok(fetch_result) => fetch_result,
                            Err(error) if !result.is_empty() => {
                                next_fetch.defer_error(error);
                                self.log_fetch_buffer
                                    .set_next_in_line_fetch(Some(next_fetch));
                                return Ok(result);
                            }
                            Err(e) => {
                                if !next_fetch.is_consumed() {
                                    self.log_fetch_buffer
                                        .set_next_in_line_fetch(Some(next_fetch));
                                }
                                return Err(e);
                            }
                        };

                        match fetch_result {
                            FetchResult::Data(records) => {
                                let end = next_fetch.next_fetch_offset();
                                let bucket = next_fetch.table_bucket();
                                records_remaining = records_remaining.saturating_sub(records.len());
                                result.add_fetched(
                                    bucket,
                                    records,
                                    (end > previous).then_some(end),
                                );
                            }
                            FetchResult::SchemaRequired(schema_id) => {
                                // Put the fetch back before awaiting. If this poll future is
                                // cancelled, the exact raw batch remains available for retry.
                                self.log_fetch_buffer
                                    .set_next_in_line_fetch(Some(next_fetch));

                                // Never await after collecting user-visible records: dropping
                                // the future at that point would otherwise lose the local result.
                                if !result.is_empty() {
                                    return Ok(result);
                                }

                                self.resolver.fetch_and_register(schema_id).await?;
                                continue;
                            }
                        }

                        // If the fetch is not fully consumed, put it back for the next round
                        if !next_fetch.is_consumed() {
                            self.log_fetch_buffer
                                .set_next_in_line_fetch(Some(next_fetch));
                        }
                        // If consumed, next_fetch will be dropped here (which is correct)
                    }
                }
            }
            Ok(())
        };

        match collect_result {
            Ok(()) => Ok(result),
            Err(e) => {
                if result.is_empty() {
                    Err(e)
                } else {
                    Ok(result)
                }
            }
        }
    }

    /// Initialize a completed fetch, checking offset match and updating high watermark.
    /// Returns false when the fetch should be discarded.
    fn initialize_fetch(&self, completed_fetch: &mut dyn CompletedFetch) -> Result<bool> {
        if let Some(error) = completed_fetch.take_error() {
            debug!(
                "Failed fetch for bucket {} ({} bytes): {error}",
                completed_fetch.table_bucket(),
                completed_fetch.size_in_bytes()
            );
            return Err(error);
        }

        let table_bucket = completed_fetch.table_bucket().clone();
        let fetch_offset = completed_fetch.next_fetch_offset();

        if let Some(api_error) = completed_fetch.api_error() {
            let error = FlussError::for_code(api_error.code);
            let error_message = api_error.message.as_str();
            self.log_scanner_status.move_bucket_to_end(&table_bucket);
            let action = completed_fetch
                .fetch_error_context()
                .map(|context| context.action)
                .unwrap_or(FetchErrorAction::Unexpected);
            match action {
                FetchErrorAction::Ignore => {
                    return Ok(false);
                }
                FetchErrorAction::LogOffsetOutOfRange => {
                    return Err(Error::UnexpectedError {
                        message: format!(
                            "The fetching offset {fetch_offset} is out of range: {error_message}"
                        ),
                        source: Some(Box::new(Error::from(api_error.clone()))),
                    });
                }
                FetchErrorAction::Authorization => {
                    return Err(Error::FlussAPIError {
                        api_error: ApiError {
                            code: api_error.code,
                            message: api_error.message.to_string(),
                        },
                    });
                }
                FetchErrorAction::CorruptMessage => {
                    return Err(Error::UnexpectedError {
                        message: format!(
                            "Encountered corrupt message when fetching offset {fetch_offset} for bucket {table_bucket}: {error_message}"
                        ),
                        source: None,
                    });
                }
                FetchErrorAction::Unexpected => {
                    return Err(Error::UnexpectedError {
                        message: format!(
                            "Unexpected error code {error:?} while fetching at offset {fetch_offset} from bucket {table_bucket}: {error_message}"
                        ),
                        source: None,
                    });
                }
            }
        }

        // Check if bucket is still subscribed
        let Some(subscription) = self.log_scanner_status.get_status(&table_bucket) else {
            warn!(
                "Discarding stale fetch response for bucket {table_bucket:?} since the bucket has been unsubscribed"
            );
            return Ok(false);
        };

        let current_offset = subscription.offset();
        if fetch_offset != current_offset {
            warn!(
                "Discarding stale fetch response for bucket {table_bucket:?} since its offset {fetch_offset} does not match the expected offset {current_offset}"
            );
            return Ok(false);
        }

        // Update high watermark
        let high_watermark = completed_fetch.high_watermark();
        if high_watermark >= 0 {
            subscription.set_high_watermark(high_watermark);
        }

        completed_fetch.set_initialized(Some(subscription));
        Ok(true)
    }

    /// Fetch records from a completed fetch, checking offset match
    fn fetch_records_from_fetch(
        &self,
        next_in_line_fetch: &mut Box<dyn CompletedFetch>,
        max_records: usize,
    ) -> Result<FetchResult<Vec<ScanRecord>>> {
        let table_bucket = next_in_line_fetch.table_bucket().clone();
        let Some(subscription) = self
            .log_scanner_status
            .get_status(&table_bucket)
            .filter(|subscription| !next_in_line_fetch.has_stale_batch_failure(subscription))
        else {
            warn!(
                "Ignoring fetched records for {table_bucket:?} since the bucket assignment changed"
            );
            next_in_line_fetch.drain();
            return Ok(FetchResult::Data(Vec::new()));
        };

        let current_offset = subscription.offset();
        let fetch_offset = next_in_line_fetch.next_fetch_offset();

        // Check if this fetch is next in line
        if fetch_offset == current_offset {
            let fetch_result = next_in_line_fetch.fetch_records(max_records)?;
            if matches!(fetch_result, FetchResult::Data(_)) {
                self.update_fetch_progress(
                    next_in_line_fetch.as_ref(),
                    &subscription,
                    current_offset,
                );
            }

            Ok(fetch_result)
        } else {
            // These records aren't next in line, ignore them
            warn!(
                "Ignoring fetched records for {table_bucket:?} at offset {fetch_offset} since the current offset is {current_offset}"
            );
            next_in_line_fetch.drain();
            Ok(FetchResult::Data(Vec::new()))
        }
    }

    /// Collect completed fetches as ScanBatches (with bucket and offset metadata)
    async fn collect_batches(&self) -> Result<PolledBatches> {
        const MAX_BYTES: usize = 64 * 1024 * 1024; // 64MB soft cap
        let mut result = PolledBatches::default();
        let mut batches_remaining = Self::MAX_BATCHES_PER_POLL;
        let mut bytes_consumed: usize = 0;

        let collect_result: Result<()> = {
            while batches_remaining > 0 && bytes_consumed < MAX_BYTES {
                let next_in_line = self.log_fetch_buffer.next_in_line_fetch();

                match next_in_line {
                    Some(mut next_fetch) if !next_fetch.is_consumed() => {
                        if !result.is_empty() && next_fetch.has_pending_error() {
                            self.log_fetch_buffer
                                .set_next_in_line_fetch(Some(next_fetch));
                            return Ok(result);
                        }
                        let previous = next_fetch.next_fetch_offset();
                        let fetch_result = match self
                            .fetch_batches_from_fetch(&mut next_fetch, batches_remaining)
                        {
                            Ok(fetch_result) => fetch_result,
                            Err(error) if !result.is_empty() => {
                                next_fetch.defer_error(error);
                                self.log_fetch_buffer
                                    .set_next_in_line_fetch(Some(next_fetch));
                                return Ok(result);
                            }
                            Err(error) => {
                                if !next_fetch.is_consumed() {
                                    self.log_fetch_buffer
                                        .set_next_in_line_fetch(Some(next_fetch));
                                }
                                return Err(error);
                            }
                        };
                        match fetch_result {
                            FetchResult::Data(scan_batches) => {
                                if next_fetch.next_fetch_offset() > previous {
                                    result.consumed_up_to_offsets.insert(
                                        next_fetch.table_bucket().clone(),
                                        next_fetch.next_fetch_offset(),
                                    );
                                }
                                let batch_count = scan_batches.len();

                                if !scan_batches.is_empty() {
                                    // Track bytes consumed (soft cap - may exceed by one fetch)
                                    let batch_bytes: usize = scan_batches
                                        .iter()
                                        .map(|sb| sb.batch().get_array_memory_size())
                                        .sum();
                                    bytes_consumed += batch_bytes;

                                    result.batches.extend(scan_batches);
                                    batches_remaining =
                                        batches_remaining.saturating_sub(batch_count);
                                }
                            }
                            FetchResult::SchemaRequired(schema_id) => {
                                // Preserve the current file-backed batch across await/cancel.
                                self.log_fetch_buffer
                                    .set_next_in_line_fetch(Some(next_fetch));

                                // Return already decoded batches before doing another async RPC,
                                // keeping cancellation from discarding user-visible progress.
                                if !result.is_empty() {
                                    return Ok(result);
                                }

                                self.resolver.fetch_and_register(schema_id).await?;
                                continue;
                            }
                        }

                        if !next_fetch.is_consumed() {
                            self.log_fetch_buffer
                                .set_next_in_line_fetch(Some(next_fetch));
                        }
                    }
                    _ => {
                        if let Some(mut completed_fetch) = self.log_fetch_buffer.poll() {
                            if !completed_fetch.is_initialized() {
                                match self.initialize_fetch(completed_fetch.as_mut()) {
                                    Ok(initialized) => {
                                        self.log_fetch_buffer.set_next_in_line_fetch(
                                            initialized.then_some(completed_fetch),
                                        );
                                        continue;
                                    }
                                    Err(error) if !result.is_empty() => {
                                        completed_fetch.defer_error(error);
                                        completed_fetch.set_initialized(None);
                                        self.log_fetch_buffer
                                            .set_next_in_line_fetch(Some(completed_fetch));
                                        return Ok(result);
                                    }
                                    Err(error) => return Err(error),
                                }
                            } else {
                                self.log_fetch_buffer
                                    .set_next_in_line_fetch(Some(completed_fetch));
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
            Ok(())
        };

        match collect_result {
            Ok(()) => Ok(result),
            Err(e) => {
                if result.is_empty() {
                    Err(e)
                } else {
                    Ok(result)
                }
            }
        }
    }

    fn fetch_batches_from_fetch(
        &self,
        next_in_line_fetch: &mut Box<dyn CompletedFetch>,
        max_batches: usize,
    ) -> Result<FetchResult<Vec<ScanBatch>>> {
        let table_bucket = next_in_line_fetch.table_bucket().clone();
        let Some(subscription) = self
            .log_scanner_status
            .get_status(&table_bucket)
            .filter(|subscription| !next_in_line_fetch.has_stale_batch_failure(subscription))
        else {
            warn!(
                "Ignoring fetched batches for {table_bucket:?} since the bucket assignment changed"
            );
            next_in_line_fetch.drain();
            return Ok(FetchResult::Data(Vec::new()));
        };

        let current_offset = subscription.offset();
        let fetch_offset = next_in_line_fetch.next_fetch_offset();

        if fetch_offset == current_offset {
            match next_in_line_fetch.fetch_batches(max_batches)? {
                FetchResult::Data(fetched_batches) => {
                    self.update_fetch_progress(
                        next_in_line_fetch.as_ref(),
                        &subscription,
                        current_offset,
                    );

                    // Convert to ScanBatch with bucket and log-batch metadata.
                    Ok(FetchResult::Data(
                        fetched_batches
                            .into_iter()
                            .filter(|fetched| fetched.batch.num_rows() > 0)
                            .map(|fetched| {
                                let mut batch = ScanBatch::new(
                                    table_bucket.clone(),
                                    fetched.batch,
                                    fetched.base_offset,
                                )
                                .with_commit_timestamp(fetched.commit_timestamp)
                                .with_schema_id(fetched.schema_id);
                                batch.change_types = fetched.change_types;
                                batch
                            })
                            .collect(),
                    ))
                }
                FetchResult::SchemaRequired(schema_id) => {
                    Ok(FetchResult::SchemaRequired(schema_id))
                }
            }
        } else {
            warn!(
                "Ignoring fetched batches for {table_bucket:?} at offset {fetch_offset} since the current offset is {current_offset}"
            );
            next_in_line_fetch.drain();
            Ok(FetchResult::Data(Vec::new()))
        }
    }

    fn update_fetch_progress(
        &self,
        fetch: &dyn CompletedFetch,
        subscription: &BucketScanStatus,
        current_offset: i64,
    ) {
        let next_offset = fetch.next_fetch_offset();
        if next_offset > current_offset {
            subscription.set_offset(next_offset);
        }

        // The last read may only discover EOF. Count offset progress across the whole
        // fetch, including header-only batches and fully filtered ranges.
        if fetch.is_consumed() && next_offset > fetch.initial_fetch_offset() {
            self.log_scanner_status
                .move_bucket_to_end(fetch.table_bucket());
        }
    }

    fn prepare_fetch_log_requests(&self) -> HashMap<i32, FetchLogRequest> {
        let cluster = self.metadata.load_cluster();
        // Snapshot pending leaders before checking the buffer. If a response arrives
        // mid-round we must not send only the suffix of that leader's bucket list.
        let pending_leaders = self.nodes_with_pending_fetch_requests.lock().clone();
        let mut requests = HashMap::new();
        for bucket in self.fetchable_buckets() {
            if bucket.table_id() != self.table_request_template.table_id {
                warn!(
                    "Skipping fetch for {bucket} because this scanner has no read context for its table"
                );
                continue;
            }
            let Some(offset) = self.log_scanner_status.get_bucket_offset(&bucket) else {
                debug!("Skipping fetch for unsubscribed bucket {bucket}");
                continue;
            };
            let Some(leader) = cluster.leader_for(&bucket).map(|node| node.id()) else {
                log::trace!("Skipping fetch for {bucket} because its leader is unavailable");
                continue;
            };
            if pending_leaders.contains(&leader) {
                log::trace!(
                    "Skipping fetch for {bucket} because node {leader} has a pending request"
                );
                continue;
            }

            let request = requests.entry(leader).or_insert_with(|| FetchLogRequest {
                follower_server_id: -1,
                max_bytes: self.fetch_max_bytes,
                max_wait_ms: Some(self.fetch_wait_max_time_ms),
                min_bytes: Some(self.fetch_min_bytes),
                ..Default::default()
            });
            Self::append_bucket_request(
                request,
                &self.table_request_template,
                PbFetchLogReqForBucket {
                    partition_id: bucket.partition_id(),
                    bucket_id: bucket.bucket_id(),
                    fetch_offset: offset,
                    max_fetch_bytes: self.fetch_max_bytes_for_bucket,
                    routing_bucket_count: cluster.bucket_count(bucket.table_or_partition()),
                },
            );
        }
        requests
    }

    fn append_bucket_request(
        request: &mut FetchLogRequest,
        table: &PbFetchLogReqForTable,
        bucket: PbFetchLogReqForBucket,
    ) {
        // Group only consecutive buckets. Merging separated runs of the same
        // table would move the trailing run ahead of buckets waiting for their turn.
        match request.tables_req.last_mut() {
            Some(last) if last.table_id == table.table_id => last.buckets_req.push(bucket),
            _ => request.tables_req.push(PbFetchLogReqForTable {
                buckets_req: vec![bucket],
                ..table.clone()
            }),
        }
    }

    fn fetchable_buckets(&self) -> Vec<TableBucket> {
        // Get buckets that are not already in the buffer
        let buffered = self.log_fetch_buffer.buffered_buckets();
        let buffered_set: HashSet<TableBucket> = buffered.into_iter().collect();
        self.log_scanner_status
            .fetchable_buckets(|tb| !buffered_set.contains(tb))
    }

    fn get_table_bucket_leader(&self, tb: &TableBucket) -> Option<i32> {
        let cluster = self.metadata.get_cluster();
        cluster.leader_for(tb).map(|leader| leader.id())
    }
}

pub struct LogScannerStatus {
    assignment_version: RwLock<u64>,
    bucket_status_map: Arc<RwLock<FairBucketStatusMap<BucketScanStatus>>>,
}

#[allow(dead_code)]
impl LogScannerStatus {
    pub fn new() -> Self {
        Self {
            bucket_status_map: Arc::new(RwLock::new(FairBucketStatusMap::new())),
            assignment_version: Default::default(),
        }
    }

    pub fn prepare_to_poll(&self) -> bool {
        let map = self.bucket_status_map.read();
        map.size() > 0
    }

    pub fn move_bucket_to_end(&self, table_bucket: &TableBucket) {
        let mut map = self.bucket_status_map.write();
        map.move_to_end(table_bucket);
    }

    /// Gets the offset of a bucket if it exists
    pub fn get_bucket_offset(&self, table_bucket: &TableBucket) -> Option<i64> {
        let map = self.bucket_status_map.read();
        map.status_value(table_bucket).map(|status| status.offset())
    }

    pub fn update_high_watermark(&self, table_bucket: &TableBucket, high_watermark: i64) {
        if let Some(status) = self.get_status(table_bucket) {
            status.set_high_watermark(high_watermark);
        }
    }

    pub fn update_offset(&self, table_bucket: &TableBucket, offset: i64) {
        if let Some(status) = self.get_status(table_bucket) {
            status.set_offset(offset);
        }
    }

    pub fn assign_scan_buckets(&self, scan_bucket_offsets: HashMap<TableBucket, i64>) {
        let mut assignment_version = self.assignment_version.write();
        *assignment_version += 1;
        self.assign_at(scan_bucket_offsets, *assignment_version);
    }

    fn assign_at(&self, offsets: HashMap<TableBucket, i64>, assignment_version: u64) {
        // Only new buckets are appended. Reassigning a bucket preserves its rotated position.
        let mut ordered_offsets: Vec<_> = offsets.into_iter().collect();
        ordered_offsets.sort_unstable_by_key(|(bucket, _)| {
            (bucket.table_id(), bucket.partition_id(), bucket.bucket_id())
        });
        let mut map = self.bucket_status_map.write();
        for (bucket, offset) in ordered_offsets {
            map.update(
                bucket,
                Arc::new(BucketScanStatus::new(offset, assignment_version)),
            );
        }
    }

    pub fn assign_scan_bucket(&self, table_bucket: TableBucket, offset: i64) {
        self.assign_scan_buckets(HashMap::from([(table_bucket, offset)]));
    }

    /// Unassigns scan buckets
    pub fn unassign_scan_buckets(&self, buckets: &[TableBucket]) {
        let mut map = self.bucket_status_map.write();
        for bucket in buckets {
            map.remove(bucket);
        }
    }

    /// Gets fetchable buckets based on availability predicate
    pub fn fetchable_buckets<F>(&self, is_available: F) -> Vec<TableBucket>
    where
        F: Fn(&TableBucket) -> bool,
    {
        let map = self.bucket_status_map.read();
        let mut result = Vec::new();
        map.for_each(|bucket, status| {
            if status.offset() != crate::client::LATEST_OFFSET && is_available(bucket) {
                result.push(bucket.clone());
            }
        });
        result
    }

    /// Returns all subscribed buckets with their current offsets
    pub fn get_all_subscriptions(&self) -> Vec<(TableBucket, i64)> {
        let map = self.bucket_status_map.read();
        let mut result = Vec::new();
        map.for_each(|bucket, status| {
            result.push((bucket.clone(), status.offset()));
        });
        result
    }

    /// Helper to get bucket status
    fn get_status(&self, table_bucket: &TableBucket) -> Option<Arc<BucketScanStatus>> {
        let map = self.bucket_status_map.read();
        map.status_value(table_bucket).cloned()
    }
}

impl Default for LogScannerStatus {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
#[allow(dead_code)]
pub struct BucketScanStatus {
    assignment_version: u64,
    offset: RwLock<i64>,
    high_watermark: RwLock<i64>,
}

#[allow(dead_code)]
impl BucketScanStatus {
    fn new(offset: i64, assignment_version: u64) -> Self {
        Self {
            assignment_version,
            offset: RwLock::new(offset),
            high_watermark: RwLock::new(0),
        }
    }

    pub fn offset(&self) -> i64 {
        *self.offset.read()
    }

    pub fn set_offset(&self, offset: i64) {
        *self.offset.write() = offset
    }

    pub fn high_watermark(&self) -> i64 {
        *self.high_watermark.read()
    }

    pub fn set_high_watermark(&self, high_watermark: i64) {
        *self.high_watermark.write() = high_watermark
    }
}

/// Validates that `table_info` can be scanned as a log, rejecting primary-key
/// tables (the default for batch-mode scans).
fn validate_scan_support(table_path: &TablePath, table_info: &TableInfo) -> Result<()> {
    validate_scan_support_inner(table_path, table_info, false)
}

fn validate_limit_scan_fixed_schema(table_info: &TableInfo, fixed_schema: bool) -> Result<()> {
    if !fixed_schema && !table_info.has_primary_key() {
        return Err(Error::IllegalArgument {
            message: "LimitBatchScanner doesn't support with_fixed_schema(false) for log tables"
                .to_string(),
        });
    }
    Ok(())
}

/// Validates that `table_info` can be scanned as a log. ARROW log format is
/// required; INDEXED is not supported by the client decoder.
///
/// When `allow_primary_key` is set, a primary-key table is accepted and its
/// changelog is read as a CDC stream (each record carries a `ChangeType`). It is
/// cleared for entry points whose consumers expect plain data batches.
fn validate_scan_support_inner(
    table_path: &TablePath,
    table_info: &TableInfo,
    allow_primary_key: bool,
) -> Result<()> {
    if !allow_primary_key && table_info.schema.primary_key().is_some() {
        return Err(UnsupportedOperation {
            message: format!(
                "Batch-mode log scan does not support primary-key table {table_path}; use create_log_scanner() to read its changelog record by record"
            ),
        });
    }

    let log_format = table_info.table_config.get_log_format()?;
    if LogFormat::ARROW != log_format {
        return Err(UnsupportedOperation {
            message: format!(
                "Log scan is only supported for ARROW log format, but table {table_path} uses {log_format} format"
            ),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::WriteRecord;
    use crate::client::admin::FlussAdmin;
    use crate::client::metadata::Metadata;
    use crate::client::table::read_context_resolver::ReadContextResolver;
    use crate::client::table::remote_log::{RemoteLogDownloadFuture, RemoteLogSegment};
    use crate::cluster::{Cluster, ServerType};
    use crate::metadata::{DataTypes, PhysicalTablePath, Schema, TableInfo, TablePath};
    use crate::metadata::{JsonSerde, TableDescriptor};
    use crate::proto::{
        ApiVersionsResponse, MetadataRequest, MetadataResponse, PbApiVersion, PbBucketMetadata,
        PbPartitionMetadata, PbServerNode, PbTableMetadata, PbTablePath,
    };
    use crate::proto::{PbFetchLogRespForBucket, PbFetchLogRespForTable};
    use crate::record::MemoryLogRecordsArrowBuilder;
    use crate::record::{RECORDS_OFFSET, SCHEMA_ID_OFFSET};
    use crate::row::{Datum, GenericRow};
    use crate::rpc::ApiKey;
    use crate::rpc::FlussError;
    use crate::test_utils::{
        assert_scanner_entries_labeled, build_cluster_arc, build_cluster_arc_with_port,
        build_table_info, test_scanner_metrics, uncompressed_arrow_batch_config, update_crc,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use futures::FutureExt;

    fn test_token_manager(metadata: &Arc<Metadata>) -> Arc<SecurityTokenManager> {
        Arc::new(SecurityTokenManager::new(
            Arc::new(RpcClient::new()),
            Arc::clone(metadata),
        ))
    }

    fn test_admin(metadata: &Arc<Metadata>) -> Arc<FlussAdmin> {
        Arc::new(FlussAdmin::new(
            Arc::new(RpcClient::new()),
            metadata.clone(),
        ))
    }

    fn test_schema_getter(
        table_info: &TableInfo,
        metadata: &Arc<Metadata>,
    ) -> Arc<ClientSchemaGetter> {
        let latest = SchemaInfo::new(table_info.get_schema().clone(), table_info.get_schema_id());
        Arc::new(ClientSchemaGetter::new(
            table_info.table_path.clone(),
            test_admin(metadata),
            latest,
        ))
    }

    fn test_resolver(table_info: &TableInfo) -> Arc<ReadContextResolver> {
        let row_type = table_info.get_row_type();
        let arrow_schema = to_arrow_schema(row_type).unwrap();
        let row_type_arc = Arc::new(row_type.clone());
        let local_ctx = Arc::new(
            ReadContext::new(arrow_schema.clone(), row_type_arc.clone(), false)
                .with_fluss_row_type(row_type_arc.clone()),
        );
        let remote_ctx = Arc::new(
            ReadContext::new(arrow_schema, row_type_arc.clone(), true)
                .with_fluss_row_type(row_type_arc),
        );
        Arc::new(ReadContextResolver::new(
            table_info.get_schema_id() as i16,
            local_ctx,
            remote_ctx,
            None,
        ))
    }

    fn build_records(table_info: &TableInfo, table_path: Arc<TablePath>) -> Result<Vec<u8>> {
        build_records_with_rows(table_info, table_path, 1)
    }

    fn build_records_with_rows(
        table_info: &TableInfo,
        table_path: Arc<TablePath>,
        rows: i32,
    ) -> Result<Vec<u8>> {
        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(1, table_info.get_row_type(), usize::MAX),
            false,
        )?;
        let physical_table_path = Arc::new(PhysicalTablePath::of(table_path));
        let table_info = Arc::new(table_info.clone());
        for value in 1..=rows {
            let row = GenericRow {
                values: vec![Datum::Int32(value)],
            };
            let record =
                WriteRecord::for_append(table_info.clone(), physical_table_path.clone(), 1, &row);
            builder.append(&record)?;
        }
        builder.build()
    }

    #[test]
    fn binding_projection_preserves_literal_column_metadata() -> Result<()> {
        let path = TablePath::new("db", "mixed");
        let schema = Schema::builder()
            .column("v", DataTypes::variant())
            .column("v:x", DataTypes::int())
            .with_comment("literal")
            .build()?;
        let descriptor = TableDescriptor::builder()
            .schema(schema.clone())
            .distributed_by(Some(1), vec![])
            .build()?;
        let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&path, 1, 1)));
        let conn = FlussConnection::new_for_test(metadata.clone());
        let info = TableInfo::of(path, 1, 1, descriptor, 0, 0);
        let scan = TableScan::new(&conn, info, metadata).project_fields(&[
            ScanProjection::variant_field("v", "x"),
            ScanProjection::column("v:x"),
        ])?;
        let columns = bindings::projected_columns(&scan);
        assert_eq!(columns[0].id(), crate::metadata::UNKNOWN_COLUMN_ID);
        assert_eq!(columns[1], schema.columns()[1]);
        Ok(())
    }

    #[test]
    fn table_scan_validates_projection_indices_and_names() -> Result<()> {
        use crate::metadata::DataField;
        use crate::test_utils::build_table_info_with_columns;

        let path = TablePath::new("db", "projection");
        let info = build_table_info_with_columns(
            path.clone(),
            1,
            1,
            vec![
                DataField::new("id", DataTypes::int(), None),
                DataField::new("name", DataTypes::string(), None),
            ],
        );
        let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&path, 1, 1)));
        let conn = FlussConnection::new_for_test(metadata.clone());
        let scan = || TableScan::new(&conn, info.clone(), metadata.clone());
        for (indices, message) in [
            (vec![], "Column indices cannot be empty"),
            (vec![2], "Column index 2 out of range"),
            (vec![0, 0], "Duplicate column index: 0"),
            (vec![1, 0, 1], "Duplicate column index: 1"),
        ] {
            assert!(
                matches!(scan().project(&indices), Err(Error::IllegalArgument { message: actual }) if actual.contains(message))
            );
        }
        for (names, message) in [
            (vec![], "Column names cannot be empty"),
            (vec!["missing"], "Column 'missing' not found"),
            (vec!["id", "id"], "Duplicate column name: 'id'"),
            (vec!["name", "name"], "Duplicate column name: 'name'"),
            (vec!["name", "id", "name"], "Duplicate column name: 'name'"),
            (vec!["id", "id", "missing"], "Column 'missing' not found"),
        ] {
            assert!(
                matches!(scan().project_by_name(&names), Err(Error::IllegalArgument { message: actual }) if actual == message)
            );
        }
        for projected in [
            scan().project(&[1, 0])?,
            scan().project_by_name(&["name", "id"])?,
        ] {
            assert_eq!(
                projected
                    .projected_fields
                    .as_ref()
                    .map(|p| p.indices.clone()),
                Some(vec![1, 0])
            );
            let projected = projected.project(&[0])?;
            assert_eq!(
                projected
                    .projected_fields
                    .as_ref()
                    .map(|p| p.indices.clone()),
                Some(vec![0])
            );
            assert_eq!(
                projected
                    .project_by_name(&["name", "id"])?
                    .projected_fields
                    .map(|p| p.indices),
                Some(vec![1, 0])
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_polls_deliver_invalid_projection_errors() -> Result<()> {
        for batch_mode in [false, true] {
            for preceding_data in [false, true] {
                let (inner, _, data) = scanner_fixture(true)?;
                let bucket = TableBucket::new(1, 0);
                let error_bucket = TableBucket::new(1, 1);
                let status = &inner.log_scanner_status;
                status.assign_scan_bucket(bucket.clone(), 0);
                status.assign_scan_bucket(error_bucket.clone(), 0);
                if preceding_data {
                    inner.log_fetcher.log_fetch_buffer.add(memory_fetch(
                        &inner.log_fetcher,
                        bucket,
                        data,
                        0,
                    ));
                }
                let mut response = filtered_response(None, None);
                let error = &mut response.tables_resp[0].buckets_resp[0];
                error.bucket_id = 1;
                error.error_code = Some(FlussError::InvalidColumnProjection.code());
                error.error_message = Some(
                    "The projection indexes should not contain duplicated fields, but is [0, 0]"
                        .into(),
                );
                LogFetcher::handle_fetch_response(
                    response,
                    test_response_context(&inner.log_fetcher, &inner.metadata),
                )
                .await;
                if preceding_data {
                    assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![0]);
                }
                let error = poll_test_offsets(&inner, batch_mode).await.unwrap_err();
                assert!(
                    error.to_string().contains("InvalidColumnProjection"),
                    "{error}"
                );
                assert!(error.to_string().contains("duplicated fields"), "{error}");
                assert_eq!(status.get_bucket_offset(&error_bucket), Some(0));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn poll_remote_projection_records_in_both_schema_modes() -> Result<()> {
        check_poll_remote_projection(false).await
    }

    #[tokio::test]
    async fn poll_remote_projection_batches_in_both_schema_modes() -> Result<()> {
        check_poll_remote_projection(true).await
    }

    async fn check_poll_remote_projection(batch_mode: bool) -> Result<()> {
        for compression in ["NONE", "LZ4_FRAME", "ZSTD"] {
            for fields in [
                vec![1, 0],
                vec![0, 1],
                vec![2, 1, 0],
                vec![0],
                vec![1],
                vec![2],
                vec![0, 1, 2],
            ] {
                for check_crc in [false, true] {
                    check_poll_remote_projection_case(batch_mode, &fields, compression, check_crc)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn check_poll_remote_projection_case(
        batch_mode: bool,
        fields: &[usize],
        compression: &str,
        check_crc: bool,
    ) -> Result<()> {
        use crate::metadata::DataField;
        use crate::row::DataGetters;
        use crate::test_utils::build_table_info_with_columns;
        use arrow::array::{Array, Int32Array, StringArray};

        let table_path = TablePath::new("db", "projected_history");
        let source = build_table_info_with_columns(
            table_path.clone(),
            1,
            1,
            vec![
                DataField::new("id", DataTypes::int(), None),
                DataField::new("name", DataTypes::string(), None),
            ],
        );
        let mut target = build_table_info_with_columns(
            table_path.clone(),
            1,
            2,
            vec![
                DataField::new("id", DataTypes::int(), None),
                DataField::new("name", DataTypes::string(), None),
                DataField::new("added", DataTypes::string(), None),
            ],
        );
        target.schema_id = 2;
        let mut config = uncompressed_arrow_batch_config(1, source.get_row_type(), usize::MAX);
        config.compression = crate::compression::ArrowCompressionInfo::from_conf(
            &std::collections::HashMap::from([(
                "table.log.arrow.compression.type".to_string(),
                compression.to_string(),
            )]),
        )?;
        let mut builder = MemoryLogRecordsArrowBuilder::new(config, false)?;
        // The uncompressed batch exceeds 64 KiB, while both compressed batches fit below it.
        let name_value = "alice".repeat(16 * 1024);
        for name in [Some(name_value.as_str()), None] {
            let mut row = GenericRow::new(2);
            row.set_field(0, 7_i32);
            if let Some(name) = name {
                row.set_field(1, name);
            }
            builder.append(&WriteRecord::for_append(
                Arc::new(source.clone()),
                Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone()))),
                1,
                &row,
            ))?;
        }
        let data = builder.build()?;
        for fixed_schema in [false, true] {
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 1)));
            let conn = FlussConnection::new_for_test(metadata.clone());
            let scan = TableScan::new(&conn, target.clone(), metadata.clone())
                .with_fixed_schema(fixed_schema);
            let scan = if fixed_schema {
                scan.project(fields)?
            } else {
                let names: Vec<_> = fields
                    .iter()
                    .map(|&index| target.get_row_type().fields()[index].name())
                    .collect();
                scan.project_by_name(&names)?
            };
            let mut inner = if batch_mode {
                scan.create_record_batch_log_scanner()?.inner
            } else {
                scan.create_log_scanner()?.inner
            };
            assert_eq!(inner.log_fetcher.resolver.projected_fields(), Some(fields));
            // Seed the historical schema cache so the real asynchronous schema-resolution path
            // runs without a coordinator RPC. The resolver starts with only the target context.
            Arc::get_mut(&mut inner).unwrap().log_fetcher = LogFetcher::new(
                target.clone(),
                Arc::new(RpcClient::new()),
                Arc::clone(&metadata),
                Arc::clone(&inner.log_scanner_status),
                &Config {
                    scanner_log_check_crc: check_crc,
                    ..Config::default()
                },
                Some(super::ScanColumns {
                    indices: fields.to_vec(),
                    variant: None,
                }),
                fixed_schema,
                None,
                test_scanner_metrics(&table_path),
                test_schema_getter(&source, &metadata),
                conn.security_token_manager(),
            )?;
            let fetcher = &inner.log_fetcher;
            assert!(fetcher.resolver.resolve(1, true).is_none());
            let bucket = TableBucket::new(1, 0);
            inner
                .log_scanner_status
                .assign_scan_bucket(bucket.clone(), 0);
            // Prevent speculative network fetches after returning the supplied file-backed data.
            fetcher.nodes_with_pending_fetch_requests.lock().insert(1);
            let directory = tempfile::tempdir()?;
            let path = directory.path().join("remote.log");
            // Damage only an unselected string buffer. Checked reads must reject even
            // this corruption before resolving the historical schema.
            let corrupt_unselected = fixed_schema && compression == "NONE" && fields == [0];
            if corrupt_unselected {
                let mut damaged = data.clone();
                let offset = damaged
                    .windows(5)
                    .position(|bytes| bytes == b"alice")
                    .unwrap();
                damaged[offset] ^= 1;
                std::fs::write(&path, damaged)?;
            } else {
                std::fs::write(&path, &data)?;
            }
            let logs = LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path)?;
            let read_count = logs.file_bytes_read();
            let completed = DefaultCompletedFetch::new(
                bucket.clone(),
                logs,
                data.len(),
                Arc::clone(&fetcher.resolver),
                true,
                0,
                2,
            );
            fetcher.log_fetch_buffer.add(Box::new(completed));
            if corrupt_unselected && check_crc {
                let error = poll_test_offsets(&inner, batch_mode).await.unwrap_err();
                assert!(error.to_string().contains("stored crc"), "{error}");
                assert!(fetcher.resolver.resolve(1, true).is_none());
                assert_eq!(inner.log_scanner_status.get_bucket_offset(&bucket), Some(0));
                continue;
            }
            if batch_mode {
                let scanner = RecordBatchLogScanner {
                    inner: Arc::clone(&inner),
                };
                let batches = scanner.poll(Duration::ZERO).await?;
                assert_eq!(batches.len(), 1);
                let batch = batches[0].batch();
                assert_eq!(
                    batch.schema(),
                    to_arrow_schema(&target.get_row_type().project(fields)?)?
                );
                assert_eq!(batch.num_rows(), 2);
                for (column, field) in fields.iter().enumerate() {
                    match field {
                        0 => {
                            let ids = batch
                                .column(column)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap();
                            assert_eq!(ids.values().as_ref(), &[7, 7]);
                        }
                        1 => {
                            let names = batch
                                .column(column)
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap();
                            assert_eq!(names.value(0), name_value);
                            assert!(names.is_null(1));
                        }
                        2 => assert_eq!(batch.column(column).null_count(), 2),
                        _ => unreachable!(),
                    }
                }
                assert!(scanner.poll(Duration::ZERO).await?.is_empty());
            } else {
                let scanner = LogScanner {
                    inner: Arc::clone(&inner),
                };
                let records = scanner.poll(Duration::ZERO).await?;
                let records = records.records(&bucket);
                assert_eq!(records.len(), 2);
                for (index, record) in records.iter().enumerate() {
                    assert_eq!(record.offset(), index as i64);
                    for (column, field) in fields.iter().enumerate() {
                        match field {
                            0 => assert_eq!(record.row.get_int(column)?, 7),
                            1 => {
                                assert_eq!(record.row.is_null_at(column)?, index == 1);
                                if index == 0 {
                                    assert_eq!(record.row.get_string(column)?, name_value);
                                }
                            }
                            2 => assert!(record.row.is_null_at(column)?),
                            _ => unreachable!(),
                        }
                    }
                }
                assert!(scanner.poll(Duration::ZERO).await?.is_empty());
            }
            let bytes_read = read_count.load(std::sync::atomic::Ordering::Relaxed);
            if check_crc || compression != "NONE" {
                assert!(bytes_read >= data.len());
            } else if !fields.contains(&1) {
                assert!(
                    bytes_read < data.len() / 2,
                    "read {bytes_read} of {} bytes",
                    data.len()
                );
            }
            assert!(fetcher.resolver.resolve(1, true).is_some());
            assert_eq!(inner.log_scanner_status.get_bucket_offset(&bucket), Some(2));
        }
        Ok(())
    }

    #[test]
    fn limit_batch_scanner_rejects_dynamic_schema_for_log_table() {
        let table_info =
            build_table_info(TablePath::new("db".to_string(), "tbl".to_string()), 1, 1);

        let error = validate_limit_scan_fixed_schema(&table_info, false)
            .expect_err("dynamic schema must be rejected for a log limit scan");

        assert!(matches!(
            error,
            Error::IllegalArgument { message }
                if message.contains("with_fixed_schema(false)")
        ));
    }

    #[tokio::test]
    async fn collect_fetches_updates_offset() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status.clone(),
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;

        let bucket = TableBucket::new(1, 0);
        status.assign_scan_bucket(bucket.clone(), 0);

        let data = build_records(&table_info, Arc::new(table_path))?;
        let log_records = LogRecordsBatches::new(data.clone());
        let resolver = test_resolver(&table_info);
        let completed = DefaultCompletedFetch::new(
            bucket.clone(),
            log_records,
            data.len(),
            resolver,
            false,
            0,
            0,
        );
        fetcher.log_fetch_buffer.add(Box::new(completed));

        let fetched = fetcher.collect_fetches().await?;
        assert_eq!(fetched.records_by_buckets().get(&bucket).unwrap().len(), 1);
        assert_eq!(status.get_bucket_offset(&bucket), Some(1));
        Ok(())
    }

    pub(super) fn scanner_fixture(
        known_leader: bool,
    ) -> Result<(Arc<LogScannerInner>, TableInfo, Vec<u8>)> {
        let path = TablePath::new("db", "tbl");
        let info = build_table_info(path.clone(), 1, 1);
        let cluster = if known_leader {
            build_cluster_arc(&path, 1, 1)
        } else {
            Default::default()
        };
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let inner = Arc::new(LogScannerInner::new(
            &info,
            metadata.clone(),
            Arc::new(RpcClient::new()),
            &Config::default(),
            None,
            false,
            None,
            test_admin(&metadata),
            test_token_manager(&metadata),
        )?);
        let data = build_records(&info, Arc::new(path))?;
        Ok((inner, info, data))
    }

    fn memory_fetch(
        fetcher: &LogFetcher,
        bucket: TableBucket,
        bytes: Vec<u8>,
        offset: i64,
    ) -> Box<dyn CompletedFetch> {
        let size = bytes.len();
        Box::new(DefaultCompletedFetch::new(
            bucket,
            LogRecordsBatches::new(bytes),
            size,
            fetcher.resolver.clone(),
            false,
            offset,
            0,
        ))
    }

    #[derive(Clone, Copy)]
    enum SubscriptionReset {
        NextOffset,
        SubscribeSameOffset,
        Unsubscribe,
        SubscribeBucketsSameOffset,
    }

    async fn change_subscription(
        inner: &Arc<LogScannerInner>,
        batch_mode: bool,
        offset: Option<i64>,
        use_subscribe_buckets: bool,
    ) -> Result<()> {
        if batch_mode {
            let scanner = RecordBatchLogScanner {
                inner: inner.clone(),
            };
            match (offset, use_subscribe_buckets) {
                (Some(offset), true) => {
                    scanner
                        .subscribe_buckets(&HashMap::from([(0, offset)]))
                        .await
                }
                (Some(offset), false) => scanner.subscribe(0, offset).await,
                (None, _) => scanner.unsubscribe(0).await,
            }
        } else {
            let scanner = LogScanner {
                inner: inner.clone(),
            };
            match (offset, use_subscribe_buckets) {
                (Some(offset), true) => {
                    scanner
                        .subscribe_buckets(&HashMap::from([(0, offset)]))
                        .await
                }
                (Some(offset), false) => scanner.subscribe(0, offset).await,
                (None, _) => scanner.unsubscribe(0).await,
            }
        }
    }

    async fn poll_test_offsets(inner: &Arc<LogScannerInner>, batch_mode: bool) -> Result<Vec<i64>> {
        if batch_mode {
            let scanner = RecordBatchLogScanner {
                inner: inner.clone(),
            };
            let batches = scanner.poll(Duration::ZERO).await?;
            assert!(
                batches
                    .iter()
                    .all(|batch| batch.bucket() == &TableBucket::new(1, 0))
            );
            Ok(batches
                .iter()
                .flat_map(|b| b.base_offset()..b.base_offset() + b.batch().num_rows() as i64)
                .collect())
        } else {
            let scanner = LogScanner {
                inner: inner.clone(),
            };
            Ok(scanner
                .poll(Duration::ZERO)
                .await?
                .records(&TableBucket::new(1, 0))
                .iter()
                .map(|r| r.offset())
                .collect())
        }
    }

    #[tokio::test]
    async fn seek_discards_buffered_offset_error() -> Result<()> {
        let (inner, _, _) = scanner_fixture(true)?;
        let bucket = TableBucket::new(1, 0);
        change_subscription(&inner, false, Some(8), false).await?;
        let error = FlussError::LogOffsetOutOfRangeException;
        inner.log_fetcher.log_fetch_buffer.add_api_error(
            bucket.clone(),
            error.to_api_error(None),
            LogFetcher::describe_fetch_error(error, &bucket, 8, "expired"),
            8,
        );
        change_subscription(&inner, false, Some(20), false).await?;
        assert!(inner.log_fetcher.collect_fetches().await?.is_empty());
        assert_eq!(
            inner.log_scanner_status.get_bucket_offset(&bucket),
            Some(20)
        );
        Ok(())
    }

    #[tokio::test]
    async fn file_decode_errors_are_cached_until_seek() -> Result<()> {
        let table_path = TablePath::new("db", "tbl");
        let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 1)));
        for (fields, payload_len) in [
            (None, 8),
            (Some(vec![0, 1]), 8),
            (Some(vec![0]), 8),
            (Some(vec![0]), 64 * 1024),
        ] {
            let (row_type, data) =
                crate::test_utils::build_append_only_batch(&[(7, &"x".repeat(payload_len))]);
            let table_info = crate::test_utils::build_table_info_with_columns(
                table_path.clone(),
                1,
                1,
                row_type.fields().clone(),
            );
            let mut bad = data.clone();
            bad[..8].copy_from_slice(&1_i64.to_le_bytes());
            // Keep the file complete, but declare a body one byte shorter than its last buffer.
            let metadata_start = RECORDS_OFFSET + 8;
            let message = arrow::ipc::root_as_message(&bad[metadata_start..]).unwrap();
            let buffers = message.header_as_record_batch().unwrap().buffers().unwrap();
            let last = buffers.get(buffers.len() - 1);
            let body_length = last.offset() + last.length() - 1;
            let slot = message
                ._tab
                .vtable()
                .get(arrow::ipc::Message::VT_BODYLENGTH);
            let offset = metadata_start + message._tab.loc() + usize::from(slot);
            bad[offset..offset + 8].copy_from_slice(&body_length.to_le_bytes());
            let file_data = [data.as_slice(), bad.as_slice()].concat();
            for batch_mode in [false, true] {
                let inner = Arc::new(LogScannerInner::new(
                    &table_info,
                    metadata.clone(),
                    Arc::new(RpcClient::new()),
                    &Config {
                        scanner_log_check_crc: false,
                        ..Config::default()
                    },
                    fields.clone().map(|indices| super::ScanColumns {
                        indices,
                        variant: None,
                    }),
                    false,
                    None,
                    test_admin(&metadata),
                    test_token_manager(&metadata),
                )?);
                let fetcher = &inner.log_fetcher;
                let bucket = TableBucket::new(1, 0);
                inner
                    .log_scanner_status
                    .assign_scan_bucket(bucket.clone(), 0);
                fetcher.nodes_with_pending_fetch_requests.lock().insert(1);
                let directory = tempfile::tempdir()?;
                let add = |bytes: &[u8], offset| -> Result<_> {
                    let path = directory.path().join(format!("{offset}.log"));
                    std::fs::write(&path, bytes)?;
                    let logs =
                        LogRecordsBatches::from_file(std::fs::File::open(&path)?, 0, path.clone())?;
                    let bytes_read = logs.file_bytes_read();
                    fetcher
                        .log_fetch_buffer
                        .add(Box::new(DefaultCompletedFetch::new(
                            bucket.clone(),
                            logs,
                            bytes.len(),
                            fetcher.resolver.clone(),
                            true,
                            offset,
                            0,
                        )));
                    Ok((path, bytes_read))
                };
                let (path, bytes_read) = add(&file_data, 0)?;
                assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![0]);
                let error = poll_test_offsets(&inner, batch_mode).await.unwrap_err();
                assert!(
                    matches!(error, Error::LogDecodeError { offset: 1, .. }),
                    "{error}"
                );
                let error = error.to_string();
                assert!(error.contains("Invalid Arrow IPC buffer range"), "{error}");
                let bytes_at_error = bytes_read.load(std::sync::atomic::Ordering::Relaxed);
                assert!(bytes_at_error > 0);
                for _ in 0..3 {
                    assert_eq!(
                        poll_test_offsets(&inner, batch_mode)
                            .now_or_never()
                            .unwrap()
                            .unwrap_err()
                            .to_string(),
                        error
                    );
                    assert_eq!(
                        bytes_read.load(std::sync::atomic::Ordering::Relaxed),
                        bytes_at_error
                    );
                    assert!(path.exists());
                    assert_eq!(inner.log_scanner_status.get_bucket_offset(&bucket), Some(1));
                }
                change_subscription(&inner, batch_mode, Some(2), false).await?;
                let mut recovery = data.clone();
                recovery[..8].copy_from_slice(&2_i64.to_le_bytes());
                add(&recovery, 2)?;
                assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![2]);
                assert!(!path.exists());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_polls_retain_decode_errors_until_the_subscription_changes() -> Result<()> {
        for batch_mode in [false, true] {
            for reset in [
                SubscriptionReset::NextOffset,
                SubscriptionReset::SubscribeSameOffset,
                SubscriptionReset::Unsubscribe,
                SubscriptionReset::SubscribeBucketsSameOffset,
            ] {
                let (inner, table_info, first) = scanner_fixture(true)?;
                let fetcher = &inner.log_fetcher;
                let status = &inner.log_scanner_status;
                let bucket = TableBucket::new(1, 0);
                status.assign_scan_bucket(bucket.clone(), 0);

                const FAILED_OFFSET: i64 = 1;
                const FAILED_ROWS: i32 = 3;
                const RECOVERY_OFFSET: i64 = FAILED_OFFSET + FAILED_ROWS as i64;
                let mut bad = build_records_with_rows(
                    &table_info,
                    Arc::new(table_info.get_table_path().clone()),
                    FAILED_ROWS,
                )?;
                bad[..8].copy_from_slice(&FAILED_OFFSET.to_le_bytes());
                bad[RECORDS_OFFSET..].fill(0);
                update_crc(&mut bad);
                let mut recovery = first.clone();
                recovery[..8].copy_from_slice(&RECOVERY_OFFSET.to_le_bytes());
                let data = [first, bad, recovery.clone()].concat();
                let size = data.len();

                let directory = tempfile::tempdir()?;
                let failed_file = directory.path().join("failed.log");
                let records = if batch_mode {
                    std::fs::write(&failed_file, &data)?;
                    LogRecordsBatches::from_file(
                        std::fs::File::open(&failed_file)?,
                        0,
                        failed_file.clone(),
                    )?
                } else {
                    LogRecordsBatches::new(data)
                };
                fetcher
                    .log_fetch_buffer
                    .add(Box::new(DefaultCompletedFetch::new(
                        bucket.clone(),
                        records,
                        size,
                        test_resolver(&table_info),
                        batch_mode,
                        0,
                        0,
                    )));
                assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![0]);

                let mut recovery_offset = None;
                for _ in 0..2 {
                    let error = poll_test_offsets(&inner, batch_mode)
                        .now_or_never()
                        .expect("cached error must not await I/O")
                        .unwrap_err();
                    let Error::LogDecodeError {
                        table_bucket,
                        offset,
                        next_offset,
                        ..
                    } = error
                    else {
                        panic!("expected LogDecodeError, got {error:?}");
                    };
                    assert_eq!(table_bucket, bucket);
                    assert_eq!(offset, FAILED_OFFSET);
                    assert_eq!(next_offset, Some(RECOVERY_OFFSET));
                    assert_eq!(status.get_bucket_offset(&bucket), Some(FAILED_OFFSET));
                    assert!(fetcher.fetchable_buckets().is_empty());
                    recovery_offset = next_offset;
                }
                let (resume_offset, use_subscribe_buckets) = match reset {
                    SubscriptionReset::NextOffset => {
                        (recovery_offset.expect("next offset of failed batch"), false)
                    }
                    SubscriptionReset::SubscribeSameOffset => (FAILED_OFFSET, false),
                    SubscriptionReset::Unsubscribe => {
                        change_subscription(&inner, batch_mode, None, false).await?;
                        (FAILED_OFFSET, false)
                    }
                    SubscriptionReset::SubscribeBucketsSameOffset => (FAILED_OFFSET, true),
                };

                change_subscription(
                    &inner,
                    batch_mode,
                    Some(resume_offset),
                    use_subscribe_buckets,
                )
                .await?;
                recovery[..8].copy_from_slice(&resume_offset.to_le_bytes());
                let size = recovery.len();
                fetcher
                    .log_fetch_buffer
                    .add(Box::new(DefaultCompletedFetch::new(
                        bucket.clone(),
                        LogRecordsBatches::new(recovery),
                        size,
                        test_resolver(&table_info),
                        false,
                        resume_offset,
                        0,
                    )));
                assert_eq!(
                    poll_test_offsets(&inner, batch_mode).await?,
                    vec![resume_offset]
                );
                assert_eq!(status.get_bucket_offset(&bucket), Some(resume_offset + 1));
                if batch_mode {
                    assert!(!failed_file.exists());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn public_polls_retry_temporary_fetch_errors_at_the_same_offset() -> Result<()> {
        for batch_mode in [false, true] {
            for preceding_data in [false, true] {
                let (inner, table_info, data) = scanner_fixture(true)?;
                let fetcher = &inner.log_fetcher;
                let status = &inner.log_scanner_status;
                let bucket = TableBucket::new(1, 0);
                status.assign_scan_bucket(bucket.clone(), 0);

                let add = |bytes, offset| {
                    fetcher.log_fetch_buffer.add(memory_fetch(
                        fetcher,
                        bucket.clone(),
                        bytes,
                        offset,
                    ));
                };
                if preceding_data {
                    add(data.clone(), 0);
                }
                let offset = i64::from(preceding_data);
                fetcher
                    .log_fetch_buffer
                    .add(Box::new(DefaultCompletedFetch::from_error(
                        bucket.clone(),
                        Error::UnexpectedError {
                            message: "temporary download failure".to_string(),
                            source: None,
                        },
                        offset,
                        test_resolver(&table_info),
                    )));
                if preceding_data {
                    assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![0]);
                }
                assert!(
                    poll_test_offsets(&inner, batch_mode)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("temporary download failure")
                );
                assert_eq!(status.get_bucket_offset(&bucket), Some(offset));
                assert_eq!(fetcher.fetchable_buckets(), vec![bucket.clone()]);
                // No await: observe scheduling before the background RPC can run.
                assert!(
                    poll_test_offsets(&inner, batch_mode)
                        .now_or_never()
                        .unwrap()?
                        .is_empty()
                );
                assert!(
                    fetcher
                        .nodes_with_pending_fetch_requests
                        .lock()
                        .contains(&1)
                );
                let mut recovery = data;
                recovery[..8].copy_from_slice(&offset.to_le_bytes());
                add(recovery, offset);
                assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![offset]);
                assert_eq!(status.get_bucket_offset(&bucket), Some(offset + 1));
            }
        }
        Ok(())
    }

    /// Reads the next request frame and returns its API key, or `None` once the client closes the
    /// connection.
    async fn read_any_rpc(stream: &mut tokio::net::TcpStream) -> Option<(ApiKey, Vec<u8>)> {
        let len = stream.read_u32().await.ok()? as usize;
        assert!((8..=1024 * 1024).contains(&len));
        let mut request = vec![0; len];
        stream.read_exact(&mut request).await.ok()?;
        let api = ApiKey::from(i16::from_be_bytes([request[0], request[1]]));
        Some((api, request))
    }

    async fn read_scanner_rpc(stream: &mut tokio::net::TcpStream, api: ApiKey) -> Vec<u8> {
        let (received, request) = read_any_rpc(stream).await.unwrap();
        assert_eq!(received, api);
        request
    }

    async fn reply_scanner_rpc(
        stream: &mut tokio::net::TcpStream,
        request: &[u8],
        response: impl Message,
        error: bool,
    ) {
        let mut reply = vec![u8::from(error)];
        reply.extend_from_slice(&request[4..8]);
        response.encode(&mut reply).unwrap();
        stream.write_u32(reply.len() as u32).await.unwrap();
        stream.write_all(&reply).await.unwrap();
    }

    #[tokio::test]
    async fn scanners_share_credentials_and_start_the_manager_on_remote_download() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let response = MetadataResponse {
            tablet_servers: vec![PbServerNode {
                node_id: 1,
                host: "127.0.0.1".into(),
                port: i32::from(listener.local_addr()?.port()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let cluster = Arc::new(Cluster::from_metadata_response(response, None)?);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let table_info = build_table_info(TablePath::new("db", "tbl"), 1, 1);
        let conn = FlussConnection::new_for_test(metadata.clone());
        let manager = conn.security_token_manager();
        let scan = || TableScan::new(&conn, table_info.clone(), metadata.clone());
        let record_scanner = scan().create_log_scanner()?;
        let batch_scanner = scan().create_record_batch_log_scanner()?;
        assert!(!manager.is_started());

        let token_api = ApiKey::GetFileSystemSecurityToken;
        let segment = RemoteLogSegment {
            segment_id: "segment".into(),
            table_bucket: TableBucket::new(1, 0),
            start_offset: 0,
            end_offset: 1,
            size_in_bytes: 1,
            max_timestamp: 0,
        };
        let request_download = |scanner: &LogScannerInner| {
            let download = scanner
                .log_fetcher
                .remote_log_downloader
                .request_remote_log("", &segment);
            let (done, completed) = tokio::sync::oneshot::channel();
            let done = Mutex::new(Some(done));
            download.on_complete(move || {
                if let Some(done) = done.lock().take() {
                    let _ = done.send(());
                }
            });
            (download, completed)
        };
        let (record_download, record_done) = request_download(&record_scanner.inner);
        let (batch_download, batch_done) = request_download(&batch_scanner.inner);

        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let handshake = read_scanner_rpc(&mut stream, ApiKey::ApiVersion).await;
            let versions = ApiVersionsResponse {
                api_versions: vec![PbApiVersion {
                    api_key: i32::from(i16::from(token_api)),
                    min_version: 0,
                    max_version: 0,
                }],
                server_type: Some(ServerType::TabletServer.to_type_id()),
            };
            reply_scanner_rpc(&mut stream, &handshake, versions, false).await;
            let request = read_scanner_rpc(&mut stream, token_api).await;
            reply_scanner_rpc(
                &mut stream,
                &request,
                crate::proto::ErrorResponse {
                    error_code: FlussError::SecurityTokenException.code(),
                    error_message: Some("test token failure".into()),
                },
                true,
            )
            .await;

            // A single token response must unblock downloads from both scanners.
            record_done.await.unwrap();
            batch_done.await.unwrap();
        })
        .await
        .expect("both scanners should observe the same token response");
        for download in [record_download, batch_download] {
            let Err(error) = download.take_remote_log_file() else {
                panic!("expected the token failure");
            };
            assert!(error.to_string().contains("test token failure"));
        }
        assert!(manager.is_started());
        conn.close(Duration::from_secs(5)).await?;
        assert!(!manager.is_started());
        Ok(())
    }

    #[tokio::test]
    async fn public_polls_refresh_missing_leaders_while_other_partitions_stay_busy() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            for batch_mode in [false, true] {
                for (fail_first, drop_while_refreshing) in
                    [(false, false), (true, false), (false, true)]
                {
                    let listener = TcpListener::bind("127.0.0.1:0").await?;
                    let path = TablePath::new("db", "tbl");
                    let descriptor = TableDescriptor::builder()
                        .schema(build_table_info(path.clone(), 1, 1).schema.clone())
                        .partitioned_by(vec!["id"])
                        .distributed_by(Some(1), vec![])
                        .build()?;
                    let table_info = TableInfo::of(path.clone(), 1, 1, descriptor.clone(), 0, 0);
                    let response = MetadataResponse {
                        tablet_servers: vec![PbServerNode {
                            node_id: 1,
                            host: "127.0.0.1".to_string(),
                            port: i32::from(listener.local_addr()?.port()),
                            ..Default::default()
                        }],
                        table_metadata: vec![PbTableMetadata {
                            table_path: PbTablePath {
                                database_name: "db".into(),
                                table_name: "tbl".into(),
                            },
                            table_id: 1,
                            schema_id: 1,
                            table_json: serde_json::to_vec(&descriptor.serialize_json()?).unwrap(),
                            ..Default::default()
                        }],
                        partition_metadata: [10, 20]
                            .into_iter()
                            .map(|id| PbPartitionMetadata {
                                table_id: 1,
                                partition_name: id.to_string(),
                                partition_id: id,
                                bucket_count: Some(1),
                                bucket_metadata: vec![PbBucketMetadata {
                                    bucket_id: 0,
                                    leader_id: Some(1),
                                    ..Default::default()
                                }],
                            })
                            .collect(),
                        ..Default::default()
                    };
                    let metadata = Arc::new(Metadata::new_for_test(Arc::new(
                        Cluster::from_metadata_response(response.clone(), None)?,
                    )));
                    metadata.invalidate_physical_table_meta(&HashSet::from([
                        PhysicalTablePath::of_partitioned(
                            Arc::new(path.clone()),
                            Some("20".into()),
                        ),
                    ]));
                    let inner = Arc::new(LogScannerInner::new(
                        &table_info,
                        metadata.clone(),
                        Arc::new(RpcClient::new()),
                        &Config::default(),
                        None,
                        false,
                        None,
                        test_admin(&metadata),
                        test_token_manager(&metadata),
                    )?);
                    let fetcher = &inner.log_fetcher;
                    let busy = TableBucket::new_with_partition(1, Some(10), 0);
                    let missing = TableBucket::new_with_partition(1, Some(20), 0);
                    for bucket in [&busy, &missing] {
                        inner
                            .log_scanner_status
                            .assign_scan_bucket(bucket.clone(), 0);
                    }
                    assert!(fetcher.get_table_bucket_leader(&missing).is_none());
                    // Keep the busy leader's fetch in flight while metadata is delayed.
                    fetcher.nodes_with_pending_fetch_requests.lock().insert(1);
                    let data = build_records(&table_info, Arc::new(path))?;
                    let recovered_data = data.clone();
                    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                    let server = tokio::spawn(async move {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let request = read_scanner_rpc(&mut stream, ApiKey::ApiVersion).await;
                        let versions = ApiVersionsResponse {
                            api_versions: [ApiKey::MetaData, ApiKey::FetchLog]
                                .into_iter()
                                .map(|api| PbApiVersion {
                                    api_key: i32::from(i16::from(api)),
                                    min_version: 0,
                                    max_version: 0,
                                })
                                .collect(),
                            server_type: Some(ServerType::TabletServer.to_type_id()),
                        };
                        reply_scanner_rpc(&mut stream, &request, versions.clone(), false).await;
                        let request = read_scanner_rpc(&mut stream, ApiKey::MetaData).await;
                        let decoded = MetadataRequest::decode(&request[8..]).unwrap();
                        assert_eq!(decoded.partitions_id, vec![20]);
                        started_tx.send(()).unwrap();
                        if release_rx.await.is_err() {
                            return;
                        }
                        if fail_first {
                            reply_scanner_rpc(
                                &mut stream,
                                &request,
                                ErrorResponse {
                                    error_code: FlussError::AuthorizationException.code(),
                                    error_message: Some("temporary metadata failure".into()),
                                },
                                true,
                            )
                            .await;
                            let retry = read_scanner_rpc(&mut stream, ApiKey::MetaData).await;
                            reply_scanner_rpc(&mut stream, &retry, response, false).await;
                        } else {
                            reply_scanner_rpc(&mut stream, &request, response, false).await;
                        }
                        let (mut scanner_stream, _) = listener.accept().await.unwrap();
                        let handshake =
                            read_scanner_rpc(&mut scanner_stream, ApiKey::ApiVersion).await;
                        reply_scanner_rpc(&mut scanner_stream, &handshake, versions, false).await;
                        let request = read_scanner_rpc(&mut scanner_stream, ApiKey::FetchLog).await;
                        let decoded = FetchLogRequest::decode(&request[8..]).unwrap();
                        assert!(
                            decoded
                                .tables_req
                                .iter()
                                .flat_map(|t| &t.buckets_req)
                                .any(|b| b.partition_id == Some(20) && b.fetch_offset == 0)
                        );
                        reply_scanner_rpc(
                            &mut scanner_stream,
                            &request,
                            FetchLogResponse {
                                tables_resp: vec![PbFetchLogRespForTable {
                                    table_id: 1,
                                    buckets_resp: vec![PbFetchLogRespForBucket {
                                        partition_id: Some(20),
                                        bucket_id: 0,
                                        high_watermark: Some(1),
                                        records: Some(recovered_data),
                                        ..Default::default()
                                    }],
                                }],
                            },
                            false,
                        )
                        .await;
                    });
                    let poll_busy = |offset: i64| {
                        let mut bytes = data.clone();
                        bytes[..8].copy_from_slice(&offset.to_le_bytes());
                        fetcher.log_fetch_buffer.add(memory_fetch(
                            fetcher,
                            busy.clone(),
                            bytes,
                            offset,
                        ));
                        async {
                            if batch_mode {
                                let batches = RecordBatchLogScanner {
                                    inner: inner.clone(),
                                }
                                .poll(Duration::ZERO)
                                .now_or_never()
                                .expect("data poll must not await metadata")?;
                                assert!(batches.iter().any(|b| b.bucket() == &busy));
                            } else {
                                let records = LogScanner {
                                    inner: inner.clone(),
                                }
                                .poll(Duration::ZERO)
                                .now_or_never()
                                .expect("data poll must not await metadata")?;
                                assert!(!records.records(&busy).is_empty());
                            }
                            Ok::<_, Error>(())
                        }
                    };
                    poll_busy(0).await?;
                    assert!(
                        fetcher.metadata_refresh_task.lock().is_some(),
                        "missing leader must trigger background refresh"
                    );
                    started_rx.await.unwrap();
                    let task_id = fetcher.metadata_refresh_task.lock().as_ref().unwrap().id();
                    for offset in 1..5 {
                        poll_busy(offset).await?;
                        assert_eq!(
                            fetcher.metadata_refresh_task.lock().as_ref().unwrap().id(),
                            task_id
                        );
                        tokio::task::yield_now().await;
                    }
                    if drop_while_refreshing {
                        let refresh = fetcher
                            .metadata_refresh_task
                            .lock()
                            .as_ref()
                            .unwrap()
                            .abort_handle();
                        drop(inner);
                        // The server still withholds its response: completion must come from cancellation.
                        while !refresh.is_finished() {
                            tokio::task::yield_now().await;
                        }
                        drop(release_tx);
                        server.await.unwrap();
                        continue;
                    }
                    release_tx.send(()).unwrap();
                    let mut offset = 5;
                    // Every poll has busy-partition data; recovery cannot rely on an empty poll.
                    while fetcher.get_table_bucket_leader(&missing).is_none() {
                        poll_busy(offset).await?;
                        offset += 1;
                        tokio::task::yield_now().await;
                    }
                    fetcher.nodes_with_pending_fetch_requests.lock().remove(&1);
                    poll_busy(offset).await?;
                    server.await.unwrap();
                    fetcher
                        .log_fetch_buffer
                        .await_not_empty(Duration::from_secs(2))
                        .await?;
                    poll_busy(offset + 1).await?;
                    assert_eq!(
                        inner.log_scanner_status.get_bucket_offset(&missing),
                        Some(1)
                    );
                }
            }
            Ok::<_, Error>(())
        })
        .await
        .expect("background metadata recovery timed out")
    }

    #[tokio::test]
    async fn public_polls_pipeline_known_leaders_without_waiting_for_missing_metadata() -> Result<()>
    {
        for batch_mode in [false, true] {
            for missing_leader in [false, true] {
                let (inner, _, data) = scanner_fixture(true)?;
                let fetcher = &inner.log_fetcher;
                let status = &inner.log_scanner_status;
                let bucket = TableBucket::new(1, 0);
                status.assign_scan_bucket(bucket.clone(), 0);
                if missing_leader {
                    status.assign_scan_bucket(TableBucket::new(1, 99), 0);
                }

                fetcher
                    .log_fetch_buffer
                    .add(memory_fetch(fetcher, bucket.clone(), data, 0));
                // A ready result must not yield to metadata I/O before delivery.
                let offsets = poll_test_offsets(&inner, batch_mode)
                    .now_or_never()
                    .expect("poll must be ready")?;
                assert_eq!(offsets, vec![0]);
                assert_eq!(
                    fetcher.metadata_refresh_task.lock().is_some(),
                    missing_leader
                );
                assert_eq!(status.get_bucket_offset(&bucket), Some(1));
                assert!(
                    fetcher
                        .nodes_with_pending_fetch_requests
                        .lock()
                        .contains(&1),
                    "next request must be scheduled before returning data"
                );
                assert!(
                    fetcher.prepare_fetch_log_requests().is_empty(),
                    "do not duplicate an in-flight request"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn record_poll_returns_buffered_data_before_metadata_refresh_error() -> Result<()> {
        check_poll_metadata_error(false).await
    }

    async fn collect_test_offsets(
        fetcher: &LogFetcher,
        batch_mode: bool,
    ) -> Result<Vec<(TableBucket, i64)>> {
        if batch_mode {
            Ok(fetcher
                .collect_batches()
                .await?
                .batches
                .iter()
                .flat_map(|b| {
                    (b.base_offset()..b.base_offset() + b.batch().num_rows() as i64)
                        .map(|offset| (b.bucket().clone(), offset))
                })
                .collect())
        } else {
            Ok(fetcher
                .collect_fetches()
                .await?
                .into_records_by_buckets()
                .into_iter()
                .flat_map(|(bucket, records)| {
                    records
                        .into_iter()
                        .map(move |r| (bucket.clone(), r.offset()))
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn batch_poll_returns_buffered_data_before_metadata_refresh_error() -> Result<()> {
        let table_path = TablePath::new("db", "tbl");
        let table_info = build_table_info(table_path.clone(), 1, 1);
        // No servers or bootstrap address: refreshing metadata fails without network I/O.
        let metadata = Arc::new(Metadata::new_for_test(Default::default()));
        let rpc_client = Arc::new(RpcClient::new());
        let admin = Arc::new(crate::client::admin::FlussAdmin::new(
            rpc_client.clone(),
            metadata.clone(),
        ));
        let inner = Arc::new(LogScannerInner::new(
            &table_info,
            metadata.clone(),
            rpc_client,
            &Config::default(),
            None,
            false,
            None,
            admin,
            test_token_manager(&metadata),
        )?);
        let scanner = RecordBatchLogScanner { inner };
        let bucket = TableBucket::new(1, 0);
        scanner
            .inner
            .log_scanner_status
            .assign_scan_bucket(bucket.clone(), 0);
        let data = build_records(&table_info, Arc::new(table_path))?;
        let size = data.len();
        scanner
            .inner
            .log_fetcher
            .log_fetch_buffer
            .add(Box::new(DefaultCompletedFetch::new(
                bucket.clone(),
                LogRecordsBatches::new(data),
                size,
                test_resolver(&table_info),
                false,
                0,
                0,
            )));

        let batches = scanner.poll(Duration::ZERO).await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].bucket(), &bucket);
        assert_eq!(batches[0].base_offset(), 0);
        assert_eq!(batches[0].batch().num_rows(), 1);
        assert_eq!(
            scanner.inner.log_scanner_status.get_bucket_offset(&bucket),
            Some(1)
        );

        // The next poll has no buffered data, so it attempts metadata refresh.
        let error = scanner.poll(Duration::ZERO).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("No bootstrap servers configured")
        );
        assert_eq!(
            scanner.inner.log_scanner_status.get_bucket_offset(&bucket),
            Some(1)
        );
        scanner.unsubscribe(0).await?;
        assert!(scanner.poll(Duration::ZERO).await?.is_empty());
        Ok(())
    }

    async fn check_poll_metadata_error(batch_mode: bool) -> Result<()> {
        // Missing servers and bootstrap address make metadata refresh fail without I/O.
        let (inner, _, data) = scanner_fixture(false)?;
        let bucket = TableBucket::new(1, 0);
        inner
            .log_scanner_status
            .assign_scan_bucket(bucket.clone(), 0);
        inner.log_fetcher.log_fetch_buffer.add(memory_fetch(
            &inner.log_fetcher,
            bucket.clone(),
            data,
            0,
        ));
        assert_eq!(poll_test_offsets(&inner, batch_mode).await?, vec![0]);
        assert_eq!(inner.log_scanner_status.get_bucket_offset(&bucket), Some(1));
        let error = poll_test_offsets(&inner, batch_mode).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("No bootstrap servers configured")
        );
        assert_eq!(inner.log_scanner_status.get_bucket_offset(&bucket), Some(1));
        change_subscription(&inner, batch_mode, None, false).await?;
        assert!(poll_test_offsets(&inner, batch_mode).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn collect_batches_preserves_pending_fetch_errors() -> Result<()> {
        for (preceding_data, subscription_change) in [(false, 0), (true, 0), (true, 1), (true, 2)] {
            for same_bucket in [false, true] {
                for cancelled in [false, true] {
                    for batch_mode in [false, true] {
                        check_pending_fetch_error(
                            preceding_data,
                            same_bucket,
                            cancelled,
                            subscription_change,
                            batch_mode,
                        )
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn check_pending_fetch_error(
        preceding_data: bool,
        same_bucket: bool,
        cancelled: bool,
        subscription_change: u8,
        batch_mode: bool,
    ) -> Result<()> {
        let table_path = TablePath::new("db", "tbl");
        let table_info = build_table_info(table_path.clone(), 1, 2);
        let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 2)));
        let status = Arc::new(LogScannerStatus::new());
        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status.clone(),
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;
        let data_bucket = TableBucket::new(1, 0);
        let error_bucket = TableBucket::new(1, i32::from(!same_bucket));
        let error_offset = if same_bucket {
            i64::from(preceding_data)
        } else {
            5
        };
        status.assign_scan_bucket(error_bucket.clone(), error_offset);
        if preceding_data {
            status.assign_scan_bucket(data_bucket.clone(), 0);
            let data = build_records(&table_info, Arc::new(table_path))?;
            let size = data.len();
            fetcher
                .log_fetch_buffer
                .add(Box::new(DefaultCompletedFetch::new(
                    data_bucket.clone(),
                    LogRecordsBatches::new(data),
                    size,
                    test_resolver(&table_info),
                    false,
                    0,
                    0,
                )));
        }
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let download = RemoteLogDownloadFuture::new(receiver);
        let completed = Arc::new(tokio::sync::Notify::new());
        let notification = completed.clone();
        download.on_complete(move || notification.notify_one());
        fetcher
            .log_fetch_buffer
            .pend(Box::new(RemotePendingFetch::new(
                RemoteLogSegment {
                    segment_id: "failed-download".to_string(),
                    start_offset: 0,
                    end_offset: 10,
                    size_in_bytes: 0,
                    table_bucket: error_bucket.clone(),
                    max_timestamp: 0,
                },
                download,
                0,
                error_offset,
                10,
                test_resolver(&table_info),
            )));
        if cancelled {
            drop(sender);
        } else {
            assert!(
                sender
                    .send(Err(Error::UnexpectedError {
                        message: "download failed".to_string(),
                        source: None,
                    }))
                    .is_ok()
            );
        }
        completed.notified().await;
        fetcher.log_fetch_buffer.try_complete(&error_bucket);

        if preceding_data {
            assert_eq!(
                collect_test_offsets(&fetcher, batch_mode).await?,
                vec![(data_bucket.clone(), 0)]
            );
            assert_eq!(status.get_bucket_offset(&data_bucket), Some(1));
        }
        assert_eq!(status.get_bucket_offset(&error_bucket), Some(error_offset));
        // Subscription changes apply after an error has been deferred.
        if preceding_data && subscription_change == 1 {
            status.unassign_scan_buckets(std::slice::from_ref(&error_bucket));
        } else if preceding_data && subscription_change == 2 {
            status.update_offset(&error_bucket, error_offset + 1);
        } else {
            let error = collect_test_offsets(&fetcher, batch_mode)
                .await
                .unwrap_err();
            let expected = if cancelled {
                "future cancelled"
            } else {
                "download failed"
            };
            assert!(matches!(error, Error::IoUnexpectedError { message, .. }
            if message.contains(expected)));
            assert_eq!(status.get_bucket_offset(&error_bucket), Some(error_offset));
        }
        assert!(collect_test_offsets(&fetcher, batch_mode).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn collect_batches_preserves_data_across_schema_errors() -> Result<()> {
        for batch_mode in [false, true] {
            check_schema_errors(batch_mode).await?;
        }
        Ok(())
    }

    async fn check_schema_errors(batch_mode: bool) -> Result<()> {
        for same_fetch in [false, true] {
            let table_path = TablePath::new("db", "tbl");
            let table_info = build_table_info(table_path.clone(), 1, 1);
            let metadata = Arc::new(Metadata::new_for_test(Default::default()));
            let status = Arc::new(LogScannerStatus::new());
            let fetcher = filtering_fetcher(&table_info, &metadata, status.clone(), None)?;
            let bucket = TableBucket::new(1, 0);
            status.assign_scan_bucket(bucket.clone(), 0);
            let data = build_records(&table_info, Arc::new(table_path))?;
            let mut unknown_schema = data.clone();
            unknown_schema[..8].copy_from_slice(&1i64.to_le_bytes());
            let schema_id = table_info.get_schema_id() as i16 + 1;
            unknown_schema[SCHEMA_ID_OFFSET..SCHEMA_ID_OFFSET + 2]
                .copy_from_slice(&schema_id.to_le_bytes());
            update_crc(&mut unknown_schema);
            let add = |bytes: Vec<u8>, offset| {
                fetcher
                    .log_fetch_buffer
                    .add(Box::new(DefaultCompletedFetch::new(
                        bucket.clone(),
                        LogRecordsBatches::new(bytes.clone()),
                        bytes.len(),
                        fetcher.resolver.clone(),
                        false,
                        offset,
                        0,
                    )));
            };
            if same_fetch {
                add([data, unknown_schema].concat(), 0);
            } else {
                add(data, 0);
                add(unknown_schema, 1);
            }
            assert_eq!(
                collect_test_offsets(&fetcher, batch_mode).await?,
                vec![(bucket.clone(), 0)]
            );
            assert_eq!(status.get_bucket_offset(&bucket), Some(1));
            // Failed schema lookup must retain the unread batch and its offset.
            for _ in 0..2 {
                let error = collect_test_offsets(&fetcher, batch_mode)
                    .await
                    .unwrap_err();
                assert!(matches!(
                    error,
                    Error::RpcError {
                        source: crate::rpc::RpcError::ConnectionError(_),
                        ..
                    }
                ));
                assert_eq!(status.get_bucket_offset(&bucket), Some(1));
            }
            fetcher
                .resolver
                .register_schema(schema_id, table_info.get_schema())?;
            assert_eq!(
                collect_test_offsets(&fetcher, batch_mode).await?,
                vec![(bucket.clone(), 1)]
            );
            assert_eq!(status.get_bucket_offset(&bucket), Some(2));
            assert!(collect_test_offsets(&fetcher, batch_mode).await?.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn collect_batches_returns_data_before_initialization_error() -> Result<()> {
        for subscription_change in 0..3 {
            for batch_mode in [false, true] {
                check_batch_initialization_error(true, subscription_change, batch_mode).await?;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn collect_batches_propagates_empty_initialization_error() -> Result<()> {
        for batch_mode in [false, true] {
            check_batch_initialization_error(false, 0, batch_mode).await?;
        }
        Ok(())
    }

    async fn check_batch_initialization_error(
        preceding_data: bool,
        subscription_change: u8,
        batch_mode: bool,
    ) -> Result<()> {
        let table_path = TablePath::new("db", "tbl");
        let table_info = build_table_info(table_path.clone(), 1, 2);
        let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 2)));
        let status = Arc::new(LogScannerStatus::new());
        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status.clone(),
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;
        let data_bucket = TableBucket::new(1, 0);
        let error_bucket = TableBucket::new(1, 1);
        status.assign_scan_bucket(data_bucket.clone(), 0);
        status.assign_scan_bucket(error_bucket.clone(), 5);
        if preceding_data {
            let data = build_records(&table_info, Arc::new(table_path))?;
            let size = data.len();
            fetcher
                .log_fetch_buffer
                .add(Box::new(DefaultCompletedFetch::new(
                    data_bucket.clone(),
                    LogRecordsBatches::new(data),
                    size,
                    test_resolver(&table_info),
                    false,
                    0,
                    0,
                )));
        }
        let error_fetch = DefaultCompletedFetch::from_api_error(
            error_bucket.clone(),
            ApiError {
                code: FlussError::AuthorizationException.code(),
                message: "denied".to_string(),
            },
            LogFetcher::describe_fetch_error(
                FlussError::AuthorizationException,
                &error_bucket,
                5,
                "denied",
            ),
            5,
            test_resolver(&table_info),
        );
        assert!(!error_fetch.is_initialized());
        assert_eq!(error_fetch.size_in_bytes(), 0);
        fetcher.log_fetch_buffer.add(Box::new(error_fetch));

        if preceding_data {
            assert_eq!(
                collect_test_offsets(&fetcher, batch_mode).await?,
                vec![(data_bucket.clone(), 0)]
            );
            assert_eq!(status.get_bucket_offset(&data_bucket), Some(1));
        }
        assert_eq!(status.get_bucket_offset(&error_bucket), Some(5));
        match subscription_change {
            0 => {
                let error = collect_test_offsets(&fetcher, batch_mode)
                    .await
                    .unwrap_err();
                assert!(matches!(error, Error::FlussAPIError { api_error }
                if api_error.code == FlussError::AuthorizationException.code()
                    && api_error.message == "denied"));
                assert_eq!(status.get_bucket_offset(&error_bucket), Some(5));
            }
            1 => status.unassign_scan_buckets(std::slice::from_ref(&error_bucket)),
            2 => status.update_offset(&error_bucket, 6),
            _ => unreachable!(),
        }
        // Report the error once, or discard it if the subscription changed.
        assert!(collect_test_offsets(&fetcher, batch_mode).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn collectors_return_data_before_another_buckets_decode_error() -> Result<()> {
        // Same-bucket errors and subscription changes are covered by the public poll tests.
        for batch_mode in [false, true] {
            let table_path = TablePath::new("db", "tbl");
            let table_info = build_table_info(table_path.clone(), 1, 2);
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 2)));
            let status = Arc::new(LogScannerStatus::new());
            let fetcher = filtering_fetcher(&table_info, &metadata, status.clone(), None)?;
            let good_bucket = TableBucket::new(1, 0);
            let bad_bucket = TableBucket::new(1, 1);
            status.assign_scan_bucket(good_bucket.clone(), 0);
            status.assign_scan_bucket(bad_bucket.clone(), 5);
            let good = build_records(&table_info, Arc::new(table_path))?;
            let mut bad = good.clone();
            bad[..8].copy_from_slice(&5_i64.to_le_bytes());
            bad[RECORDS_OFFSET..].fill(0);
            update_crc(&mut bad);
            for (bucket, bytes, offset) in
                [(good_bucket.clone(), good, 0), (bad_bucket.clone(), bad, 5)]
            {
                fetcher
                    .log_fetch_buffer
                    .add(memory_fetch(&fetcher, bucket, bytes, offset));
            }
            assert_eq!(
                collect_test_offsets(&fetcher, batch_mode).await?,
                vec![(good_bucket.clone(), 0)]
            );
            let error = collect_test_offsets(&fetcher, batch_mode)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(&bad_bucket.to_string()), "{error}");
            assert!(error.contains("offset 5"), "{error}");
            assert!(error.contains("Invalid continuation marker"), "{error}");
            assert_eq!(status.get_bucket_offset(&good_bucket), Some(1));
            assert_eq!(status.get_bucket_offset(&bad_bucket), Some(5));
        }
        Ok(())
    }

    #[tokio::test]
    async fn collect_batches_preserves_partial_results_and_error_order() -> Result<()> {
        // Cover failures within one fetch and in the next fetch, including no preceding data.
        let cases = [false, true].into_iter().flat_map(|same_fetch| {
            [0, 1, 2, 99, 100, 101]
                .into_iter()
                .flat_map(move |count| (0..3).map(move |change| (same_fetch, count, change)))
        });
        for (same_fetch, good_batches, subscription_change) in cases {
            let table_path = TablePath::new("db", "tbl");
            let table_info = build_table_info(table_path.clone(), 1, 1);
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 1)));
            let status = Arc::new(LogScannerStatus::new());
            let fetcher = LogFetcher::new(
                table_info.clone(),
                Arc::new(RpcClient::new()),
                metadata.clone(),
                status.clone(),
                &Config::default(),
                None,
                false,
                None,
                test_scanner_metrics(&table_path),
                test_schema_getter(&table_info, &metadata),
                test_token_manager(&metadata),
            )?;
            let bucket = TableBucket::new(1, 0);
            status.assign_scan_bucket(bucket.clone(), 0);
            let data = build_records(&table_info, Arc::new(table_path))?;
            let make_fetch = |data: Vec<u8>, offset| {
                let mut fetch = DefaultCompletedFetch::new(
                    bucket.clone(),
                    LogRecordsBatches::new(data.clone()),
                    data.len(),
                    test_resolver(&table_info),
                    false,
                    offset,
                    0,
                );
                fetch.set_initialized(None);
                Box::new(fetch) as Box<dyn CompletedFetch>
            };
            let mut combined = Vec::new();
            for offset in 0..good_batches {
                let mut good = data.clone();
                good[..8].copy_from_slice(&(offset as i64).to_le_bytes());
                if same_fetch {
                    combined.extend(good);
                } else {
                    fetcher
                        .log_fetch_buffer
                        .add(make_fetch(good, offset as i64));
                    // Empty fetches must not change the partial results.
                    fetcher
                        .log_fetch_buffer
                        .add(make_fetch(Vec::new(), offset as i64 + 1));
                }
            }
            let mut corrupted = data.clone();
            corrupted[..8].copy_from_slice(&(good_batches as i64).to_le_bytes());
            corrupted[RECORDS_OFFSET..].fill(0);
            update_crc(&mut corrupted);
            if same_fetch {
                combined.extend(corrupted);
                fetcher.log_fetch_buffer.add(make_fetch(combined, 0));
            } else {
                fetcher
                    .log_fetch_buffer
                    .add(make_fetch(corrupted, good_batches as i64));
            }
            let first = fetcher.collect_batches().await;
            if good_batches == 0 {
                assert!(first.is_err());
            } else {
                let mut batches = first?.batches;
                assert_eq!(batches.len(), good_batches.min(100));
                assert_eq!(
                    status.get_bucket_offset(&bucket),
                    Some(batches.len() as i64)
                );
                if good_batches > 100 {
                    batches.extend(fetcher.collect_batches().await?.batches);
                }
                assert_eq!(batches.len(), good_batches);
                for (offset, batch) in batches.iter().enumerate() {
                    assert_eq!(batch.base_offset(), offset as i64);
                    assert_eq!(batch.batch().num_rows(), 1);
                }
            }
            assert_eq!(status.get_bucket_offset(&bucket), Some(good_batches as i64));
            match subscription_change {
                0 => {
                    for _ in 0..3 {
                        assert!(fetcher.collect_batches().await.is_err());
                        assert!(fetcher.fetchable_buckets().is_empty());
                        assert_eq!(status.get_bucket_offset(&bucket), Some(good_batches as i64));
                    }
                    status.update_offset(&bucket, good_batches as i64 + 1);
                }
                1 => status.unassign_scan_buckets(std::slice::from_ref(&bucket)),
                2 => status.update_offset(&bucket, good_batches as i64 + 1),
                _ => unreachable!(),
            }
            // Seeking/unsubscribing discards the deferred error from the old position.
            // A later fetch must succeed after explicitly moving past the failed position.
            let recovery_offset = good_batches as i64 + i64::from(subscription_change != 1);
            let mut recovery = data.clone();
            recovery[..8].copy_from_slice(&recovery_offset.to_le_bytes());
            fetcher
                .log_fetch_buffer
                .add(make_fetch(recovery, recovery_offset));
            let recovered = fetcher.collect_batches().await?.batches;
            if subscription_change == 1 {
                assert!(recovered.is_empty());
                assert_eq!(status.get_bucket_offset(&bucket), None);
            } else {
                assert_eq!(recovered.len(), 1);
                assert_eq!(recovered[0].base_offset(), recovery_offset);
                assert_eq!(status.get_bucket_offset(&bucket), Some(recovery_offset + 1));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn fetch_records_from_fetch_drains_unassigned_bucket() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status,
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;

        let bucket = TableBucket::new(1, 0);
        let data = build_records(&table_info, Arc::new(table_path))?;
        let log_records = LogRecordsBatches::new(data.clone());
        let resolver = test_resolver(&table_info);
        let mut completed: Box<dyn CompletedFetch> = Box::new(DefaultCompletedFetch::new(
            bucket,
            log_records,
            data.len(),
            resolver,
            false,
            0,
            0,
        ));

        let records = fetcher.fetch_records_from_fetch(&mut completed, 10)?;
        assert!(matches!(records, FetchResult::Data(records) if records.is_empty()));
        assert!(completed.is_consumed());
        Ok(())
    }

    #[tokio::test]
    async fn prepare_fetch_log_requests_skips_pending() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        status.assign_scan_bucket(TableBucket::new(1, 0), 0);
        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status,
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;

        fetcher.nodes_with_pending_fetch_requests.lock().insert(1);

        let requests = fetcher.prepare_fetch_log_requests();
        assert!(requests.is_empty());
        Ok(())
    }

    fn test_log_fetcher(
        table_info: &TableInfo,
        metadata: &Arc<Metadata>,
        status: Arc<LogScannerStatus>,
        config: &Config,
    ) -> Result<LogFetcher> {
        LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status,
            config,
            None,
            false,
            None,
            test_scanner_metrics(&table_info.table_path),
            test_schema_getter(table_info, metadata),
            test_token_manager(metadata),
        )
    }

    fn table1_fetch_response(buckets_resp: Vec<PbFetchLogRespForBucket>) -> FetchLogResponse {
        FetchLogResponse {
            tables_resp: vec![PbFetchLogRespForTable {
                table_id: 1,
                buckets_resp,
            }],
        }
    }

    #[test]
    fn fetch_request_groups_only_consecutive_buckets_of_each_table() {
        let projected = PbFetchLogReqForTable {
            table_id: 1,
            projection_pushdown_enabled: true,
            projected_fields: vec![1],
            ..Default::default()
        };
        let other = PbFetchLogReqForTable {
            table_id: 2,
            ..Default::default()
        };
        let mut request = FetchLogRequest::default();
        for (table, bucket_id) in [(&projected, 0), (&other, 0), (&other, 1), (&projected, 1)] {
            LogFetcher::append_bucket_request(
                &mut request,
                table,
                PbFetchLogReqForBucket {
                    bucket_id,
                    ..Default::default()
                },
            );
        }
        let groups: Vec<_> = request
            .tables_req
            .iter()
            .map(|t| {
                (
                    t.table_id,
                    t.projected_fields.clone(),
                    t.buckets_req
                        .iter()
                        .map(|b| b.bucket_id)
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        assert_eq!(
            groups,
            [
                (1, vec![1], vec![0]),
                (2, vec![], vec![0, 1]),
                (1, vec![1], vec![1]),
            ]
        );
    }

    #[tokio::test]
    async fn prepare_fetch_log_requests_preserves_rotation_per_leader() -> Result<()> {
        use crate::cluster::{BucketLocation, ServerNode};
        use crate::metadata::DataField;
        use crate::test_utils::build_table_info_with_columns;

        let path = TablePath::new("db", "events");
        let other_path = TablePath::new("db", "other");
        let table = build_table_info_with_columns(
            path.clone(),
            1,
            4,
            vec![
                DataField::new("id", DataTypes::int(), None),
                DataField::new("payload", DataTypes::variant(), None),
            ],
        );
        let other = build_table_info(other_path.clone(), 2, 1);
        let physical = Arc::new(PhysicalTablePath::of(Arc::new(path.clone())));
        let other_physical = Arc::new(PhysicalTablePath::of(Arc::new(other_path.clone())));
        let first = ServerNode::new(1, "127.0.0.1".into(), 9092, ServerType::TabletServer);
        let second = ServerNode::new(2, "127.0.0.1".into(), 9093, ServerType::TabletServer);
        let locations = [&first, &second, &first, &second]
            .into_iter()
            .enumerate()
            .map(|(id, leader)| {
                BucketLocation::new(
                    TableBucket::new(1, id as i32),
                    Some(leader.clone()),
                    physical.clone(),
                )
            })
            .collect();
        let metadata = Arc::new(Metadata::new_for_test(Arc::new(Cluster::new(
            None,
            HashMap::from([(1, first.clone()), (2, second)]),
            HashMap::from([
                (physical, locations),
                (
                    other_physical.clone(),
                    vec![BucketLocation::new(
                        TableBucket::new(2, 0),
                        Some(first),
                        other_physical,
                    )],
                ),
            ]),
            HashMap::from([(path.clone(), 1), (other_path.clone(), 2)]),
            HashMap::from([(path.clone(), table.clone()), (other_path, other)]),
            HashMap::new(),
            HashMap::from([
                (TableOrPartition::Table(1), 4),
                (TableOrPartition::Table(2), 1),
            ]),
        ))));
        let conn = FlussConnection::new_for_test(metadata.clone());
        let predicate = crate::predicate::col("id").gt(5i32);
        let filter = to_pb_predicate(&predicate, table.get_row_type())?;
        let scanner = TableScan::new(&conn, table.clone(), metadata)
            .project_fields(&[
                ScanProjection::variant_field("payload", "city"),
                ScanProjection::column("id"),
            ])?
            .filter(predicate)?
            .create_log_scanner()?;
        let status = &scanner.inner.log_scanner_status;
        status.assign_scan_bucket(TableBucket::new(2, 0), 0);
        for id in 0..4 {
            status.assign_scan_bucket(TableBucket::new(1, id), i64::from(id));
        }
        status.move_bucket_to_end(&TableBucket::new(1, 0));

        let requests = scanner.inner.log_fetcher.prepare_fetch_log_requests();
        assert_eq!(requests.len(), 2);
        for (leader, expected) in [(1, [2, 0]), (2, [1, 3])] {
            let tables = &requests[&leader].tables_req;
            assert_eq!(tables.len(), 1);
            let req = &tables[0];
            assert_eq!(req.table_id, 1);
            assert!(req.projection_pushdown_enabled);
            assert_eq!(req.projected_fields, [0, 1]);
            assert_eq!(req.variant_field_projections.len(), 1);
            assert_eq!(req.variant_field_projections[0].column_index, Some(1));
            assert_eq!(req.variant_field_projections[0].field_names, ["city"]);
            assert_eq!(req.filter_predicate.as_ref(), Some(&filter));
            assert_eq!(req.filter_schema_id, Some(table.get_schema_id()));
            assert_eq!(
                req.buckets_req
                    .iter()
                    .map(|b| (b.bucket_id, b.fetch_offset, b.routing_bucket_count))
                    .collect::<Vec<_>>(),
                expected.map(|id| (id, i64::from(id), Some(4)))
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn handle_fetch_response_rotates_filtered_empty_range_in_both_modes() -> Result<()> {
        let table_path = TablePath::new("db", "filtered_rotation");
        let table_info = build_table_info(table_path.clone(), 1, 2);
        let (b0, b1) = (TableBucket::new(1, 0), TableBucket::new(1, 1));

        for batch_mode in [false, true] {
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 2)));
            let status = Arc::new(LogScannerStatus::new());
            status.assign_scan_bucket(b0.clone(), 2);
            status.assign_scan_bucket(b1.clone(), 0);
            let fetcher = filtering_fetcher(
                &table_info,
                &metadata,
                status.clone(),
                Some(crate::predicate::col("id").gt(5i32)),
            )?;

            for (end_offset, expected_buckets) in [(2, [0, 1]), (11, [1, 0])] {
                LogFetcher::handle_fetch_response(
                    filtered_response(Some(end_offset), Some(end_offset)),
                    test_response_context(&fetcher, &metadata),
                )
                .await;
                if batch_mode {
                    assert!(fetcher.collect_batches().await?.batches.is_empty());
                } else {
                    assert_eq!(fetcher.collect_fetches().await?.count(), 0);
                }
                assert_eq!(status.get_bucket_offset(&b0), Some(end_offset));
                let buckets: Vec<_> = fetcher.prepare_fetch_log_requests()[&1].tables_req[0]
                    .buckets_req
                    .iter()
                    .map(|b| b.bucket_id)
                    .collect();
                assert_eq!(
                    buckets, expected_buckets,
                    "batch_mode={batch_mode} end_offset={end_offset}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn assign_scan_buckets_uses_deterministic_order() {
        let status = LogScannerStatus::new();
        status.assign_scan_buckets(HashMap::from([
            (TableBucket::new_with_partition(1, Some(20), 0), 0),
            (TableBucket::new_with_partition(1, Some(10), 1), 0),
            (TableBucket::new_with_partition(1, Some(10), 0), 0),
            (TableBucket::new(1, 1), 0),
            (TableBucket::new(1, 0), 0),
        ]));
        let order = || -> Vec<_> {
            status
                .fetchable_buckets(|_| true)
                .into_iter()
                .map(|tb| (tb.partition_id(), tb.bucket_id()))
                .collect()
        };
        assert_eq!(
            order(),
            [
                (None, 0),
                (None, 1),
                (Some(10), 0),
                (Some(10), 1),
                (Some(20), 0)
            ]
        );

        let bucket0 = TableBucket::new(1, 0);
        status.move_bucket_to_end(&bucket0);
        status.assign_scan_buckets(HashMap::from([
            (bucket0.clone(), 42),
            (TableBucket::new(1, 2), 7),
        ]));
        assert_eq!(
            order(),
            [
                (None, 1),
                (Some(10), 0),
                (Some(10), 1),
                (Some(20), 0),
                (None, 0),
                (None, 2),
            ]
        );
        assert_eq!(status.get_bucket_offset(&bucket0), Some(42));
        assert_eq!(status.get_bucket_offset(&TableBucket::new(1, 2)), Some(7));
    }

    #[tokio::test]
    async fn partial_fetch_rotates_only_after_consumed_in_both_modes() -> Result<()> {
        let table_path = TablePath::new("db", "partial_poll_rotation");
        let table_info = build_table_info(table_path.clone(), 1, 2);
        let (b0, b1) = (TableBucket::new(1, 0), TableBucket::new(1, 1));
        let setup = |max_poll_records| -> Result<_> {
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&table_path, 1, 2)));
            let status = Arc::new(LogScannerStatus::new());
            status.assign_scan_bucket(b0.clone(), 0);
            status.assign_scan_bucket(b1.clone(), 0);
            let config = Config {
                scanner_log_max_poll_records: max_poll_records,
                ..Config::default()
            };
            let fetcher = test_log_fetcher(&table_info, &metadata, status.clone(), &config)?;
            Ok((metadata, status, fetcher))
        };

        let (metadata, status, fetcher) = setup(2)?;
        let batch = build_records_with_rows(&table_info, Arc::new(table_path.clone()), 4)?;
        let response = table1_fetch_response(vec![
            PbFetchLogRespForBucket {
                bucket_id: 0,
                high_watermark: Some(4),
                log_start_offset: Some(0),
                records: Some(batch),
                ..Default::default()
            },
            PbFetchLogRespForBucket {
                bucket_id: 1,
                high_watermark: Some(4),
                log_start_offset: Some(0),
                records: Some(Vec::new()),
                ..Default::default()
            },
        ]);
        LogFetcher::handle_fetch_response(response, test_response_context(&fetcher, &metadata))
            .await;
        assert_eq!(
            fetcher.log_fetch_buffer.buffered_buckets(),
            std::slice::from_ref(&b0)
        );

        assert_eq!(fetcher.collect_fetches().await?.count(), 2);
        assert_eq!(status.get_bucket_offset(&b0), Some(2));
        assert_eq!(fetcher.fetchable_buckets(), std::slice::from_ref(&b1));
        assert_eq!(status.fetchable_buckets(|_| true), [b0.clone(), b1.clone()]);
        assert_eq!(fetcher.collect_fetches().await?.count(), 2);
        assert_eq!(status.get_bucket_offset(&b0), Some(4));
        assert_eq!(fetcher.collect_fetches().await?.count(), 0);
        assert_eq!(fetcher.fetchable_buckets(), [b1.clone(), b0.clone()]);

        let (_, status, fetcher) = setup(Config::default().scanner_log_max_poll_records)?;
        let mut two_batches = build_records_with_rows(&table_info, Arc::new(table_path), 2)?;
        let mut batch2 = two_batches.clone();
        batch2[..8].copy_from_slice(&2i64.to_le_bytes());
        two_batches.extend_from_slice(&batch2);

        let mut completed = memory_fetch(&fetcher, b0.clone(), two_batches, 0);
        assert!(fetcher.initialize_fetch(completed.as_mut())?);
        for expected_offset in [2, 4] {
            let res = fetcher.fetch_batches_from_fetch(&mut completed, 1)?;
            assert!(matches!(res, FetchResult::Data(ref batches) if batches.len() == 1));
            assert!(!completed.is_consumed());
            assert_eq!(status.get_bucket_offset(&b0), Some(expected_offset));
            assert_eq!(status.fetchable_buckets(|_| true), [b0.clone(), b1.clone()]);
        }
        let res = fetcher.fetch_batches_from_fetch(&mut completed, 1)?;
        assert!(matches!(res, FetchResult::Data(ref batches) if batches.is_empty()));
        assert!(completed.is_consumed());
        assert_eq!(status.get_bucket_offset(&b0), Some(4));
        assert_eq!(status.fetchable_buckets(|_| true), [b1, b0]);
        Ok(())
    }

    #[tokio::test]
    async fn header_only_batches_rotate_when_eof_is_reached_on_the_next_read() -> Result<()> {
        use crate::record::{
            ATTRIBUTES_OFFSET, BASE_OFFSET_LENGTH, LENGTH_LENGTH, LENGTH_OFFSET, LOG_OVERHEAD,
            RECORDS_COUNT_OFFSET,
        };

        let path = TablePath::new("db", "header_only_rotation");
        let table = build_table_info(path.clone(), 1, 2);
        let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&path, 1, 2)));
        let status = Arc::new(LogScannerStatus::new());
        let (b0, b1) = (TableBucket::new(1, 0), TableBucket::new(1, 1));
        status.assign_scan_bucket(b0.clone(), 0);
        status.assign_scan_bucket(b1.clone(), 0);
        let fetcher = test_log_fetcher(&table, &metadata, status, &Config::default())?;

        let mut header = build_records(&table, Arc::new(path))?;
        header.truncate(RECORDS_OFFSET);
        header[ATTRIBUTES_OFFSET] = 0;
        header[RECORDS_COUNT_OFFSET..].fill(0);
        header[LENGTH_OFFSET..LENGTH_OFFSET + LENGTH_LENGTH]
            .copy_from_slice(&((RECORDS_OFFSET - LOG_OVERHEAD) as i32).to_le_bytes());
        update_crc(&mut header);
        let end_offset = LogFetcher::MAX_BATCHES_PER_POLL as i64;
        let mut bytes = Vec::new();
        for offset in 0..end_offset {
            header[..BASE_OFFSET_LENGTH].copy_from_slice(&offset.to_le_bytes());
            bytes.extend_from_slice(&header);
        }
        fetcher
            .log_fetch_buffer
            .add(memory_fetch(&fetcher, b0.clone(), bytes, 0));

        let poll = fetcher.collect_batches().await?;
        assert!(poll.batches.is_empty());
        assert_eq!(poll.consumed_up_to_offsets[&b0], end_offset);
        assert_eq!(fetcher.fetchable_buckets(), [b1, b0]);
        Ok(())
    }

    async fn accept_fetch_connection(listener: &TcpListener) -> Result<tokio::net::TcpStream> {
        let (mut stream, _) = listener.accept().await?;
        let handshake = read_scanner_rpc(&mut stream, ApiKey::ApiVersion).await;
        let versions = ApiVersionsResponse {
            api_versions: vec![PbApiVersion {
                api_key: i32::from(i16::from(ApiKey::FetchLog)),
                min_version: 0,
                max_version: 0,
            }],
            server_type: Some(ServerType::TabletServer.to_type_id()),
        };
        reply_scanner_rpc(&mut stream, &handshake, versions, false).await;
        Ok(stream)
    }

    #[tokio::test]
    async fn poll_retries_when_the_second_collect_drains_a_retriable_error() -> Result<()> {
        for batch_mode in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let path = TablePath::new("db", "retry");
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc_with_port(
                &path,
                1,
                2,
                listener.local_addr()?.port().into(),
            )));
            let conn = FlussConnection::new_for_test(metadata.clone());
            let inner = TableScan::new(&conn, build_table_info(path, 1, 2), metadata)
                .create_log_scanner()?
                .inner;
            let fetcher = &inner.log_fetcher;
            let status = &inner.log_scanner_status;
            status.assign_scan_bucket(TableBucket::new(1, 0), 0);
            status.assign_scan_bucket(TableBucket::new(1, 1), 0);

            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            let progress = inner.arm_poll_progress_wait(deadline);
            fetcher.send_fetches_without_metadata_refresh();
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut stream = accept_fetch_connection(&listener).await?;
                let request = read_scanner_rpc(&mut stream, ApiKey::FetchLog).await;
                let response = table1_fetch_response(vec![
                    PbFetchLogRespForBucket {
                        bucket_id: 0,
                        error_code: Some(FlussError::LogStorageException.code()),
                        ..Default::default()
                    },
                    PbFetchLogRespForBucket {
                        bucket_id: 1,
                        records: Some(Vec::new()),
                        ..Default::default()
                    },
                ]);
                reply_scanner_rpc(&mut stream, &request, response, false).await;
                let mut tasks = std::mem::take(&mut *fetcher.fetch_tasks.lock());
                tasks.join_next().await.unwrap().unwrap();
                Ok::<_, Error>(())
            })
            .await
            .expect("fetch did not finish")?;

            if batch_mode {
                assert!(fetcher.collect_batches().await?.is_empty());
            } else {
                assert!(fetcher.collect_fetches().await?.is_empty());
            }
            let requests = fetcher.prepare_fetch_log_requests();
            let buckets = &requests[&1].tables_req[0].buckets_req;
            assert_eq!(
                buckets
                    .iter()
                    .map(|b| (b.bucket_id, b.fetch_offset))
                    .collect::<Vec<_>>(),
                [(1, 0), (0, 0)]
            );
            let ready = progress
                .now_or_never()
                .expect("poll must be ready to retry")?;
            assert!(ready);
            let next_round = inner.arm_poll_progress_wait(deadline);
            assert!(next_round.now_or_never().is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn poll_rotates_buckets_under_tight_fetch_max_bytes_in_both_modes() -> Result<()> {
        let path = TablePath::new("db", "poll_fairness");
        let table = build_table_info(path.clone(), 1, 3);
        let batch = build_records_with_rows(&table, Arc::new(path.clone()), 2)?;
        let config = Config {
            scanner_log_fetch_max_bytes: 1,
            scanner_log_fetch_max_bytes_for_bucket: 1,
            ..Config::default()
        };

        for batch_mode in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc_with_port(
                &path,
                1,
                3,
                listener.local_addr()?.port().into(),
            )));
            let inner = Arc::new(LogScannerInner::new(
                &table,
                metadata.clone(),
                Arc::new(RpcClient::new()),
                &config,
                None,
                false,
                None,
                test_admin(&metadata),
                test_token_manager(&metadata),
            )?);
            let status = &inner.log_scanner_status;
            for id in 0..3 {
                status.assign_scan_bucket(TableBucket::new(1, id), 0);
            }

            let server = async {
                let mut stream = accept_fetch_connection(&listener).await?;

                for (round, order) in [
                    [(0, 0), (1, 0), (2, 0)],
                    [(0, 0), (1, 0), (2, 0)],
                    [(0, 0), (2, 0), (1, 2)],
                    [(0, 0), (1, 2), (2, 2)],
                    [(0, 0), (2, 2), (1, 4)],
                ]
                .into_iter()
                .enumerate()
                {
                    let request = read_scanner_rpc(&mut stream, ApiKey::FetchLog).await;
                    let fetch = FetchLogRequest::decode(&request[8..]).unwrap();
                    assert_eq!(fetch.max_bytes, 1);
                    let buckets = &fetch.tables_req[0].buckets_req;
                    assert!(buckets.iter().all(|b| b.max_fetch_bytes == 1));
                    assert_eq!(
                        buckets
                            .iter()
                            .map(|b| (b.bucket_id, b.fetch_offset))
                            .collect::<Vec<_>>(),
                        order,
                        "round={round}, batch_mode={batch_mode}"
                    );
                    let mut remaining = fetch.max_bytes;
                    let buckets_resp = buckets
                        .iter()
                        .map(|b| {
                            let mut records = Vec::new();
                            if round > 0 && b.bucket_id != 0 && remaining > 0 {
                                records = batch.clone();
                                records[..8].copy_from_slice(&b.fetch_offset.to_le_bytes());
                                remaining -= records.len() as i32;
                            }
                            PbFetchLogRespForBucket {
                                bucket_id: b.bucket_id,
                                records: Some(records),
                                ..Default::default()
                            }
                        })
                        .collect();
                    reply_scanner_rpc(
                        &mut stream,
                        &request,
                        table1_fetch_response(buckets_resp),
                        false,
                    )
                    .await;
                }
                Ok::<_, Error>(())
            };

            let scan = async {
                let timeout = Duration::from_secs(5);
                for id in [1, 2, 1, 2] {
                    let bucket = TableBucket::new(1, id);
                    if batch_mode {
                        let polled = inner.poll_batches(timeout).await?;
                        assert_eq!(polled.batches.len(), 1, "batch_mode={batch_mode}");
                        assert_eq!(polled.batches[0].bucket(), &bucket);
                        assert_eq!(polled.batches[0].batch().num_rows(), 2);
                    } else {
                        let polled = inner.poll_records(timeout).await?;
                        assert_eq!(polled.count(), 2, "batch_mode={batch_mode}");
                        assert_eq!(polled.records(&bucket).len(), 2);
                    }
                }
                Ok::<_, Error>(())
            };
            tokio::try_join!(server, scan)?;
            for (id, offset) in [(0, 0), (1, 4), (2, 4)] {
                assert_eq!(
                    status.get_bucket_offset(&TableBucket::new(1, id)),
                    Some(offset)
                );
            }
        }
        Ok(())
    }

    fn fetcher_for_port(port: u16, rpc_client: Arc<RpcClient>) -> Result<LogFetcher> {
        let table_path = TablePath::new("db", "tbl");
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc_with_port(&table_path, 1, 1, port.into());
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        status.assign_scan_bucket(TableBucket::new(1, 0), 0);
        // Only the fetcher owns this manager, so dropping the fetcher also stops the token refresh.
        let token_manager = Arc::new(SecurityTokenManager::new(
            rpc_client.clone(),
            metadata.clone(),
        ));
        token_manager.start();
        LogFetcher::new(
            table_info.clone(),
            rpc_client,
            metadata.clone(),
            status,
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            token_manager,
        )
    }

    enum ServerEvent {
        Request(ApiKey),
        Closed,
    }

    #[tokio::test]
    async fn dropping_the_fetcher_releases_the_client_of_unanswered_requests() -> Result<()> {
        // A tablet server that keeps its connections open and answers only the handshake.
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let (event_tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let event_tx = event_tx.clone();
                tokio::spawn(async move {
                    while let Some((api, request)) = read_any_rpc(&mut stream).await {
                        let _ = event_tx.send(ServerEvent::Request(api));
                        if api == ApiKey::ApiVersion {
                            let versions = ApiVersionsResponse {
                                api_versions: [
                                    ApiKey::FetchLog,
                                    ApiKey::GetFileSystemSecurityToken,
                                ]
                                .into_iter()
                                .map(|api| PbApiVersion {
                                    api_key: i32::from(i16::from(api)),
                                    min_version: 0,
                                    max_version: 0,
                                })
                                .collect(),
                                server_type: Some(ServerType::TabletServer.to_type_id()),
                            };
                            reply_scanner_rpc(&mut stream, &request, versions, false).await;
                        }
                    }
                    let _ = event_tx.send(ServerEvent::Closed);
                });
            }
        });
        let mut next_event = async || {
            tokio::time::timeout(Duration::from_secs(10), events.recv())
                .await
                .ok()
                .flatten()
        };

        let rpc_client = Arc::new(RpcClient::new());
        let client_ref = Arc::downgrade(&rpc_client);
        let fetcher = fetcher_for_port(port, rpc_client)?;
        let buffer_ref = Arc::downgrade(&fetcher.log_fetch_buffer);
        let downloader_ref = Arc::downgrade(&fetcher.remote_log_downloader);
        fetcher.send_fetches_without_metadata_refresh();
        // Both the fetch and the token refresh wait for an answer before the fetcher is dropped.
        let (mut connections, mut unanswered) = (0, Vec::new());
        while !(unanswered.contains(&ApiKey::FetchLog)
            && unanswered.contains(&ApiKey::GetFileSystemSecurityToken))
        {
            match next_event()
                .await
                .expect("the requests must reach the server")
            {
                ServerEvent::Request(ApiKey::ApiVersion) => connections += 1,
                ServerEvent::Request(api) => unanswered.push(api),
                // The fetch and the token refresh may both connect, and the one that loses the
                // race to cache its connection closes it.
                ServerEvent::Closed => connections -= 1,
            }
        }

        drop(fetcher);
        // The connections close only once nothing holds the client any more.
        while connections > 0 {
            match next_event()
                .await
                .expect("the dropped fetcher must close its connections")
            {
                ServerEvent::Closed => connections -= 1,
                ServerEvent::Request(api) => panic!("unexpected {api:?} after the drop"),
            }
        }
        assert!(client_ref.upgrade().is_none());
        assert!(buffer_ref.upgrade().is_none());
        assert!(downloader_ref.upgrade().is_none());
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn sending_fetches_reaps_finished_fetch_tasks() -> Result<()> {
        // Nothing listens on the port, so the fetch fails and its task ends.
        let port = TcpListener::bind("127.0.0.1:0").await?.local_addr()?.port();
        let fetcher = fetcher_for_port(port, Arc::new(RpcClient::new()))?;
        fetcher.send_fetches_without_metadata_refresh();
        assert_eq!(fetcher.fetch_tasks.lock().len(), 1);

        // The failure drops the cached leader, so later rounds send nothing and only reap.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                fetcher.send_fetches_without_metadata_refresh();
                if fetcher.fetch_tasks.lock().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the finished fetch task must be reaped");
        Ok(())
    }

    /// Builds the fetcher used by the filter tests, encoding `predicate` the way
    /// `TableScan::filter` does.
    fn filtering_fetcher(
        table_info: &TableInfo,
        metadata: &Arc<Metadata>,
        status: Arc<LogScannerStatus>,
        predicate: Option<Predicate>,
    ) -> Result<LogFetcher> {
        let filter = predicate
            .map(|p| to_pb_predicate(&p, table_info.get_row_type()))
            .transpose()?;
        LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status,
            &Config::default(),
            None,
            false,
            filter,
            test_scanner_metrics(&table_info.table_path),
            test_schema_getter(table_info, metadata),
            test_token_manager(metadata),
        )
    }

    #[tokio::test]
    async fn prepare_fetch_log_requests_carries_the_filter() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        status.assign_scan_bucket(TableBucket::new(1, 0), 0);
        let fetcher = filtering_fetcher(
            &table_info,
            &metadata,
            status,
            Some(crate::predicate::col("id").gt(5i32)),
        )?;

        let requests = fetcher.prepare_fetch_log_requests();
        let table_req = &requests.get(&1).expect("request for leader").tables_req[0];
        let predicate = table_req
            .filter_predicate
            .as_ref()
            .expect("filter predicate");
        assert_eq!(predicate.r#type, 0);
        assert_eq!(predicate.leaf.as_ref().expect("leaf").field_id, 0);
        // Both fields must travel together, and the id pins the field ids.
        assert_eq!(table_req.filter_schema_id, Some(table_info.get_schema_id()));
        Ok(())
    }

    #[tokio::test]
    async fn prepare_fetch_log_requests_omits_an_absent_filter() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        status.assign_scan_bucket(TableBucket::new(1, 0), 0);
        let fetcher = filtering_fetcher(&table_info, &metadata, status, None)?;

        let requests = fetcher.prepare_fetch_log_requests();
        let table_req = &requests.get(&1).expect("request for leader").tables_req[0];
        assert!(table_req.filter_predicate.is_none());
        assert!(table_req.filter_schema_id.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn unresolvable_filter_column_is_rejected() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let result = filtering_fetcher(
            &table_info,
            &metadata,
            Arc::new(LogScannerStatus::new()),
            Some(crate::predicate::col("nope").gt(5i32)),
        );
        assert!(matches!(result.err(), Some(Error::IllegalArgument { .. })));
    }

    #[tokio::test]
    async fn late_filtered_response_does_not_advance_a_new_assignment() -> Result<()> {
        let (inner, _, _) = scanner_fixture(false)?;
        let bucket = TableBucket::new(1, 0);
        inner.assign_buckets_at_offsets(HashMap::from([(bucket.clone(), 8)]));
        let old = test_response_context(&inner.log_fetcher, &inner.metadata);
        inner.assign_buckets_at_offsets(HashMap::from([(bucket.clone(), 2)]));
        LogFetcher::handle_fetch_response(filtered_response(Some(11), Some(11)), old).await;
        assert!(inner.log_fetcher.log_fetch_buffer.is_empty());
        assert_eq!(inner.log_scanner_status.get_bucket_offset(&bucket), Some(2));
        Ok(())
    }

    /// Without this the bucket offset never advances and the scanner re-requests
    /// the same range forever whenever a filter prunes a whole fetch.
    #[tokio::test]
    async fn handle_fetch_response_advances_past_a_fully_filtered_range() -> Result<()> {
        let bucket = TableBucket::new(1, 0);
        for batch_mode in [false, true] {
            // Without bootstrap servers an unnecessary metadata fetch fails deterministically.
            let (mut inner, _, _) = scanner_fixture(false)?;
            let group = Arc::new(ConsumerGroup::new(
                ConsumerGroupOptions::new("filtered"),
                inner.log_fetcher.conns.clone(),
                inner.metadata.clone(),
            ));
            Arc::get_mut(&mut inner).unwrap().consumer_group = Some(group.clone());
            inner
                .log_scanner_status
                .assign_scan_bucket(bucket.clone(), 2);
            LogFetcher::handle_fetch_response(
                filtered_response(Some(11), Some(11)),
                test_response_context(&inner.log_fetcher, &inner.metadata),
            )
            .await;
            if batch_mode {
                let polled = inner.poll_batches(Duration::ZERO).await?;
                assert!(polled.batches.is_empty());
                assert_eq!(polled.consumed_up_to_offsets.get(&bucket), Some(&11));
            } else {
                let polled = inner.poll_records(Duration::ZERO).await?;
                assert_eq!(polled.count(), 0);
                assert_eq!(polled.consumed_up_to_offset(&bucket), Some(11));
            }
            assert_eq!(
                inner.log_scanner_status.get_bucket_offset(&bucket),
                Some(11)
            );
            assert_eq!(group.delivered.lock()[&bucket].offset, 11);
            inner.unsubscribe(0).await?;
            assert!(!group.delivered.lock().contains_key(&bucket));
        }
        Ok(())
    }

    #[tokio::test]
    async fn periodic_poll_enqueues_only_when_due_without_waiting_for_ack() -> Result<()> {
        use crate::client::consumer_offsets::tests::{CommitPeer, Reply};
        let (ack, wait) = tokio::sync::oneshot::channel();
        let (received, arrived) = tokio::sync::oneshot::channel();
        let peer = CommitPeer::start([Reply::AckAfter {
            received,
            release: wait,
        }])
        .await;
        let (mut inner, _, data) = scanner_fixture(true)?;
        let scanner = Arc::get_mut(&mut inner).unwrap();
        let bucket = TableBucket::new(1, 0);
        let group = peer.group.clone();
        scanner.consumer_group = Some(group.clone());
        tokio::time::pause();
        scanner.auto_commit = consumer_group::AutoCommit::from_options(&ConsumerGroupOptions {
            auto_commit_interval: Duration::from_millis(50),
            ..ConsumerGroupOptions::new("test")
        });
        scanner.assign_buckets_at_offsets(HashMap::from([(bucket.clone(), 0)]));
        tokio::time::advance(Duration::from_millis(49)).await;
        inner.poll_records(Duration::ZERO).await?;
        assert!(group.await_pending_commits().now_or_never().is_some());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(
            group.await_pending_commits().now_or_never().is_some(),
            "elapsed time alone committed"
        );
        inner
            .log_fetcher
            .log_fetch_buffer
            .add(memory_fetch(&inner.log_fetcher, bucket, data, 0));
        let rows = inner
            .poll_records(Duration::ZERO)
            .now_or_never()
            .expect("poll waited for ACK")?;
        assert!(rows.count() > 0);
        assert!(
            group.await_pending_commits().now_or_never().is_none(),
            "no admitted commit"
        );
        // Resume real time for the TCP round trip; the clock boundary above is deterministic.
        tokio::time::resume();
        arrived.await.unwrap();
        ack.send(()).unwrap();
        group.await_pending_commits().await?;
        assert_eq!(*peer.received.lock(), [0]);
        Ok(())
    }

    #[tokio::test]
    async fn close_commits_only_when_enabled_and_due() -> Result<()> {
        use crate::client::consumer_offsets::tests::CommitPeer;
        for (enabled, elapsed, expected) in
            [(false, 50, false), (true, 49, false), (true, 50, true)]
        {
            let peer = CommitPeer::start([]).await;
            let (mut inner, _, _) = scanner_fixture(true)?;
            let scanner = Arc::get_mut(&mut inner).unwrap();
            scanner.consumer_group = Some(peer.group.clone());
            tokio::time::pause();
            scanner.auto_commit = consumer_group::AutoCommit::from_options(&ConsumerGroupOptions {
                auto_commit_enabled: enabled,
                auto_commit_interval: Duration::from_millis(50),
                ..ConsumerGroupOptions::new("test")
            });
            scanner.assign_buckets_at_offsets(HashMap::from([(TableBucket::new(1, 0), 7)]));
            tokio::time::advance(Duration::from_millis(elapsed)).await;
            if !enabled {
                inner.poll_records(Duration::ZERO).await?;
            }
            let mut closing = Box::pin(LogScanner { inner }.close());
            let immediate = closing.as_mut().now_or_never();
            assert_eq!(immediate.is_none(), expected);
            tokio::time::resume();
            if let Some(result) = immediate {
                result?;
            } else {
                closing.await?;
            }
            assert_eq!(
                *peer.received.lock(),
                if expected { vec![7] } else { vec![] }
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn handle_fetch_response_ignores_a_filtered_range_behind_the_fetch_offset() -> Result<()>
    {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        let bucket = TableBucket::new(1, 0);
        status.assign_scan_bucket(bucket.clone(), 5);
        let fetcher = filtering_fetcher(
            &table_info,
            &metadata,
            status.clone(),
            Some(crate::predicate::col("id").gt(5i32)),
        )?;

        LogFetcher::handle_fetch_response(
            filtered_response(Some(3), None),
            test_response_context(&fetcher, &metadata),
        )
        .await;

        let fetched = fetcher.collect_fetches().await?;
        assert!(fetched.is_empty());
        assert_eq!(status.get_bucket_offset(&bucket), Some(5));
        Ok(())
    }

    /// The server reports a filtered range alongside records when it prunes only
    /// the tail of what it scanned, so the offset must clear the whole range.
    #[tokio::test]
    async fn handle_fetch_response_skips_a_pruned_tail_after_its_records() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        let bucket = TableBucket::new(1, 0);
        status.assign_scan_bucket(bucket.clone(), 0);
        let fetcher = filtering_fetcher(
            &table_info,
            &metadata,
            status.clone(),
            Some(crate::predicate::col("id").gt(5i32)),
        )?;

        let mut response = filtered_response(Some(8), Some(9));
        response.tables_resp[0].buckets_resp[0].records =
            Some(build_records(&table_info, Arc::new(table_path))?);
        LogFetcher::handle_fetch_response(response, test_response_context(&fetcher, &metadata))
            .await;

        let fetched = fetcher.collect_fetches().await?;
        assert_eq!(
            fetched
                .records_by_buckets()
                .get(&bucket)
                .expect("records")
                .len(),
            1
        );
        // The single record ends at offset 1, but the server scanned through 8.
        assert_eq!(status.get_bucket_offset(&bucket), Some(8));
        Ok(())
    }

    /// A response for bucket 0 of table 1 that carries no records, standing in
    /// for a fetch whose batches the server pruned entirely.
    fn filtered_response(
        filtered_end_offset: Option<i64>,
        high_watermark: Option<i64>,
    ) -> FetchLogResponse {
        FetchLogResponse {
            tables_resp: vec![PbFetchLogRespForTable {
                table_id: 1,
                buckets_resp: vec![PbFetchLogRespForBucket {
                    partition_id: None,
                    bucket_id: 0,
                    error_code: None,
                    error_message: None,
                    high_watermark,
                    log_start_offset: None,
                    remote_log_fetch_info: None,
                    records: None,
                    filtered_end_offset,
                    min_retain_offset: None,
                    all_index_acked_offset: None,
                    sync_index_watermark: None,
                }],
            }],
        }
    }

    fn test_response_context(
        fetcher: &LogFetcher,
        metadata: &Arc<Metadata>,
    ) -> FetchResponseContext {
        FetchResponseContext {
            assignment_version: *fetcher.log_scanner_status.assignment_version.read(),
            metadata: metadata.clone(),
            log_fetch_buffer: fetcher.log_fetch_buffer.clone(),
            log_scanner_status: fetcher.log_scanner_status.clone(),
            resolver: Arc::clone(&fetcher.resolver),
            remote_log_downloader: fetcher.remote_log_downloader.clone(),
            metrics: Arc::clone(&fetcher.metrics),
            request_start_time: Instant::now(),
        }
    }

    #[tokio::test]
    async fn fetch_error_rotates_the_bucket_when_initialized() -> Result<()> {
        let path = TablePath::new("db", "events");
        let table = build_table_info(path.clone(), 1, 2);
        let failed = TableBucket::new(1, 0);
        let waiting = TableBucket::new(1, 1);

        for batch_mode in [false, true] {
            let metadata = Arc::new(Metadata::new_for_test(build_cluster_arc(&path, 1, 2)));
            let status = Arc::new(LogScannerStatus::new());
            status.assign_scan_bucket(failed.clone(), 5);
            status.assign_scan_bucket(waiting.clone(), 0);
            let fetcher = test_log_fetcher(&table, &metadata, status.clone(), &Config::default())?;
            let response = table1_fetch_response(vec![PbFetchLogRespForBucket {
                bucket_id: 0,
                error_code: Some(FlussError::AuthorizationException.code()),
                error_message: Some("denied".to_string()),
                ..Default::default()
            }]);

            LogFetcher::handle_fetch_response(response, test_response_context(&fetcher, &metadata))
                .await;
            assert!(!fetcher.log_fetch_buffer.is_empty());
            assert_eq!(
                status.fetchable_buckets(|_| true),
                [failed.clone(), waiting.clone()]
            );
            let error = if batch_mode {
                fetcher.collect_batches().await.err()
            } else {
                fetcher.collect_fetches().await.err()
            }
            .expect("expected the authorization error");
            assert_eq!(error.api_error(), Some(FlussError::AuthorizationException));
            assert_eq!(status.get_bucket_offset(&failed), Some(5));
            assert_eq!(
                fetcher.fetchable_buckets(),
                [waiting.clone(), failed.clone()]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn handle_fetch_response_invalidates_table_meta() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
        let status = Arc::new(LogScannerStatus::new());
        status.assign_scan_bucket(TableBucket::new(1, 0), 5);
        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status.clone(),
            &Config::default(),
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;

        let bucket = TableBucket::new(1, 0);
        assert!(metadata.leader_for(&table_path, &bucket).await?.is_some());

        let response = FetchLogResponse {
            tables_resp: vec![PbFetchLogRespForTable {
                table_id: 1,
                buckets_resp: vec![PbFetchLogRespForBucket {
                    partition_id: None,
                    bucket_id: 0,
                    error_code: Some(FlussError::NotLeaderOrFollower.code()),
                    error_message: Some("not leader".to_string()),
                    high_watermark: None,
                    log_start_offset: None,
                    remote_log_fetch_info: None,
                    records: None,
                    filtered_end_offset: None,
                    min_retain_offset: None,
                    all_index_acked_offset: None,
                    sync_index_watermark: None,
                }],
            }],
        };

        let response_context = FetchResponseContext {
            assignment_version: *fetcher.log_scanner_status.assignment_version.read(),
            metadata: metadata.clone(),
            log_fetch_buffer: fetcher.log_fetch_buffer.clone(),
            log_scanner_status: fetcher.log_scanner_status.clone(),
            resolver: Arc::clone(&fetcher.resolver),
            remote_log_downloader: fetcher.remote_log_downloader.clone(),
            metrics: Arc::clone(&fetcher.metrics),
            request_start_time: Instant::now(),
        };

        LogFetcher::handle_fetch_response(response, response_context).await;

        assert!(metadata.get_cluster().leader_for(&bucket).is_none());
        Ok(())
    }

    fn create_test_table_info(
        has_primary_key: bool,
        log_format: Option<&str>,
    ) -> (TableInfo, TablePath) {
        let mut schema_builder = Schema::builder()
            .column("id", DataTypes::int())
            .column("name", DataTypes::string());

        if has_primary_key {
            schema_builder = schema_builder.primary_key(vec!["id"]).unwrap();
        }

        let schema = schema_builder.build().unwrap();
        let table_path = TablePath::new("test_db", "test_table");

        let mut properties = HashMap::new();
        if let Some(format) = log_format {
            properties.insert("table.log.format".to_string(), format.to_string());
        }

        let table_info = TableInfo::new(
            table_path.clone(),
            1,
            1,
            schema,
            vec![],
            Arc::from(vec![]),
            1,
            properties,
            HashMap::new(),
            None,
            0,
            0,
        );

        (table_info, table_path)
    }

    #[test]
    fn test_validate_scan_support() {
        // Record mode (allow_primary_key = true): a primary-key table's changelog
        // is scannable on ARROW or the default format.
        let (table_info, table_path) = create_test_table_info(true, Some("ARROW"));
        assert!(validate_scan_support_inner(&table_path, &table_info, true).is_ok());
        let (table_info, table_path) = create_test_table_info(true, None);
        assert!(validate_scan_support_inner(&table_path, &table_info, true).is_ok());

        // Batch mode (allow_primary_key = false): a primary-key table is rejected.
        let (table_info, table_path) = create_test_table_info(true, Some("ARROW"));
        let err = validate_scan_support(&table_path, &table_info).unwrap_err();
        assert!(matches!(err, UnsupportedOperation { .. }));
        assert!(err.to_string().contains("primary-key table"));

        // INDEXED is unsupported regardless of table type or mode.
        for allow_primary_key in [false, true] {
            let (table_info, table_path) = create_test_table_info(false, Some("INDEXED"));
            let err = validate_scan_support_inner(&table_path, &table_info, allow_primary_key)
                .unwrap_err();
            assert!(matches!(err, UnsupportedOperation { .. }));
            assert!(err.to_string().contains("ARROW log format"));
        }

        // Log tables scan on ARROW or the default format.
        let (table_info, table_path) = create_test_table_info(false, None);
        assert!(validate_scan_support(&table_path, &table_info).is_ok());
        let (table_info, table_path) = create_test_table_info(false, Some("ARROW"));
        assert!(validate_scan_support(&table_path, &table_info).is_ok());
    }

    #[tokio::test]
    async fn prepare_fetch_log_requests_uses_configured_fetch_params() -> Result<()> {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = build_table_info(table_path.clone(), 1, 1);
        let cluster = build_cluster_arc(&table_path, 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(cluster));
        let status = Arc::new(LogScannerStatus::new());
        status.assign_scan_bucket(TableBucket::new(1, 0), 0);

        let config = Config {
            scanner_log_fetch_max_bytes: 1234,
            scanner_log_fetch_min_bytes: 7,
            scanner_log_fetch_wait_max_time_ms: 89,
            scanner_log_fetch_max_bytes_for_bucket: 512,
            ..Config::default()
        };

        let fetcher = LogFetcher::new(
            table_info.clone(),
            Arc::new(RpcClient::new()),
            metadata.clone(),
            status,
            &config,
            None,
            false,
            None,
            test_scanner_metrics(&table_path),
            test_schema_getter(&table_info, &metadata),
            test_token_manager(&metadata),
        )?;

        let requests = fetcher.prepare_fetch_log_requests();
        // In this test cluster, leader id should exist; but even if it changes,
        // assert over all built requests.
        assert!(!requests.is_empty());
        for req in requests.values() {
            assert_eq!(req.max_bytes, 1234);
            assert_eq!(req.min_bytes, Some(7));
            assert_eq!(req.max_wait_ms, Some(89));

            for table_req in &req.tables_req {
                for bucket_req in &table_req.buckets_req {
                    assert_eq!(bucket_req.max_fetch_bytes, 512);
                }
            }
        }
        Ok(())
    }

    /// Builds a self-contained `LogScannerInner` for poll-timing tests
    /// inside a `current_thread` runtime so callers can drive `PollGuard`
    /// lifecycles synchronously.
    fn with_test_log_scanner_inner<F: FnOnce(&LogScannerInner)>(body: F) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build current_thread runtime");
        rt.block_on(async {
            let table_path = TablePath::new("db".to_string(), "tbl".to_string());
            let table_info = build_table_info(table_path.clone(), 1, 1);
            let cluster = build_cluster_arc(&table_path, 1, 1);
            let metadata = Arc::new(Metadata::new_for_test(cluster));
            let rpc_client = Arc::new(RpcClient::new());
            let admin = Arc::new(crate::client::admin::FlussAdmin::new(
                rpc_client.clone(),
                metadata.clone(),
            ));
            let inner = LogScannerInner::new(
                &table_info,
                metadata.clone(),
                rpc_client,
                &Config::default(),
                None,
                false,
                None,
                admin,
                test_token_manager(&metadata),
            )
            .expect("build LogScannerInner");
            body(&inner);
        });
    }

    fn snapshot_gauge(
        snapshotter: &metrics_util::debugging::Snapshotter,
        name: &str,
    ) -> Option<f64> {
        use metrics_util::debugging::DebugValue;
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find_map(|(key, _, _, val)| {
                if key.key().name() == name {
                    if let DebugValue::Gauge(g) = val {
                        return Some(g.into_inner());
                    }
                }
                None
            })
    }

    /// Exercises the `PollGuard` lifecycle across two consecutive
    /// `record_poll_start` calls. Asserts both poll-timing gauges are
    /// emitted at the right moments and `record_poll_end` runs on guard
    /// drop (also the cancellation-safety path, since dropping the
    /// `poll()` future drops the guard).
    #[test]
    fn poll_guard_emits_time_between_poll_and_idle_ratio() {
        use crate::metrics::{SCANNER_POLL_IDLE_RATIO, SCANNER_TIME_BETWEEN_POLL_MS};
        use metrics_util::debugging::DebuggingRecorder;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            with_test_log_scanner_inner(|inner| {
                // First poll: emits time_between_poll_ms=0 (Java parity:
                // ScannerMetricGroup.recordPollStart emits 0 when there is
                // no previous poll). Idle ratio is also emitted as 1.0
                // on drop (poll_time / (poll_time + 0) = 1.0).
                {
                    let _g = PollGuard::new(inner);
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }

                // Brief gap so time_between_poll_ms is observably > 0.
                std::thread::sleep(std::time::Duration::from_millis(5));

                // Second poll: refreshes both time_between_poll_ms (>0)
                // and a fresh idle ratio.
                {
                    let _g = PollGuard::new(inner);
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            });
        });

        let between = snapshot_gauge(&snapshotter, SCANNER_TIME_BETWEEN_POLL_MS)
            .expect("time_between_poll_ms must be emitted on every poll");
        assert!(
            between > 0.0,
            "second-poll time_between_poll_ms must be positive, got {between}"
        );

        let ratio = snapshot_gauge(&snapshotter, SCANNER_POLL_IDLE_RATIO)
            .expect("poll_idle_ratio must be emitted on poll end");
        assert!(
            (0.0..=1.0).contains(&ratio),
            "poll_idle_ratio must be in [0, 1], got {ratio}"
        );

        // Both gauges must carry `database=db` / `table=tbl` (the fixture
        // values from `with_test_log_scanner_inner`).
        assert_scanner_entries_labeled(&snapshotter.snapshot().into_vec(), "db", "tbl");
    }

    /// Java parity: `ScannerMetricGroup.recordPollStart` emits
    /// `timeMsBetweenPoll = 0` on the very first poll. The Rust gauge
    /// must do the same so dashboards see the metric series from poll #1.
    #[test]
    fn time_between_poll_ms_emits_zero_on_first_poll() {
        use crate::metrics::SCANNER_TIME_BETWEEN_POLL_MS;
        use metrics_util::debugging::DebuggingRecorder;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            with_test_log_scanner_inner(|inner| {
                let _g = PollGuard::new(inner);
                // Drop at end of scope completes the poll; the value of
                // SCANNER_TIME_BETWEEN_POLL_MS was emitted at start, not end.
            });
        });

        let between = snapshot_gauge(&snapshotter, SCANNER_TIME_BETWEEN_POLL_MS)
            .expect("time_between_poll_ms must be emitted on the first poll");
        assert_eq!(
            between, 0.0,
            "first-poll time_between_poll_ms must be 0.0 (Java parity), got {between}"
        );
        assert_scanner_entries_labeled(&snapshotter.snapshot().into_vec(), "db", "tbl");
    }

    /// Pins the single-consumer contract: overlapping `PollGuard`s on the
    /// same scanner trip the `debug_assert!` in `record_poll_start`.
    /// Release builds skip the check, so the test is gated on
    /// `debug_assertions`.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "concurrent poll() detected")]
    fn overlapping_polls_panic_in_debug_builds() {
        with_test_log_scanner_inner(|inner| {
            let _g1 = PollGuard::new(inner);
            // _g1 has not been dropped → poll_start_at is still Some,
            // so the second start must panic.
            let _g2 = PollGuard::new(inner);
        });
    }

    /// Drives `handle_fetch_response` against a local metrics recorder and
    /// asserts that latency + bytes-per-request histograms are emitted with
    /// values that mirror what Java would record. This complements the unit
    /// tests in `metrics.rs` (which only verify the facade) by exercising
    /// the actual instrumented call path.
    ///
    /// Note: uses a `current_thread` runtime inside `with_local_recorder`
    /// (rather than `#[tokio::test]`) because the metrics facade installs a
    /// thread-local recorder; running the async work on the same thread is
    /// the only way to observe the emitted metrics in the snapshot. Both
    /// the fetcher construction and the `handle_fetch_response` call run
    /// inside the runtime (the security-token manager and remote-log
    /// downloader require a Tokio reactor).
    #[test]
    fn handle_fetch_response_emits_latency_and_bytes_metrics() {
        use crate::metrics::{SCANNER_BYTES_PER_REQUEST, SCANNER_FETCH_LATENCY_MS};
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        let expected_bytes = metrics::with_local_recorder(&recorder, || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build current_thread runtime");

            rt.block_on(async {
                let table_path = TablePath::new("db".to_string(), "tbl".to_string());
                let table_info = build_table_info(table_path.clone(), 1, 1);
                let cluster = build_cluster_arc(&table_path, 1, 1);
                let metadata = Arc::new(Metadata::new_for_test(cluster));
                let status = Arc::new(LogScannerStatus::new());
                status.assign_scan_bucket(TableBucket::new(1, 0), 5);
                let fetcher = LogFetcher::new(
                    table_info.clone(),
                    Arc::new(RpcClient::new()),
                    metadata.clone(),
                    status,
                    &Config::default(),
                    None,
                    false,
                    None,
                    test_scanner_metrics(&table_path),
                    test_schema_getter(&table_info, &metadata),
                    test_token_manager(&metadata),
                )
                .expect("build LogFetcher");

                let response = FetchLogResponse {
                    tables_resp: vec![PbFetchLogRespForTable {
                        table_id: 1,
                        buckets_resp: vec![PbFetchLogRespForBucket {
                            partition_id: None,
                            bucket_id: 0,
                            error_code: Some(FlussError::None.code()),
                            error_message: None,
                            high_watermark: Some(7),
                            log_start_offset: Some(0),
                            remote_log_fetch_info: None,
                            records: None,
                            filtered_end_offset: None,
                            min_retain_offset: None,
                            all_index_acked_offset: None,
                            sync_index_watermark: None,
                        }],
                    }],
                };
                let expected_bytes = response.encoded_len() as f64;
                let response_context = FetchResponseContext {
                    assignment_version: *fetcher.log_scanner_status.assignment_version.read(),
                    metadata: metadata.clone(),
                    log_fetch_buffer: fetcher.log_fetch_buffer.clone(),
                    log_scanner_status: fetcher.log_scanner_status.clone(),
                    resolver: Arc::clone(&fetcher.resolver),
                    remote_log_downloader: fetcher.remote_log_downloader.clone(),
                    metrics: Arc::clone(&fetcher.metrics),
                    request_start_time: Instant::now(),
                };

                LogFetcher::handle_fetch_response(response, response_context).await;
                expected_bytes
            })
        });

        let entries: Vec<_> = snapshotter.snapshot().into_vec();
        let find_histogram = |name: &str| -> Vec<f64> {
            entries
                .iter()
                .find_map(|(key, _, _, val)| {
                    if key.key().name() == name {
                        if let DebugValue::Histogram(v) = val {
                            return Some(v.iter().map(|f| f.into_inner()).collect());
                        }
                    }
                    None
                })
                .unwrap_or_default()
        };

        let latency_samples = find_histogram(SCANNER_FETCH_LATENCY_MS);
        assert_eq!(latency_samples.len(), 1, "expected one latency sample");
        assert!(
            latency_samples[0] >= 0.0,
            "latency must be non-negative, got {}",
            latency_samples[0]
        );

        let bytes_samples = find_histogram(SCANNER_BYTES_PER_REQUEST);
        assert_eq!(
            bytes_samples,
            vec![expected_bytes],
            "bytes histogram must record encoded_len() for parity with Java fetchLogResponse.totalSize()",
        );

        // Every emitted scanner metric must carry both `database` and `table`
        // labels — that's the whole point of `ScannerMetrics`. If a future
        // contributor adds a new `metrics::*!` macro inline (bypassing
        // `ScannerMetrics`), this assertion catches it.
        assert_scanner_entries_labeled(&entries, "db", "tbl");
    }

    /// `emit_last_poll_seconds_ago_once` must skip emission while the
    /// shared atomic still holds the sentinel `0` — that's the
    /// pre-first-poll guard that prevents Java's
    /// `(System.currentTimeMillis() - 0) / 1000` startup nonsense from
    /// tripping consumer-liveness alerts before any poll happens.
    ///
    /// `ScannerMetrics::new` already registers the gauge with the
    /// recorder, so it appears in the snapshot with the default `0.0`
    /// even without any emission. The discriminating assertion is that
    /// the value stays near zero rather than blowing up to ~1.7 billion
    /// (current Unix-epoch seconds), which is what a broken skip would
    /// produce.
    #[test]
    fn emit_last_poll_seconds_ago_skips_sentinel_value() {
        use crate::metrics::SCANNER_LAST_POLL_SECONDS_AGO;
        use metrics_util::debugging::DebuggingRecorder;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            let table_path = TablePath::new("db".to_string(), "tbl".to_string());
            let metrics = ScannerMetrics::new(&table_path);
            let last_poll = AtomicI64::new(0);

            for _ in 0..3 {
                emit_last_poll_seconds_ago_once(&last_poll, &metrics);
            }
        });

        let value = snapshot_gauge(&snapshotter, SCANNER_LAST_POLL_SECONDS_AGO)
            .expect("ScannerMetrics::new registers the gauge so it appears in the snapshot");
        assert!(
            value < 1.0,
            "pre-first-poll emission must be skipped; broken skip would push ~unix-epoch \
             seconds (~1.7e9) into the gauge, got {value}"
        );
    }

    /// Once a real timestamp has been published, the helper must emit
    /// `floor((now - stored) / 1000)` matching Java's integer-truncating
    /// `(System.currentTimeMillis() - lastPollMs) / 1000`. Tolerance
    /// allows for real wall-clock progression between the test setting
    /// up `stored` and the helper reading `SystemTime::now()`.
    ///
    /// Also covers the reset-after-fresh-poll case: updating the
    /// stored timestamp to "now" must drop the next emission back near
    /// zero, matching the property "gauge resets when a new poll
    /// happens".
    #[test]
    fn emit_last_poll_seconds_ago_publishes_integer_truncated_elapsed() {
        use crate::metrics::SCANNER_LAST_POLL_SECONDS_AGO;
        use metrics_util::debugging::DebuggingRecorder;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            let table_path = TablePath::new("db".to_string(), "tbl".to_string());
            let metrics = ScannerMetrics::new(&table_path);

            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .expect("wall clock after UNIX_EPOCH");
            let last_poll = AtomicI64::new(now_ms - 5_500);

            emit_last_poll_seconds_ago_once(&last_poll, &metrics);

            let value = snapshot_gauge(&snapshotter, SCANNER_LAST_POLL_SECONDS_AGO)
                .expect("gauge must emit once a real timestamp is published");
            assert!(
                (5.0..=6.0).contains(&value),
                "gauge must be ~5 (5500ms truncated to 5s, plus test scheduling slack), got {value}"
            );

            // Simulate a fresh poll: update the shared atomic to "right
            // now". The next emission must collapse the gauge back near
            // zero.
            let fresh_now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .expect("wall clock after UNIX_EPOCH");
            last_poll.store(fresh_now_ms, Ordering::Release);

            emit_last_poll_seconds_ago_once(&last_poll, &metrics);

            let reset = snapshot_gauge(&snapshotter, SCANNER_LAST_POLL_SECONDS_AGO)
                .expect("gauge must still be present after the second emission");
            assert!(
                (0.0..=1.0).contains(&reset),
                "fresh poll must reset gauge near zero, got {reset}"
            );
        });

        assert_scanner_entries_labeled(&snapshotter.snapshot().into_vec(), "db", "tbl");
    }

    /// Negative `now - stored` (e.g. wall-clock jumps backwards via NTP)
    /// must clamp to 0, not produce a negative gauge reading.
    #[test]
    fn emit_last_poll_seconds_ago_clamps_negative_delta_to_zero() {
        use crate::metrics::SCANNER_LAST_POLL_SECONDS_AGO;
        use metrics_util::debugging::DebuggingRecorder;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            let table_path = TablePath::new("db".to_string(), "tbl".to_string());
            let metrics = ScannerMetrics::new(&table_path);

            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .expect("wall clock after UNIX_EPOCH");
            // Stored timestamp in the future → negative delta.
            let last_poll = AtomicI64::new(now_ms + 60_000);

            emit_last_poll_seconds_ago_once(&last_poll, &metrics);
        });

        let value = snapshot_gauge(&snapshotter, SCANNER_LAST_POLL_SECONDS_AGO)
            .expect("gauge must emit even when delta is clamped to 0");
        assert_eq!(value, 0.0, "negative delta must clamp to 0, got {value}");
    }

    /// `spawn_last_poll_seconds_ago_ticker` returns a `JoinHandle` whose
    /// `abort()` cleanly terminates the loop. Pins the lifecycle pattern
    /// that `impl Drop for LogScannerInner` relies on.
    #[tokio::test(flavor = "current_thread")]
    async fn spawn_last_poll_seconds_ago_ticker_aborts_cleanly() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let metrics = Arc::new(ScannerMetrics::new(&table_path));
        let last_poll_unix_ms = Arc::new(AtomicI64::new(0));

        let handle = spawn_last_poll_seconds_ago_ticker(
            Arc::clone(&last_poll_unix_ms),
            Arc::clone(&metrics),
        );
        assert!(
            !handle.is_finished(),
            "freshly spawned ticker must be alive"
        );

        handle.abort();
        let join_result = handle.await;
        assert!(
            join_result.is_err() && join_result.unwrap_err().is_cancelled(),
            "abort must cancel the ticker, not let it complete normally"
        );
    }

    /// End-to-end test of the *spawned* ticker (not just the extracted
    /// `emit_last_poll_seconds_ago_once` helper): the interval loop must
    /// emit on its first tick and keep emitting on subsequent ticks,
    /// reflecting the latest published timestamp each time.
    ///
    /// Uses a paused-clock `current_thread` runtime so the second tick can
    /// be driven deterministically with `tokio::time::advance` instead of
    /// sleeping a real second. Note the elapsed value is derived from
    /// wall-clock `SystemTime`, which `advance` does *not* move — so the
    /// gauge value is controlled by what we store in the atomic (a known
    /// past / present wall-clock timestamp), and `advance` is used only to
    /// fire the parked 1-second interval timer.
    ///
    /// Built inside `with_local_recorder` (rather than `#[tokio::test]`)
    /// because the metrics facade installs a thread-local recorder; the
    /// spawned task is polled on the same thread during `block_on`, so its
    /// `gauge!` calls resolve to this local recorder.
    #[test]
    fn spawned_ticker_emits_on_first_and_subsequent_ticks() {
        use crate::metrics::SCANNER_LAST_POLL_SECONDS_AGO;
        use metrics_util::debugging::DebuggingRecorder;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .expect("build paused current_thread runtime");

            rt.block_on(async {
                let table_path = TablePath::new("db".to_string(), "tbl".to_string());
                let metrics = Arc::new(ScannerMetrics::new(&table_path));
                let last_poll_unix_ms = Arc::new(AtomicI64::new(0));

                // Simulate a poll that started ~5s ago (wall clock) before
                // the ticker runs, so the first (immediate) tick emits ~5.
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .expect("wall clock after UNIX_EPOCH");
                last_poll_unix_ms.store(now_ms - 5_000, Ordering::Release);

                let handle = spawn_last_poll_seconds_ago_ticker(
                    Arc::clone(&last_poll_unix_ms),
                    Arc::clone(&metrics),
                );

                // `tokio::time::interval` fires its first tick immediately,
                // so a few yields let the spawned task run that first
                // emission without advancing the clock.
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }

                let first = snapshot_gauge(&snapshotter, SCANNER_LAST_POLL_SECONDS_AGO)
                    .expect("spawned ticker must emit on its first (immediate) tick");
                assert!(
                    (5.0..=6.0).contains(&first),
                    "first tick must reflect ~5s elapsed, got {first}"
                );

                // Simulate a fresh poll "now", then advance the paused clock
                // by 1s to fire the parked second interval tick. The loop
                // must emit again, this time near zero.
                let fresh_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .expect("wall clock after UNIX_EPOCH");
                last_poll_unix_ms.store(fresh_ms, Ordering::Release);

                tokio::time::advance(Duration::from_secs(1)).await;
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }

                let second = snapshot_gauge(&snapshotter, SCANNER_LAST_POLL_SECONDS_AGO)
                    .expect("spawned ticker must keep emitting on subsequent ticks");
                assert!(
                    (0.0..=1.0).contains(&second),
                    "second tick after a fresh poll must reset gauge near zero, got {second}"
                );

                handle.abort();
            });
        });

        assert_scanner_entries_labeled(&snapshotter.snapshot().into_vec(), "db", "tbl");
    }

    /// `LogScannerInner::drop` must abort the ticker task so the gauge
    /// stops emitting once the scanner is closed — mirrors Java's
    /// `ScannerMetricGroup.close()`. The atomic is shared with the task,
    /// so we use its `Arc::strong_count` as an indirect liveness probe:
    /// once the runtime processes the abort and drops the task's future,
    /// the task's clone of the `Arc` is released, leaving only the one
    /// we hold here.
    #[test]
    fn log_scanner_inner_drop_aborts_ticker_task() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build current_thread runtime");
        rt.block_on(async {
            let table_path = TablePath::new("db".to_string(), "tbl".to_string());
            let table_info = build_table_info(table_path.clone(), 1, 1);
            let cluster = build_cluster_arc(&table_path, 1, 1);
            let metadata = Arc::new(Metadata::new_for_test(cluster));
            let rpc_client = Arc::new(RpcClient::new());
            let admin = Arc::new(crate::client::admin::FlussAdmin::new(
                rpc_client.clone(),
                metadata.clone(),
            ));
            let inner = LogScannerInner::new(
                &table_info,
                metadata.clone(),
                rpc_client,
                &Config::default(),
                None,
                false,
                None,
                admin,
                test_token_manager(&metadata),
            )
            .expect("build LogScannerInner");

            let abort_handle = inner.last_poll_seconds_ago_task.abort_handle();
            assert!(
                !abort_handle.is_finished(),
                "ticker must be alive before scanner drop"
            );

            drop(inner);

            // Yield repeatedly so the runtime can process the abort.
            // Cap at a generous iteration count to avoid hanging the test
            // if Drop ever stops calling `abort()`.
            for _ in 0..32 {
                tokio::task::yield_now().await;
                if abort_handle.is_finished() {
                    break;
                }
            }
            assert!(
                abort_handle.is_finished(),
                "Drop for LogScannerInner must abort the last_poll_seconds_ago ticker"
            );
        });
    }
}
