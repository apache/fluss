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

use clap::{Parser, ValueEnum};
use serde::{Deserialize, Serialize};
use strum_macros::{Display, EnumString};

const DEFAULT_BOOTSTRAP_SERVER: &str = "127.0.0.1:9123";
const DEFAULT_REQUEST_MAX_SIZE: i32 = 10 * 1024 * 1024;
const DEFAULT_WRITER_BATCH_SIZE: i32 = 2 * 1024 * 1024;
// Mirrors Java's `2 * pageSize` floor with default pageSize = 128 KB.
const DEFAULT_WRITER_DYNAMIC_BATCH_SIZE_MIN: i32 = 256 * 1024;
const DEFAULT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED: bool = true;
const DEFAULT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED: bool = true;
const DEFAULT_WRITER_RECOVER_ON_OUT_OF_ORDER_SEQUENCE: bool = false;
const DEFAULT_RETRIES: i32 = i32::MAX;
const DEFAULT_PREFETCH_NUM: usize = 4;
const DEFAULT_DOWNLOAD_THREADS: usize = 3;
pub(crate) const DEFAULT_FILESYSTEM_SECURITY_TOKEN_RENEWAL_BACKOFF_MS: u64 = 30_000;
const DEFAULT_SCANNER_REMOTE_LOG_READ_CONCURRENCY: usize = 4;
const DEFAULT_MAX_POLL_RECORDS: usize = 500;
const DEFAULT_SCANNER_LOG_FETCH_MAX_BYTES: i32 = 16 * 1024 * 1024;
const DEFAULT_SCANNER_LOG_FETCH_MIN_BYTES: i32 = 1;
const DEFAULT_SCANNER_LOG_FETCH_WAIT_MAX_TIME_MS: i32 = 500;
const DEFAULT_WRITER_BATCH_TIMEOUT_MS: i64 = 100;
const DEFAULT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET: i32 = 1024 * 1024;
const DEFAULT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET: usize = 5;
const DEFAULT_WRITER_BUFFER_MEMORY_SIZE: usize = 64 * 1024 * 1024; // 64MB, matching Java
const DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS: u64 = u64::MAX;
const DEFAULT_WRITER_KV_BACKPRESSURE_MAX_THROTTLE_MS: u64 = 3000;

const MAX_IN_FLIGHT_REQUESTS_PER_BUCKET_FOR_IDEMPOTENCE: usize = 5;
const DEFAULT_ACKS: &str = "all";
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 15_000;
const DEFAULT_CONNECTION_MAX_IDLE_TIME_MS: u64 = 10 * 60 * 1000;
// Wait this long before resending a batch the server rejected with a retriable
// error, doubling up to `DEFAULT_WRITER_RETRY_MAX_BACKOFF_MS`. Shaped like
// Kafka's `retry.backoff.ms` / `retry.backoff.max.ms`, whose defaults are 100ms
// and 1s. Without a backoff a transient rejection is resent on every sender poll
// cycle, which turns one unhealthy leader into a request storm.
const DEFAULT_WRITER_RETRY_BACKOFF_MS: u64 = 100;
const DEFAULT_WRITER_RETRY_MAX_BACKOFF_MS: u64 = 1000;
// Same shape for lookups, with the defaults of Java's `client.lookup.retry-backoff`
// and `client.lookup.retry-backoff-max`.
const DEFAULT_LOOKUP_RETRY_BACKOFF_MS: u64 = 100;
const DEFAULT_LOOKUP_RETRY_MAX_BACKOFF_MS: u64 = 1000;
const DEFAULT_SECURITY_PROTOCOL: &str = "PLAINTEXT";
const DEFAULT_SASL_MECHANISM: &str = "PLAIN";
const DEFAULT_SSL_ENABLED_PROTOCOLS: &str = "TLSv1.2,TLSv1.3";
const DEFAULT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM: &str = "https";

/// Bucket assigner strategy for tables without bucket keys.
/// Matches Java `client.writer.bucket.no-key-assigner`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Deserialize, Serialize, EnumString, Display,
)]
#[serde(rename_all = "snake_case")]
#[strum(ascii_case_insensitive)]
pub enum NoKeyAssigner {
    /// Sticks to one bucket until the batch is full, then switches.
    #[strum(serialize = "sticky")]
    Sticky,
    /// Assigns each record to the next bucket in a rotating sequence.
    #[strum(serialize = "round_robin")]
    RoundRobin,
}

#[derive(Parser, Clone, Deserialize, Serialize)]
#[command(author, version, about, long_about = None)]
pub struct Config {
    #[arg(long, default_value_t = String::from(DEFAULT_BOOTSTRAP_SERVER))]
    pub bootstrap_servers: String,

    #[arg(long, default_value_t = DEFAULT_REQUEST_MAX_SIZE)]
    pub writer_request_max_size: i32,

    #[arg(long, default_value_t = String::from(DEFAULT_ACKS))]
    pub writer_acks: String,

    #[arg(long, default_value_t = DEFAULT_RETRIES)]
    pub writer_retries: i32,

    /// Initial delay before a batch rejected with a retriable error is resent.
    /// The delay doubles per attempt, up to `writer_retry_max_backoff_ms`, and
    /// carries +/-20% jitter so buckets failing together do not resend in
    /// lockstep. Mirrors Kafka's `retry.backoff.ms`. 0 resends immediately.
    /// Default: 100.
    #[arg(long, default_value_t = DEFAULT_WRITER_RETRY_BACKOFF_MS)]
    pub writer_retry_backoff_ms: u64,

    /// Ceiling for the exponentially growing retry delay. Mirrors Kafka's
    /// `retry.backoff.max.ms`. Keeping it low bounds how long a bucket stays
    /// idle after its leader becomes healthy again. Default: 1000.
    #[arg(long, default_value_t = DEFAULT_WRITER_RETRY_MAX_BACKOFF_MS)]
    pub writer_retry_max_backoff_ms: u64,

    #[arg(long, default_value_t = DEFAULT_WRITER_BATCH_SIZE)]
    pub writer_batch_size: i32,

    /// Tune the per-table writer batch size from observed fill ratios.
    /// Default: true (matching Java `client.writer.dynamic-batch-size.enabled`).
    #[arg(long, default_value_t = DEFAULT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED)]
    pub writer_dynamic_batch_size_enabled: bool,

    /// Lower bound for the dynamic batch size estimator.
    /// Default: 262144 (256 KB), matching Java's `2 * pageSize` floor.
    /// Ignored when `writer_dynamic_batch_size_enabled` is false.
    #[arg(long, default_value_t = DEFAULT_WRITER_DYNAMIC_BATCH_SIZE_MIN)]
    pub writer_dynamic_batch_size_min: i32,

    #[arg(long, value_enum, default_value_t = NoKeyAssigner::Sticky)]
    pub writer_bucket_no_key_assigner: NoKeyAssigner,

    /// Create a partition that a write targets but that does not exist yet.
    /// When disabled, such writes fail with `PartitionNotExists`.
    /// Default: true (matching Java `client.writer.dynamic-create-partition.enabled`).
    #[arg(
        long,
        default_value_t = DEFAULT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED,
        action = clap::ArgAction::Set
    )]
    pub writer_dynamic_create_partition_enabled: bool,

    /// Maximum number of remote log segments to prefetch
    /// Default: 4 (matching Java CLIENT_SCANNER_REMOTE_LOG_PREFETCH_NUM)
    #[arg(long, default_value_t = DEFAULT_PREFETCH_NUM)]
    pub scanner_remote_log_prefetch_num: usize,

    /// Maximum concurrent remote log downloads per scanner and KV snapshot file downloads
    /// shared by a connection. These two download paths have separate concurrency budgets.
    /// Default: 3 (matching Java REMOTE_FILE_DOWNLOAD_THREAD_NUM).
    /// With `kv-snapshot`, must not exceed `tokio::sync::Semaphore::MAX_PERMITS`.
    #[arg(long, default_value_t = DEFAULT_DOWNLOAD_THREADS)]
    pub remote_file_download_thread_num: usize,

    /// Positive delay in milliseconds before retrying a failed filesystem token renewal.
    /// Until the first token is obtained, the delay is capped at 5 seconds for all errors.
    #[arg(long, default_value_t = DEFAULT_FILESYSTEM_SECURITY_TOKEN_RENEWAL_BACKOFF_MS)]
    pub filesystem_security_token_renewal_backoff_ms: u64,

    /// Intra-file read concurrency for remote log and KV snapshot downloads.
    /// Download path always uses streaming reader.
    #[arg(long, default_value_t = DEFAULT_SCANNER_REMOTE_LOG_READ_CONCURRENCY)]
    pub scanner_remote_log_read_concurrency: usize,

    /// Parent directory for downloaded remote logs and KV snapshots. None uses the OS temporary directory plus `/fluss`.
    /// Missing parent directories are created when a remote file is downloaded.
    #[arg(long)]
    pub scanner_io_tmp_dir: Option<String>,

    /// Maximum number of records returned in a single call to poll() for LogScanner.
    /// Default: 500 (matching Java CLIENT_SCANNER_LOG_MAX_POLL_RECORDS)
    #[arg(long, default_value_t = DEFAULT_MAX_POLL_RECORDS)]
    pub scanner_log_max_poll_records: usize,

    /// Maximum bytes per fetch response for LogScanner.
    /// Default: 16777216 (16MB)
    #[arg(long, default_value_t = DEFAULT_SCANNER_LOG_FETCH_MAX_BYTES)]
    pub scanner_log_fetch_max_bytes: i32,

    /// Minimum bytes to accumulate before returning a fetch response.
    /// Default: 1
    #[arg(long, default_value_t = DEFAULT_SCANNER_LOG_FETCH_MIN_BYTES)]
    pub scanner_log_fetch_min_bytes: i32,

    /// Maximum time the server may wait (ms) to satisfy min-bytes.
    /// Default: 500
    #[arg(long, default_value_t = DEFAULT_SCANNER_LOG_FETCH_WAIT_MAX_TIME_MS)]
    pub scanner_log_fetch_wait_max_time_ms: i32,

    /// The maximum time to wait for a batch to be completed in milliseconds.
    /// Default: 100 (matching Java CLIENT_WRITER_BATCH_TIMEOUT)
    #[arg(long, default_value_t = DEFAULT_WRITER_BATCH_TIMEOUT_MS)]
    pub writer_batch_timeout_ms: i64,

    /// Maximum bytes per fetch response **per bucket** for LogScanner.
    /// Default: 1048576 (1MB)
    #[arg(long, default_value_t = DEFAULT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET)]
    pub scanner_log_fetch_max_bytes_for_bucket: i32,

    /// Whether to check the CRC of fetched log batches, except the ones the server projected.
    /// Default: true (matching Java CLIENT_SCANNER_LOG_CHECK_CRC)
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub scanner_log_check_crc: bool,

    /// Whether to enable idempotent writes. When enabled, each batch is tagged with
    /// a server-allocated writer ID and per-bucket sequence number so the server can
    /// detect and deduplicate retried batches.
    /// Default: true (matching Java CLIENT_WRITER_ENABLE_IDEMPOTENCE)
    #[arg(long, default_value_t = true)]
    pub writer_enable_idempotence: bool,

    /// Allow an idempotent writer to recover with a new writer ID when the next batch of a
    /// previously acknowledged bucket is rejected with `OutOfOrderSequenceException` (for example
    /// after idle writer state expires on the server).
    ///
    /// A retriable write RPC that might still reach the server (such as a timeout) continues
    /// retrying under the original writer ID, but permanently prevents future writer ID rotation
    /// even if a retry succeeds; aborting a sequenced batch for a dropped table also permanently
    /// prevents future rotation. A later batch's ACK cannot confirm an earlier rejected batch.
    ///
    /// Pre-send failures, `DiskWriteLocked`, and `HistoricalPartitionThrottled` fail only that
    /// batch when the rejected tail sequence can be reclaimed (no prior uncertain attempt and no
    /// later batch sequenced on that bucket); if retries are exhausted and tail reclamation is
    /// impossible, the shared writer stops fatally. Non-retriable bucket errors without a prior
    /// uncertain attempt fail only that batch (`RecordTooLargeException` and other proven
    /// pre-append rejections adjust sequences on that bucket; unprovable errors such as
    /// `UnknownServerError` do not roll back the sequence). Pending writes aborted for a dropped
    /// table (`TableNotExist`) or retries targeting a replaced partition ID (`PartitionNotExists`)
    /// fail only the affected batches.
    ///
    /// Client-side `InvalidBucketRouting` before sending fresh records can be retried with the
    /// same writer. Server-side `InvalidBucketRouting`, non-reclaimable exhausted retriable
    /// errors, failures after an uncertain attempt, terminal request-level failures other than a
    /// reclaimable `DiskWriteLocked` / `HistoricalPartitionThrottled`, and unrecoverable
    /// out-of-order errors stop the connection's shared writer across all buckets and tables.
    ///
    /// The triggering batch reports its own error. If recovery fails, batches awaiting replay
    /// after a sequence rejection report the recovery error. Explicit acknowledgements in
    /// the same response remain successful.
    ///
    /// If no prior attempt has an unknown outcome, a non-retriable bucket rejection before
    /// append keeps its own error even if retries remain. `DiskWriteLocked` and
    /// `HistoricalPartitionThrottled` keep their own errors only after retries are exhausted.
    ///
    /// Other aborted writes and new sends fail with non-retriable `Error::WriterClosed`.
    /// The message distinguishes unsent writes from writes whose delivery outcome is unknown.
    /// A final rejection cannot rule out an append during an earlier timed-out attempt.
    /// Check each write's future because `flush()` does not report individual errors.
    /// Avoid blindly replaying writes with unknown outcomes.
    /// Create a new connection to resume writing.
    /// Default: false (matching Java `client.writer.recover-on-out-of-order-sequence`).
    #[arg(
        long,
        default_value_t = DEFAULT_WRITER_RECOVER_ON_OUT_OF_ORDER_SEQUENCE,
        action = clap::ArgAction::Set
    )]
    #[serde(default)]
    pub writer_recover_on_out_of_order_sequence: bool,

    /// Maximum number of in-flight requests per bucket for idempotent writes.
    /// Default: 5 (matching Java client.writer.max-inflight-requests-per-bucket)
    #[arg(long, default_value_t = DEFAULT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET)]
    pub writer_max_inflight_requests_per_bucket: usize,

    /// Total memory available for buffering write batches across all buckets.
    /// When this limit is reached, `upsert()`/`append()` will block until
    /// in-flight batches complete and free memory.
    /// Default: 64MB (matching Java's LazyMemorySegmentPool: 512 pages x 128KB)
    #[arg(long, default_value_t = DEFAULT_WRITER_BUFFER_MEMORY_SIZE)]
    pub writer_buffer_memory_size: usize,

    /// Maximum time in milliseconds to block waiting for buffer memory.
    /// If the timeout is exceeded, the write call returns an error.
    #[arg(long, default_value_t = DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS)]
    pub writer_buffer_wait_timeout_ms: u64,

    /// Maximum KV backpressure throttle in milliseconds. A pressure `p` delays the bucket by
    /// `max_throttle * p²`; a hard rejection uses the full window.
    /// Default: 3000 (matching Java `client.writer.kv-backpressure.max-throttle`)
    #[arg(long, default_value_t = DEFAULT_WRITER_KV_BACKPRESSURE_MAX_THROTTLE_MS)]
    pub writer_kv_backpressure_max_throttle_ms: u64,

    /// Connection establishment timeout in milliseconds, including TCP connect,
    /// TLS handshake, API negotiation and authentication.
    /// Default: 15000 (15 seconds), matching Java `client.connect-timeout`.
    #[arg(long, default_value_t = DEFAULT_CONNECT_TIMEOUT_MS)]
    pub connect_timeout_ms: u64,

    /// Time in milliseconds after which a cached connection without reads or writes is closed.
    /// The requests still waiting on it fail with a retriable error. 0 disables closing idle
    /// connections.
    /// Default: 600000 (10 minutes), matching Java `netty.connection.max-idle-time`.
    #[arg(long, default_value_t = DEFAULT_CONNECTION_MAX_IDLE_TIME_MS)]
    pub connection_max_idle_time_ms: u64,

    /// Authentication of the client: `PLAINTEXT` (none), `SASL` or `mTLS` (client certificate,
    /// requires `security_ssl_enabled`), case-insensitive. Default: `PLAINTEXT`.
    #[arg(long, default_value_t = String::from(DEFAULT_SECURITY_PROTOCOL))]
    pub security_protocol: String,

    /// Connect over TLS. Must match the server listener. Default: false.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    pub security_ssl_enabled: bool,

    /// PEM file with the CA certificates that sign the server certificates. Unset uses the
    /// system trust store.
    #[arg(long)]
    pub security_ssl_ca_path: Option<String>,

    /// PEM file with the client certificate chain, for mTLS. Set together with
    /// `security_ssl_key_path`.
    #[arg(long)]
    pub security_ssl_certificate_path: Option<String>,

    /// PEM file with the client private key, for mTLS: one unencrypted PKCS#8 key
    /// (`BEGIN PRIVATE KEY`).
    #[arg(long)]
    pub security_ssl_key_path: Option<String>,

    /// Comma-separated TLS versions the client accepts: `TLSv1.2`, `TLSv1.3` or both.
    /// Default: `TLSv1.2,TLSv1.3`.
    #[arg(long, default_value_t = String::from(DEFAULT_SSL_ENABLED_PROTOCOLS))]
    pub security_ssl_enabled_protocols: String,

    /// `https` checks that the server certificate is valid for the host name or IP address the
    /// client connects to. Empty skips that check; the certificate chain is still verified.
    /// Default: `https`.
    #[arg(long, default_value_t = String::from(DEFAULT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM))]
    pub security_ssl_endpoint_identification_algorithm: String,

    #[arg(long, default_value_t = String::from(DEFAULT_SASL_MECHANISM))]
    pub security_sasl_mechanism: String,

    #[arg(long, default_value_t = String::new())]
    pub security_sasl_username: String,

    #[arg(long, default_value_t = String::new())]
    #[serde(skip_serializing)]
    pub security_sasl_password: String,

    /// SASL/PLAIN effective user; unset or empty uses the authenticated user.
    #[arg(long)]
    pub security_sasl_authorization_id: Option<String>,

    /// Capacity of the send queue; new lookups wait when it is full.
    /// Each bucket also holds up to this many lookups while waiting for a
    /// leader. Additional lookups for that bucket fail with `BufferExhausted`.
    /// Must be greater than zero.
    /// Default: 25600 (matching Java CLIENT_LOOKUP_QUEUE_SIZE)
    #[arg(long, default_value_t = 25600)]
    pub lookup_queue_size: usize,

    /// Maximum number of lookup operations in a batch. Must be greater than zero.
    /// Default: 128 (matching Java CLIENT_LOOKUP_MAX_BATCH_SIZE)
    #[arg(long, default_value_t = 128)]
    pub lookup_max_batch_size: usize,

    /// Maximum time to wait for the lookup batch to fill (in milliseconds)
    /// Default: 100 (matching Java CLIENT_LOOKUP_BATCH_TIMEOUT)
    #[arg(long, default_value_t = 100)]
    pub lookup_batch_timeout_ms: u64,

    /// Maximum number of unacknowledged lookup requests. Must be greater than zero.
    /// Default: 128 (matching Java CLIENT_LOOKUP_MAX_INFLIGHT_SIZE)
    #[arg(long, default_value_t = 128)]
    pub lookup_max_inflight_requests: usize,

    /// Maximum number of times a lookup is resent after a retriable error.
    /// Waiting for a bucket's leader is not a retry, so this does not bound
    /// how long a lookup waits for one: it is not a lookup timeout.
    /// Default: i32::MAX (matching Java CLIENT_LOOKUP_MAX_RETRIES)
    #[arg(long, default_value_t = i32::MAX)]
    pub lookup_max_retries: i32,

    /// Initial delay before a lookup that failed with a retriable error is
    /// resent, doubling with each retry of that lookup. Also the initial delay
    /// before the metadata of a bucket without a known leader is refreshed
    /// again, doubling with each refresh of that bucket that finds no leader,
    /// and shared by all lookups waiting for it. Delays grow up to
    /// `lookup_retry_max_backoff_ms` and carry +/-20% jitter. 0 resends and
    /// refreshes immediately.
    /// Default: 100 (matching Java CLIENT_LOOKUP_RETRY_BACKOFF)
    #[arg(long, default_value_t = DEFAULT_LOOKUP_RETRY_BACKOFF_MS)]
    pub lookup_retry_backoff_ms: u64,

    /// Ceiling for the exponentially growing delays of
    /// `lookup_retry_backoff_ms`, before jitter, so a delay can reach 20%
    /// above it. Must be >= `lookup_retry_backoff_ms`.
    /// Default: 1000 (matching Java CLIENT_LOOKUP_RETRY_BACKOFF_MAX)
    #[arg(long, default_value_t = DEFAULT_LOOKUP_RETRY_MAX_BACKOFF_MS)]
    pub lookup_retry_max_backoff_ms: u64,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("writer_request_max_size", &self.writer_request_max_size)
            .field("writer_acks", &self.writer_acks)
            .field("writer_retries", &self.writer_retries)
            .field("writer_retry_backoff_ms", &self.writer_retry_backoff_ms)
            .field(
                "writer_retry_max_backoff_ms",
                &self.writer_retry_max_backoff_ms,
            )
            .field("writer_batch_size", &self.writer_batch_size)
            .field(
                "writer_dynamic_batch_size_enabled",
                &self.writer_dynamic_batch_size_enabled,
            )
            .field(
                "writer_dynamic_batch_size_min",
                &self.writer_dynamic_batch_size_min,
            )
            .field(
                "writer_bucket_no_key_assigner",
                &self.writer_bucket_no_key_assigner,
            )
            .field(
                "writer_dynamic_create_partition_enabled",
                &self.writer_dynamic_create_partition_enabled,
            )
            .field(
                "scanner_remote_log_prefetch_num",
                &self.scanner_remote_log_prefetch_num,
            )
            .field("scanner_io_tmp_dir", &self.scanner_io_tmp_dir)
            .field(
                "remote_file_download_thread_num",
                &self.remote_file_download_thread_num,
            )
            .field(
                "filesystem_security_token_renewal_backoff_ms",
                &self.filesystem_security_token_renewal_backoff_ms,
            )
            .field(
                "scanner_log_max_poll_records",
                &self.scanner_log_max_poll_records,
            )
            .field(
                "scanner_log_fetch_max_bytes",
                &self.scanner_log_fetch_max_bytes,
            )
            .field(
                "scanner_log_fetch_min_bytes",
                &self.scanner_log_fetch_min_bytes,
            )
            .field(
                "scanner_log_fetch_max_bytes_for_bucket",
                &self.scanner_log_fetch_max_bytes_for_bucket,
            )
            .field("scanner_log_check_crc", &self.scanner_log_check_crc)
            .field(
                "scanner_log_fetch_wait_max_time_ms",
                &self.scanner_log_fetch_wait_max_time_ms,
            )
            .field("writer_batch_timeout_ms", &self.writer_batch_timeout_ms)
            .field("writer_enable_idempotence", &self.writer_enable_idempotence)
            .field(
                "writer_recover_on_out_of_order_sequence",
                &self.writer_recover_on_out_of_order_sequence,
            )
            .field(
                "writer_max_inflight_requests_per_bucket",
                &self.writer_max_inflight_requests_per_bucket,
            )
            .field("writer_buffer_memory_size", &self.writer_buffer_memory_size)
            .field(
                "writer_buffer_wait_timeout_ms",
                &self.writer_buffer_wait_timeout_ms,
            )
            .field(
                "writer_kv_backpressure_max_throttle_ms",
                &self.writer_kv_backpressure_max_throttle_ms,
            )
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field(
                "connection_max_idle_time_ms",
                &self.connection_max_idle_time_ms,
            )
            .field("security_protocol", &self.security_protocol)
            .field("security_ssl_enabled", &self.security_ssl_enabled)
            .field("security_ssl_ca_path", &self.security_ssl_ca_path)
            .field(
                "security_ssl_certificate_path",
                &self.security_ssl_certificate_path,
            )
            .field("security_ssl_key_path", &self.security_ssl_key_path)
            .field(
                "security_ssl_enabled_protocols",
                &self.security_ssl_enabled_protocols,
            )
            .field(
                "security_ssl_endpoint_identification_algorithm",
                &self.security_ssl_endpoint_identification_algorithm,
            )
            .field("security_sasl_mechanism", &self.security_sasl_mechanism)
            .field("security_sasl_username", &"[REDACTED]")
            .field("security_sasl_password", &"[REDACTED]")
            .field("security_sasl_authorization_id", &"[REDACTED]")
            .field("lookup_queue_size", &self.lookup_queue_size)
            .field("lookup_max_batch_size", &self.lookup_max_batch_size)
            .field("lookup_batch_timeout_ms", &self.lookup_batch_timeout_ms)
            .field(
                "lookup_max_inflight_requests",
                &self.lookup_max_inflight_requests,
            )
            .field("lookup_max_retries", &self.lookup_max_retries)
            .field("lookup_retry_backoff_ms", &self.lookup_retry_backoff_ms)
            .field(
                "lookup_retry_max_backoff_ms",
                &self.lookup_retry_max_backoff_ms,
            )
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bootstrap_servers: String::from(DEFAULT_BOOTSTRAP_SERVER),
            writer_request_max_size: DEFAULT_REQUEST_MAX_SIZE,
            writer_acks: String::from(DEFAULT_ACKS),
            writer_retries: i32::MAX,
            writer_retry_backoff_ms: DEFAULT_WRITER_RETRY_BACKOFF_MS,
            writer_retry_max_backoff_ms: DEFAULT_WRITER_RETRY_MAX_BACKOFF_MS,
            writer_batch_size: DEFAULT_WRITER_BATCH_SIZE,
            writer_dynamic_batch_size_enabled: DEFAULT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED,
            writer_dynamic_batch_size_min: DEFAULT_WRITER_DYNAMIC_BATCH_SIZE_MIN,
            writer_bucket_no_key_assigner: NoKeyAssigner::Sticky,
            writer_dynamic_create_partition_enabled:
                DEFAULT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED,
            scanner_remote_log_prefetch_num: DEFAULT_PREFETCH_NUM,
            remote_file_download_thread_num: DEFAULT_DOWNLOAD_THREADS,
            filesystem_security_token_renewal_backoff_ms:
                DEFAULT_FILESYSTEM_SECURITY_TOKEN_RENEWAL_BACKOFF_MS,
            scanner_remote_log_read_concurrency: DEFAULT_SCANNER_REMOTE_LOG_READ_CONCURRENCY,
            scanner_io_tmp_dir: None,
            scanner_log_max_poll_records: DEFAULT_MAX_POLL_RECORDS,
            scanner_log_fetch_max_bytes: DEFAULT_SCANNER_LOG_FETCH_MAX_BYTES,
            scanner_log_fetch_min_bytes: DEFAULT_SCANNER_LOG_FETCH_MIN_BYTES,
            scanner_log_fetch_wait_max_time_ms: DEFAULT_SCANNER_LOG_FETCH_WAIT_MAX_TIME_MS,
            scanner_log_fetch_max_bytes_for_bucket: DEFAULT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
            scanner_log_check_crc: true,
            writer_batch_timeout_ms: DEFAULT_WRITER_BATCH_TIMEOUT_MS,
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence:
                DEFAULT_WRITER_RECOVER_ON_OUT_OF_ORDER_SEQUENCE,
            writer_max_inflight_requests_per_bucket:
                DEFAULT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET,
            writer_buffer_memory_size: DEFAULT_WRITER_BUFFER_MEMORY_SIZE,
            writer_buffer_wait_timeout_ms: DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS,
            writer_kv_backpressure_max_throttle_ms: DEFAULT_WRITER_KV_BACKPRESSURE_MAX_THROTTLE_MS,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            connection_max_idle_time_ms: DEFAULT_CONNECTION_MAX_IDLE_TIME_MS,
            security_protocol: String::from(DEFAULT_SECURITY_PROTOCOL),
            security_ssl_enabled: false,
            security_ssl_ca_path: None,
            security_ssl_certificate_path: None,
            security_ssl_key_path: None,
            security_ssl_enabled_protocols: String::from(DEFAULT_SSL_ENABLED_PROTOCOLS),
            security_ssl_endpoint_identification_algorithm: String::from(
                DEFAULT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM,
            ),
            security_sasl_mechanism: String::from(DEFAULT_SASL_MECHANISM),
            security_sasl_username: String::new(),
            security_sasl_password: String::new(),
            security_sasl_authorization_id: None,
            lookup_queue_size: 25600,
            lookup_max_batch_size: 128,
            lookup_batch_timeout_ms: 100,
            lookup_max_inflight_requests: 128,
            lookup_max_retries: i32::MAX,
            lookup_retry_backoff_ms: DEFAULT_LOOKUP_RETRY_BACKOFF_MS,
            lookup_retry_max_backoff_ms: DEFAULT_LOOKUP_RETRY_MAX_BACKOFF_MS,
        }
    }
}

impl Config {
    /// Returns true when the security protocol indicates SASL authentication
    /// should be performed. Matches Java's `SaslAuthenticationPlugin` which
    /// registers as `"sasl"` (case-insensitive).
    pub fn is_sasl_enabled(&self) -> bool {
        self.security_protocol.eq_ignore_ascii_case("sasl")
    }

    /// Returns true when the client authenticates with its TLS certificate, that is when the
    /// security protocol is `mTLS` (case-insensitive).
    pub fn is_mtls_enabled(&self) -> bool {
        self.security_protocol.eq_ignore_ascii_case("mTLS")
    }

    /// The TLS versions of `security_ssl_enabled_protocols`, as `(TLSv1.2, TLSv1.3)`.
    pub(crate) fn ssl_enabled_protocols(&self) -> Result<(bool, bool), String> {
        let (mut tls12, mut tls13) = (false, false);
        for protocol in self
            .security_ssl_enabled_protocols
            .split(',')
            .map(str::trim)
        {
            match protocol {
                "TLSv1.2" => tls12 = true,
                "TLSv1.3" => tls13 = true,
                _ => {
                    return Err(format!(
                        "security_ssl_enabled_protocols must list TLSv1.2, TLSv1.3 or both, \
                         but got '{}'",
                        self.security_ssl_enabled_protocols
                    ));
                }
            }
        }
        Ok((tls12, tls13))
    }

    /// Whether the server certificate must be valid for the host name the client connects to.
    pub(crate) fn ssl_checks_host_name(&self) -> bool {
        !self
            .security_ssl_endpoint_identification_algorithm
            .is_empty()
    }

    /// Validates security configuration. Returns `Ok(())` when the config is
    /// consistent, or an error message naming the wrong option. Does not read the
    /// certificate files.
    pub fn validate_security(&self) -> Result<(), String> {
        if !["PLAINTEXT", "SASL", "mTLS"]
            .iter()
            .any(|protocol| self.security_protocol.eq_ignore_ascii_case(protocol))
        {
            return Err(format!(
                "security_protocol must be 'PLAINTEXT', 'SASL' or 'mTLS', but got '{}'",
                self.security_protocol
            ));
        }
        self.validate_ssl()?;
        if !self.is_sasl_enabled() {
            return Ok(());
        }
        if !self.security_sasl_mechanism.eq_ignore_ascii_case("PLAIN") {
            return Err(format!(
                "Unsupported SASL mechanism: '{}'. Only 'PLAIN' is supported.",
                self.security_sasl_mechanism
            ));
        }
        if self.security_sasl_username.is_empty() {
            return Err(
                "security_sasl_username must be set when security_protocol is 'sasl'".to_string(),
            );
        }
        if self.security_sasl_password.is_empty() {
            return Err(
                "security_sasl_password must be set when security_protocol is 'sasl'".to_string(),
            );
        }
        for (name, value) in [
            (
                "security_sasl_username",
                self.security_sasl_username.as_str(),
            ),
            (
                "security_sasl_password",
                self.security_sasl_password.as_str(),
            ),
            (
                "security_sasl_authorization_id",
                self.security_sasl_authorization_id
                    .as_deref()
                    .unwrap_or_default(),
            ),
        ] {
            if value.contains('\0') {
                return Err(format!("{name} must not contain NUL bytes"));
            }
        }
        Ok(())
    }
    fn validate_ssl(&self) -> Result<(), String> {
        let paths = [
            ("security_ssl_ca_path", &self.security_ssl_ca_path),
            (
                "security_ssl_certificate_path",
                &self.security_ssl_certificate_path,
            ),
            ("security_ssl_key_path", &self.security_ssl_key_path),
        ];
        if !self.security_ssl_enabled {
            if self.is_mtls_enabled() {
                return Err(
                    "security_protocol 'mTLS' requires security_ssl_enabled to be true".to_string(),
                );
            }
            // A forgotten switch must not send the requests in plaintext.
            return match paths.iter().find(|(_, path)| path.is_some()) {
                Some((name, _)) => Err(format!(
                    "{name} is set, but security_ssl_enabled is false. Set \
                     security_ssl_enabled to true to connect over TLS."
                )),
                None => Ok(()),
            };
        }
        for (name, path) in paths {
            if path.as_deref().is_some_and(str::is_empty) {
                return Err(format!("{name} must not be empty"));
            }
        }
        if self.security_ssl_certificate_path.is_some() != self.security_ssl_key_path.is_some() {
            return Err(
                "security_ssl_certificate_path and security_ssl_key_path must be set together"
                    .to_string(),
            );
        }
        if self.is_mtls_enabled() && self.security_ssl_certificate_path.is_none() {
            return Err(
                "security_protocol 'mTLS' requires security_ssl_certificate_path and \
                 security_ssl_key_path"
                    .to_string(),
            );
        }
        self.ssl_enabled_protocols()?;
        // Only `https` is accepted: `ldaps` would check the same certificate entries.
        if !["", "https"].iter().any(|algorithm| {
            self.security_ssl_endpoint_identification_algorithm
                .eq_ignore_ascii_case(algorithm)
        }) {
            return Err(format!(
                "security_ssl_endpoint_identification_algorithm must be 'https' or empty, but \
                 got '{}'",
                self.security_ssl_endpoint_identification_algorithm
            ));
        }
        Ok(())
    }

    pub fn validate_scanner(&self) -> Result<(), String> {
        if self.scanner_remote_log_prefetch_num == 0 {
            return Err("scanner_remote_log_prefetch_num must be > 0".to_string());
        }
        if self.scanner_remote_log_read_concurrency == 0 {
            return Err("scanner_remote_log_read_concurrency must be > 0".to_string());
        }
        if self.remote_file_download_thread_num == 0 {
            return Err("remote_file_download_thread_num must be > 0".to_string());
        }
        if self.filesystem_security_token_renewal_backoff_ms == 0 {
            return Err("filesystem_security_token_renewal_backoff_ms must be > 0".to_string());
        }
        #[cfg(feature = "kv-snapshot")]
        if self.remote_file_download_thread_num > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(format!(
                "remote_file_download_thread_num must be <= {} with kv-snapshot enabled",
                tokio::sync::Semaphore::MAX_PERMITS
            ));
        }
        // scanner_log_max_poll_records: validation intentionally omitted to match Java behavior.
        // Java allows 0 — tracked in https://github.com/apache/fluss/issues/3068
        if self.scanner_log_fetch_min_bytes <= 0 {
            return Err("scanner_log_fetch_min_bytes must be > 0".to_string());
        }
        if self.scanner_log_fetch_max_bytes <= 0 {
            return Err("scanner_log_fetch_max_bytes must be > 0".to_string());
        }
        if self.scanner_log_fetch_max_bytes < self.scanner_log_fetch_min_bytes {
            return Err(
                "scanner_log_fetch_max_bytes must be >= scanner_log_fetch_min_bytes".to_string(),
            );
        }
        if self.scanner_log_fetch_wait_max_time_ms < 0 {
            return Err("scanner_log_fetch_wait_max_time_ms must be >= 0".to_string());
        }
        if self.scanner_log_fetch_max_bytes_for_bucket <= 0 {
            return Err("scanner_log_fetch_max_bytes_for_bucket must be > 0".to_string());
        }
        if self.scanner_log_fetch_max_bytes_for_bucket > self.scanner_log_fetch_max_bytes {
            return Err(
                "scanner_log_fetch_max_bytes_for_bucket must be <= scanner_log_fetch_max_bytes"
                    .to_string(),
            );
        }
        Ok(())
    }

    pub fn validate_lookup(&self) -> Result<(), String> {
        if self.lookup_queue_size == 0 {
            return Err("lookup_queue_size must be > 0".to_string());
        }
        if self.lookup_max_batch_size == 0 {
            return Err("lookup_max_batch_size must be > 0".to_string());
        }
        if self.lookup_max_inflight_requests == 0 {
            return Err("lookup_max_inflight_requests must be > 0".to_string());
        }
        if self.lookup_retry_backoff_ms > self.lookup_retry_max_backoff_ms {
            return Err(
                "lookup_retry_backoff_ms must be <= lookup_retry_max_backoff_ms".to_string(),
            );
        }
        Ok(())
    }

    pub fn validate_writer(&self) -> Result<(), String> {
        if self.writer_request_max_size <= 0 {
            return Err("writer_request_max_size must be > 0".to_string());
        }
        if self.writer_batch_size <= 0 {
            return Err("writer_batch_size must be > 0".to_string());
        }
        if self.writer_batch_timeout_ms < 0 {
            return Err("writer_batch_timeout_ms must be >= 0".to_string());
        }
        if self.writer_max_inflight_requests_per_bucket == 0 {
            return Err("writer_max_inflight_requests_per_bucket must be > 0".to_string());
        }
        if self.writer_buffer_memory_size == 0 {
            return Err("writer_buffer_memory_size must be > 0".to_string());
        }
        if self.writer_batch_size > self.writer_request_max_size {
            return Err("writer_batch_size must be <= writer_request_max_size".to_string());
        }
        if self.writer_batch_size as usize > self.writer_buffer_memory_size {
            return Err("writer_batch_size must be <= writer_buffer_memory_size".to_string());
        }
        if self.writer_dynamic_batch_size_min <= 0 {
            return Err("writer_dynamic_batch_size_min must be > 0".to_string());
        }
        if self.writer_dynamic_batch_size_min > self.writer_batch_size {
            return Err("writer_dynamic_batch_size_min must be <= writer_batch_size".to_string());
        }
        // idempotence checks
        if !self.writer_enable_idempotence {
            return Ok(());
        }
        let acks_is_all = self.writer_acks.eq_ignore_ascii_case("all") || self.writer_acks == "-1";
        if !acks_is_all {
            return Err(format!(
                "Idempotent writes require acks='all' (-1), but got acks='{}'",
                self.writer_acks
            ));
        }
        if self.writer_retries <= 0 {
            return Err(format!(
                "Idempotent writes require retries > 0, but got retries={}",
                self.writer_retries
            ));
        }
        if self.writer_max_inflight_requests_per_bucket
            > MAX_IN_FLIGHT_REQUESTS_PER_BUCKET_FOR_IDEMPOTENCE
        {
            return Err(format!(
                "Idempotent writes require max-inflight-requests-per-bucket <= {}, but got {}",
                MAX_IN_FLIGHT_REQUESTS_PER_BUCKET_FOR_IDEMPOTENCE,
                self.writer_max_inflight_requests_per_bucket
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_filesystem_security_token_renewal_backoff_config() {
        let default = Config::parse_from(["fluss"]);
        assert_eq!(default.filesystem_security_token_renewal_backoff_ms, 30_000);
        let mut config = Config::parse_from([
            "fluss",
            "--filesystem-security-token-renewal-backoff-ms",
            "2500",
        ]);
        assert_eq!(config.filesystem_security_token_renewal_backoff_ms, 2500);
        assert!(config.validate_scanner().is_ok());

        config.filesystem_security_token_renewal_backoff_ms = 0;
        assert_eq!(
            config.validate_scanner().unwrap_err(),
            "filesystem_security_token_renewal_backoff_ms must be > 0"
        );
    }

    #[test]
    fn test_default_is_not_sasl() {
        let config = Config::default();
        assert!(!config.is_sasl_enabled());
        assert!(config.validate_security().is_ok());
    }

    #[test]
    fn test_sasl_config_from_cli_and_json() {
        for authorization_id in [None, Some(""), Some("用户")] {
            let mut args = vec![
                "fluss",
                "--security-protocol=sasl",
                "--security-sasl-username=gateway",
                "--security-sasl-password=secret",
            ];
            if let Some(id) = authorization_id {
                args.extend(["--security-sasl-authorization-id", id]);
            }
            let config = Config::try_parse_from(args).unwrap();
            assert!(config.is_sasl_enabled());

            let mut json = serde_json::to_value(&config).unwrap();
            assert_eq!(json["security_sasl_username"], "gateway");
            assert_eq!(
                json["security_sasl_authorization_id"],
                serde_json::json!(authorization_id)
            );
            assert!(json.get("security_sasl_password").is_none());

            json["security_sasl_password"] = config.security_sasl_password.into();
            if authorization_id.is_none() {
                // Older configurations omit the authorization ID.
                json.as_object_mut()
                    .unwrap()
                    .remove("security_sasl_authorization_id");
            }
            let restored: Config = serde_json::from_value(json).unwrap();
            assert_eq!(
                restored.security_sasl_authorization_id.as_deref(),
                authorization_id
            );
            assert!(restored.validate_security().is_ok());
        }
    }

    #[test]
    fn test_sasl_debug_redacts_credentials() {
        let config = Config {
            security_sasl_username: "gateway-private".to_string(),
            security_sasl_password: "password-private".to_string(),
            security_sasl_authorization_id: Some("user-private".to_string()),
            ..Config::default()
        };
        let debug = format!("{config:?}");
        for value in ["gateway-private", "password-private", "user-private"] {
            assert!(!debug.contains(value));
        }
    }

    #[test]
    fn test_sasl_enabled_case_insensitive() {
        let config = Config {
            security_protocol: "SASL".to_string(),
            security_sasl_username: "admin".to_string(),
            security_sasl_password: "secret".to_string(),
            ..Config::default()
        };
        assert!(config.is_sasl_enabled());
        assert!(config.validate_security().is_ok());
    }

    #[test]
    fn test_sasl_invalid_credentials() {
        let missing = "must be set when security_protocol is 'sasl'";
        let nul = "must not contain NUL bytes";
        let invalid = "private\0value";
        for (username, password, authorization_id, field, reason) in [
            ("", "secret", None, "username", missing),
            ("admin", "", None, "password", missing),
            (invalid, "secret", None, "username", nul),
            ("admin", invalid, None, "password", nul),
            ("admin", "secret", Some(invalid), "authorization_id", nul),
        ] {
            let config = Config {
                security_protocol: "sasl".to_string(),
                security_sasl_username: username.to_string(),
                security_sasl_password: password.to_string(),
                security_sasl_authorization_id: authorization_id.map(str::to_string),
                ..Config::default()
            };
            assert_eq!(
                config.validate_security(),
                Err(format!("security_sasl_{field} {reason}"))
            );
        }
    }

    #[test]
    fn test_sasl_unsupported_mechanism() {
        let config = Config {
            security_protocol: "sasl".to_string(),
            security_sasl_mechanism: "SCRAM-SHA-256".to_string(),
            security_sasl_username: "admin".to_string(),
            security_sasl_password: "secret".to_string(),
            ..Config::default()
        };
        assert!(config.validate_security().is_err());
    }

    #[test]
    fn test_unknown_security_protocol_rejected() {
        for protocol in ["", "ssl", "sasl_ssl", "mtls2"] {
            let config = Config {
                security_protocol: protocol.to_string(),
                ..Config::default()
            };
            let error = config.validate_security().unwrap_err();
            assert!(error.contains("security_protocol"), "{error}");
        }
    }

    fn tls_config() -> Config {
        Config {
            security_ssl_enabled: true,
            ..Config::default()
        }
    }

    fn mtls_config() -> Config {
        Config {
            security_protocol: "mTLS".to_string(),
            security_ssl_certificate_path: Some("client.crt".to_string()),
            security_ssl_key_path: Some("client.key".to_string()),
            ..tls_config()
        }
    }

    #[test]
    fn test_tls_config_valid() {
        let sasl_over_tls = Config {
            security_protocol: "sasl".to_string(),
            security_sasl_username: "admin".to_string(),
            security_sasl_password: "secret".to_string(),
            ..tls_config()
        };
        let mtls_upper_case = Config {
            security_protocol: "MTLS".to_string(),
            ..mtls_config()
        };
        let with_ca_and_options = Config {
            security_ssl_ca_path: Some("ca.crt".to_string()),
            security_ssl_enabled_protocols: " TLSv1.3 ".to_string(),
            security_ssl_endpoint_identification_algorithm: String::new(),
            ..tls_config()
        };
        let https_upper_case = Config {
            security_ssl_endpoint_identification_algorithm: "HTTPS".to_string(),
            ..tls_config()
        };
        for config in [
            tls_config(),
            sasl_over_tls,
            mtls_config(),
            mtls_upper_case,
            with_ca_and_options,
            https_upper_case,
        ] {
            assert_eq!(config.validate_security(), Ok(()), "{config:?}");
        }
        assert!(mtls_config().is_mtls_enabled());
        assert_eq!(tls_config().ssl_enabled_protocols(), Ok((true, true)));
    }

    #[test]
    fn test_tls_config_invalid() {
        for (config, option) in [
            (
                Config {
                    security_ssl_key_path: None,
                    ..mtls_config()
                },
                "security_ssl_key_path",
            ),
            (
                Config {
                    security_protocol: "PLAINTEXT".to_string(),
                    security_ssl_certificate_path: None,
                    ..mtls_config()
                },
                "security_ssl_certificate_path",
            ),
            (
                Config {
                    security_ssl_certificate_path: None,
                    security_ssl_key_path: None,
                    ..mtls_config()
                },
                "security_ssl_certificate_path",
            ),
            (
                Config {
                    security_ssl_enabled: false,
                    ..mtls_config()
                },
                "security_ssl_enabled",
            ),
            (
                Config {
                    security_ssl_ca_path: Some(String::new()),
                    ..tls_config()
                },
                "security_ssl_ca_path",
            ),
            (
                Config {
                    security_ssl_enabled_protocols: "TLSv1.1".to_string(),
                    ..tls_config()
                },
                "security_ssl_enabled_protocols",
            ),
            (
                Config {
                    security_ssl_enabled_protocols: "TLSv1.2,".to_string(),
                    ..tls_config()
                },
                "security_ssl_enabled_protocols",
            ),
            (
                Config {
                    security_ssl_endpoint_identification_algorithm: "ldaps".to_string(),
                    ..tls_config()
                },
                "security_ssl_endpoint_identification_algorithm",
            ),
        ] {
            let error = config.validate_security().unwrap_err();
            assert!(error.contains(option), "{option}: {error}");
        }
    }

    #[test]
    fn test_tls_paths_require_tls_enabled() {
        for (name, config) in [
            (
                "security_ssl_ca_path",
                Config {
                    security_ssl_ca_path: Some("ca.crt".to_string()),
                    ..Config::default()
                },
            ),
            (
                "security_ssl_certificate_path",
                Config {
                    security_ssl_certificate_path: Some("client.crt".to_string()),
                    security_ssl_key_path: Some("client.key".to_string()),
                    ..Config::default()
                },
            ),
            (
                "security_ssl_key_path",
                Config {
                    security_ssl_key_path: Some("client.key".to_string()),
                    ..Config::default()
                },
            ),
        ] {
            let error = config.validate_security().unwrap_err();
            assert!(error.contains(name), "{error}");
            assert!(error.contains("security_ssl_enabled is false"), "{error}");
        }
    }

    #[test]
    fn test_tls_config_from_cli_and_json() {
        let config = Config::try_parse_from([
            "fluss",
            "--security-protocol=mTLS",
            "--security-ssl-enabled",
            "true",
            "--security-ssl-ca-path=ca.crt",
            "--security-ssl-certificate-path=client.crt",
            "--security-ssl-key-path=client.key",
            "--security-ssl-enabled-protocols=TLSv1.3",
            "--security-ssl-endpoint-identification-algorithm=",
        ])
        .unwrap();
        assert_eq!(config.validate_security(), Ok(()));
        assert_eq!(config.ssl_enabled_protocols(), Ok((false, true)));
        assert!(!config.ssl_checks_host_name());
        let mut json = serde_json::to_value(&config).unwrap();
        json["security_sasl_password"] = "".into();
        let restored: Config = serde_json::from_value(json).unwrap();
        assert_eq!(format!("{restored:?}"), format!("{config:?}"));
        let debug = format!("{config:?}");
        for value in ["ca.crt", "client.crt", "client.key", "TLSv1.3"] {
            assert!(debug.contains(value), "{debug}");
        }

        let disabled =
            Config::try_parse_from(["fluss", "--security-ssl-enabled", "false"]).unwrap();
        assert!(!disabled.security_ssl_enabled);
        assert!(!Config::default().security_ssl_enabled);
        assert!(Config::default().ssl_checks_host_name());
    }

    #[test]
    fn test_scanner_defaults_valid() {
        let config = Config::default();
        assert!(config.validate_scanner().is_ok());
    }

    #[test]
    fn test_scanner_remote_log_prefetch_num_zero() {
        let config = Config {
            scanner_remote_log_prefetch_num: 0,
            ..Config::default()
        };
        assert!(config.validate_scanner().is_err());
    }

    #[test]
    fn test_scanner_remote_log_read_concurrency_zero() {
        let config = Config {
            scanner_remote_log_read_concurrency: 0,
            ..Config::default()
        };
        assert!(config.validate_scanner().is_err());
    }

    #[test]
    fn test_remote_file_download_thread_num_zero() {
        let config = Config {
            remote_file_download_thread_num: 0,
            ..Config::default()
        };
        assert!(config.validate_scanner().is_err());
    }

    #[test]
    #[cfg(feature = "kv-snapshot")]
    fn test_remote_file_download_thread_num_upper_bound() {
        let mut config = Config {
            remote_file_download_thread_num: tokio::sync::Semaphore::MAX_PERMITS,
            ..Config::default()
        };
        assert!(config.validate_scanner().is_ok());
        config.remote_file_download_thread_num += 1;
        assert!(config.validate_scanner().is_err());
    }

    #[test]
    fn test_scanner_fetch_invalid_ranges() {
        let config = Config {
            scanner_log_fetch_min_bytes: 2,
            scanner_log_fetch_max_bytes: 1,
            ..Config::default()
        };
        assert!(config.validate_scanner().is_err());
    }

    #[test]
    fn test_lookup_zero_capacity_rejected() {
        for (queue_size, max_batch_size, max_inflight, expected) in [
            (0, 128, 128, "lookup_queue_size must be > 0"),
            (25600, 0, 128, "lookup_max_batch_size must be > 0"),
            (25600, 128, 0, "lookup_max_inflight_requests must be > 0"),
            (0, 0, 0, "lookup_queue_size must be > 0"),
        ] {
            let config = Config {
                lookup_queue_size: queue_size,
                lookup_max_batch_size: max_batch_size,
                lookup_max_inflight_requests: max_inflight,
                ..Config::default()
            };
            assert_eq!(config.validate_lookup(), Err(expected.to_string()));
        }
    }

    #[test]
    fn test_lookup_positive_capacity_valid() {
        assert!(Config::default().validate_lookup().is_ok());
        let config = Config {
            lookup_queue_size: 1,
            lookup_max_batch_size: 1,
            lookup_max_inflight_requests: 1,
            lookup_batch_timeout_ms: 0,
            ..Config::default()
        };
        assert!(config.validate_lookup().is_ok());
    }

    #[test]
    fn test_lookup_retry_backoff_bounds() {
        assert!(Config::default().validate_lookup().is_ok());
        for (initial_ms, max_ms, valid) in [(0, 0, true), (1000, 1000, true), (100, 10, false)] {
            let config = Config {
                lookup_retry_backoff_ms: initial_ms,
                lookup_retry_max_backoff_ms: max_ms,
                ..Config::default()
            };
            assert_eq!(config.validate_lookup().is_ok(), valid);
        }
    }

    #[test]
    fn test_scanner_fetch_negative_wait() {
        let config = Config {
            scanner_log_fetch_wait_max_time_ms: -1,
            ..Config::default()
        };
        assert!(config.validate_scanner().is_err());
    }

    #[test]
    fn test_writer_dynamic_create_partition_enabled_from_cli() {
        let parse = |args: &[&str]| {
            Config::try_parse_from(std::iter::once("fluss").chain(args.iter().copied()))
                .expect("parse")
                .writer_dynamic_create_partition_enabled
        };
        assert!(parse(&[]));
        assert!(!parse(&[
            "--writer-dynamic-create-partition-enabled",
            "false"
        ]));
        assert!(parse(&["--writer-dynamic-create-partition-enabled=true"]));
    }

    #[test]
    fn test_writer_recover_on_out_of_order_sequence_config() {
        let parse = |args: &[&str]| {
            Config::try_parse_from(std::iter::once("fluss").chain(args.iter().copied()))
                .expect("parse")
                .writer_recover_on_out_of_order_sequence
        };
        assert!(!parse(&[]));
        assert!(parse(&[
            "--writer-recover-on-out-of-order-sequence",
            "true"
        ]));
        assert!(!parse(&["--writer-recover-on-out-of-order-sequence=false"]));

        let mut value = serde_json::to_value(Config::default()).expect("serialize config");
        let obj = value.as_object_mut().expect("config object");
        obj.insert("security_sasl_password".to_string(), "".into());
        obj.remove("writer_recover_on_out_of_order_sequence");
        let legacy: Config = serde_json::from_value(value.clone()).expect("deserialize legacy");
        assert!(!legacy.writer_recover_on_out_of_order_sequence);

        for expected in [true, false] {
            value.as_object_mut().expect("config object").insert(
                "writer_recover_on_out_of_order_sequence".to_string(),
                expected.into(),
            );
            let parsed: Config = serde_json::from_value(value.clone()).expect("deserialize config");
            assert_eq!(parsed.writer_recover_on_out_of_order_sequence, expected);
        }
    }

    #[test]
    fn test_scanner_log_check_crc_from_cli() {
        let parse = |args: &[&str]| {
            Config::try_parse_from(std::iter::once("fluss").chain(args.iter().copied()))
                .expect("parse")
                .scanner_log_check_crc
        };
        assert!(parse(&[]));
        assert!(!parse(&["--scanner-log-check-crc", "false"]));
        assert!(parse(&["--scanner-log-check-crc=true"]));
    }

    #[test]
    fn test_writer_defaults_valid() {
        let config = Config::default();
        assert!(config.validate_writer().is_ok());
    }

    #[test]
    fn test_writer_request_max_size_zero() {
        let config = Config {
            writer_request_max_size: 0,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_writer_batch_size_zero() {
        let config = Config {
            writer_batch_size: 0,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_writer_batch_timeout_negative() {
        let config = Config {
            writer_batch_timeout_ms: -1,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_writer_max_inflight_requests_per_bucket_zero() {
        let config = Config {
            writer_max_inflight_requests_per_bucket: 0,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_writer_buffer_memory_size_zero() {
        let config = Config {
            writer_buffer_memory_size: 0,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_writer_batch_size_exceeds_request_max_size() {
        let config = Config {
            writer_batch_size: 20 * 1024 * 1024,
            writer_request_max_size: 10 * 1024 * 1024,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_writer_batch_size_exceeds_buffer_memory_size() {
        let config = Config {
            writer_batch_size: 128 * 1024 * 1024,
            writer_buffer_memory_size: 64 * 1024 * 1024,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_idempotence_disabled_skips_validation() {
        let config = Config {
            writer_enable_idempotence: false,
            writer_acks: "0".to_string(),
            writer_retries: 0,
            writer_max_inflight_requests_per_bucket: 100,
            ..Config::default()
        };
        assert!(config.validate_writer().is_ok());
    }

    #[test]
    fn test_idempotence_requires_acks_all() {
        let config = Config {
            writer_enable_idempotence: true,
            writer_acks: "1".to_string(),
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_idempotence_requires_retries() {
        let config = Config {
            writer_enable_idempotence: true,
            writer_retries: 0,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }

    #[test]
    fn test_idempotence_requires_bounded_inflight() {
        let config = Config {
            writer_enable_idempotence: true,
            writer_max_inflight_requests_per_bucket: 10,
            ..Config::default()
        };
        assert!(config.validate_writer().is_err());
    }
}
