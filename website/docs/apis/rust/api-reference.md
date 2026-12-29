---
sidebar_position: 2
---
# API Reference

Complete API reference for the Fluss Rust client.

## `Config`

| Field                                 | Type            | Default            | Description                                                                          |
|---------------------------------------|-----------------|--------------------|--------------------------------------------------------------------------------------|
| `bootstrap_servers`                   | `String`        | `"127.0.0.1:9123"` | Coordinator server address                                                           |
| `writer_request_max_size`             | `i32`           | `10485760` (10 MB) | Maximum request size in bytes                                                        |
| `writer_acks`                         | `String`        | `"all"`            | Acknowledgment setting (`"all"` waits for all replicas)                              |
| `writer_retries`                      | `i32`           | `i32::MAX`         | Maximum number of retries for retriable write errors; must be greater than `0` when `writer_enable_idempotence` is `true` |
| `writer_enable_idempotence` | `bool` | `true` | Deduplicate retried batches using a writer ID and per-bucket sequence numbers. |
| `writer_max_inflight_requests_per_bucket` | `usize` | `5` | Maximum concurrent requests per bucket for idempotent writes. |
| `writer_retry_backoff_ms` | `u64` | `100` | Initial delay in ms before retrying a batch rejected with a retriable error. |
| `writer_retry_max_backoff_ms` | `u64` | `1000` | Exponential backoff cap in ms **before** ±20% jitter. With the default cap of 1,000 ms, the actual delay can approach 1,200 ms. |
| `writer_buffer_memory_size` | `usize` | `67108864` | Write buffer in bytes shared across the connection (64 MiB). Must fit at least one batch. |
| `writer_buffer_wait_timeout_ms` | `u64` | `u64::MAX` | Maximum wait for free buffer space in ms. Zero fails immediately if full. |
| `writer_batch_size`                   | `i32`           | `2097152` (2 MB)   | Batch size for writes in bytes. Upper bound when dynamic sizing is on; fixed batch size when off. |
| `writer_dynamic_batch_size_enabled`   | `bool`          | `true`             | Enable per-table dynamic batch sizing: target grows 10% above 80% fill, shrinks 5% below 50%, clamped to `[writer_dynamic_batch_size_min, writer_batch_size]` |
| `writer_dynamic_batch_size_min`       | `i32`           | `262144` (256 KB)  | Lower bound for the dynamic batch size estimator (ignored when `writer_dynamic_batch_size_enabled` is `false`) |
| `writer_batch_timeout_ms`             | `i64`           | `100`              | Maximum time in ms to wait for a writer batch to fill up before sending              |
| `writer_kv_backpressure_max_throttle_ms` | `u64`         | `3000`             | Maximum per-bucket KV backpressure throttle in milliseconds                          |
| `writer_bucket_no_key_assigner`       | `NoKeyAssigner` | `sticky`           | Bucket assignment strategy for tables without bucket keys: `sticky` or `round_robin` |
| `writer_dynamic_create_partition_enabled` | `bool`     | `true`             | Create a partition that a write targets but that does not exist yet. When `false`, such writes fail with `PartitionNotExists` |
| `writer_recover_on_out_of_order_sequence` | `bool`     | `false`            | Recover an idempotent writer with a new writer ID when an idle bucket's state expires (`OutOfOrderSequenceException`); requires idempotence enabled. See [Writer ID Recovery](#writer-id-recovery) |
| `scanner_remote_log_prefetch_num`     | `usize`         | `4`                | Number of remote log segments to prefetch                                            |
| `remote_file_download_thread_num`     | `usize`         | `3`                | Number of threads for remote log downloads                                           |
| `filesystem_security_token_renewal_backoff_ms` | `u64` | `30000` | Positive retry delay in milliseconds after a failed filesystem token renewal. Until the first token is obtained, the delay is capped at 5 seconds for all errors. |
| `scanner_remote_log_read_concurrency` | `usize`         | `4`                | Streaming read concurrency within a remote log file                                  |
| `scanner_io_tmp_dir`                  | `Option<String>` | `None`            | Parent for remote log downloads; `None` uses the OS temporary directory plus `/fluss`              |
| `scanner_log_max_poll_records`        | `usize`         | `500`              | Maximum number of records returned in a single poll()                                |
| `scanner_log_fetch_max_bytes`         | `i32`           | `16777216` (16 MB) | Maximum bytes per fetch response for LogScanner                                      |
| `scanner_log_fetch_min_bytes`         | `i32`           | `1`                | Minimum bytes the server must accumulate before returning a fetch response           |
| `scanner_log_fetch_wait_max_time_ms`  | `i32`           | `500`              | Maximum time (ms) the server may wait to satisfy min-bytes                           |
| `scanner_log_fetch_max_bytes_for_bucket`| `i32`         | `1048576` (1 MB)   | Maximum bytes per fetch response per bucket for LogScanner                           |
| `scanner_log_check_crc`               | `bool`          | `true`             | Check the CRC of fetched log batches, so a corrupted batch fails the scan. Batches the server projected are not checked |
| `lookup_queue_size`                   | `usize`         | `25600`            | Send queue capacity; new lookups wait when it is full. Each bucket also holds up to this many lookups while waiting for a leader; additional lookups for that bucket fail immediately with a buffer exhaustion error |
| `lookup_max_batch_size`               | `usize`         | `128`              | Maximum number of lookups merged into one request                                    |
| `lookup_batch_timeout_ms`             | `u64`           | `100`              | Maximum time in ms a lookup waits for its batch to fill                              |
| `lookup_max_inflight_requests`        | `usize`         | `128`              | Maximum number of unacknowledged lookup requests                                     |
| `lookup_max_retries`                  | `i32`           | `i32::MAX`         | Maximum number of times a lookup is resent after a retriable error. Waiting for a bucket's leader is not a retry, so this is not a lookup timeout |
| `lookup_retry_backoff_ms`             | `u64`           | `100`              | Initial delay in ms before a lookup that failed with a retriable error is resent, doubling with each retry of that lookup; also before a bucket without a known leader is refreshed again, doubling with each refresh of that bucket and shared by its lookups. ±20% jitter; `0` resends and refreshes immediately |
| `lookup_retry_max_backoff_ms`         | `u64`           | `1000`             | Cap in ms for the lookup retry delay and the refresh delay of a bucket without a known leader, applied before jitter; must be >= `lookup_retry_backoff_ms` |
| `connect_timeout_ms`                  | `u64`           | `15000`            | Connection establishment timeout in milliseconds, including TCP connect, TLS handshake, API negotiation and authentication |
| `connection_max_idle_time_ms`         | `u64`           | `600000` (10 min)  | Idle cached connections are closed after this many milliseconds, failing the requests still waiting on them with a retriable error; `0` disables closing idle connections |
| `security_protocol`                   | `String`        | `"PLAINTEXT"`      | `PLAINTEXT` (default), `sasl` for SASL auth, or `mTLS` to authenticate with the client certificate. Other values are rejected |
| `security_sasl_mechanism`             | `String`        | `"PLAIN"`          | SASL mechanism (only `PLAIN` is supported)                                           |
| `security_sasl_username`              | `String`        | (empty)            | SASL username (required when protocol is `sasl`)                                     |
| `security_sasl_password`              | `String`        | (empty)            | SASL password (required when protocol is `sasl`)                                     |
| `security_sasl_authorization_id`       | `Option<String>` | `None`            | SASL/PLAIN effective user; requires a server-side proxy grant. Unset or empty uses the authenticated user |
| `security_ssl_enabled`                 | `bool`           | `false`           | Connect over TLS. Must match the server listener                                     |
| `security_ssl_ca_path`                 | `Option<String>` | `None`            | PEM file with the CA certificates that sign the server certificates. Unset uses the system trust store |
| `security_ssl_certificate_path`        | `Option<String>` | `None`            | PEM file with the client certificate chain, for mTLS. Set together with `security_ssl_key_path` |
| `security_ssl_key_path`                | `Option<String>` | `None`            | PEM file with one unencrypted PKCS#8 client private key (`BEGIN PRIVATE KEY`), for mTLS |
| `security_ssl_enabled_protocols`       | `String`         | `"TLSv1.2,TLSv1.3"` | Comma-separated TLS versions the client accepts: `TLSv1.2`, `TLSv1.3` or both     |
| `security_ssl_endpoint_identification_algorithm` | `String` | `"https"`       | `https` checks that the server certificate is valid for the host name or IP address the client connects to. Empty skips that check; the certificate chain is still verified |

### Writer ID Recovery

When `writer_recover_on_out_of_order_sequence` is `true` (and `writer_enable_idempotence` is `true`), the writer can allocate a new writer ID and replay pending batches when the next batch of a previously acknowledged bucket is rejected with `OutOfOrderSequenceException` (for example after idle writer state expires on the server).

- **Recovery requires a known delivery outcome.** Only a bucket-level rejection of the next expected sequence can start recovery. A later batch's acknowledgement cannot confirm an earlier rejected batch. A retriable write RPC that might still reach the server (such as a timeout) continues retrying under the original writer ID, but permanently prevents future writer ID rotation even if a retry succeeds.
- **Tail sequence reclamation and non-retriable bucket errors.** Pre-send failures, `DiskWriteLocked`, and `HistoricalPartitionThrottled` fail only that batch when the rejected tail sequence can be reclaimed (no prior uncertain attempt and no later batch sequenced on that bucket); if retries are exhausted and tail reclamation is impossible, the shared writer stops fatally. Non-retriable bucket errors without a prior uncertain attempt also fail only that batch: proven pre-append rejections (such as `RecordTooLargeException`) adjust sequences on that bucket, whereas unprovable server errors (such as `UnknownServerError`) do not roll back the sequence.
- **Dropped tables and replaced partition IDs.** Pending writes aborted for a dropped table fail with `TableNotExist`, and retries targeting a replaced partition ID fail with `PartitionNotExists`. Other writes can continue, but aborting a sequenced batch for a dropped table permanently prevents future writer ID rotation without stopping the writer immediately.
- **Check where a routing error occurred.** If the client reports `InvalidBucketRouting` before sending fresh records because the bucket count changed, retry those records with the same writer. If the server returns `InvalidBucketRouting`, the shared writer stops.
- **A fatal error stops writes to every table on the same `FlussConnection`.** Fatal failures include server-side `InvalidBucketRouting`, non-reclaimable exhausted retriable errors, terminal request-level failures other than a reclaimable `DiskWriteLocked` or `HistoricalPartitionThrottled`, failures after an uncertain attempt, and unrecoverable out-of-order errors. Open a new `FlussConnection` to resume writing and avoid blindly replaying records whose delivery outcome is unknown:

| Write state when fatal error occurs | Reported result |
|---|---|
| Triggering write, or sequence-rejected write awaiting a failed recovery | Original triggering / recovery error |
| Explicit acknowledgement in the same response | `Ok(())` |
| Non-retriable bucket rejection before append, with no earlier uncertain attempt | The bucket's own API error, even if retries remain |
| `DiskWriteLocked` or `HistoricalPartitionThrottled` with retries exhausted and no earlier uncertain attempt | The write's own API error |
| Aborted in-flight or previously retried sibling write | Non-retriable `Error::WriterClosed` (cause + delivery outcome unknown) |
| Unsent queued write or subsequent new write | Non-retriable `Error::WriterClosed` (cause + write was not sent) |

If an earlier attempt timed out, a final rejection cannot rule out an append during that earlier attempt.
- **Check each write** using the returned future. `flush()` waits for pending batches to finish without reporting individual batch errors.

```rust
let config = Config {
    bootstrap_servers: "127.0.0.1:9123".to_string(),
    writer_enable_idempotence: true,
    writer_recover_on_out_of_order_sequence: true,
    ..Default::default()
};
let conn = FlussConnection::new(config).await?;
let table = conn.get_table(&table_path).await?;
let writer = table.new_append()?.create_writer()?;
let ack = writer.append(&row)?;
writer.flush().await?;
ack.await?;
```

## `FlussConnection`

| Method                                                                        | Description                                    |
|-------------------------------------------------------------------------------|------------------------------------------------|
| `async fn new(config: Config) -> Result<Self>`                                | Create a new connection to a Fluss cluster     |
| `fn get_admin(&self) -> Result<Arc<FlussAdmin>>`                              | Get the admin interface for cluster management |
| `async fn get_table(&self, table_path: &TablePath) -> Result<FlussTable<'_>>` | Get a table for read/write operations          |
| `fn config(&self) -> &Config`                                                 | Get a reference to the connection config       |

## `FlussAdmin`

### Database Operations

| Method                                                                                                                       | Description                |
|------------------------------------------------------------------------------------------------------------------------------|----------------------------|
| `async fn create_database(&self, name: &str, descriptor: Option<&DatabaseDescriptor>, ignore_if_exists: bool) -> Result<()>` | Create a database          |
| `async fn drop_database(&self, name: &str, ignore_if_not_exists: bool, cascade: bool) -> Result<()>`                         | Drop a database            |
| `async fn list_databases(&self) -> Result<Vec<String>>`                                                                      | List all databases         |
| `async fn database_exists(&self, name: &str) -> Result<bool>`                                                                | Check if a database exists |
| `async fn get_database_info(&self, name: &str) -> Result<DatabaseInfo>`                                                      | Get database metadata      |

### Table Operations

| Method                                                                                                                     | Description                                                                 |
|----------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| `async fn create_table(&self, table_path: &TablePath, descriptor: &TableDescriptor, ignore_if_exists: bool) -> Result<()>` | Create a table                                                              |
| `async fn drop_table(&self, table_path: &TablePath, ignore_if_not_exists: bool) -> Result<()>`                             | Drop a table                                                                |
| `async fn get_table_info(&self, table_path: &TablePath) -> Result<TableInfo>`                                              | Get table metadata                                                          |
| `async fn alter_table(&self, table_path: &TablePath, ignore_if_not_exists: bool, changes: AlterTableChanges) -> Result<()>` | Apply table changes. |
| `async fn get_table_stats(&self, table_id: TableId, buckets_req: Vec<BucketStatsRequest>, target_columns: Vec<i32>) -> Result<TableStats>` | Request statistics for selected buckets and columns. |
| `async fn get_table_schema(&self, table_path: &TablePath, schema_id: Option<i32>) -> Result<SchemaInfo>`                   | Get a table's schema by id, or the latest schema when `schema_id` is `None` |
| `async fn list_tables(&self, database_name: &str) -> Result<Vec<String>>`                                                  | List tables in a database                                                   |
| `async fn table_exists(&self, table_path: &TablePath) -> Result<bool>`                                                     | Check if a table exists                                                     |

### Partition Operations

| Method                                                                                                                               | Description                     |
|--------------------------------------------------------------------------------------------------------------------------------------|---------------------------------|
| `async fn list_partition_infos(&self, table_path: &TablePath) -> Result<Vec<PartitionInfo>>`                                         | List all partitions             |
| `async fn list_partition_infos_with_spec(&self, table_path: &TablePath, spec: Option<&PartitionSpec>) -> Result<Vec<PartitionInfo>>` | List partitions matching a spec |
| `async fn create_partition(&self, table_path: &TablePath, spec: &PartitionSpec, ignore_if_exists: bool) -> Result<()>`               | Create a partition              |
| `async fn drop_partition(&self, table_path: &TablePath, spec: &PartitionSpec, ignore_if_not_exists: bool) -> Result<()>`             | Drop a partition                |

### Offset Operations

| Method                                                                                                                                                           |  Description                          |
|------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------|
| `async fn list_offsets(&self, table_path: &TablePath, bucket_ids: &[i32], offset_spec: OffsetSpec) -> Result<HashMap<i32, i64>>`                                 | Get offsets for buckets               |
| `async fn list_partition_offsets(&self, table_path: &TablePath, partition_name: &str, bucket_ids: &[i32], offset_spec: OffsetSpec) -> Result<HashMap<i32, i64>>` | Get offsets for a partition's buckets |

### KV Snapshot Operations

| Method | Description |
| --- | --- |
| `get_latest_kv_snapshots(table_path, partition_name).await` | Find the latest [snapshot per bucket](./example/primary-key-tables.md#reading-a-kv-snapshot). Pass `None` for a non-partitioned table. |
| `list_kv_snapshots(table_id, partition_id).await` | List active snapshots. |
| `get_kv_snapshot_metadata(table_id, partition_id, bucket_id, snapshot_id).await` | Get metadata for one snapshot. |

### Lake Operations

| Method                                                                                     |  Description                 |
|--------------------------------------------------------------------------------------------|------------------------------|
| `async fn get_latest_lake_snapshot(&self, table_path: &TablePath) -> Result<LakeSnapshot>` | Get the latest lake snapshot |
| `get_lake_snapshot(table_path, snapshot_id, readable).await` | Get lake snapshot information for the requested ID and readability setting. |

### ACL Operations

| Method | Description |
| --- | --- |
| `async fn create_acls(&self, acls: Vec<AclInfo>) -> Result<Vec<CreateAclResult>>` | Check the result of each ACL creation. |
| `async fn list_acls(&self, acl_filter: AclFilter) -> Result<Vec<AclInfo>>` | List matching ACLs. |
| `async fn drop_acls(&self, acl_filters: Vec<AclFilter>) -> Result<Vec<DropAclsFilterResult>>` | Inspect each filter's deletion results. |

### Cluster Operations

| Method                                                        | Description                                         |
|---------------------------------------------------------------|-----------------------------------------------------|
| `async fn get_server_nodes(&self) -> Result<Vec<ServerNode>>` | Get all alive server nodes (coordinator + tablets)  |

## `ServerNode`

| Method                            | Description                                          |
|-----------------------------------|------------------------------------------------------|
| `fn id(&self) -> i32`            | Server node ID                                       |
| `fn host(&self) -> &str`         | Hostname of the server                               |
| `fn port(&self) -> u32`          | Port number                                          |
| `fn server_type(&self) -> &ServerType` | Server type (`CoordinatorServer`, `TabletServer`, or `Unknown`) |
| `fn uid(&self) -> &str`          | Unique identifier (e.g. `"cs-0"`, `"ts-1"`)         |

`ServerType::Unknown` is used when the client has not yet determined the endpoint
type, such as bootstrap endpoints.

## `FlussTable<'a>`

| Method                                        | Description                             |
|-----------------------------------------------|-----------------------------------------|
| `async fn create_kv_snapshot_reader(&self, bucket: TableBucket, snapshot_id: SnapshotId) -> Result<KvSnapshotReader>` | Open a specific [KV snapshot](./example/primary-key-tables.md#reading-a-kv-snapshot) with the `kv-snapshot` feature. |
| `fn get_table_info(&self) -> &TableInfo`      | Get table metadata                      |
| `fn new_append(&self) -> Result<TableAppend>` | Create an append builder for log tables |
| `fn new_scan(&self) -> TableScan<'_>`         | Create a scan builder                   |
| `fn new_lookup(&self) -> Result<TableLookup>` | Create a lookup builder for PK tables   |
| `fn new_upsert(&self) -> Result<TableUpsert>` | Create an upsert builder for PK tables  |
| `fn has_primary_key(&self) -> bool`           | Check if the table has a primary key    |
| `fn table_path(&self) -> &TablePath`          | Get the table path                      |

## `TableAppend`

| Method                                            | Description             |
|---------------------------------------------------|-------------------------|
| `fn create_writer(&self) -> Result<AppendWriter>` | Create an append writer |

## `AppendWriter`

| Method                                                                          | Description                                       |
|---------------------------------------------------------------------------------|---------------------------------------------------|
| `fn append(&self, row: &impl InternalRow) -> Result<WriteResultFuture>`         | Append a row; returns a future for acknowledgment |
| `fn append_arrow_batch(&self, batch: RecordBatch) -> Result<WriteResultFuture>` | Append an Arrow RecordBatch                       |
| `async fn flush(&self) -> Result<()>`                                           | Flush all pending writes to the server            |

The writer pipeline emits `fluss.client.writer.*` metrics (send latency, batch
queue time, records/bytes sent, retries, per-batch size, and buffer-pool
gauges). Unlike scanner metrics, these are **unlabeled** (global per process),
matching Java's single `WriterMetricGroup` per client (Java scopes only by
`client_id`, which the Rust `metrics` facade has no concept of yet). The same
series are shared by `AppendWriter` (log tables) and `UpsertWriter` (PK tables).

## `TableScan<'a>`

| Method                                                                      | Description                             |
|-----------------------------------------------------------------------------|-----------------------------------------|
| `fn with_fixed_schema(self, fixed_schema: bool) -> Self` | Align log batches to the scanner schema (default `true`). [Schema evolution](./example/log-tables.md#reading-after-a-schema-change) |
| `fn with_consumer_group(self, options: ConsumerGroupOptions) -> Result<Self>` | Configure [consumer group](./example/consumer-groups.md) offsets for a log scanner. |
| `fn project(self, indices: &[usize]) -> Result<Self>`                       | Project columns by index                |
| `fn project_by_name(self, names: &[&str]) -> Result<Self>`                  | Project columns by name                 |
| `fn project_fields(self, fields: &[ScanProjection<'_>]) -> Result<Self>` | Select literal columns and top-level VARIANT fields in output order |
| `fn limit(self, n: i32) -> Result<Self>`                                    | Set a row limit (enables `create_bucket_batch_scanner`; rejected by log scanners) |
| `fn filter(self, predicate: Predicate) -> Result<Self>`                     | Push a predicate down to log scanners; whole batches are pruned by statistics, and returned batches can still hold non-matching rows (see [Filter Pushdown](example/filter-pushdown.md); rejected by `create_bucket_batch_scanner`) |
| `fn create_log_scanner(self) -> Result<LogScanner>`                         | Create a record-based log scanner; on a primary-key table, subscribes to its CDC changelog (per-record `ChangeType`) |
| `fn create_record_batch_log_scanner(self) -> Result<RecordBatchLogScanner>` | Create an Arrow batch-based log scanner (log tables only — no per-record change types) |
| `async fn create_bounded_log_reader(self, ranges: Vec<BoundedLogReadRange>) -> Result<RecordBatchLogReader>` | Read frozen ranges of an append log or a primary-key changelog. Use `ScanBatch::change_types` for CDC. |
| `fn create_follow_log_reader(self, offsets: HashMap<TableBucket, i64>) -> Result<FollowLogReader>` | [Follow buckets](./example/log-tables.md#following-a-log) from concrete next offsets, retaining changelog change types. |
| `fn create_bucket_batch_scanner(self, bucket: TableBucket) -> Result<LimitBatchScanner>` | Bounded scan of one bucket (requires `limit`; runs on first `next_batch`) |

### Projecting VARIANT fields

For record-mode log scans, `project_by_name(&["id", "v:x", "v:x::INT"])`
selects a column, a VARIANT child and a nullable cast. Exact column names
take precedence. If a column is named `v:x`, use `project_fields` to select
the child explicitly:

```rust
use fluss::client::ScanProjection;
use fluss::metadata::DataTypes;

let scanner = table.new_scan().project_fields(&[
    ScanProjection::column("id"),
    ScanProjection::variant_field("v", "x"),
    ScanProjection::variant_field_as("v", "x", DataTypes::int()),
])?.create_log_scanner()?;
```

Missing fields and failed casts yield SQL NULL. An uncast JSON null remains
a VARIANT value. Read duplicate output names by position. Arrow batch and
limit scans select whole columns only.

## `LogScanner`

Single-consumer: do not call `poll` concurrently on the same scanner (e.g. from `tokio::join!` or two tasks sharing an `Arc`). Mirrors Java's `LogScannerImpl.acquire()` guard. Debug builds surface overlapping calls via a `debug_assert!`; release builds skip the check for performance and produce skewed poll-timing metrics (`fluss.client.scanner.time_between_poll_ms`, `fluss.client.scanner.poll_idle_ratio`) if the contract is violated.

All `fluss.client.scanner.*` metrics carry `database` and `table` labels (matching Java's per-`TablePath` `ScannerMetricGroup`), so multi-table consumers get one time series per scanned table.

| Method                                                                                                    | Description                                              |
|-----------------------------------------------------------------------------------------------------------|----------------------------------------------------------|
| `async fn subscribe(&self, bucket_id: i32, start_offset: i64) -> Result<()>`                              | Subscribe to a bucket                                    |
| `async fn subscribe_buckets(&self, bucket_offsets: &HashMap<i32, i64>) -> Result<()>`                     | Subscribe to multiple buckets                            |
| `async fn subscribe_partition(&self, partition_id: i64, bucket_id: i32, start_offset: i64) -> Result<()>` | Subscribe to a partition bucket                          |
| `async fn subscribe_partition_buckets(&self, offsets: &HashMap<(i64, i32), i64>) -> Result<()>`           | Subscribe to multiple partition-bucket pairs             |
| `async fn unsubscribe(&self, bucket_id: i32) -> Result<()>`                                               | Unsubscribe from a bucket (non-partitioned tables)       |
| `async fn unsubscribe_partition(&self, partition_id: i64, bucket_id: i32) -> Result<()>`                  | Unsubscribe from a partition bucket (partitioned tables) |
| `async fn poll(&self, timeout: Duration) -> Result<ScanRecords>`                                          | Poll for records                                         |

## `RecordBatchLogScanner`

Single-consumer: overlapping `poll` calls on handles that share state, or `poll` concurrent with `RecordBatchLogReader::next_batch`, are not supported — use one active polling/consumption call at a time per underlying scanner state. Mirrors Java's `LogScannerImpl.acquire()` guard. Debug builds surface overlapping calls via a `debug_assert!`; release builds skip the check for performance and produce skewed poll-timing metrics (`fluss.client.scanner.time_between_poll_ms`, `fluss.client.scanner.poll_idle_ratio`) if the contract is violated.

| Method                                                                                                    | Description                                              |
|-----------------------------------------------------------------------------------------------------------|----------------------------------------------------------|
| `async fn subscribe(&self, bucket_id: i32, start_offset: i64) -> Result<()>`                              | Subscribe to a bucket                                    |
| `async fn subscribe_buckets(&self, bucket_offsets: &HashMap<i32, i64>) -> Result<()>`                     | Subscribe to multiple buckets                            |
| `async fn subscribe_partition(&self, partition_id: i64, bucket_id: i32, start_offset: i64) -> Result<()>` | Subscribe to a partition bucket                          |
| `async fn subscribe_partition_buckets(&self, offsets: &HashMap<(i64, i32), i64>) -> Result<()>`           | Subscribe to multiple partition-bucket pairs             |
| `async fn unsubscribe(&self, bucket_id: i32) -> Result<()>`                                               | Unsubscribe from a bucket (non-partitioned tables)       |
| `async fn unsubscribe_partition(&self, partition_id: i64, bucket_id: i32) -> Result<()>`                  | Unsubscribe from a partition bucket (partitioned tables) |
| `async fn poll(&self, timeout: Duration) -> Result<Vec<ScanBatch>>`                                       | Poll for Arrow record batches                            |
| `fn is_partitioned(&self) -> bool`                                                                        | Check if the table is partitioned                        |
| `fn get_subscribed_buckets(&self) -> Vec<(TableBucket, i64)>`                                             | Get all current subscriptions as (bucket, offset) pairs  |
| `fn schema(&self) -> SchemaRef`                                                                           | Get the Arrow schema for batches produced by this scanner|
| `fn table_path(&self) -> &TablePath`                                                                      | Get the table path                                       |
| `fn table_id(&self) -> TableId`                                                                           | Get the table ID                                         |

## Consumer offsets

Both log scanner types support persisted offsets for manually assigned buckets. Rust enables
periodic commits by default. For manual commits, disable them before creating the scanner.
See [Consumer Groups](./example/consumer-groups.md) for a processing loop, partial commits and offset queries.

| Method | Contract |
| --- | --- |
| `subscribe_from_committed(bucket_id)` / `subscribe_partition_from_committed(partition_id, bucket_id)` / `subscribe_buckets_from_committed(buckets)` | On poll, resume each bucket at this group’s saved offset, or use `ConsumerGroupOptions::auto_offset_reset` when it has none: `ConsumerOffsetReset::Earliest` (default), `Latest`, or `None` to fail the poll. Lookup errors propagate. |
| `admin.get_consumer_offsets(group_id, buckets).await` | Query saved positions across tables independently of a scanner. Missing commits are `None`, distinct from zero; any bucket error fails the query. |
| `commit_sync().await` | Commit the explicit start position even before the first poll. After polling, commit the next position, including ranges skipped by the filter. Prefetch is excluded. Process all returned records first. |
| `commit_offsets_sync(offsets).await` | Commit explicit next offsets for this scanner's table, with optional metadata. Use for partially processed poll results. |
| `commit_async(callback)` / `commit_offsets_async(offsets, callback)` | Call from a Tokio runtime to enqueue and capture the offsets. Outside a runtime, the call returns an error. A later poll, commit or explicit close invokes the callback in submission order. The callback receives the final commit result. Enqueue errors are returned directly. |

For a timestamp or another group’s position, query Admin and pass the resulting offset to `subscribe` or `subscribe_partition`.
Existing explicit-offset subscriptions keep their behavior. Rust uses distinct names for explicit
commits because it does not support method overloading.

A scanner submits commits in invocation order and normally permits offset decreases. Drive poll,
subscription changes and commit initiation from one consumer task. Different scanners/processes
using the same group are independent writers: assign each bucket to one active consumer yourself.
There is no membership management or rebalance. Group IDs are sent unchanged and validated by the
server. For compatibility with servers enforcing group naming rules, use 1–200 ASCII letters,
digits, underscores or hyphens, without a `__` prefix. For nonpartitioned buckets, use
`TableBucket::new`; do not send partition ID `-1`.

Offset operations reuse the connection's authentication credentials. Selected-offset queries need
DESCRIBE on each source table; commits need READ. Servers with group ACLs also enforce permissions
on the group. Authorization failures are returned to the caller and never trigger offset fallback.
Records processed after the last successful commit can replay after reconnecting.

On a broken connection or an owner change, the scanner rediscovers the owner and retries the same
offsets and metadata within the operation deadline. If any bucket fails, sync commits and async callbacks return `OffsetCommitError::BucketFailures(outcomes)`, including the acknowledged buckets;
do not retry successful buckets just because another failed. A rejection means the write is known
not to have applied. If a dispatched attempt may have applied, the result can be unknown even if a
retry was rejected.

The scanner accepts lower offsets and changes to metadata at the same offset. Even after a
successful retry, a delayed earlier request can overwrite a later commit. On restart, this
can replay records or skip records you intended to read again after a rewind.

Process each batch before committing. A crash between processing and commit can replay that
batch, so downstream effects must tolerate replay.

A successful synchronous commit delivers earlier async callbacks on this scanner before
returning. Check each callback: confirming offset 150 does not imply an earlier commit of 100
succeeded. To hand off a bucket, stop submitting on the old scanner, check the final commit
and callback results, then close it before starting the replacement.

Set the scanner's offset request timeout with `ConsumerGroupOptions::new(group).with_request_timeout(duration)` (default 30 seconds). It also bounds each latest-offset lookup and metadata refresh; a later poll can retry a failed lookup. The commit deadline starts at submission and includes queueing, discovery
and retries. Application callbacks run inline; keep them short. If no attempt started writing,
the expired commit is rejected and cannot be sent later. Close waits for pending results, delivers callbacks, and reports a drain timeout.
Check the callbacks even if close succeeds: draining a failed commit does not make it succeed.
At most 64 commits may be pending. If admission returns `Error::BufferExhausted`, wait for
a pending commit to finish before retrying.

Scanners without a group keep their existing behavior. Bounded readers and UnionRead do not
manage group offsets. Unsupported server APIs return an error, as does a committed position
that has fallen behind log retention.

A short poll can return empty while the committed-offset lookup continues. With explicit numeric subscription, `LATEST_OFFSET` resolves each bucket’s end during poll.

### Periodic commits

Group scanners enable automatic commits by default with a five-second interval. Set
`auto_commit_enabled = false` for manual commits. When enabled, the interval must be positive.
Once it has elapsed, the next poll enqueues the current positions, including explicit seeks. Process the whole previous result before
polling again. There is no timer writing offsets while the application is processing a batch.
Poll does not wait for a periodic commit. Failures are logged.

For shutdown, finish processing the last result, use `commit_sync().await?` to confirm the final positions, then call `scanner.close().await?`. Close submits a periodic commit only if due and waits up to the group timeout for outstanding commits. Drop alone does not commit. Applications
that dispatch work to another thread should use explicit commits after that work completes.

### Managing saved offsets

| Admin method | Contract |
| --- | --- |
| `list_consumer_groups()` | Fans out to all current TabletServers, deduplicates visible groups, and fails if a server cannot be queried. This is not a transactional snapshot during owner movement. |
| `list_consumer_group_offsets(group)` | Returns all saved offsets visible to the caller; unauthorized source tables are omitted. Requires group DESCRIBE. |
| `alter_consumer_group_offsets(group, offsets)` | Sets or rewinds explicit next offsets across tables, with metadata and per-bucket results. Requires group READ and source table READ. |
| `delete_consumer_group_offsets(group, buckets)` | Deletes selected entries, including entries for dropped tables; missing entries succeed. Requires group WRITE. Returns per-bucket results. |
| `delete_consumer_groups(groups)` | Validates all IDs first, then deletes each distinct group and its offsets once. Missing groups succeed. Requires group DROP; returns a result for every group. |

Use `connection.get_admin_with_request_timeout(duration)?` to set the deadline for this handle's consumer group operations, including discovery and retries. The default Admin uses 30 seconds. This does not change scanner timeouts or unrelated Admin calls.

For alter and both delete operations, `.await?` succeeds only when every item succeeds. On partial failure, `OffsetCommitError::BucketFailures` (alter) or `DeleteConsumerError::ItemFailures` (delete) contains every outcome, including successes and unknown writes. A batch error does not roll back successful items.

Stop consumers before resetting or deleting their offsets: these operations do not fence concurrent
writers, and later commits can recreate deleted groups. Mutation failures distinguish rejection
from unknown outcomes using `OffsetCommitError`; a timeout after dispatch must not be blindly
retried, since a later deletion could erase a newer commit. List/delete APIs require server support
for consumer group management. Cancellation of a multi-group deletion may leave some groups deleted.

## `RecordBatchLogReader`

Bounded log reader that consumes data up to specified stopping offsets, then terminates.
Unlike `RecordBatchLogScanner` which polls indefinitely, this reader stops automatically.

| Method                                                                                                      | Description                                              |
|-------------------------------------------------------------------------------------------------------------|----------------------------------------------------------|
| `async fn new_until_latest(scanner: RecordBatchLogScanner, admin: &FlussAdmin) -> Result<Self>`              | Read until the latest offsets at time of creation         |
| `fn new_until_offsets(scanner: RecordBatchLogScanner, stopping_offsets: HashMap<TableBucket, i64>) -> Result<Self>` | Read until custom stopping offsets per bucket             |
| `async fn new_from_ranges(scanner: RecordBatchLogScanner, ranges: Vec<BoundedLogReadRange>) -> Result<Self>` | Subscribe and read explicit per-bucket offset ranges |
| `async fn new_between_timestamps(scanner: RecordBatchLogScanner, admin: &FlussAdmin, buckets: &[TableBucket], starting_timestamp_ms: i64, stopping_timestamp_ms: i64) -> Result<Self>` | Resolve and read a timestamp range per bucket |
| `async fn next_batch(&mut self) -> Result<Option<ScanBatch>>`                                                | Get the next batch with bucket/offset metadata, or `None` when all buckets caught up |
| `async fn next_batch_with_timeout(&mut self, timeout: Duration) -> Result<RecordBatchReadOutcome>`           | Get a batch, timeout, or completion without exhausting the reader |
| `async fn collect_all_batches(&mut self) -> Result<Vec<ScanBatch>>`                                          | Drain all batches (with metadata) until stopping offsets are satisfied |
| `async fn collect_all_batches_with_timeout(&mut self, timeout: Duration) -> Result<BoundedCollectOutcome>`   | Drain batches using one whole-operation timeout budget |
| `fn schema(&self) -> SchemaRef`                                                                              | Arrow schema for produced batches                        |
| `fn to_record_batch_reader(self, handle: tokio::runtime::Handle) -> SyncRecordBatchLogReader`                | Sync adapter implementing `arrow::RecordBatchReader` (see below) |

`new_from_ranges` requires a scanner without existing subscriptions. It validates table identity,
partition mode, duplicate and out-of-range bucket ids, range ordering, and non-negative stopping
offsets before subscribing. `new_until_offsets` requires one stopping offset for every scanner
subscription; starting offsets must be non-negative or `EARLIEST_OFFSET`. Timestamp offset lookups
for independent partitions are issued concurrently.

`collect_all_batches_with_timeout` returns batches collected before the budget expires and sets
`BoundedCollectOutcome::complete` to indicate whether every stopping offset was reached. Once the
budget is exhausted, it does not wait for additional scanner data, but it still drains buffered
batches and observes completion before reporting an incomplete result. An already-complete reader
therefore returns `complete = true` even with a zero timeout.

## `SyncRecordBatchLogReader`

Synchronous adapter for `RecordBatchLogReader`. Created via
`RecordBatchLogReader::to_record_batch_reader(handle)`.

Implements both [`Iterator`] and [`arrow::record_batch::RecordBatchReader`], so it
plugs into the wider Arrow ecosystem — FFI, PyArrow's
`pa.RecordBatchReader.from_batches`, the C++ Arrow `RecordBatchReader` interface,
DataFusion sources, etc.

Each `next()` call drives the underlying async reader via
`tokio::runtime::Handle::block_on`. **Do not call from inside a Tokio worker
thread that belongs to the same runtime** — nested `block_on` panics. Prefer
`RecordBatchLogReader::next_batch` in async Rust code; use this adapter only at
sync/FFI boundaries.

Bucket, offset, and change-type metadata carried by `ScanBatch` is **dropped** here, because
the Arrow trait contract yields plain `RecordBatch`. If you need offsets, change types, or
bucket identity per batch, use `next_batch` instead.

| Method                                                          | Description                                      |
|-----------------------------------------------------------------|--------------------------------------------------|
| `fn next(&mut self) -> Option<Result<RecordBatch, ArrowError>>` | Iterator: next batch, or `None` when caught up   |
| `fn schema(&self) -> SchemaRef`                                 | Arrow schema for produced batches                |

## `LimitBatchScanner`

One-shot bounded scanner from `TableScan::limit(n).create_bucket_batch_scanner(bucket)`.
Poll it with `next_batch` until it returns `None` (mirrors `RecordBatchLogReader`).
Supports both log and primary-key tables (the latter returns the current,
server-deduplicated state); yields a single batch of at most `n` rows.

| Method                                                        | Description                          |
|---------------------------------------------------------------|--------------------------------------|
| `async fn next_batch(&mut self) -> Result<Option<ScanBatch>>` | Rows on the first call, `None` after |
| `async fn collect_all_batches(&mut self) -> Result<Vec<ScanBatch>>` | Drain into all batches         |
| `fn bucket(&self) -> &TableBucket`                            | The scanned bucket                   |

## `ScanRecord`

| Method                                 | Description                            |
|----------------------------------------|----------------------------------------|
| `fn row(&self) -> &dyn InternalRow`    | Get the row data                       |
| `fn offset(&self) -> i64`              | Record offset in the log               |
| `fn timestamp(&self) -> i64`           | Record timestamp                       |
| `fn change_type(&self) -> &ChangeType` | Change type (AppendOnly, Insert, etc.) |

## `ChangeType`

The kind of change a `ScanRecord` represents. Log (append-only) tables always
produce `AppendOnly`; scanning a primary-key table's changelog produces the CDC
variants below.

| Variant        | Symbol | Meaning                                     |
|----------------|--------|---------------------------------------------|
| `AppendOnly`   | `+A`   | Append-only record (log tables)             |
| `Insert`       | `+I`   | A new primary key was inserted              |
| `UpdateBefore` | `-U`   | Row image *before* an update                |
| `UpdateAfter`  | `+U`   | Row image *after* an update                 |
| `Delete`       | `-D`   | A primary key was deleted (carries old row) |

With the default `FULL` changelog mode (`table.changelog.image`), updating an
existing key emits `-U` then `+U`; the `WAL` mode emits only `+U`.

## `ScanRecords`

| Method                                                                   | Description                       |
|--------------------------------------------------------------------------|-----------------------------------|
| `fn count(&self) -> usize`                                               | Number of records                 |
| `fn is_empty(&self) -> bool`                                             | True if no bucket returned records or advanced   |
| `fn records(&self, bucket: &TableBucket) -> &[ScanRecord]`               | Get records for a specific bucket |
| `fn consumed_up_to_offset(&self, bucket: &TableBucket) -> Option<i64>` | Exclusive offset consumed in this poll; can advance even if the bucket returned no records |
| `fn records_by_buckets(&self) -> &HashMap<TableBucket, Vec<ScanRecord>>` | Get all records grouped by bucket |

`ScanRecords` also implements `IntoIterator`, so you can iterate over all records directly:

```rust
for record in records {
    println!("offset={}", record.offset());
}
```

## `ScanBatch`

| Method                              | Description                       |
|-------------------------------------|-----------------------------------|
| `fn bucket(&self) -> &TableBucket`  | Bucket this batch belongs to      |
| `fn batch(&self) -> &RecordBatch`   | Arrow RecordBatch data            |
| `fn base_offset(&self) -> i64`      | First record offset               |
| `fn change_types(&self) -> Option<&[ChangeType]>` | One change type per CDC row; absent for append-only batches |
| `fn last_offset(&self) -> i64`      | Last record offset                |
| `fn commit_timestamp(&self) -> i64` | Commit time in epoch milliseconds |
| `fn schema_id(&self) -> i32`      | Schema ID from the source log batch |
| `fn num_records(&self) -> usize`    | Number of records in the batch    |

`commit_timestamp` is `fluss::record::NO_COMMIT_TIMESTAMP` (`-1`) when the batch
carries no single timestamp, which is the case for a limit scan because it
merges several log batches into one Arrow batch.

`schema_id` is the ID of the schema the log batch was written with. It can differ
from the schema of the batch's columns, because by default the scanner aligns every
batch to the table schema it was created with. It is
`fluss::record::NO_SCHEMA_ID` (`-1`) for a limit scan, which merges several log
batches into one.

## `TableUpsert`

| Method                                                                                | Description                                       |
|---------------------------------------------------------------------------------------|---------------------------------------------------|
| `fn create_writer(&self) -> Result<UpsertWriter>`                                     | Create an upsert writer                           |
| `fn partial_update(&self, column_indices: Option<Vec<usize>>) -> Result<TableUpsert>` | Create a partial update builder by column indices |
| `fn partial_update_with_column_names(&self, names: &[&str]) -> Result<TableUpsert>`   | Create a partial update builder by column names   |

## `UpsertWriter`

| Method                                                                  | Description                           |
|-------------------------------------------------------------------------|---------------------------------------|
| `fn upsert(&self, row: &impl InternalRow) -> Result<WriteResultFuture>` | Upsert a row (insert or update by PK) |
| `fn delete(&self, row: &impl InternalRow) -> Result<WriteResultFuture>` | Delete a row by primary key           |
| `async fn flush(&self) -> Result<()>`                                   | Flush all pending operations          |

## `TableLookup`

| Method                                          |  Description                        |
|-------------------------------------------------|-------------------------------------|
| `fn create_lookuper(&self) -> Result<Lookuper>` | Create a lookuper for point lookups |

## `Lookuper`

| Method                                                                       |  Description                |
|------------------------------------------------------------------------------|-----------------------------|
| `async fn lookup(&self, key: &impl InternalRow) -> Result<LookupResult>`     | Lookup a row by primary key |

A lookup whose bucket has no known leader waits while the client refreshes the bucket's
metadata, backing off with `lookup_retry_backoff_ms`. Up to `lookup_queue_size` lookups wait per
bucket; further ones fail with `Error::BufferExhausted`. A waiting lookup fails with the API error
`TableNotExist` if its table was dropped or recreated, `PartitionNotExists` if its partition was
dropped, or `AuthorizationException` if the client may not access its table's metadata. Rejected
credentials or API versions also fail it; other refresh errors, e.g. for a schema that is not
visible yet or a server that does not answer the metadata request within 30 seconds, keep it
waiting. Lookups to a closed client, lookups still without a leader after the final refresh on
close, and lookups left unfinished when the close times out fail with `Error::LookupClosed`.

## `LookupResult`

| Method                                                         |  Description                     |
|----------------------------------------------------------------|----------------------------------|
| `fn get_single_row(&self) -> Result<Option<impl InternalRow>>` | Get a single row from the result |
| `fn get_rows(&self) -> Result<Vec<impl InternalRow>>`          | Get all rows from the result     |
| `fn to_record_batch(&self) -> Result<RecordBatch>`             | Convert all rows to an Arrow `RecordBatch` for DataFusion or other Arrow-based tools    |

## `WriteResultFuture`

| Description                                                                                                                                   |
|-----------------------------------------------------------------------------------------------------------------------------------------------|
| Implements `Future<Output = Result<(), Error>>`. Await to wait for server acknowledgment. Returned by `append()`, `upsert()`, and `delete()`. |

Usage:

```rust
// Fire-and-forget (batched), flush() doesn't return the error of a failed write
writer.append(&row)?;
writer.flush().await?;

// Per-record acknowledgment
writer.append(&row)?.await?;
```

## `Schema`

| Method                                         |  Description                             |
|------------------------------------------------|------------------------------------------|
| `fn builder() -> SchemaBuilder`                | Create a schema builder                  |
| `fn columns(&self) -> &[Column]`               | Get all columns                          |
| `fn primary_key(&self) -> Option<&PrimaryKey>` | Get primary key (None if no primary key) |
| `fn auto_increment_col_names(&self) -> &Vec<String>` | Get the auto-increment column names, if any. |
| `fn column_names(&self) -> Vec<&str>`          | Get all column names                     |
| `fn primary_key_indexes(&self) -> Vec<usize>`  | Get primary key column indices           |

## `SchemaBuilder`

| Method                                               |  Description            |
|------------------------------------------------------|-------------------------|
| `fn column(name: &str, data_type: DataType) -> Self` | Add a column            |
| `fn primary_key<I, S>(self, column_names: I) -> Result<Self> where I: IntoIterator<Item = S>, S: Into<String>` | Set primary key columns |
| `fn enable_auto_increment(self, column_name: impl Into<String>) -> Result<Self>` | Generate values for one non-key `INT` or `BIGINT` column. See [Auto-increment columns](./example/primary-key-tables.md#using-auto-increment-columns). |
| `fn build() -> Result<Schema>`                       | Build the schema        |

## `SchemaInfo`

A schema together with its server-assigned version id. Returned by [`FlussAdmin::get_table_schema`](#flussadmin).

| Method                                           | Description                              |
|--------------------------------------------------|------------------------------------------|
| `fn new(schema: Schema, schema_id: i32) -> Self` | Construct from a schema and id           |
| `fn schema(&self) -> &Schema`                    | Borrow the schema                        |
| `fn schema_id(&self) -> i32`                     | Get the server-assigned schema id        |
| `fn into_parts(self) -> (Schema, i32)`           | Consume and return `(schema, schema_id)` |

## `TableDescriptor`

| Method                                                    | Description                          |
|-----------------------------------------------------------|--------------------------------------|
| `fn builder() -> TableDescriptorBuilder`                  | Create a table descriptor builder    |
| `fn schema(&self) -> &Schema`                             | Get the table schema                 |
| `fn partition_keys(&self) -> &[String]`                   | Get partition key column names       |
| `fn has_primary_key(&self) -> bool`                       | Check if the table has a primary key |
| `fn properties(&self) -> &HashMap<String, String>`        | Get all table properties             |
| `fn custom_properties(&self) -> &HashMap<String, String>` | Get custom properties                |
| `fn comment(&self) -> Option<&str>`                       | Get table comment                    |

## `TableDescriptorBuilder`

| Method                                                                                    | Description                                 |
|-------------------------------------------------------------------------------------------|---------------------------------------------|
| `fn schema(schema: Schema) -> Self`                                                       | Set the schema                              |
| `fn log_format(format: LogFormat) -> Self`                                                | Set log format (e.g., `LogFormat::ARROW`)   |
| `fn kv_format(format: KvFormat) -> Self`                                                  | Set KV format (e.g., `KvFormat::COMPACTED`) |
| `fn property(key: &str, value: &str) -> Self`                                             | Set a table property                        |
| `fn custom_property(key: impl Into<String>, value: impl Into<String>) -> Self`            | Set a single custom property                |
| `fn custom_properties(properties: HashMap<impl Into<String>, impl Into<String>>) -> Self` | Set custom properties                       |
| `fn partitioned_by(keys: Vec<&str>) -> Self`                                              | Set partition columns                       |
| `fn distributed_by(bucket_count: Option<i32>, bucket_keys: Vec<String>) -> Self`          | Set bucket distribution                     |
| `fn comment(comment: &str) -> Self`                                                       | Set table comment                           |
| `fn build() -> Result<TableDescriptor>`                                                   | Build the table descriptor                  |

## `TablePath`

| Method                                                |  Description        |
|-------------------------------------------------------|---------------------|
| `TablePath::new(database: &str, table: &str) -> Self` | Create a table path |
| `fn database(&self) -> &str`                          | Get database name   |
| `fn table(&self) -> &str`                             | Get table name      |

## `TableInfo`

| Field / Method       | Description                                         |
|----------------------|-----------------------------------------------------|
| `.table_path`        | `TablePath` -- Table path                           |
| `.table_id`          | `i64` -- Table ID                                   |
| `.schema_id`         | `i32` -- Schema ID                                  |
| `.schema`            | `Schema` -- Table schema                            |
| `.primary_keys`      | `Vec<String>` -- Primary key column names           |
| `.partition_keys`    | `Vec<String>` -- Partition key column names         |
| `.num_buckets`       | `i32` -- Number of buckets                          |
| `.properties`        | `HashMap<String, String>` -- All table properties   |
| `.custom_properties` | `HashMap<String, String>` -- Custom properties only |
| `.comment`           | `Option<String>` -- Table comment                   |
| `.created_time`      | `i64` -- Creation timestamp                         |
| `.modified_time`     | `i64` -- Last modification timestamp                |

## `TableBucket`

| Method                                                                                              | Description                                |
|-----------------------------------------------------------------------------------------------------|--------------------------------------------|
| `TableBucket::new(table_id: i64, bucket_id: i32) -> Self`                                           | Create a non-partitioned bucket            |
| `TableBucket::new_with_partition(table_id: i64, partition_id: Option<i64>, bucket_id: i32) -> Self` | Create a partitioned bucket                |
| `fn table_id(&self) -> i64`                                                                         | Get table ID                               |
| `fn partition_id(&self) -> Option<i64>`                                                             | Get partition ID (None if non-partitioned) |
| `fn bucket_id(&self) -> i32`                                                                        | Get bucket ID                              |

## `PartitionSpec`

| Method                                                      | Description                                           |
|-------------------------------------------------------------|-------------------------------------------------------|
| `PartitionSpec::new(spec_map: HashMap<&str, &str>) -> Self` | Create from a map of partition column names to values |
| `fn get_spec_map(&self) -> &HashMap<String, String>`        | Get the partition spec map                            |

## `PartitionInfo`

| Method                                   |  Description               |
|------------------------------------------|----------------------------|
| `fn get_partition_id(&self) -> i64`      | Get partition ID           |
| `fn get_partition_name(&self) -> String` | Get partition name         |
| `fn get_bucket_count(&self) -> i32`      | Get partition bucket count |

## `DatabaseDescriptor`

| Method                                                    | Description                          |
|-----------------------------------------------------------|--------------------------------------|
| `fn builder() -> DatabaseDescriptorBuilder`               | Create a database descriptor builder |
| `fn comment(&self) -> Option<&str>`                       | Get database comment                 |
| `fn custom_properties(&self) -> &HashMap<String, String>` | Get custom properties                |

## `DatabaseDescriptorBuilder`

| Method                                                                                    | Description                   |
|-------------------------------------------------------------------------------------------|-------------------------------|
| `fn comment(comment: impl Into<String>) -> Self`                                          | Set database comment          |
| `fn custom_properties(properties: HashMap<impl Into<String>, impl Into<String>>) -> Self` | Set custom properties         |
| `fn custom_property(key: impl Into<String>, value: impl Into<String>) -> Self`            | Set a single custom property  |
| `fn build() -> DatabaseDescriptor`                                                        | Build the database descriptor |

## `DatabaseInfo`

| Method                                                 | Description                     |
|--------------------------------------------------------|---------------------------------|
| `fn database_name(&self) -> &str`                      | Get database name               |
| `fn created_time(&self) -> i64`                        | Get creation timestamp          |
| `fn modified_time(&self) -> i64`                       | Get last modification timestamp |
| `fn database_descriptor(&self) -> &DatabaseDescriptor` | Get the database descriptor     |

## `LakeSnapshot`

| Field                   | Description                                       |
|-------------------------|---------------------------------------------------|
| `.snapshot_id`          | `i64` -- Snapshot ID                              |
| `.table_buckets_offset` | `HashMap<TableBucket, i64>` -- All bucket offsets |

## `GenericRow<'a>`

| Method                                                             | Description                                      |
|--------------------------------------------------------------------|--------------------------------------------------|
| `GenericRow::new(field_count: usize) -> Self`                      | Create a new row with the given number of fields |
| `fn set_field(&mut self, pos: usize, value: impl Into<Datum<'a>>)` | Set a field value by position                    |
| `GenericRow::from_data(data: Vec<impl Into<Datum<'a>>>) -> Self`   | Create a row from existing field data            |

Implements the `InternalRow` trait (see below).

## `InternalRow` trait

| Method                                                                                 | Description                             |
|----------------------------------------------------------------------------------------|-----------------------------------------|
| `fn is_null_at(&self, idx: usize) -> Result<bool>`                                     | Check if a field is null                |
| `fn get_boolean(&self, idx: usize) -> Result<bool>`                                    | Get boolean value                       |
| `fn get_byte(&self, idx: usize) -> Result<i8>`                                         | Get tinyint value                       |
| `fn get_short(&self, idx: usize) -> Result<i16>`                                       | Get smallint value                      |
| `fn get_int(&self, idx: usize) -> Result<i32>`                                         | Get int value                           |
| `fn get_long(&self, idx: usize) -> Result<i64>`                                        | Get bigint value                        |
| `fn get_float(&self, idx: usize) -> Result<f32>`                                       | Get float value                         |
| `fn get_double(&self, idx: usize) -> Result<f64>`                                      | Get double value                        |
| `fn get_string(&self, idx: usize) -> Result<&str>`                                     | Get string value                        |
| `fn get_decimal(&self, idx: usize, precision: usize, scale: usize) -> Result<Decimal>` | Get decimal value                       |
| `fn get_date(&self, idx: usize) -> Result<Date>`                                       | Get date value                          |
| `fn get_time(&self, idx: usize) -> Result<Time>`                                       | Get time value                          |
| `fn get_timestamp_ntz(&self, idx: usize, precision: u32) -> Result<TimestampNtz>`      | Get timestamp value                     |
| `fn get_timestamp_ltz(&self, idx: usize, precision: u32) -> Result<TimestampLtz>`      | Get timestamp with local timezone value |
| `fn get_bytes(&self, idx: usize) -> Result<&[u8]>`                                     | Get bytes value                         |
| `fn get_variant(&self, idx: usize) -> Result<Variant<'_>>`                             | Borrow the encoded dictionary and value |
| `fn get_binary(&self, idx: usize, length: usize) -> Result<&[u8]>`                     | Get fixed-length binary value           |
| `fn get_char(&self, idx: usize, length: usize) -> Result<&str>`                        | Get fixed-length char value             |
| `fn get_array(&self, idx: usize) -> Result<ArrayView<'_>>`                             | Get array value (zero-copy view)        |
| `fn get_map(&self, idx: usize) -> Result<MapView<'_>>`                                 | Get map value (zero-copy view)          |
| `fn get_row(&self, idx: usize) -> Result<RowView<'_>>`                                 | Get nested row value (zero-copy view)   |

For [VARIANT](data-types.md#variant), check `is_null_at(idx)` before calling
`get_variant(idx)`. The result borrows the Parquet Variant `metadata` and `value`
buffers. Arrow batches expose the complete `arrow.parquet.variant` struct,
even when the Fluss log stores some fields in separate columns.
Use `Variant::new(metadata, value)` to borrow existing buffers, `to_json()` for
JSON text, and `Variant::from_bytes` / `to_bytes()` for a COMPACTED field payload.

The nested getters return borrowed views — `ArrayView`, `MapView`, `RowView`. Read elements directly through the `DataGetters` accessors, or call `try_into_binary()` (`try_into_generic()` for rows) for the owned binary form.

## `ArrayView<'a>`

Returned by `get_array()`. Implements `InternalArray` + `DataGetters`, so elements are read in place via the typed getters (`get_int()`, `get_string()`, nested `get_array()` / `get_map()`, …).

| Method | Description |
|--------|-------------|
| `fn try_into_binary(self) -> Result<FlussArray>` | Materialize the owned binary `FlussArray`, re-encoding a columnar slice if needed |

## `MapView<'a>`

Returned by `get_map()`. Implements `InternalMap`.

| Method | Description |
|--------|-------------|
| `fn try_into_binary(self) -> Result<FlussMap>` | Materialize the owned binary `FlussMap`, re-encoding a columnar slice if needed |

## `RowView<'a>`

Returned by `get_row()`. Implements `InternalRow`, so nested fields are read in place via the typed getters.

| Method | Description |
|--------|-------------|
| `fn try_into_generic(self, row_type: &RowType) -> Result<GenericRow<'static>>` | Materialize the owned `GenericRow`, walking a columnar cursor field-by-field if needed |

## `FlussArray`

`FlussArray` is the owned binary row representation for `ARRAY` values. You obtain it from `ArrayView::try_into_binary()`.

| Method | Description |
|--------|-------------|
| `fn size(&self) -> usize` | Number of elements in the array |
| `fn is_null_at(&self, pos: usize) -> bool` | Check whether an element is null |
| `fn as_bytes(&self) -> &[u8]` | Get encoded bytes of the array |

Element getters mirror `InternalRow` typed getters and return `Result<T>`. For example, use `get_int()`, `get_long()`, and `get_double()` for primitive elements, and `get_string()`, `get_binary()`, `get_decimal()`, `get_timestamp_ntz()`, `get_timestamp_ltz()`, and `get_array()` for variable-length or nested elements.

## `FlussMap`

`FlussMap` is the owned binary row representation for `MAP` values. You obtain it from `MapView::try_into_binary()`.

| Method | Description |
|--------|-------------|
| `fn size(&self) -> usize` | Number of entries in the map |
| `fn as_bytes(&self) -> &[u8]` | Get encoded bytes of the map |
| `fn key_type(&self) -> &DataType` | Schema-declared type of keys |
| `fn value_type(&self) -> &DataType` | Schema-declared type of values |
| `fn entries(&self) -> Entries<'_>` | Iterator yielding `Result<(Datum, Datum)>` pairs |
| `fn get(&self, key: &Datum) -> Result<Option<Datum>>` | Linear-scan lookup by key (`O(n)`) |
| `fn key_array(&self) -> &FlussArray` | Parallel keys array (zero-copy view) |
| `fn value_array(&self) -> &FlussArray` | Parallel values array (zero-copy view) |

Most user code should prefer `entries()` (iteration) and `get()` (lookup). The `key_array()` / `value_array()` views are for serdes and Arrow-adapter code that needs zero-copy access to the underlying parallel-array layout.

## `FlussMapWriter`

`FlussMapWriter` builds a `FlussMap` for write paths.

| Method | Description |
|--------|-------------|
| `fn new(capacity: usize, key_type: &DataType, value_type: &DataType) -> Self` | Create a writer sized for `capacity` entries |
| `fn write_entry(&mut self, key: Datum, value: Datum) -> Result<()>` | Append a single entry; rejects null keys and type mismatches |
| `fn extend<I, K, V>(&mut self, entries: I) -> Result<()>` | Append every pair from `entries: IntoIterator<Item = (K, V)>` |
| `fn complete(self) -> Result<FlussMap>` | Finalize the writer and produce the `FlussMap` |

## `ChangeType`

| Value                      | Short String  | Description                      |
|----------------------------|---------------|----------------------------------|
| `ChangeType::AppendOnly`   | `+A`          | Append-only record               |
| `ChangeType::Insert`       | `+I`          | Inserted row                     |
| `ChangeType::UpdateBefore` | `-U`          | Previous value of an updated row |
| `ChangeType::UpdateAfter`  | `+U`          | New value of an updated row      |
| `ChangeType::Delete`       | `-D`          | Deleted row                      |

| Method                           | Description                         |
|----------------------------------|-------------------------------------|
| `fn short_string(&self) -> &str` | Get the short string representation |

## `OffsetSpec`

| Variant                      | Description                                     |
|------------------------------|-------------------------------------------------|
| `OffsetSpec::Earliest`       | Start from the earliest available offset        |
| `OffsetSpec::Latest`         | Start from the latest offset (only new records) |
| `OffsetSpec::Timestamp(i64)` | Start from a specific timestamp in milliseconds |

## Constants

| Constant                         | Value  | Description                                             |
|----------------------------------|--------|---------------------------------------------------------|
| `fluss::client::EARLIEST_OFFSET` | `-2`   | Start reading from the earliest available offset        |

To start reading from the latest offset (only new records), resolve the current offset via `list_offsets` before subscribing:

```rust
use fluss::rpc::message::OffsetSpec;

let offsets = admin.list_offsets(&table_path, &[0], OffsetSpec::Latest).await?;
let latest = offsets[&0];
log_scanner.subscribe(0, latest).await?;
```

## `DataTypes` factory

| Method                                           | Returns    | Description                        |
|--------------------------------------------------|------------|------------------------------------|
| `DataTypes::boolean()`                           | `DataType` | Boolean type                       |
| `DataTypes::tinyint()`                           | `DataType` | 8-bit signed integer               |
| `DataTypes::smallint()`                          | `DataType` | 16-bit signed integer              |
| `DataTypes::int()`                               | `DataType` | 32-bit signed integer              |
| `DataTypes::bigint()`                            | `DataType` | 64-bit signed integer              |
| `DataTypes::float()`                             | `DataType` | 32-bit floating point              |
| `DataTypes::double()`                            | `DataType` | 64-bit floating point              |
| `DataTypes::string()`                            | `DataType` | Variable-length string             |
| `DataTypes::bytes()`                             | `DataType` | Variable-length byte array         |
| `DataTypes::variant()`                           | `DataType` | Parquet Variant value              |
| `DataTypes::date()`                              | `DataType` | Date (days since epoch)            |
| `DataTypes::time()`                              | `DataType` | Time (milliseconds since midnight) |
| `DataTypes::timestamp()`                         | `DataType` | Timestamp without timezone         |
| `DataTypes::timestamp_ltz()`                     | `DataType` | Timestamp with local timezone      |
| `DataTypes::decimal(precision: u32, scale: u32)` | `DataType` | Fixed-point decimal                |
| `DataTypes::char(length: u32)`                   | `DataType` | Fixed-length string                |
| `DataTypes::binary(length: usize)`               | `DataType` | Fixed-length byte array            |
| `DataTypes::array(element: DataType)`            | `DataType` | Array of elements                  |
| `DataTypes::map(key: DataType, value: DataType)` | `DataType` | Map of key-value pairs             |
| `DataTypes::row(fields: Vec<DataField>)`         | `DataType` | Nested row type                    |

## `DataField`

| Method                                                                                                   | Description         |
|----------------------------------------------------------------------------------------------------------|---------------------|
| `DataField::new(name: impl Into<String>, data_type: DataType, description: Option<String>) -> DataField` | Create a data field |
| `fn name(&self) -> &str`                                                                                 | Get the field name  |
