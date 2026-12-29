---
sidebar_position: 2
---
# API Reference

Complete API reference for the Fluss C++ client.

## `Result`

| Field / Method  | Type          | Description                                                    |
|-----------------|---------------|----------------------------------------------------------------|
| `error_code`    | `int32_t`     | 0 for success, non-zero for errors                             |
| `error_message` | `std::string` | Human-readable error description                               |
| `Ok()`          | `bool`        | Returns `true` if operation succeeded (`error_code == 0`)      |

## `Configuration`

| Field                                 | Type          | Default              | Description                                                                              |
|---------------------------------------|---------------|----------------------|------------------------------------------------------------------------------------------|
| `bootstrap_servers`                   | `std::string` | `"127.0.0.1:9123"`   | Coordinator server address                                                               |
| `writer_request_max_size`             | `int32_t`     | `10485760` (10 MB)   | Maximum request size in bytes                                                            |
| `writer_acks`                         | `std::string` | `"all"`              | Idempotent writes (the default) require `"all"` or `"-1"`. Disable idempotence to use `"0"` or `"1"`. |
| `writer_retries`                      | `int32_t`     | `INT32_MAX`          | Number of retries on failure                                                             |
| `writer_enable_idempotence` | `bool` | `true` | Deduplicate retried batches using a writer ID and per-bucket sequence numbers. |
| `writer_max_inflight_requests_per_bucket` | `size_t` | `5` | Maximum concurrent requests per bucket for idempotent writes. |
| `writer_retry_backoff_ms` | `uint64_t` | `100` | Initial delay in ms before retrying a batch rejected with a retriable error. |
| `writer_retry_max_backoff_ms` | `uint64_t` | `1000` | Exponential backoff cap in ms **before** ±20% jitter. With the default cap of 1,000 ms, the actual delay can approach 1,200 ms. |
| `writer_batch_size`                   | `int32_t`     | `2097152` (2 MB)     | Batch size for writes in bytes. Upper bound when dynamic sizing is on; fixed batch size when off |
| `writer_dynamic_batch_size_enabled`   | `bool`        | `true`               | Enable per-table dynamic batch sizing: target grows 10% above 80% fill, shrinks 5% below 50% |
| `writer_dynamic_batch_size_min`       | `int32_t`     | `262144` (256 KB)    | Lower bound for the dynamic batch size estimator (ignored when disabled)                 |
| `writer_batch_timeout_ms`             | `int64_t`     | `100`                | Maximum time in ms to wait for a writer batch to fill up before sending                  |
| `writer_buffer_memory_size`          | `size_t`      | `67108864` (64 MiB) | Shared write-batch memory budget per Connection, across all tables and writers; not a process RSS limit |
| `writer_buffer_wait_timeout_ms`       | `uint64_t`    | `UINT64_MAX`        | Maximum wait in ms for Rust write-buffer capacity; also provides a shared budget for callback-capacity and buffer waits. `UINT64_MAX` waits indefinitely |
| `writer_kv_backpressure_max_throttle_ms` | `uint64_t`  | `3000`               | Maximum per-bucket KV backpressure throttle in milliseconds                             |
| `writer_bucket_no_key_assigner`       | `std::string` | `"sticky"`           | Bucket assignment strategy for tables without bucket keys: `"sticky"` or `"round_robin"` |
| `writer_dynamic_create_partition_enabled` | `bool`    | `true`               | Create a partition that a write targets but that does not exist yet. When `false`, such writes fail with `PARTITION_NOT_EXISTS` |
| `writer_recover_on_out_of_order_sequence` | `bool`    | `false`              | Recover an idempotent writer with a new writer ID when an idle bucket's state expires (`OUT_OF_ORDER_SEQUENCE_EXCEPTION`); requires idempotence enabled. See [Writer ID Recovery](#writer-id-recovery) |
| `scanner_remote_log_prefetch_num`     | `size_t`      | `4`                  | Number of remote log segments to prefetch                                                |
| `remote_file_download_thread_num`     | `size_t`      | `3`                  | Number of threads for remote log downloads                                               |
| `filesystem_security_token_renewal_backoff_ms` | `uint64_t` | `30000` | Positive retry delay in milliseconds after a failed filesystem token renewal. Until the first token is obtained, the delay is capped at 5 seconds for all errors. |
| `scanner_remote_log_read_concurrency` | `size_t`      | `4`                  | Streaming read concurrency within a remote log file                                      |
| `scanner_io_tmp_dir`                  | `std::string` | `""`                 | Parent for remote log downloads; empty uses the OS temporary directory plus `/fluss`                  |
| `scanner_log_max_poll_records`        | `size_t`      | `500`                | Maximum number of records returned in a single Poll()                                    |
| `scanner_log_fetch_max_bytes`         | `int32_t`     | `16777216` (16 MB)   | Maximum bytes per fetch response for LogScanner                                          |
| `scanner_log_fetch_min_bytes`         | `int32_t`     | `1`                  | Minimum bytes the server must accumulate before returning a fetch response               |
| `scanner_log_fetch_wait_max_time_ms`  | `int32_t`     | `500`                | Maximum time (ms) the server may wait to satisfy min-bytes                               |
| `scanner_log_fetch_max_bytes_for_bucket`| `int32_t`   | `1048576` (1 MB)     | Maximum bytes per fetch response per bucket for LogScanner                               |
| `scanner_log_check_crc`               | `bool`        | `true`               | Check the CRC of fetched log batches, so a corrupted batch fails the scan. Batches the server projected are not checked |
| `lookup_queue_size`                   | `size_t`      | `25600`              | Send queue capacity; new lookups wait when it is full. Each bucket also holds up to this many lookups while waiting for a leader; additional lookups for that bucket fail immediately with a buffer exhaustion error |
| `lookup_max_pending_operations`       | `size_t`      | `25600`              | Maximum asynchronous requests per lookuper not yet returned by `Poll` |
| `lookup_batch_timeout_ms`             | `uint64_t`    | `100`                | Maximum wait for a lookup batch to fill |
| `lookup_max_retries`                  | `int32_t`     | `INT32_MAX`          | Maximum number of times a lookup is resent after a retriable error. Waiting for a bucket's leader is not a retry, so this is not a lookup timeout |
| `lookup_retry_backoff_ms`             | `uint64_t`    | `100`                | Initial delay in ms before a lookup that failed with a retriable error is resent, doubling with each retry of that lookup; also before a bucket without a known leader is refreshed again, doubling with each refresh of that bucket and shared by its lookups. ±20% jitter; `0` resends and refreshes immediately |
| `lookup_retry_max_backoff_ms`         | `uint64_t`    | `1000`               | Cap in ms for the lookup retry delay and the refresh delay of a bucket without a known leader, applied before jitter; must be >= `lookup_retry_backoff_ms` |
| `connect_timeout_ms`                  | `uint64_t`    | `15000`              | Connection establishment timeout in milliseconds, including TCP connect, API negotiation and SASL authentication |
| `connection_max_idle_time_ms`         | `uint64_t`    | `600000` (10 min)    | Idle cached connections are closed after this many milliseconds, failing the requests still waiting on them with a retriable error; `0` disables closing idle connections |
| `security_protocol`                   | `std::string` | `"PLAINTEXT"`        | `"PLAINTEXT"` (default) or `"sasl"` for SASL auth                                        |
| `security_sasl_mechanism`             | `std::string` | `"PLAIN"`            | SASL mechanism (only `"PLAIN"` is supported)                                             |
| `security_sasl_username`              | `std::string` | (empty)              | SASL username (required when protocol is `"sasl"`)                                       |
| `security_sasl_password`              | `std::string` | (empty)              | SASL password (required when protocol is `"sasl"`)                                       |

### Writer ID Recovery

When `writer_recover_on_out_of_order_sequence` is `true` (and `writer_enable_idempotence` is `true`), the writer can allocate a new writer ID and replay pending batches when the next batch of a previously acknowledged bucket is rejected with `ErrorCode::OUT_OF_ORDER_SEQUENCE_EXCEPTION` (for example after idle writer state expires on the server).

- **Recovery requires a known delivery outcome.** Only a bucket-level rejection of the next expected sequence can start recovery. A later batch's acknowledgement cannot confirm an earlier rejected batch. A retriable write RPC that might still reach the server (such as a timeout) continues retrying under the original writer ID, but permanently prevents future writer ID rotation even if a retry succeeds.
- **Tail sequence reclamation and non-retriable bucket errors.** Pre-send failures, `ErrorCode::DISK_WRITE_LOCKED`, and `ErrorCode::HISTORICAL_PARTITION_THROTTLED` fail only that batch when the rejected tail sequence can be reclaimed (no prior uncertain attempt and no later batch sequenced on that bucket); if retries are exhausted and tail reclamation is impossible, the shared writer stops fatally. Non-retriable bucket errors without a prior uncertain attempt also fail only that batch: proven pre-append rejections (such as `ErrorCode::RECORD_TOO_LARGE_EXCEPTION`) adjust sequences on that bucket, whereas unprovable server errors (such as `ErrorCode::UNKNOWN_SERVER_ERROR`) do not roll back the sequence.
- **Dropped tables and replaced partition IDs.** Pending writes aborted for a dropped table fail with `ErrorCode::TABLE_NOT_EXIST`, and retries targeting a replaced partition ID fail with `ErrorCode::PARTITION_NOT_EXISTS`. Other writes can continue, but aborting a sequenced batch for a dropped table permanently prevents future writer ID rotation without stopping the writer immediately.
- **Check where a routing error occurred.** If the client reports `ErrorCode::INVALID_BUCKET_ROUTING` before sending fresh records because the bucket count changed, retry those records with the same writer. If the server returns `ErrorCode::INVALID_BUCKET_ROUTING`, the shared writer stops.
- **A fatal error stops writes to every table on the same `Connection`.** Fatal failures include server-side `ErrorCode::INVALID_BUCKET_ROUTING`, non-reclaimable exhausted retriable errors, terminal request-level failures other than a reclaimable `ErrorCode::DISK_WRITE_LOCKED` or `ErrorCode::HISTORICAL_PARTITION_THROTTLED`, failures after an uncertain attempt, and unrecoverable out-of-order errors. Open a new `Connection` to resume writing and avoid blindly replaying records whose delivery outcome is unknown (`error_code == -2` is shared across client errors—inspect `error_message` for writer-closed cause and delivery status):

| Write state when fatal error occurs | Reported result |
|---|---|
| Triggering write, or sequence-rejected write awaiting a failed recovery | Original triggering / recovery error |
| Explicit acknowledgement in the same response | `Ok()` |
| Non-retriable bucket rejection before append, with no earlier uncertain attempt | The bucket's own API error, even if retries remain |
| `ErrorCode::DISK_WRITE_LOCKED` or `ErrorCode::HISTORICAL_PARTITION_THROTTLED` with retries exhausted and no earlier uncertain attempt | The write's own API error |
| Aborted in-flight or previously retried sibling write | Client error (`-2`, writer closed + delivery outcome unknown) |
| Unsent queued write or subsequent new write | Client error (`-2`, writer closed + write was not sent) |

If an earlier attempt timed out, a final rejection cannot rule out an append during that earlier attempt.
- **Check each write** using `Wait()` on the returned handle. `Flush()` waits for pending batches to finish without reporting individual batch errors.

```cpp
fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
config.writer_enable_idempotence = true;
config.writer_recover_on_out_of_order_sequence = true;
fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);
if (!result.Ok()) {
    // Handle connection error
}
```

## `Connection`

| Method                                                                  | Description                                       |
|-------------------------------------------------------------------------|---------------------------------------------------|
| `static Create(const Configuration& config, Connection& out) -> Result` | Create a connection to a Fluss cluster            |
| `GetAdmin(Admin& out) -> Result`                                        | Get the admin interface                           |
| `GetTable(const TablePath& table_path, Table& out) -> Result`           | Get a table for read/write operations             |
| `Available() -> bool`                                                   | Check if the connection is valid and initialized  |

## `Admin`

### Database Operations

| Method                                                                                                                    | Description              |
|---------------------------------------------------------------------------------------------------------------------------|--------------------------|
| `CreateDatabase(const std::string& database_name, const DatabaseDescriptor& descriptor, bool ignore_if_exists) -> Result` | Create a database        |
| `DropDatabase(const std::string& name, bool ignore_if_not_exists, bool cascade) -> Result`                                | Drop a database          |
| `ListDatabases(std::vector<std::string>& out) -> Result`                                                                  | List all databases       |
| `DatabaseExists(const std::string& name, bool& out) -> Result`                                                            | Check if a database exists |
| `GetDatabaseInfo(const std::string& name, DatabaseInfo& out) -> Result`                                                   | Get database metadata    |

### Table Operations

| Method                                                                                                     | Description                 |
|------------------------------------------------------------------------------------------------------------|-----------------------------|
| `CreateTable(const TablePath& path, const TableDescriptor& descriptor, bool ignore_if_exists) -> Result`   | Create a table              |
| `DropTable(const TablePath& path, bool ignore_if_not_exists) -> Result`                                    | Drop a table                |
| `GetTableInfo(const TablePath& path, TableInfo& out) -> Result`                                            | Get table metadata          |
| `ListTables(const std::string& database_name, std::vector<std::string>& out) -> Result`                    | List tables in a database   |
| `TableExists(const TablePath& path, bool& out) -> Result`                                                  | Check if a table exists     |

### Partition Operations

| Method                                                                                                                                          | Description              |
|-------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|
| `CreatePartition(const TablePath& path, const std::unordered_map<std::string, std::string>& partition_spec, bool ignore_if_exists) -> Result`   | Create a partition       |
| `DropPartition(const TablePath& path, const std::unordered_map<std::string, std::string>& partition_spec, bool ignore_if_not_exists) -> Result` | Drop a partition         |
| `ListPartitionInfos(const TablePath& path, std::vector<PartitionInfo>& out) -> Result`                                                          | List partition metadata  |

### Offset Operations

| Method                                                                                                                                                                                                  | Description                             |
|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------|
| `ListOffsets(const TablePath& path, const std::vector<int32_t>& bucket_ids, const OffsetSpec& query, std::unordered_map<int32_t, int64_t>& out) -> Result`                                             | Get offsets for buckets                 |
| `ListPartitionOffsets(const TablePath& path, const std::string& partition_name, const std::vector<int32_t>& bucket_ids, const OffsetSpec& query, std::unordered_map<int32_t, int64_t>& out) -> Result` | Get offsets for a partition's buckets   |

### Lake Operations

| Method                                                                      | Description                  |
|-----------------------------------------------------------------------------|------------------------------|
| `GetLatestLakeSnapshot(const TablePath& path, LakeSnapshot& out) -> Result` | Get the latest lake snapshot |

### Cluster Operations

| Method                                                    | Description                                        |
|-----------------------------------------------------------|----------------------------------------------------|
| `GetServerNodes(std::vector<ServerNode>& out) -> Result`  | Get all alive server nodes (coordinator + tablets) |

## `ServerNode`

| Field         | Type          | Description                                              |
|---------------|---------------|----------------------------------------------------------|
| `id`          | `int32_t`     | Server node ID                                           |
| `host`        | `std::string` | Hostname of the server                                   |
| `port`        | `uint32_t`    | Port number                                              |
| `server_type` | `std::string` | Server type (`"CoordinatorServer"`, `"TabletServer"`, or `"Unknown"`)  |
| `uid`         | `std::string` | Unique identifier (e.g. `"cs-0"`, `"ts-1"`)             |

`"Unknown"` is used when the client has not yet determined the endpoint type, such as bootstrap endpoints.

## `Table`

| Method                        | Description                              |
|-------------------------------|------------------------------------------|
| `NewRow() -> GenericRow`      | Create a schema-aware row for this table |
| `NewAppend() -> TableAppend`  | Create an append builder for log tables  |
| `NewUpsert() -> TableUpsert`  | Create an upsert builder for PK tables   |
| `NewLookup() -> TableLookup`  | Create a lookup builder for PK tables    |
| `NewPrefixLookup(std::vector<std::string> cols, PrefixLookuper& out) -> Result` | Create a prefix (bucket-key) lookuper |
| `NewScan() -> TableScan`      | Create a scan builder                    |
| `GetTableInfo() -> TableInfo` | Get table metadata                       |
| `GetArrowSchema(std::shared_ptr<arrow::Schema>& out) -> Result` | The Arrow schema `AppendArrowBatch` expects |
| `GetTablePath() -> TablePath` | Get the table path                       |
| `HasPrimaryKey() -> bool`     | Check if the table has a primary key     |

## `TableAppend`

| Method                                       | Description             |
|----------------------------------------------|-------------------------|
| `CreateWriter(AppendWriter& out) -> Result`  | Create an append writer |
| `CreateWriter(AppendWriter& out, const WriteCallbackOptions& options) -> Result` | Create with a per-writer callback operation limit |

## `TableUpsert`

| Method                                                                       | Description                                |
|------------------------------------------------------------------------------|--------------------------------------------|
| `PartialUpdateByIndex(std::vector<size_t> column_indices) -> TableUpsert&`   | Configure partial update by column indices |
| `PartialUpdateByName(std::vector<std::string> column_names) -> TableUpsert&` | Configure partial update by column names   |
| `CreateWriter(UpsertWriter& out) -> Result`                                  | Create an upsert writer                    |
| `CreateWriter(UpsertWriter& out, const WriteCallbackOptions& options) -> Result` | Create with a callback limit shared by upserts and deletes |

## `TableLookup`

| Method                                    | Description                         |
|-------------------------------------------|-------------------------------------|
| `CreateLookuper(Lookuper& out) -> Result` | Create a lookuper for point lookups |

## Bounded and streaming UnionRead

See the [UnionRead example](./example/union-read.md) for a bounded read and the transition to streaming.

Capture a boundary with `Table::CaptureUnionReadContext`, or pass the boundary bytes
captured by the Java or Rust SDK for the same table. Apply projection and filtering
on `TableScan` before opening a reader. Call `Next` from one thread at a time
and wait for it to return before destroying the reader. Returned Arrow batches
remain valid independently of the reader.

| Method | What `UnionReadReader::Next` returns |
|---|---|
| `CreateBoundedUnionReader` | Arrow snapshot batches, then `Finished`. |
| `CreateStreamingUnionReader` | Snapshot batches tagged with a task token, then `SnapshotTaskFinished` for each task. `SnapshotFinished` hands off to live changes. |
| `ResumeUnionReadBootstrap` | Skips tasks whose tokens were committed with their staged rows; reads the remaining snapshot tasks and follows changes. |
| `ResumeStreamingUnionReader` | Continues from the committed checkpoint with the same boundary, projection, filter and discovery mode. |

Stage rows by task token. On `SnapshotTaskFinished`, persist the opaque token with that task's staged rows. Discard incomplete task output before retrying. On `SnapshotFinished`, publish the snapshot and its checkpoint together. For each `Changes` event, commit the rows and merge its offset advances into the checkpoint, including when no row passes the filter. PK streaming requires FULL changelog images.

By default the assignment is fixed. A single reader can follow new partitions by setting
`UnionReadOptions::partition_discovery_interval_ms` to a positive interval. Stage any
`BucketSnapshot` rows by bucket; at `BucketReady`, publish them and add the supplied cursor together.
On `PartitionsDropped`, remove the retired cursors. `SchemaChanged` reports both schema IDs;
output still uses the captured schema. On `TimedOut`, continue polling the same reader.
Use `bootstrap_concurrency` to limit active snapshot tasks per reader (default: two).

For each PK bucket, bounded reads and streaming bootstrap use the baseline captured in
the context: a readable Paimon snapshot, a Fluss KV snapshot, or the complete log.
A KV snapshot must remain available until the reader downloads it.
Use `UnionReadOptions::catalog_properties` to override lake catalog settings.
`pk_memory_budget_bytes` limits retained PK overlay state during bounded reads and
streaming bootstrap. It excludes lake backend allocations and output batches.

## `TableScan`

By default, scans return all columns. Each call to `ProjectByIndex`, `ProjectByName`
or `ProjectFields` replaces the previous projection. In UnionRead, an empty
projection returns zero columns and preserves row counts.
Log and bucket scanners reject an empty projection at creation.

| Method                                                               | Description                                   |
|----------------------------------------------------------------------|-----------------------------------------------|
| `ProjectByIndex(std::vector<size_t> column_indices) -> TableScan&`   | Project columns by index                      |
| `ProjectByName(std::vector<std::string> column_names) -> TableScan&` | Project columns by name                       |
| `ProjectFields(std::vector<ScanProjection> fields) -> TableScan&`    | Select literal columns and top-level VARIANT fields in output order |
| `Filter(Predicate predicate) -> TableScan&`                          | Replaces the scan predicate; use `Filter(a.And(b))` to require both conditions. UnionRead returns exact matches; Arrow log scans may return non-matching rows. |
| `Limit(int32_t row_number) -> TableScan&`                            | Set a positive row limit (enables `CreateBucketBatchScanner`; rejected by log scanners) |
| `CreateLogScanner(LogScanner& out) -> Result`                        | Create a record-based log scanner; on a primary-key table, subscribes to its CDC changelog (per-record `change_type`) |
| `CreateRecordBatchLogScanner(RecordBatchLogScanner& out) -> Result`  | Create a strongly typed scanner for an Arrow log table. For a primary-key changelog with per-record change types, use `CreateLogScanner`. |
| `CreateRecordBatchLogReader(const std::vector<RecordBatchLogReadRange>& ranges, RecordBatchLogReader& out) -> Result` | Create a bounded reader directly from per-bucket offset ranges |
| `CreateRecordBatchLogReader(Admin& admin, const std::vector<TableBucket>& buckets, const TimestampRange& range, RecordBatchLogReader& out) -> Result` | Resolve a timestamp range per bucket and create a bounded reader |
| `CreateRecordBatchLogScanner(LogScanner& out) -> Result` | Legacy overload; prefer the strongly typed scanner above. |
| `CreateBucketBatchScanner(const TableBucket& bucket, BatchScanner& out) -> Result` | Bounded scan of one bucket (requires `Limit`) |

### Projecting VARIANT fields

For record-mode log scans, `ProjectByName({"id", "v:x", "v:x::INT"})`
selects a column, a VARIANT child and a nullable cast. Exact column names
take precedence. If a column is named `v:x`, use `ProjectFields` to select
the child explicitly:

```cpp
using fluss::ScanProjection;
fluss::LogScanner scanner;
auto scan = table.NewScan();
scan.ProjectFields({ScanProjection::Column("id"),
                    ScanProjection::VariantField("v", "x"),
                    ScanProjection::VariantField("v", "x", fluss::DataType::Int())});
auto result = scan.CreateLogScanner(scanner);
```

Missing fields and failed casts yield SQL NULL. An uncast JSON null remains
a VARIANT value. Name-based getters throw for duplicate output names; use
indexes instead. Arrow batch scans, limit scans and UnionRead select whole columns only.

## Filter predicates

Use `Col(name)` to build a predicate. Each `Filter()` call replaces the previous predicate.
Use `scan.Filter(a.And(b))` to require both conditions, or `scan.Filter(a.Or(b))` to accept either.

| `ColumnRef` method                                      | Description                    |
|---------------------------------------------------------|--------------------------------|
| `Equal(value)` / `NotEqual(value)`                      | Equality comparisons           |
| `LessThan(value)` / `LessOrEqual(value)`                | Less-than comparisons          |
| `GreaterThan(value)` / `GreaterOrEqual(value)`          | Greater-than comparisons       |
| `IsNull()` / `IsNotNull()`                              | Null checks                    |
| `StartsWith(prefix)` / `Contains(infix)` / `EndsWith(suffix)` | String matching          |
| `In(values)` / `NotIn(values)`                          | Set membership                 |

Booleans, integers, floating-point values, strings, bytes, `Date`, and `Time` convert to
`PredicateLiteral` directly. Use `PredicateLiteral::Decimal()`,
`PredicateLiteral::TimestampNtz()`, and `PredicateLiteral::TimestampLtz()` when the Fluss logical
type must be explicit.

UnionRead returns only matching rows. Arrow log scans skip whole RecordBatches whose statistics prove that they cannot match.
Returned batches may still contain non-matching rows and must be filtered again by the caller.
Configure `table.statistics.columns` for referenced columns; batches without usable statistics
are retained. `CreateBucketBatchScanner()` rejects filters.

## `AppendWriter`

| Method                                                      | Description                            |
|-------------------------------------------------------------|----------------------------------------|
| `Append(const GenericRow& row) -> Result`                   | Append a row (fire-and-forget)         |
| `Append(const GenericRow& row, WriteResult& out) -> Result` | Append a row with write acknowledgment |
| `Append(const GenericRow& row, WriteCallback callback) -> Result` | Append a row with completion notification |
| `AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch) -> Result` | Append a batch (fire-and-forget) |
| `AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch, WriteResult& out) -> Result` | Append a batch with write acknowledgment |
| `AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch, WriteCallback callback) -> Result` | Append a batch with one completion notification |
| `Flush() -> Result`                                         | Flush all pending writes, without returning the errors of failed writes |

## `UpsertWriter`

| Method                                                      | Description                                   |
|-------------------------------------------------------------|-----------------------------------------------|
| `Upsert(const GenericRow& row) -> Result`                   | Upsert a row (fire-and-forget)                |
| `Upsert(const GenericRow& row, WriteResult& out) -> Result` | Upsert a row with write acknowledgment        |
| `Upsert(const GenericRow& row, WriteCallback callback) -> Result` | Upsert a row with completion notification |
| `Delete(const GenericRow& row) -> Result`                   | Delete a row by primary key (fire-and-forget) |
| `Delete(const GenericRow& row, WriteResult& out) -> Result` | Delete a row with write acknowledgment        |
| `Delete(const GenericRow& row, WriteCallback callback) -> Result` | Delete a row with completion notification |
| `Flush() -> Result`                                         | Flush all pending operations, without returning the errors of failed ones |

## `WriteResult`

| Method             | Description                                 |
|--------------------|---------------------------------------------|
| `Wait() -> Result` | Wait for server acknowledgment of the write |

## `WriteCallback`

`WriteCallback` is `std::function<void(const WriteCompletion&)>`. Pass a function pointer or a
lambda to receive the final write outcome without a `WriteResult` handle or a
call to `Wait()`:

```cpp
void OnWriteComplete(const fluss::WriteCompletion& completion) {
    const auto& completed = completion.result;
    if (!completed.Ok()) {
        // The record may already have been written. Logging alone is not recovery.
        std::cerr << "Write failed: " << completed.error_message << '\n';
    }
}

auto submitted = writer.Append(row, &OnWriteComplete);
if (!submitted.Ok()) {
    // Submission failed; OnWriteComplete will not be called.
    std::cerr << "Submission failed: " << submitted.error_message << '\n';
}
```

The immediate return value reports submission status, not acknowledgment. An
empty callback is rejected before submission. During normal operation, each
successfully submitted operation invokes its callback exactly once with its
final success or failure, subject to the lifetime and shutdown requirements below;
`AppendArrowBatch` invokes one callback for the batch, not one per row or bucket.
Submission does not wait for acknowledgment, but may still wait for callback
capacity and then for Rust writer buffer space under backpressure.

`WriteCompletion` currently contains a `Result result` field. Its reference is valid
only during the callback; copy the result if application workers need it later.

Callbacks run serially on one process-wide worker in dispatch order, off the I/O
threads. There is no cross-bucket submission-order guarantee. Late registrations
are queued when registered, behind callbacks already awaiting dispatch for that
batch. Keep each callback short and non-blocking. Do not call `Flush()` or `WriteResult::Wait()` inside a
callback, and do not retry synchronously there. Record the outcome and run any
retry in application logic outside the callback.

### Write guarantees and recovery

A callback reports the result after the SDK's internal retries, under the configured
acknowledgment policy. For log appends, `writer_acks = "0"` lets the leader
respond after the local append without waiting for replication. The SDK still
waits for the RPC response before reporting success.
A failed write may already have reached the server. Neither the error nor `IsRetriable()`
guarantees that resubmission is safe. A new `Append` is a new write even with SDK idempotence.
To retry, retain the input, capture an operation ID by value, and deduplicate by that ID.

`AppendArrowBatch` can span multiple internal batches and buckets. Success requires all
of them to succeed. The callback reports the first error in handle order, possibly while
other batches are still pending. It cannot identify which rows succeeded. Even a submission
error can follow partial acceptance; in that case there is no callback.

Notifications are held in memory. To recover after a crash, keep a replayable source and
advance its checkpoint only after flushing and checking the individual write results.

### Callback capacity

```cpp
fluss::AppendWriter writer;
fluss::WriteCallbackOptions options;
options.max_pending_operations = 262144;  // Default, per writer; must be positive.
auto created = table.NewAppend().CreateWriter(writer, options);
// CreateWriter(writer) uses the defaults. Check created before using writer.
// NewUpsert().CreateWriter accepts the same options.
```

Moving a writer transfers its capacity limit. Writes without callbacks do not use
callback slots. A rejected submission releases its slot without invoking the callback.

### Sizing callback capacity and write buffers

| Setting | Scope | What it limits |
| --- | --- | --- |
| `max_pending_operations` | Writer | Operations waiting for acknowledgment, callback execution or capture cleanup |
| `writer_buffer_memory_size` | Connection | Write batches shared by all tables and writers, including writes without callbacks |

`Upsert` and `Delete` share a writer's limit. An `AppendArrowBatch` uses one slot regardless
of row count. The write buffer releases its bytes on batch completion, but the slot stays
reserved until the callback and its captures finish. Slow callbacks can therefore block new
submissions even with free buffer space.

Estimate the slot count by multiplying peak operations per second by the measured time in
seconds from submission to callback completion. Allow room for bursts. Budget separately
for captured data across all writers and application retry queues. The connection's write
buffer (64 MiB by default) does not bound process memory.

`writer_buffer_wait_timeout_ms` is a shared budget for both waits: first callback capacity,
then buffer space. Zero fails fast; the default waits indefinitely. It does not bound
acknowledgment or callback execution. A capacity rejection returns `CLIENT_ERROR` before
submission. Other client errors can have different effects, including partial batch writes.

For example, to allow more buffered data across several writers but bound the admission
wait to five seconds, set these options **before** creating the connection:

```cpp
fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
config.writer_buffer_memory_size = 512ULL * 1024 * 1024;
config.writer_buffer_wait_timeout_ms = 5000;
config.writer_batch_size = 2 * 1024 * 1024;
config.writer_dynamic_batch_size_min = 1024 * 1024;
config.writer_batch_timeout_ms = 100;
config.writer_request_max_size = 32 * 1024 * 1024;
fluss::Connection conn;
Check(fluss::Connection::Create(config, conn));
```

These are example settings. Eight connections with this configuration have a combined
4 GiB write-buffer budget, excluding callback captures and other process memory.
Check memory usage and completion latency under sustained load before raising limits.
For writes without callbacks the same timeout applies to buffer space alone.

### Execution and lifecycle

Callbacks can start before submission returns. Synchronize access to shared state, serialize
access to the writer, and never hold a lock needed by the callback during submission.
Keep the connection and captured references alive through completion. The SDK catches
exceptions from the callback and does not invoke it again.

Blocking the worker delays all writers. A callback that submits another callback write
to a full writer fails admission immediately, but can still block on buffer space.
Hand expensive work and retries to a separate application queue.

To shut down, stop and join submitting threads, then call `Flush()` outside the callback.
A successful flush waits for this writer's callbacks and capture cleanup, so a callback
that never returns blocks shutdown. If flushing fails, callbacks may still be pending.
Drain any work handed to application workers separately. Destroying the writer or connection
does not drain callbacks.

### Compatibility and operational limits

- If callback worker initialization fails, submission fails before accepting data.
  A callback cannot flush any writer, including another writer on the same connection.
- A timeout in application code does not cancel an accepted write or its notification.
  If copying an error message fails, the callback can receive the error code without text.
- A function pointer to an overloaded write method needs an explicit signature. For example,
  `using AppendFn = fluss::Result (fluss::AppendWriter::*)(const fluss::GenericRow&);`
  selects the fire-and-forget overload in `AppendFn append = &fluss::AppendWriter::Append;`.

## `Lookuper`

Performs point lookups by primary key. Obtained from `TableLookup::CreateLookuper()`. Threads can share one `Lookuper`. Use the blocking overload for a single result, or submit several requests and collect completions with `Poll`.

| Method                                                              |  Description                |
|---------------------------------------------------------------------|-----------------------------|
| `Lookup(const GenericRow& pk_row, LookupResult& out) const -> Result` | Lookup a row by primary key |
| `Lookup(const GenericRow& pk_row, PendingLookup& out) const -> Result` | Start a lookup without blocking; `out` waits for its row |
| `LookupAsync(const GenericRow& pk_row, uint64_t request_id) const -> Result` | Start a lookup and associate it with an application request ID |
| `Poll(int64_t timeout_ms, std::vector<LookupCompletion>& out, size_t max_results = 1024) const -> Result` | Collect completed lookups in completion order |

`lookup_batch_timeout_ms` controls batching, not the overall lookup deadline. To look up many keys from one thread, start them all, then wait for each:

```cpp
std::vector<fluss::PendingLookup> pending(keys.size());
for (size_t i = 0; i < keys.size(); ++i) {
    if (!lookuper.Lookup(keys[i], pending[i]).Ok()) {
        // This lookup did not start.
    }
}
for (auto& lookup : pending) {
    fluss::LookupResult result;
    if (lookup.Available() && lookup.Wait(result).Ok() && result.Found()) {
        // Use result.
    }
}
```

For fan-out workloads, use `LookupAsync` and `Poll` instead of retaining one
pending handle per key. This example uses one dedicated lookuper:

```cpp
size_t next = 0;
size_t submitted = 0;
std::vector<fluss::LookupCompletion> completed;
while (next < keys.size() || submitted != 0) {
    while (next < keys.size()) {
        auto result = lookuper.LookupAsync(keys[next], next);
        if (result.Ok()) {
            ++next;
            ++submitted;
        } else if (result.error_code == fluss::ErrorCode::QUEUE_FULL) {
            break;  // Poll before retrying this key.
        } else {
            // Handle an invalid key or another submission error.
            ++next;
        }
    }
    if (submitted == 0) {
        continue;
    }
    if (!lookuper.Poll(1000, completed, 128).Ok()) {
        break;  // Stop and handle the polling failure before using completed.
    }
    submitted -= completed.size();
    for (const auto& completion : completed) {
        if (completion.result.Ok() && completion.lookup.Found()) {
            // Match the result with completion.request_id.
        }
    }
}
```

The number of outstanding asynchronous requests per lookuper is controlled by
`Configuration::lookup_max_pending_operations`; the core lookup batching queue
is configured independently by `lookup_queue_size`. If async capacity is reached,
`LookupAsync` returns `QUEUE_FULL`; poll completed requests before retrying the
submission. A finished lookup counts toward this limit until `Poll` returns it.
`Poll` replaces `out`, accepts a caller-selected batch limit, and includes lock
acquisition in its timeout.

`Poll` waits for at most `timeout_ms` for the first completion and then drains
already completed lookups. A timeout is not an error and does not cancel
unfinished lookups. Each `LookupCompletion` contains the caller-supplied
`request_id`, a per-lookup `result`, and the `lookup` result. The completion
queue is owned by the lookuper and is safe to use from multiple threads.
`Poll(-1, out)` returns an empty result once no asynchronous lookup is
outstanding, also when another thread polled the last one. Destroying a
lookuper aborts its in-flight asynchronous tasks. A lookup that never
completes, for example on a dropped table, holds its slot until the lookuper
is destroyed. Key conversion and validation happen at submission time, before
capacity is reserved.

## `PendingLookup`

A lookup started by `Lookuper::Lookup(pk_row, PendingLookup&)`. Move-only. Destroying it before `Wait` returns abandons the lookup.

| Method | Description |
|---|---|
| `Wait(LookupResult& out) -> Result` | Block until the row arrives |
| `Wait(LookupResult& out, int64_t timeout_ms) -> Result` | Block for at most `timeout_ms`. If the wait runs out, it returns `REQUEST_TIME_OUT` and the lookup keeps running. The lookup itself can also fail with `REQUEST_TIME_OUT`, which ends it, so check `Available()` before waiting again |
| `Available() const -> bool` | True while the lookup is running. False once `Wait` has returned its outcome, which can be an error with any code, `REQUEST_TIME_OUT` included |

## `PrefixLookuper`

Performs prefix (bucket-key) lookups, returning all rows whose primary key starts with the given prefix. Obtained from `Table::NewPrefixLookup()`. Like a `Lookuper`, it can be shared by threads, and it can start a lookup without blocking. `PendingPrefixLookup` has the same methods as `PendingLookup`. See the [Prefix Lookup example](./example/prefix-lookup.md).

| Method                                                                                |  Description                                  |
|---------------------------------------------------------------------------------------|-----------------------------------------------|
| `PrefixLookup(const GenericRow& prefix_row, PrefixLookupResult& out) const -> Result` | Look up all rows matching the prefix columns  |
| `PrefixLookup(const GenericRow& prefix_row, PendingPrefixLookup& out) const -> Result` | Start a lookup without blocking; `out` waits for its rows |
| `PrefixLookupAsync(const GenericRow& prefix_row, uint64_t request_id) const -> Result` | Start a prefix lookup with an application request ID |
| `Poll(int64_t timeout_ms, std::vector<PrefixLookupCompletion>& out, size_t max_results = 1024) const -> Result` | Collect completed prefix lookups in completion order |

`PrefixLookupAsync` and `PrefixLookuper::Poll` have the same timeout and
completion-order semantics as the point-lookup polling API. Each
`PrefixLookupCompletion` contains the request ID, per-lookup status, and a
`PrefixLookupResult`.

## `LogScanner`

| Method                                                                                               |  Description                              |
|------------------------------------------------------------------------------------------------------|-------------------------------------------|
| `Subscribe(int32_t bucket_id, int64_t offset) -> Result`                                             | Subscribe to a single bucket at an offset |
| `Subscribe(const std::vector<BucketSubscription>& bucket_offsets) -> Result`                         | Subscribe to multiple buckets             |
| `SubscribePartitionBuckets(int64_t partition_id, int32_t bucket_id, int64_t start_offset) -> Result` | Subscribe to a single partition bucket    |
| `SubscribePartitionBuckets(const std::vector<PartitionBucketSubscription>& subscriptions) -> Result` | Subscribe to multiple partition buckets   |
| `Unsubscribe(int32_t bucket_id) -> Result`                                                           | Unsubscribe from a non-partitioned bucket |
| `UnsubscribePartition(int64_t partition_id, int32_t bucket_id) -> Result`                            | Unsubscribe from a partition bucket       |
| `Poll(int64_t timeout_ms, ScanRecords& out) -> Result`                                               | Poll individual records                   |
| `PollRecordBatch(int64_t timeout_ms, ArrowRecordBatches& out) -> Result`                             | Legacy Arrow RecordBatch polling API      |

## `RecordBatchLogScanner`

Strongly typed unbounded Arrow RecordBatch scanner. Its subscribe and unsubscribe methods mirror
`LogScanner`; `Poll()` returns Arrow batches.

| Method                                                                                               | Description                              |
|------------------------------------------------------------------------------------------------------|------------------------------------------|
| `Subscribe(int32_t bucket_id, int64_t offset) -> Result`                                             | Subscribe to a single bucket             |
| `Subscribe(const std::vector<BucketSubscription>& bucket_offsets) -> Result`                         | Subscribe to multiple buckets            |
| `SubscribePartitionBuckets(const std::vector<PartitionBucketSubscription>& subscriptions) -> Result` | Subscribe to multiple partition buckets |
| `Poll(int64_t timeout_ms, ArrowRecordBatches& out) -> Result`                                        | Poll Arrow RecordBatches                 |
| `CreateRecordBatchLogReaderUntilLatest(const Admin& admin, RecordBatchLogReader& out) && -> Result`  | Move the scanner into a reader bounded by current latest offsets |
| `CreateRecordBatchLogReaderUntilOffsets(const std::vector<ReaderStopOffset>& offsets, RecordBatchLogReader& out) && -> Result` | Move the scanner into a reader using explicit stops |

Prefer `TableScan::CreateRecordBatchLogReader()` for query engines. The scanner-level methods are
useful when subscriptions need to be configured incrementally.

## `RecordBatchLogReadRange`

| Field             | Type          | Description                         |
|-------------------|---------------|-------------------------------------|
| `bucket`          | `TableBucket` | Bucket assigned to this reader      |
| `starting_offset` | `int64_t`     | Inclusive non-negative offset or `EARLIEST_OFFSET` |
| `stopping_offset` | `int64_t`     | Non-negative exclusive stopping offset |

## `TimestampRange`

| Field                     | Type      | Description                                  |
|---------------------------|-----------|----------------------------------------------|
| `starting_timestamp_ms`   | `int64_t` | Inclusive starting timestamp in epoch milliseconds |
| `stopping_timestamp_ms`   | `int64_t` | Exclusive stopping timestamp in epoch milliseconds |

## `RecordBatchReadResult`

| Field    | Type                                | Description                                      |
|----------|-------------------------------------|--------------------------------------------------|
| `status` | `BoundedReadStatus`                 | Batch available, timed out, or finished          |
| `batch`  | `std::unique_ptr<ArrowRecordBatch>` | Present only when `status` is `BatchAvailable`   |

## `ReaderStopOffset`

| Field    | Type          | Description                                      |
|----------|---------------|--------------------------------------------------|
| `bucket` | `TableBucket` | A bucket already subscribed on the log scanner   |
| `offset` | `int64_t`     | Offset at which the bounded reader stops          |

## `RecordBatchLogReader`

Bounded Arrow record-batch reader. It can manage multiple buckets, each with its own stopping
offset, and returns one batch per successful `NextBatch()` call.

| Method                                                                                                        | Description                                                    |
|---------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------|
| `Available() -> bool`                                                                                         | Check whether the reader is valid                              |
| `NextBatch(int64_t timeout_ms, RecordBatchReadResult& out) -> Result` | Wait up to the timeout for one batch, timeout, or completion   |
| `CollectAllBatches(int64_t timeout_ms, ArrowRecordBatches& out) -> Result`                | Drain batches using one whole-operation timeout budget       |

`BoundedReadStatus` is `BatchAvailable`, `TimedOut`, or `Finished`. Inspect `out.status` only
when the returned `Result` is `Ok()`; on a non-Ok `Result` the status is reset to `Finished`,
so a caller that skips the error check terminates instead of retrying a failed read
forever. A timeout does not exhaust the reader; callers may check cancellation and invoke
`NextBatch()` again.

:::caution Partial results on timeout

`CollectAllBatches()` uses `timeout_ms` as the total execution budget for the whole invocation.
Callers should normally pass the query's remaining execution time and invoke the method once. It
appends complete batches to `out` as they arrive. If the budget expires, collection stops,
`out` may contain only part of the bounded result, and the method returns a retriable
`REQUEST_TIME_OUT`. Only an `Ok()` result means every stopping offset has been reached. Reaching
every stopping offset always reports `Ok()`, even when the budget expired in the meantime, so a
complete result never surfaces as a timeout. Once the budget is exhausted, the reader does not wait
for additional scanner data, but it still returns already-buffered batches and observes an
already-complete reader. Consequently, a non-positive `timeout_ms` returns `Ok()` when the reader
is already complete and `REQUEST_TIME_OUT` when unread work remains.

The method does not internally retry or perform another blocking poll after the budget is
exhausted. The reader remains valid, so an application may explicitly resume with the same reader
and `out`, but the normal whole-query behavior is to propagate the timeout/incomplete result rather
than start an unconditional retry loop.

:::

`RecordBatchReadResult::batch` is non-null only when `status` is `BatchAvailable`.

`TableScan::CreateRecordBatchLogReader()` accepts resolved per-bucket ranges, which is useful when
a coordinator has selected globally consistent offsets for multiple workers. Each bucket id is
validated against the table's configured bucket count, and stopping offsets must be non-negative.
The timestamp overload resolves both timestamps with `OffsetSpec::Timestamp` for every requested
bucket before reading; independent partition lookups are issued concurrently.

## Consumer offset management

Pass `ConsumerGroupOptions` to `CreateLogScanner` or `CreateRecordBatchLogScanner` to
save and restore offsets for manually assigned buckets. A committed offset identifies the
**next** record to read. See [Consumer Groups](./example/consumer-groups.md)
for the poll and commit loop.

| Task | Example | Behavior |
| --- | --- | --- |
| Resume a group | `scanner.SubscribeFromCommitted({bucket})` | Resolve the saved position on poll. For a partitioned table, set the third field of `TableBucket` to the partition ID. |
| Start at a specific offset | `scanner.Subscribe(0, 42)` | Read bucket 0 from offset 42 instead of restoring the saved position. |
| Commit a whole poll result | `scanner.CommitSync()` | Wait for the commit of all current positions. |
| Commit part of a poll result | `scanner.CommitSync({{bucket, {42, std::nullopt}}})` | If you processed offsets 40 and 41 out of 40–49, resume at 42. Here the commit has no metadata. |
| Commit asynchronously | `scanner.CommitAsync(onCommit)` | Check the enqueue result immediately and the final `OffsetCommitResult` in the callback. |

An enqueue error does not invoke the callback. Subsequent polls, commits and explicit
close deliver ready callbacks in submission order on the consumer thread. A successful
`CommitSync()` delivers all earlier callbacks on that scanner before returning.
Check each callback for its own result.

If `OffsetCommitResult::Ok()` is false, inspect `result` and `outcome_unknown` for the request and each bucket.
Metadata distinguishes `std::nullopt` from an empty string.

The scanner accepts lower offsets and changes to metadata at the same offset. Even after a
successful retry, a delayed earlier request can overwrite a later commit. On restart, this
can replay records or skip records you intended to read again after a rewind.
Different scanners and processes are not fenced.

For an expired position, see [Recovering a consumer group](./error-handling.md#recovering-a-consumer-group-from-an-expired-log-position).

### Automatic commits and offset management

C++ scanners use manual commits by default. Set `ConsumerOffsetOptions::auto_commit_enabled`
to `true` to [enable automatic commits](./example/consumer-groups.md#automatic-offset-commits).
The default `auto_commit_interval_ms` is 5000.

When the interval expires, the next `Poll` enqueues the current positions without waiting for the
server. It does not commit while the application is processing. If workers process records in
parallel, keep automatic commits disabled and explicitly commit processed offsets. `Close` drains
pending commits and submits a periodic commit only if due. Use `CommitSync` to confirm the final positions.

The group's `timeout_ms` bounds commits, committed-position recovery, and each latest lookup (default 30000). For Admin offset operations, use `connection.GetAdmin(request_timeout_ms, admin)` to set a separate deadline for that handle.

For buckets with no saved position, `options.auto_offset_reset` accepts `"earliest"` (default),
`"latest"`, or `"none"` to return an error. These values are case-insensitive. A lookup or authorization failure does not trigger this fallback.

| Admin method | Use |
| --- | --- |
| `ListConsumerGroups` / `ListConsumerGroupOffsets` | List visible groups or all visible saved positions for one group. |
| `GetConsumerOffsets` | Query selected buckets. A missing position has no value. |
| `AlterConsumerGroupOffsets` / `DeleteConsumerGroupOffsets` | Reset or remove selected positions. Check `OffsetCommitResult::Ok()` and inspect failed buckets. |
| `DeleteConsumerGroups` | Delete groups and their offsets. The return status fails if any group fails; inspect the output for each group. |

Stop writers to the group's offsets before resetting or deleting positions. A later commit can recreate them.

## `BatchScanner`

One-shot bounded scan of a single bucket. Obtained from `TableScan::CreateBucketBatchScanner()`. The scan runs on the first call below, yields its single batch once, then is spent.

| Method                                                       |  Description                                        |
|--------------------------------------------------------------|-----------------------------------------------------|
| `NextBatch(ArrowRecordBatches& out) -> Result`               | Run the scan; returns the batch once, then empty    |
| `CollectAllBatches(ArrowRecordBatches& out) -> Result`       | Drain the scanner into all of its batches           |

## `GenericRow`

`GenericRow` is a **write-only** row used for append, upsert, delete, and lookup key construction. For reading field values from scan or lookup results, see [`RowView`](#rowview) and [`LookupResult`](#lookupresult).

### Index-Based Setters

| Method                                                    |  Description                   |
|-----------------------------------------------------------|--------------------------------|
| `SetNull(size_t idx)`                                     | Set field to null              |
| `SetBool(size_t idx, bool value)`                         | Set boolean value              |
| `SetInt32(size_t idx, int32_t value)`                     | Set 32-bit integer             |
| `SetInt64(size_t idx, int64_t value)`                     | Set 64-bit integer             |
| `SetFloat32(size_t idx, float value)`                     | Set 32-bit float               |
| `SetFloat64(size_t idx, double value)`                    | Set 64-bit float               |
| `SetString(size_t idx, const std::string& value)`         | Set string value               |
| `SetBytes(size_t idx, const std::vector<uint8_t>& value)` | Set binary data                |
| `SetDate(size_t idx, const Date& value)`                  | Set date value                 |
| `SetTime(size_t idx, const Time& value)`                  | Set time value                 |
| `SetTimestampNtz(size_t idx, const Timestamp& value)`     | Set timestamp without timezone |
| `SetTimestampLtz(size_t idx, const Timestamp& value)`     | Set timestamp with timezone    |
| `SetDecimal(size_t idx, const std::string& value)`        | Set decimal from string        |
| `SetArray(size_t idx, ArrayWriter&& writer)`              | Set array value (consumes the writer) |
| `SetMap(size_t idx, MapWriter&& writer)`                  | Set map value (consumes the writer)   |
| `SetRow(size_t idx, GenericRow&& nested)`                 | Set ROW value from a nested row (consumes it) |

### Name-Based Setters

When using `table.NewRow()`, the `Set()` method auto-routes to the correct type based on the schema:

| Method                                                   | Description                       |
|----------------------------------------------------------|-----------------------------------|
| `Set(const std::string& name, std::nullptr_t)`           | Set field to null by column name  |
| `Set(const std::string& name, bool value)`               | Set boolean by column name        |
| `Set(const std::string& name, int32_t value)`            | Set integer by column name        |
| `Set(const std::string& name, int64_t value)`            | Set big integer by column name    |
| `Set(const std::string& name, float value)`              | Set float by column name          |
| `Set(const std::string& name, double value)`             | Set double by column name         |
| `Set(const std::string& name, const std::string& value)` | Set string/decimal by column name |
| `Set(const std::string& name, const Date& value)`        | Set date by column name           |
| `Set(const std::string& name, const Time& value)`        | Set time by column name           |
| `Set(const std::string& name, const Timestamp& value)`   | Set timestamp by column name      |
| `Set(const std::string& name, ArrayWriter&& writer)`     | Set array value by column name    |
| `Set(const std::string& name, MapWriter&& writer)`       | Set map value by column name      |
| `Set(const std::string& name, GenericRow&& nested)`      | Set ROW value by column name      |

## `VariantView` and `Variant`

After checking `IsNull` for SQL NULL, call `GetVariant(index)` or
`GetVariant(name)` on a `RowView`, `LookupResult` or `PrefixRowView`.
For a nested value, keep the owning `Value` alive and call `GetVariant()` on it.

`VariantView` borrows the binary `metadata` and `value` buffers as
`std::string_view`. Keep the source row, result or value alive while using the
view. `GetField(name)` and `GetElement(index)` return an owned
`std::optional<Variant>`. Missing children yield `std::nullopt`; JSON null is
a present value whose `ToJson()` returns `"null"`. Call `View()` on an owned
`Variant` to navigate further.

## `RowView`

Read-only row view for scan results. Provides zero-copy access to string and bytes data. `RowView` shares ownership of the underlying scan data via reference counting, so it can safely outlive the `ScanRecords` that produced it.

:::note string_view Lifetime
`GetString()` returns `std::string_view` that borrows from the underlying data. The `string_view` is valid as long as any `RowView` (or `ScanRecord`) referencing the same poll result is alive. Copy to `std::string` if you need the value after all references are gone.
:::

### Index-Based Getters

| Method                                                     |  Description                   |
|------------------------------------------------------------|--------------------------------|
| `FieldCount() -> size_t`                                   | Get the number of fields       |
| `GetType(size_t idx) -> TypeId`                            | Get the type at index          |
| `IsNull(size_t idx) -> bool`                               | Check if field is null         |
| `GetBool(size_t idx) -> bool`                              | Get boolean value at index     |
| `GetInt32(size_t idx) -> int32_t`                          | Get 32-bit integer at index    |
| `GetInt64(size_t idx) -> int64_t`                          | Get 64-bit integer at index    |
| `GetFloat32(size_t idx) -> float`                          | Get 32-bit float at index      |
| `GetFloat64(size_t idx) -> double`                         | Get 64-bit float at index      |
| `GetString(size_t idx) -> std::string_view`                | Get string at index (zero-copy)|
| `GetBytes(size_t idx) -> std::pair<const uint8_t*, size_t>`| Get binary data at index (zero-copy)|
| `GetVariant(size_t idx) -> VariantView`                    | Borrow a VARIANT value by index |
| `GetDate(size_t idx) -> Date`                              | Get date at index              |
| `GetTime(size_t idx) -> Time`                              | Get time at index              |
| `GetTimestamp(size_t idx) -> Timestamp`                    | Get timestamp at index         |
| `IsDecimal(size_t idx) -> bool`                            | Check if field is a decimal type|
| `GetDecimalString(size_t idx) -> std::string`              | Get decimal as string at index |

### Complex Getters (ARRAY / MAP / ROW)

| Method                                       |  Description                                                 |
|----------------------------------------------|--------------------------------------------------------------|
| `GetValue(size_t idx) -> Value`              | Get a complex column as a recursive [`Value`](#value) handle |
| `GetValue(const std::string& name) -> Value` | Same, by column name                                         |

Navigate the returned [`Value`](#value) with `At` / `KeyAt` / `ValueAt` / `Field` and read leaves with its `Get*()` methods.

### Name-Based Getters

| Method                                                  |  Description                       |
|---------------------------------------------------------|------------------------------------|
| `IsNull(const std::string& name) -> bool`               | Check if field is null by name     |
| `GetBool(const std::string& name) -> bool`              | Get boolean by column name         |
| `GetInt32(const std::string& name) -> int32_t`          | Get 32-bit integer by column name  |
| `GetInt64(const std::string& name) -> int64_t`          | Get 64-bit integer by column name  |
| `GetFloat32(const std::string& name) -> float`          | Get 32-bit float by column name    |
| `GetFloat64(const std::string& name) -> double`         | Get 64-bit float by column name    |
| `GetString(const std::string& name) -> std::string_view`| Get string by column name          |
| `GetBytes(const std::string& name) -> std::pair<const uint8_t*, size_t>` | Get binary data by column name |
| `GetVariant(const std::string& name) -> VariantView` | Borrow a VARIANT value by column name |
| `GetDate(const std::string& name) -> Date`              | Get date by column name            |
| `GetTime(const std::string& name) -> Time`              | Get time by column name            |
| `GetTimestamp(const std::string& name) -> Timestamp`    | Get timestamp by column name       |
| `GetDecimalString(const std::string& name) -> std::string` | Get decimal as string by column name |

## `ScanRecord`

`ScanRecord` is a value type that can be freely copied, stored, and accumulated across multiple `Poll()` calls. It shares ownership of the underlying scan data via reference counting.

| Field         | Type         |  Description                                                        |
|---------------|--------------|---------------------------------------------------------------------|
| `offset`      | `int64_t`    | Record offset in the log                                            |
| `timestamp`   | `int64_t`    | Record timestamp                                                    |
| `change_type` | `ChangeType` | Change type (AppendOnly, Insert, UpdateBefore, UpdateAfter, Delete) |
| `row`         | `RowView`    | Row data (value type, shares ownership via reference counting)      |

## `ScanRecords`

### Flat Access

| Method                                  |  Description                               |
|-----------------------------------------|--------------------------------------------|
| `Count() -> size_t`                     | Total number of records across all buckets |
| `IsEmpty() -> bool`                     | Check if empty                             |
| `begin() / end()`                       | Iterator support for range-based for loops |

Flat iteration over all records (regardless of bucket):

```cpp
for (const auto& rec : records) {
    std::cout << "offset=" << rec.offset << std::endl;
}
```

### Per-Bucket Access

| Method                                                          |  Description                                                          |
|-----------------------------------------------------------------|-----------------------------------------------------------------------|
| `BucketCount() -> size_t`                                       | Number of distinct buckets                                            |
| `Buckets() -> std::vector<TableBucket>`                         | List of distinct buckets                                              |
| `Records(const TableBucket& bucket) -> BucketRecords`              | Records for a specific bucket (empty if bucket not present)           |
| `BucketAt(size_t idx) -> BucketRecords`                            | Records by bucket index (0-based, O(1))                               |

## `BucketRecords`

A bundle of scan records belonging to a single bucket. Obtained from `ScanRecords::Records()` or `ScanRecords::BucketAt()`. `BucketRecords` is a value type — it shares ownership of the underlying scan data via reference counting, so it can safely outlive the `ScanRecords` that produced it.

| Method                                         |  Description                               |
|------------------------------------------------|--------------------------------------------|
| `Size() -> size_t`                         | Number of records in this bucket           |
| `Empty() -> bool`                          | Check if empty                             |
| `Bucket() -> const TableBucket&`           | Get the bucket                             |
| `operator[](size_t idx) -> ScanRecord`     | Access record by index within this bucket  |
| `begin() / end()`                          | Iterator support for range-based for loops |

## `TableBucket`

| Field / Method                        |  Description                                    |
|---------------------------------------|-------------------------------------------------|
| `table_id -> int64_t`                    | Table ID                                        |
| `bucket_id -> int32_t`                   | Bucket ID                                       |
| `partition_id -> std::optional<int64_t>` | Partition ID (empty if non-partitioned)         |
| `operator==(const TableBucket&) -> bool` | Equality comparison                             |

## `LookupResult`

Read-only result for lookup operations. Provides zero-copy access to field values.

### Metadata

| Method                      |  Description                   |
|-----------------------------|--------------------------------|
| `Found() -> bool`           | Whether a matching row was found |
| `FieldCount() -> size_t`    | Get the number of fields       |

### Index-Based Getters

| Method                                                     |  Description                   |
|------------------------------------------------------------|--------------------------------|
| `GetType(size_t idx) -> TypeId`                            | Get the type at index          |
| `IsNull(size_t idx) -> bool`                               | Check if field is null         |
| `GetBool(size_t idx) -> bool`                              | Get boolean value at index     |
| `GetInt32(size_t idx) -> int32_t`                          | Get 32-bit integer at index    |
| `GetInt64(size_t idx) -> int64_t`                          | Get 64-bit integer at index    |
| `GetFloat32(size_t idx) -> float`                          | Get 32-bit float at index      |
| `GetFloat64(size_t idx) -> double`                         | Get 64-bit float at index      |
| `GetString(size_t idx) -> std::string_view`                | Get string at index (zero-copy)|
| `GetBytes(size_t idx) -> std::pair<const uint8_t*, size_t>`| Get binary data at index (zero-copy)|
| `GetVariant(size_t idx) -> VariantView`                    | Borrow a VARIANT value by index |
| `GetDate(size_t idx) -> Date`                              | Get date at index              |
| `GetTime(size_t idx) -> Time`                              | Get time at index              |
| `GetTimestamp(size_t idx) -> Timestamp`                    | Get timestamp at index         |
| `IsDecimal(size_t idx) -> bool`                            | Check if field is a decimal type|
| `GetDecimalString(size_t idx) -> std::string`              | Get decimal as string at index |

### Complex Getters (ARRAY / MAP / ROW)

`GetValue(size_t idx) -> Value` and `GetValue(const std::string& name) -> Value`, same as on [`RowView`](#rowview). Navigate the returned [`Value`](#value).

### Name-Based Getters

| Method                                                  |  Description                       |
|---------------------------------------------------------|------------------------------------|
| `IsNull(const std::string& name) -> bool`               | Check if field is null by name     |
| `GetBool(const std::string& name) -> bool`              | Get boolean by column name         |
| `GetInt32(const std::string& name) -> int32_t`          | Get 32-bit integer by column name  |
| `GetInt64(const std::string& name) -> int64_t`          | Get 64-bit integer by column name  |
| `GetFloat32(const std::string& name) -> float`          | Get 32-bit float by column name    |
| `GetFloat64(const std::string& name) -> double`         | Get 64-bit float by column name    |
| `GetString(const std::string& name) -> std::string_view`| Get string by column name          |
| `GetBytes(const std::string& name) -> std::pair<const uint8_t*, size_t>` | Get binary data by column name |
| `GetVariant(const std::string& name) -> VariantView` | Borrow a VARIANT value by column name |
| `GetDate(const std::string& name) -> Date`              | Get date by column name            |
| `GetTime(const std::string& name) -> Time`              | Get time by column name            |
| `GetTimestamp(const std::string& name) -> Timestamp`    | Get timestamp by column name       |
| `GetDecimalString(const std::string& name) -> std::string` | Get decimal as string by column name |

## `PrefixLookupResult`

Read-only result of a prefix lookup — zero or more matched rows. Each row is a `PrefixRowView` exposing the same scalar getters as [`RowView`](#rowview) (index- and name-based) plus `GetValue(...)` for complex (ARRAY / MAP / ROW) columns.

| Method                                  | Description                                       |
|-----------------------------------------|---------------------------------------------------|
| `Size() -> size_t`                      | Number of matched rows                            |
| `IsEmpty() -> bool`                     | Whether the result has no rows                    |
| `GetRow(size_t index) -> PrefixRowView` | Get the row at `index` (throws if out of range)   |

## `ArrowRecordBatch`

| Method                                                         | Description                          |
|----------------------------------------------------------------|--------------------------------------|
| `GetArrowRecordBatch() -> std::shared_ptr<arrow::RecordBatch>` | Get the underlying Arrow RecordBatch |
| `Available() -> bool`                                          | Check if the batch is valid          |
| `NumRows() -> int64_t`                                         | Number of rows in the batch          |
| `GetTableId() -> int64_t`                                      | Table ID                             |
| `GetPartitionId() -> int64_t`                                  | Partition ID                         |
| `GetBucketId() -> int32_t`                                     | Bucket ID                            |
| `GetBaseOffset() -> int64_t`                                   | First record offset                  |
| `GetLastOffset() -> int64_t`                                   | Last record offset                   |
| `GetCommitTimestamp() -> int64_t`                              | Commit time in epoch milliseconds    |
| `GetSchemaId() -> int32_t`                                     | Schema ID from the source log batch |

`GetCommitTimestamp()` returns `ArrowRecordBatch::NO_COMMIT_TIMESTAMP` (`-1`)
when the batch carries no single timestamp, which is the case for a limit scan
because it merges several log batches into one Arrow batch.

`GetSchemaId()` returns the ID of the schema the log batch was written with. It can
differ from the schema of the batch's columns, because the scanner aligns every batch
to the table schema it was created with. It returns `ArrowRecordBatch::NO_SCHEMA_ID`
(`-1`) for a limit scan, which merges several log batches into one.

## `ArrowRecordBatches`

| Method                   |  Description                               |
|--------------------------|--------------------------------------------|
| `Size() -> size_t`       | Number of batches                          |
| `Empty() -> bool`        | Check if empty                             |
| `operator[](size_t idx)` | Access batch by index                      |
| `begin() / end()`        | Iterator support for range-based for loops |

## `Schema`

| Method                            |  Description                |
|-----------------------------------|-----------------------------|
| `NewBuilder() -> Schema::Builder` | Create a new schema builder |
| `FromArrow(std::shared_ptr<arrow::Schema> schema, std::vector<std::string> primary_keys = {}) -> Schema` | Build a schema from an existing Arrow schema (escape hatch; prefer `DataType::Map` / `DataType::Row`) |

## `Schema::Builder`

| Method                                                                 |  Description            |
|------------------------------------------------------------------------|-------------------------|
| `AddColumn(const std::string& name, const DataType& type) -> Builder&` | Add a column            |
| `SetPrimaryKeys(const std::vector<std::string>& keys) -> Builder&`     | Set primary key columns |
| `SetAutoIncrementColumn(std::string column) -> Builder&`               | Set the auto increment column. Must be an `INT` or `BIGINT` column of a primary-key table, and not a primary-key column itself. |
| `Build() -> Schema`                                                    | Build the schema        |

## `TableDescriptor`

| Method                                     |  Description                          |
|--------------------------------------------|---------------------------------------|
| `NewBuilder() -> TableDescriptor::Builder` | Create a new table descriptor builder |

## `TableDescriptor::Builder`

| Method                                                                            | Description                |
|-----------------------------------------------------------------------------------|----------------------------|
| `SetSchema(const Schema& schema) -> Builder&`                                     | Set the table schema       |
| `SetPartitionKeys(const std::vector<std::string>& keys) -> Builder&`              | Set partition key columns  |
| `SetBucketCount(int32_t count) -> Builder&`                                       | Set the number of buckets  |
| `SetBucketKeys(const std::vector<std::string>& keys) -> Builder&`                 | Set bucket key columns     |
| `SetProperty(const std::string& key, const std::string& value) -> Builder&`       | Set a table property       |
| `SetCustomProperty(const std::string& key, const std::string& value) -> Builder&` | Set a custom property      |
| `SetComment(const std::string& comment) -> Builder&`                              | Set a table comment        |
| `Build() -> TableDescriptor`                                                      | Build the table descriptor |

## `DataType`

### Factory Methods

| Method                                        |  Description                       |
|-----------------------------------------------|------------------------------------|
| `DataType::Boolean()`                         | Boolean type                       |
| `DataType::TinyInt()`                         | 8-bit signed integer               |
| `DataType::SmallInt()`                        | 16-bit signed integer              |
| `DataType::Int()`                             | 32-bit signed integer              |
| `DataType::BigInt()`                          | 64-bit signed integer              |
| `DataType::Float()`                           | 32-bit floating point              |
| `DataType::Double()`                          | 64-bit floating point              |
| `DataType::String()`                          | UTF-8 string                       |
| `DataType::Bytes()`                           | Binary data                        |
| `DataType::Date()`                            | Date (days since epoch)            |
| `DataType::Time()`                            | Time (milliseconds since midnight) |
| `DataType::Timestamp(int precision)`          | Timestamp without timezone         |
| `DataType::TimestampLtz(int precision)`       | Timestamp with timezone            |
| `DataType::Decimal(int precision, int scale)` | Decimal with precision and scale   |
| `DataType::Array(DataType element)`           | Array of the given element type    |
| `DataType::Map(DataType key, DataType value)` | Map of key/value types (either may be complex) |
| `DataType::Row(std::vector<std::pair<std::string, DataType>> fields)` | Row of named fields (types may be complex) |

`MAP` / `ROW` (and arrays nesting them) compose to any depth; the binding lowers them to Arrow internally when the table is created or a writer is built.

### Accessors

| Method                              |  Description                                |
|-------------------------------------|---------------------------------------------|
| `id() -> TypeId`                    | Get the type ID                             |
| `precision() -> int`               | Get precision (for Decimal/Timestamp types) |
| `scale() -> int`                   | Get scale (for Decimal type)                |
| `nullable() -> bool`               | Returns `true` if this type is nullable (default), `false` if `NOT NULL` |
| `element_type() -> const DataType*` | Get element type (for Array type, nullptr otherwise) |
| `key_type() / value_type() -> const DataType*` | MAP key / value types (nullptr otherwise) |
| `field_count() -> size_t`          | ROW field count (0 otherwise)               |
| `field_name(size_t i) -> const std::string&` | ROW field name at `i`             |
| `field_type(size_t i) -> const DataType*` | ROW field type at `i`                  |
| `NotNull() -> DataType`            | Returns a copy of this type with nullable set to `false` |

## `ArrayWriter`

Write-only builder for array column values. Constructed with a fixed size and element type, then populated element-by-element. Move-only — consumed by `GenericRow::SetArray()` or `ArrayWriter::SetArray()` for nested arrays. For arrays whose element is a `ROW` / `MAP`, construct from an Arrow element type (`arrow::struct_(...)` / `arrow::map(...)`).

| Method                                                    |  Description                              |
|-----------------------------------------------------------|-------------------------------------------|
| `ArrayWriter(size_t size, DataType element_type)`         | Create an array writer; element may be complex (`DataType::Map`/`Row`) |
| `ArrayWriter(size_t size, std::shared_ptr<arrow::DataType> element_type)` | Arrow escape hatch for the element type |
| `SetNull(size_t idx)`                                     | Set element to null                       |
| `SetBool(size_t idx, bool value)`                         | Set boolean element                       |
| `SetInt32(size_t idx, int32_t value)`                     | Set 32-bit integer element                |
| `SetInt64(size_t idx, int64_t value)`                     | Set 64-bit integer element                |
| `SetFloat32(size_t idx, float value)`                     | Set 32-bit float element                  |
| `SetFloat64(size_t idx, double value)`                    | Set 64-bit float element                  |
| `SetString(size_t idx, const std::string& value)`         | Set string element                        |
| `SetBytes(size_t idx, const std::vector<uint8_t>& value)` | Set binary element                        |
| `SetDate(size_t idx, const Date& value)`                  | Set date element                          |
| `SetTime(size_t idx, const Time& value)`                  | Set time element                          |
| `SetTimestampNtz(size_t idx, const Timestamp& value)`     | Set timestamp without timezone element    |
| `SetTimestampLtz(size_t idx, const Timestamp& value)`     | Set timestamp with timezone element       |
| `SetDecimal(size_t idx, const std::string& value)`        | Set decimal element from string           |
| `SetArray(size_t idx, ArrayWriter&& nested)`              | Set nested array element (consumes nested)|
| `SetRow(size_t idx, GenericRow&& row)`                    | Set ROW element (consumes the row)        |
| `SetMap(size_t idx, MapWriter&& map)`                     | Set MAP element (consumes the map)        |

## `MapWriter`

Write-only builder for map column values. Construct with the key/value types, then for each entry set the key and value and call `Commit()`. Keys cannot be null; an unset value defaults to null. Move-only — consumed by `GenericRow::SetMap()`, `ArrayWriter::SetMap()`, and `MapWriter::SetValueMap()`. For a key/value that is itself a `ROW` / `MAP` / `ARRAY`, construct from Arrow types and use the `SetValue{Row,Map,Array}` setters.

| Method                                                                                                              | Description                                                       |
|---------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------|
| `MapWriter(size_t capacity, DataType key_type, DataType value_type)`                                                | Create a map writer; key/value may be complex (`DataType::Map`/`Row`/`Array`) |
| `MapWriter(size_t capacity, std::shared_ptr<arrow::DataType> key_type, std::shared_ptr<arrow::DataType> value_type)`| Arrow escape hatch for key/value types                            |
| `SetKey{Bool,Int32,Int64,Float32,Float64,String,Bytes,Date,Time,Timestamp,Decimal}(...)`                            | Stage the entry key (NTZ vs LTZ chosen from the declared key type)|
| `SetValueNull()`                                                                                                    | Stage a null entry value                                          |
| `SetValue{Bool,Int32,Int64,Float32,Float64,String,Bytes,Date,Time,Timestamp,Decimal}(...)`                          | Stage the entry value (NTZ vs LTZ from the declared value type)   |
| `SetValueRow(GenericRow&&)` / `SetValueMap(MapWriter&&)` / `SetValueArray(ArrayWriter&&)`                            | Stage a compound entry value (consumes the writer)                |
| `Commit()`                                                                                                          | Append the staged key/value as one map entry                      |

## `Value`

Read-only handle for a complex (`ARRAY` / `MAP` / `ROW`) column value, obtained from `RowView::GetValue()`, `LookupResult::GetValue()`, or `PrefixRowView::GetValue()`. **Navigate** to children with `At` / `KeyAt` / `ValueAt` / `Field` (each returns a child `Value`); **read** a leaf with the `Get*()` methods. A typed read on a null or wrong-typed value throws. Move-only; owns a Rust handle released on destruction.

### Leaf reads

| Method                              |  Description                  |
|-------------------------------------|-------------------------------|
| `Type() -> TypeId`                  | Type of this value            |
| `IsNull() -> bool`                  | Whether this value is null    |
| `GetBool() -> bool`                 | Read a boolean leaf           |
| `GetInt32() -> int32_t`             | Read a 32-bit integer leaf    |
| `GetInt64() -> int64_t`             | Read a 64-bit integer leaf    |
| `GetFloat32() -> float`             | Read a 32-bit float leaf      |
| `GetFloat64() -> double`            | Read a 64-bit float leaf      |
| `GetString() -> std::string`        | Read a string leaf            |
| `GetBytes() -> std::vector<uint8_t>`| Read a binary leaf            |
| `GetVariant() -> VariantView`        | Borrow a VARIANT leaf         |
| `GetDate() -> Date`                 | Read a date leaf              |
| `GetTime() -> Time`                 | Read a time leaf              |
| `GetTimestamp() -> Timestamp`       | Read a timestamp leaf         |
| `GetDecimalString() -> std::string` | Read a decimal leaf as string |

### Navigation

| Method                                       |  Description                       |
|----------------------------------------------|------------------------------------|
| `Size() -> size_t`                           | Element count (ARRAY) / entries (MAP) |
| `FieldCount() -> size_t`                     | Field count (ROW)                  |
| `At(size_t i) -> Value`                      | ARRAY element `i`                  |
| `KeyAt(size_t i) -> Value`                   | MAP key at entry `i`               |
| `ValueAt(size_t i) -> Value`                 | MAP value at entry `i`             |
| `Field(size_t i) -> Value`                   | ROW field `i`                      |
| `Field(const std::string& name) -> Value`    | ROW field by name                  |

## `TablePath`

| Method / Field                                                     |  Description          |
|--------------------------------------------------------------------|-----------------------|
| `TablePath(const std::string& database, const std::string& table)` | Create a table path   |
| `database_name -> std::string`                                     | Database name         |
| `table_name -> std::string`                                        | Table name            |
| `ToString() -> std::string`                                        | String representation |

## `TableInfo`

| Field               | Type                                           | Description                         |
|---------------------|------------------------------------------------|-------------------------------------|
| `table_id`          | `int64_t`                                      | Table ID                            |
| `schema_id`         | `int32_t`                                      | Schema ID                           |
| `table_path`        | `TablePath`                                    | Table path                          |
| `created_time`      | `int64_t`                                      | Creation timestamp                  |
| `modified_time`     | `int64_t`                                      | Last modification timestamp         |
| `primary_keys`      | `std::vector<std::string>`                     | Primary key columns                 |
| `bucket_keys`       | `std::vector<std::string>`                     | Bucket key columns                  |
| `partition_keys`    | `std::vector<std::string>`                     | Partition key columns               |
| `num_buckets`       | `int32_t`                                      | Number of buckets                   |
| `has_primary_key`   | `bool`                                         | Whether the table has a primary key |
| `is_partitioned`    | `bool`                                         | Whether the table is partitioned    |
| `properties`        | `std::unordered_map<std::string, std::string>` | Table properties                    |
| `custom_properties` | `std::unordered_map<std::string, std::string>` | Custom properties                   |
| `comment`           | `std::string`                                  | Table comment                       |
| `schema`            | `Schema`                                       | Table schema                        |

## Temporal Types

### `Date`

| Method                                        |  Description                 |
|-----------------------------------------------|------------------------------|
| `Date::FromDays(int32_t days)`                | Create from days since epoch |
| `Date::FromYMD(int year, int month, int day)` | Create from year, month, day |
| `Year() -> int`                               | Get year                     |
| `Month() -> int`                              | Get month                    |
| `Day() -> int`                                | Get day                      |

### `Time`

| Method                                            |  Description                                 |
|---------------------------------------------------|----------------------------------------------|
| `Time::FromMillis(int32_t millis)`                | Create from milliseconds since midnight      |
| `Time::FromHMS(int hour, int minute, int second)` | Create from hour, minute, second             |
| `Hour() -> int`                                   | Get hour                                     |
| `Minute() -> int`                                 | Get minute                                   |
| `Second() -> int`                                 | Get second                                   |
| `Millis() -> int64_t`                             | Get sub-second millisecond component (0-999) |

### `Timestamp`

| Method                                                               |  Description                             |
|----------------------------------------------------------------------|------------------------------------------|
| `Timestamp::FromMillis(int64_t millis)`                              | Create from milliseconds since epoch     |
| `Timestamp::FromMillisNanos(int64_t millis, int32_t nanos)`          | Create from milliseconds and nanoseconds |
| `Timestamp::FromTimePoint(std::chrono::system_clock::time_point tp)` | Create from a time point                 |

## `PartitionInfo`

| Field            | Type          |  Description           |
|------------------|---------------|------------------------|
| `partition_id`   | `int64_t`     | Partition ID           |
| `partition_name` | `std::string` | Partition name         |
| `bucket_count`   | `int32_t`     | Partition bucket count |

## `DatabaseDescriptor`

| Field        | Type                                           | Description       |
|--------------|------------------------------------------------|-------------------|
| `comment`    | `std::string`                                  | Database comment  |
| `properties` | `std::unordered_map<std::string, std::string>` | Custom properties |

## `DatabaseInfo`

| Field           | Type                                           |  Description                |
|-----------------|------------------------------------------------|-----------------------------|
| `database_name` | `std::string`                                  | Database name               |
| `comment`       | `std::string`                                  | Database comment            |
| `properties`    | `std::unordered_map<std::string, std::string>` | Custom properties           |
| `created_time`  | `int64_t`                                      | Creation timestamp          |
| `modified_time` | `int64_t`                                      | Last modification timestamp |

## `LakeSnapshot`

| Field            | Type                        |  Description       |
|------------------|-----------------------------|--------------------|
| `snapshot_id`    | `int64_t`                   | Snapshot ID        |
| `bucket_offsets` | `std::vector<BucketOffset>` | All bucket offsets |

## `BucketOffset`

| Field          | Type      | Description  |
|----------------|-----------|--------------|
| `table_id`     | `int64_t` | Table ID     |
| `partition_id` | `int64_t` | Partition ID |
| `bucket_id`    | `int32_t` | Bucket ID    |
| `offset`       | `int64_t` | Offset value |

## `OffsetSpec`

| Method                                             | Description                             |
|----------------------------------------------------|-----------------------------------------|
| `OffsetSpec::Earliest()`                          | Query for the earliest available offset |
| `OffsetSpec::Latest()`                            | Query for the latest offset             |
| `OffsetSpec::Timestamp(int64_t timestamp_ms)`     | Query offset at a specific timestamp    |

## Constants

| Constant                 |  Value |  Description                                            |
|--------------------------|--------|---------------------------------------------------------|
| `fluss::EARLIEST_OFFSET` | `-2`   | Start reading from the earliest available offset        |

To start reading from the latest offset (only new records), resolve the current offset via `ListOffsets` before subscribing:

```cpp
std::unordered_map<int32_t, int64_t> offsets;
admin.ListOffsets(table_path, {0}, fluss::OffsetSpec::Latest(), offsets);
scanner.Subscribe(0, offsets[0]);
```

## Enums

### `ChangeType`

| Value          | Short String | Description                      |
|----------------|--------------|----------------------------------|
| `AppendOnly`   | `+A`         | Append-only record               |
| `Insert`       | `+I`         | Inserted row                     |
| `UpdateBefore` | `-U`         | Previous value of an updated row |
| `UpdateAfter`  | `+U`         | New value of an updated row      |
| `Delete`       | `-D`         | Deleted row                      |

You may refer to the following example to convert ChangeType enum to its short string representation.

```cpp
inline const char* ChangeTypeShortString(fluss::ChangeType ct) {
    using fluss::ChangeType;
    switch (ct) {
        case ChangeType::AppendOnly: return "+A";
        case ChangeType::Insert: return "+I";
        case ChangeType::UpdateBefore: return "-U";
        case ChangeType::UpdateAfter: return "+U";
        case ChangeType::Delete: return "-D";
    }
    throw std::invalid_argument("Unknown ChangeType");
}
```

### `TypeId`

| Value          |  Description               |
|----------------|----------------------------|
| `Boolean`      | Boolean type               |
| `TinyInt`      | 8-bit signed integer       |
| `SmallInt`     | 16-bit signed integer      |
| `Int`          | 32-bit signed integer      |
| `BigInt`       | 64-bit signed integer      |
| `Float`        | 32-bit floating point      |
| `Double`       | 64-bit floating point      |
| `String`       | UTF-8 string               |
| `Bytes`        | Binary data                |
| `Date`         | Date                       |
| `Time`         | Time                       |
| `Timestamp`    | Timestamp without timezone |
| `TimestampLtz` | Timestamp with timezone    |
| `Decimal`      | Decimal                    |
| `Array`        | Array of elements          |
| `Map`          | Map of key/value pairs     |
| `Row`          | Row (struct) of fields     |

### `OffsetSpec`

| Value       |  Description                   |
|-------------|--------------------------------|
| `Earliest`  | Earliest available offset      |
| `Latest`    | Latest offset                  |
| `Timestamp` | Offset at a specific timestamp |
