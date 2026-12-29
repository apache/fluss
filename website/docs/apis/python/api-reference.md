---
sidebar_position: 2
---
# API Reference

Complete API reference for the Fluss Python client.

## `Config`

| Method / Property                     | Config Key                            | Description                                                                             |
|---------------------------------------|---------------------------------------|-----------------------------------------------------------------------------------------|
| `Config(properties: dict = None)`     |                                       | Create config from a dict of key-value pairs                                            |
| `bootstrap_servers`                   | `bootstrap.servers`                   | Get/set coordinator server address                                                      |
| `writer_request_max_size`             | `writer.request-max-size`             | Get/set max request size in bytes                                                       |
| `writer_acks`                         | `writer.acks`                         | Get/set acknowledgment setting (`"all"` for all replicas)                               |
| `writer_retries`                      | `writer.retries`                      | Get/set number of retries on failure                                                    |
| `writer_enable_idempotence` | `writer.enable-idempotence` | Deduplicate retried batches using a writer ID and per-bucket sequence numbers. Default: `true`. |
| `writer_max_inflight_requests_per_bucket` | `writer.max-inflight-requests-per-bucket` | Maximum concurrent requests per bucket for idempotent writes. Default: `5`. |
| `writer_retry_backoff_ms` | `writer.retry-backoff-ms` | Initial delay in ms before retrying a batch rejected with a retriable error. Default: `100`. |
| `writer_retry_max_backoff_ms` | `writer.retry-max-backoff-ms` | Exponential backoff cap in ms **before** ±20% jitter. With the default cap of 1,000 ms, the actual delay can approach 1,200 ms. |
| `writer_buffer_memory_size` | `writer.buffer.memory-size` | Write buffer in bytes shared across the connection (64 MiB). Must fit at least one batch. Default: `67108864`. |
| `writer_buffer_wait_timeout_ms` | `writer.buffer.wait-timeout-ms` | Maximum wait for free buffer space in ms. Zero fails immediately if full. Default: unlimited. |
| `writer_batch_size`                   | `writer.batch-size`                   | Get/set write batch size in bytes. Upper bound when dynamic sizing is on; fixed batch size when off |
| `writer_dynamic_batch_size_enabled`   | `writer.dynamic-batch-size.enabled`   | Get/set whether the per-table dynamic batch size estimator is enabled (default `true`)  |
| `writer_dynamic_batch_size_min`       | `writer.dynamic-batch-size-min`       | Get/set the lower bound for the dynamic batch size estimator (default 256 KB; ignored when disabled) |
| `writer_batch_timeout_ms`             | `writer.batch-timeout-ms`             | Get/set max time in ms to wait for a writer batch to fill up before sending             |
| `writer_kv_backpressure_max_throttle_ms` | `writer.kv-backpressure.max-throttle-ms` | Get/set maximum per-bucket KV backpressure throttle in milliseconds (default `3000`) |
| `writer_bucket_no_key_assigner`       | `writer.bucket.no-key-assigner`       | Get/set bucket assignment strategy (`"sticky"` or `"round_robin"`)                      |
| `writer_dynamic_create_partition_enabled` | `writer.dynamic-create-partition.enabled` | Get/set whether a write creates a partition that doesn't exist yet (default `true`); when `false`, such writes fail with `ErrorCode.PARTITION_NOT_EXISTS` |
| `writer_recover_on_out_of_order_sequence` | `writer.recover-on-out-of-order-sequence` | Get/set whether an idempotent writer recovers with a new writer ID when an idle bucket's state expires (default `false`; requires idempotence enabled). See [Writer ID Recovery](#writer-id-recovery) |
| `scanner_remote_log_prefetch_num`     | `scanner.remote-log.prefetch-num`     | Get/set number of remote log segments to prefetch                                       |
| `remote_file_download_thread_num`     | `remote-file.download-thread-num`     | Get/set number of threads for remote log downloads                                      |
| `filesystem_security_token_renewal_backoff_ms` | `filesystem.security-token.renewal-backoff-ms` | Positive retry delay in milliseconds after a failed filesystem token renewal (default `30000`). Until the first token is obtained, the delay is capped at 5 seconds for all errors. |
| `scanner_remote_log_read_concurrency` | `scanner.remote-log.read-concurrency` | Get/set streaming read concurrency within a remote log file                             |
| `scanner_io_tmp_dir`                  | `scanner.io.tmpdir`                  | Parent for remote log downloads; `None` uses the OS temporary directory plus `/fluss`                |
| `scanner_log_max_poll_records`        | `scanner.log.max-poll-records`        | Get/set max number of records returned in a single poll()                               |
| `scanner_log_fetch_max_bytes`         | `scanner.log.fetch.max-bytes`         | Get/set maximum bytes per fetch response for LogScanner                                 |
| `scanner_log_fetch_min_bytes`         | `scanner.log.fetch.min-bytes`         | Get/set minimum bytes the server must accumulate before returning a fetch response      |
| `scanner_log_fetch_wait_max_time_ms`  | `scanner.log.fetch.wait-max-time-ms`  | Get/set maximum time (ms) the server may wait to satisfy min-bytes                      |
| `scanner_log_fetch_max_bytes_for_bucket` | `scanner.log.fetch.max-bytes-for-bucket` | Get/set maximum bytes per fetch response per bucket for LogScanner                |
| `scanner_log_check_crc`               | `scanner.log.check-crc`               | Get/set whether the CRC of fetched log batches is checked (default `true`); batches the server projected are not checked |
| `lookup_queue_size`                   | `lookup.queue-size`                   | Get/set send queue capacity; new lookups wait when it is full. Each bucket also holds up to this many lookups while waiting for a leader; additional lookups for that bucket fail immediately with a buffer exhaustion error (default `25600`) |
| `lookup_max_batch_size`               | `lookup.max-batch-size`               | Get/set maximum number of lookups merged into one request (default `128`)               |
| `lookup_batch_timeout_ms`             | `lookup.batch-timeout-ms`             | Get/set maximum time in ms a lookup waits for its batch to fill (default `100`)         |
| `lookup_max_inflight_requests`        | `lookup.max-inflight-requests`        | Get/set maximum number of unacknowledged lookup requests (default `128`)                |
| `lookup_max_retries`                  | `lookup.max-retries`                  | Get/set maximum number of lookup retries (default `2147483647`). Waiting for a bucket's leader is not a retry, so this is not a lookup timeout |
| `lookup_retry_backoff_ms`             | `lookup.retry-backoff-ms`             | Get/set initial lookup retry backoff in ms, doubling per retry with ±20% jitter; also the initial delay between refreshes of a bucket without a known leader, which grows per bucket and is shared by its lookups. `0` retries and refreshes immediately (default `100`) |
| `lookup_retry_max_backoff_ms`         | `lookup.retry-max-backoff-ms`         | Get/set lookup retry backoff cap in ms, applied before jitter, which also caps the delay between refreshes of a bucket without a known leader; must be >= `lookup_retry_backoff_ms` (default `1000`) |
| `connect_timeout_ms`                  | `connect-timeout`                     | Get/set connection establishment timeout in milliseconds, including TCP connect, API negotiation and SASL authentication |
| `connection_max_idle_time_ms`         | `connection.max-idle-time-ms`         | Get/set the time in ms after which idle cached connections are closed, failing the requests still waiting on them with a retriable error; `0` disables closing idle connections (default `600000`) |
| `security_protocol`                   | `security.protocol`                   | Get/set security protocol (`"PLAINTEXT"` or `"sasl"`)                                   |
| `security_sasl_mechanism`             | `security.sasl.mechanism`             | Get/set SASL mechanism (only `"PLAIN"` is supported)                                    |
| `security_sasl_username`              | `security.sasl.username`              | Get/set SASL username (required when protocol is `"sasl"`)                              |
| `security_sasl_password`              | `security.sasl.password`              | Get/set SASL password (required when protocol is `"sasl"`)                              |
| `security_sasl_authorization_id`      | `security.sasl.authorization-id`      | Get/set the SASL/PLAIN user to act as; requires a server-side proxy grant. `None` or empty uses the authenticated user |

### Writer ID Recovery

When `writer_recover_on_out_of_order_sequence` is `True` (with idempotence enabled), the writer can allocate a new writer ID and replay pending batches when the next batch of a previously acknowledged bucket is rejected with `fluss.ErrorCode.OUT_OF_ORDER_SEQUENCE_EXCEPTION` (for example after idle writer state expires on the server).

- **Recovery requires a known delivery outcome.** Only a bucket-level rejection of the next expected sequence can start recovery. A later batch's acknowledgement cannot confirm an earlier rejected batch. A retriable write RPC that might still reach the server (such as a timeout) continues retrying under the original writer ID, but permanently prevents future writer ID rotation even if a retry succeeds.
- **Tail sequence reclamation and non-retriable bucket errors.** Pre-send failures, `fluss.ErrorCode.DISK_WRITE_LOCKED`, and `fluss.ErrorCode.HISTORICAL_PARTITION_THROTTLED` fail only that batch when the rejected tail sequence can be reclaimed (no prior uncertain attempt and no later batch sequenced on that bucket); if retries are exhausted and tail reclamation is impossible, the shared writer stops fatally. Non-retriable bucket errors without a prior uncertain attempt also fail only that batch: proven pre-append rejections (such as `fluss.ErrorCode.RECORD_TOO_LARGE_EXCEPTION`) adjust sequences on that bucket, whereas unprovable server errors (such as `fluss.ErrorCode.UNKNOWN_SERVER_ERROR`) do not roll back the sequence.
- **Dropped tables and replaced partition IDs.** Pending writes aborted for a dropped table fail with `fluss.ErrorCode.TABLE_NOT_EXIST`, and retries targeting a replaced partition ID fail with `fluss.ErrorCode.PARTITION_NOT_EXISTS`. Other writes can continue, but aborting a sequenced batch for a dropped table permanently prevents future writer ID rotation without stopping the writer immediately.
- **Check where a routing error occurred.** If the client reports `fluss.ErrorCode.INVALID_BUCKET_ROUTING` before sending fresh records because the bucket count changed, retry those records with the same writer. If the server returns `fluss.ErrorCode.INVALID_BUCKET_ROUTING`, the shared writer stops.
- **A fatal error stops writes to every table on the same `FlussConnection`.** Fatal failures include server-side `fluss.ErrorCode.INVALID_BUCKET_ROUTING`, non-reclaimable exhausted retriable errors, terminal request-level failures other than a reclaimable `fluss.ErrorCode.DISK_WRITE_LOCKED` or `fluss.ErrorCode.HISTORICAL_PARTITION_THROTTLED`, failures after an uncertain attempt, and unrecoverable out-of-order errors. Open a new `FlussConnection` to resume writing and avoid blindly replaying records whose delivery outcome is unknown (`error_code == -2` is shared across client errors—inspect the error message for writer-closed cause and delivery status):

| Write state when fatal error occurs | Reported result |
|---|---|
| Triggering write, or sequence-rejected write awaiting a failed recovery | Original triggering / recovery error |
| Explicit acknowledgement in the same response | Success |
| Non-retriable bucket rejection before append, with no earlier uncertain attempt | The bucket's own API error, even if retries remain |
| `fluss.ErrorCode.DISK_WRITE_LOCKED` or `fluss.ErrorCode.HISTORICAL_PARTITION_THROTTLED` with retries exhausted and no earlier uncertain attempt | The write's own API error |
| Aborted in-flight or previously retried sibling write | Client error (`-2`, writer closed + delivery outcome unknown) |
| Unsent queued write or subsequent new write | Client error (`-2`, writer closed + write was not sent) |

If an earlier attempt timed out, a final rejection cannot rule out an append during that earlier attempt.
- **Check each write** using `await handle.wait()` on the returned handle. `await writer.flush()` waits for pending batches to finish without reporting individual batch errors.

```python
config = fluss.Config({"bootstrap.servers": "127.0.0.1:9123"})
config.writer_recover_on_out_of_order_sequence = True
conn = await fluss.FlussConnection.create(config)
table = await conn.get_table(table_path)
writer = table.new_append().create_writer()
handle = writer.append(row)
await writer.flush()
await handle.wait()
```

## `FlussConnection`

| Method                                                    |  Description                          |
|-----------------------------------------------------------|---------------------------------------|
| `await FlussConnection.create(config) -> FlussConnection` | Connect to a Fluss cluster            |
| `conn.get_admin() -> FlussAdmin`                        | Get admin interface                   |
| `await conn.get_table(table_path) -> FlussTable`          | Get a table for read/write operations |
| `await conn.close()`                                      | Close the connection                  |

Supports `async with` statement (async context manager).

## `FlussAdmin`

| Method                                                                                                                |  Description                          |
|-----------------------------------------------------------------------------------------------------------------------|---------------------------------------|
| `await create_database(name, database_descriptor=None, ignore_if_exists=False)`                                       | Create a database                     |
| `await drop_database(name, ignore_if_not_exists=False, cascade=True)`                                                 | Drop a database                       |
| `await list_databases() -> list[str]`                                                                                 | List all databases                    |
| `await database_exists(name) -> bool`                                                                                 | Check if a database exists            |
| `await get_database_info(name) -> DatabaseInfo`                                                                       | Get database metadata                 |
| `await create_table(table_path, table_descriptor, ignore_if_exists=False)`                                            | Create a table                        |
| `await drop_table(table_path, ignore_if_not_exists=False)`                                                            | Drop a table                          |
| `await get_table_info(table_path) -> TableInfo`                                                                       | Get table metadata                    |
| `await list_tables(database_name) -> list[str]`                                                                       | List tables in a database             |
| `await table_exists(table_path) -> bool`                                                                              | Check if a table exists               |
| `await list_offsets(table_path, bucket_ids, offset_spec) -> dict[int, int]`                           | Get offsets for buckets               |
| `await list_partition_offsets(table_path, partition_name, bucket_ids, offset_spec) -> dict[int, int]` | Get offsets for a partition's buckets |
| `await create_partition(table_path, partition_spec, ignore_if_exists=False)`                                          | Create a partition                    |
| `await drop_partition(table_path, partition_spec, ignore_if_not_exists=False)`                                        | Drop a partition                      |
| `await list_partition_infos(table_path) -> list[PartitionInfo]`                                                       | List partitions                       |
| `await get_latest_lake_snapshot(table_path) -> LakeSnapshot`                                                          | Get latest lake snapshot              |
| `await get_server_nodes() -> list[ServerNode]`                                                                        | Get all alive server nodes            |

## `ServerNode`

| Property                 | Description                                                |
|--------------------------|------------------------------------------------------------|
| `.id -> int`             | Server node ID                                             |
| `.host -> str`           | Hostname of the server                                     |
| `.port -> int`           | Port number                                                |
| `.server_type -> str`    | Server type (`"CoordinatorServer"`, `"TabletServer"`, or `"Unknown"`)    |
| `.uid -> str`            | Unique identifier (e.g. `"cs-0"`, `"ts-1"`)               |

`"Unknown"` is used when the client has not yet determined the endpoint type, such as bootstrap endpoints.

## `FlussTable`

| Method                          |  Description                            |
|---------------------------------|-----------------------------------------|
| `new_scan() -> TableScan`       | Create a scan builder                   |
| `new_append() -> TableAppend`   | Create an append builder for log tables |
| `new_upsert() -> TableUpsert`   | Create an upsert builder for PK tables  |
| `new_lookup() -> TableLookup`   | Create a lookup builder for PK tables   |
| `get_table_info() -> TableInfo` | Get table metadata                      |
| `get_table_path() -> TablePath` | Get table path                          |
| `has_primary_key() -> bool`     | Check if table has a primary key        |

| Property                     |  Description                                 |
|------------------------------|----------------------------------------------|
| `.arrow_schema -> pa.Schema` | The Arrow schema `write_arrow_batch` expects |

## `TableScan`

| Method                                                   |  Description                                                        |
|----------------------------------------------------------|---------------------------------------------------------------------|
| `.with_fixed_schema(fixed_schema: bool) -> TableScan` | Align log batches to the scanner schema. Defaults to `False`; projections always use a fixed schema. |
| `.project(indices) -> TableScan`                         | Project columns by index                                            |
| `.project_by_name(names) -> TableScan`                   | Project columns by name                                             |
| `.limit(n) -> TableScan`                                 | Set a positive row limit (enables `create_bucket_batch_scanner`; rejected by log scanners) |
| `.filter(predicate) -> TableScan`                        | Push a filter down for server-side batch pruning (see [`col`](#col)) |
| `await .create_log_scanner() -> LogScanner`              | Create record-based scanner (for `poll()`); on a primary-key table, subscribes to its CDC changelog (per-record `change_type`) |
| `await .create_record_batch_log_scanner() -> LogScanner` | Create batch-based scanner (for `poll_arrow()`, `to_arrow()`, etc.); log tables only — no per-record change types |
| `.create_bucket_batch_scanner(bucket) -> BatchScanner`   | Bounded scan of one bucket (requires `limit`; runs on first `next_batch()`) |

## `col`

`fluss.col(name)` returns a `ColumnRef` used to build a filter for
`TableScan.filter()`. Pruning is conservative: a returned batch may still hold
non-matching rows, so apply the predicate again on the results.

| Method                                    |  Description                            |
|-------------------------------------------|-----------------------------------------|
| `col(name) >= value` (`>`, `<`, `<=`, `==`, `!=`) | Comparison predicate               |
| `.equal(v)`, `.not_equal(v)`              | Same as `==` and `!=`                   |
| `.less_than(v)`, `.less_or_equal(v)`      | Same as `<` and `<=`                    |
| `.greater_than(v)`, `.greater_or_equal(v)`| Same as `>` and `>=`                    |
| `.is_null()`, `.is_not_null()`            | Prune on the batch's null count         |
| `.starts_with(p)`, `.ends_with(s)`, `.contains(i)` | String predicates              |
| `.is_in(values)`, `.not_in(values)`       | Set membership                          |

Predicates combine with `&` and `|` (or `and_()` and `or_()`).

Literals are plain Python values, and the column's type decides how they are
encoded, so `col("id") >= 200` works for any integer column and an out-of-range
literal is rejected when the scanner is created:

| Python type          | Fluss column types                                  |
|----------------------|-----------------------------------------------------|
| `bool`               | BOOLEAN                                             |
| `int`                | TINYINT, SMALLINT, INT, BIGINT (range-checked)       |
| `float`              | DOUBLE, and FLOAT when exactly representable         |
| `str`                | CHAR, STRING                                        |
| `bytes`              | BINARY, BYTES                                       |
| `None`               | not comparable; use `.is_null()` / `.is_not_null()`  |
| `decimal.Decimal`    | DECIMAL, rejected if the column's scale cannot hold it exactly |
| `datetime.date`      | DATE                                                |
| `datetime.time`      | TIME                                                |
| `datetime.datetime`  | TIMESTAMP when naive, TIMESTAMP_LTZ when tz-aware    |

```python
from fluss import col

hot = (col("id") >= 200) & col("name").starts_with("high")
scanner = await table.new_scan().filter(hot).create_log_scanner()
```

## `TableAppend`

Builder for creating an `AppendWriter`. Obtain via `FlussTable.new_append()`.

| Method                             |  Description             |
|------------------------------------|--------------------------|
| `.create_writer() -> AppendWriter` | Create the append writer |

## `TableUpsert`

Builder for creating an `UpsertWriter`. Obtain via `FlussTable.new_upsert()`.

| Method                                             |  Description                               |
|----------------------------------------------------|--------------------------------------------|
| `.partial_update_by_name(columns) -> TableUpsert`  | Configure partial update by column names   |
| `.partial_update_by_index(indices) -> TableUpsert` | Configure partial update by column indices |
| `.create_writer() -> UpsertWriter`                 | Create the upsert writer                   |

## `TableLookup`

Builder for creating a `Lookuper` or `PrefixLookuper`. Obtain via `FlussTable.new_lookup()`.

| Method                                              |  Description                              |
|-----------------------------------------------------|-------------------------------------------|
| `.create_lookuper() -> Lookuper`                    | Create a primary key lookuper             |
| `.lookup_by(column_names) -> TablePrefixLookup`     | Switch to prefix-scan mode for the given columns (partition keys + bucket keys) |

## `TablePrefixLookup`

Builder for creating a `PrefixLookuper`. Obtain via `TableLookup.lookup_by(columns)`.

| Method                                     |  Description              |
|--------------------------------------------|---------------------------|
| `.create_lookuper() -> PrefixLookuper`     | Create the prefix lookuper |

## `AppendWriter`

| Method                                           |  Description                        |
|--------------------------------------------------|-------------------------------------|
| `.append(row) -> WriteResultHandle`              | Append a row (dict, list, or tuple) |
| `.write_arrow(table)`                            | Write a PyArrow Table               |
| `.write_arrow_batch(batch) -> WriteResultHandle` | Write a PyArrow RecordBatch, whose column types must match `table.arrow_schema` |
| `.write_pandas(df)`                              | Write a Pandas DataFrame            |
| `await .flush()`                                 | Flush all pending writes            |

## `UpsertWriter`

| Method                              |  Description                          |
|-------------------------------------|---------------------------------------|
| `.upsert(row) -> WriteResultHandle` | Upsert a row (insert or update by PK) |
| `.delete(pk) -> WriteResultHandle`  | Delete a row by primary key           |
| `await .flush()`                    | Flush all pending operations          |

## `WriteResultHandle`

| Method          |  Description                                 |
|-----------------|----------------------------------------------|
| `await .wait()` | Wait for server acknowledgment of this write |

## `Lookuper`

| Method                              |  Description                |
|-------------------------------------|-----------------------------|
| `await .lookup(pk) -> dict \| None` | Lookup a row by primary key |

## `PrefixLookuper`

| Method                                        |  Description                                |
|-----------------------------------------------|---------------------------------------------|
| `await .lookup(prefix) -> list[dict]`         | Lookup all rows matching a prefix key       |

## `LogScanner`

| Method                                                        |  Description                                                                     |
|---------------------------------------------------------------|----------------------------------------------------------------------------------|
| `.subscribe(bucket_id, start_offset)`                         | Subscribe to a bucket                                                            |
| `.subscribe_buckets(bucket_offsets)`                          | Subscribe to multiple buckets (`{bucket_id: offset}`)                            |
| `.subscribe_partition(partition_id, bucket_id, start_offset)` | Subscribe to a partition bucket                                                  |
| `.subscribe_partition_buckets(partition_bucket_offsets)`      | Subscribe to multiple partition+bucket combos (`{(part_id, bucket_id): offset}`) |
| `.unsubscribe(bucket_id)`                                     | Unsubscribe from a bucket (non-partitioned tables)                               |
| `.unsubscribe_partition(partition_id, bucket_id)`             | Unsubscribe from a partition bucket                                              |
| `await .poll(timeout_ms) -> ScanRecords`                      | Poll individual records (record scanner only)                                    |
| `await .poll_arrow(timeout_ms) -> pa.Table`                   | Poll as Arrow Table (batch scanner only)                                         |
| `await .poll_record_batch(timeout_ms) -> list[RecordBatch]`   | Poll batches with [per-bucket offsets](./example/log-tables.md#saving-progress-per-bucket) and schema IDs (batch scanner only)                                  |
| `.to_arrow_batch_reader() -> pa.RecordBatchReader`            | [Blocking reader](./example/log-tables.md#reading-one-arrow-batch-at-a-time) up to the latest offsets at creation (batch scanner only). |
| `await .to_arrow() -> pa.Table`                               | Read all subscribed data as Arrow Table (batch scanner only)                     |
| `await .to_pandas() -> pd.DataFrame`                          | Read all subscribed data as DataFrame (batch scanner only)                       |

> **Note:** Overlapping `poll_*` / `to_arrow*` / `to_arrow_batch_reader` calls on the same underlying scanner are not supported. Use only one active polling/consumption path at a time.

## `BatchScanner`

One-shot bounded scan of a single bucket. Obtain via `table.new_scan().limit(n).create_bucket_batch_scanner(bucket)`. The scan runs on the first call below, yields its single batch once, then is spent (create a new scanner to scan again).

| Method                                              |  Description                                       |
|-----------------------------------------------------|-----------------------------------------------------|
| `.bucket -> TableBucket`                            | The bucket being scanned (property)                 |
| `await .next_batch() -> RecordBatch \| None`        | Run the scan; returns the batch once, then `None`   |
| `await .collect_all_batches() -> list[RecordBatch]` | Drain into a list of batches                        |
| `await .to_arrow() -> pa.Table`                     | Drain into a single Arrow Table                     |
| `await .to_pandas() -> pd.DataFrame`                | Drain into a Pandas DataFrame                        |

## `ScanRecords`

Returned by `LogScanner.poll()`. Records are grouped by bucket.

> **Note:** Flat iteration and integer indexing traverse buckets in an arbitrary order that is consistent within a single `ScanRecords` instance but may differ between `poll()` calls. Use per-bucket access (`.items()`, `.records(bucket)`) when bucket ordering matters.

```python
scan_records = await scanner.poll(timeout_ms=5000)

# Sequence access
scan_records[0]                              # first record
scan_records[-1]                             # last record
scan_records[:5]                             # first 5 records

# Per-bucket access
for bucket, records in scan_records.items():
    for record in records:
        print(f"bucket={bucket.bucket_id}, offset={record.offset}, row={record.row}")

# Flat iteration
for record in scan_records:
    print(record.row)
```

### Methods

| Method                                 |  Description                                                     |
|----------------------------------------|------------------------------------------------------------------|
| `.buckets() -> list[TableBucket]`      | List of distinct buckets                                         |
| `.records(bucket) -> list[ScanRecord]` | Records for a specific bucket (empty list if bucket not present) |
| `.count() -> int`                      | Total record count across all buckets                            |
| `.is_empty() -> bool`                  | Check if empty                                                   |

### Indexing

| Expression                   | Returns              | Description                       |
|------------------------------|----------------------|-----------------------------------|
| `scan_records[0]`           | `ScanRecord`         | Record by flat index              |
| `scan_records[-1]`          | `ScanRecord`         | Negative indexing                  |
| `scan_records[1:5]`         | `list[ScanRecord]`   | Slice                             |
| `scan_records[bucket]`      | `list[ScanRecord]`   | Records for a bucket              |

### Mapping Protocol

| Method / Protocol              | Description                                     |
|--------------------------------|-------------------------------------------------|
| `.keys()`                      | Same as `.buckets()`                            |
| `.values()`                    | Lazy iterator over record lists, one per bucket |
| `.items()`                     | Lazy iterator over `(bucket, records)` pairs    |
| `len(scan_records)`           | Same as `.count()`                              |
| `bucket in scan_records`      | Membership test                                 |
| `for record in scan_records`  | Flat iteration over all records                 |

## `ScanRecord`

| Property                     |  Description                                                        |
|------------------------------|---------------------------------------------------------------------|
| `.offset -> int`             | Record offset in the log                                            |
| `.timestamp -> int`          | Record timestamp                                                    |
| `.change_type -> ChangeType` | Change type (AppendOnly, Insert, UpdateBefore, UpdateAfter, Delete) |
| `.row -> dict`               | Row data as `{column_name: value}`                                  |

## `RecordBatch`

| Property                   | Description                       |
|----------------------------|-----------------------------------|
| `.batch -> pa.RecordBatch` | Arrow RecordBatch data            |
| `.bucket -> TableBucket`   | Bucket this batch belongs to      |
| `.base_offset -> int`      | First record offset               |
| `.last_offset -> int`      | Last record offset                |
| `.commit_timestamp -> int` | Commit time in epoch milliseconds |
| `.schema_id -> int`        | Schema ID from the source log batch |

`.commit_timestamp` is `fluss.NO_COMMIT_TIMESTAMP` (`-1`) when the batch carries
no single timestamp, which is the case for a limit scan because it merges several
log batches into one Arrow batch.

`.schema_id` identifies the schema used to write the log batch. By default,
unprojected `poll_record_batch()` results can retain different write-time schemas.
With a projection or [`with_fixed_schema(True)`](./example/log-tables.md#reading-after-a-schema-change),
the returned columns can differ from the source schema. A limit scan combines batches
and reports `fluss.NO_SCHEMA_ID` (`-1`).

## `Schema`

| Method                                         |  Description               |
|------------------------------------------------|----------------------------|
| `Schema(schema: pa.Schema, primary_keys=None, auto_increment_column=None)` | Create from PyArrow schema. Field nullability (`pa.field(..., nullable=False)`) is preserved. `auto_increment_column` must name an `INT` or `BIGINT` column of a primary-key table that is not itself a primary-key column. |
| `.get_column_names() -> list[str]`             | Get column names           |
| `.get_column_types() -> list[str]`             | Get column type names. Non-nullable types include a `" NOT NULL"` suffix (e.g., `"int NOT NULL"`). |
| `.get_columns() -> list[tuple[str, str]]`      | Get `(name, type)` pairs. Type strings follow the same nullability formatting as `.get_column_types()`. |
| `.get_primary_keys() -> list[str]`             | Get primary key columns    |
| `.get_auto_increment_columns() -> list[str]`   | Get auto increment columns, empty if none |

## `TableDescriptor`

| Method                                                                                                                                                                         | Description             |
|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------|
| `TableDescriptor(schema, *, partition_keys=None, bucket_count=None, bucket_keys=None, comment=None, log_format=None, kv_format=None, properties=None, custom_properties=None)` | Create table descriptor |
| `.get_schema() -> Schema`                                                                                                                                                      | Get the schema          |

## `TablePath`

| Method / Property            | Description         |
|------------------------------|---------------------|
| `TablePath(database, table)` | Create a table path |
| `.database_name -> str`      | Database name       |
| `.table_name -> str`         | Table name          |

## `TableInfo`

| Property / Method                    |  Description                |
|--------------------------------------|-----------------------------|
| `.table_id -> int`                   | Table ID                    |
| `.table_path -> TablePath`           | Table path                  |
| `.num_buckets -> int`                | Number of buckets           |
| `.schema_id -> int`                  | Schema ID                   |
| `.comment -> str \| None`            | Table comment               |
| `.created_time -> int`               | Creation timestamp          |
| `.modified_time -> int`              | Last modification timestamp |
| `.get_primary_keys() -> list[str]`   | Primary key columns         |
| `.get_partition_keys() -> list[str]` | Partition columns           |
| `.get_bucket_keys() -> list[str]`    | Bucket key columns          |
| `.has_primary_key() -> bool`         | Has primary key?            |
| `.is_partitioned() -> bool`          | Is partitioned?             |
| `.get_schema() -> Schema`            | Get table schema            |
| `.get_column_names() -> list[str]`   | Column names                |
| `.get_column_count() -> int`         | Number of columns           |
| `.get_properties() -> dict`          | All table properties        |
| `.get_custom_properties() -> dict`   | Custom properties only      |

## `PartitionInfo`

| Property                 |  Description           |
|--------------------------|------------------------|
| `.partition_id -> int`   | Partition ID           |
| `.partition_name -> str` | Partition name         |
| `.bucket_count -> int`   | Partition bucket count |

## `DatabaseDescriptor`

| Method / Property                                          | Description       |
|------------------------------------------------------------|-------------------|
| `DatabaseDescriptor(comment=None, custom_properties=None)` | Create descriptor |
| `.comment -> str \| None`                                  | Database comment  |
| `.get_custom_properties() -> dict`                         | Custom properties |

## `DatabaseInfo`

| Property / Method                                  | Description                 |
|----------------------------------------------------|-----------------------------|
| `.database_name -> str`                            | Database name               |
| `.created_time -> int`                             | Creation timestamp          |
| `.modified_time -> int`                            | Last modification timestamp |
| `.get_database_descriptor() -> DatabaseDescriptor` | Get descriptor              |

## `LakeSnapshot`

| Property / Method                                 | Description             |
|---------------------------------------------------|-------------------------|
| `.snapshot_id -> int`                             | Snapshot ID             |
| `.table_buckets_offset -> dict[TableBucket, int]` | All bucket offsets      |
| `.get_bucket_offset(bucket) -> int \| None`       | Get offset for a bucket |
| `.get_table_buckets() -> list[TableBucket]`       | Get all buckets         |

## `TableBucket`

| Method / Property                                            | Description                            |
|--------------------------------------------------------------|----------------------------------------|
| `TableBucket(table_id, bucket)`                              | Create non-partitioned bucket          |
| `TableBucket.with_partition(table_id, partition_id, bucket)` | Create partitioned bucket              |
| `.table_id -> int`                                           | Table ID                               |
| `.bucket_id -> int`                                          | Bucket ID                              |
| `.partition_id -> int \| None`                               | Partition ID (None if non-partitioned) |

## `FlussError`

| Property             | Description                                                                         |
|----------------------|-------------------------------------------------------------------------------------|
| `.message -> str`    | Error message                                                                       |
| `.error_code -> int` | Error code (`ErrorCode.CLIENT_ERROR` for client-side errors, server code otherwise) |

Raised for all Fluss-specific errors (connection failures, table not found, schema mismatches, etc.). Inherits from `Exception`. See [Error Handling](./error-handling.md) for details on matching specific error codes.

## Constants

| Constant                     | Value         | Description                                         |
|------------------------------|---------------|-----------------------------------------------------|
| `fluss.EARLIEST_OFFSET`      | `-2`          | Start reading from earliest available offset        |

## `OffsetSpec`

| Method                      | Description                                      |
|-----------------------------|--------------------------------------------------|
| `OffsetSpec.earliest()`     | Earliest available offset                        |
| `OffsetSpec.latest()`       | Latest offset                                    |
| `OffsetSpec.timestamp(ts)`  | Offset at or after the given timestamp (millis)  |

To start reading from the latest offset (only new records), resolve the current offset via `list_offsets` before subscribing:

```python
offsets = await admin.list_offsets(table_path, [0], fluss.OffsetSpec.latest())
scanner.subscribe(bucket_id=0, start_offset=offsets[0])
```

## `ChangeType`

| Value                         | Short String | Description                   |
|-------------------------------|--------------|-------------------------------|
| `ChangeType.AppendOnly` (0)   | `+A`         | Append-only                   |
| `ChangeType.Insert` (1)       | `+I`         | Insert                        |
| `ChangeType.UpdateBefore` (2) | `-U`         | Previous value of updated row |
| `ChangeType.UpdateAfter` (3)  | `+U`         | New value of updated row      |
| `ChangeType.Delete` (4)       | `-D`         | Delete                        |
