---
title: "Log Table"
sidebar_position: 1
---

# Log Table

## Basic Concept
Log Table is a type of table in Fluss that is used to store data in the order in which it was written. Log Table only supports append records, and doesn't support Update/Delete operations.
Usually, Log Table is used to store logs in very high-throughput, like the typical use cases of Apache Kafka.

Log Table is created by not specifying the `PRIMARY KEY` clause in the `CREATE TABLE` statement. For example, the following Flink SQL statement will create a log table with 3 buckets.

```sql title="Flink SQL"
CREATE TABLE log_table (
  order_id BIGINT,
  item_id BIGINT,
  amount INT,
  address STRING,
  dt DATE
)
WITH ('bucket.num' = '3');
```

:::note
The `bucket.num` should be a positive integer. If this value is not provided, a default value from the cluster will be used as the bucket number for the table.
:::

## Deduplication

A log table can retain only the first committed record for each deduplication key.
Later records with the same key are filtered, even when their other values differ.

```sql title="Flink SQL"
CREATE TABLE events (
  tenant_id STRING NOT NULL,
  event_id STRING NOT NULL,
  payload STRING
) WITH (
  'bucket.num' = '16',
  'table.dedup.keys' = 'tenant_id,event_id'
);
```

Deduplication keys must contain physical columns, which may be nullable. Nulls
in the same key position compare equal for deduplication and are distinct from
non-null values. A table cannot define both
a primary key and a deduplication key. The default bucket key consists of the
deduplication columns excluding partition columns; an explicit bucket key must be
a nonempty subset of those columns.

For partitioned tables, include every partition column in the deduplication key.
Deduplication applies within each partition instance. Deleting and recreating a
partition resets its keys. For non-partitioned tables, it applies to the whole table.

Keys remain present after the original records expire under log retention.
Consequently, a duplicate may refer to a row that is no longer readable, and key
state grows with the number of distinct keys. Dropping the table or partition
removes that scope's keys.

Set `'table.dedup.ttl' = '24 h'` to limit key retention. The TTL starts
when the first record is accepted; duplicates do not refresh it. Cleanup uses
the same best-effort RocksDB compaction mechanism as primary-key row TTL.
An expired key can remain present until compaction removes it, after which a
new record with that key is accepted. Key expiration does not delete accepted
log records or emit DELETE records; log retention remains controlled separately
by `table.log.ttl`. If the option is omitted, keys remain until their table or
partition is dropped. The TTL must be at least one millisecond and cannot be
changed after table creation.

Java applications set the key on `TableDescriptor` and write through the normal
append API. To set a retention period, use `ConfigOptions.TABLE_DEDUP_TTL`:

```java
TableDescriptor descriptor = TableDescriptor.builder()
        .schema(schema)
        .property(ConfigOptions.TABLE_DEDUP_KEYS, "event_id")
        .property(ConfigOptions.TABLE_DEDUP_TTL, Duration.ofHours(24))
        .build();
```

A successful `AppendResult` means that
the request succeeded, including when all rows were duplicates. Writer retries,
acknowledgments, and recovery follow the primary-key table's existing behavior.
A fully filtered write can produce an empty log batch, which advances the log
offset and writer sequence without producing rows for readers.
Internally, the table uses first-row semantics with a presence marker per key;
complete rows are stored only in the log. Local log cleanup retains the WAL
needed to recover key state from the latest completed KV snapshot.

The Flink sink accepts insert-only input. Sources read only the retained rows
through log scans. Updates, deletes, keyed lookups, full-row KV
snapshots, lake tiering, historical writes, and Arrow record-batch
polling (`pollRecordBatch`) are unsupported.
Exact row-count metadata is unavailable; count queries scan retained log records.
Deduplicating log tables require the `ARROW` log format and do not support Java
`limit` batch scans; use `LogScanner` instead. Flink `LIMIT` queries use regular
log scans and apply the limit in Flink.

The key definition cannot be changed after creation. The required server API
versions are `CREATE_TABLE` v1, `PRODUCE_LOG` v2, and `FETCH_LOG` v2. Readers must
support `FETCH_LOG` v2. Existing append clients can still write native Arrow log
batches.

## Bucket Assigning
Bucketing is the fundamental unit of parallelism and scalability in Fluss.  A single table in Fluss is divided into multiple buckets. A bucket is the smallest storage unit for reads and writes. See more details about [Bucketing](table-design/data-distribution/bucketing.md).

When writing records into log table, Fluss will assign each record to a specific bucket based on the bucket assigning strategy. There are 3 strategies for bucket assigning in Fluss:
1. **Sticky Bucket Strategy**: As the default strategy, randomly select a bucket and consistently write into that bucket until a record batch is full. Sets `client.writer.bucket.no-key-assigner=sticky` to the table property to enable this strategy.
2. **Round-Robin Strategy**: Select a bucket in round-robin for each record before writing it in. Sets `client.writer.bucket.no-key-assigner=round_robin` to the table property to enable this strategy.
3. **Hash-based Bucketing**: If the table has a bucket key, Fluss assigns records to buckets by hashing the bucket key columns and ignores `client.writer.bucket.no-key-assigner`. Deduplicating log tables default to the non-partition columns of the deduplication key. To set an explicit bucket key, use comma-separated columns, for example `'bucket.key' = 'c1,c2'`.


## Data Consumption
Log Tables in Fluss allow real-time data consumption, preserving the order of data within each bucket as it was written to the Fluss table. Specifically:
- For two data records from the same table and the same bucket, the data that was written to the Fluss table first will be consumed first.
- For two data records from the same partition but different buckets, the consumption order is not guaranteed because different buckets may be processed concurrently by different data consumption jobs.


## Column Pruning

Column pruning is a technique used to reduce the amount of data that needs to be read from storage by eliminating unnecessary columns from the query.
Fluss supports column pruning for Log Tables and the changelog of Primary Key Tables, which can significantly improve query performance by reducing the amount of data that needs to be read from storage and lowering networking costs.

What sets Fluss apart is its ability to apply **column pruning during streaming reads**, a capability that is both unique and industry-leading. This ensures that even in real-time streaming scenarios, only the required columns are processed, minimizing resource usage and maximizing efficiency.

In Fluss, Log Tables are stored in a columnar format by default (i.e., Apache Arrow).
This format stores data column-by-column rather than row-by-row, making it highly efficient for column pruning.
When a query specifies only a subset of columns, Fluss skips reading irrelevant columns entirely.
This enables efficient column pruning during query execution and ensures that only the required columns are read,
minimizing I/O overhead and improving overall system efficiency.

During query execution, query engines like Flink analyzes the query to identify the columns required for processing and tells Fluss to only read the necessary columns.
For example the following streaming query:

```sql
SELECT order_id, item_id FROM log_table WHERE dt > '2023-01-01';
```

In this query, only the `order_id`, `item_id`, and `dt` columns are accessed. Other columns (e.g., `address`, `amount`) are pruned and not read from storage.


## Log Compression

**Log Table** supports end-to-end compression for the Arrow log format. Fluss leverages [Arrow native compression](https://arrow.apache.org/docs/format/Columnar.html#compression) to implement this feature,
ensuring that compressed data remains compliant with the Arrow format. As a result, the compressed data can be seamlessly decompressed by any Arrow-compatible library.
Additionally, compression is applied to each column independently, preserving the ability to perform column pruning on the compressed data without performance degradation.

When compression is enabled:
- For **Log Tables**, data is compressed by the writer on the client side, written in a compressed format, and decompressed by the log scanner on the client side.
- For **Primary Key Table changelogs**, compression is performed server-side since the changelog is generated on the server.

Log compression significantly reduces networking and storage costs. Benchmark results demonstrate that using the ZSTD compression with level 3 achieves a compression ratio of approximately **5x** (e.g., reducing 5GB of data to 1GB).
Furthermore, read/write throughput improves substantially due to reduced networking overhead.

By default, the Log Table uses the `ZSTD` compression codec with a compression level of `3`.
You can change the compression codec by setting the `table.log.arrow.compression.type` property to `NONE`, `LZ4_FRAME`, or `ZSTD`.
You can also adjust the compression level for `ZSTD` by setting the `table.log.arrow.compression.zstd.level` property to a value between `1` and `22`.

For example:

```sql title="Flink SQL"
-- Set the compression codec to LZ4_FRAME
CREATE TABLE log_table (
  order_id BIGINT,
  item_id BIGINT,
  amount INT,
  address STRING
)
WITH (
  'table.log.arrow.compression.type' = 'LZ4_FRAME'
);

-- Set the 'ZSTD' compression level to 2
CREATE TABLE log_table (
  order_id BIGINT,
  item_id BIGINT,
  amount INT,
  address STRING
)
WITH (
  'table.log.arrow.compression.zstd.level' = '2'
);
```

In the above example, we set the compression codec to `LZ4_FRAME` and the compression level to `2`.

:::note 
1. Currently, the compression codec and compression level are only supported for arrow format. If you set `'table.log.format'='indexed'`, the compression codec and compression level will be ignored.
2. The valid range of `table.log.arrow.compression.zstd.level` is 1 to 22.
:::

## Change Data Feed

Fluss captures row-level inserts on Log Tables, making this **change data** available for downstream consumption via the [`$changelog`](/table-design/virtual-tables.md#changelog-table) virtual table.

### Example

```sql title="Flink SQL"
CREATE TABLE log_table (
  order_id BIGINT,
  item_id BIGINT,
  amount INT,
  address STRING
);

INSERT INTO log_table VALUES (1, 100, 50, 'Beijing'), (2, 200, 75, 'Shanghai');

SELECT * FROM log_table$changelog;
```

```
+--------------+-------------+---------------------+----------+---------+--------+----------+
| _change_type | _log_offset | _commit_timestamp   | order_id | item_id | amount | address  |
+--------------+-------------+---------------------+----------+---------+--------+----------+
| insert       |           0 | 2024-01-15 10:30:00 |        1 |     100 |     50 | Beijing  |
| insert       |           1 | 2024-01-15 10:30:00 |        2 |     200 |     75 | Shanghai |
+--------------+-------------+---------------------+----------+---------+--------+----------+
```

For detailed information, see the [Virtual Tables](/table-design/virtual-tables.md) documentation.

## Log Tiering
Log Table supports tiering data to different storage tiers. See more details about [Remote Log](../../maintenance/tiered-storage/remote-storage.md).
