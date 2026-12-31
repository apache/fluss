---
sidebar_label: Reads
title: Flink Reads
sidebar_position: 5
---

# Flink Reads
Fluss supports streaming and batch read with [Apache Flink](https://flink.apache.org/)'s SQL & Table API. Execute the following SQL command to switch execution mode from streaming to batch, and vice versa:
```sql title="Flink SQL"
-- Execute the Flink job in streaming mode for current session context
SET 'execution.runtime-mode' = 'streaming';
```

```sql title="Flink SQL"
-- Execute the Flink job in batch mode for current session context
SET 'execution.runtime-mode' = 'batch';
```

## Streaming Read
By default, Streaming read produces the latest snapshot on the table upon first startup, and continue to read the latest changes.

Fluss by default ensures that your startup is properly processed with all data included.

Fluss Source in streaming mode is unbounded, like a queue that never ends.
```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'streaming';
```

```sql title="Flink SQL"
SELECT * FROM my_table ;
```

You can also do streaming read without reading the snapshot data, you can use `latest` scan mode, which only reads the changelogs (or logs) from the latest offset:
```sql title="Flink SQL"
SELECT * FROM my_table /*+ OPTIONS('scan.startup.mode' = 'latest') */;
```

### Column Pruning

Column pruning minimizes I/O by reading only the columns used in a query and ignoring unused ones at the storage layer.
In Fluss, column pruning is implemented using [Apache Arrow](https://arrow.apache.org/) as the default log format to optimize streaming reads from Log Tables and change logs of PrimaryKey Tables.
Benchmark results show that column pruning can reach 10x read performance improvement, and reduce unnecessary network traffic (reduce 80% I/O if 80% columns are not used).

:::note
1. Column pruning is only available when the table uses the Arrow log format (`'table.log.format' = 'arrow'`), which is enabled by default.
2. Reading log data from remote storage currently does not support column pruning.
:::

#### Example

**1. Create a table**
```sql title="Flink SQL"
CREATE TABLE `log_table` (
    `c_custkey` INT NOT NULL,
    `c_name` STRING NOT NULL,
    `c_address` STRING NOT NULL,
    `c_nationkey` INT NOT NULL,
    `c_phone` STRING NOT NULL,
    `c_acctbal` DECIMAL(15, 2) NOT NULL,
    `c_mktsegment` STRING NOT NULL,
    `c_comment` STRING NOT NULL
);
```

**2. Query a single column:**
```sql title="Flink SQL"
SELECT `c_name` FROM `log_table`;
```

**3. Verify with `EXPLAIN`:**
```sql title="Flink SQL"
EXPLAIN SELECT `c_name` FROM `log_table`;
```

**Output:**

```
== Optimized Execution Plan ==
TableSourceScan(table=[[fluss_catalog, fluss, log_table, project=[c_name]]], fields=[c_name])
```

This confirms that only the `c_name` column is being read from storage.

### Skip unchanged updates {#skip-unchanged-projected-updates}

By default, a streaming scan of a primary-key table emits updates even when all values read by the source stay the same.
Enable `scan.filter-unchanged-row.enabled` to skip these updates for a particular scan.

```sql title="Flink SQL"
SELECT order_id, status
FROM orders /*+ OPTIONS('scan.filter-unchanged-row.enabled' = 'true') */;
```

If only `notes` changes, this query skips the matching `UPDATE_BEFORE` and `UPDATE_AFTER`. A change to `status` emits both records.
With `SELECT *`, the reader compares all columns in the query plan. If a column is added between planning and reader startup, the reader skips updates that change only that new column.
The comparison uses decoded values and can add CPU cost for wide rows or large binary or nested values.

Only complete update pairs in the primary-key changelog are eligible. Inserts, deletes, updates without a before image, and the `$changelog` and `$binlog` virtual tables retain their normal behavior.
The same filtering applies when Flink pushes a watermark strategy into the source. The watermark generator sees only emitted records. If a skipped update carries a later event time than the scan has seen so far, event-time windows may close later.

Filtering in Flink leaves the stored changelog unchanged. To suppress identical upserts for all readers, consider [`table.upsert.skip-unchanged`](/table-design/table-types/pk-table.md#skip-unchanged-upserts).
When the full row has the same schema ID and serialized bytes as the stored row, the server skips the KV write and emits no changelog records.
This option requires `FULL` changelog images and is incompatible with `table.merge-engine` and `table.kv.ttl`.

The Flink scan option is useful when only unselected columns change or a merge engine produces the same result.
For example, on an aggregation table, writing 80 to a `max` column whose value is 100 leaves it at 100. If the other columns read by the source are unchanged, Flink skips the update pair.

### Partition Pruning

Partition pruning is an optimization technique for Fluss partitioned tables. It reduces the number of partitions scanned during a query by filtering based on partition keys.
This optimization is especially useful in streaming scenarios for [Multi-Field Partitioned Tables](table-design/data-distribution/partitioning.md#multi-field-partitioned-tables) that has many partitions.
The partition pruning also supports dynamically pruning new created partitions during streaming read.

The supported filter operators for partition pruning on the partition fields are:
- `=`
- `>`
- `<`
- `>=`
- `<=`
- `<>`
- `IN (...)`
- `NOT IN (...)`
- `IS NULL`
- `IS NOT NULL`
- `IS TRUE`
- `IS FALSE`
- `LIKE 'abc%'` for prefix matching
- `LIKE '%abc'` for suffix matching
- `LIKE '%abc%'` for substring matching
- OR conjunctions of filter conditions
- AND conjunctions of filter conditions

#### Example

**1. Create a partitioned table:**
```sql title="Flink SQL"
CREATE TABLE `log_partitioned_table` (
    `c_custkey` INT NOT NULL,
    `c_name` STRING NOT NULL,
    `c_address` STRING NOT NULL,
    `c_nationkey` STRING NOT NULL,
    `c_phone` STRING NOT NULL,
    `c_acctbal` DECIMAL(15, 2) NOT NULL,
    `c_mktsegment` STRING NOT NULL,
    `c_comment` STRING NOT NULL,
    `dt` STRING NOT NULL
) PARTITIONED BY (`c_nationkey`,`dt`);
```

**2. Query with partition filter:**
```sql title="Flink SQL"
SELECT * FROM `log_partitioned_table` WHERE `c_nationkey` = 'US';
```

Fluss source will scan only the partitions where `c_nationkey = 'US'`.
For example, if the following partitions exist:
- `US,2025-06-13`
- `China,2025-06-13`
- `US,2025-06-14`
- `China,2025-06-14`

Only `US,2025-06-13` and `US,2025-06-14` will be read.

As new partitions like `US,2025-06-15`, `China,2025-06-15` are created, partition `US,2025-06-15` will be automatically included in the stream, while `China,2025-06-15` will be dynamically filtered out based on the partition pruning condition.

**3. Verify with `EXPLAIN`:**

```sql title="Flink SQL"
EXPLAIN SELECT * FROM `log_partitioned_table` WHERE `c_nationkey` = 'US';
```

**Output:**

```text
== Optimized Execution Plan ==
TableSourceScan(table=[[fluss_catalog, fluss, log_partitioned_table, filter=[=(c_nationkey, _UTF-16LE'US':VARCHAR(2147483647) CHARACTER SET "UTF-16LE")]]], fields=[c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_mktsegment, c_comment, dt])
```

This confirms that only partitions matching `c_nationkey = 'US'` will be scanned.

### Filter Pushdown

Filter pushdown is a server-side optimization for **Log Tables** (non-primary-key tables). When enabled, the server evaluates filter predicates against per-batch column statistics (min, max, null count) and skips entire record batches that cannot contain matching rows. This reduces network I/O and deserialization cost without changing query semantics — Flink still applies the filter on the client side as a safety net.

:::note
1. Filter pushdown requires the Arrow log format (`'table.log.format' = 'arrow'`), which is enabled by default.
2. Column statistics must be explicitly enabled via the `table.statistics.columns` table property. Without this configuration, no filters will be pushed down.
3. Only data written **after** enabling statistics will contain batch-level statistics. Historical data will not benefit from filter pushdown.
:::

#### Enabling Column Statistics

Set the `table.statistics.columns` property when creating or altering a table. It is recommended to specify only the columns used in your filter conditions to minimize overhead:

```sql title="Flink SQL"
-- Recommended: collect statistics only for columns used in filter conditions
CREATE TABLE sensor_data (
    sensor_id INT NOT NULL,
    temperature DOUBLE NOT NULL,
    humidity DOUBLE NOT NULL,
    location STRING NOT NULL,
    ts TIMESTAMP NOT NULL
) WITH (
    'table.statistics.columns' = 'temperature,humidity,location'
);

-- Or use '*' to collect statistics for all supported columns (higher overhead)
ALTER TABLE sensor_data SET ('table.statistics.columns' = '*');
```

Statistics collection supports the following types: `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `STRING`, `CHAR`, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMP_LTZ`. Unsupported types (`BYTES`, `BINARY`, `ARRAY`, `MAP`, `ROW`) are automatically excluded.

#### Supported Filter Operators

The following filter operators can be pushed down to the server:

- `=`, `<>`, `>`, `>=`, `<`, `<=`
- `IN (...)`
- `IS NULL`, `IS NOT NULL`
- `BETWEEN ... AND ...`
- `LIKE 'abc%'` (prefix), `LIKE '%abc'` (suffix), `LIKE '%abc%'` (contains)
- `AND` / `OR` conjunctions

All columns referenced in a filter expression must have statistics enabled. If any referenced column lacks statistics, that filter will not be pushed down.

#### Example

**1. Create a table with statistics enabled:**
```sql title="Flink SQL"
CREATE TABLE sensor_data (
    sensor_id INT NOT NULL,
    temperature DOUBLE NOT NULL,
    humidity DOUBLE NOT NULL,
    location STRING NOT NULL,
    ts TIMESTAMP NOT NULL
) WITH (
    'table.statistics.columns' = 'temperature,location'
);
```

**2. Query with filter:**
```sql title="Flink SQL"
SELECT * FROM sensor_data WHERE temperature > 30.0 AND location = 'warehouse-A';
```

**3. Verify with `EXPLAIN`:**
```sql title="Flink SQL"
EXPLAIN SELECT * FROM sensor_data WHERE temperature > 30.0 AND location = 'warehouse-A';
```

If filter pushdown is active, the `TableSourceScan` node in the execution plan will contain a `filter=[...]` clause showing the pushed-down predicates. For example:

```text
TableSourceScan(table=[[..., sensor_data, filter=[and(>(temperature, 30.0:DOUBLE), =(location, ...))]]], fields=[...])
```

The server evaluates these predicates against per-batch column statistics and skips entire record batches that cannot contain matching rows. Note that the filter also appears in a `Calc` node above the source — this is expected because Flink retains all filters for client-side verification as a safety net.

## Batch Read

### Virtual Table Batch Read

The `$changelog` and `$binlog` virtual tables support bounded batch scans. A batch query starts from the position configured by `scan.startup.mode`, captures the latest offset of each bucket as its stopping offset, and terminates after consuming all bounded splits. Unlike a streaming query, it does not wait for changes written after the stopping offsets are captured.

```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'batch';

-- Replay changes from a timestamp up to the bounded stopping offsets.
SELECT _change_type, _log_offset, order_id, amount
FROM orders$changelog
/*+ OPTIONS(
  'scan.startup.mode' = 'timestamp',
  'scan.startup.timestamp' = '1705312200000'
) */
ORDER BY _log_offset;

-- Query before/after images from a primary-key table.
SELECT _change_type, `before`, `after`
FROM orders$binlog
WHERE `after`.order_id = 1001
LIMIT 100;
```

`$changelog` is available for Primary Key Tables and Log Tables, while `$binlog` is available only for Primary Key Tables. See [Virtual Tables](/table-design/virtual-tables.md#flink-runtime-modes) for schemas, startup modes, and detailed bounded-read semantics.

### Fluss-Only Reads

Append `$stream` to explicitly select the Fluss side of a table, including when lake integration is
enabled. This read suffix preserves the base table's schema, primary key, partition keys, column
metadata, and all table options, including lake properties. It is also available for tables without
lake integration and does not require a lake reader plugin.

```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'batch';

SELECT * FROM orders;          -- Lake + Fluss union scan for a lake-enabled table
SELECT * FROM `orders$stream`; -- Fluss-only scan
```

For Primary Key Tables, a full batch scan of `$stream` follows
`client.scanner.kv.batch-strategy`, regardless of lake integration. The default `snapshot-merge`
strategy merges a Fluss KV snapshot with subsequent changelog records and supports resuming from
its checkpointed position. `$stream` selects the Fluss data side; it does not override the scan strategy.

KV TTL cleanup does not emit changelog deletes. A `snapshot-merge` scan using a pre-cleanup snapshot
can therefore still return rows removed from live KV state by compaction. To read live KV state,
explicitly select `server-scan`:

```sql title="Flink SQL"
SELECT * FROM `orders$stream`
/*+ OPTIONS('client.scanner.kv.batch-strategy' = 'server-scan') */;
```

This scan includes expired rows whose KV TTL cleanup is pending and excludes rows removed by
compaction. Each bucket is read at the point its scanner is opened; scans cannot resume after a
failure. See [Server-Side Scan of Primary Key Tables](#server-side-scan-of-primary-key-tables).
A lake union scan can also return rows that a `server-scan` of `$stream` no longer contains.
Full-primary-key equality and pushed-down `LIMIT` queries may use Fluss lookup or live scans,
regardless of the batch scan strategy; use full scans like the example above to compare the reads.

For Log Tables, `$stream` reads records still retained in the Fluss log. It does not recover records
from lake snapshots. Flink streaming runtime is also supported: normal startup modes apply, and
`full` on a Primary Key Table reads a Fluss KV snapshot followed by changelog records. TTL cleanup
does not retract rows from a running streaming query. Unlike `$changelog` and `$binlog`, `$stream`
adds no change-event columns.

Normal projection and filter expressions are supported. For partitioned tables, scans cover the
current regular Fluss partitions; expired partitions and the historical system partition are not
included. Lookup joins are supported and return no match for missing Fluss partitions, without
falling back to lake storage. Writes and `lookup.insert-if-not-exists` are rejected; perform DDL
operations on the base table.

### Server-Side Scan of Primary Key Tables

A bounded read of a primary-key table merges the latest kv snapshot with the changelog range that
follows it. Setting `client.scanner.kv.batch-strategy` to `server-scan` reads the live kv state on
the tablet server instead, which avoids downloading snapshot files and replaying the changelog.

This is intended for interactive queries over small primary-key tables — the kind of full scan that
backs a dashboard of a few thousand rows. It is not a general replacement for the default strategy.

For base primary-key tables, the option applies only when there is no lake snapshot to read from.
On a lake-enabled primary-key table with a lake snapshot, a bounded read performs the lake + Fluss-log
union read and this option is not consulted. The `$stream` view follows this option for full
primary-key batch scans even when a lake snapshot exists, because it reads only the Fluss data side.

#### Example

**1. Create a primary-key table:**
```sql title="Flink SQL"
CREATE TABLE pk_table (
    id     INT NOT NULL,
    name   STRING,
    region STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'bucket.num' = '4'
);
```

**2. Write some data:**
```sql title="Flink SQL"
INSERT INTO pk_table VALUES
    (1, 'Alice', 'us-east'),
    (2, 'Bob',   'eu-west'),
    (3, 'Carol', 'ap-south');
```

**3. Run a full scan in batch mode:**
```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'batch';
SELECT * FROM pk_table /*+ OPTIONS('client.scanner.kv.batch-strategy' = 'server-scan') */;
```

The option can also be set in `CREATE TABLE`, but prefer the hint: as a table property it applies to
every bounded reader of that table, including jobs written later by other users.

#### Trade-offs

The strategies differ in TTL visibility (as described above), guarantees, and cost:

| | `snapshot-merge` (default) | `server-scan` |
|---|---|---|
| Resumable | Yes — the scan resumes from its checkpointed position | No — the bucket is re-read from the start, so rows already emitted are emitted again |
| Point in time | Fixed when splits are planned: every bucket is cut at its latest offset at that moment | Per bucket, fixed when that bucket's scanner opens — buckets open as readers reach them |
| Client cost | Downloads snapshot files and replays the changelog | None |
| Server cost | None beyond serving the changelog | Holds a scan session on the tablet server serving the bucket |

Because `server-scan` is not resumable, a bounded source that is checkpointed (a `setBounded()`
DataStream source in streaming runtime mode) will emit duplicates after a restore. Batch runtime
mode does not checkpoint and is unaffected.

Each `server-scan` session lives on the tablet server that leads the bucket and is subject to
`kv.scanner.ttl` (10 minutes of idleness) and `kv.scanner.max-per-bucket` (8 concurrent sessions per
bucket). A source that is back-pressured for longer than the TTL fails its split; a bucket read
concurrently by more queries than the limit fails to open.

### Limit Read
The Fluss source supports limiting reads for both primary-key tables and log tables, making it convenient to preview the latest `N` records in a table.

#### Example
1. Create a table and prepare data
```sql title="Flink SQL"
CREATE TABLE log_table (
    `c_custkey` INT NOT NULL,
    `c_name` STRING NOT NULL,
    `c_address` STRING NOT NULL,
    `c_nationkey` INT NOT NULL,
    `c_phone` STRING NOT NULL,
    `c_acctbal` DECIMAL(15, 2) NOT NULL,
    `c_mktsegment` STRING NOT NULL,
    `c_comment` STRING NOT NULL
);
```

```sql title="Flink SQL"
INSERT INTO log_table
VALUES (1, 'Customer1', 'IVhzIApeRb ot,c,E', 15, '25-989-741-2988', 711.56, 'BUILDING', 'comment1'),
       (2, 'Customer2', 'XSTf4,NCwDVaWNe6tEgvwfmRchLXak', 13, '23-768-687-3665', 121.65, 'AUTOMOBILE', 'comment2'),
       (3, 'Customer3', 'MG9kdTD2WBHm', 1, '11-719-748-3364', 7498.12, 'AUTOMOBILE', 'comment3');
```

2. Query from table.
```sql title="Flink SQL"
-- Execute the flink job in batch mode for current session context
SET 'execution.runtime-mode' = 'batch';
```

```sql title="Flink SQL"
SET 'sql-client.execution.result-mode' = 'tableau';
```

```sql title="Flink SQL"
SELECT * FROM log_table LIMIT 10;
```


### Point Query

The Fluss source supports point queries for primary-key tables, allowing you to inspect specific records efficiently. Currently, this functionality is exclusive to primary-key tables.

#### Example
1. Create a table and prepare data
```sql title="Flink SQL"
CREATE TABLE pk_table (
    `c_custkey` INT NOT NULL,
    `c_name` STRING NOT NULL,
    `c_address` STRING NOT NULL,
    `c_nationkey` INT NOT NULL,
    `c_phone` STRING NOT NULL,
    `c_acctbal` DECIMAL(15, 2) NOT NULL,
    `c_mktsegment` STRING NOT NULL,
    `c_comment` STRING NOT NULL,
    PRIMARY KEY (c_custkey) NOT ENFORCED
);
```

```sql title="Flink SQL"
INSERT INTO pk_table
VALUES (1, 'Customer1', 'IVhzIApeRb ot,c,E', 15, '25-989-741-2988', 711.56, 'BUILDING', 'comment1'),
       (2, 'Customer2', 'XSTf4,NCwDVaWNe6tEgvwfmRchLXak', 13, '23-768-687-3665', 121.65, 'AUTOMOBILE', 'comment2'),
       (3, 'Customer3', 'MG9kdTD2WBHm', 1, '11-719-748-3364', 7498.12, 'AUTOMOBILE', 'comment3');
```

2. Query from table.
```sql title="Flink SQL"
-- Execute the flink job in batch mode for current session context
SET 'execution.runtime-mode' = 'batch';
```

```sql title="Flink SQL"
SET 'sql-client.execution.result-mode' = 'tableau';
```

```sql title="Flink SQL"
SELECT * FROM pk_table WHERE c_custkey = 1;
```

### Aggregations
The Fluss source supports pushdown `COUNT(*)` aggregation in batch mode for both **Log Tables** and **Primary Key Tables**. This feature enables efficient row counting without scanning all records.

#### Example for Log Table
```sql title="Flink SQL"
-- Execute the flink job in batch mode for current session context
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

SELECT COUNT(*) FROM log_table;
```

#### Example for Primary Key Table
```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

SELECT COUNT(*) FROM pk_table;
```

:::note
`COUNT(*)` pushdown for Primary Key Tables requires the table to use the default changelog mode (`'table.changelog.image' = 'FULL'`). Tables configured with `'table.changelog.image' = 'WAL'` do not support this feature.
:::


## Read Options

### Start Reading Position

The config option `scan.startup.mode` enables you to specify the starting point for data consumption. Fluss currently supports the following `scan.startup.mode` options:
- `full` (default): For primary key tables, it first consumes the full data set and then consumes incremental data. For log tables, it starts consuming from the earliest offset.
- `earliest`: For primary key tables, it starts consuming from the earliest changelog offset; for log tables, it starts consuming from the earliest log offset.
- `latest`: For primary key tables, it starts consuming from the latest changelog offset; for log tables, it starts consuming from the latest log offset.
- `timestamp`: For primary key tables, it starts consuming the changelog from a specified time (defined by the configuration item `scan.startup.timestamp`); for log tables, it starts consuming from the offset corresponding to the specified time.
- `group-offsets`: For primary key tables, it starts consuming the changelog from the last committed offset of the configured consumer group; for log tables, it starts consuming from the last committed log offset. Buckets without a committed offset follow `client.consumer.auto-offset-reset` (default `earliest`). This mode requires `client.consumer.group.id`.


You can dynamically apply the scan parameters via SQL hints. For instance, the following SQL statement temporarily sets the `scan.startup.mode` to latest when consuming the `log_table` table.
```sql title="Flink SQL"
SELECT * FROM log_table /*+ OPTIONS('scan.startup.mode' = 'latest') */;
```

Also, the following SQL statement temporarily sets the `scan.startup.mode` to timestamp when consuming the `log_table` table.
```sql title="Flink SQL"
-- timestamp mode with microseconds.
SELECT * FROM log_table
/*+ OPTIONS('scan.startup.mode' = 'timestamp',
'scan.startup.timestamp' = '1678883047356') */;
```

```sql title="Flink SQL"
-- timestamp mode with a time string format
SELECT * FROM log_table
/*+ OPTIONS('scan.startup.mode' = 'timestamp',
'scan.startup.timestamp' = '2023-12-09 23:09:12') */;
```

### Stop Reading Position

The config option `scan.bounded.mode` enables you to specify where the source stops reading. A bounded mode other than `unbounded` makes the source bounded even in streaming execution mode: the job finishes once the source reaches the stopping position (a bounded streaming read). Typical usages are replaying a bounded time range of the log, backfilling and archiving.

It is supported for Log Tables, the changelog of Primary Key Tables (`earliest`, `latest` or `timestamp` startup mode) and the `$changelog`/`$binlog` virtual tables, but not for the `full` startup mode of Primary Key Tables (the snapshot reading phase has no bounded end) or the datalake union read.

Fluss supports the following `scan.bounded.mode` options:
- `unbounded` (default): In streaming execution mode, the source never stops. In batch execution mode, the source reads up to the latest log offsets captured when the source starts.
- `latest-offset`: The source stops at the latest log offsets captured when the source starts. In batch execution mode, this behaves the same as `unbounded`.
- `timestamp`: The source stops before the first record batch whose commit timestamp is greater than or equal to the specified time (defined by the configuration item `scan.bounded.timestamp`), i.e. only records with a commit timestamp smaller than the specified time are read. The specified time must not be in the future.

The following SQL statement reads the `log_table` table up to a specified time.
```sql title="Flink SQL"
SELECT * FROM log_table
/*+ OPTIONS('scan.bounded.mode' = 'timestamp',
'scan.bounded.timestamp' = '2023-12-09 23:09:12') */;
```

The start and stop reading positions can be combined to replay a time range of the log, even in streaming execution mode.
```sql title="Flink SQL"
SELECT * FROM log_table
/*+ OPTIONS('scan.startup.mode' = 'timestamp',
'scan.startup.timestamp' = '2023-12-09 00:00:00',
'scan.bounded.mode' = 'timestamp',
'scan.bounded.timestamp' = '2023-12-10 00:00:00') */;
```

The following SQL statement reads the changelog of a primary key table up to the latest log offsets captured when the source starts, and then finishes.
```sql title="Flink SQL"
SELECT * FROM pk_table
/*+ OPTIONS('scan.startup.mode' = 'earliest',
'scan.bounded.mode' = 'latest-offset') */;
```










