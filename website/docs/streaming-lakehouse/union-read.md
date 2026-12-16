---
title: "Union Read"
sidebar_position: 3
---

# Union Read

Union Read is a supported access path in a Fluss-enabled [Lakestream foundation](overview.mdx). It uses committed lake data and associated streaming progress to read the relevant data from both layers of one logical table.

## Overview

For a table with `'table.datalake.enabled' = 'true'`, data exists in two layers:
- **Fluss (hot data)**: Sub-second fresh data stored in Arrow format
- **Data Lake (cold data)**: Historical data stored in the configured lake format

Union Read transparently merges data from both sources, providing sub-second freshness with full historical coverage.

## Querying Tables

### Union Read (Default)

Query the table directly to read combined Fluss and lake data:

```sql title="Flink SQL"
-- Union Read: combines real-time Fluss data + historical lake data
SELECT * FROM my_table;

-- Aggregations work across both data sources
SELECT COUNT(*), SUM(amount) FROM orders;
```

### Lake-Only Read

For formats exposed through the Fluss lake catalog, such as Paimon and Iceberg, use the `$lake` suffix to query only the data stored in the data lake:

```sql title="Flink SQL"
-- Lake-only read: queries only tiered data
SELECT * FROM my_table$lake;

-- Access lake-specific system tables
SELECT snapshot_id, total_record_count FROM my_table$lake$snapshots;
```

:::note
The Fluss catalog does not expose Hudi-only tables through the `$lake` suffix yet. Use Hudi's native catalog or another Hudi-compatible engine for Hudi-only reads.
:::

Lake-only queries are useful when:
- Real-time freshness is not required
- You need to access lake format-specific system tables
- You want optimized performance for large historical scans

## Execution Modes

Union Read supports both batch and streaming modes:

### Batch Mode

```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'batch';
SELECT SUM(total_price) FROM orders;
```

The query merges rows from both lake and Fluss, returning the most up-to-date results. Multiple executions may produce different outputs as data is continuously ingested.

### Streaming Mode

```sql title="Flink SQL"
SET 'execution.runtime-mode' = 'streaming';
SELECT * FROM orders;
```

Flink first reads the latest lake snapshot, then switches to Fluss starting from the log offset aligned with that snapshot, ensuring exactly-once semantics.

## Data Deduplication

For **primary key tables**, Union Read automatically deduplicates records with the same key, keeping the latest version from Fluss if it exists.

For **log tables** (append-only), Union Read concatenates data from both sources without deduplication.

## Read Order

For **log tables** with a bucket key, Flink Union Read returns each bucket's lake data before its Fluss log data, and the hand-off between them has no gap and no overlap. Rows from different buckets are not ordered relative to each other. Whether rows inside the lake data stay in write order depends on the lake format:

- **Paimon**: the lake data of a bucket is read in write order.
- **Iceberg**: the order depends on whether the table has the `__offset` system column.
  - Tables with `__offset`, created before Fluss 1.0, are read in write order, also after compaction, as long as every data file of a bucket records a lower bound for `__offset` in its column statistics. If any file of a bucket lacks that bound, for example because the table's metrics mode drops it, the bucket falls back to commit order, and write order after compaction is no longer guaranteed for it.
  - For other tables, a bucket's data files are read in commit order, which is write order until the table is compacted. Fluss does not compact these tables itself, so compaction runs externally, and it rewrites files without keeping row order: rows rewritten by a compaction run can come out of order, among themselves and relative to files of the bucket that the run did not rewrite. Compacted data is read before data tiered after the compaction was planned only if the rewrite keeps the sequence number of the snapshot it started from, as Spark's `rewrite_data_files` does by default (`use-starting-sequence-number=true`).

Tables without a bucket key have no per-bucket order in the lake for either format. Rescaling a job while it is still reading lake data also loses the order.

For event-time processing, note that a source reader often reads several buckets and partitions one after another. If an idle timeout is set, the watermark can advance past buckets that have not been read yet.

## Data Freshness

The `table.datalake.freshness` option controls how often data is tiered to the lake:

```sql title="Flink SQL"
CREATE TABLE orders (
    order_id BIGINT PRIMARY KEY NOT ENFORCED,
    amount DECIMAL(15, 2)
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '1min'
);
```

- **Shorter freshness** (e.g., `30s`): Lake data stays closer to real-time, less data read from Fluss
- **Longer freshness** (e.g., `10min`): Better lake read performance due to larger files, more data read from Fluss

## Data Retention

Key behavior for data retention with Union Read:
- **Expired Fluss log data** (controlled by `table.log.ttl`) remains accessible via the lake if previously tiered
- **Cleaned-up partitions** in partitioned tables (controlled by `table.auto-partition.num-retention`) remain accessible via the lake if previously tiered

## Engine Support

| Engine | Union Read | Lake-Only Read |
|--------|------------|----------------|
| Apache Flink | ✅ | ✅ Via `$lake` suffix for Paimon/Iceberg; use native catalog for Hudi-only reads |
| Apache Spark | ✅ | ✅ Via native lake connectors |
| Trino | ❌ | ✅ Via native lake connectors |
| StarRocks | ❌ | ✅ Via native lake connectors |

For Spark union read usage, see [Spark - Reads](../engine-spark/reads.md#lake-enabled-tables-union-read).

External engines can access the tiered lake data directly through native lake format connectors. See the specific data lake format documentation for examples:
- [Paimon - Reading with other Engines](datalake-formats/paimon.md#reading-with-other-engines)
- [Iceberg - Reading with other Engines](datalake-formats/iceberg.md#reading-with-other-engines)
- [Hudi - Read Hudi Tables Directly](datalake-formats/hudi.md#read-hudi-tables-directly)
