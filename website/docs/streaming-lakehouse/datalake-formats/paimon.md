---
title: Paimon
sidebar_position: 1
---

# Paimon

## Introduction

[Apache Paimon](https://paimon.apache.org/) innovatively combines a lake format with an LSM (Log-Structured Merge-tree) structure, bringing efficient updates into the lake architecture. 
To integrate Fluss with Paimon, you must enable lakehouse storage and configure Paimon as the lakehouse storage. For more details, see [Deploying Lakestream](../../install-deploy/deploying-streaming-lakehouse.md).

## Dependencies

Apache Fluss publishes the Paimon lake connector to Maven Central:

| Artifact | Jar |
|----------|-----|
| Fluss Paimon lake connector | [fluss-lake-paimon-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-lake-paimon/$FLUSS_VERSION$/fluss-lake-paimon-$FLUSS_VERSION$.jar) |

Maven coordinates:

```xml
<dependency>
  <groupId>org.apache.fluss</groupId>
  <artifactId>fluss-lake-paimon</artifactId>
  <version>$FLUSS_VERSION$</version>
</dependency>
```

Verify downloaded JARs using the [verification instructions](/downloads#verifying-downloads).

## Version Compatibility

| Use Case              | Required/Tested Versions                                          |
|-----------------------|-------------------------------------------------------------------|
| Tiering Service       | Paimon 1.4, 2.0, 2.1 (tested and verified to work)                 |
| Union Read            | Paimon 1.1, 1.2, 1.3, 1.4, 2.0, 2.1 (tested and verified to work) |
| Historical SST Lookup | Paimon 2.1.0 or later (required for concurrent lookup)             |
| Java Runtime          | Java 11 or later; Paimon 2.1 adds no higher requirement             |

## Configure Paimon as LakeHouse Storage

For general guidance on configuring Paimon as the lakehouse storage, you can refer to [Deploying Lakestream](../../install-deploy/deploying-streaming-lakehouse.md) documentation. When starting the tiering service, make sure to use Paimon-specific configurations as parameters.

### Historical Partition Access Setup

Historical partition access supports both lookups and writes. Configure `datalake.format` and the
related `datalake.paimon.*` options on every TabletServer, using the same Paimon catalog and
warehouse as the tiering service, for example:

```yaml title="server.yaml"
datalake.enabled: true
datalake.format: paimon
datalake.paimon.metastore: filesystem
datalake.paimon.warehouse: /path/to/paimon/warehouse
```

Download the [Fluss Paimon lake connector](#dependencies) and
[paimon-bundle-$PAIMON_VERSION$.jar](https://repo.maven.apache.org/maven2/org/apache/paimon/paimon-bundle/$PAIMON_VERSION$/paimon-bundle-$PAIMON_VERSION$.jar),
and place them in `${FLUSS_HOME}/plugins/paimon/` on every TabletServer. Add any
[required catalog or storage JARs](../../install-deploy/deploying-streaming-lakehouse.md#fluss-server-jars)
to the same directory. For example, when using OSS, add `paimon-oss-<version>.jar` matching your
Paimon version. Restart the TabletServers after changing the configuration or JARs.

### Create a Paimon Table

When a table is created or altered with the option `'table.datalake.enabled' = 'true'`, Fluss will automatically create a corresponding Paimon table with the same table path by default.
Newly created Paimon tables (**clean** tables) contain only the user-defined columns of the Fluss table. Fluss no longer appends the `__bucket`, `__offset`, and `__timestamp` system columns to the physical schema.

:::note
Paimon tables created by earlier Fluss versions (**legacy** tables) still carry the three trailing system columns. These tables are **not** migrated and remain fully readable and writable. Fluss detects the layout from the physical schema — a table is treated as legacy when it carries the system columns, and clean otherwise — so both layouts are supported side by side without any manual migration.

The names `__bucket`, `__offset`, and `__timestamp` remain reserved for Fluss internal use, so user columns must not use these names.

For the rolling-upgrade requirements when moving to a Fluss version that creates clean tables, see [Upgrade Notes](../../maintenance/operations/upgrade-notes-1.0.md).
:::

```sql title="Flink SQL"
USE CATALOG fluss_catalog;

CREATE TABLE fluss_order_with_lake (
    `order_key` BIGINT,
    `cust_key` INT NOT NULL,
    `total_price` DECIMAL(15, 2),
    `order_date` DATE,
    `order_priority` STRING,
    `clerk` STRING,
    `ptime` AS PROCTIME(),
    PRIMARY KEY (`order_key`) NOT ENFORCED
 ) WITH (
     'table.datalake.enabled' = 'true',
     'table.datalake.freshness' = '30s'
);
```

The datalake tiering service continuously tiers data from Fluss to Paimon. The parameter `table.datalake.freshness` controls the frequency that Fluss writes data to Paimon tables. By default, the data freshness is 3 minutes.

For primary key tables, changelogs are also generated in the Paimon format, enabling stream-based consumption via Paimon APIs.

### Configure a Custom Paimon Table Path

To use a different database or table name for the Paimon table, set the following options when creating the Fluss table. These options map the Fluss table to the physical Paimon database and table name; they do not rename the Fluss table:

```sql
'table.datalake.database-name' = 'paimon_database',
'table.datalake.table-name' = 'paimon_table'
```

Both options are optional. If either option is omitted, the corresponding Fluss database or table name is used. For a table created after datalake was configured for the Fluss cluster, the options can also be set in the same `ALTER TABLE` statement that enables datalake:

```sql
ALTER TABLE fluss_table SET (
  'table.datalake.enabled' = 'true',
  'table.datalake.database-name' = 'paimon_database',
  'table.datalake.table-name' = 'paimon_table'
);
```

Tables created before datalake was configured for the Fluss cluster do not support altering these options. Once the Paimon table has been created, including an automatically created Paimon table, the name mapping options cannot be modified.

### Configure a Target Paimon Branch

Use `table.datalake.branch` to select the Paimon branch used for lake storage. If unset, the default
behavior is unchanged. Before the Paimon table is created, enable lake storage with the `rt` branch:

```sql title="Flink SQL"
ALTER TABLE fluss_table SET (
    'table.datalake.enabled' = 'true',
    'table.datalake.branch' = 'rt'
);
```

Fluss automatically creates missing Paimon tables and empty branches. Once the target branch is
created, `table.datalake.branch` cannot be changed or reset, even if lake storage is disabled.

### Configure Paimon Table Properties

Since Fluss version 0.7, you can also specify Paimon table properties when creating a datalake-enabled Fluss table by using the `paimon.` prefix within the Fluss table properties clause.

```sql title="Flink SQL"
CREATE TABLE fluss_order_with_lake (
    `order_key` BIGINT,
    `cust_key` INT NOT NULL,
    `total_price` DECIMAL(15, 2),
    `order_date` DATE,
    `order_priority` STRING,
    `clerk` STRING,
    `ptime` AS PROCTIME(),
    PRIMARY KEY (`order_key`) NOT ENFORCED
 ) WITH (
     'table.datalake.enabled' = 'true',
     'table.datalake.freshness' = '30s',
     'paimon.file.format' = 'orc',
     'paimon.deletion-vectors.enabled' = 'true'
);
```

For example, you can specify the Paimon property `file.format` to change the file format of the Paimon table, or set `deletion-vectors.enabled` to enable or disable deletion vectors for the Paimon table.

## Enable Fluss on an Existing Paimon Table

Use [`sys.enable_fluss_on_lake_table`](../../engine-flink/procedures.md#enable_fluss_on_lake_table)
to create a datalake-enabled Fluss table from an existing Paimon table.
The Fluss table uses the same database and table name; its database is created if absent.

### Prerequisites and Limitations

- Set up [Paimon lake storage](../../install-deploy/deploying-streaming-lakehouse.md) and install
  matching connectors and the required JARs.
- Supports fixed hash buckets with the default bucket function, plus bucket-unaware append-only
  tables. Primary-key tables must use the default `deduplicate` merge engine without sequence
  fields or row TTL.
- Stop external Paimon writers before initialization. During initialization, do not change the
  Paimon table schema or allow its snapshots and data files to be deleted.

### Configure the Flink Catalog

Add `paimon.*` options to the Fluss Flink catalog, matching the cluster's `datalake.paimon.*`
configuration. For example:

```sql title="Flink SQL"
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-host:9123',
    'paimon.metastore' = 'filesystem',
    'paimon.warehouse' = '/path/to/paimon/warehouse'
);
USE CATALOG fluss_catalog;
```

Primary-key initialization also needs writable Fluss remote storage. Install the corresponding
[filesystem JAR](../../maintenance/tiered-storage/filesystems/overview.md#pluggable-file-systems)
in Flink and supply credentials through `client.fs.*` catalog options.

For example, if Fluss remote storage uses OSS:

```sql title="Flink SQL"
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-host:9123',
    'paimon.metastore' = 'filesystem',
    'paimon.warehouse' = '/path/to/paimon/warehouse',
    'client.fs.oss.endpoint' = 'oss-cn-hangzhou.aliyuncs.com',
    'client.fs.oss.region' = 'cn-hangzhou',
    'client.fs.oss.accessKeyId' = '<access-key-id>',
    'client.fs.oss.accessKeySecret' = '<access-key-secret>'
);
USE CATALOG fluss_catalog;
```

The procedure's optional second argument accepts Fluss table options as comma-separated
`key=value` pairs. Source-derived properties cannot be overridden with conflicting values.
For fixed-bucket sources, `bucket.num` must match Paimon; for bucket-unaware sources, it chooses
the Fluss bucket count. Do not set `table.datalake.enabled`, `table.datalake.database-name`, or
`table.datalake.table-name`: the procedure manages enablement and uses the source table path.

### Append-Only Tables

For an existing append-only Paimon table:

```sql title="Flink SQL"
CALL fluss_catalog.sys.enable_fluss_on_lake_table(
    'analytics.events', 'table.datalake.freshness=30s'
);
```

The procedure registers the latest Paimon snapshot, if one exists, and sets `table.datalake.enabled` to `true`.
Historical rows remain in Paimon without being copied into the Fluss log.
[Union reads](#union-read-of-data-in-fluss-and-paimon) combine this history with new Fluss writes.

### Primary-Key Tables

For a supported primary-key table, the procedure automatically starts a Flink job to load existing
data into Fluss for lookups and updates. Set `table.dml-sync` to wait for completion:

```sql title="Flink SQL"
SET 'table.dml-sync' = 'true';
CALL fluss_catalog.sys.enable_fluss_on_lake_table(
    'analytics.customers', 'table.datalake.freshness=30s'
);
```

After loading, the job registers the selected Paimon snapshot and enables datalake.
The source data remains in Paimon.
With the default `table.dml-sync = false`, the call returns `JobID=<id>`; wait for that job to
finish successfully before writing to Fluss. Tables without a Paimon snapshot need no load job.

:::note
If the Load job fails before registering the lake snapshot, datalake stays disabled
on the Fluss table and the procedure rejects another `CALL` on that table.

To restart initialization, drop the Fluss table created by the procedure and rerun `CALL`.
:::

For regular partitioned tables, all source partitions are loaded. For auto-partitioned tables,
only partitions within the configured retention window and future partitions are loaded.
Older partitions remain in Paimon and are available through union reads.

### After Initialization

Send new writes to Fluss and run the tiering service to update the existing Paimon table.
External engines can continue reading Paimon, but must not write to it directly.
Apply schema changes through Fluss; see [Schema Evolution](#schema-evolution).

## Read Tables

### Reading with Apache Flink

For a table with the option `'table.datalake.enabled' = 'true'`, its data exists in two layers: one remains in Fluss, and the other has already been tiered to Paimon.  
You can choose between two views of the table:
- A **Paimon-only view**, which offers minute-level latency but better analytics performance.
- A **combined view** of both Fluss and Paimon data, which provides second-level latency but may result in slightly degraded query performance.

#### Read Data Only in Paimon

##### Prerequisites
Download the [paimon-flink.jar](https://paimon.apache.org/docs/$PAIMON_VERSION_SHORT$/project/download/) that matches your Flink version, and place it in the `FLINK_HOME/lib` directory

##### Read Paimon Data
To read only data stored in Paimon, use the `$lake` suffix in the table name. The following example demonstrates this:

```sql title="Flink SQL"
-- Assume we have a table named `orders`

-- Read from Paimon
SELECT COUNT(*) FROM orders$lake;
```

```sql title="Flink SQL"
-- We can also query the system tables
SELECT * FROM orders$lake$snapshots;
```

When you specify the `$lake` suffix in a query, the table behaves like a standard Paimon table and inherits all its capabilities.  
This allows you to take full advantage of Flink's query support and optimizations on Paimon, such as querying system tables, time travel, and more.  
For further information, refer to Paimon's [SQL Query documentation](https://paimon.apache.org/docs/$PAIMON_VERSION_SHORT$/flink/sql-query/#sql-query).

#### Union Read of Data in Fluss and Paimon

##### Prerequisites
Download the [fluss-lake-paimon-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-lake-paimon/$FLUSS_VERSION$/fluss-lake-paimon-$FLUSS_VERSION$.jar) and [paimon-bundle-$PAIMON_VERSION$.jar](https://repo.maven.apache.org/maven2/org/apache/paimon/paimon-bundle/$PAIMON_VERSION$/paimon-bundle-$PAIMON_VERSION$.jar), and place it into `${FLINK_HOME}/lib`.

##### Union Read
To read the full dataset, which includes both Fluss (fresh) and Paimon (historical) data, simply query the table without any suffix. The following example illustrates this:

```sql title="Flink SQL"
-- Set execution mode to streaming or batch, here just take batch as an example
SET 'execution.runtime-mode' = 'batch';

-- Query will union data from Fluss and Paimon
SELECT SUM(order_count) AS total_orders FROM ads_nation_purchase_power;
```
It supports both batch and streaming modes, using Paimon for historical data and Fluss for fresh data:
- In batch mode

  The query may run slower than reading only from Paimon because it needs to merge rows from both Paimon and Fluss. However, it returns the most up-to-date results. Multiple executions of the query may produce different outputs due to continuous data ingestion.

- In streaming mode

  Flink first reads the latest Paimon snapshot (tiered via tiering service), then switches to Fluss starting from the log offset aligned with that snapshot, ensuring exactly-once semantics.
  This design enables Fluss to store only a small portion of the dataset in the Fluss cluster, reducing costs, while Paimon serves as the source of complete historical data when needed. 

Key behavior for data retention:
- **Expired Fluss log data** (controlled by `table.log.ttl`) remains accessible via Paimon if previously tiered
- **Cleaned-up partitions** in partitioned tables (controlled by `table.auto-partition.num-retention`) remain accessible via Paimon if previously tiered

### Reading with other Engines

Since the data tiered to Paimon from Fluss is stored as a standard Paimon table, you can use any engine that supports Paimon to read it. Below is an example using [StarRocks](https://paimon.apache.org/docs/$PAIMON_VERSION_SHORT$/ecosystem/starrocks/):

First, create a Paimon catalog in StarRocks:

```sql title="StarRocks SQL"
CREATE EXTERNAL CATALOG paimon_catalog
PROPERTIES (
       "type" = "paimon",
       "paimon.catalog.type" = "filesystem",
       "paimon.catalog.warehouse" = "/tmp/paimon_data_warehouse"
);
```

> **NOTE**: The configuration values for `paimon.catalog.type` and `paimon.catalog.warehouse` must match those used when configuring Paimon as the lakehouse storage for Fluss in `server.yaml`.

Then, you can query the `orders` table using StarRocks:

```sql title="StarRocks SQL"
-- The table is in the database `fluss`
SELECT COUNT(*) FROM paimon_catalog.fluss.orders;
```

```sql title="StarRocks SQL"
-- Query the system tables to view snapshots of the table
SELECT * FROM paimon_catalog.fluss.enriched_orders$snapshots;
```

## Schema Evolution

The schema of a Paimon table managed by Fluss must always be evolved through Fluss. When you add columns to a Fluss table with `ALTER TABLE ... ADD` (see [Add Columns](../../engine-flink/ddl.md#add-columns)), the new columns are appended at the end as nullable columns, and Fluss applies the same change to the Paimon table as part of the `ALTER TABLE` statement, so the two schemas stay in sync.

:::warning External schema changes stall tiering
Do not change the schema of a Fluss-managed Paimon table through an external engine, for example by adding a column on the Paimon table from Spark or Doris. The tiering service requires the user columns of the Paimon table to match the Fluss table schema. Once the Paimon table contains a column that the Fluss table does not have, tiering the table's records can fail with an error like the following:

```
Caused by: java.io.IOException: Failed to write Fluss record to Paimon.
Caused by: java.lang.IllegalStateException: Field 18 is NULL because Paimon schema is wider than Fluss record.
```

The tiering job then fails and restarts in a loop until the schemas match again, cycling between the RUNNING and RESTARTING states in the Flink UI. The restart loop also interrupts tiering progress for the other tables served by the same job. Adding a column is the most common trigger, but any external change that makes the schemas diverge stops tiering in the same way, possibly with a different error message.

No data is lost or corrupted, and the records that could not be tiered remain readable in Fluss. However, Fluss keeps log data until it has been tiered, so log retention for the table is effectively paused and storage usage grows until the schemas match again. Fix the mismatch promptly.

To recover, make the two schemas consistent again. To keep the externally added column, run a matching `ALTER TABLE ... ADD` statement on the Fluss table. When the Paimon table already contains the column in the expected position, Fluss completes the change without touching the Paimon table. If Fluss rejects the statement because the schemas cannot be reconciled, drop the externally added column from the Paimon table and, if you still need it, add it through Fluss afterwards. Once the schemas match, the tiering job recovers on its next automatic restart and the pending records are tiered completely. If you cancelled the tiering job in the meantime, resubmit it.
:::

## Rescaling Bucket Count

For a Fluss table tiered to a fixed-bucket Paimon table, `ALTER TABLE ... SET ('bucket.num' = N)` is also propagated to the Paimon table: the `bucket` option of the Paimon table is updated as part of the same statement, before the Fluss-side metadata is committed (if the propagation fails, the whole `ALTER TABLE` fails and neither side is changed). As on the Fluss side, the new count applies only to partitions created afterwards — existing partitions keep their original bucket count, and no existing data or lake files are rewritten. See [Rescaling Bucket Count for Future Partitions](../../table-design/data-distribution/bucketing.md#rescaling-bucket-count-for-future-partitions) for the full semantics and constraints.

[ADD PARTITION](../../engine-flink/ddl.md#add-partition) with an explicit `bucket.num` leaves the Paimon table's `bucket` option unchanged. For fixed-bucket tables, tiering uses the partition's actual count, even when it exceeds the table default. Bucket-unaware tables keep their existing mode.

Do not recreate a partition with the same name and a different bucket count while Paimon still contains data for the old partition or a tiering job can still commit its files. Fluss does not check for those files when creating a partition.

## Data Type Mapping

When integrating with Paimon, Fluss automatically converts between Fluss data types and Paimon data types.  
The following table shows the mapping between [Fluss data types](../../table-design/data-types/overview.md) and Paimon data types:

| Fluss Data Type                                                 | Paimon Data Type                                                |
|-----------------------------------------------------------------|-----------------------------------------------------------------|
| BOOLEAN                                                         | BOOLEAN                                                         |
| TINYINT                                                         | TINYINT                                                         |
| SMALLINT                                                        | SMALLINT                                                        |
| INT                                                             | INT                                                             |
| BIGINT                                                          | BIGINT                                                          |
| FLOAT                                                           | FLOAT                                                           |
| DOUBLE                                                          | DOUBLE                                                          |
| DECIMAL                                                         | DECIMAL                                                         |
| STRING                                                          | STRING                                                          |
| CHAR                                                            | CHAR                                                            |
| DATE                                                            | DATE                                                            |
| TIME                                                            | TIME                                                            |
| TIMESTAMP                                                       | TIMESTAMP                                                       |
| TIMESTAMP WITH LOCAL TIMEZONE                                   | TIMESTAMP WITH LOCAL TIMEZONE                                   |
| BINARY                                                          | BINARY                                                          |
| BYTES                                                           | BYTES                                                           |
| VARIANT                                                         | VARIANT                                                         |
| ARRAY\<t\>                                                      | ARRAY\<t\>                                                      |
| MAP\<kt, vt\>                                                   | MAP\<kt, vt\>                                                   |
| ROW\<n0 t0, n1 t1, ...\><br/>ROW\<n0 t0 'd0', n1 t1 'd1', ...\> | ROW\<n0 t0, n1 t1, ...\><br/>ROW\<n0 t0 'd0', n1 t1 'd1', ...\> |

VARIANT fields, including nested fields, require Paimon 2.1.0 with matching `paimon-bundle` and
`paimon-arrow` versions, and Parquet storage (`paimon.file.format = parquet`); ORC is not supported.
Flink SQL reads, including union reads, require the Fluss and Paimon Flink 2.2 connectors; the
tiering job itself can run on Flink 1.20. Complete binary values are preserved, including the
distinction between SQL NULL and JSON null. Variant field projection and predicate pushdown
into Paimon are not supported yet.

## Snapshot Metadata

Fluss adds specific metadata to Paimon snapshots for traceability:

- **commit-user**: Set to `__fluss_lake_tiering` to identify Fluss-generated snapshots
- **fluss-offsets**: JSON string containing the Fluss bucket offset mapping to track the tiering progress

#### Non-Partitioned Tables

For non-partitioned tables, the metadata structure of `fluss-offsets` is:

```json
[
  {"bucket": 0, "offset": 1234},
  {"bucket": 1, "offset": 5678},
  {"bucket": 2, "offset": 9012}
]
```

#### Partitioned Tables

For partitioned tables, the metadata structure includes partition information:

```json
[
  {
    "partition_name": "date=2025",
    "partition_id": 0,
    "bucket": 0,
    "offset": 3
  },
  {
    "partition_name": "date=2025",
    "partition_id": 1,
    "bucket": 0,
    "offset": 3
  }
]
```

#### Metadata Fields Explanation

| Field            | Description                                  | Example                      |
|------------------|----------------------------------------------|------------------------------|
| `partition_id`   | Unique identifier in Fluss for the partition | `0`, `1`                     |
| `bucket`         | Bucket identifier within the partition       | `0`, `1`, `2`                |
| `partition_name` | Human-readable partition name                | `"date=2025"`, `"date=2026"` |
| `offset`         | Offset within the partition's log            | `3`, `1000`                  |
