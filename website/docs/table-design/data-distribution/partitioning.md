---
title: Partitioning
sidebar_position: 2
---

# Partitioning

## Partitioned Tables
In Fluss, a **Partitioned Table** organizes data based on one or more partition keys, providing a way to improve query performance and manageability for large datasets. Partitions allow the system to divide data into distinct segments, each corresponding to specific values of the partition keys.

For partitioned tables, Fluss supports three strategies of managing partitions.
   - **Manual management partitions**, user can create new partitions or drop exists partitions. Learn how to create or drop partitions please refer to [Add Partition](engine-flink/ddl.md#add-partition) and [Drop Partition](engine-flink/ddl.md#drop-partition).
   - **Auto management partitions**, the partitions will be created based on the auto partitioning rules configured at the time of table creation, and expired partitions are automatically removed, ensuring data not expanding unlimited. See [Auto Partitioning](table-design/data-distribution/partitioning.md#auto-partitioning).
   - **Dynamic create partitions**, the partitions will be created automatically based on the data being written to the table. See [Dynamic Partitioning](table-design/data-distribution/partitioning.md#dynamic-partitioning).
   
These three strategies are orthogonal and can coexist on the same table.

:::note
Each partition's bucket count is fixed at the moment the partition is created: no matter which of the three strategies above creates the partition, it takes the table's current `bucket.num` as its own bucket count and keeps it for its entire lifetime. Changing `bucket.num` with `ALTER TABLE ... SET ('bucket.num' = ...)` only affects partitions created afterwards — existing partitions, including partitions pre-created for future dates, keep their original bucket count. See [Rescaling Bucket Count for Future Partitions](bucketing.md#rescaling-bucket-count-for-future-partitions).
:::

### Multi-Field Partitioned Tables

Partitioned tables (either primary-key table or log table) support configuring partition keys based on multiple fields. This allows users to segment data using combinations of field values, enabling more granular data organization, management, and query optimization.

For example, in an `Order` primary key table, the partition key can be defined as `(date, region)`. Data will then be stored in partitions corresponding to specific combinations such as `date=2025-04-05, region=US`. Users can leverage partition pruning during streaming queries — such as filtering by `region=US` — to improve read performance through partition pushdown.

### Key Benefits of Partitioned Tables
- **Improved Query Performance:** By narrowing down the query scope to specific partitions, the system reads fewer data, reducing query execution time.
- **Data Organization:** Partitions help in logically organizing data, making it easier to manage and query.
- **Scalability:** Partitioning large datasets distributes the data across smaller, manageable chunks, improving scalability.

## Restrictions
- The partition key must be a Fluss native data type and cannot be contained in a map or list.
- Each new partition value must follow the [format for its partition key type](#partition-value-formats). For example, Fluss rejects `2026-02-30` for a `DATE` key but accepts it for a `STRING` key.
- For auto partition table, the partition keys can be one or more. If the table has only one partition key, it supports automatic creation and automatic expiration of partitions. Otherwise, only automatic expiration is allowed.
- If the table is a primary key table, the partition key must be a subset of the primary key.
- Auto-partitioning rules can only be configured at the time of creating the partitioned table, except `table.auto-partition.enabled`, `table.auto-partition.num-retention` and `table.auto-partition.num-precreate`, which can be modified by `ALTER TABLE ... SET` or `ALTER TABLE ... RESET` after table creation. For a table with multiple partition keys, `table.auto-partition.num-precreate` must remain `0`.

### Partition Value Formats

When creating partitions manually, use the same format as the writer so that rows reach the intended partition.

| Partition key type | Format | Example |
|---|---|---|
| `CHAR`, `STRING` | Literal text | `east` |
| `BOOLEAN` | `true` or `false` | `true` |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | Decimal integer without leading zeros | `-42` |
| `FLOAT`, `DOUBLE` | Use `_` for the decimal point | `3_14` |
| `BINARY`, `BYTES` | Two lowercase hexadecimal digits per byte | `0aff` |
| `DATE` | `yyyy-MM-dd` | `2026-01-01` |
| `TIME` | `HH-mm-ss_SSS` (milliseconds required) | `10-00-00_000` |
| `TIMESTAMP`, `TIMESTAMP_LTZ` | `yyyy-MM-dd-HH-mm-ss_` followed by 0–9 fractional digits. Use UTC for `TIMESTAMP_LTZ`. | `2026-01-01-10-00-00_123` |

For `TIMESTAMP` and `TIMESTAMP_LTZ`, writers omit trailing zeros from the fractional seconds and always keep the underscore. For example, `10:00:00.120` becomes `10-00-00_12`, and `10:00:00.000` becomes `10-00-00_`.

For compatibility with older Rust clients, Fluss also accepts alternative encodings for `FLOAT`, `DOUBLE`, `TIMESTAMP`, and `TIMESTAMP_LTZ`.

## Auto Partitioning
### Example
The auto-partitioning rules are configured through table options. The following example demonstrates creating a table named `site_access` that supports automatic partitioning using Flink SQL.
```sql title="Flink SQL"
CREATE TABLE site_access(
  event_day STRING,
  site_id INT,
  city_code STRING,
  user_name STRING,
  pv BIGINT,
  PRIMARY KEY(event_day, site_id) NOT ENFORCED 
) PARTITIONED BY (event_day) WITH (
  'table.auto-partition.enabled' = 'true',
  'table.auto-partition.time-unit' = 'YEAR',
  'table.auto-partition.num-precreate' = '5',
  'table.auto-partition.num-retention' = '2',
  'table.auto-partition.time-zone' = 'Asia/Shanghai'
);
```
In this case, when automatic partitioning occurs (Fluss will periodically operate on all tables in the background), five partitions are pre-created with a partition granularity of YEAR, retaining two historical partitions. The time zone is set to Asia/Shanghai.


### Table Options
| Option                             | Type    | Required | Default              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
|------------------------------------|---------|----------|----------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| table.auto-partition.enabled       | Boolean | no       | false                | Whether enable auto partition for the table. Disable by default. When auto partition is enabled, the partitions of the table will be created automatically.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| table.auto-partition.key           | String  | no       | (none)               | This configuration defines the time-based partition key to be used for auto-partitioning when a table is partitioned with multiple keys. Auto-partitioning utilizes a time-based partition key to handle partitions automatically, including creating new ones and removing outdated ones, by comparing the time value of the partition with the current system time. In the case of a table using multiple partition keys (such as a composite partitioning strategy), this feature determines which key should serve as the primary time dimension for making auto-partitioning decisions. And If the table has only one partition key, this config is not necessary. Otherwise, it must be specified.      |
| table.auto-partition.time-unit     | ENUM    | no       | DAY                  | The time granularity for auto created partitions. The default value is 'DAY'. Valid values are 'HOUR', 'DAY', 'MONTH', 'QUARTER', 'YEAR'. If the value is 'HOUR', the partition format for auto created is yyyyMMddHH. If the value is 'DAY', the partition format for auto created is yyyyMMdd. If the value is 'MONTH', the partition format for auto created is yyyyMM. If the value is 'QUARTER', the partition format for auto created is yyyyQ. If the value is 'YEAR', the partition format for auto created is yyyy.                                                                                                                                                                                  |
| table.auto-partition.time-format   | String  | no       | based on time unit   | The `DateTimeFormatter` pattern for auto-created partitions. A custom format must list fields from the largest to the smallest time unit, include every field required by `table.auto-partition.time-unit`, and use fixed-width numeric fields. For example, `yyyy-MM-dd` is valid for DAY.                                                                                                                                        |
| table.auto-partition.num-precreate | Integer | no       | 2                    | The number of partitions to pre-create for auto created partitions in each check for auto partition. For example, if the current check time is 2024-11-11 and the value is configured as 3, then partitions 20241111, 20241112, 20241113 will be pre-created. If any one partition exists, it'll skip creating the partition. The default value is 2, which means 2 partitions will be pre-created. If the 'table.auto-partition.time-unit' is 'DAY'(default), one precreated partition is for today and another one is for tomorrow. For a partition table with multiple partition keys, pre-create is unsupported and will be set to 0 automatically when creating table if it is not explicitly specified. This option can be modified after table creation by `ALTER TABLE ... SET` or `ALTER TABLE ... RESET`. |
| table.auto-partition.num-retention | Integer | no       | 7                    | The number of history partitions to retain for auto created partitions in each check for auto partition. For example, if the current check time is 2024-11-11, time-unit is DAY, and the value is configured as 3, then the history partitions 20241108, 20241109, 20241110 will be retained. The partitions earlier than 20241108 will be deleted. The default value is 7. This option can be modified after table creation by `ALTER TABLE ... SET` or `ALTER TABLE ... RESET`.                                                                                                                                                                                                                                       |
| table.auto-partition.time-zone     | String  | no       | the system time zone | The time zone for auto partitions, which is by default the same as the system time zone.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |

### Historical Partition Access

Before using historical partition access, make sure the [Paimon server-side setup](../../streaming-lakehouse/datalake-formats/paimon.md#historical-partition-access-setup) is completed.

Auto partitioning eventually removes partitions that fall outside the configured retention window.
After an original Fluss partition is removed, late records cannot be written to it and primary-key
lookups cannot find its rows in Fluss, even when the existing data has already been tiered to
Paimon. Historical partition access provides read and write access without recreating the expired
partition. This is a table-level capability and is independent of the compute engine used to access
the table.

Enable the capability on an eligible table:

```sql
ALTER TABLE my_partitioned_table SET (
  'table.datalake.historical-partition.enabled' = 'true'
);
```

:::warning
After enabling or disabling `table.datalake.historical-partition.enabled`, restart any existing
writer, lookup, and Flink streaming read jobs that require historical partition access so that they
reload the updated table configuration.

An older checkpoint may not contain consumption offsets for `__historical__`, for example if it
was taken before historical changelog consumption was enabled. If the source discovers
`__historical__` as a new partition after restoring such a checkpoint, it starts at the earliest
retained log offset, even when `scan.startup.mode` is `latest`. This can replay changes already
reflected in downstream state.
:::

When enabled, the Coordinator creates and retains an internal `__historical__` system partition:

- **Writes:** Log tables and primary-key tables route records for expired partitions through the
  system partition while preserving each record's original partition name. The tiering service
  writes the records back to their original Paimon partitions.
- **Reads:** Primary-key point lookups continue to resolve rows after the original Fluss partition
  no longer exists. [Flink streaming reads](../../engine-flink/reads.md#streaming-read)
  also consume historical changelogs for both log tables and primary-key tables.

:::warning Partition expiration during streaming reads
If a Fluss partition expires while a streaming job is running, a later historical update can be
emitted before an older record for the same primary key from the original partition. This can
produce incorrect downstream materialized results or aggregations.

When the source discovers the partition removal, it stops consuming that partition's log without
first draining its unread records. Those records may be skipped; consuming the historical changelog
does not recover them. These limitations apply to both `full` and changelog-only startup modes;
complete, ordered consumption across partition expiration is not guaranteed.
:::

For primary-key tables, `table.datalake.historical-partition.lookup-mode` selects how historical
partition lookups read Paimon when `table.datalake.historical-partition.enabled` is `true`.
`SST`, the default, creates and caches local lookup files. `SCAN` applies primary-key filters while
scanning Paimon and does not create local lookup files. Change the mode with `ALTER TABLE SET`
or reset it to `SST` with `ALTER TABLE RESET`; subsequent historical lookups use the new mode.

The option is disabled by default and currently has the following requirements and limitations:

- The table must use Paimon lakehouse storage, with `table.datalake.enabled` and
  `table.auto-partition.enabled` set to `true`.
- The table must have exactly one partition key.
- The bucket count cannot be rescaled while historical partition access is enabled, and the option
  cannot be enabled after the table's bucket count has been rescaled.

Disabling the option removes the internal system partition.

### Partition Generation Rules
The time unit for the automatic partition table `auto-partition.time-unit` can take values of HOUR, DAY, MONTH, QUARTER, or YEAR. Automatic partitioning will use the following format to create partitions.

| Time Unit | Partition Format | Example    |
|-----------|------------------|------------|
| HOUR      | yyyyMMddHH       | 2024091922 |
| DAY       | yyyyMMdd         | 20240919   |
| MONTH     | yyyyMM           | 202409     |
| QUARTER   | yyyyQ            | 20241      |
| YEAR      | yyyy             | 2024       |

The default format can be overridden with `table.auto-partition.time-format`. Custom formats must satisfy all of the following rules:

- Time fields are ordered from the largest to the smallest unit.
- Every field that affects the configured partition granularity is present.
- Numeric fields use a fixed width: four digits for year, two for month, day, and hour, and one for quarter.
- Optional pattern sections using `[` and `]` are not supported because every partition value must contain all required fields.

For example, `yyyy-MM-dd` is a valid DAY format. `MM-yyyy` has the wrong field order, `yyyy-MM` omits the day, and `yyyy-M-dd` uses a variable-width month, so they are rejected. The generated value must also be a valid Fluss partition value: no more than 200 ASCII alphanumeric, underscore, or hyphen characters, and without the reserved `__` prefix. Consequently, `yyyy/MM/dd` is invalid because `/` is not allowed. Literal text can be quoted, as in `yyyy-'Q'Q` for QUARTER. When the auto-partition key has DATE type, the time unit must be DAY and the format must be `yyyy-MM-dd`.

When auto partitioning is enabled, the generated partition name must also be reproducible by the selected auto-partition key type using the exact same spelling as row writers. Fluss validates one representative generated value (from `2024-11-11 11:00:00` in the configured time zone) when creating the table or altering its properties: it parses the value as the key type and converts it back, requiring an exact match. For example, a `TIMESTAMP` key with DAY and the default `yyyyMMdd` format is rejected because the generated value `20261225` cannot be written as a `TIMESTAMP` partition name (a row at 10:00 produces `2026-12-25-10-00-00_`), while the custom format `yyyy-MM-dd-00-00-00_` can match rows at midnight. Existing auto-partitioned tables with incompatible keys are not migrated, and property ALTERs on them are rejected until auto partitioning is disabled. When a table has multiple partition keys, only the selected `table.auto-partition.key` is checked. This check uses one sample and the key type root; it does not guarantee that every future row, declared CHAR/BINARY width, or timestamp precision can reproduce the same name. When importing a Paimon table, if no time unit produces a compatible name, Fluss keeps ordinary partitioning and does not infer auto-partition properties.

The configured time format is retained when auto partitioning is disabled. It continues to validate partition names created manually, while retention checks are skipped.

### Fluss Cluster Configuration
Below are the configuration items related to Fluss cluster and automatic partitioning.

| Option                        | Type     | Default    | Description                                            |
|-------------------------------|------------------|------------|------------------------------------------------|
| auto-partition.check.interval | Duration | 10 minutes    | The interval of auto partition check. The time interval for automatic partition checking is set to 10 minutes by default, meaning that it checks the table partition status every 10 minutes to see if it meets the automatic partitioning criteria. If it does not meet the criteria, partitions will be automatically created or deleted.    |

## Dynamic Partitioning

**Dynamic partitioning** is a feature that is enabled by default on client, allowing the client to automatically create partitions based on the data being written to the table. This feature is especially valuable when the set of partitions is not known in advance, eliminating the need for manual partition creation. It is also particularly useful when working with multi-field partitions, as auto-partitioning currently only supports single-field partitioning creation.

Please note that dynamically created partitions are subject to the `max.partition.num` limit, and each partition's bucket count is subject to the `max.bucket.num` limit configured on the Fluss cluster.

### Client Options
| Option                                            | Type    | Required | Default              | Description                                                                                                                                                                   |
|---------------------------------------------------|---------|----------|----------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| client.writer.dynamic-create-partition.enabled    | Boolean | no       | true                 | Whether to enable dynamic partition creation for the client writer. When enabled, new partitions are automatically created if they don't already exist during data writes.    |
