---
sidebar_position: 6
---
# Partitioned Tables

Partitioned tables distribute data across partitions based on partition column values, enabling efficient data organization and querying. Both log tables and primary key tables support partitioning.

## Partitioned Log Tables

### Creating a Partitioned Log Table

```rust
use fluss::metadata::{DataTypes, LogFormat, Schema, TableDescriptor, TablePath};

let table_descriptor = TableDescriptor::builder()
    .schema(
        Schema::builder()
            .column("event_id", DataTypes::int())
            .column("event_type", DataTypes::string())
            .column("dt", DataTypes::string())
            .column("region", DataTypes::string())
            .build()?,
    )
    .partitioned_by(vec!["dt", "region"])
    .log_format(LogFormat::ARROW)
    .build()?;

let table_path = TablePath::new("fluss", "partitioned_events");
admin.create_table(&table_path, &table_descriptor, true).await?;
```

### Writing to Partitioned Log Tables

Include partition column values in each row, the client routes records to the correct partition automatically. For ordinary missing partitions (outside historical partition routing), a write creates the partition unless `writer_dynamic_create_partition_enabled` is `false`, in which case it fails with `PartitionNotExists`. The server still validates a created partition, e.g. its values and, from Fluss 1.0 on, whether it is within an auto-partitioned table's retention. With idempotence enabled, the default, a write already sent to an ordinary partition that was dropped meanwhile fails with `PartitionNotExists` instead of re-creating it; writing it again creates the partition (if the prior request's server outcome was unknown, re-submitting may duplicate it).

:::warning
Before Fluss 1.0, the server also creates a partition outside an auto-partitioned table's retention. The write succeeds, but the partition and its rows are deleted at the next auto-partition check (`auto-partition.check.interval`, 10 minutes by default).
:::

:::note
- **Routing:** For auto-partitioned Paimon tables with a single partition key and `table.datalake.historical-partition.enabled` set to `true`, writes to partitions that still exist on the server continue targeting the original partition, while writes to confirmed retired/expired partitions (matching the table's configured time format) route to `__historical__` even when `writer_dynamic_create_partition_enabled` is `false`.
- **Failure, retry & restoration:** When metadata confirms that an expired partition is missing, the writer fails queued batches that already have a sequence for that partition. If a request to that partition is still in flight, the remaining queued writes also fail with `PartitionNotExists`; otherwise they route to `__historical__`. An outstanding request can still succeed, and retrying a write with an unknown outcome can produce duplicates. Once the client observes the recreated original partition in its metadata and all outstanding historical batches for that partition finish, new writes switch back to the original partition.
- **Version & lookup scope:** When the negotiated `PRODUCE_LOG` version is below 1 or `PUT_KV` is below 3, the client fails historical writes with `UnsupportedVersion`. [Historical partition lookups](../../../table-design/data-distribution/partitioning.md#historical-partition-access) are not yet supported in the Rust client.
:::

```rust
use fluss::metadata::PartitionSpec;
use std::collections::HashMap;

let table = conn.get_table(&table_path).await?;

// Optional: a write creates a missing partition by default
let mut partition_values = HashMap::new();
partition_values.insert("dt", "2024-01-15");
partition_values.insert("region", "US");
admin.create_partition(&table_path, &PartitionSpec::new(partition_values), true).await?;

let append_writer = table.new_append()?.create_writer()?;

let mut row = GenericRow::new(4);
row.set_field(0, 1);              // event_id
row.set_field(1, "user_login");   // event_type
row.set_field(2, "2024-01-15");   // dt (partition column)
row.set_field(3, "US");           // region (partition column)

append_writer.append(&row)?.await?;
```

For an eligible auto-partitioned Paimon table with a single DAY partition key (`dt` in `yyyyMMdd` format), finite retention, and `table.datalake.historical-partition.enabled = true` (see [Paimon historical partition access setup](../../../streaming-lakehouse/datalake-formats/paimon.md#historical-partition-access-setup)), open a writer for that table and await each write handle to observe routing errors such as `PartitionNotExists` or `UnsupportedVersion`:

```rust
let hist_schema = Schema::builder()
    .column("id", DataTypes::int())
    .column("dt", DataTypes::string())
    .build()?;
let hist_descriptor = TableDescriptor::builder()
    .schema(hist_schema)
    .partitioned_by(vec!["dt"])
    .distributed_by(Some(1), vec![])
    .property("table.datalake.enabled", "true")
    .property("table.datalake.format", "paimon")
    .property("table.datalake.historical-partition.enabled", "true")
    .property("table.auto-partition.enabled", "true")
    .property("table.auto-partition.time-unit", "DAY")
    .property("table.auto-partition.num-retention", "7")
    .build()?;
let hist_table_path = TablePath::new("fluss", "historical_events");
admin.create_table(&hist_table_path, &hist_descriptor, true).await?;

let hist_table = conn.get_table(&hist_table_path).await?;
let hist_writer = hist_table.new_append()?.create_writer()?;

let mut hist_row = GenericRow::new(2);
hist_row.set_field(0, 1);          // id
hist_row.set_field(1, "20200101"); // expired partition value

hist_writer.append(&hist_row)?.await?;
```

### Reading from Partitioned Log Tables

For partitioned tables, use partition-aware subscribe methods.
A partition keeps the bucket count it was created with, so a change to `bucket.num` leaves older partitions with a different count than the table.
Read each partition's count from its `PartitionInfo`.

```rust
use std::time::Duration;

let table = conn.get_table(&table_path).await?;
let admin = conn.get_admin()?;
let partitions = admin.list_partition_infos(&table_path).await?;

let log_scanner = table.new_scan().create_log_scanner()?;

// Subscribe to each partition's buckets
for partition_info in &partitions {
    let partition_id = partition_info.get_partition_id();
    let num_buckets = partition_info.get_bucket_count();
    for bucket_id in 0..num_buckets {
        log_scanner.subscribe_partition(partition_id, bucket_id, 0).await?;
    }
}

let records = log_scanner.poll(Duration::from_secs(10)).await?;
for record in records {
    println!("Record: {:?}", record.row());
}
```

Subscribe to multiple partition-buckets at once:

```rust
use std::collections::HashMap;

let mut partition_bucket_offsets = HashMap::new();
partition_bucket_offsets.insert((partition_id, 0), 0i64);
partition_bucket_offsets.insert((partition_id, 1), 0i64);
log_scanner.subscribe_partition_buckets(&partition_bucket_offsets).await?;
```

### Managing Partitions

```rust
use fluss::metadata::PartitionSpec;
use std::collections::HashMap;

// Create a partition
let mut partition_values = HashMap::new();
partition_values.insert("dt", "2024-01-15");
partition_values.insert("region", "EMEA");
let spec = PartitionSpec::new(partition_values);
admin.create_partition(&table_path, &spec, true).await?;

// List all partitions
let partitions = admin.list_partition_infos(&table_path).await?;
for partition in &partitions {
    println!(
        "Partition: id={}, name={}",
        partition.get_partition_id(),
        partition.get_partition_name()
    );
}

// List with filter
let mut partial_values = HashMap::new();
partial_values.insert("dt", "2024-01-15");
let partial_spec = PartitionSpec::new(partial_values);
let filtered = admin.list_partition_infos_with_spec(
    &table_path, Some(&partial_spec),
).await?;

// Drop a partition
admin.drop_partition(&table_path, &spec, true).await?;
```

## Partitioned Primary Key Tables

Partitioned KV tables combine partitioning with primary key operations. Partition columns must be part of the primary key.

### Creating a Partitioned Primary Key Table

```rust
use fluss::metadata::{DataTypes, KvFormat, Schema, TableDescriptor, TablePath};

let table_descriptor = TableDescriptor::builder()
    .schema(
        Schema::builder()
            .column("user_id", DataTypes::int())
            .column("region", DataTypes::string())
            .column("zone", DataTypes::bigint())
            .column("score", DataTypes::bigint())
            .primary_key(vec!["user_id", "region", "zone"])?
            .build()?,
    )
    .partitioned_by(vec!["region", "zone"])
    .kv_format(KvFormat::COMPACTED)
    .build()?;

let table_path = TablePath::new("fluss", "partitioned_users");
admin.create_table(&table_path, &table_descriptor, true).await?;
```

### Writing to Partitioned Primary Key Tables

As with log tables, an upsert to a partition that doesn't exist creates it by default.

```rust
use fluss::metadata::PartitionSpec;
use std::collections::HashMap;

let table = conn.get_table(&table_path).await?;

// Optional: an upsert creates a missing partition by default
for (region, zone) in [("APAC", "1"), ("EMEA", "2"), ("US", "3")] {
    let mut values = HashMap::new();
    values.insert("region", region);
    values.insert("zone", zone);
    admin.create_partition(&table_path, &PartitionSpec::new(values), true).await?;
}

let table_upsert = table.new_upsert()?;
let upsert_writer = table_upsert.create_writer()?;

for (user_id, region, zone, score) in [
    (1001, "APAC", 1i64, 1234i64),
    (1002, "EMEA", 2, 2234),
    (1003, "US", 3, 3234),
] {
    let mut row = GenericRow::new(4);
    row.set_field(0, user_id);
    row.set_field(1, region);
    row.set_field(2, zone);
    row.set_field(3, score);
    upsert_writer.upsert(&row)?.await?;
}
```

### Looking Up Records in Partitioned Tables

Lookup requires all primary key columns including partition columns.

```rust
let lookuper = table.new_lookup()?.create_lookuper()?;

let mut key = GenericRow::new(3);
key.set_field(0, 1001);    // user_id
key.set_field(1, "APAC");  // region (partition column)
key.set_field(2, 1i64);    // zone (partition column)

let result = lookuper.lookup(&key).await?;
if let Some(row) = result.get_single_row()? {
    println!("Found: score={}", row.get_long(3)?);
}
```

### Prefix Lookup on Partitioned Tables

See [Prefix Lookup — Partitioned Table](./prefix-lookup.md#partitioned-table) for details and a full runnable example.

> **Note:** Scanning partitioned primary key tables is not supported. Use lookup operations instead.
