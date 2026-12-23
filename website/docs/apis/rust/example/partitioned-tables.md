---
sidebar_position: 6
---
# Partitioned Tables

Log tables and primary key tables both support partitioning. The examples use
`conn` and `admin` from the [quickstart](./index.md) and the following imports:

```rust
use fluss::client::EARLIEST_OFFSET;
use fluss::metadata::{
    DataTypes, KvFormat, LogFormat, PartitionSpec, Schema, TableDescriptor, TablePath,
};
use fluss::row::{DataGetters, GenericRow};
use std::collections::HashMap;
use std::time::Duration;
```

## Partitioned Log Tables

### Creating a Partitioned Log Table

```rust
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

Include partition column values in each row, the client routes records to the correct partition automatically. A write to a partition that doesn't exist creates it, unless `writer_dynamic_create_partition_enabled` is `false`, in which case the write fails with `PartitionNotExists`. The server still validates a created partition, e.g. its values and, from Fluss 1.0 on, whether it is within an auto-partitioned table's retention. With idempotence enabled, the default, a write already sent to a partition that was dropped meanwhile fails with `PartitionNotExists` instead of re-creating it; writing it again creates the partition.

:::warning
Before Fluss 1.0, the server also creates a partition outside an auto-partitioned table's retention. The write succeeds, but the partition and its rows are deleted at the next auto-partition check (`auto-partition.check.interval`, 10 minutes by default).
:::

:::note
Unlike the Java client, this client doesn't support [historical partition access](../../../table-design/data-distribution/partitioning.md#historical-partition-access) yet. With `table.datalake.historical-partition.enabled`, a write to an expired partition isn't routed to the table's `__historical__` partition, but handled as any other missing partition.
:::

```rust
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

append_writer.append(&row)?;
append_writer.flush().await?;
```

### Reading from Partitioned Log Tables

For partitioned tables, use partition-aware subscribe methods.
A partition keeps the bucket count it was created with, so a change to `bucket.num` leaves older partitions with a different count than the table.
Read each partition's count from its `PartitionInfo`.

```rust
let table = conn.get_table(&table_path).await?;
let partitions = admin.list_partition_infos(&table_path).await?;

let mut starts = HashMap::new();
for partition in &partitions {
    for bucket_id in 0..partition.get_bucket_count() {
        let key = (partition.get_partition_id(), bucket_id);
        starts.insert(key, EARLIEST_OFFSET);
    }
}

if !starts.is_empty() {
    let log_scanner = table.new_scan().create_log_scanner()?;
    log_scanner.subscribe_partition_buckets(&starts).await?;
    let records = log_scanner.poll(Duration::from_secs(10)).await?;
    for record in records {
        println!("event_id={}, offset={}", record.row().get_int(0)?, record.offset());
    }
}
```

To read just one bucket, choose a pair from `starts` and use a fresh scanner:

```rust
if let Some((&(partition_id, bucket_id), &offset)) = starts.iter().next() {
    let log_scanner = table.new_scan().create_log_scanner()?;
    log_scanner.subscribe_partition(partition_id, bucket_id, offset).await?;
    let records = log_scanner.poll(Duration::from_secs(10)).await?;
    println!("Records read: {}", records.count());
    log_scanner.unsubscribe_partition(partition_id, bucket_id).await?;
}
```

### Managing Partitions

```rust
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
println!("Matching partitions: {}", filtered.len());

// Drop a partition
admin.drop_partition(&table_path, &spec, true).await?;
```

## Partitioned Primary Key Tables

Partitioned KV tables combine partitioning with primary key operations. Partition columns must be part of the primary key.

### Creating a Partitioned Primary Key Table

```rust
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
    upsert_writer.upsert(&row)?;
}
upsert_writer.flush().await?;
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

For changes rather than the current row, use a [record-mode changelog scanner](./primary-key-tables.md#subscribing-to-the-changelog-cdc) with [partition subscriptions](#reading-from-partitioned-log-tables).
