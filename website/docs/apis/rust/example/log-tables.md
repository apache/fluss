---
sidebar_position: 4
---
# Log Tables

Log tables are append-only tables without primary keys, suitable for event streaming.

## Creating a Log Table

```rust
use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};

let table_descriptor = TableDescriptor::builder()
    .schema(
        Schema::builder()
            .column("event_id", DataTypes::int())
            .column("event_type", DataTypes::string())
            .column("timestamp", DataTypes::bigint())
            .build()?,
    )
    .build()?;

let table_path = TablePath::new("fluss", "events");
admin.create_table(&table_path, &table_descriptor, true).await?;
```

## Writing to Log Tables

```rust
use fluss::row::GenericRow;

let table = conn.get_table(&table_path).await?;
let append_writer = table.new_append()?.create_writer()?;

let mut row = GenericRow::new(3);
row.set_field(0, 1);                    // event_id
row.set_field(1, "user_login");         // event_type
row.set_field(2, 1704067200000i64);     // timestamp

append_writer.append(&row)?;
append_writer.flush().await?;
```

Write operations use a **fire-and-forget** pattern for efficient batching. Each call queues the write and returns a `WriteResultFuture` immediately. Call `flush()` to wait until all queued writes complete. `flush()` doesn't return the error of a failed write, which goes only to that write's `WriteResultFuture`.

For per-record acknowledgment:

```rust
append_writer.append(&row)?.await?;
```

## Reading from Log Tables

Read bucket 0 from the beginning of the retained log:

```rust
use fluss::client::EARLIEST_OFFSET;
use fluss::row::DataGetters;
use std::time::Duration;

let table = conn.get_table(&table_path).await?;
let log_scanner = table.new_scan().create_log_scanner()?;

log_scanner.subscribe(0, EARLIEST_OFFSET).await?;

// Poll for records
let records = log_scanner.poll(Duration::from_secs(10)).await?;

// Per-bucket access
for (bucket, bucket_records) in records.records_by_buckets() {
    println!("Bucket {}: {} records", bucket.bucket_id(), bucket_records.len());
    for record in bucket_records {
        let row = record.row();
        println!(
            "  event_id={}, event_type={} @ offset={}",
            row.get_int(0)?,
            row.get_string(1)?,
            record.offset()
        );
    }
}

// Or flat iteration (consumes ScanRecords)
for record in records {
    let row = record.row();
    println!(
        "event_id={}, event_type={}, timestamp={} @ offset={}",
        row.get_int(0)?,
        row.get_string(1)?,
        row.get_long(2)?,
        record.offset()
    );
}
```

### Resuming from Committed Offsets

Instead of starting at `EARLIEST_OFFSET` on every run, subscribe with the same group
ID and bucket each time. Disable periodic commits to save the next offset only after
`process_all` succeeds.

Use `std::result::Result<(), Box<dyn std::error::Error>>` as the enclosing function's
return type. Unlike the [quickstart](./index.md), this example uses `?` with both
scanner errors and `OffsetCommitError` from `commit_sync()`. If adapting the
quickstart, end `main` with `conn.close(Duration::from_secs(5)).await?;` followed
by `Ok(())`.

```rust
let mut group = fluss::client::ConsumerGroupOptions::new("events-reader");
group.auto_commit_enabled = false;
let scanner = table.new_scan().with_consumer_group(group)?.create_log_scanner()?;
scanner.subscribe_from_committed(0)?;
loop {
    let records = scanner.poll(Duration::from_secs(5)).await?;
    if !records.is_empty() {
        process_all(&records)?;
        scanner.commit_sync().await?;
        break;
    }
}
scanner.close().await?;
```

This loop stops after one nonempty poll. On the first run, bucket 0 starts at the
earliest retained record. Run it again with `events-reader` to resume at the next
offset. The [restart example in Consumer Groups](./consumer-groups.md#resuming-from-committed-offsets)
creates a new scanner and prints the first offset it reads.

### Choosing a Start Position

Choose one of the following subscriptions before polling.

**Earliest or explicit offset:**

```rust
log_scanner.subscribe(0, EARLIEST_OFFSET).await?;
// Or start at a specific retained offset:
// log_scanner.subscribe(0, 42).await?;
```

**Subscribe from latest offset (only new records):**

To start reading only new records, first resolve the current latest offset via `list_offsets`, then subscribe at that offset:

```rust
use fluss::rpc::message::OffsetSpec;

let admin = conn.get_admin()?;
let offsets = admin.list_offsets(&table_path, &[0], OffsetSpec::Latest).await?;
let latest = offsets[&0];
log_scanner.subscribe(0, latest).await?;
```

**Subscribe to all buckets:**

```rust
let num_buckets = table.get_table_info().get_num_buckets();
for bucket_id in 0..num_buckets {
    log_scanner.subscribe(bucket_id, EARLIEST_OFFSET).await?;
}
```

**Subscribe to multiple buckets at once:**

```rust
use std::collections::HashMap;

let bucket_offsets: HashMap<_, _> = (0..table.get_table_info().get_num_buckets())
    .map(|bucket_id| (bucket_id, EARLIEST_OFFSET))
    .collect();
log_scanner.subscribe_buckets(&bucket_offsets).await?;
```

**Unsubscribe from a bucket:**

```rust
log_scanner.unsubscribe(0).await?;
```

For a partitioned table, use the [partition ID and bucket ID](./partitioned-tables.md#reading-from-partitioned-log-tables).

## Reading After a Schema Change

Suppose a log table with `id` and `name` gains a nullable `age` column. Open the
table after the change. By default, the scanner returns three columns, with nulls
for `age` in older rows. To inspect each batch with its original columns instead:

```rust
let table = conn.get_table(&table_path).await?;
let scanner = table.new_scan()
    .with_fixed_schema(false)
    .create_record_batch_log_scanner()?;
scanner.subscribe(0, EARLIEST_OFFSET).await?;
for batch in scanner.poll(Duration::from_secs(5)).await? {
    println!("schema={}, columns={}", batch.schema_id(), batch.batch().num_columns());
}
```

`schema_id()` always identifies the source log schema. A projection fixes the output
columns even when `with_fixed_schema(false)` is set. Limit scans on log tables require
a fixed schema.

## Reading a Bounded Range

For a backfill, supply one range per bucket. This example reads offsets 40 through
49 from bucket 0 of a non-partitioned table. Choose offsets within the retained log.

```rust
use fluss::client::BoundedLogReadRange;
use fluss::metadata::TableBucket;

let bucket = TableBucket::new(table.get_table_info().table_id, 0);
let range = BoundedLogReadRange {
    bucket: bucket.clone(),
    starting_offset: 40,
    stopping_offset: 50,
};
let mut reader = table.new_scan().create_bounded_log_reader(vec![range]).await?;
while let Some(batch) = reader.next_batch().await? {
    println!("{}..={}", batch.base_offset(), batch.last_offset());
}
```

For an Arrow log table, you can also resolve a time window to offsets per bucket.
These Unix timestamps in milliseconds select the first hour of 2024 UTC by commit
time, excluding the end. Start with a fresh scanner without subscriptions.

```rust
use fluss::client::RecordBatchLogReader;

let scanner = table.new_scan().create_record_batch_log_scanner()?;
let mut reader = RecordBatchLogReader::new_between_timestamps(
    scanner, &admin, &[bucket], 1_704_067_200_000, 1_704_070_800_000,
).await?;
loop {
    let result = reader.collect_all_batches_with_timeout(Duration::from_secs(5)).await?;
    for batch in result.batches {
        println!("{} rows", batch.num_records());
    }
    if result.complete {
        break;
    }
}
```

A timeout can return batches without finishing the range. Process those batches
and continue with the same reader. Use `next_batch()` for large ranges to avoid
collecting many batches in memory.

## Following a Log

To follow the 40–49 offset range without a gap, start at its exclusive stop,
50. A follow reader takes concrete next offsets and returns progress with the
batches. The application owns these offsets independently of consumer groups.

```rust
use fluss::client::FollowLogEvent;

let bucket = fluss::metadata::TableBucket::new(table.get_table_info().table_id, 0);
let mut reader = table.new_scan().create_follow_log_reader([(bucket, 50)].into())?;
while let Some(event) = reader.next_event().await? {
    match event {
        FollowLogEvent::Data { batches, next_offsets } => {
            apply_and_checkpoint(batches, next_offsets).await?;
        }
        FollowLogEvent::PartitionsDropped(positions) => retire_buckets(positions).await?,
        _ => return Err("Unexpected follow event".into()),
    }
}
```

`apply_and_checkpoint` must apply every batch before saving the supplied positions,
even when no rows were visible. For primary key changelogs, `batch.change_types()`
identifies each row's change. `retire_buckets` removes dropped partitions from
the checkpoint. A dropped partition may still have had unread data.

## Column Projection

```rust
// Project by column index
let scanner = table.new_scan().project(&[0, 2])?.create_log_scanner()?;

// Project by column name
let scanner = table.new_scan()
    .project_by_name(&["event_id", "timestamp"])?
    .create_log_scanner()?;
```

## Filter Pushdown

```rust
use fluss::predicate::col;

let scanner = table
    .new_scan()
    .filter(col("event_id").gt(100))?
    .create_log_scanner()?;
```

The server skips whole record batches whose statistics cannot match; batches
with any matching record are returned in full, so non-matching records can
still appear. Requires column statistics via the `table.statistics.columns`
table property; see [Filter Pushdown](./filter-pushdown.md).

## Limit Scan

For a bounded read of up to `n` rows from a single bucket, use a batch scanner
instead of subscribing. It issues one request; poll it with `next_batch` until
it returns `None`.

```rust
let bucket = fluss::metadata::TableBucket::new(table.get_table_info().table_id, 0);
let mut scanner = table.new_scan().limit(10)?.create_bucket_batch_scanner(bucket)?;

while let Some(batch) = scanner.next_batch().await? {
    println!("rows: {}", batch.batch().num_rows());
}
```

Limit applies per bucket; scan each bucket to cover a multi-bucket table.
