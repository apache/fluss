---
sidebar_position: 5
---
# Primary Key Tables

Primary key tables (KV tables) support upsert, delete, and lookup operations.

## Creating a Primary Key Table

```rust
use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};

let table_descriptor = TableDescriptor::builder()
    .schema(
        Schema::builder()
            .column("id", DataTypes::int())
            .column("name", DataTypes::string())
            .column("age", DataTypes::bigint())
            .primary_key(vec!["id"])?
            .build()?,
    )
    .build()?;

let table_path = TablePath::new("fluss", "users");
admin.create_table(&table_path, &table_descriptor, true).await?;
```

## Upserting Records

```rust
use fluss::row::GenericRow;

let table = conn.get_table(&table_path).await?;
let table_upsert = table.new_upsert()?;
let upsert_writer = table_upsert.create_writer()?;

for (id, name, age) in [(1, "Alice", 25i64), (2, "Bob", 30), (3, "Charlie", 35)] {
    let mut row = GenericRow::new(3);
    row.set_field(0, id);
    row.set_field(1, name);
    row.set_field(2, age);
    upsert_writer.upsert(&row)?;
}
upsert_writer.flush().await?;
```

## Updating Records

Upsert with the same primary key to update an existing record.

```rust
let mut row = GenericRow::new(3);
row.set_field(0, 1);        // id (primary key)
row.set_field(1, "Alice");
row.set_field(2, 26i64);    // updated age

upsert_writer.upsert(&row)?;
upsert_writer.flush().await?;
```

## Deleting Records

```rust
// Only primary key field needs to be set
let mut row = GenericRow::new(3);
row.set_field(0, 2);  // id of record to delete

upsert_writer.delete(&row)?;
upsert_writer.flush().await?;
```

## Partial Updates

Update only specific columns while preserving others. Select the columns by
index as shown below, or replace the first line with
`let partial_upsert = table_upsert.partial_update_with_column_names(&["id", "age"])?;`.

```rust
let partial_upsert = table_upsert.partial_update(Some(vec![0, 2]))?;
let partial_writer = partial_upsert.create_writer()?;

let mut row = GenericRow::new(3);
row.set_field(0, 1);       // id (primary key, required)
row.set_field(2, 27i64);   // age (will be updated)
// name will remain unchanged

partial_writer.upsert(&row)?;
partial_writer.flush().await?;
```

## Using Auto-Increment Columns

Use a string key such as `uid` to look up a numeric ID assigned by the server.
In this separate table, `uid_int` is a non-key `BIGINT` column (`INT` also works).
Create a partial-update writer that omits `uid_int`. A full-row writer is rejected,
even if you intend to pass a null value.

```rust
use fluss::row::DataGetters;

let schema = Schema::builder()
    .column("uid", DataTypes::string())
    .column("region", DataTypes::string())
    .column("uid_int", DataTypes::bigint())
    .primary_key(vec!["uid"])?
    .enable_auto_increment("uid_int")?
    .build()?;
let path = TablePath::new("fluss", "user_ids");
let descriptor = TableDescriptor::builder().schema(schema).build()?;
admin.create_table(&path, &descriptor, false).await?;
let user_ids_table = conn.get_table(&path).await?;

let writer = user_ids_table.new_upsert()?
    .partial_update_with_column_names(&["uid", "region"])?
    .create_writer()?;
let mut row = GenericRow::new(3);
row.set_field(0, "alice");
row.set_field(1, "eu");
writer.upsert(&row)?.await?;

let mut key = GenericRow::new(1);
key.set_field(0, "alice");
let lookuper = user_ids_table.new_lookup()?.create_lookuper()?;
let result = lookuper.lookup(&key).await?;
if let Some(row) = result.get_single_row()? {
    println!("uid_int={}", row.get_long(2)?);
}
```

See the [complete example](https://github.com/apache/fluss/blob/main/fluss-rust/crates/examples/src/example_auto_increment_table.rs) for multiple keys.

## Looking Up Records

Look up the integer key `1` in the original `users` table.

```rust
let lookuper = table.new_lookup()?.create_lookuper()?;

let mut key = GenericRow::new(1);
key.set_field(0, 1);  // id to lookup

let result = lookuper.lookup(&key).await?;

if let Some(row) = result.get_single_row()? {
    println!(
        "Found: id={}, name={}, age={}",
        row.get_int(0)?,
        row.get_string(1)?,
        row.get_long(2)?
    );
} else {
    println!("Record not found");
}
```
## Looking Up Records as Arrow RecordBatch

Use `to_record_batch()` to get lookup results in Arrow format, for example when integrating with DataFusion.
```rust
let result = lookuper.lookup(&key).await?;
let batch = result.to_record_batch()?;
println!("Rows: {}", batch.num_rows());
```

## Subscribing to the Changelog (CDC)

Every primary key table maintains a changelog of its row-level changes. Read it
with a record-mode `LogScanner` — the same API used for [log tables](./log-tables.md) —
to stream CDC events. Each `ScanRecord` carries a `ChangeType`:

- `+I` — a new key was inserted
- `-U` / `+U` — the old and new images of an updated key
- `-D` — a key was deleted (the record carries the old row)

```rust
use fluss::client::EARLIEST_OFFSET;
use fluss::row::DataGetters as _;
use std::time::Duration;

let table = conn.get_table(&table_path).await?;
let log_scanner = table.new_scan().create_log_scanner()?;

// Subscribe to every bucket from the start of the changelog.
let num_buckets = table.get_table_info().get_num_buckets();
for bucket in 0..num_buckets {
    log_scanner.subscribe(bucket, EARLIEST_OFFSET).await?;
}

loop {
    let records = log_scanner.poll(Duration::from_secs(1)).await?;
    for record in records {
        let row = record.row();
        println!(
            "{} id={} name={}",
            record.change_type().short_string(), // +I / -U / +U / -D
            row.get_int(0)?,
            row.get_string(1)?,
        );
    }
}
```

With the default changelog mode (`'table.changelog.image' = 'FULL'`), updating a
key emits a `-U`/`+U` pair and deleting it emits `-D`; the `WAL` mode emits only
`+U` on update. To resume from a group’s saved position, see [Consumer Groups](./consumer-groups.md).

## Reading a KV Snapshot

For a primary key table with the `COMPACTED` KV format, enable the `kv-snapshot`
feature of `fluss-rs` and the [storage backend](../installation.md#feature-flags)
that holds the snapshot. This example reads one persisted snapshot of bucket 0 on
a non-partitioned table. It does not include changes made after the snapshot.

```rust
use fluss::metadata::TableBucket;

let latest = admin.get_latest_kv_snapshots(table.table_path(), None).await?;
let snapshot_id = latest.latest_snapshots.iter()
    .find(|s| s.bucket_id == 0)
    .and_then(|s| s.snapshot_id);
if let Some(id) = snapshot_id {
    let bucket = TableBucket::new(latest.table_id, 0);
    let mut reader = table.create_kv_snapshot_reader(bucket, id).await?;
    while let Some(batch) = reader.next_batch(1024).await? {
        println!("{} rows", batch.num_rows());
    }
    let next = reader.log_offset();
    reader.close();
    let scanner = table.new_scan().create_log_scanner()?;
    scanner.subscribe(0, next).await?;
    // Continue with the changelog polling loop above.
} else {
    println!("No persisted snapshot for bucket 0 yet");
}
```

Start the changelog at `log_offset()` itself: it already points past the snapshot.
The download lease protects the snapshot files, not the log. To combine a snapshot
and its log tail into a current view, see [UnionRead](./union-read.md).

## Prefix Lookup

To fetch all rows sharing a common primary-key prefix (by choosing a bucket key that's a strict prefix of the primary key), see [Prefix Lookup](./prefix-lookup.md).

## Limit Scan

To read up to `n` rows of a bucket's current state without supplying keys, use a batch scanner. The server returns the deduplicated current rows as Arrow batches, which is convenient for previews or DataFusion sources.

```rust
let bucket = TableBucket::new(table.get_table_info().table_id, 0);
let mut scanner = table.new_scan().limit(10)?.create_bucket_batch_scanner(bucket)?;

while let Some(batch) = scanner.next_batch().await? {
    println!("rows: {}", batch.batch().num_rows());
}
```

Limit applies per bucket; scan each bucket to cover a multi-bucket table.
