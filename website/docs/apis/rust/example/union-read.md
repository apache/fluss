---
sidebar_position: 9
---
# UnionRead

Use `fluss-lake` to read a snapshot and the Fluss records written after it. For an
append-only table the result includes both sets of rows. For a primary key table
the reader applies changes to the snapshot and returns the current rows.

Use Rust 1.95 or later and the same source revision for both crates. Add the following
to the [Git dependencies](../installation.md#git-or-path-dependency) for Paimon and KV
snapshots. Omit `kv-snapshot` if no task reads a KV snapshot. Use the `iceberg` feature
for append-only tables tiered to Iceberg; it reads from
[REST catalogs and S3-compatible storage](https://github.com/apache/fluss/blob/main/fluss-rust/crates/fluss-lake/README.md#iceberg-backend).

```toml
fluss-lake = { git = "https://github.com/apache/fluss.git", branch = "main", features = ["paimon", "kv-snapshot"] }
futures = "0.3"
```

## Reading to a Fixed Boundary

Given a connection `conn` and `table_path`, capture the snapshot and per-bucket stop
offsets once. Reuse that context to read the same ranges. The context does not protect
files against deletion or extend log retention.

```rust
use fluss_lake::FlussLakeTable;
use futures::TryStreamExt;
use std::sync::Arc;

let lake_table = FlussLakeTable::new(Arc::new(conn), &table_path);
let context = lake_table.capture_read_context().await?;
let scan = lake_table.new_scan();
let plan = scan.plan_with_context(&context).await?;
let mut batches = scan.new_reader().read_splits(plan.splits())?;
while let Some(batch) = batches.try_next().await? {
    println!("{} rows", batch.num_rows());
}
```

## Following Changes

For a snapshot followed by continuous changes, use the streaming reader **instead**
of draining the bounded plan. Primary key streaming requires `table.changelog.image=FULL`.

```rust
let stream = lake_table.new_scan().new_stream();
let mut events = stream.start(&context).await?;
while let Some(event) = events.try_next().await? {
    handle_event(event).await?;
}
```

In `handle_event`, stage `Snapshot` batches by task. Save a `SnapshotTaskFinished`
token only with the corresponding completed rows. At `SnapshotFinished`, publish the
snapshot and its checkpoint together. For `Changes`, apply all batches and persist
the supplied next offsets, including progress with no matching rows.

Use the UnionRead checkpoint and original context for recovery. Consumer group
offsets alone cannot identify completed snapshot tasks. See the
[full event loop](https://github.com/apache/fluss/blob/main/fluss-rust/crates/fluss-lake/README.md#snapshot-followed-by-a-live-changelog)
for new buckets, dropped partitions and schema changes.
