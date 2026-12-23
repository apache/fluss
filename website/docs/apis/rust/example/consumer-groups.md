---
sidebar_position: 6.5
---
# Consumer Groups

A consumer group saves the next offset to read for each bucket. Use the same group ID
after a restart to resume a log table or a [primary key table's changelog](./primary-key-tables.md#subscribing-to-the-changelog-cdc).
Assign each bucket to one active reader yourself. Fluss does not rebalance buckets
between readers.

## Creating a Consumer Group Scanner

Use bucket 0 of the non-partitioned `table` from [Log Tables](./log-tables.md).
With a new group ID, the first poll starts at the earliest retained record by
default. If the group already has a saved offset for this bucket, it starts there.

Rust enables periodic commits by default. Turn them off when the application must
finish processing before it saves progress.

```rust
use fluss::client::ConsumerGroupOptions;

let mut group = ConsumerGroupOptions::new("events-reader");
group.auto_commit_enabled = false;
let scanner = table.new_scan()
    .with_consumer_group(group)?
    .create_log_scanner()?;
scanner.subscribe_from_committed(0)?;
```

<a id="manual-offset-commits"></a>

## Committing Offsets Manually

Commit only after `process_all` succeeds for the entire poll result. If the
application stops after processing but before committing, those records can replay.

```rust
while running() {
    let records = scanner.poll(std::time::Duration::from_secs(5)).await?;
    if records.is_empty() {
        continue;
    }
    process_all(&records)?;
    scanner.commit_sync().await?;
}
scanner.close().await?;
```

`running` and `process_all` are application functions. The enclosing function must handle
both scanner errors and `OffsetCommitError`, for example by returning
`std::result::Result<(), Box<dyn std::error::Error>>`.

## Resuming from Committed Offsets

Suppose the first scanner processed through offset 41 and successfully committed
**42**, the next offset to read. After restarting, open the same table and create
a new scanner with the same group ID. Subscribe to bucket 0 again without passing
`42` explicitly.

```rust
use fluss::metadata::TableBucket;

let mut group = fluss::client::ConsumerGroupOptions::new("events-reader");
group.auto_commit_enabled = false;
let resumed = table.new_scan().with_consumer_group(group)?.create_log_scanner()?;
resumed.subscribe_from_committed(0)?;

let bucket = TableBucket::new(table.get_table_info().table_id, 0);
loop {
    let records = resumed.poll(std::time::Duration::from_secs(5)).await?;
    if let Some(first) = records.records(&bucket).first() {
        println!("Resumed at offset {}", first.offset());
        process_all(&records)?;
        resumed.commit_sync().await?;
        break;
    }
}
resumed.close().await?;
```

If offset 42 is available, this prints `Resumed at offset 42`. If no new records
have arrived, the loop keeps polling. An empty poll does not reset the group.

<a id="committing-partially-processed-records"></a>

## Committing Partial Progress

If a poll returned offsets 40–49 and only 40 and 41 succeeded, replace the
processing and commit steps in the [manual loop](#committing-offsets-manually)
with your partial processing logic and the following explicit commit:

```rust
use fluss::client::OffsetAndMetadata;
use fluss::metadata::TableBucket;
use std::collections::HashMap;

let bucket = TableBucket::new(table.get_table_info().table_id, 0);
let offsets = HashMap::from([(bucket, OffsetAndMetadata::new(42))]);
scanner.commit_offsets_sync(offsets).await?;
scanner.subscribe(0, 42).await?;
```

For multiple buckets, track the next offset separately for each one. Committing an
offset changes the saved position, not the scanner's current position. The explicit
`subscribe` above makes this scanner reread the unfinished part.

## Automatic Offset Commits

If each poll result is fully processed before the next poll, keep the default group
settings and omit the per-poll `commit_sync`:

```rust
let group = fluss::client::ConsumerGroupOptions::new("events-reader");
let scanner = table.new_scan().with_consumer_group(group)?.create_log_scanner()?;
scanner.subscribe_from_committed(0)?;
while running() {
    let records = scanner.poll(std::time::Duration::from_secs(5)).await?;
    process_all(&records)?;
}
scanner.commit_sync().await?;
scanner.close().await?;
```

The first poll after the five-second interval queues a commit without waiting for
acknowledgment. The final explicit commit above confirms the last processed position.
See [Periodic commits](../api-reference.md#periodic-commits) for shutdown behavior.

## Checking Saved Offsets

Compare bucket 0's saved position with its latest log offset without moving the scanner:

```rust
use fluss::metadata::TableBucket;
use fluss::rpc::message::OffsetSpec;

let admin = conn.get_admin()?;
let bucket = TableBucket::new(table.get_table_info().table_id, 0);
let saved = admin.get_consumer_offsets("events-reader", std::slice::from_ref(&bucket)).await?;
let latest = admin.list_offsets(table.table_path(), &[0], OffsetSpec::Latest).await?;
match &saved[&bucket] {
    Some(value) => println!("next={}, latest={}", value.offset, latest[&0]),
    None => println!("No offset committed for bucket 0"),
}
```

If the saved offset is 42 and the latest offset is 50, the gap is eight offsets.
This measures committed progress, not records still being processed. The two
requests can observe different points in time. A saved offset of zero is valid.
To inspect the whole group, use [`list_consumer_group_offsets`](../api-reference.md#managing-saved-offsets).
