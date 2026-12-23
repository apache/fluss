---
sidebar_position: 6.5
---
# Consumer Groups

A consumer group saves the next offset to read for each bucket. Use the same group ID
after a restart to resume a log table or a [primary key table's changelog](./primary-key-tables.md#subscribing-to-the-changelog-cdc).
Assign each bucket to one active reader yourself. Fluss does not rebalance buckets
between readers.

## Manual Offset Commits

Rust enables periodic commits by default. Turn them off when the application must
finish processing before it saves progress. Use the `table` from [Log Tables](./log-tables.md).

```rust
use fluss::client::ConsumerGroupOptions;

let mut group = ConsumerGroupOptions::new("orders-worker");
group.auto_commit_enabled = false;
let scanner = table.new_scan()
    .with_consumer_group(group)?
    .create_log_scanner()?;
scanner.subscribe_from_committed(0)?;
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
`Result<(), Box<dyn std::error::Error>>` from the standard library.

Run the same code again with `orders-worker`. On the first poll, a bucket with no saved
offset starts at the earliest retained record by default. After a successful commit
through offset 41, the next run starts at 42. If the process stops after processing
but before committing, those records can replay.

## Committing Partially Processed Records

If a poll returned offsets 40–49 and only 40 and 41 succeeded, **replace** the whole-poll
commit with an explicit next offset. Resume from 42 before processing later records:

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
let group = fluss::client::ConsumerGroupOptions::new("orders-worker");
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
let saved = admin.get_consumer_offsets("orders-worker", std::slice::from_ref(&bucket)).await?;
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
