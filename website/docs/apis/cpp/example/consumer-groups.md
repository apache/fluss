---
sidebar_position: 6.5
---
# Consumer Groups

A consumer group saves the next offset to read for each bucket. Use the same group ID
after a restart to resume a log table or a [primary key table's changelog](./primary-key-tables.md#subscribing-to-the-changelog-cdc).
Assign each bucket to one active reader yourself. Fluss does not rebalance buckets
between readers.

Here `orders` is an open, non-partitioned `fluss::Table`. The reader owns bucket 0. Its first poll starts at the group's committed
offset, or at the earliest available offset if the group has never committed for this bucket.

## Manual Offset Commits

C++ uses manual commits by default. Process the entire poll result before calling
`CommitSync()` to save the next offset.

```cpp
fluss::ConsumerGroupOptions group{"orders-worker"};
fluss::LogScanner scanner;
Check(orders.NewScan().CreateLogScanner(group, scanner));
const fluss::TableBucket orders_0{orders.GetTableInfo().table_id, 0, std::nullopt};
Check(scanner.SubscribeFromCommitted({orders_0}));

while (running) {
    fluss::ScanRecords records;
    Check(scanner.Poll(5000, records));
    if (records.IsEmpty()) {
        continue;
    }

    ProcessAll(records);
    auto committed = scanner.CommitSync();
    if (!committed.Ok()) {
        ReportCommitFailure(committed);
        break;
    }
}
Check(scanner.Close());
```

`running` is the application's run flag. [`Check`](./index.md) stops on an SDK error.
`ProcessAll` must finish processing every record or throw before the commit.
After a successful commit, a new scanner using the same group and bucket resumes
at the **next** offset.

To choose a start position explicitly, replace `SubscribeFromCommitted` with
`scanner.Subscribe(0, 42)` to read bucket 0 starting at offset 42.
For a partitioned table, supply the partition ID as the third field of `TableBucket` instead
of `std::nullopt`. To start at an explicit offset on a single partitioned table, use
`scanner.SubscribePartitionBuckets(partition_id, bucket_id, start_offset)`.

## Committing Partially Processed Records

Suppose the poll returned offsets 40–49 and you need to stop after processing 40 and 41.
Replace the processing and commit block inside the loop with the following.
`Process` is an application function that throws on failure.

```cpp
int64_t next_offset = 0;
size_t processed = 0;
for (const auto& record : records) {
    Process(record);
    next_offset = record.offset + 1;
    if (++processed == 2) {
        break;
    }
}
const fluss::OffsetAndMetadata next{next_offset, std::nullopt};
auto committed = scanner.CommitSync({fluss::ConsumerOffset{orders_0, next}});
if (!committed.Ok()) {
    ReportCommitFailure(committed);
}
break;
```

This example subscribes to one bucket. For multiple buckets, track the next offset
separately for each one. An explicit commit does not rewind the current scanner.
After a successful commit, restart with `SubscribeFromCommitted` to read from 42.

`ReportCommitFailure` is application code. Check `committed.result` for request errors
and `committed.buckets` for individual outcomes before deciding whether to retry.
See [Consumer offset management](../api-reference.md#consumer-offset-management).

## Automatic Offset Commits

To commit periodically, replace the scanner creation line in the
[manual commit example](#manual-offset-commits) with the following and remove
the per-poll `CommitSync()` block:

```cpp
fluss::ConsumerOffsetOptions options;
options.auto_commit_enabled = true;
options.auto_commit_interval_ms = 1000;
Check(orders.NewScan().CreateLogScanner(group, options, scanner));
```

Finish processing the entire result before polling again. The next poll after the
interval expires submits the current positions. To confirm the final positions on
shutdown, check the result of `CommitSync()` before `Close()`. Keep manual commits
if processing can finish out of order.

## Checking Saved Offsets

Use `admin` from the [quickstart](./index.md) and `orders_0` from the manual example
to check the next offset without subscribing:

```cpp
std::vector<fluss::CommittedOffset> saved;
Check(admin.GetConsumerOffsets("orders-worker", {orders_0}, saved));
std::unordered_map<int32_t, int64_t> latest;
Check(admin.ListOffsets(orders.GetTablePath(), {0}, fluss::OffsetSpec::Latest(), latest));
const auto& value = saved.at(0).value;
if (value) {
    std::cout << "next=" << value->offset << ", latest=" << latest.at(0) << std::endl;
} else {
    std::cout << "No offset committed for bucket 0" << std::endl;
}
```

If the saved offset is 42 and the latest offset is 50, the gap is eight offsets.
The two requests can observe different points in time. A missing offset differs
from zero. Use `ListConsumerGroupOffsets` to inspect all visible offsets for the group.
