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

C++ uses manual commits by default. [`Check`](./index.md) stops on an SDK error.

```cpp
fluss::ConsumerGroupOptions group{"events-reader"};
fluss::LogScanner scanner;
Check(table.NewScan().CreateLogScanner(group, scanner));
const fluss::TableBucket bucket{table.GetTableInfo().table_id, 0, std::nullopt};
Check(scanner.SubscribeFromCommitted({bucket}));
```

<a id="manual-offset-commits"></a>

## Committing Offsets Manually

Call `CommitSync()` only after `ProcessAll` succeeds for the entire poll result.
If the application stops after processing but before committing, those records
can replay.

```cpp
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

`running` is the application's run flag. `ProcessAll` throws on failure.
`ReportCommitFailure` is application code that inspects the commit result.

## Resuming from Committed Offsets

Suppose the first scanner processed through offset 41 and successfully committed
**42**, the next offset to read. After restarting, open the same table and create
a new scanner with the same group ID. Subscribe to bucket 0 again without passing
`42` explicitly.

```cpp
fluss::ConsumerGroupOptions resume_group{"events-reader"};
fluss::LogScanner resumed;
Check(table.NewScan().CreateLogScanner(resume_group, resumed));
const fluss::TableBucket resume_bucket{table.GetTableInfo().table_id, 0, std::nullopt};
Check(resumed.SubscribeFromCommitted({resume_bucket}));

for (;;) {
    fluss::ScanRecords records;
    Check(resumed.Poll(5000, records));
    if (records.Count() == 0) {
        continue;
    }
    std::cout << "Resumed at offset " << (*records.begin()).offset << std::endl;
    ProcessAll(records);
    auto committed = resumed.CommitSync();
    if (!committed.Ok()) {
        ReportCommitFailure(committed);
    }
    break;
}
Check(resumed.Close());
```

If offset 42 is available, this prints `Resumed at offset 42`. If no new records
have arrived, the loop keeps polling. An empty poll does not reset the group.

To choose a start position explicitly, replace `SubscribeFromCommitted` with
`resumed.Subscribe(0, 42)` to read bucket 0 starting at offset 42.
For a partitioned table, supply the partition ID as the third field of `TableBucket` instead
of `std::nullopt`. To start at an explicit offset on a single partitioned table, use
`resumed.SubscribePartitionBuckets(partition_id, bucket_id, start_offset)`.

<a id="committing-partially-processed-records"></a>

## Committing Partial Progress

Suppose the poll returned offsets 40–49 and you need to stop after processing 40 and 41.
Replace the processing and commit block in the [manual loop](#committing-offsets-manually) with the following.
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
auto committed = scanner.CommitSync({fluss::ConsumerOffset{bucket, next}});
if (!committed.Ok()) {
    ReportCommitFailure(committed);
}
break;
```

This example subscribes to one bucket. For multiple buckets, track the next offset
separately for each one. An explicit commit does not rewind the current scanner.
After a successful commit, restart with `SubscribeFromCommitted` to read from 42.

Check `committed.result` for request errors and `committed.buckets` for individual
outcomes before deciding whether to retry.
See [Consumer offset management](../api-reference.md#consumer-offset-management).

## Automatic Offset Commits

To commit periodically, replace the scanner creation line in the
[scanner setup](#creating-a-consumer-group-scanner) with the following and remove
the per-poll `CommitSync()` block:

```cpp
fluss::ConsumerOffsetOptions options;
options.auto_commit_enabled = true;
options.auto_commit_interval_ms = 1000;
Check(table.NewScan().CreateLogScanner(group, options, scanner));
```

Finish processing the entire result before polling again. The next poll after the
interval expires submits the current positions. To confirm the final positions on
shutdown, check the result of `CommitSync()` before `Close()`. Keep manual commits
if processing can finish out of order.

## Checking Saved Offsets

Use `admin` from the [quickstart](./index.md) and `bucket` from the scanner setup
to check the next offset without subscribing:

```cpp
std::vector<fluss::CommittedOffset> saved;
Check(admin.GetConsumerOffsets("events-reader", {bucket}, saved));
std::unordered_map<int32_t, int64_t> latest;
Check(admin.ListOffsets(table.GetTablePath(), {0}, fluss::OffsetSpec::Latest(), latest));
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
