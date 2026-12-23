---
sidebar_position: 9
---
# UnionRead

Use UnionRead to combine a lake or KV snapshot with the Fluss log up to a fixed
boundary. For a primary key table this produces the current rows, including updates
and deletes after the snapshot. [Build the SDK](../installation.md) with UnionRead
enabled (the default).

## Reading to a Fixed Boundary

Open the target `table` with the `Check` helper from the [quickstart](./index.md). Capture the
boundary once to keep the same snapshot and stopping offsets across attempts.
`ProcessBatch` is application code that consumes one Arrow batch.

```cpp
std::vector<uint8_t> context;
Check(table.CaptureUnionReadContext(context));
fluss::UnionReadReader reader;
Check(table.NewScan().CreateBoundedUnionReader(context, reader));

fluss::UnionReadEvent event;
for (;;) {
    Check(reader.Next(1000, event));
    if (event.kind == fluss::UnionReadKind::TimedOut) {
        continue;
    }
    if (event.kind == fluss::UnionReadKind::Finished) {
        break;
    }
    if (event.kind == fluss::UnionReadKind::Snapshot) {
        ProcessBatch(event.snapshot);
    }
}
```

On error, discard partial output before retrying. A timeout alone does not restart
the read.

## Following Changes

To keep reading after the initial snapshot, use a streaming reader **instead** of
the bounded reader. For primary key tables, set `table.changelog.image=FULL` and
include the primary key columns in any projection.

```cpp
fluss::UnionReadReader reader;
Check(table.NewScan().CreateStreamingUnionReader(context, reader));
fluss::UnionReadEvent event;
for (;;) {
    Check(reader.Next(1000, event));
    if (event.kind == fluss::UnionReadKind::TimedOut) {
        continue;
    }
    if (event.kind == fluss::UnionReadKind::Finished) {
        break;
    }
    HandleEvent(event);
}
```

In `HandleEvent`, stage snapshot rows by `task_token`. Save each completed task token
with its rows. At `SnapshotFinished`, publish the staged rows and checkpoint together.
For `Changes`, apply all batches and merge `next_offsets` into the checkpoint even
if the filter matched no rows.

Recover with the original context and the [UnionRead resume methods](../api-reference.md#bounded-and-streaming-unionread),
not consumer group offsets. The [complete event loop](https://github.com/apache/fluss/blob/main/fluss-rust/bindings/cpp/README.md#bounded-and-streaming-unionread)
also handles schema changes, new buckets and dropped partitions.
