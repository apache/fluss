---
sidebar_position: 6
---
# Partitioned Tables

Partitioned tables distribute data across partitions based on column values. A write to a partition that doesn't exist creates it, unless `writer.dynamic-create-partition.enabled` is `false`, in which case the write fails with `ErrorCode.PARTITION_NOT_EXISTS`. The server still validates a created partition, e.g. its values and, from Fluss 1.0 on, whether it is within an auto-partitioned table's retention. With idempotence enabled, the default, a write already sent to a partition that was dropped meanwhile fails with `ErrorCode.PARTITION_NOT_EXISTS` instead of re-creating it; writing it again creates the partition.

:::warning
Before Fluss 1.0, the server also creates a partition outside an auto-partitioned table's retention. The write succeeds, but the partition and its rows are deleted at the next auto-partition check (`auto-partition.check.interval`, 10 minutes by default).
:::

:::note
Unlike the Java client, this client doesn't support [historical partition access](../../../table-design/data-distribution/partitioning.md#historical-partition-access) yet. With `table.datalake.historical-partition.enabled`, a write to an expired partition isn't routed to the table's `__historical__` partition, but handled as any other missing partition.
:::

## Creating and Managing Partitions

```python
import pyarrow as pa

schema = fluss.Schema(pa.schema([
    pa.field("id", pa.int32()),
    pa.field("region", pa.string()),
    pa.field("value", pa.int64()),
]))

table_path = fluss.TablePath("fluss", "partitioned_events")
await admin.create_table(
    table_path,
    fluss.TableDescriptor(schema, partition_keys=["region"], bucket_count=1),
    ignore_if_exists=True,
)

# Create partitions
await admin.create_partition(table_path, {"region": "US"}, ignore_if_exists=True)
await admin.create_partition(table_path, {"region": "EU"}, ignore_if_exists=True)

# List partitions
partition_infos = await admin.list_partition_infos(table_path)
```

## Writing

Same as non-partitioned tables - include partition column values in each row. A missing partition is created on write by default.

```python
table = await conn.get_table(table_path)
writer = table.new_append().create_writer()
writer.append({"id": 1, "region": "US", "value": 100})
writer.append({"id": 2, "region": "EU", "value": 200})
await writer.flush()
```

## Reading

A change to `bucket.num` affects new partitions. Use each partition's own bucket
count to read all of its buckets, including those created with an older setting.

```python
partition_infos = await admin.list_partition_infos(table_path)
scanner = await table.new_scan().create_record_batch_log_scanner()
starts = {
    (p.partition_id, bucket): fluss.EARLIEST_OFFSET
    for p in partition_infos
    for bucket in range(p.bucket_count)
}
if starts:
    scanner.subscribe_partition_buckets(starts)
    print(await scanner.to_pandas())
```

### Unsubscribing

The one-shot `to_pandas()` call above removes completed subscriptions. To stop
reading one partition bucket while keeping the others active, start a continuous
scan with the same `starts` mapping. This example unsubscribes one pair after the
first nonempty poll.

```python
if starts:
    scanner = await table.new_scan().create_record_batch_log_scanner()
    scanner.subscribe_partition_buckets(starts)
    partition_id, bucket_id = next(iter(starts))
    while True:
        batch = await scanner.poll_arrow(timeout_ms=5000)
        if batch.num_rows:
            print(batch)
            scanner.unsubscribe_partition(partition_id, bucket_id)
            break
```

Continue polling the same scanner for any remaining buckets. To subscribe to just
one pair on a fresh scanner, use
`scanner.subscribe_partition(partition_id, bucket_id, fluss.EARLIEST_OFFSET)`.

## Partitioned Primary Key Tables

Partition columns must be part of the primary key. A missing partition is created on upsert by default.

```python
schema = fluss.Schema(
    pa.schema([
        pa.field("user_id", pa.int32()),
        pa.field("region", pa.string()),
        pa.field("score", pa.int64()),
    ]),
    primary_keys=["user_id", "region"],
)

table_path = fluss.TablePath("fluss", "partitioned_users")
await admin.create_table(
    table_path,
    fluss.TableDescriptor(schema, partition_keys=["region"]),
    ignore_if_exists=True,
)

await admin.create_partition(table_path, {"region": "US"}, ignore_if_exists=True)

table = await conn.get_table(table_path)
writer = table.new_upsert().create_writer()
writer.upsert({"user_id": 1, "region": "US", "score": 1234})
await writer.flush()

# Lookup includes partition columns
lookuper = table.new_lookup().create_lookuper()
result = await lookuper.lookup({"user_id": 1, "region": "US"})
```
