---
sidebar_position: 6
---
# Partitioned Tables

Partitioned tables distribute data across partitions based on column values. For ordinary missing partitions (outside historical partition routing), a write creates the partition unless `writer.dynamic-create-partition.enabled` is `false`, in which case it fails with `ErrorCode.PARTITION_NOT_EXISTS`. The server still validates a created partition, e.g. its values and, from Fluss 1.0 on, whether it is within an auto-partitioned table's retention. With idempotence enabled, the default, a write already sent to an ordinary partition that was dropped meanwhile fails with `ErrorCode.PARTITION_NOT_EXISTS` instead of re-creating it; writing it again creates the partition (if the prior request's server outcome was unknown, re-submitting may duplicate it).

:::warning
Before Fluss 1.0, the server also creates a partition outside an auto-partitioned table's retention. The write succeeds, but the partition and its rows are deleted at the next auto-partition check (`auto-partition.check.interval`, 10 minutes by default).
:::

:::note
- **Routing:** For auto-partitioned Paimon tables with a single partition key and `table.datalake.historical-partition.enabled` set to `true`, writes to partitions that still exist on the server continue targeting the original partition, while writes to confirmed retired/expired partitions (matching the table's configured time format) route to `__historical__` even when `writer.dynamic-create-partition.enabled` is `false`.
- **Failure, retry & restoration:** When metadata confirms that an expired partition is missing, the writer fails queued batches that already have a sequence for that partition. If a request to that partition is still in flight, the remaining queued writes also fail with `ErrorCode.PARTITION_NOT_EXISTS`; otherwise they route to `__historical__`. An outstanding request can still succeed, and retrying a write with an unknown outcome can produce duplicates. Once the client observes the recreated original partition in its metadata and all outstanding historical batches for that partition finish, new writes switch back to the original partition.
- **Version & lookup scope:** When the negotiated `PRODUCE_LOG` version is below 1 or `PUT_KV` is below 3, the client fails historical writes with `ErrorCode.UNSUPPORTED_VERSION`. [Historical partition lookups](../../../table-design/data-distribution/partitioning.md#historical-partition-access) are not yet supported in the Python client.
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

For an eligible auto-partitioned Paimon table with a single DAY partition key (`dt` in `yyyyMMdd` format), finite retention, and `table.datalake.historical-partition.enabled = true` (see [Paimon historical partition access setup](../../../streaming-lakehouse/datalake-formats/paimon.md#historical-partition-access-setup)), await each write result to observe errors such as `ErrorCode.PARTITION_NOT_EXISTS` or `ErrorCode.UNSUPPORTED_VERSION`:

```python
hist_schema = fluss.Schema(pa.schema([
    pa.field("id", pa.int32()),
    pa.field("dt", pa.string()),
]))
hist_table_path = fluss.TablePath("fluss", "historical_events")
await admin.create_table(
    hist_table_path,
    fluss.TableDescriptor(
        hist_schema,
        partition_keys=["dt"],
        bucket_count=1,
        properties={
            "table.datalake.enabled": "true",
            "table.datalake.format": "paimon",
            "table.datalake.historical-partition.enabled": "true",
            "table.auto-partition.enabled": "true",
            "table.auto-partition.time-unit": "DAY",
            "table.auto-partition.num-retention": "7",
        },
    ),
    ignore_if_exists=True,
)

hist_table = await conn.get_table(hist_table_path)
hist_writer = hist_table.new_append().create_writer()
await hist_writer.append({"id": 1, "dt": "20200101"}).wait()
```

## Reading

Use `subscribe_partition()` or `subscribe_partition_buckets()` instead of `subscribe()`:

```python
scanner = await table.new_scan().create_record_batch_log_scanner()

# Subscribe to individual partitions
for p in partition_infos:
    scanner.subscribe_partition(partition_id=p.partition_id, bucket_id=0, start_offset=fluss.EARLIEST_OFFSET)

# Or batch-subscribe
scanner.subscribe_partition_buckets({
    (p.partition_id, 0): fluss.EARLIEST_OFFSET for p in partition_infos
})

print(await scanner.to_pandas())
```

### Unsubscribing

To stop consuming from a specific partition bucket, use `unsubscribe_partition()`:

```python
scanner.unsubscribe_partition(partition_id=partition_infos[0].partition_id, bucket_id=0)
```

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
await writer.upsert({"user_id": 1, "region": "US", "score": 1234}).wait()

# Lookup includes partition columns
lookuper = table.new_lookup().create_lookuper()
result = await lookuper.lookup({"user_id": 1, "region": "US"})
```
