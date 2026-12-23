---
sidebar_position: 4
---
# Log Tables

Log tables are append-only tables without primary keys, suitable for event streaming.

## Creating a Log Table

```python
import pyarrow as pa

schema = fluss.Schema(pa.schema([
    pa.field("id", pa.int32()),
    pa.field("name", pa.string()),
    pa.field("score", pa.float32()),
]))

table_path = fluss.TablePath("fluss", "events")
await admin.create_table(table_path, fluss.TableDescriptor(schema), ignore_if_exists=True)
```

## Writing

Rows can be appended as dicts, lists, or tuples. For bulk writes, use `write_arrow()`, `write_arrow_batch()`, or `write_pandas()`.

Write methods like `append()` and `write_arrow_batch()` return a `WriteResultHandle`. You can ignore it for fire-and-forget semantics (flush at the end), or `await handle.wait()` to block until the server acknowledges that specific write. `flush()` doesn't raise the error of a failed write, so only the handle tells you that a write failed. `write_arrow()` and `write_pandas()` return no handles.

```python
table = await conn.get_table(table_path)
writer = table.new_append().create_writer()

# Fire-and-forget: queue writes, flush at the end
writer.append({"id": 1, "name": "Alice", "score": 95.5})
writer.append([2, "Bob", 87.0])
await writer.flush()

# Per-record acknowledgment
handle = writer.append({"id": 3, "name": "Charlie", "score": 91.0})
await handle.wait()
```

### Bulk Writes

Use `table.arrow_schema` so Arrow preserves the table's `INT` and `FLOAT` column
types. Each call below appends different rows.

```python
import pandas as pd

pa_table = pa.Table.from_pydict(
    {"id": [4, 5], "name": ["Diana", "Evan"], "score": [93.5, 88.0]},
    schema=table.arrow_schema,
)
writer.write_arrow(pa_table)

record_batch = pa.RecordBatch.from_pydict(
    {"id": [6, 7], "name": ["Fiona", "George"], "score": [92.0, 89.5]},
    schema=table.arrow_schema,
)
await writer.write_arrow_batch(record_batch).wait()

df = pd.DataFrame({"id": [8, 9], "name": ["Hana", "Ivan"], "score": [96.0, 90.5]})
writer.write_pandas(df)
await writer.flush()
```

## Reading

There are two scanner types:
- **Batch scanner** (`create_record_batch_log_scanner()`): returns Arrow Tables or DataFrames, best for analytics
- **Record scanner** (`create_log_scanner()`): returns individual records with metadata (offset, timestamp, change type), best for streaming

And two reading modes:
- **`to_arrow()` / `to_pandas()`**: reads all data from subscribed buckets up to the current latest offset, then returns. Best for one-shot batch reads.
- **`poll_arrow()` / `poll()` / `poll_record_batch()`**: returns whatever data is available within the timeout, then returns. Call in a loop for continuous streaming.

### Batch Read (One-Shot)

```python
num_buckets = (await admin.get_table_info(table_path)).num_buckets

scanner = await table.new_scan().create_record_batch_log_scanner()
scanner.subscribe_buckets({i: fluss.EARLIEST_OFFSET for i in range(num_buckets)})

# Reads everything up to current latest offset, then returns
arrow_table = await scanner.to_arrow()
df = arrow_table.to_pandas()
```

If you only need a DataFrame, use `await scanner.to_pandas()` instead of
`await scanner.to_arrow()`. Both calls unsubscribe each bucket as it finishes.
Calling `await scanner.to_pandas()` after `await scanner.to_arrow()` on the same
scanner raises `No buckets subscribed` unless you subscribe again. To convert
the rows you already read, use `arrow_table.to_pandas()` as shown above.

### Continuous Polling

Choose one of the following loops. An empty poll means no rows arrived within the
timeout. Keep polling for later data.

```python
# Batch scanner: poll bucket 0 as Arrow tables.
scanner = await table.new_scan().create_record_batch_log_scanner()
scanner.subscribe(bucket_id=0, start_offset=fluss.EARLIEST_OFFSET)

while True:
    result = await scanner.poll_arrow(timeout_ms=5000)
    if result.num_rows > 0:
        print(result.to_pandas())
```

For offsets and change types, use a record scanner:

```python
num_buckets = table.get_table_info().num_buckets
scanner = await table.new_scan().create_log_scanner()
scanner.subscribe_buckets({i: fluss.EARLIEST_OFFSET for i in range(num_buckets)})

while True:
    scan_records = await scanner.poll(timeout_ms=5000)

    for bucket, records in scan_records.items():
        for record in records:
            print(bucket.bucket_id, record.offset, record.change_type.short_string(), record.row)
```

If you do not need the bucket ID, iterate directly over `scan_records`.

### Saving Progress per Bucket

Use `poll_record_batch()` when you need both Arrow data and the source offsets.
The application supplies three functions: `process_batch` handles the rows, `load_offset` returns `None` for
a new bucket, and `save_offset` persists the next offset for this table and bucket.

```python
scanner = await table.new_scan().with_fixed_schema(True).create_record_batch_log_scanner()
table_id = table.get_table_info().table_id
saved = await load_offset(table_id, 0)
scanner.subscribe(0, fluss.EARLIEST_OFFSET if saved is None else saved)

while True:
    for item in await scanner.poll_record_batch(timeout_ms=5000):
        print(item.bucket.bucket_id, item.base_offset, item.last_offset, item.schema_id)
        await process_batch(item.batch)
        await save_offset(item.bucket.table_id, item.bucket.bucket_id, item.last_offset + 1)
```

If `process_batch` fails, stop and resume from the saved offset. A failure between
processing and saving can replay a batch. For partitioned tables, include the partition
ID in the key as well.

### Reading One Arrow Batch at a Time

To read up to the latest offsets captured at reader creation without loading the
whole result into memory, use `to_arrow_batch_reader()`. Both creating and iterating
the reader block, so move both operations off the asyncio event loop:

```python
import asyncio

def read_batches(scanner):
    with scanner.to_arrow_batch_reader() as reader:
        for batch in reader:
            print(batch.num_rows)

scanner = await table.new_scan().with_fixed_schema(True).create_record_batch_log_scanner()
scanner.subscribe(0, fluss.EARLIEST_OFFSET)
await asyncio.to_thread(read_batches, scanner)
```

Do not poll or change subscriptions on this scanner while the reader is active.

### Unsubscribing

During [continuous polling](#continuous-polling), call `unsubscribe()` on the active
scanner to stop reading a bucket:

```python
scanner.unsubscribe(bucket_id=0)
```

### Subscribe from Latest Offset

To only consume new records (skip existing data), first resolve the current latest offset via `list_offsets`, then subscribe at that offset:

```python
admin = conn.get_admin()
offsets = await admin.list_offsets(table_path, [0], fluss.OffsetSpec.latest())
latest = offsets[0]

scanner = await table.new_scan().create_record_batch_log_scanner()
scanner.subscribe(bucket_id=0, start_offset=latest)
```

## Reading After a Schema Change

Suppose a log table gains a nullable `age` column after records with `id` and `name`
have been written. With no projection, `poll_record_batch()` can return older batches
with two columns and newer ones with three. To always read three columns, open the
table after the change and enable a fixed schema:

```python
table = await conn.get_table(table_path)
scanner = await table.new_scan().with_fixed_schema(True).create_record_batch_log_scanner()
scanner.subscribe(0, fluss.EARLIEST_OFFSET)
for item in await scanner.poll_record_batch(timeout_ms=5000):
    print(item.schema_id, item.batch.schema.names)
```

Older rows have a null `age`. The source `schema_id` stays unchanged. Projecting
columns also fixes the output schema, even with `with_fixed_schema(False)`.

## Column Projection

```python
scanner = await table.new_scan().project([0, 2]).create_record_batch_log_scanner()
# or by name
scanner = await table.new_scan().project_by_name(["id", "score"]).create_record_batch_log_scanner()
```

## Filter Pushdown

A filter is pushed to the server, which uses each batch's statistics to skip
batches that cannot match. Enable statistics on the table first:

```python
descriptor = fluss.TableDescriptor(
    schema,
    properties={"table.statistics.columns": "*"},
)
```

Then build a predicate with `fluss.col(...)` and pass it to the scan:

```python
from fluss import col

predicate = (col("id") >= 200) & col("name").starts_with("high")
scanner = await table.new_scan().filter(predicate).create_log_scanner()
scanner.subscribe_buckets({0: fluss.EARLIEST_OFFSET})

records = await scanner.poll(1000)
# Pruning is batch-granular, so a kept batch can still contain rows that do
# not match. Re-apply the predicate on the rows you receive.
matching = [
    r.row for r in records
    if r.row["id"] is not None and r.row["id"] >= 200
    and r.row["name"] is not None and r.row["name"].startswith("high")
]
```

Filters work with projection, including on a column that is not projected:

```python
scanner = await (
    table.new_scan()
    .project_by_name(["name"])
    .filter(col("id") >= 200)
    .create_log_scanner()
)
```

Null counts drive `is_null()` and `is_not_null()` (a comparison against `None`
is rejected), and `decimal.Decimal`,
`datetime.date`, `datetime.time` and `datetime.datetime` filter their matching
column types. See the [`col` reference](../api-reference.md#col) for the full
literal mapping.

## Limit Scan

For a bounded read of up to `n` rows from a single bucket, use a batch scanner instead of subscribing. It issues one request; poll it with `next_batch()` until it returns `None`.

```python
bucket = fluss.TableBucket(table.get_table_info().table_id, 0)
scanner = table.new_scan().limit(10).create_bucket_batch_scanner(bucket)

while (batch := await scanner.next_batch()) is not None:
    print(f"rows: {batch.batch.num_rows}")
```

`to_arrow()`, `to_pandas()`, and `collect_all_batches()` drain the scan in one call instead. Limit applies per bucket; scan each bucket to cover a multi-bucket table.
