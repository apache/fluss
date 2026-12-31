---
sidebar_position: 5
---
# Primary Key Tables

Primary key tables support upsert, delete, and point lookup operations.

## Creating a Primary Key Table

Pass `primary_keys` to `fluss.Schema`:

```python
import pyarrow as pa

schema = fluss.Schema(
    pa.schema([
        pa.field("id", pa.int32()),
        pa.field("name", pa.string()),
        pa.field("age", pa.int64()),
    ]),
    primary_keys=["id"],
)
table_path = fluss.TablePath("fluss", "users")
await admin.create_table(table_path, fluss.TableDescriptor(schema, bucket_count=3), ignore_if_exists=True)
```

## Upsert, Delete, Lookup

```python
table = await conn.get_table(table_path)

# Upsert (fire-and-forget, flush at the end)
writer = table.new_upsert().create_writer()
writer.upsert({"id": 1, "name": "Alice", "age": 25})
writer.upsert({"id": 2, "name": "Bob", "age": 30})
await writer.flush()

# Per-record acknowledgment (for read-after-write)
handle = writer.upsert({"id": 3, "name": "Charlie", "age": 35})
await handle.wait()

# Delete by primary key
handle = writer.delete({"id": 2})
await handle.wait()

# Lookup
lookuper = table.new_lookup().create_lookuper()
result = await lookuper.lookup({"id": 1})
if result:
    print(f"Found: name={result['name']}, age={result['age']}")
```

## Partial Updates

Update specific columns while preserving others:

```python
partial_writer = table.new_upsert().partial_update_by_name(["id", "age"]).create_writer()
partial_writer.upsert({"id": 1, "age": 27})  # only updates age
await partial_writer.flush()
```

## Using Auto-Increment Columns

Use a string key such as `uid` to look up a numeric ID assigned by the server.
In this separate table, `uid_int` is a non-key `BIGINT` column (`INT` also works).
Create a partial-update writer that omits `uid_int`. A full-row writer is rejected,
even if you intend to pass a null value.

```python
schema = fluss.Schema(
    pa.schema([("uid", pa.string()), ("region", pa.string()), ("uid_int", pa.int64())]),
    primary_keys=["uid"],
    auto_increment_column="uid_int",
)
path = fluss.TablePath("fluss", "user_ids")
await admin.create_table(path, fluss.TableDescriptor(schema), ignore_if_exists=False)
table = await conn.get_table(path)

writer = table.new_upsert().partial_update_by_name(["uid", "region"]).create_writer()
await writer.upsert({"uid": "alice", "region": "eu"}).wait()

lookuper = table.new_lookup().create_lookuper()
row = await lookuper.lookup({"uid": "alice"})
if row is not None:
    print(row["uid_int"])
```

See the [complete example](https://github.com/apache/fluss/blob/main/fluss-rust/bindings/python/example/auto_increment_table.py) for multiple keys.

## Subscribing to the Changelog (CDC)

Every primary key table maintains a changelog of its row-level changes. Read it with a record-mode scanner — the same API used for [log tables](./log-tables.md) — to stream CDC events. Each `ScanRecord` carries a `change_type`: `+I` (insert), `-U` / `+U` (the old and new images of an update), and `-D` (delete, carrying the old row).

```python
table = await conn.get_table(table_path)
scanner = await table.new_scan().create_log_scanner()

# Subscribe to every bucket from the start of the changelog.
num_buckets = (await admin.get_table_info(table_path)).num_buckets
scanner.subscribe_buckets({i: fluss.EARLIEST_OFFSET for i in range(num_buckets)})

while True:
    records = await scanner.poll(3000)
    for record in records:
        print(record.change_type.short_string(), record.row)  # +I / -U / +U / -D
```

An empty poll is a timeout, not the end of the changelog. Keep polling for new changes.

With the default changelog mode (`'table.changelog.image' = 'FULL'`), updating a key emits a `-U`/`+U` pair and deleting it emits `-D`; the `WAL` mode emits only `+U` on update. To resume from a committed position instead of the start, `subscribe` at a specific offset.

## Limit Scan

To read up to `n` rows of a bucket's current state without supplying keys, use a batch scanner. The server returns the deduplicated current rows as Arrow batches — convenient for previews or DataFusion sources.

```python
bucket = fluss.TableBucket(table.get_table_info().table_id, 0)
scanner = table.new_scan().limit(10).create_bucket_batch_scanner(bucket)
arrow_table = await scanner.to_arrow()
```

Limit applies per bucket; scan each bucket to cover a multi-bucket table.
