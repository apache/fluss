---
sidebar_position: 1
---
# Example

After [installing pyfluss](../installation.md), run this script against a local cluster.
It creates a log table in the `fluss` database, prints the two rows as a DataFrame and
drops the table. If the name is already in use, creation fails before cleanup begins.

```python
import asyncio
import pyarrow as pa
import fluss

async def main():
    config = fluss.Config({"bootstrap.servers": "127.0.0.1:9123"})
    async with await fluss.FlussConnection.create(config) as conn:
        await write_and_read(conn)

async def write_and_read(conn):
    admin = conn.get_admin()

    # Create a log table
    schema = fluss.Schema(pa.schema([
        pa.field("id", pa.int32()),
        pa.field("name", pa.string()),
        pa.field("score", pa.float32()),
    ]))
    table_path = fluss.TablePath("fluss", "quick_start")
    await admin.create_table(table_path, fluss.TableDescriptor(schema), ignore_if_exists=False)
    try:
        table = await conn.get_table(table_path)
        writer = table.new_append().create_writer()
        first = writer.append({"id": 1, "name": "Alice", "score": 95.5})
        second = writer.append({"id": 2, "name": "Bob", "score": 87.0})
        await writer.flush()
        await asyncio.gather(first.wait(), second.wait())

        num_buckets = (await admin.get_table_info(table_path)).num_buckets
        scanner = await table.new_scan().create_record_batch_log_scanner()
        scanner.subscribe_buckets({i: fluss.EARLIEST_OFFSET for i in range(num_buckets)})
        print(await scanner.to_pandas())
    finally:
        await admin.drop_table(table_path)

asyncio.run(main())
```

`flush()` drains pending writes. Check each handle with `wait()` to catch individual
write failures. For continuous reads instead of a single DataFrame, see
[Log Tables](./log-tables.md#reading).
