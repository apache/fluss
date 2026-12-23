---
sidebar_position: 5
---
# Primary Key Tables

Primary key tables (KV tables) support upsert, delete, and lookup operations.
The examples use [`Check`](./index.md) to stop on SDK errors.

## Creating a Primary Key Table

```cpp
auto schema = fluss::Schema::NewBuilder()
    .AddColumn("id", fluss::DataType::Int())
    .AddColumn("name", fluss::DataType::String())
    .AddColumn("age", fluss::DataType::BigInt())
    .SetPrimaryKeys({"id"})
    .Build();

auto descriptor = fluss::TableDescriptor::NewBuilder()
    .SetSchema(schema)
    .SetBucketCount(3)
    .Build();

fluss::TablePath table_path("fluss", "users");
Check(admin.CreateTable(table_path, descriptor, true));
```

## Upserting Records

```cpp
fluss::Table table;
Check(conn.GetTable(table_path, table));

fluss::UpsertWriter upsert_writer;
Check(table.NewUpsert().CreateWriter(upsert_writer));

// Fire-and-forget upserts
{
    auto row = table.NewRow();
    row.Set("id", 1);
    row.Set("name", "Alice");
    row.Set("age", static_cast<int64_t>(25));
    Check(upsert_writer.Upsert(row));
}
{
    auto row = table.NewRow();
    row.Set("id", 2);
    row.Set("name", "Bob");
    row.Set("age", static_cast<int64_t>(30));
    Check(upsert_writer.Upsert(row));
}
Check(upsert_writer.Flush());

// Per-record acknowledgment
{
    auto row = table.NewRow();
    row.Set("id", 3);
    row.Set("name", "Charlie");
    row.Set("age", static_cast<int64_t>(35));
    fluss::WriteResult wr;
    Check(upsert_writer.Upsert(row, wr));
    Check(wr.Wait());
}
```

## Updating Records

Upsert with the same primary key to update an existing record.

```cpp
{
    auto row = table.NewRow();
    row.Set("id", 1);
    row.Set("name", "Alice Updated");
    row.Set("age", static_cast<int64_t>(26));
    fluss::WriteResult wr;
    Check(upsert_writer.Upsert(row, wr));
    Check(wr.Wait());
}
```

## Deleting Records

```cpp
{
    auto pk_row = table.NewRow();
    pk_row.Set("id", 2);
    fluss::WriteResult wr;
    Check(upsert_writer.Delete(pk_row, wr));
    Check(wr.Wait());
}
```

## Partial Updates

Update only specific columns while preserving others.

```cpp
{
    // By column names
    fluss::UpsertWriter partial_writer;
    Check(table.NewUpsert().PartialUpdateByName({"id", "age"}).CreateWriter(partial_writer));

    auto row = table.NewRow();
    row.Set("id", 1);
    row.Set("age", static_cast<int64_t>(27));
    fluss::WriteResult wr;
    Check(partial_writer.Upsert(row, wr));
    Check(wr.Wait());

    // By column indices
    fluss::UpsertWriter partial_writer_idx;
    Check(table.NewUpsert().PartialUpdateByIndex({0, 2}).CreateWriter(partial_writer_idx));
}
```

## Using Auto-Increment Columns

Use a string key such as `uid` to look up a numeric ID assigned by the server.
In this separate table, `uid_int` is a non-key `BIGINT` column (`INT` also works).
Create a partial-update writer that omits `uid_int`. A full-row writer is rejected,
even if you intend to pass a null value.

```cpp
{
    auto schema = fluss::Schema::NewBuilder()
        .AddColumn("uid", fluss::DataType::String())
        .AddColumn("region", fluss::DataType::String())
        .AddColumn("uid_int", fluss::DataType::BigInt())
        .SetPrimaryKeys({"uid"})
        .SetAutoIncrementColumn("uid_int")
        .Build();
    fluss::TablePath path("fluss", "user_ids");
    auto descriptor = fluss::TableDescriptor::NewBuilder().SetSchema(schema).Build();
    Check(admin.CreateTable(path, descriptor, false));
    fluss::Table user_ids_table;
    Check(conn.GetTable(path, user_ids_table));

    fluss::UpsertWriter writer;
    Check(user_ids_table.NewUpsert().PartialUpdateByName({"uid", "region"}).CreateWriter(writer));
    auto row = user_ids_table.NewRow();
    row.Set("uid", std::string("alice"));
    row.Set("region", std::string("eu"));
    fluss::WriteResult pending;
    Check(writer.Upsert(row, pending));
    Check(pending.Wait());

    auto key = user_ids_table.NewRow();
    key.Set("uid", std::string("alice"));
    fluss::Lookuper lookuper;
    Check(user_ids_table.NewLookup().CreateLookuper(lookuper));
    fluss::LookupResult result;
    Check(lookuper.Lookup(key, result));
    if (result.Found()) {
        std::cout << "uid_int=" << result.GetInt64("uid_int") << std::endl;
    }
}
```

See the [complete example](https://github.com/apache/fluss/blob/main/fluss-rust/bindings/cpp/examples/auto_increment_example.cpp) for multiple keys.

## Looking Up Records

Look up the integer key `1` in the original `users` table.

```cpp
fluss::Lookuper lookuper;
Check(table.NewLookup().CreateLookuper(lookuper));

auto pk_row = table.NewRow();
pk_row.Set("id", 1);

fluss::LookupResult result;
Check(lookuper.Lookup(pk_row, result));

if (result.Found()) {
    std::cout << "Found: name=" << result.GetString(1)
              << ", age=" << result.GetInt64(2) << std::endl;
} else {
    std::cout << "Not found" << std::endl;
}
```

## Subscribing to the Changelog (CDC)

Every primary key table maintains a changelog of its row-level changes. Read it with a record-mode `LogScanner` — the same API used for [log tables](./log-tables.md) — to stream CDC events. Each `ScanRecord` carries a `change_type`: `+I` (insert), `-U` / `+U` (the old and new images of an update), and `-D` (delete, carrying the old row).

Use the [ChangeTypeShortString helper](../api-reference.md#changetype) to print the event type.

```cpp
fluss::LogScanner log_scanner;
Check(table.NewScan().CreateLogScanner(log_scanner));

// Subscribe to every bucket from the start of the changelog.
int32_t num_buckets = table.GetTableInfo().num_buckets;
for (int32_t bucket_id = 0; bucket_id < num_buckets; ++bucket_id) {
    Check(log_scanner.Subscribe(bucket_id, fluss::EARLIEST_OFFSET));
}

while (running) {
    fluss::ScanRecords records;
    Check(log_scanner.Poll(3000, records));
    for (auto rec : records) {
        std::cout << ChangeTypeShortString(rec.change_type) << " " << rec.row.GetInt32(0) << " "
                  << rec.row.GetString(1) << std::endl;
    }
}
Check(log_scanner.Close());
```

An empty poll does not mark the end of the changelog. Keep polling until the application
clears `running`. [`Check`](./index.md) stops on SDK errors.

With the default changelog mode (`'table.changelog.image' = 'FULL'`), updating a key emits a `-U`/`+U` pair and deleting it emits `-D`; the `WAL` mode emits only `+U` on update. To resume from a group's saved position, see [Consumer Groups](./consumer-groups.md).

## Limit Scan

To read up to `n` rows of a bucket's current state without supplying keys, use a batch scanner. The server returns the deduplicated current rows as Arrow batches, convenient for previews or analytics.

```cpp
int64_t table_id = table.GetTableInfo().table_id;
fluss::TableBucket bucket{table_id, 0};

fluss::BatchScanner scanner;
table.NewScan().Limit(10).CreateBucketBatchScanner(bucket, scanner);

fluss::ArrowRecordBatches batches;
scanner.CollectAllBatches(batches);
```

The limit applies per bucket; scan each bucket to cover a multi-bucket table.
