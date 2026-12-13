---
sidebar_position: 6
---
# Partitioned Tables

Partitioned tables distribute data across partitions based on partition column values, enabling efficient data organization and querying. Both log tables and primary key tables support partitioning.

## Partitioned Log Tables

### Creating a Partitioned Log Table

```cpp
auto schema = fluss::Schema::NewBuilder()
    .AddColumn("event_id", fluss::DataType::Int())
    .AddColumn("event_type", fluss::DataType::String())
    .AddColumn("dt", fluss::DataType::String())
    .AddColumn("region", fluss::DataType::String())
    .Build();

auto descriptor = fluss::TableDescriptor::NewBuilder()
    .SetSchema(schema)
    .SetPartitionKeys({"dt", "region"})
    .SetBucketCount(3)
    .Build();

fluss::TablePath table_path("fluss", "partitioned_events");
admin.CreateTable(table_path, descriptor, true);
```

### Writing to Partitioned Log Tables

Include partition column values in each row, the client routes records to the correct partition automatically. For ordinary missing partitions (outside historical partition routing), a write creates the partition unless `writer_dynamic_create_partition_enabled` is `false`, in which case it fails with `PARTITION_NOT_EXISTS`. The server still validates a created partition, e.g. its values and, from Fluss 1.0 on, whether it is within an auto-partitioned table's retention. With idempotence enabled, the default, a write already sent to an ordinary partition that was dropped meanwhile fails with `PARTITION_NOT_EXISTS` instead of re-creating it; writing it again creates the partition (if the prior request's server outcome was unknown, re-submitting may duplicate it).

:::warning
Before Fluss 1.0, the server also creates a partition outside an auto-partitioned table's retention. The write succeeds, but the partition and its rows are deleted at the next auto-partition check (`auto-partition.check.interval`, 10 minutes by default).
:::

:::note
- **Routing:** For auto-partitioned Paimon tables with a single partition key and `table.datalake.historical-partition.enabled` set to `true`, writes to partitions that still exist on the server continue targeting the original partition, while writes to confirmed retired/expired partitions (matching the table's configured time format) route to `__historical__` even when `writer_dynamic_create_partition_enabled` is `false`.
- **Failure, retry & restoration:** When metadata confirms that an expired partition is missing, the writer fails queued batches that already have a sequence for that partition. If a request to that partition is still in flight, the remaining queued writes also fail with `PARTITION_NOT_EXISTS`; otherwise they route to `__historical__`. An outstanding request can still succeed, and retrying a write with an unknown outcome can produce duplicates. Once the client observes the recreated original partition in its metadata and all outstanding historical batches for that partition finish, new writes switch back to the original partition.
- **Version & lookup scope:** When the negotiated `PRODUCE_LOG` version is below 1 or `PUT_KV` is below 3, the client fails historical writes with `UNSUPPORTED_VERSION`. [Historical partition lookups](../../../table-design/data-distribution/partitioning.md#historical-partition-access) are not yet supported in the C++ client.
:::

```cpp
fluss::Table table;
conn.GetTable(table_path, table);

fluss::AppendWriter writer;
table.NewAppend().CreateWriter(writer);

fluss::GenericRow row;
row.SetInt32(0, 1);
row.SetString(1, "user_login");
row.SetString(2, "2024-01-15");
row.SetString(3, "US");
fluss::WriteResult wr;
auto res = writer.Append(row, wr);
if (res.Ok()) {
    res = wr.Wait();
}
```

For an eligible auto-partitioned Paimon table with a single DAY partition key (`dt` in `yyyyMMdd` format), finite retention, and `table.datalake.historical-partition.enabled = true` (see [Paimon historical partition access setup](../../../streaming-lakehouse/datalake-formats/paimon.md#historical-partition-access-setup)), open a writer for that table and check the final status from `WriteResult::Wait()` to observe errors such as `PARTITION_NOT_EXISTS` or `UNSUPPORTED_VERSION`:

```cpp
auto hist_schema = fluss::Schema::NewBuilder()
    .AddColumn("id", fluss::DataType::Int())
    .AddColumn("dt", fluss::DataType::String())
    .Build();
auto hist_descriptor = fluss::TableDescriptor::NewBuilder()
    .SetSchema(hist_schema)
    .SetPartitionKeys({"dt"})
    .SetBucketCount(1)
    .SetProperty("table.datalake.enabled", "true")
    .SetProperty("table.datalake.format", "paimon")
    .SetProperty("table.datalake.historical-partition.enabled", "true")
    .SetProperty("table.auto-partition.enabled", "true")
    .SetProperty("table.auto-partition.time-unit", "DAY")
    .SetProperty("table.auto-partition.num-retention", "7")
    .Build();
fluss::TablePath hist_table_path("fluss", "historical_events");
auto hist_res = admin.CreateTable(hist_table_path, hist_descriptor, true);
fluss::Table hist_table;
if (hist_res.Ok()) {
    hist_res = conn.GetTable(hist_table_path, hist_table);
}
fluss::AppendWriter hist_writer;
if (hist_res.Ok()) {
    hist_res = hist_table.NewAppend().CreateWriter(hist_writer);
}
if (hist_res.Ok()) {
    fluss::GenericRow hist_row;
    hist_row.SetInt32(0, 1);
    hist_row.SetString(1, "20200101");
    fluss::WriteResult hist_wr;
    hist_res = hist_writer.Append(hist_row, hist_wr);
    if (hist_res.Ok()) {
        hist_res = hist_wr.Wait();
    }
}
if (!hist_res.Ok()) {
    std::cerr << "Historical write failed (" << hist_res.error_code
              << "): " << hist_res.error_message << std::endl;
}
```

### Reading from Partitioned Log Tables

For partitioned tables, use partition-aware subscribe methods.

```cpp
fluss::Table table;
conn.GetTable(table_path, table);

fluss::LogScanner scanner;
table.NewScan().CreateLogScanner(scanner);

// Subscribe to individual partitions
for (const auto& pi : partition_infos) {
    scanner.SubscribePartitionBuckets(pi.partition_id, 0, 0);
}

fluss::ScanRecords records;
scanner.Poll(5000, records);

for (const auto& rec : records) {
    std::cout << "bucket_id=" << rec.bucket_id
              << " offset=" << rec.offset << std::endl;
}

// Or batch-subscribe to all partitions at once
fluss::LogScanner batch_scanner;
table.NewScan().CreateLogScanner(batch_scanner);

std::vector<fluss::PartitionBucketSubscription> subs;
for (const auto& pi : partition_infos) {
    subs.push_back({pi.partition_id, 0, 0});
}
batch_scanner.SubscribePartitionBuckets(subs);
```

**Unsubscribe from a partition bucket:**

```cpp
// Stop receiving records from a specific partition bucket
scanner.UnsubscribePartition(partition_infos[0].partition_id, 0);
```

### Managing Partitions

```cpp
// Create a partition
admin.CreatePartition(table_path, {{"dt", "2024-01-15"}, {"region", "EMEA"}}, true);

// List partitions
std::vector<fluss::PartitionInfo> partition_infos;
admin.ListPartitionInfos(table_path, partition_infos);

// Query partition offsets
std::vector<int32_t> bucket_ids = {0, 1, 2};
std::unordered_map<int32_t, int64_t> offsets;
admin.ListPartitionOffsets(table_path, "2024-01-15$US",
                           bucket_ids, fluss::OffsetSpec::Latest(), offsets);
```

## Partitioned Primary Key Tables

Partitioned KV tables combine partitioning with primary key operations. Partition columns must be part of the primary key.

### Creating a Partitioned Primary Key Table

```cpp
auto schema = fluss::Schema::NewBuilder()
    .AddColumn("user_id", fluss::DataType::Int())
    .AddColumn("region", fluss::DataType::String())
    .AddColumn("zone", fluss::DataType::BigInt())
    .AddColumn("score", fluss::DataType::BigInt())
    .SetPrimaryKeys({"user_id", "region", "zone"})
    .Build();

auto descriptor = fluss::TableDescriptor::NewBuilder()
    .SetSchema(schema)
    .SetPartitionKeys({"region", "zone"})
    .SetBucketCount(3)
    .Build();

fluss::TablePath table_path("fluss", "partitioned_users");
admin.CreateTable(table_path, descriptor, true);
```

### Writing to Partitioned Primary Key Tables

As with log tables, an upsert to a partition that doesn't exist creates it by default.

```cpp
fluss::Table table;
conn.GetTable(table_path, table);

// Optional: an upsert creates a missing partition by default
admin.CreatePartition(table_path, {{"region", "APAC"}, {"zone", "1"}}, true);
admin.CreatePartition(table_path, {{"region", "EMEA"}, {"zone", "2"}}, true);
admin.CreatePartition(table_path, {{"region", "US"}, {"zone", "3"}}, true);

fluss::UpsertWriter writer;
table.NewUpsert().CreateWriter(writer);

auto row = table.NewRow();
row.Set("user_id", 1001);
row.Set("region", "APAC");
row.Set("zone", static_cast<int64_t>(1));
row.Set("score", static_cast<int64_t>(1234));
fluss::WriteResult wr;
auto res = writer.Upsert(row, wr);
if (res.Ok()) {
    res = wr.Wait();
}
if (!res.Ok()) {
    std::cerr << "Upsert failed (" << res.error_code
              << "): " << res.error_message << std::endl;
}
```

### Looking Up Records in Partitioned Tables

Lookup requires all primary key columns including partition columns.

> **Note:** Scanning partitioned primary key tables is not supported. Use lookup operations instead.

```cpp
fluss::Lookuper lookuper;
table.NewLookup().CreateLookuper(lookuper);

auto pk = table.NewRow();
pk.Set("user_id", 1001);
pk.Set("region", "APAC");
pk.Set("zone", static_cast<int64_t>(1));

fluss::LookupResult result;
lookuper.Lookup(pk, result);
if (result.Found()) {
    std::cout << "score=" << result.GetInt64(3) << std::endl;
}
```
