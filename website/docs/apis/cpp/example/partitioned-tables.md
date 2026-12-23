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

Include partition column values in each row, the client routes records to the correct partition automatically. A write to a partition that doesn't exist creates it, unless `writer_dynamic_create_partition_enabled` is `false`, in which case the write fails with `PARTITION_NOT_EXISTS`. The server still validates a created partition, e.g. its values and, from Fluss 1.0 on, whether it is within an auto-partitioned table's retention. With idempotence enabled, the default, a write already sent to a partition that was dropped meanwhile fails with `PARTITION_NOT_EXISTS` instead of re-creating it; writing it again creates the partition.

:::warning
Before Fluss 1.0, the server also creates a partition outside an auto-partitioned table's retention. The write succeeds, but the partition and its rows are deleted at the next auto-partition check (`auto-partition.check.interval`, 10 minutes by default).
:::

:::note
Unlike the Java client, this client doesn't support [historical partition access](../../../table-design/data-distribution/partitioning.md#historical-partition-access) yet. With `table.datalake.historical-partition.enabled`, a write to an expired partition isn't routed to the table's `__historical__` partition, but handled as any other missing partition.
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
writer.Append(row);
writer.Flush();
```

### Reading from Partitioned Log Tables

Use the bucket count of **each partition**. Older partitions can have fewer or more
buckets than a new partition after a change to `bucket.num`. This example subscribes to
every bucket of the partitions returned by `ListPartitionInfos`. [`Check`](./index.md)
stops on an SDK error.

```cpp
fluss::Table table;
Check(conn.GetTable(table_path, table));
std::vector<fluss::PartitionInfo> partition_infos;
Check(admin.ListPartitionInfos(table_path, partition_infos));

fluss::LogScanner scanner;
Check(table.NewScan().CreateLogScanner(scanner));
std::vector<fluss::PartitionBucketSubscription> subs;
for (const auto& pi : partition_infos) {
    for (int32_t b = 0; b < pi.bucket_count; ++b) {
        subs.push_back({pi.partition_id, b, fluss::EARLIEST_OFFSET});
    }
}
if (!subs.empty()) {
    Check(scanner.SubscribePartitionBuckets(subs));
    fluss::ScanRecords records;
    Check(scanner.Poll(5000, records));
    for (size_t i = 0; i < records.BucketCount(); ++i) {
        auto view = records.BucketAt(i);
        for (const auto& rec : view) {
            std::cout << "partition=" << view.Bucket().partition_id.value()
                      << " bucket=" << view.Bucket().bucket_id
                      << " offset=" << rec.offset << '\n';
        }
    }
}
```

For a single bucket, use `scanner.SubscribePartitionBuckets(partition_id, bucket_id, fluss::EARLIEST_OFFSET)`.
To stop receiving its records, call `scanner.UnsubscribePartition(partition_id, bucket_id)`.
For continuous consumption, discover and subscribe to new partitions separately.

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
writer.Upsert(row);
writer.Flush();
```

### Looking Up Records in Partitioned Tables

Lookup requires all primary key columns including partition columns.

For changes rather than the current row, use a [record-mode changelog scanner](./primary-key-tables.md#subscribing-to-the-changelog-cdc) with the partition subscriptions above.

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
