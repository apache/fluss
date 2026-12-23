---
title: Secondary Indexes
sidebar_position: 4
---

A global secondary index lets you look up rows in a [primary key table](./table-types/pk-table.md)
without knowing their primary keys. For example, you can find all orders for a given user and
amount across all buckets and partitions, or power [Flink Delta Joins](../engine-flink/delta-joins.mdx#understanding-index-keys)
on non-primary-key join columns without redesigning your table's primary key or bucket key.

The lookup takes two hops. Fluss first reads candidate primary keys from the index, then fetches
the corresponding rows from the main table. It returns only rows that still match the lookup key.
This revalidation filters out stale entries after updates or deletes, but cannot find a new match
until its index entry has been replicated.

## Flink SQL

Declare each index in the `WITH` clause of `CREATE TABLE` in a Fluss catalog:

```sql title="Flink SQL"
CREATE TABLE orders (
  order_id BIGINT,
  user_id BIGINT,
  amount INT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'bucket.num' = '4',
  'secondary-index.by_user_amount.columns' = 'user_id,amount',
  'secondary-index.by_user_amount.visibility' = 'sync',
  'secondary-index.by_user_amount.bucket.num' = '8'
);
```

| Option | Default | Description |
| :--- | :--- | :--- |
| `secondary-index.<name>.columns` | Required | A comma-separated list of column names, such as `'user_id,amount'`. |
| `secondary-index.<name>.visibility` | `sync` | Visibility mode: `sync` or `async`. |
| `secondary-index.<name>.bucket.num` | Main table's bucket count | Positive integer specifying the number of buckets for this index. |

You cannot change `secondary-index.*` options with `ALTER TABLE SET` or `ALTER TABLE RESET`.

## Java API

The following example uses an existing `connection`, its `admin`, and an existing database `my_db`.
The short `index` overload uses `SYNC` and inherits the main table's bucket count.

```java
TablePath path = TablePath.of("my_db", "orders");
Schema schema = Schema.newBuilder()
        .column("order_id", DataTypes.BIGINT())
        .column("user_id", DataTypes.BIGINT())
        .column("amount", DataTypes.INT())
        .primaryKey("order_id")
        .index("by_user_amount", "user_id", "amount")
        .build();
TableDescriptor descriptor = TableDescriptor.builder()
        .schema(schema)
        .distributedBy(4, "order_id")
        .build();
admin.createTable(path, descriptor, false).get();

try (Table table = connection.getTable(path)) {
    Lookuper reader = table.newLookup().lookupBy("user_id", "amount").createLookuper();
    LookupResult result = reader.lookup(GenericRow.of(42L, 100)).get();
    System.out.println(result.getRowList());
}
```

Supply values in `lookupBy` order. Fluss first tries the full primary key, then a primary key
prefix that can route the lookup to a bucket, then a secondary index. If multiple indexes match
the same set of columns, Fluss prefers `SYNC` over `ASYNC`.

## Drop an index

Use [`sys.drop_index`](../engine-flink/procedures.md#drop_index) in Flink SQL or `TableChange.dropIndex`
in Java to drop a secondary index online without dropping the main table:

```java
admin.alterTable(path, Collections.singletonList(TableChange.dropIndex("by_user_amount")), false).get();
```

Online `DROP INDEX` requires `ALTER_TABLE` v2. You can drop multiple indexes in one call,
but cannot combine index drops with other table changes.

## Visibility and compatibility

`sync` waits for main-table write acknowledgement to cover synchronous index updates before completing.
`async` does not add an index acknowledgement wait to the write, so recent writes may be temporarily
absent from index lookup results until replication catches up.

Upgrade all Coordinators and TabletServers before creating indexed tables. Indexed creation
requires a Coordinator that supports `CREATE_TABLE` v1. If the Coordinator supports only v0,
the client rejects the indexed creation before sending the request. Tables without indexes can
still be created using v0.

## Operations and limits

`client.lookup.secondary-index.max-candidates` is a positive integer (default `1024`). The first
hop excludes entries for partitions marked as deleted locally, then counts candidates **before**
deduplication and main-table revalidation. Exceeding the limit fails the entire lookup with
`LookupLimitExceededException`; no partial results are returned.

See [Index Replication](../maintenance/configuration.md#index-replication) for TabletServer settings.
The [replication metrics](../maintenance/observability/monitor-metrics.md#index-replication) include
`completedBytesPerSecond`, `requestLatencyMs`, `maxLagOffsets` and `maxNoProgressTimeMs` per index,
and `indexReplicationBufferUsageRatio`, `indexReplicationRetriesTotal` and
`indexReplicationMaxSyncLagOffsets` per TabletServer.

- Only primary key tables with `table.changelog.image = FULL` support secondary indexes.
- You cannot set `table.kv.ttl` or enable `table.datalake.historical-partition.enabled` when creating or altering an indexed table.
- Index columns cannot have type `ARRAY`, `MAP`, `ROW` or `VARIANT`. The system reserves the column name `__partition_id`.
- An index's `bucket.num` cannot exceed the cluster's maximum bucket count.
- Lookups require equality on every index column. Range lookups and lookups by only a prefix of a composite index are not supported.
- Declare indexes at table creation. Online `ADD INDEX` and backfilling existing tables are not supported.
