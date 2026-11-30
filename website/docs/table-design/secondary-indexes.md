---
title: Secondary Indexes
sidebar_position: 6
---

# Secondary Indexes

A global secondary index lets you look up current rows in a primary key table using equality predicates on non-primary-key columns. An index spans all buckets and partitions of its main table and can return multiple rows for one index value.

Fluss maintains each index in a separate, system-managed primary key table. A lookup first reads candidate primary keys from the index, then fetches the current main-table rows and checks that their indexed values still match. Updates, deletes, and partial updates maintain the index automatically.

## Creating an Indexed Table

Declare indexes when creating the main table. For example, the following Flink SQL creates an index on `user_id`:

```sql
CREATE TABLE orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'bucket.num' = '8',
    'table.changelog.image' = 'FULL',
    'secondary-index.idx_user.columns' = 'user_id',
    'secondary-index.idx_user.visibility' = 'sync',
    'secondary-index.idx_user.bucket.num' = '16'
);
```

Use these options in the Fluss catalog:

| Option | Default | Description |
|---|---|---|
| `secondary-index.<name>.columns` | Required | Ordered index columns, supplied as a comma-separated list or a JSON string array. |
| `secondary-index.<name>.visibility` | `sync` | Whether write acknowledgement waits for this index: `sync` or `async`. |
| `secondary-index.<name>.bucket.num` | Main-table bucket count at creation | Positive number of buckets for this index. The index inherits the main table’s replication factor and any explicit `table.min-in-sync-replicas` setting at creation. |

Each Index Table retains its persisted bucket count independently of subsequent changes to the main table's `bucket.num`.

To create a composite index, set the columns option to, for example, `'user_id,amount'` or `'["user_id","amount"]'`. Equality lookup must provide every column in the index. A composite index does not support lookup by only its leading columns.

Index names must be unique within the table and contain only letters, digits, and underscores. They cannot start with an underscore or contain consecutive underscores. Index columns must exist, be distinct, and support Fluss key encoding. A row with a null value in any indexed column has no entry in that index.

Indexed tables require `'table.changelog.image' = 'FULL'`, which is the default. Index maintenance uses the previous row image to remove obsolete entries.

## Java API

Declare an index using the schema builder:

```java
Schema schema = Schema.newBuilder()
        .column("order_id", DataTypes.BIGINT())
        .column("user_id", DataTypes.BIGINT())
        .column("amount", DataTypes.DECIMAL(10, 2))
        .primaryKey("order_id")
        .index(
                "idx_user",
                IndexType.SECONDARY,
                Arrays.asList("user_id"),
                IndexVisibility.SYNC,
                16)
        .build();

TablePath path = TablePath.of("my_db", "orders");
TableDescriptor descriptor = TableDescriptor.builder()
        .schema(schema)
        .distributedBy(8, "order_id")
        .build();
admin.createTable(path, descriptor, false).get();
```

Obtain the named index lookuper from the main table. Supply key fields in the index's declared column order:

```java
try (Table table = connection.getTable(path)) {
    Lookuper lookuper = table.getSecondaryIndexLookuper("idx_user");
    LookupResult result = lookuper.lookup(GenericRow.of(42L)).get();
    for (InternalRow row : result.getRowList()) {
        // Process each matching main-table row.
    }
}
```

The result contains current main-table rows rather than internal index records. See the [Java API](../apis/java/index.md#lookup) for connection setup and primary-key lookups.

## Flink Lookup Joins

Flink first uses a primary-key lookup when the equality join conditions contain the complete primary key, then a supported prefix lookup when all required bucket and partition keys are present. Otherwise, it selects a secondary index whose columns are all covered by the conditions. Among eligible indexes, it prefers the one with the most columns, with a stable column-position ordering to break ties. Additional join conditions filter the returned rows.

Flink's FULL lookup cache supports primary-key and prefix lookups. Secondary-index lookups support `lookup.cache = NONE` and `PARTIAL`. A cache hit may return older results. For read-your-writes, use a synchronous index, wait for write acknowledgement, and set `lookup.cache = NONE`.

Both synchronous and asynchronous Flink lookup execution are supported. The `lookup.async` option controls Flink execution and is independent of the index's write visibility. See [Flink Lookup Joins](../engine-flink/lookups.md#secondary-index-lookup) for an example.

For the requirements on secondary-index reverse lookups in Delta Join, see [foreign-key joins with secondary indexes](../engine-flink/delta-joins.mdx#foreign-key-joins-with-secondary-indexes).

## Visibility

| Mode | Write acknowledgement | Lookup behavior |
|---|---|---|
| `sync` | Waits for the main-table write to commit and for the corresponding changes to reach every synchronous index. | A subsequent lookup that reaches Fluss can observe the acknowledged write. |
| `async` | Adds no acknowledgement condition for this index. The writer acknowledgement setting and any synchronous indexes still apply. | Recent writes may be temporarily absent from index lookup results. |

Both modes fetch and validate the current main-table row, so an obsolete index entry does not return a row whose indexed value no longer matches. This validation cannot recover candidates that have not reached an asynchronous index yet. A lookup does not provide a transactionally consistent snapshot across multiple main-table buckets.

A synchronous write timeout does not roll back a committed main-table write. The index may become visible after the request times out; handle retries using the normal writer guarantees.

With a synchronous index, even `acks=1` waits for the main-table high watermark and synchronous index progress, because index replication consumes only committed WAL.

Readers select their visibility mode at startup and keep it when resuming from a checkpoint. Offsets here are exclusive boundaries for each bucket.

| Reader mode | Initial KV snapshot | Changelog visibility |
|---|---|---|
| `HIGH_WATERMARK` (default) | Latest recovery snapshot | Up to the main-table high watermark |
| `SYNC_INDEX` | Latest retained snapshot covered by the synchronous index progress recorded in the committed snapshot metadata | Up to the smaller of the current main-table high watermark and the current confirmed progress of all synchronous indexes |

Choose `SYNC_INDEX` in Java with `admin.getLatestKvSnapshots(path, partitionName, ReadMode.SYNC_INDEX)` and `table.newScan().createLogScanner(ReadMode.SYNC_INDEX)`. Use the same mode for discovery and local or remote changelog reads. With no synchronous indexes, both modes use the ordinary visibility rules. Live KV scans, including Java BatchScanner and Flink `SERVER_SCAN`, can see main-table rows ahead of index replication.

For example, if the latest snapshot ends at 200, the latest readable snapshot ends at 100, and the synchronous indexes have covered offsets through 120 (exclusive), a default reader can start from 200. A `SYNC_INDEX` reader starts from 100, consumes `[100, 120)`, and then waits. Snapshot count cleanup keeps at most one extra snapshot per bucket for this reader and protects the continuous WAL from that snapshot onward. Until the first readable snapshot is available, the reader starts at offset 0 if the required WAL is intact. A gap in this history causes an error.

`SYNC_INDEX` requires version 1 of both `FetchLog` and `GetLatestKvSnapshots`. An explicit synchronous read fails when the relevant server lacks support. In version 0, a response for a bucket without a snapshot omits both the snapshot ID and log offset.

## Table and Partition Lifecycle

Each index appears in the same database as its main table under the name `__idx__<main-table-name>__<index-name>`. Its read permissions follow the main table. Use the main-table secondary-index API for queries; direct writes and changelog subscriptions to an internal index table are rejected.

Dropping a main table also deletes its index tables, but deletion is not atomic across tables. If one index table fails to be deleted, cleanup continues for the others and the error reports the failed index-table paths.

Drop an index by its declared name on the main table:

```sql
CALL my_catalog.sys.drop_index('my_db.orders', 'idx_user');
```

In Java, call `admin.alterTable(path, Collections.singletonList(TableChange.dropIndex("idx_user")), false)`. The alteration persists the removal from the main table schema and starts cleanup of the internal table. Writes then follow the remaining indexes as servers apply the schema update. Lookups using the removed index fail once the removal is observed.

If cleanup leaves a residual internal table, remove it directly by its physical path, for example:

```sql
DROP TABLE IF EXISTS __idx__orders__idx_user;
```

Retrying `DROP TABLE IF EXISTS orders` does not resume index cleanup once the main table is absent.

For partitioned tables, lookup spans all main-table partitions without requiring the caller to supply a partition key unless it is itself an index column. Partition deletion propagates asynchronously, so lookups may briefly return rows from a dropped partition after `dropPartition()` returns, as with ordinary primary-key lookups. Once the deletion metadata reaches the servers, deleted partitions are filtered from index results; compaction later removes their entries. Recreating a partition with the same name creates a new partition identity.

## Operations and Limits

Index maintenance consumes committed main-table WAL. Snapshot metadata preserves index replay progress, and WAL retention covers the data required to resume replication after recovery. This applies to asynchronous indexes too, although they do not delay write acknowledgement. A prolonged replication failure can retain WAL beyond its configured TTL and exhaust disk space. Monitor replication progress and storage capacity, and repair the failing target; releasing replication buffers does not release required WAL.

An unavailable index bucket prevents source buckets with pending mutations for that target from advancing SYNC visibility. As more source buckets encounter the target, this can stall write acknowledgements and `SYNC_INDEX` readers across the whole table. The default readers and lake tiering keep consuming through the high watermark. During sustained failures, index windows yield their staged payload budget and retry after backoff so other source buckets can compete for capacity.

[Index replication configuration](../maintenance/configuration.md#index-replication) controls reader and sender threads, window sizes, retained batch buffers, and retry backoff. On each TabletServer, use `indexReplicationMaxLagOffsets` and `indexReplicationMaxSyncLagOffsets` to track backlog, `indexReplicationBufferUsageRatio` for payload memory pressure, and `indexReplicationMaxNoProgressTimeMs` to detect stalls. Calculate retry rate from the change in `indexReplicationRetriesTotal` over time. Replication logs identify the affected source buckets.

Do not create indexed tables during a rolling upgrade. First upgrade all TabletServers, then all Coordinators and the clients/connectors to index-compatible versions.

Creating an indexed table requires every online TabletServer to advertise `PutIndex` v0 and `NotifyLeaderAndIsr` v1. Creation is rejected while support is missing or unknown.

Each TabletServer registration must confirm `NotifyLeaderAndIsr` v1 support before it can receive replica roles for indexed main tables and their internal Index Tables. Leader election selects a compatible replica from the eligible ISR. Ordinary replica assignments continue to support v0. Affected indexed buckets can remain unavailable until an eligible TabletServer confirms support. Once that happens, the Coordinator replays current assignments and resumes eligible elections.

Keep the active Coordinator index-compatible while indexed tables exist.

The following limitations apply:

- Indexes can only be declared when creating a primary key table. Online index creation and backfill are not supported.
- Tables with `table.datalake.historical-partition.enabled` set to `true` do not support secondary indexes yet. Enabling historical partition access on an indexed table is also rejected.
- Tables with `table.kv.ttl` do not support secondary indexes yet. Row TTL cleanup does not emit changelog deletes to remove index entries.
- Index queries require equality on all index columns. Range predicates and partial composite-index keys are not supported.
- Index queries have no pagination. `client.lookup.secondary-index.max-candidates` must be positive and defaults to 1024. It bounds first-hop candidates after filtering entries from partitions marked as dropped by the server’s local metadata, before deduplication and main-table validation. Exceeding it fails the lookup without partial results and can also fail other lookups batched in the same index-bucket request. Restarting a Flink job does not resolve a repeatable limit violation: use a more selective lookup or raise the limit after assessing memory and request costs. Ordinary primary-key and prefix lookups are unaffected.
- Schema evolution must preserve the names, types, and ordinal positions of primary-key and indexed columns. Appending columns is supported; internal index tables cannot evolve independently.
- Index lookup integration is provided by the Java API and Flink connector. Spark and lakehouse index lookup are not supported.
