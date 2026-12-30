---
title: "Java Client"
sidebar_position: 1
---

# Fluss Java Client
## Overview
Fluss `Admin` API that supports asynchronous operations for managing and inspecting Fluss resources. It communicates with the Fluss cluster and provides methods for:

* Managing databases (create, drop, list)
* Managing tables (create, drop, list)
* Managing partitions (create, drop, list)
* Retrieving metadata (schemas, snapshots, server information)

Fluss `Table` API allows you to interact with Fluss tables for reading and writing data.
## Dependency
In order to use the client, you need to add the following dependency to your `pom.xml` file.

```xml
<!-- https://mvnrepository.com/artifact/org.apache.fluss/fluss-client -->
<dependency>
    <groupId>org.apache.fluss</groupId>
    <artifactId>fluss-client</artifactId>
    <version>$FLUSS_VERSION$</version>
</dependency>
```

## Initialization

`Connection` is the main entry point for the Fluss Java client. It is used to create `Admin` and `Table` instances.
The `Connection` object is created using the `ConnectionFactory` class, which takes a `Configuration` object as an argument.
The `Configuration` object contains the necessary configuration parameters for connecting to the Fluss cluster, such as the bootstrap servers.

The `Connection` object is thread-safe and can be shared across multiple threads. It is recommended to create a
single `Connection` instance per application and use it to create multiple `Admin` and `Table` instances.
`Table` and `Admin` instances, on the other hand, are not thread-safe and should be created for each thread that needs to access them.
 Caching or pooling of `Table` and `Admin` is not recommended.

Create a new `Admin` instance :
```java
// creating Connection object to connect with Fluss cluster
Configuration conf = new Configuration(); 
conf.setString("bootstrap.servers", "localhost:9123");
Connection connection = ConnectionFactory.createConnection(conf);


// obtain Admin instance from the Connection
Admin admin = connection.getAdmin();
admin.listDatabases().get().forEach(System.out::println);

// obtain Table instance from the Connection
Table table = connection.getTable(TablePath.of("my_db", "my_table"));
System.out.println(table.getTableInfo());
```

if you are using SASL authentication, you need to set the following properties:
```java
// creating Connection object to connect with Fluss cluster
Configuration conf = new Configuration(); 
conf.setString("bootstrap.servers", "localhost:9123");
conf.setString("client.security.protocol", "sasl");
conf.setString("client.security.sasl.mechanism", "PLAIN");
conf.setString("client.security.sasl.username", "alice");
conf.setString("client.security.sasl.password", "alice-secret");
Connection connection = ConnectionFactory.createConnection(conf);


// obtain Admin instance from the Connection
Admin admin = connection.getAdmin();
admin.listDatabases().get().forEach(System.out::println);

// obtain Table instance from the Connection
Table table = connection.getTable(TablePath.of("my_db", "my_table"));
System.out.println(table.getTableInfo());
```



## Working Operations
All methods in `FlussAdmin` return `CompletableFuture` objects. You can handle these in two ways:

### Blocking Operations
For synchronous behavior, use the `get()` method:
```java
// Blocking call
List<String> databases = admin.listDatabases().get();
```

### Asynchronous Operations
For non-blocking behavior, use the `thenAccept`, `thenApply`, or other methods:
```java
admin.listDatabases()
    .thenAccept(databases -> {
        System.out.println("Available databases:");
        databases.forEach(System.out::println);
    })
    .exceptionally(ex -> {
        System.err.println("Failed to list databases: " + ex.getMessage());
        return null;
    });
```

## Creating Databases and Tables
### Creating a Database
```java

// Create database descriptor
DatabaseDescriptor descriptor = DatabaseDescriptor.builder()
    .comment("This is a test database")
    .customProperty("owner", "data-team")
    .build();

// Create database (true means ignore if exists)
admin.createDatabase("my_db", descriptor, true) // non-blocking call
    .thenAccept(unused -> System.out.println("Database created successfully"))
    .exceptionally(ex -> {
        System.err.println("Failed to create database: " + ex.getMessage());
        return null;
    });
```


### Creating a Table
```java
Schema schema = Schema.newBuilder()
        .column("id", DataTypes.STRING())
        .column("age", DataTypes.INT())
        .column("created_at", DataTypes.TIMESTAMP())
        .column("is_active", DataTypes.BOOLEAN())
        .primaryKey("id")
        .build();

// Use the schema in a table descriptor
TableDescriptor tableDescriptor = TableDescriptor.builder()
        .schema(schema)
        .distributedBy(1, "id")  // Distribute by the id column with 1 buckets
//        .partitionedBy("")     // Partition by the partition key
        .build();

TablePath tablePath = TablePath.of("my_db", "user_table");
admin.createTable(tablePath, tableDescriptor, false).get(); // blocking call

TableInfo tableInfo = admin.getTableInfo(tablePath).get(); // blocking call
System.out.println(tableInfo);
```

## Cluster Inspection

Since Fluss 1.1, `Admin.describeCluster()` returns a `ClusterDescription` containing the coordinator,
live tablet server nodes (addresses, racks, server tags and software versions), and replica loads. Both tablet server
maps are keyed by server ID:

```java
ClusterDescription cluster = admin.describeCluster().get();
int serverId = 1;
ServerNode node = cluster.getTabletServers().get(serverId);
String softwareVersion = node == null ? null : node.softwareVersion();
TabletServerDescription load = cluster.getTabletServerLoads().get(serverId);
boolean hasNoAssignedReplicas = load != null && load.getNumReplicas() == 0;
```

Each tablet server reports its configured `tablet-server.software-version`, or its server JAR's
`Implementation-Version` when the option is unset or blank. For example, start one instance with
`bin/tablet-server.sh start -Dtablet-server.software-version=1.1.0-vendor.2` to override the JAR
version for that process. The version is `null` if unavailable
or when an older server omits it. To track a rolling upgrade, compare each expected server ID's
reported version with the target. Keep IDs missing from the live node map in the expected count.

The load map also includes offline servers that still have assigned replicas, so a server may have
a load entry without a live node entry. Live servers with no replicas have explicit zero counts.
A missing load entry means statistics are unavailable; it must not be treated as proof that a
server has been evacuated.

In a high-availability deployment, `getCoordinatorStandbys()` lists the currently live standby
coordinators, excluding the active coordinator returned by `getCoordinatorServer()`. A standby is
listed while it is registered with the cluster, which does not guarantee that it is ready to take
over leadership. Coordinators have no numeric server ID, so `ServerNode.id()` is not meaningful
for them.

This API requires `DESCRIBE` permission on the cluster and refreshes metadata and retries once on
retriable failures, including coordinator address changes. Servers that do not support it return
`UnsupportedVersionException`. For basic discovery, `Admin.getServerNodes()` continues to return
the coordinator and live tablet servers without requiring cluster `DESCRIBE` permission; it does
not include server tags, software versions or replica loads.

## Table Statistics

The Admin API provides the `getTableStats` method to retrieve statistics about a table, such as the current row count.

```java
TablePath tablePath = TablePath.of("my_db", "user_table");
TableStats stats = admin.getTableStats(tablePath).get();
System.out.println("Row count: " + stats.getRowCount());
```

:::note
`getTableStats` for Primary Key Tables requires the table to use the default changelog mode (`'table.changelog.image' = 'FULL'`). Tables configured with `'table.changelog.image' = 'WAL'` do not support this feature.
:::

## Table API
### Writers
In order to write data to Fluss tables, first you need to create a Table instance.
```java
TablePath tablePath = TablePath.of("my_db", "user_table");
Table table = connection.getTable(tablePath);
```

In Fluss we have both Primary Key Tables and Log Tables, so the client provides different functionality depending on the table type.
You can use an `UpsertWriter` to write data to a Primary Key table, and an `AppendWriter` to write data to a Log Table.
````java
table.newUpsert().createWriter();
table.newAppend().createWriter();
````

Let's take a look at how to write data to a Primary Key table.
```java
List<User> users = List.of(
        new User("1", 20, LocalDateTime.now() , true),
        new User("2", 22, LocalDateTime.now() , true),
        new User("3", 23, LocalDateTime.now() , true),
        new User("4", 24, LocalDateTime.now() , true),
        new User("5", 25, LocalDateTime.now() , true)
);
```

**Note:** Currently data in Fluss is written in the form of `rows`, so we need to convert our POJO to `GenericRow`. For a more user-friendly API for writing data, please refer to the [Java Typed API](#java-typed-api) section below.
```java
Table table = connection.getTable(tablePath);

List<GenericRow> rows = users.stream().map(user -> {
    GenericRow row = new GenericRow(4);
    row.setField(0, BinaryString.fromString(user.getId()));
    row.setField(1, user.getAge());
    row.setField(2, TimestampNtz.fromLocalDateTime(user.getCreatedAt()));
    row.setField(3, user.isActive());
    return row;
}).collect(Collectors.toList());
        
System.out.println("Upserting rows to the table");
UpsertWriter writer = table.newUpsert().createWriter();

// upsert() is a non-blocking call that sends data to Fluss server with batching and timeout
rows.forEach(writer::upsert);

// call flush() to blocking the thread until all data is written successfully
writer.flush();
```

For a Log table you can use the `AppendWriter` API to write data.
```java
table.newAppend().createWriter().append(row);
```

### BulkLoad

Use `Table.newBulkLoad()` to import complete bucket snapshots into a primary key table.
BulkLoad supports plain KV values without row-level TTL. Tables with tagged KV values,
merge engines, or auto-increment columns are unsupported.

Call `begin(bulkLoadId, partitionNames)` with an ID chosen by the caller. Keep the ID
with the input selection and reuse both when resuming the same import. `begin` returns
a handle and the frozen build targets. For a non-partitioned table, pass an empty
partition list. For a partitioned table, explicitly list the existing user partitions
to load. The system partition `__historical__` is unsupported. Each target has its
own physical bucket layout and remote data directory. Use the frozen schema and
bucket count on the target for routing and writing. An incompatible schema or
physical target change can cause operations on unfinished buckets to fail.

Each input row must match the full schema, including partition columns. Select the
target for the row's partition, then use `target.bucketOf(row)` to route it within that
target. Coordinate at most one active writer for each bucket of the transaction, even
when workers run in separate processes. Within a bucket, later rows with the same
primary key replace earlier rows.

The following example imports into an existing non-partitioned primary key table.
The caller supplies the complete input for all target buckets in `inputRows`. Each
writer builds a new snapshot using those rows without merging the existing KV
snapshot. The example groups rows in memory. Distributed workers can use the same
bucket writer API.

An empty result from `tryOpenBucketWriter` confirms that the bucket snapshot is
already committed. Allocation, file access, or publication failures throw exceptions;
the example stops on those failures.

```java
static void loadRows(
        Connection connection,
        TablePath tablePath,
        String bulkLoadId,
        List<InternalRow> inputRows) throws Exception {
    try (Table table = connection.getTable(tablePath)) {
        BulkLoad bulkLoad = table.newBulkLoad();
        BulkLoadBuildContext context = bulkLoad.begin(bulkLoadId, Collections.emptyList()).get();
        BulkLoadBuildContext.Target target = context.getTargets().get(0);

        Map<Integer, List<InternalRow>> rowsByBucket = new HashMap<>();
        for (InternalRow row : inputRows) {
            int bucketId = target.bucketOf(row);
            rowsByBucket.computeIfAbsent(bucketId, ignored -> new ArrayList<>()).add(row);
        }

        // Every bucket needs a snapshot, including buckets with no rows.
        for (int bucketId = 0; bucketId < target.getBucketCount(); bucketId++) {
            Optional<BulkLoadBucketWriter> opened = bulkLoad.tryOpenBucketWriter(target, bucketId);
            if (!opened.isPresent()) {
                System.out.println("Bucket " + bucketId + " is already committed");
                continue;
            }
            try (BulkLoadBucketWriter writer = opened.get()) {
                for (InternalRow row : rowsByBucket.getOrDefault(bucketId, Collections.emptyList())) {
                    writer.write(row);
                }
                writer.commit();
            }
        }

        BulkLoadInfo info = bulkLoad.getInfo(context.getHandle()).get();
        System.out.println(info.getState());
        bulkLoad.commit(context.getHandle()).get();
    }
}
```

Opening a bucket writer, writing rows, and committing the bucket are blocking
operations. Build workers need local space for RocksDB under
[`client.io.tmpdir`](../../maintenance/configuration.md#client-temporary-directory)
and read and write access to the remote snapshot directories. Bucket writers use
`kv.rocksdb.compression.per.level` from the connection's configuration. Closing a
bucket writer releases its local resources.

Each bucket commit durably publishes that bucket independently. Transaction
`commit(handle)` verifies that every bucket of the active targets has been committed
and releases ownership of those targets. It provides no table-wide atomic visibility
and does not wait for TabletServers to recover the published snapshots.

Use `listInProgress(partitionNames)` to find running transaction handles, or pass
an empty list to search all current targets. Use `getInfo(handle)` to inspect
transaction status and per-target bucket progress.
Replaying `begin` with the same ID and selection returns the original transaction
while the original physical table exists and its transaction record is retained.
If a table has been recreated under the same name, obtain a new `Table` and `BulkLoad`
instance for that physical table.

The SDK propagates failures without retrying the operation or aborting the transaction.
The caller decides whether to resume or call `abort(handle, reason)`. Aborting leaves
published buckets in place. When resuming, `tryOpenBucketWriter` returns empty for a
committed bucket. If snapshot creation or upload fails, close the writer and handle
the failure in the application. If the upload completed but publication throws an
exception, the outcome may be unknown: the snapshot may already be committed. Retry
`commit()` on the same writer, or call `tryOpenBucketWriter` with the same target and
bucket to confirm the result. When reopening a fully uploaded snapshot,
`tryOpenBucketWriter` attempts publication and returns empty only after publication
is confirmed.

### Scanner
In order to read data from Fluss tables, first you need to create a Scanner instance. Then users can subscribe to the table buckets and 
start polling for records.
```java
LogScanner logScanner = table.newScan()
        .createLogScanner();

int numBuckets = table.getTableInfo().getNumBuckets();
System.out.println("Number of buckets: " + numBuckets);
for (int i = 0; i < numBuckets; i++) {     
    System.out.println("Subscribing to bucket " + i);
    logScanner.subscribeFromBeginning(i);
}

long scanned = 0;
Map<Integer, List<String>> rowsMap = new HashMap<>();

while (true) {     
    System.out.println("Polling for records...");
    ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
    for (TableBucket bucket : scanRecords.buckets()) {
        for (ScanRecord record : scanRecords.records(bucket)) {
            InternalRow row = record.getRow();
            // Process the row
            ...
        }
    }
    scanned += scanRecords.count();
}
```

For a log table with a `VARIANT` column, use [`projectFields` with `ScanProjection.variantField`](../../table-design/data-types/variant.md#projecting-variant-fields-in-java-log-scans)
to request individual top-level fields and optionally cast them to scalar types.

#### Consumer Group Configuration

For group IDs, automatic commits, and the starting position when a bucket has no committed
offset, see [Client consumer groups](../../maintenance/configuration.md#client-consumer-groups).

For example, configure a group and disable automatic commits if the application commits offsets
explicitly with `scanner.commitSync()` or `scanner.commitAsync()`:

```java
Configuration conf = new Configuration();
conf.setString("bootstrap.servers", "localhost:9123");
conf.setString("client.consumer.group.id", "orders-reader");
conf.setBoolean("client.consumer.auto-commit.enabled", false);
Connection connection = ConnectionFactory.createConnection(conf);
```

#### Undecodable Log Batches

`poll` can return already decoded records before throwing a `LogDecodeException`. The scanner
caches the error for the bucket's current subscription. To skip the remaining records of the
failed batch, subscribe at `getNextOffset()` when available.
Subscribing at `getOffset() + 1` can land inside the same batch.

`getOffset()` reports the failed batch's base offset when available. Otherwise it gives the
scan position, which may be inside a batch. `getNextOffset()` is present only when the client
can confirm the batch boundary ahead of the scan position. A plain `FetchException` reports
operational failures such as schema lookup timeouts, I/O errors on downloaded log files and
Arrow allocation failures.

```java
try {
    ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
    // Process the records
} catch (LogDecodeException e) {
    long nextOffset = e.getNextOffset().orElseThrow(() -> e);
    TableBucket bucket = e.getTableBucket();
    System.out.println("Skipping undecodable batch at offset " + e.getOffset() + " of " + bucket);
    if (bucket.getPartitionId() != null) {
        logScanner.subscribe(bucket.getPartitionId(), bucket.getBucket(), nextOffset);
    } else {
        logScanner.subscribe(bucket.getBucket(), nextOffset);
    }
}
```

#### Filter Pushdown

Filter pushdown can reduce the data read by a `LogScanner`. Fluss evaluates the predicate against
the column statistics stored in each record batch and skips batches that cannot contain matching
rows.

Use `PredicateBuilder` with the table's `RowType` to build a predicate, and pass it to
`Scan#filter(Predicate)` before creating the scanner:

```java
TableInfo tableInfo = table.getTableInfo();
PredicateBuilder predicateBuilder = new PredicateBuilder(tableInfo.getRowType());

int ageIndex = predicateBuilder.indexOf("age");
int activeIndex = predicateBuilder.indexOf("is_active");
Predicate predicate = PredicateBuilder.and(
        predicateBuilder.greaterOrEqual(ageIndex, 18),
        predicateBuilder.equal(activeIndex, true));

LogScanner logScanner = table.newScan()
        .filter(predicate)
        .createLogScanner();
```

The builder supports comparison predicates (`equal`, `notEqual`, `lessThan`, `lessOrEqual`,
`greaterThan`, and `greaterOrEqual`), null checks, `in`, `notIn`, `between`, string predicates
(`startsWith`, `endsWith`, and `contains`), and `and`/`or` combinations.

:::note

- Filter pushdown is supported only for Log Tables using the Arrow log format
  (`'table.log.format' = 'arrow'`).
- Every filtered column must be configured in the table's `table.statistics.columns` property.
  Only records written after statistics are enabled benefit from the optimization.
- Filtering is performed at record-batch granularity and can produce false positives. It does not
  remove individual non-matching rows, so applications must still evaluate the predicate on each
  returned row when exact filtering is required (for example, with `predicate.test(row)`).
- `BatchScanner`, including snapshot scans, does not support filter pushdown.

:::

### Batch Scan — Full Primary Key Table

For Primary Key tables, `BatchScanner` reads every live row in the table once
and stops. Each bucket is served from a point-in-time RocksDB snapshot on its
tablet server: rows from a given bucket reflect the KV state at the moment
that bucket's scan was opened, and writes to that bucket after the open are
invisible to the running scan.

:::caution Snapshot boundary is per-bucket
For multi-bucket and partitioned tables, `createBatchScanner()` opens each
bucket's snapshot independently the first time it is polled. There is **no
single global table-wide point-in-time view** across all buckets — concurrent
writes can land in buckets whose scanner has not yet opened. If you need a
strict table-wide snapshot, use the named-snapshot path:
`createBatchScanner(TableBucket, long snapshotId)` against a snapshot id
returned by `Admin#getLatestKvSnapshots(...)`.
:::

This is the building block for periodic full-state reads such as:

- **Dashboards / materialized views** — refresh a derived view by re-reading
  the entire current state of a primary key table on a schedule.
- **Cache or search-index warm-up** — load every row of a PK table into an
  external system at startup, with a per-bucket consistent snapshot guarantee.
- **Bulk export to OLAP / data lake** — periodic full-snapshot of the table
  for downstream analytics, complementing the streaming changelog read via
  `LogScanner`.

`createBatchScanner()` (no arguments) scans the whole table; for partitioned
tables it expands across all partitions × buckets automatically. Use
`createBatchScanner(TableBucket)` to scan a single bucket — useful when
distributing scan work across workers in a parallel engine.

```java
try (BatchScanner scanner = table.newScan().createBatchScanner()) {
    while (true) {
        CloseableIterator<InternalRow> batch = scanner.pollBatch(Duration.ofSeconds(5));
        if (batch == null) {
            break; // end of scan
        }
        try {
            while (batch.hasNext()) {
                InternalRow row = batch.next();
                // process row
            }
        } finally {
            batch.close();
        }
    }
}
```

You can also restrict the columns returned via `project(...)`:

```java
try (BatchScanner scanner = table.newScan()
        .project(new int[] {0, 2})        // or .project(Arrays.asList("id", "status"))
        .createBatchScanner()) {
    // ...
}
```

The per-RPC payload size is controlled by
`client.scanner.kv.fetch.max-bytes` (default `4mb`); the server caps this
further via `kv.scanner.max-batch-size`. Note that `BatchScanner` is not
thread-safe — do not share an instance across threads.

#### Index Range Scan

For paginated reads within an equality prefix, configure `equalTo` and `range`
on `Scan`. Both range scans and range-bounded lookups use
`org.apache.fluss.utils.Range<T>` and require an ordered-key table created with
`table.kv.ordered-key.enabled=true`.

For a table with primary key `(group_id, event_time, id)` distributed by
`group_id`, read a time interval as follows.

```java
try (BatchScanner scanner = table.newScan()
        .equalTo(Collections.singletonList("group_id"), GenericRow.of(groupId))
        .range("event_time",
                Range.closedOpen(GenericRow.of(startMillis), GenericRow.of(endMillis)))
        .project(Arrays.asList("event_time", "id"))
        .limit(1000)
        .createBatchScanner()) {
    while (true) {
        CloseableIterator<InternalRow> batch = scanner.pollBatch(Duration.ofSeconds(5));
        if (batch == null) {
            break;
        }
        try (CloseableIterator<InternalRow> rows = batch) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                // Process the projected row.
            }
        }
    }
}
```

Equality columns can contain multiple fields. Values follow the supplied column
list, while index matching follows physical primary-key order. Excluding
partition fields, they must identify the complete leading primary-key prefix,
including all bucket fields. Supply every partition field as an equality
condition. The range column must immediately follow the physical prefix. Each
finite endpoint contains exactly one non-null field of the range column's
internal type. Unsupported paths are rejected. A missing partition or empty
interval returns no rows.

Each refinement returns an immutable `Scan`. Repeated `equalTo` calls replace
the equality conditions, and repeated `range` calls replace the range column
and bounds. Values are captured before the configuration method returns.
Projection, limit and conditions may be configured in any order. The existing
record-batch `filter` cannot be combined with index range conditions.

The scanner routes to one bucket, seeks to the lower bound and stops at the
exclusive physical upper bound. Open and closed logical endpoints use the same
conversion as range-bounded lookups. The server holds a fixed KV snapshot across
batches, so later writes are invisible to the scanner. A lost session fails.
Close the scanner to release its resources. Rows follow ascending index key
order across batches by default. Import `org.apache.fluss.client.table.ReadDirection`
and set `.direction(ReadDirection.REVERSE)` to
traverse the same interval in descending index key order. The limit selects the
first rows in the chosen direction. All index fields reverse together, including
the primary-key suffix for equal range values.

Explicit direction requires an ordered-key table and orders all batches and
buckets in the scan. A full ordered-key scan supports direction and limit without
range conditions. Multi-bucket scans without explicit direction have no global order.
See [Ordered Index Reads](ordered-reads.md) for the complete contract.

`createBatchScanner(tableBucket)` further restricts the query to that bucket.
A disjoint bucket returns no rows, and a bucket from another table is invalid.
Log scanners and snapshot-ID scanners reject index range conditions. This Java
capability currently executes through the primary-key index. Flink SQL predicate
pushdown is a separate integration.

### Lookup
You can also use the Fluss API to perform lookups on a table. This is useful for querying specific records based on their primary key or prefix key.
```java
// Lookup by primary key
LookupResult lookup = table.newLookup()
                .createLookuper()
                .lookup(rowKey)
                .get();
// Lookup by prefix key
LookupResult prefixLookup = table.newLookup()
        .lookupBy(prefixKeys)
        .createLookuper()
        .lookup(rowKey)
        .get();
```

#### Secondary Index Lookup

Pass all indexed columns to `table.newLookup().lookupBy(...)` and supply their values in the same
order. See [Secondary Indexes](../../table-design/secondary-indexes.md#java-api) for a complete example.
#### Prefix Lookup with Range Bounds

For repeated asynchronous reads of a small range within an equality prefix,
bind the equality columns with `lookupBy` and the range column with `rangeBy`.
Pass the equality values and bounds on each invocation.

```java
Lookuper lookuper = table.newLookup()
        .lookupBy("group_id")
        .rangeBy("event_time")
        .createLookuper();

CompletableFuture<LookupResult> result = lookuper.lookup(
        GenericRow.of(groupId),
        Range.closedOpen(GenericRow.of(startMillis), GenericRow.of(endMillis)));
```

Use `org.apache.fluss.utils.Range<T>` to express open, closed or single-sided
bounds. Each finite lookup endpoint is a one-field `InternalRow` containing
a non-null value of the range column's internal type. A reversed interval is
invalid; equal endpoints select either all rows with that value or no rows,
depending on inclusivity. A missing partition returns no rows.

Set `table.kv.ordered-key.enabled=true` when creating the table. This storage
property defaults to false and cannot be altered after creation because it
determines the persisted index key format. Upgrade all clients and servers
before enabling ordered keys. Supported key types are scalar types except
FLOAT and DOUBLE; null and constructed key fields are rejected.

For example, create a table whose bucket key is an equality prefix.

```java
Schema schema = Schema.newBuilder()
        .column("group_id", DataTypes.INT())
        .column("event_time", DataTypes.BIGINT())
        .column("id", DataTypes.INT())
        .primaryKey("group_id", "event_time", "id")
        .build();
TableDescriptor descriptor = TableDescriptor.builder()
        .schema(schema)
        .distributedBy(8, "group_id")
        .property(ConfigOptions.TABLE_KV_ORDERED_KEY_ENABLED, true)
        .build();
admin.createTable(tablePath, descriptor, false).get();
```

Currently the equality columns must form a physical primary-key prefix containing all bucket fields,
with all partition fields also supplied. The range column immediately follows
that prefix. Unsupported configurations fail when the lookuper is created.

Each call returns all matching rows using a request-local fixed iterator view.
The operation uses the prefix-lookup batching and retry machinery. It has no
cross-request scanner session or pagination. Results are materialized in memory
and intended for small result sets. Separate calls and retries can observe
different views. Results follow ascending index key order by default. Configure
`.direction(ReadDirection.REVERSE)` before creating the lookuper for descending
index key order. Each call returns every matching row; lookup has no limit.
Direction also applies to ordinary prefix lookups on ordered-key tables.
Explicit direction on a table without ordered keys is rejected when creating
the lookuper.

Repeated `rangeBy` calls replace the range column. Configuration methods return
new immutable `Lookup` instances. The ranged lookuper requires the two-argument
`lookup(key, bounds)`; a lookuper without `rangeBy` rejects that overload.
Key and endpoint values are captured before the invocation returns. The same
overload is available on `TypedLookuper<T>` with a POJO equality key and
`Range<? extends InternalRow>` bounds. Range lookup cannot be combined with
`enableInsertIfNotExists`.

### Multi-Table Scanner and Writer
`MultiTable`, obtained from `connection.getMultiTable()`, lets a single scanner or writer work across many tables without creating a `Table` instance for each one.
Like `Table`, a `MultiTable` instance is lightweight but not thread-safe.

A `MultiTableLogScanner` subscribes to buckets by table path, and each poll returns records from all subscribed tables.
Every `MultiTableRecord` carries the table path, the schema and schema id it was written with, the change type, and the underlying `ScanRecord`.
Column projection and filter pushdown are not available on the multi-table scanner; every record carries the full row.
```java
MultiTable multiTable = connection.getMultiTable();
TablePath ordersPath = TablePath.of("my_db", "orders");
TablePath eventsPath = TablePath.of("my_db", "events");

try (MultiTableLogScanner scanner = multiTable.newMultiTableScan().createLogScanner()) {
    // non-partitioned table: (tablePath, bucket)
    scanner.subscribeFromBeginning(ordersPath, 0);
    // partitioned table: (tablePath, partitionId, bucket); using the wrong overload for a table throws
    for (PartitionInfo partition : admin.listPartitionInfos(eventsPath).get()) {
        scanner.subscribeFromBeginning(eventsPath, partition.getPartitionId(), 0);
    }

    while (true) {
        MultiTableRecords records = scanner.poll(Duration.ofSeconds(1));
        for (MultiTableRecord record : records) {
            TablePath tablePath = record.getTablePath();
            Schema schema = record.getSchema();
            InternalRow row = record.getRow();
            // Process the row
            ...
        }
        // Consumed offsets are available per table and per bucket
        for (TablePath tablePath : records.tablePaths()) {
            for (TableBucket bucket : records.buckets(tablePath)) {
                Long nextOffset = records.consumedUpToOffset(tablePath, bucket);
                ...
            }
        }
    }
}
```
If a subscribed table is dropped and recreated, further subscriptions to it fail until its stale buckets are unsubscribed.

A `MultiTableWriter` routes each record to the table named in the `MultiTableWriteRecord`.
Log tables accept `forAppend`, primary key tables accept `forUpsert` and `forDelete`, and each record must carry the schema id the row was encoded against.
Each writer owns its own buffers and sender thread, so create one per pipeline and always close it; `close()` flushes pending records.
Rejected records (unknown table, operation not accepted by the table kind, row not matching the schema) are reported only through the returned future, never thrown by `write()` or `flush()`.
```java
int ordersSchemaId = admin.getTableInfo(ordersPath).get().getSchemaId();
int usersSchemaId = admin.getTableInfo(usersPath).get().getSchemaId();

try (MultiTableWriter writer = multiTable.newMultiTableWrite().createWriter()) {
    // write() buffers the record and returns; the first write to a table blocks on a metadata lookup.
    // The future completes once the server acknowledges the record, or fails if the record is rejected.
    CompletableFuture<WriteResult> f1 =
            writer.write(MultiTableWriteRecord.forAppend(ordersPath, orderRow, ordersSchemaId));
    CompletableFuture<WriteResult> f2 =
            writer.write(MultiTableWriteRecord.forUpsert(usersPath, userRow, usersSchemaId));
    CompletableFuture<WriteResult> f3 =
            writer.write(MultiTableWriteRecord.forDelete(usersPath, userRow, usersSchemaId));

    // block until all buffered records are acknowledged
    writer.flush();
    // surface any rejected or failed records
    CompletableFuture.allOf(f1, f2, f3).get();
}
```

A common pattern is to forward records between log tables, reusing the scanned row and schema id.
The schema id is resolved against the target table, so reusing `record.getSchemaId()` is only valid when the target shares the source's schema history (the same table, or a mirror created with identical DDL); otherwise pass a target schema id whose layout matches the row.
When the source is a primary key table, map `record.getChangeType()` to `forUpsert` or `forDelete` and skip `UPDATE_BEFORE` records.
```java
for (MultiTableRecord record : scanner.poll(Duration.ofSeconds(1))) {
    writer.write(MultiTableWriteRecord.forAppend(targetPath, record.getRow(), record.getSchemaId()))
            .whenComplete((result, error) -> { if (error != null) { /* handle the rejected record */ } });
}
```

## Java Typed API

Fluss provides a Typed API that allows you to work directly with Java POJOs (Plain Old Java Objects) instead of `InternalRow` objects. This simplifies development by automatically mapping your Java classes to Fluss table schemas.

:::info
The Typed API provides a more user-friendly experience but comes with a performance cost due to the overhead of converting between POJOs and internal row formats. For high-performance use cases, consider using the lower-level `InternalRow` API.
:::

### Defining POJOs

To use the Typed API, define a Java class where the field names and types match your Fluss table schema. You can use
@ColumnName to properly map the name.

```java
public class User {
    public Integer id;
    @ColumnName("first_name")
    public String firstName;
    @ColumnName("last_name")
    public String lastName;

    public User() {}

    public User(Integer id, String firstName, String lastName) {
        this.id = id;
        this.firstName = firstName;
        this.lastName = lastName;
    }
    
    // Getters, setters, equals, hashCode, toString...
}
```

The supported type mappings are:

| Fluss Type | Java Type |
|---|---|
| INT | Integer |
| BIGINT | Long |
| STRING | String |
| BOOLEAN | Boolean |
| FLOAT | Float |
| DOUBLE | Double |
| DECIMAL | BigDecimal |
| DATE | LocalDate |
| TIME | LocalTime |
| TIMESTAMP | LocalDateTime |
| TIMESTAMP_LTZ | Instant |
| BINARY / BYTES | byte[] |
| ARRAY | T[] / Collection |
| MAP | Map |
| ROW | Nested POJO |

#### Nested POJOs (ROW Type)

Fluss `ROW` type maps to a nested POJO. For example, if your table has a column of type `ROW<city STRING, zipCode INT>`, you can define a corresponding POJO:

```java
public class Address {
    public String city;
    public Integer zipCode;

    public Address() {}
}

public class User {
    public Integer id;
    public String name;
    public Address address;  // Maps to ROW<city STRING, zipCode INT>

    public User() {}
}
```

Nested POJOs are supported at any depth, and can also be used as element types in `ARRAY` and value types in `MAP`:

```java
public class Order {
    public Integer orderId;
    public Address[] shippingAddresses;      // ARRAY<ROW<...>>
    public Map<String, Address> addressMap;  // MAP<STRING, ROW<...>>

    public Order() {}
}
```

### Writing Data

#### Append Writer

For append-only tables (Log tables), use `TypedAppendWriter`.

```java
TablePath path = TablePath.of("my_db", "users_log");
try (Table table = conn.getTable(path)) {
    TypedAppendWriter<User> writer = table.newAppend().createTypedWriter(User.class);
    
    writer.append(new User(1, "Alice", 30));
    writer.append(new User(2, "Bob", 25));
    
    writer.flush();
}
```

#### Upsert Writer

For primary key tables, use `TypedUpsertWriter`.

```java
TablePath path = TablePath.of("my_db", "users_pk");
try (Table table = conn.getTable(path)) {
    TypedUpsertWriter<User> writer = table.newUpsert().createTypedWriter(User.class);
    
    // Insert or Update
    writer.upsert(new User(1, "Alice", 31));
    
    // Delete
    writer.delete(new User(1, null, null)); // Only PK fields are needed for delete
    
    writer.flush();
}
```

#### Partial Updates

You can perform partial updates by specifying the columns to update.

```java
// Update only 'name' and 'age' for the user with id 1
Upsert upsert = table.newUpsert().partialUpdate("name", "age");
TypedUpsertWriter<User> writer = upsert.createTypedWriter(User.class);

User partialUser = new User();
partialUser.id = 1;
partialUser.name = "Alice Updated";
partialUser.age = 32;

writer.upsert(partialUser);
writer.flush();
```

### Reading Data

Use `TypedLogScanner` to read data as POJOs.

```java
Scan scan = table.newScan();
TypedLogScanner<User> scanner = scan.createTypedLogScanner(User.class);

try (CloseableIterator<TypedScanRecord<User>> iterator = scanner.subscribeFromBeginning()) {
    while (iterator.hasNext()) {
        TypedScanRecord<User> record = iterator.next();
        ChangeType changeType = record.getChangeType();
        User user = record.getValue();
        
        System.out.println(changeType + ": " + user);
    }
}
```

#### Projections

You can also use projections with the Typed API. The POJO fields that are not part of the projection will be null.

```java
// Only read 'id' and 'name'
TypedLogScanner<User> scanner = table.newScan()
    .project("id", "name")
    .createTypedLogScanner(User.class);
```

### Lookups

For primary key tables, you can perform lookups using a POJO that represents the primary key.

```java
// Define a POJO for the key
public class UserId {
    public Integer id;
    
    public UserId(Integer id) { this.id = id; }
}

// Create a TypedLookuper
TypedLookuper<UserId> lookuper = table.newLookup().createTypedLookuper(UserId.class);

// Perform lookup
CompletableFuture<LookupResult> resultFuture = lookuper.lookup(new UserId(1));
LookupResult result = resultFuture.get();

if (result != null) {
    // Convert the result row back to a User POJO if needed
    // Note: You might need a RowToPojoConverter for this part if you want the full User object
    // or you can access fields from the InternalRow directly.
}
```

### Performance Considerations

While the Typed API offers convenience and type safety, it involves an additional layer of conversion between your POJOs and Fluss's internal binary row format (`InternalRow`). This conversion process (serialization and deserialization) introduces CPU overhead.

Benchmarks indicate that using the Typed API can be roughly **2x slower** than using the `InternalRow` API directly for both writing and reading operations.

**Recommendation:**
*   Use the **Typed API** for ease of use, rapid development, and when type safety is preferred over raw performance.
*   Use the **InternalRow API** for high-throughput, latency-sensitive applications where performance is critical.
