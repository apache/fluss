---
title: Primary Key Table
sidebar_position: 1
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Primary Key Table

## Basic Concept

Primary Key Table in Fluss ensures the uniqueness of the specified primary key and supports `INSERT`, `UPDATE`,
and `DELETE` operations.

A Primary Key Table is created by specifying a `PRIMARY KEY` clause in the `CREATE TABLE` statement. For example, the
following Flink SQL statement creates a Primary Key Table with `shop_id` and `user_id` as the primary key and distributes
the data into 4 buckets:

```sql title="Flink SQL"
CREATE TABLE pk_table
(
    shop_id      BIGINT,
    user_id      BIGINT,
    num_orders   INT,
    total_amount INT,
    PRIMARY KEY (shop_id, user_id) NOT ENFORCED
) WITH (
    'bucket.num' = '4'
);
```

In Fluss primary key table, each row of data has a unique primary key.
If multiple entries with the same primary key are written to the Fluss primary key table, only the last entry will be
retained.

For [Partitioned Primary Key Table](/table-design/data-distribution/partitioning.md), the primary key must contain the
partition key.

## Bucket Assigning

For primary key tables, Fluss always determines which bucket the data belongs to based on the hash value of the bucket
key (It must be a subset of the primary keys excluding partition keys of the primary key table) for each record. If the bucket key is not specified, the bucket key will be used as the primary key (excluding the partition key).
Data with the same hash value will be distributed to the same bucket.

## Partial Update

For primary key tables, Fluss supports partial column updates, allowing you to write only a subset of columns to
incrementally update the data and ultimately achieve complete data. Note that the columns being written must include the
primary key column.

For example, consider the following Fluss primary key table:

```sql title="Flink SQL"
CREATE TABLE T
(
    k  INT,
    v1 DOUBLE,
    v2 STRING,
    PRIMARY KEY (k) NOT ENFORCED
);
```

Assuming that at the beginning, only the `k` and `v1` columns are written with the data `+I(1, 2.0)`, `+I(2, 3.0)`, the
data in T is as follows:

| k | v1  | v2   |
|---|-----|------|
| 1 | 2.0 | null |
| 2 | 3.0 | null |

Then write to the `k` and `v2` columns with the data `+I(1, 't1')`, `+I(2, 't2')`, resulting in the data in T as
follows:

| k | v1  | v2 |
|---|-----|----|
| 1 | 2.0 | t1 |
| 2 | 3.0 | t2 |

## Sequence Groups

A **Sequence Group** decides *whether* its columns accept an incoming write. The **Merge Engine**
decides *how* to merge accepted values. Only the default merge engine supports sequence groups.
Without a group, the default engine applies writes in arrival order.

| Feature | Role in a primary key table |
| --- | --- |
| Primary Key | Identifies the row. |
| Secondary Index | Supports lookups by other columns. |
| Auto Increment | Generates column values on insert. |
| Sequence Group | Compares sequences to reject stale writes for a set of columns. |
| Merge Engine | Combines accepted values with the stored row. |

Each group protects a set of columns by comparing the incoming and stored values of one or more
sequence columns. Fluss evaluates each group independently. For example, a single write can update the payment
status of an order while leaving a newer shipping status intact.

### Defining a Sequence Group

Declare each sequence group at table creation with a name unique within the table. Names may contain
ASCII letters, digits, and underscores, but cannot start with an underscore or contain consecutive
underscores. In Java, start with `Schema.SequenceGroup.builder(name)` and pass the built group to
`Schema.Builder.sequenceGroup(...)`.

| Flink SQL Option | Type | Default | Java API | Description |
| --- | --- | --- | --- | --- |
| `sequence-group.<name>.sequence-by` | String | Required | `sequenceBy(...)` | Comma-separated sequence columns in comparison order. |
| `sequence-group.<name>.columns` | String | Required | `columns(...)` or `allColumns()` | Comma-separated protected columns or `'*'` for the whole row. |
| `sequence-group.<name>.remove-record-on-delete` | Boolean | `false` | `removeRecordOnDelete(true)` | An accepted delete clears protected columns by default, even for `'*'`. Set to `true` to remove the entire row. |

In this example, `pay_time` protects `pay_status`, and `ship_time` protects `ship_status`:

<Tabs>
<TabItem value="flink-sql" label="Flink SQL" default>

```sql
CREATE TABLE orders (
    order_id    BIGINT,
    pay_status  STRING,
    pay_time    BIGINT,
    ship_status STRING,
    ship_time   BIGINT,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'sequence-group.payment.sequence-by' = 'pay_time',
    'sequence-group.payment.columns' = 'pay_status',
    'sequence-group.shipping.sequence-by' = 'ship_time',
    'sequence-group.shipping.columns' = 'ship_status'
);
```

</TabItem>
<TabItem value="java-client" label="Java API">

```java
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.types.DataTypes;

Schema schema = Schema.newBuilder()
        .column("order_id", DataTypes.BIGINT())
        .column("pay_status", DataTypes.STRING())
        .column("pay_time", DataTypes.BIGINT())
        .column("ship_status", DataTypes.STRING())
        .column("ship_time", DataTypes.BIGINT())
        .primaryKey("order_id")
        .sequenceGroup(Schema.SequenceGroup.builder("payment")
                .sequenceBy("pay_time").columns("pay_status").build())
        .sequenceGroup(Schema.SequenceGroup.builder("shipping")
                .sequenceBy("ship_time").columns("ship_status").build())
        .build();
```

</TabItem>
</Tabs>

The following writes show how each group advances independently:

```sql
INSERT INTO orders VALUES (1, 'paid', 100, 'shipped', 100);

-- pay_time moves forward while ship_time falls behind,
-- so only the payment columns take the incoming values
INSERT INTO orders VALUES (1, 'refunded', 200, 'lost', 99);
SELECT * FROM orders;
-- Output:
+----------+------------+----------+-------------+-----------+
| order_id | pay_status | pay_time | ship_status | ship_time |
+----------+------------+----------+-------------+-----------+
| 1        | refunded   | 200      | shipped     | 100       |
+----------+------------+----------+-------------+-----------+

-- the shipping group catches up on its own, leaving the payment columns untouched
INSERT INTO orders VALUES (1, 'stale', 2, 'delivered', 300);
SELECT * FROM orders;
-- Output:
+----------+------------+----------+-------------+-----------+
| order_id | pay_status | pay_time | ship_status | ship_time |
+----------+------------+----------+-------------+-----------+
| 1        | refunded   | 200      | delivered   | 300       |
+----------+------------+----------+-------------+-----------+
```

### Composite Sequence Columns

Naming more than one sequence column declares a composite sequence key. The columns are compared in the declared
order, and the first one that differs decides:

```sql title="Flink SQL"
CREATE TABLE T (
    k     INT,
    v     STRING,
    epoch INT,
    ts    BIGINT,
    PRIMARY KEY (k) NOT ENFORCED
) WITH (
    'sequence-group.events.sequence-by' = 'epoch,ts',
    'sequence-group.events.columns' = 'v'
);
```

### Whole-Row Sequence Group

Use one group when all values for a key advance together. `'*'` protects every column except the
primary key, auto-increment columns and the sequence columns themselves. The sequence advances
with each accepted update. A table can start with just a key and a sequence column.

```sql title="Flink SQL"
CREATE TABLE orders (
    id BIGINT PRIMARY KEY NOT ENFORCED, ts BIGINT, status STRING
) WITH (
    'sequence-group.events.sequence-by' = 'ts',
    'sequence-group.events.columns' = '*'
);
ALTER TABLE orders ADD region STRING;
```

```java title="Java API"
Schema schema = Schema.newBuilder()
        .column("id", DataTypes.BIGINT())
        .column("ts", DataTypes.BIGINT())
        .column("status", DataTypes.STRING())
        .primaryKey("id")
        .sequenceGroup(Schema.SequenceGroup.builder("events")
                .sequenceBy("ts").allColumns().build())
        .build();
```

The whole-row group must be the table's only group. `ALTER TABLE ADD COLUMN` automatically
includes new business columns. In this example, a stale write from a writer using the old schema
leaves `region` unchanged. An accepted full-row write from that writer sets `region` to `NULL`.
An explicit partial write that includes `ts` must also include `status` and `region`.

By default, `table.delete.behavior = 'allow'` and `remove-record-on-delete = false`. An accepted
delete clears `status` and `region` but retains the key and sequence. To match the `versioned`
default, set `'table.delete.behavior' = 'ignore'`. To physically remove the row and its sequence,
keep `allow` and set `'sequence-group.events.remove-record-on-delete' = 'true'`.

### Update Behavior

- A group takes the incoming values when its sequence columns are **not older** than the stored ones. Equal sequences
  advance, so a replayed record still refreshes the group.
- A group whose incoming sequence columns are **all NULL** carries no order information and is skipped.
  If the first write targets only skipped groups besides the primary key, Fluss inserts no row and emits no changelog.
  If another group advances or the write targets an ungrouped non-key column, Fluss inserts the row with NULLs
  for the skipped fields. When all sequence columns of a group are nullable, its protected columns must also be nullable.
- If no targeted non-key column advances, Fluss leaves the existing row and its TTL unchanged and emits no row-level changelog.
- NULL orders before every value, so a stored NULL is the oldest sequence.
- A sequence column is arbitrated by the very group it orders, keeping its value in step with the columns it
  protects.
- In WAL mode, a full-row write with sequence groups still reads the previous value to compare sequences.
  The first accepted write for a new key emits an INSERT.
- `ALTER TABLE ADD COLUMN` is supported. With explicit column lists, newly added columns do not
  belong to a sequence group: a full-row upsert from a writer using an older schema sets newly added
  columns to `NULL`, even if every sequence group rejects the update (and for a new key, this can
  insert a row with all non-key columns set to `NULL`); use a partial update to preserve columns
  outside the writer's target list. With a whole-row sequence group (`columns = '*'`), newly added
  business columns are protected automatically, so stale writes leave them unchanged while accepted
  full-row writes from an older schema set them to `NULL`.

### Delete Behavior

When targeting sequence groups, `DELETE` compares sequence columns just like an update:

- **Per-group clear (default)**: Each accepted group clears its protected columns to `NULL` and stores the incoming
  sequence values to block older writes from resurrecting the cleared columns. Rejected groups and ungrouped
  columns stay unchanged (use a partial delete targeting only ungrouped columns to clear them unconditionally).
  A delete for a missing key or with no accepted sequence group emits no changelog and leaves state and TTL unchanged.
  `CREATE TABLE` rejects `NOT NULL` protected columns when `table.delete.behavior` is `allow` (the default)
  and `remove-record-on-delete` is not enabled for the group.
  Make the column nullable, enable `remove-record-on-delete`, or set `table.delete.behavior` to `ignore` or `disable`.
- **Whole-row removal**: Set `'sequence-group.<name>.remove-record-on-delete' = 'true'` on a
  declared group to physically remove the entire row whenever that group accepts a delete, even if another group
  rejects it. Physical deletion leaves no tombstone or stored sequence, so a later out-of-order write can recreate
  the row.

Flink SQL `DELETE` statements follow the same rule: without `remove-record-on-delete`, matching rows retain
their keys and sequence values, with protected columns cleared to `NULL` rather than the rows being removed.

<Tabs>
<TabItem value="flink-sql" label="Flink SQL" default>

```sql
-- Deleting the order group removes the entire row when order_ts is accepted;
-- deleting the payment group clears only pay_status and retains pay_time.
CREATE TABLE orders (
    order_id     BIGINT,
    order_status STRING,
    order_ts     BIGINT,
    pay_status   STRING,
    pay_time     BIGINT,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'sequence-group.orders.sequence-by' = 'order_ts',
    'sequence-group.orders.columns' = 'order_status',
    'sequence-group.orders.remove-record-on-delete' = 'true',
    'sequence-group.payment.sequence-by' = 'pay_time',
    'sequence-group.payment.columns' = 'pay_status'
);
```

</TabItem>
<TabItem value="java-client" label="Java API">

```java
Schema schema = Schema.newBuilder()
        .column("order_id", DataTypes.BIGINT())
        .column("order_status", DataTypes.STRING())
        .column("order_ts", DataTypes.BIGINT())
        .column("pay_status", DataTypes.STRING())
        .column("pay_time", DataTypes.BIGINT())
        .primaryKey("order_id")
        .sequenceGroup(Schema.SequenceGroup.builder("orders")
                .sequenceBy("order_ts")
                .columns("order_status")
                .removeRecordOnDelete(true)
                .build())
        .sequenceGroup(Schema.SequenceGroup.builder("payment")
                .sequenceBy("pay_time").columns("pay_status").build())
        .build();
```

</TabItem>
</Tabs>

### Correcting Values with Flink SQL

Flink rejects an `UPDATE` during planning if its `SET` clause assigns any sequence or protected column.
The entire statement fails, even if it also assigns ungrouped columns. You can still update ungrouped
non-key columns and refer to grouped columns in `WHERE`.

To correct a group, use a partial-column `INSERT INTO` with the primary key and **all** columns in that
group. Supply an equal or newer sequence. If the stored sequence is `NULL`, supply a non-null value.
To correct the payment status in the [original example](#defining-a-sequence-group) without changing the
shipping details, reuse `pay_time = 200`.

```sql
INSERT INTO orders (order_id, pay_status, pay_time) VALUES (1, 'paid', 200);
```

To lower an erroneously high sequence, you must first remove the stored sequence. By default, `DELETE`
retains it. If the table allows deletes and a group that accepts the delete was defined with
`'sequence-group.<name>.remove-record-on-delete' = 'true'`, the delete removes the
entire row. Save the full row before deleting it, then reinsert all columns with the corrected sequence.
Coordinate with other writers because the delete and insert are separate operations.

### Limitations

Only the [Default Merge Engine](../merge-engines/default.md) supports sequence groups, for both full-row and
partial-column writes. Fluss rejects sequence groups on Log Tables and on Primary Key Tables that use
`first_row`, `versioned`, or `aggregation`.

In the Java API, Fluss rejects raw `sequence-group.<name>.*`
custom properties. Sequence groups cannot be added, changed, or removed with `ALTER TABLE SET` or
`ALTER TABLE RESET`. BulkLoad is not supported for tables with sequence groups. A partial update
must target all sequence and protected columns of each group or none of them.

Fluss ignores a delete for a missing key and stores neither a tombstone nor a sequence value.
A later out-of-order write with an older sequence can therefore insert the row.

When `table.datalake.enabled` is `true`, Fluss applies sequence groups on the write path before
emitting the changelog. The lake table receives the merged results without a separate sequence group
configuration. `ENABLE FLUSS ON LAKE TABLE` does not yet support adopting existing Paimon tables
configured with `sequence-group`.

Flink SQL uses comma-separated lists for sequence and protected columns. The Flink catalog cannot
represent names containing a comma or leading or trailing whitespace. The literal name `*` is
valid in `sequence-by` but cannot be listed as an explicit protected column in `columns`.
Use `'*'` alone for a whole-row group and do not declare other groups alongside it.
In Java, `columns("*")` names a literal column; use `allColumns()` for whole-row protection.

A table is rejected at creation when:

- a sequence group name is invalid, or the Java API declares the same group name twice within the table
  (in Flink SQL, repeating a `WITH` option key for the same group silently overwrites its earlier value);
- a sequence or protected column doesn't exist in the schema;
- a sequence column isn't a comparable scalar. Supported types are `BOOLEAN`,
  `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL`, `CHAR`, `STRING`, `BINARY`, `BYTES`,
  `DATE`, `TIME`, `TIMESTAMP`, and `TIMESTAMP_LTZ`. `ARRAY`, `MAP`, `ROW`, and `VARIANT` are not supported;
- a primary key or auto-increment column is used as a sequence or protected column;
- a sequence column is also a protected column;
- all sequence columns in a group are nullable, but a protected column in that group is `NOT NULL`;
- a column is listed more than once within a group or belongs to multiple groups;
- a protected column is `NOT NULL` when `table.delete.behavior` is `allow` (the default) and
  `remove-record-on-delete` is not enabled.

### Upgrade and Compatibility

:::warning

Upgrade all TabletServers and the CoordinatorServer before declaring sequence groups. Older servers
must not serve tables with sequence groups, including after a rollback.

Newer clients reject creating tables with sequence groups against an older CoordinatorServer rather than
silently dropping group metadata. All sequence groups require `CREATE_TABLE` v2. Conditional deletes reuse
the per-record mutation types in `PUT_KV` v4 but require upgraded TabletServers. Older v4 TabletServers
reject conditional deletes with `InvalidKvMutationException`. Upgrade writers as well: older clients
send unconditional deletes without sequence values.
Tables without sequence groups are unaffected.

:::

## Merge Engines

The **Merge Engine** in Fluss is a core component designed to efficiently handle and consolidate data updates for Primary Key Tables.
It offers users the flexibility to define how incoming data records are merged with existing records sharing the same primary key.
However, users can specify a different merge engine to customize the merging behavior according to their specific use cases.

The following merge engines are supported:

1. [Default Merge Engine (LastRow)](/table-design/merge-engines/default.md)
2. [FirstRow Merge Engine](/table-design/merge-engines/first-row.md)
3. [Versioned Merge Engine](/table-design/merge-engines/versioned.md) (Deprecated) — use a [whole-row sequence group](#whole-row-sequence-group).
4. [Aggregation Merge Engine](/table-design/merge-engines/aggregation.md)

## Skip Unchanged Upserts

Set `'table.upsert.skip-unchanged' = 'true'` to avoid redundant KV state writes and changelog records
when an upsert produces the same serialized row as the stored value. The option defaults to `false`.
The [default merge engine](/table-design/merge-engines/default.md) still produces the complete candidate
row, including for [partial updates](#partial-update). Fluss skips the write and emits no changelog only
when the candidate and stored row have the same schema ID and identical serialized row bytes. Otherwise,
it stores the candidate and emits the normal changelog records.

This can reduce KV writes and changelog volume when upstream data is replayed or retried with the same
encoding. It compares representations, not logical field values: a different schema ID, floating-point
encoding, or map entry order causes a normal update even if the rows represent the same values. A row
written under an older schema is not treated as equal to a candidate written under a newer schema.

| Stored row | Incoming operation | Result |
|------------|--------------------|--------|
| Absent | Insert/upsert | Store the incoming row and emit an insert changelog |
| Present | Candidate has the same schema ID and row bytes | Keep the stored row and emit no changelog |
| Present | Candidate has a different schema ID or row bytes | Store the candidate and emit the normal update changelog |
| Present | Full-row delete | Delete the row and emit a delete changelog |
| Absent | Full-row delete | No-op and emit no changelog |

These delete results assume `table.delete.behavior = 'allow'` (the default). With `ignore`, Fluss skips
deletes; with `disable`, it rejects them. For a partial update, Fluss merges the incoming fields into
a complete candidate row before comparing it with the stored row. A partial delete removes the whole
row if all non-target columns are null. Otherwise, it clears the target columns and suppresses the
update only when the resulting candidate has the same schema ID and row bytes as the stored row.

This option performs duplicate suppression, not version ordering. Replaying a historical row whose
bytes differ from the current value still updates the row.

The option is supported only for primary key tables with no `table.merge-engine` setting and
`'table.changelog.image' = 'FULL'` (the default). It cannot be combined with `table.kv.ttl`.
Like other tables without a merge engine, it does not support `MergeMode.OVERWRITE` writes;
the server rejects them while this option is enabled. Set the option when creating the table;
it cannot be changed with `ALTER TABLE`. Both processing-time and event-time row-level TTL are
rejected. With processing-time TTL, skipping a write would prevent the row expiration time from
refreshing. `WAL` image mode is rejected because finding unchanged values requires a stored-row
lookup, removing the full-row WAL write optimization.

In the required `FULL` changelog image mode, each upsert already looks up the existing value while
holding the write lock. When a row exists, this option also compares its schema ID and bytes with
the complete candidate row. The comparison adds cost even to updates that change the row. Measure
throughput and latency with your workload before enabling it on a write-heavy table.
For a historical partition, if the previous row is found only in the lake and matches the candidate,
the skipped write leaves no local copy. Repeated identical writes may therefore repeat the lake lookup.

For example:

```sql title="Flink SQL"
CREATE TABLE T (
    k INT,
    v STRING,
    PRIMARY KEY (k) NOT ENFORCED
) WITH (
    'table.upsert.skip-unchanged' = 'true'
);

INSERT INTO T VALUES (1, 'v1');
-- The same schema ID and serialized row bytes: no changelog is emitted.
INSERT INTO T VALUES (1, 'v1');
-- Different row bytes: a normal update changelog is emitted.
INSERT INTO T VALUES (1, 'v2');
```

## Change Data Feed

Fluss automatically captures row-level changes (inserts, updates, and deletes) on Primary Key Tables, making this **change data** available for downstream consumption. This capability, commonly known as **Change Data Feed**, enables powerful use cases such as:

- **Real-time data synchronization** to downstream systems
- **Incremental ETL pipelines** that process only changed data
- **Audit logging** and compliance tracking
- **Event-driven architectures** with change notifications

### Accessing Change Data via Virtual Tables

Fluss provides two virtual tables to consume change data in different formats:

| Virtual Table | Description |
|---------------|-------------|
| [`$changelog`](/table-design/virtual-tables.md#changelog-table) | Raw changelog stream with `insert`, `update_before`, `update_after`, and `delete` change types |
| [`$binlog`](/table-design/virtual-tables.md#binlog-table) | Binlog format with `before` and `after` row images in a single record |

### Example: Observing Change Data

Consider the following primary key table in Fluss:

```sql title="Flink SQL"
CREATE TABLE T
(
    k  INT,
    v1 DOUBLE,
    v2 STRING,
    PRIMARY KEY (k) NOT ENFORCED
);
```

If the data written to the Primary Key Table is
sequentially `+I(1, 2.0, 'apple')`, `+I(1, 4.0, 'banana')`, `-D(1, 4.0, 'banana')`, then the following change data will
be generated. For example, the following Flink SQL statements illustrate this behavior:

```sql title="Flink SQL"
-- set to batch mode to execute DELETE and INSERT statements
SET execution.runtime-mode = batch;

-- insert to records with the same primary key k=1
INSERT INTO T (k, v1, v2) VALUES (1, 2.0, 'apple');
INSERT INTO T (k, v1, v2) VALUES (1, 4.0, 'banana');

-- delete the record with primary key k=1
DELETE FROM T WHERE k = 1;
```

#### Using `$changelog`

Query the changelog virtual table to see all row-level changes with metadata:

```sql title="Flink SQL"
SET execution.runtime-mode = streaming;
SELECT * FROM T$changelog;
```

```
+---------------+-------------+---------------------+---+-----+--------+
| _change_type  | _log_offset | _commit_timestamp   | k | v1  | v2     |
+---------------+-------------+---------------------+---+-----+--------+
| insert        |           0 | 2024-01-15 10:30:00 | 1 | 2.0 | apple  |
| update_before |           1 | 2024-01-15 10:35:00 | 1 | 2.0 | apple  |
| update_after  |           2 | 2024-01-15 10:35:00 | 1 | 4.0 | banana |
| delete        |           3 | 2024-01-15 10:40:00 | 1 | 4.0 | banana |
+---------------+-------------+---------------------+---+-----+--------+
4 rows in set
```

#### Using `$binlog`

Query the binlog virtual table to see changes with before and after row images:

```sql title="Flink SQL"
SET execution.runtime-mode = streaming;
SELECT * FROM T$binlog;
```

```
+--------------+-------------+---------------------+---------------------+---------------------+
| _change_type | _log_offset | _commit_timestamp   | before              | after               |
+--------------+-------------+---------------------+---------------------+---------------------+
| insert       |           0 | 2024-01-15 10:30:00 | NULL                | (1, 2.0, apple)     |
| update       |           2 | 2024-01-15 10:35:00 | (1, 2.0, apple)     | (1, 4.0, banana)    |
| delete       |           3 | 2024-01-15 10:40:00 | (1, 4.0, banana)    | NULL                |
+--------------+-------------+---------------------+---------------------+---------------------+
3 rows in set
```

For detailed schema information, change types, and startup mode options, see the [Virtual Tables](/table-design/virtual-tables.md) documentation.

## Auto-Increment Column

In Fluss, the auto increment column is a feature that automatically generates a unique numeric value, commonly used to create unique identifiers for each row of data.
Each time a new record is inserted, the auto increment column automatically assigns an incrementing value, eliminating the need for manually specifying the number.

One application scenario of the auto-increment column is to accelerate the counting of distinct values in a high-cardinality column:
an auto-increment column can be used to represent the unique value column in a dictionary.
Compared to directly counting distinct STRING values, counting distinct integer values of the auto-increment column can sometimes improve the query speed by several times or even tens of times.

Furthermore, Fluss provides native support for RoaringBitmap-based aggregations through the built-in `rbm32` and `rbm64` aggregation functions, available in the [Aggregation Merge Engine](/docs/table-design/merge-engines/aggregation.md).
These functions are optimized to work seamlessly with auto-incremented integer columns. A typical usage pattern involves creating a dictionary table that maps raw identifiers (e.g., strings or sparse IDs) to compact, dense integer IDs via an auto-increment column.
These dense IDs are then aggregated into a RoaringBitmap using `rbm32` (for 32-bit IDs) or `rbm64` (for 64-bit IDs), enabling highly efficient count-distinct computations both in storage and during query execution.

### Basic features

#### Uniqueness

Fluss guarantees table-wide uniqueness for values it generates in the auto-increment column.

#### Monotonicity
In order to improve the performance of allocating auto-incremented IDs, each table bucket on TabletServers caches some auto-incremented IDs locally.
In this situation, Fluss cannot guarantee that the values for the auto-increment column are strictly monotonic globally.
It can only be ensured that the values roughly increase in chronological order.

:::note
The number of auto-incremented IDs cached by the TabletServers is controlled by the table property `table.auto-increment.cache-size`,
which defaults to 100,000. A larger cache size can enhance the performance of auto-incremented ID allocation but may result in
less monotonic values in the auto-increment column. You can configure different cache sizes for different tables based on your specific requirements.
However, this property cannot be modified after the table has been created.
:::

For example, create a table named `uid_mapping` with 2 buckets and insert five rows of data as follows:

```sql title="Flink SQL"
CREATE TABLE uid_mapping (
  user_id STRING,
  uid BIGINT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'auto-increment.fields' = 'uid',
  'bucket.num' = '2'
);
```

```sql title="Flink SQL"
INSERT INTO uid_mapping (user_id) VALUES
  ('user1'), ('user2'), ('user3'), ('user4'), ('user5');
```

The auto-incremented IDs in the table `uid_mapping` do not monotonically increase, because the two table buckets cache auto-incremented IDs, [1, 100000] and [100001, 200000], respectively.

```sql title="Flink SQL"
SELECT * FROM uid_mapping LIMIT 10;
```

The result may look like this:

```
+---------+--------+
| user_id |    uid |
+---------+--------+
|   user1 | 100001 |
|   user2 | 100002 |
|   user4 | 100003 |
|   user3 |      1 |
|   user5 |      2 |
+---------+--------+
```

### Limits
- Auto-increment columns can only be used in primary key tables.
- Explicitly specifying values for the auto-increment column is not allowed. The value for an auto-increment column can only be implicitly assigned.
- A table can have only one auto-increment column.
- The auto-increment column must be of type `INT` or `BIGINT`.
- Fluss does not support specifying the starting value and step size for the auto-increment column.

### Building Dictionary Tables with Lookup Join

By combining auto-increment columns with the `lookup.insert-if-not-exists` option in Flink Lookup Join, you can automatically build dictionary tables during stream processing — when a lookup key is not found, Fluss inserts a new row and assigns an auto-incremented ID automatically. This is especially useful for mapping high-cardinality string identifiers to compact integer IDs for efficient aggregation. For details and examples, see [Lookup Join - Insert If Not Exists](engine-flink/lookups.md#insert-if-not-exists).


## Secondary Indexes

Declare a [secondary index](../secondary-indexes.md) when creating a primary key table to look up
rows by other columns across buckets and partitions.

## Data Queries

For primary key tables, Fluss supports various kinds of querying abilities.

### Reads

For a primary key table, the default read method is a full snapshot followed by incremental data. First, the
snapshot data of the table is consumed, followed by the changelog data of the table.

It is also possible to only consume the changelog data of the table. For more details, please refer to the [Flink Reads](/engine-flink/reads.md)

### Lookup

Fluss primary key table can lookup data by the primary keys. If the key exists in Fluss, lookup will return a unique row. It is always used in [Flink Lookup Join](/engine-flink/lookups.md#lookup).

### Prefix Lookup

Fluss primary key table can also do prefix lookup by the prefix subset primary keys. Unlike lookup, prefix lookup
will scan data based on the prefix of primary keys and may return multiple rows. It is always used in [Flink Prefix Lookup Join](/engine-flink/lookups.md#prefix-lookup).
