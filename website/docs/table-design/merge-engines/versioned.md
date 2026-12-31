---
sidebar_label: Versioned
title: Versioned Merge Engine
sidebar_position: 4
---

# Versioned Merge Engine

:::warning Deprecated
Fluss 1.1 deprecates `versioned` in favor of the default merge engine with a
[whole-row sequence group](../table-types/pk-table.md#whole-row-sequence-group).
Existing `versioned` tables remain fully supported, and you can still create new ones.
Fluss does not automatically rewrite their schemas.
:::

## Migrating to a Whole-Row Sequence Group

For a new table, omit `table.merge-engine` and use the old version column as the sequence.
The examples explicitly ignore deletes to preserve the Versioned default.

```sql title="Flink SQL"
-- Before
CREATE TABLE orders_old (id BIGINT PRIMARY KEY NOT ENFORCED, ts BIGINT, status STRING)
WITH ('table.merge-engine' = 'versioned', 'table.merge-engine.versioned.ver-column' = 'ts');

-- After
CREATE TABLE orders_new (id BIGINT PRIMARY KEY NOT ENFORCED, ts BIGINT, status STRING)
WITH ('sequence-group.events.sequence-by' = 'ts', 'sequence-group.events.columns' = '*',
      'table.delete.behavior' = 'ignore');
```

```java title="Java API"
Schema schema = Schema.newBuilder().column("id", DataTypes.BIGINT())
        .column("ts", DataTypes.BIGINT()).column("status", DataTypes.STRING())
        .primaryKey("id").build();

// Before
TableDescriptor before = TableDescriptor.builder().schema(schema).distributedBy(1)
        .property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.VERSIONED)
        .property(ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN, "ts").build();

// After
Schema ordered = Schema.newBuilder().fromSchema(schema)
        .sequenceGroup(Schema.SequenceGroup.builder("events")
                .sequenceBy("ts").allColumns().build()).build();
TableDescriptor after = TableDescriptor.builder().schema(ordered).distributedBy(1)
        .property(ConfigOptions.TABLE_DELETE_BEHAVIOR, DeleteBehavior.IGNORE).build();
```

### Migration Caveats

- **First write:** Versioned accepts a first row with a `NULL` version. A whole-row group skips
  an all-`NULL` sequence and inserts no row.
- **Deletes:** Versioned defaults to `ignore` and forbids `allow`. The default merge engine uses
  `allow` and `remove-record-on-delete = false`, so an accepted delete clears business columns
  and retains the sequence. This requires nullable business columns. To ignore or reject deletes
  instead, set `table.delete.behavior` to `ignore` or `disable`, respectively. To remove the row, keep `allow` and set
  `'sequence-group.events.remove-record-on-delete' = 'true'`. Regardless of delete policy,
  nullable business columns are required if all sequence columns are nullable.
- **Ordering and corrections:** Sequence groups support all comparable scalar types, a superset of
  Versioned's types. Flink SQL `UPDATE` cannot change grouped columns. Use an `INSERT` with an
  equal or higher sequence as described in [Correcting Values](../table-types/pk-table.md#correcting-values-with-flink-sql).

## Versioned Merge Engine Behavior

The **Versioned Merge Engine** enables data updates based on version numbers or event timestamps. It ensures that only the row with the highest version number (or event timestamp) for a given primary key is retained. This mechanism is particularly useful for deduplicating or merging out-of-order data while guaranteeing eventual consistency with the upstream source.

By setting `'table.merge-engine' = 'versioned'`, users can update data based on a configured version column. Updates are performed when the latest value of the specified field is greater than or equal to the stored value. If the incoming value is less than the stored value or is null, no update will occur.

This feature is especially valuable as a replacement for [Deduplication](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/deduplication/) transformations in streaming computations. It simplifies workflows, reduces complexity, and improves overall efficiency.


:::note
When using the `versioned` merge engine, keep the following limitations in mind:
- **`UPDATE` and `DELETE` statements are not supported.**
- **Partial updates are not supported.**
- **`UPDATE_BEFORE` and `DELETE` changelog events are ignored automatically.**
:::

### Version Column

The version column is a column in the table that stores the version number (or event timestamp) of the data record.
When enabling the versioned merge engine, the version column must be explicitly specified using the property:

```sql
'table.merge-engine' = 'versioned',
'table.merge-engine.versioned.ver-column' = '<column_name>'
```

The version column can be of the following data types:
- `INT`
- `BIGINT`
- `TIMESTAMP`
- `TIMESTAMP(p)` (with precision)
- `TIMESTAMP_LTZ` (timestamp with local time zone)
- `TIMESTAMP_LTZ(p)` (timestamp with local time zone and precision)


## Example:

```sql title="Flink SQL"
CREATE TABLE VERSIONED (
    a INT NOT NULL PRIMARY KEY NOT ENFORCED,
    b STRING, 
    ts BIGINT
 ) WITH (
    'table.merge-engine' = 'versioned',
    'table.merge-engine.versioned.ver-column' = 'ts'
);

INSERT INTO VERSIONED (a, b, ts) VALUES (1, 'v1', 1000);

-- insert data with ts < 1000, no update will be made
INSERT INTO VERSIONED (a, b, ts) VALUES (1, 'v2', 999);
SELECT * FROM VERSIONED WHERE a = 1;
-- Output
-- +---+-----+------+
-- | a | b   | ts   |
-- +---+-----+------+
-- | 1 | v1  | 1000 |
-- +---+-----+------+


-- insert data with ts > 1000, update will be made
INSERT INTO VERSIONED (a, b, ts) VALUES (1, 'v3', 2000);
SELECT * FROM VERSIONED WHERE a = 1;
-- Output
-- +---+-----+------+
-- | a | b   | ts   |
-- +---+-----+------+
-- | 1 | v3  | 2000 |
-- +---+-----+------+

-- insert data with ts = null, no update will be made
INSERT INTO VERSIONED (a, b, ts) VALUES (1, 'v4', CAST(null as BIGINT));
SELECT * FROM VERSIONED WHERE a = 1;
-- Output
-- +---+-----+------+
-- | a | b   | ts   |
-- +---+-----+------+
-- | 1 | v3  | 2000 |
-- +---+-----+------+
```
