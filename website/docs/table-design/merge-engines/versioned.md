---
sidebar_label: Versioned
title: Versioned Merge Engine
sidebar_position: 4
---

# Versioned Merge Engine

The **Versioned Merge Engine** enables data updates based on version numbers or event timestamps. It ensures that only the row with the highest version number (or event timestamp) for a given primary key is retained. This mechanism is particularly useful for deduplicating or merging out-of-order data while guaranteeing eventual consistency with the upstream source.

With `'table.merge-engine' = 'versioned'`, the server inserts the first row for a key, replaces it when a higher version arrives, and ignores lower versions. A `NULL` version compares as the minimum value of the version column's type.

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


### Equal Versions

Set `table.merge-engine.versioned.update-on-equal` when creating a `versioned` table to choose how to handle equal versions, including two `NULL` versions:

- `true` (default): The incoming row replaces the existing row.
- `false`: The server keeps the row it already stores for the key and emits no change for the incoming row. Only a strictly higher version replaces the stored row.

This option can only be configured at table creation time and cannot be altered later.

```sql title="Flink SQL"
CREATE TABLE VERSIONED_KEEP_EXISTING (
    a INT NOT NULL PRIMARY KEY NOT ENFORCED,
    b STRING,
    ts BIGINT
) WITH (
    'table.merge-engine' = 'versioned',
    'table.merge-engine.versioned.ver-column' = 'ts',
    'table.merge-engine.versioned.update-on-equal' = 'false'
);

INSERT INTO VERSIONED_KEEP_EXISTING (a, b, ts) VALUES (1, 'v1', 1000);
-- Equal version is ignored; the stored row remains (1, 'v1', 1000).
INSERT INTO VERSIONED_KEEP_EXISTING (a, b, ts) VALUES (1, 'v1_retry', 1000);
-- Strictly higher version updates the stored row to (1, 'v2', 2000).
INSERT INTO VERSIONED_KEEP_EXISTING (a, b, ts) VALUES (1, 'v2', 2000);
```

## Example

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


-- insert data with ts = 1000, update will be made by default
INSERT INTO VERSIONED (a, b, ts) VALUES (1, 'v1_updated', 1000);
SELECT * FROM VERSIONED WHERE a = 1;
-- Output
-- +---+------------+------+
-- | a | b          | ts   |
-- +---+------------+------+
-- | 1 | v1_updated | 1000 |
-- +---+------------+------+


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
