---
title: "Variant Type"
sidebar_position: 3
description: "Store semi-structured events in Fluss, read them with Flink SQL, and project top-level fields with the Fluss Java client."
---

# Variant Type

Use `VARIANT` to store values that vary in type or structure across rows.
For example, keep the event ID and type in regular columns and store a view's
referring page or a purchase's quantity in `payload`. You can add attributes
without changing the table schema.

| Goal | How to do it |
| --- | --- |
| Write JSON and read complete values | Use [Flink SQL](#read-and-write-with-flink-sql) with the Flink 2.2 or 2.3 connector. |
| Access a field in SQL | Use [bracket access in Flink 2.3](#read-fields-in-flink-23). Flink evaluates the expression after reading the column. |
| Reduce the bytes fetched for a few fields | Enable [automatic shredding](#automatic-shredding) on the writer and request [field projections in the Fluss Java client](#projecting-variant-fields-in-java-log-scans). |

## Supported tables

- Log tables and primary key tables support `VARIANT` in value columns.
  Primary keys, bucket keys, partition keys, and secondary indexes cannot contain `VARIANT`.
- Set `table.log.format` to `ARROW` (default) or `COMPACTED`. Primary key tables
  also require `table.kv.format` to be `COMPACTED`. These [format requirements](../data-formats.md)
  also apply to `VARIANT` inside `ROW`, `ARRAY`, and `MAP`.
- Only `ARROW` log tables support [automatic shredding](#automatic-shredding).

For lake storage, see [Paimon type mapping](../../streaming-lakehouse/datalake-formats/paimon.md#data-type-mapping)
for connector versions, file formats, and read limitations.

## Read and write with Flink SQL

Use the Flink 2.2 or 2.3 connector and [create a Fluss catalog](../../engine-flink/getting-started.md#creating-a-catalog).
The examples use the `fluss_catalog` catalog and the `fluss` database.
Run the queries in batch mode after the insert finishes.

| Operation | Flink SQL expression | Flink version |
| --- | --- | --- |
| Parse JSON and fail on invalid input | `PARSE_JSON(json_text)` | 2.2 and 2.3 |
| Return SQL `NULL` on invalid input | `TRY_PARSE_JSON(json_text)` | 2.2 and 2.3 |
| Test whether the column value is SQL `NULL` | `payload IS NULL` | 2.2 and 2.3 |
| Access a top-level field | `payload['item_id']` | 2.3 |
| Access a nested field | `payload['source']['page_id']` | 2.3 |
| Serialize a Variant value as JSON text | `JSON_STRING(payload)` | 2.3 |

See the Apache Flink Variant functions for
[Flink 2.2](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/functions/systemfunctions/#variant-functions)
and [Flink 2.3](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/functions/built-in-functions/#variant-functions).

### Create a log table

```sql
CREATE TABLE fluss_catalog.fluss.product_events (
    event_id INT,
    event_type STRING,
    payload VARIANT
) WITH (
    'bucket.num' = '3',
    'table.log.format' = 'ARROW'
);
```

### Write JSON data

The `OPTIONS` hint enables automatic shredding for this insert. To enable it for
subsequent writers by default, put the same option in the table's `WITH` clause.

```sql
INSERT INTO fluss_catalog.fluss.product_events
/*+ OPTIONS('client.writer.variant.shredding.enabled' = 'true') */
SELECT event_id, event_type, PARSE_JSON(json_text)
FROM (VALUES
    (1, 'view',     '{"item_id":101,"source":{"page_id":8}}'),
    (2, 'purchase', '{"item_id":101,"quantity":2}'),
    (3, 'purchase', '{"item_id":102,"quantity":null}'),
    (4, 'view',     CAST(NULL AS STRING))
) AS events(event_id, event_type, json_text);
```

The writer needs at least 1,000 rows by default before it can start shredding.
The four sample rows let you verify query results without shredding.

### Read complete values

```sql
SELECT event_id, payload, payload IS NULL AS is_sql_null
FROM fluss_catalog.fluss.product_events;
```

Only event 4 has a SQL `NULL` payload. Event 3 contains an object with
an explicit JSON `null` for `quantity`.

### Read fields in Flink 2.3

Bracket access returns another `VARIANT`, so you can chain it to access nested
fields. Flink 2.3 does not support a direct cast from `VARIANT` to `BIGINT` or
`STRING`. Use `JSON_STRING` to turn the result into JSON text. The following
query distinguishes a missing field from an explicit JSON `null`.

```sql
SELECT event_id,
       payload['item_id'] AS item_id,
       payload['source']['page_id'] AS page_id,
       JSON_STRING(payload['quantity']) AS quantity_json,
       payload['quantity'] IS NULL AS quantity_is_sql_null
FROM fluss_catalog.fluss.product_events;
```

The rows can arrive in any order. Quotation marks in the `quantity_json` column
below identify SQL strings.

| event_id | item_id | page_id | quantity_json | quantity_is_sql_null |
| --- | --- | --- | --- | --- |
| 1 | 101 | 8 | SQL `NULL` | `TRUE` |
| 2 | 101 | SQL `NULL` | `"2"` | `FALSE` |
| 3 | 102 | SQL `NULL` | `"null"` | `FALSE` |
| 4 | SQL `NULL` | SQL `NULL` | SQL `NULL` | `TRUE` |

:::note[Field projection in Flink SQL]
Flink 2.2 and 2.3 do not [push Variant field expressions down to Fluss](https://github.com/apache/fluss/issues/5568).
In Flink 2.3, selecting `payload['item_id']` still reads all of `payload`.
Use the [Java API](#projecting-variant-fields-in-java-log-scans) to skip unrelated shredded fields.
:::

## Projecting Variant fields in Java log scans

Use `projectFields` with a row-based `LogScanner` to select top-level fields.
This scan returns `event_id`, `item_id` as a `BIGINT`, and `quantity` as a
`VARIANT`, in that order.

```java
Scan scan = table.newScan().projectFields(
        ScanProjection.column("event_id"),
        ScanProjection.variantField("payload", "item_id", DataTypes.BIGINT()),
        ScanProjection.variantField("payload", "quantity"));
```

<details>
<summary>Complete Java example for reading all buckets</summary>

Call `ProductEvents.read(connection)` with a [Fluss Java connection](../../apis/java/index.md#initialization).
The scanner reads the sample table from the beginning and continues polling for new events.

```java
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import java.time.Duration;

public class ProductEvents {
    public static void read(Connection connection) throws Exception {
        try (Table table = connection.getTable(TablePath.of("fluss", "product_events"));
                LogScanner scanner = table.newScan()
                        .projectFields(
                                ScanProjection.column("event_id"),
                                ScanProjection.variantField("payload", "item_id", DataTypes.BIGINT()),
                                ScanProjection.variantField("payload", "quantity"))
                        .createLogScanner()) {
            for (int bucket = 0; bucket < table.getTableInfo().getNumBuckets(); bucket++) {
                scanner.subscribeFromBeginning(bucket);
            }
            while (!Thread.currentThread().isInterrupted()) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    InternalRow row = record.getRow();
                    Long itemId = row.isNullAt(1) ? null : row.getLong(1);
                    Variant quantity = row.isNullAt(2) ? null : row.getVariant(2);
                    String value = quantity == null ? "SQL NULL" : quantity.toJson();
                    System.out.println(row.getInt(0) + " " + itemId + " " + value);
                }
            }
        }
    }
}
```

Event 1 prints `1 101 SQL NULL` because `quantity` is missing. Event 3 prints
`3 102 null` because `quantity` contains JSON `null`.

</details>

### When projection saves bytes

If Fluss stores `item_id` and `quantity` separately, remove the `quantity`
projection from the example to let the server skip that field. If you also
request `payload`, the server returns the whole column.

For unshredded data, `COMPACTED` logs, remote files, or servers without field
projection support, the client reads the full value and extracts the requested
fields locally.

### Field names and casts

- Select one top-level field per expression. For nested values, read the parent
  object and call `Variant.getFieldByName()`.
- A missing field returns SQL `NULL`. A raw `VARIANT` preserves JSON `null`.
  Casting that value to a scalar returns SQL `NULL`.
- Invalid casts and overflow return SQL `NULL`. Timestamp casts use UTC and
  respect the target precision.

<details>
<summary>Field name restrictions and supported casts</summary>

Field names must be non-empty and cannot contain `.`, `[`, `]`, or `::`.
To read a key with a reserved character, retrieve the full object and call
`Variant.getFieldByName()`.

You can also write `project("event_id", "payload:item_id::BIGINT", "payload:quantity")`.
If a table column has the same name as a projection expression, the column takes
precedence. Use `projectFields` to select the intended field explicitly.

Java log scans support casts to `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`,
`FLOAT`, `DOUBLE`, `DECIMAL`, `STRING`, `BYTES`, `DATE`, `TIME`, `TIMESTAMP`, and
`TIMESTAMP_LTZ`. Numeric casts to integers truncate toward zero. Objects and
arrays can only be returned as raw Variant values.

</details>

## Automatic shredding

Shredding stores common top-level fields in separate columns.
It is disabled by default. Consider [enabling it on the writer](#write-json-data)
when your objects have many fields and Java readers need only a few.
Shredding adds work to writes and full-column reads.

Fluss keeps fields that it cannot shred in binary form. Reading the full
`VARIANT` column returns the complete value.

### How batches get a layout

Each writer samples rows independently. By default, it samples at least
1,000 rows. A field qualifies if it appears in at least 50% of the rows and
at least 90% of its non-null values share one type. The writer applies its
selection to new batches only.

Only top-level scalar fields are eligible. For example, Fluss can store
`item_id` separately. Flink 2.3 can read `payload['source']['page_id']`,
but Fluss cannot prune `page_id` separately from `source`.

### Writer options

Set `'client.writer.variant.shredding.enabled' = 'true'` in the
[`OPTIONS` hint](#write-json-data) for a single write job. The other settings are optional.

<details>
<summary>Adjust sample size and field selection</summary>

All options below use the prefix `client.writer.variant.shredding.`.

| Option | Default | Effect |
| --- | --- | --- |
| `min-sample-size` | `1000` | Minimum number of rows to sample per writer. Must be positive. |
| `presence-threshold` | `0.5` | Minimum fraction of rows containing the field. |
| `type-consistency-threshold` | `0.9` | Minimum fraction of non-null field values sharing the most common type. |
| `max-fields` | `100` | Maximum fields to split out per Variant column. Set to `0` to disable shredding. |

Both thresholds range from 0 to 1. A field with JSON `null` counts as present
but contributes no type information. A field with only null values cannot be
selected. Different integer widths count as distinct types. Objects, arrays,
decimals, and binary values remain in binary storage.

</details>
