---
title: "Data Types"
sidebar_position: 7
---

# Data Types

Fluss has a rich set of native data types available to users. All the data types of Fluss are as follows:

| DataType                                                        | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
|-----------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| BOOLEAN                                                         | A boolean with a (possibly) three-valued logic of TRUE, FALSE, UNKNOWN.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| TINYINT                                                         | A 1-byte signed integer with values from -128 to 127.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| SMALLINT                                                        | A 2-byte signed integer with values from -32,768 to 32,767.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| INT                                                             | A 4-byte signed integer with values from -2,147,483,648 to 2,147,483,647.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| BIGINT                                                          | An 8-byte signed integer with values from -9,223,372,036,854,775,808 to 9,223,372,036,854,775,807.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| FLOAT                                                           | A 4-byte single precision floating point number.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| DOUBLE                                                          | An 8-byte double precision floating point number.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| CHAR(n)                                                         | A fixed-length character string where n is the number of code points. n must have a value between 1 and Integer.MAX_VALUE (both inclusive).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| STRING                                                          | A variable-length character string.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| DECIMAL(p, s)                                                   | A decimal number with fixed precision and scale where p is the number of digits in a number (=precision) and s is the number of digits to the right of the decimal point in a number (=scale). p must have a value between 1 and 38 (both inclusive). s must have a value between 0 and p (both inclusive).                                                                                                                                                                                                                                                                                                                                                                                          |
| DATE                                                            | A date consisting of year-month-day with values ranging from 0000-01-01 to 9999-12-31. <br/>Compared to the SQL standard, the range starts at year 0000.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| TIME                                                            | A time WITHOUT time zone with no fractional seconds by default. <br/> An instance consists of `hour:minute:second` with up to second precision and values ranging from 00:00:00 to 23:59:59. <br/>Compared to the SQL standard, leap seconds (23:59:60 and 23:59:61) are not supported as the semantics are closer to java.time.LocalTime. A time WITH time zone is not provided.                                                                                                                                                                                                                                                                                                                    |
| TIME(p)                                                         | A time WITHOUT time zone where p is the number of digits of fractional seconds (=precision). p must have a value between 0 and 9 (both inclusive).<br/> An instance consists of `hour:minute:second[.fractional]` with up to nanosecond precision and values ranging from 00:00:00.000000000 to 23:59:59.999999999. <br/>Compared to the SQL standard, leap seconds (23:59:60 and 23:59:61) are not supported as the semantics are closer to java.time.LocalTime. A time WITH time zone is not provided.                                                                                                                                                                                             |
| TIMESTAMP                                                       | A timestamp WITHOUT time zone with 6 digits of fractional seconds by default.<br/> An instance consists of `year-month-day hour:minute:second[.fractional]` with up to microsecond precision and values ranging from 0000-01-01 00:00:00.000000 to 9999-12-31 23:59:59.999999. <br/>Compared to the SQL standard, leap seconds (23:59:60 and 23:59:61) are not supported as the semantics are closer to java.time.LocalDateTime.                                                                                                                                                                                                                                                                     |
| TIMESTAMP(p)                                                    | A timestamp WITHOUT time zone where p is the number of digits of fractional seconds (=precision). p must have a value between 0 and 9 (both inclusive). <br/>An instance consists of `year-month-day hour:minute:second[.fractional]` with up to nanosecond precision and values ranging from 0000-01-01 00:00:00.000000000 to 9999-12-31 23:59:59.999999999.<br/>Compared to the SQL standard, leap seconds (23:59:60 and 23:59:61) are not supported as the semantics are closer to java.time.LocalDateTime.                                                                                                                                                                                       |
| TIMESTAMP_LTZ                                                   | A timestamp WITH local time zone `TIMESTAMP WITH LOCAL TIME ZONE` with 6 digits of fractional seconds by default. <br/>An instance consists of `year-month-day hour:minute:second[.fractional]` zone with up to microsecond precision and values ranging from 0000-01-01 00:00:00.000000 to 9999-12-31 23:59:59.999999. <br/> Compared to the SQL standard, leap seconds (23:59:60 and 23:59:61) are not supported as the semantics are closer to java.time.Instant.                                                                                                                                                                                                                                 |
| TIMESTAMP_LTZ(p)                                                | A timestamp WITH local time zone `TIMESTAMP WITH LOCAL TIME ZONE` where p is the number of digits of fractional seconds (=precision). p must have a value between 0 and 9 (both inclusive). <br/>An instance consists of `year-month-day hour:minute:second[.fractional]` with up to nanosecond precision and values ranging from 0000-01-01 00:00:00.000000000 to 9999-12-31 23:59:59.999999999. <br/> Compared to the SQL standard, leap seconds (23:59:60 and 23:59:61) are not supported as the semantics are closer to java.time.Instant                                                                                                                                                        |
| BINARY(n)                                                       | A fixed-length binary string (=a sequence of bytes) where n is the number of bytes. n must have a value between 1 and Integer.MAX_VALUE (both inclusive).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| BYTES                                                           | A variable-length binary string (=a sequence of bytes).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ARRAY\<t\>                                                      | An array of elements with same subtype. <br/>Compared to the SQL standard, the maximum cardinality of an array cannot be specified but is fixed at 2,147,483,647. Also, any valid type is supported as a subtype.<br/>The type can be declared using ARRAY\<t\> where t is the data type of the contained elements.                                                                                                                                                                                                                                                                                                                                                                                  |
| MAP\<kt, vt\>                                                   | An associative array that maps keys to values. A map cannot contain duplicate keys; each key can map to at most one value. Map keys are always non-nullable and will be automatically converted to non-nullable types if a nullable key type is provided. There is no restriction of key types; it is the responsibility of the user to ensure uniqueness. The map type is an extension to the SQL standard.<br/>The type can be declared using MAP\<kt, vt\> where kt is the data type of the key elements and vt is the data type of the value elements.                                        |
| ROW\<n0 t0, n1 t1, ...\><br/>ROW\<n0 t0 'd0', n1 t1 'd1', ...\> | A sequence of fields. <br/>A field consists of a field name, field type, and an optional description. The most specific type of a row of a table is a row type. In this case, each column of the row corresponds to the field of the row type that has the same ordinal position as the column. <br/>Compared to the SQL standard, an optional field description simplifies the handling with complex structures. <br/>A row type is similar to the STRUCT type known from other non-standard-compliant frameworks. <br/>The type can be declared using ROW\<n0 t0 'd0', n1 t1 'd1', ...\> where n is the unique name of a field, t is the logical type of a field, d is the description of a field. |

## VARIANT

`VARIANT` stores a semi-structured value as an `org.apache.fluss.types.variant.Variant`.
Declare it with `DataTypes.VARIANT()` in a Java schema and access it with
`InternalRow.getVariant(pos)` or `InternalArray.getVariant(pos)`.
It supports primitives, arrays, and objects, including nested values.

SQL `NULL` and a Variant containing JSON `null` are distinct: check `isNullAt(pos)`
for SQL `NULL`, and `getVariant(pos).isNull()` for JSON `null` in a non-null field.
Variant columns can be regular value columns in log and primary-key table schemas,
but cannot be primary keys, bucket keys, or partition keys.

Variant storage supports `table.log.format = ARROW` (the default) or `COMPACTED`.
Primary-key tables also require `table.kv.format = COMPACTED` (the default KV format).
These restrictions also apply to Variant fields nested in ROW, ARRAY, and MAP
types and are checked during table creation and schema alteration.

Before adding a Variant column, including a nested Variant field, to an existing
Arrow table, upgrade all readers of that table to a version with Variant Arrow
support. Readers without this support cannot read batches written with the new
schema, even when they project only existing columns: the full source schema is
converted before columns are pruned.

INDEXED and ALIGNED rows do not support Variant. Arrow stores each complete value
as an `arrow.parquet.variant` struct with binary `metadata` and `value` children.
SQL `NULL` is represented by the struct validity bitmap, while JSON `null`
remains an encoded value in a valid struct.

Automatic shredding is disabled by default. Set
`client.writer.variant.shredding.enabled = true` on the client to let Arrow log
writers infer shredding layouts for top-level Variant object fields. Matching
primitive values are stored in typed children; other values remain in binary
fallbacks or the residual object.
Inference preserves integer encoding widths as TINYINT, SMALLINT, INT, or BIGINT.
Different widths count as distinct types when selecting the dominant type; values
with another width remain in binary fallbacks to preserve their original encoding.
Objects and strings whose original encoding cannot be reconstructed byte-for-byte
remain in binary storage, preserving Variant equality and hashing. Readers
reconstruct the complete Variant, preserving missing fields, SQL NULL, JSON null,
and empty objects. Each shredded batch carries its own physical Arrow schema, so
consecutive batches can use different layouts or remain unshredded.

Shredding adds statistics collection and field splitting on writes, and
reconstruction when reading complete Variant values. Evaluate these costs against
compression benefits for your workload before enabling it.

Sampling is local to the underlying client writer. Ordinary `AppendWriter`
instances on the same connection share that writer and its batches; separate
connections and `MultiTableWriter` instances infer independently. Statistics and
layouts are isolated by table ID, schema ID, and Variant column, and shared across
that table schema's buckets and partitions. No layout is persisted in table
metadata or coordinated with other writers.

Each batch collects statistics independently as rows are accepted and reports them
once when it closes, before server acknowledgement. Aborting an open batch discards
its samples; retries do not report samples again.

Reported samples accumulate across batches and flushes until a window contains at
least `client.writer.variant.shredding.min-sample-size` rows. The writer retains
the latest four complete windows in reporting order; each window can contain one
large batch or several small batches. New windows replace the oldest ones even
when the layout is unchanged. Only bounded field and type counts are retained,
not the original rows.

When a new batch is created after a window completes, inference uses the combined
counts of the retained windows. Larger windows therefore contribute proportionally
more observations. Retaining four windows reduces layout oscillation for alternating
field sets in similarly sized windows while allowing old statistics to expire.

Field presence must meet its threshold in the combined sample. Types are also
selected from that sample when their consistency meets the configured threshold.
If a field's combined type consistency is too low, the latest complete window can
supply its type instead, provided that window meets both the field presence and
type consistency thresholds. Otherwise the field is not selected. This allows
new batches to adapt to a type change before conflicting historical types expire;
it does not predict the next batch's types.

An incomplete window keeps collecting samples without changing the layout.
Existing batches keep their layout, including during retries. Restarting a client
writer discards this history. Later windows can add, remove, or change selected
fields; full values remain readable throughout these transitions.

The following client options control inference:

| Option | Default | Meaning and validation |
| --- | --- | --- |
| `client.writer.variant.shredding.enabled` | `false` | Enable inference for top-level Variant columns in Arrow log writes. |
| `client.writer.variant.shredding.presence-threshold` | `0.5` | Minimum fraction of sampled rows containing a field, in `[0, 1]`. SQL NULL and non-object rows count in the denominator; a JSON null field counts as present. |
| `client.writer.variant.shredding.type-consistency-threshold` | `0.9` | Minimum dominant-type fraction among present, non-null field values, in `[0, 1]`. Combined windows are preferred; if they fail this threshold, the latest complete window may supply the type when it meets both the presence and consistency thresholds. Null-only fields are not selected. |
| `client.writer.variant.shredding.max-fields` | `100` | Maximum selected fields per Variant column. Must be non-negative; `0` disables shredding. |
| `client.writer.variant.shredding.min-sample-size` | `1000` | Minimum rows reported by closed batches to complete a sample window. Must be positive. New layouts use the combined counts of up to four recent complete windows. Lower values can help low-throughput tables start shredding sooner. |

Options are validated when the client writer is created; ratios must be finite.
Selection ranks all eligible fields by the count of their selected type in the
combined sample, with ties broken by name, and applies one shared `max-fields` limit.
The collector retains at most the 1,000 lexicographically smallest field names of
up to 1,024 UTF-16 code units per column, so wider objects may have eligible fields
that are not selected. Nested Variant columns, COMPACTED writes, and primary-key
writes do not use this inference.

Before enabling shredding, upgrade all servers and readers of the table to support
the embedded physical schema; support for unshredded Variant alone is insufficient.
Leave shredding disabled until that upgrade is complete. Disabling it affects new
writes only; existing shredded batches still require capable readers.
Native Flink, Spark, and lake format mappings are not supported yet.

#### Projecting Variant fields in Java log scans

Use `project("payload:action")` to read a top-level field as a Variant, or append
`::TYPE` for a lenient scalar cast:

```java
LogScanner scanner = table.newScan()
    .project("id", "payload:action::STRING", "payload:count::BIGINT", "payload:details")
    .createLogScanner();
```

Returned rows follow the requested order, including repeated expressions. Missing
fields, non-object parents, and SQL NULL parents yield SQL NULL. A raw field
containing JSON null remains a non-null Variant; casting it yields SQL NULL.
Objects and arrays can be projected as whole Variant values, but cannot be cast
to scalars. Cast errors and numeric overflow yield SQL NULL. Numeric-to-integer
casts truncate toward zero; strings must contain a valid integer. Supported
cast targets are BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL,
STRING, BYTES, DATE, TIME, TIMESTAMP, and TIMESTAMP_LTZ. Timestamp conversions use
UTC and honor the target precision. Fixed-length CHAR/BINARY casts are not supported.

Literal table column names take precedence over expression syntax. The field
portion after `:` must be a single non-empty top-level field name. Names containing
`.`, `[` or `]` are rejected to reserve nested object and array paths for future
support; `::` is reserved for casts. To read literal JSON keys containing these
characters or an empty key, project the whole Variant column and use
`Variant.getFieldByName()`. Batch scanners, POJO scans, and internal Arrow batch
polling do not support these field expressions.

For Arrow logs, the client negotiates FetchLog v1 field hints. The server uses each
batch's physical schema to omit unrelated shredded children while retaining the
metadata dictionary, complete residual value, and requested field fallbacks. A
whole-column request alongside a field request keeps the entire column. This does
not prune fields inside the residual binary value. COMPACTED logs and unshredded
batches use client extraction. A server supporting Variant storage but only
FetchLog v0 receives ordinary column projection without field hints, and the
client extracts the same fields locally. This fallback does not make Variant
storage readable by peers that lack support for its physical format.
