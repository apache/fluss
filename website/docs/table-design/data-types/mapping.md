---
title: "Data Type Mapping"
sidebar_position: 2
description: "Compare Fluss, Flink SQL, and Spark SQL data types and check which conversions work in both directions."
---

# Data Type Mapping

The table shows how [Fluss data types](overview.md) map to Flink SQL and
Spark SQL. For nested types, apply the mapping to each child.

| Fluss | Flink SQL | Spark SQL type |
| --- | --- | --- |
| `BOOLEAN` | `BOOLEAN` | `BooleanType` |
| `TINYINT` | `TINYINT` | `ByteType` |
| `SMALLINT` | `SMALLINT` | `ShortType` |
| `INT` | `INT` | `IntegerType` |
| `BIGINT` | `BIGINT` | `LongType` |
| `FLOAT` | `FLOAT` | `FloatType` |
| `DOUBLE` | `DOUBLE` | `DoubleType` |
| `DECIMAL(p, s)` | `DECIMAL(p, s)` | `DecimalType(p, s)` |
| `CHAR(n)` | `CHAR(n)` | `CharType(n)` |
| `STRING` | `STRING` | `StringType` |
| `BINARY(n)` | `BINARY(n)` | `BinaryType` |
| `BYTES` | `BYTES` | `BinaryType` |
| `DATE` | `DATE` | `DateType` |
| `TIME(p)` | `TIME(p)` | `IntegerType` |
| `TIMESTAMP(p)` | `TIMESTAMP(p)` | `TimestampNTZType` |
| `TIMESTAMP_LTZ(p)` | `TIMESTAMP_LTZ(p)` | `TimestampType` |
| `ARRAY` | `ARRAY` | `ArrayType` |
| `MAP` | `MAP` | `MapType` |
| `ROW` | `ROW` | `StructType` |
| [`VARIANT`](variant.md) | `VARIANT` (2.2 and 2.3) | Unsupported |

## Apache Flink

The [Flink connector](../../engine-flink/getting-started.md) maps the listed
types in both directions. For a Flink SQL table in a Fluss catalog, use `STRING`
for variable-length text and `BYTES` for variable-length binary data. Bounded
`VARCHAR(n)` and `VARBINARY(n)`, as well as `INTERVAL`, `MULTISET`, and `RAW`,
have no corresponding Fluss type.

Flink 2.2 and 2.3 map native [`VARIANT`](variant.md#read-and-write-with-flink-sql)
values directly, including values in `ROW`, `ARRAY`, and `MAP`. They preserve
the distinction between SQL `NULL` and JSON `null`. For field-level pruning,
use [Java log scans](variant.md#projecting-variant-fields-in-java-log-scans).

## Apache Spark

When creating a Fluss table through the [Spark connector](../../engine-spark/getting-started.md),
the mapping works in reverse with the following exceptions.

- `BinaryType` maps to `BYTES`, including when the original Fluss type was `BINARY(n)`.
- `IntegerType` maps to `INT`. The mapping from `TIME` to `IntegerType` loses the time type.
- `VarcharType` and `StringType` both map to `STRING`.
- `TimestampNTZType` maps to `TIMESTAMP(6)` and `TimestampType` maps to `TIMESTAMP_LTZ(6)`.

A schema mapping alone does not guarantee support for every operation. Check
the connector's [read](../../engine-spark/reads.md#all-data-types) and
[write](../../engine-spark/writes.md#all-data-types) limitations.

## Lake formats

Check the target format before enabling tiering. Each integration documents
its own conversions and limitations.

- [Apache Paimon](../../streaming-lakehouse/datalake-formats/paimon.md#data-type-mapping) maps `VARIANT` to `VARIANT` with Parquet storage.
- [Apache Iceberg](../../streaming-lakehouse/datalake-formats/iceberg.md#data-type-mapping)
- [Apache Hudi](../../streaming-lakehouse/datalake-formats/hudi.md#data-type-mapping)
- [Lance](../../streaming-lakehouse/datalake-formats/lance.md#data-type-mapping)
