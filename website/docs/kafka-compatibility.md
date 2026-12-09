---
sidebar_label: Kafka Compatibility
title: Kafka Compatibility
sidebar_position: 5.5
---

# Kafka Compatibility

Fluss can expose eligible Fluss tables as Kafka topics. Create the table in Fluss and enable its
Kafka mapping with `table.kafka.enabled=true`.

## Supported tables

Kafka mapping supports [Log Tables](table-design/table-types/log-table.md) with
the Arrow log format and no primary key. CREATE and ALTER validate the mapping before saving it.
Partition columns can be declared `NOT NULL`. Other columns and nested value fields must be nullable, including ROW fields, ARRAY
elements, MAP values, and system columns. MAP keys retain Fluss's non-null constraint. The four
system columns are optional and can be declared independently.

## Cluster configuration

Enable Kafka on the cluster and configure a Kafka listener on each TabletServer. For a local
TabletServer:

```yaml title="server.yaml"
kafka.enabled: true
kafka.listener.names: KAFKA
kafka.default.database: fluss
bind.listeners: FLUSS://localhost:9123,KAFKA://localhost:9092
```

For distributed deployments, configure reachable `bind.listeners` and `advertised.listeners`.
The coordinator and all TabletServers must use the same `kafka.default.database`; see the
[server configuration reference](maintenance/configuration.md#common).

## SASL/PLAIN authentication

Kafka listeners support `PLAINTEXT` and `SASL_PLAINTEXT` with the `PLAIN` mechanism.
To require authentication, add the Kafka listener to the server's authentication protocol map:

```yaml title="server.yaml"
security.protocol.map: FLUSS:plaintext,KAFKA:sasl
security.sasl.enabled.mechanisms: PLAIN
security.sasl.plain.credentials: writer:change-me
```

The Kafka listener name must match `kafka.listener.names`. Credentials and dynamic credential
updates use the same settings as [native Fluss authentication](security/authentication.md).
Credential changes apply to new authentications; established connections retain their authenticated
identity. Kafka TLS, SCRAM, and re-authentication are not supported by this implementation.
`SASL_PLAINTEXT` does not encrypt credentials or record data.

Configure a Kafka producer with properties:

```properties
bootstrap.servers=localhost:9092
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="writer" password="change-me";
enable.idempotence=false
```

After authentication, Kafka requests use the authenticated user's identity for Fluss ACL checks.
When authorization is enabled, the user must also have the required permissions on the target tables.
SASL handshake versions 0–1 and SaslAuthenticate versions 0–2 are supported. Ordinary requests are
rejected until authentication completes.

## Topic-to-table mapping

Topic names use `<database>.<table>`. Names without a database prefix use
`kafka.default.database` (default: `fluss`). With the default setting, mappings are:

| Kafka topic name | Fluss table path |
|---|---|
| `orders` | `fluss.orders` |
| `fluss.orders` | `fluss.orders` |
| `sales.orders` | `sales.orders` |
| `warehouse.events` | `warehouse.events` |

The native `fluss` database is created when the cluster has no databases. With Kafka enabled, the
coordinator also creates the configured default database if it is missing, even in a non-empty
cluster. Create other databases and all tables through Fluss; Kafka CreateTopics and DeleteTopics
are not supported.

For a non-partitioned table, each Kafka partition maps to the Fluss bucket with the same number.
For a partitioned table, the table bucket count determines the number of Kafka partitions
(1 to 4096). Metadata advertises IDs from zero through the bucket count minus one, even before the
first Fluss partition exists. Rescaling the table changes this range. Rendezvous hashing assigns
each Kafka partition to an ingress leader among the live brokers.
Within each target Fluss partition, Kafka writes use bucket
`kafkaPartitionId % partitionBucketCount`, including on tables with a bucket key.

## Create or enable a table

The examples use an existing [Flink Fluss catalog](engine-flink/ddl.md#create-catalog). Create a
table for JSON values, optionally storing Kafka keys and headers:

```sql title="Flink SQL"
CREATE DATABASE IF NOT EXISTS sales;

CREATE TABLE sales.orders (
    order_id BIGINT,
    amount DECIMAL(18, 2),
    _kafka_key BYTES,
    _kafka_headers MAP<STRING, BYTES>
) WITH (
    'table.kafka.enabled' = 'true'
);
```

This maps the `sales.orders` topic to the table. JSON members map to `order_id` and `amount`; the
Kafka key and headers map to their system columns. With no conversion properties, values use
`parse_json` with the `flat` layout.

Enable Kafka mapping for an existing compatible table with:

```sql title="Flink SQL"
ALTER TABLE sales.orders SET (
    'table.kafka.enabled' = 'true'
);
```

Set the property to `false` to disable Kafka mapping. Conversion-schema checks run when Kafka
mapping is enabled. Per-column partition properties must always name a declared partition column.

## Conversion properties

Set these table properties with CREATE or ALTER TABLE.

| Option | Type | Default | Description |
|---|---|---|---|
| `table.kafka.enabled` | Boolean | `false` | Enable Kafka mapping for the table. |
| `table.kafka.convert.value.type` | Enum | `parse_json` | Convert values as `binary`, `string`, or `parse_json`. |
| `table.kafka.convert.value.layout` | Enum | `flat` | JSON layout: `flat` maps top-level columns; `nested` maps fields in `_kafka_value ROW<...>`. Ignored for binary and string. |
| `table.kafka.partition.<column>.value` | String | None | Expression that supplies the named partition column. Each property contains one expression. |
| `table.kafka.convert.key.type` | Enum | None | Optional `binary` key conversion; requires `_kafka_key BYTES`. |

Declare `_kafka_key BYTES` to store Kafka keys as bytes; `table.kafka.convert.key.type` can be
omitted. To discard keys, omit both the column and the property.

| Value conversion | Required schema | Mapping |
|---|---|---|
| `binary` | `_kafka_value BYTES` | Store the value as bytes. |
| `string` | `_kafka_value STRING` | Decode the value as UTF-8. |
| `parse_json` with `flat` | Top-level business columns | Map JSON object members to columns by name. |
| `parse_json` with `nested` | `_kafka_value ROW<...>` | Map JSON members to fields in the value ROW. |

Binary, string, and nested JSON use `_kafka_value`. Their other top-level columns may be system
columns or explicitly mapped partition columns. Flat JSON uses top-level business columns and
requires a schema without `_kafka_value`. Unmapped partition columns come from same-name JSON
fields. An explicitly mapped partition column is excluded from the flat JSON projection.

### Partition mappings

Use one property per explicitly mapped partition column. A BIGINT partition column can take the
Kafka timestamp directly with `'table.kafka.partition.dt.value' = 'metadata.timestamp'`.
For a STRING partition column, the following Flink SQL options format the timestamp as a date
and derive a region from a Kafka header. The doubled quotes escape string literals inside a SQL
property value.

```sql
'table.kafka.partition.dt.value' = 'date_format(metadata.timestamp, ''yyyyMMdd'')',
'table.kafka.partition.region.value' = 'lower(header(''x-region''))'
```

| Source | Value |
|---|---|
| `column`, `column.field`, `column.field.child` | A declared scalar field from the assembled row. Each intermediate field must be a ROW. Only non-partition columns may be referenced. |
| `metadata.timestamp`, `metadata.ingestion_time` | Epoch milliseconds from the Kafka record or the server's batch preparation time. An absent record timestamp yields null. |
| `metadata.partition` | Logical Kafka partition ID. |
| `header('name')` | Strict UTF-8 text from the last header with that name. A missing header or null header value yields null. |

Metadata and headers are available even when their system columns are omitted. To reference the
record key, declare `_kafka_key BYTES` and use `_kafka_key`. In string or binary mode,
`_kafka_value` reads the decoded scalar. With nested JSON, a reference such as
`_kafka_value.address.region` reads the declared ROW field. A null intermediate ROW yields null.

| Function | Result |
|---|---|
| `date_format(ts, 'pattern' [, 'zone'])` | Formats epoch milliseconds or a `TIMESTAMP_LTZ` as a string. |
| `from_unixtime(seconds, 'pattern' [, 'zone'])` | Formats epoch seconds as a string. |
| `to_date(ts [, 'zone'])` | Converts epoch milliseconds or a `TIMESTAMP_LTZ` to a DATE. |
| `parse_timestamp(text, 'pattern' [, 'zone'])` | Parses text into epoch milliseconds. |
| `lower(text)`, `upper(text)` | Converts text to lower or upper case. |

Patterns and time zones must be string literals. Omitting the zone uses
`table.auto-partition.time-zone` when configured and UTC otherwise. Expressions can nest function
calls and use single-quoted strings, signed integer literals, and `null`. DDL checks field paths,
argument types, and the assignment to the partition column. String results use the target type's
Fluss partition text format. For example, `header('x-shard')` can populate an INT from the
text `42`. A `BINARY(n)` target requires exactly `n` bytes.

Create the target Fluss partitions before producing records. A null or invalid partition value,
including the reserved value `__historical__`, fails the logical Kafka partition batch with
`INVALID_RECORD` before dispatch. A missing physical partition returns `UNKNOWN_TOPIC_OR_PARTITION`.

### Partitioned Produce retries

Each ingress broker prepares consecutive batches for a logical partition in FIFO order. If a
physical bucket rejects the write before append with `NOT_LEADER_OR_FOLLOWER` or
`LEADER_NOT_AVAILABLE`, the broker fetches the current leader from ZooKeeper and retries that
bucket. It also refreshes from ZooKeeper if the cached bucket has no leader. It waits 50, 100,
and 200 milliseconds before successive retries, within the original Produce timeout. A successful
bucket is complete for that request. A timeout, disconnect, permanent error, or loss of leadership
after append ends local retries. With `acks=all`, a routing error from an older server that omits
the append offset also ends local retries because its write outcome is unknown.

A producer that retries the whole batch after an error can duplicate records already appended to
other physical buckets. Partitioned Produce returns a base offset of `-1` because a logical
Kafka partition can write to several independent Fluss logs.

### Partitioned Produce forwarding limits

A TabletServer checks all destination frames before forwarding a batch. A frame that exceeds
either `netty.server.max-request-size` or `kafka.forwarding.max-bytes-per-endpoint` (default
64 MiB), including framing overhead, returns `MESSAGE_TOO_LARGE`. Concurrent requests share
the endpoint byte budget.

When a native forwarding request completes exceptionally, its estimated network bytes count
against `kafka.forwarding.max-unconfirmed-network-bytes` (default 32 MiB). Reaching this
threshold temporarily blocks new forwarding. Each charge expires independently after
`kafka.forwarding.unconfirmed-network-bytes-ttl` (default 30 seconds).

### JSON values

JSON values must be objects. Nested ROW, ARRAY, and MAP schemas are supported. System names are
reserved at the table's top level, but are ordinary names inside business ROWs.

JSON schema limits:

- MAP keys must be STRING, including nested MAPs.
- Nesting depth is at most 64. Each top-level business field starts at depth zero; ROW fields,
  ARRAY elements, and MAP values each add one. The JSON root and `_kafka_value` container do not
  count.
- Fields must be nullable as described above. Value constraints are checked when records are
  decoded.

## System columns

Declare only the Kafka information the table needs to store. Unmapped keys, headers, and metadata
are not stored in row fields. `_kafka_value` is the conversion target described above.

| Column | Type | Mapping |
|---|---|---|
| `_kafka_key` | `BYTES` | Kafka record key. |
| `_kafka_headers` | `MAP<STRING, BYTES>` | Kafka headers; the last value wins for duplicate names. |
| `_kafka_metadata` | `ROW<timestamp TIMESTAMP_LTZ(3), timestamp_type INT, partition INT>` | Input timestamp, timestamp type, and requested partition. |
| `_kafka_rescue` | Nullable `STRING` | Compact JSON for unknown or unconvertible fields and flat-layout system-name conflicts. |

The metadata ROW must use the field names, order, and types shown above; the ROW and its fields
must be nullable. Timestamp type is `-1` when absent, `0` for CreateTime, or `1` for LogAppendTime.
An absent timestamp maps to null. Log offsets remain native log metadata and are not included in
this ROW.

Use the optional `_kafka_rescue` column to retain JSON fields that cannot be mapped to the table
schema for later inspection. It stores unknown fields, values that cannot be converted to the
declared type, and fields whose names conflict with system columns in the flat layout as compact
JSON. When a value cannot be converted, the corresponding table field is set to null while valid
fields are preserved. Without `_kafka_rescue`, these errors cause conversion to fail. Invalid JSON
and non-object roots always fail conversion. The column is null for binary/string conversion or
when there is nothing to rescue.
