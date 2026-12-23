---
sidebar_position: 1
title: Fluss client SDKs
---

# Fluss client SDKs

Choose your language to connect to a [local cluster](../install-deploy/deploying-local-cluster.md),
create a table, write a row and read it back. The examples use `127.0.0.1:9123`.
For another cluster, use its bootstrap address and authentication settings.

| Client | Install | First example | Reference |
| --- | --- | --- | --- |
| Java | [Maven](./java/index.md#dependency) | [Connect](./java/index.md#initialization) | [Table API](./java/index.md#table-api) |
| Rust | [Cargo](./rust/installation.md) | [Write and read](./rust/example/index.md) | [Rust API](./rust/api-reference.md) |
| Python | [pip](./python/installation.md) | [Write and read](./python/example/index.md) | [Python API](./python/api-reference.md) |
| C++ | [CMake](./cpp/installation.md) | [Write and read](./cpp/example/index.md) | [C++ API](./cpp/api-reference.md) |

For the Rust-based Elixir binding, see the [Elixir quickstart](https://github.com/apache/fluss/blob/main/fluss-rust/bindings/elixir/README.md#quick-start).

Compare supported types and operations in the [client support matrix](./client-support-matrix.md).

## Choose a read pattern

Use a log scanner for continuous reads and lookups for the current value of a key.
For a bounded read, check what defines the end: a primary-key snapshot, a range of log
offsets or the latest offsets when the read starts.

| Task | Java | Rust | Python | C++ |
| --- | --- | --- | --- | --- |
| Stream log records | [Scanner](./java/index.md#scanner) | [Log tables](./rust/example/log-tables.md) | [Continuous polling](./python/example/log-tables.md#continuous-polling) | [Log tables](./cpp/example/log-tables.md) |
| Look up a primary key | [Lookup](./java/index.md#lookup) | [Lookup](./rust/example/primary-key-tables.md#looking-up-records) | [Primary key tables](./python/example/primary-key-tables.md) | [Primary key tables](./cpp/example/primary-key-tables.md) |
| Read a bounded result | [Batch scan](./java/index.md#batch-scan--full-primary-key-table) | [Log reader](./rust/example/log-tables.md#reading-a-bounded-range) | [Arrow or pandas](./python/example/log-tables.md#batch-read-one-shot) | [Log reader](./cpp/example/log-tables.md#bounded-arrow-recordbatch-reading) |
| Resume after a restart | [Consumer groups](./java/index.md#consumer-group-configuration) | [Consumer groups](./rust/example/consumer-groups.md) | [Save progress per bucket](./python/example/log-tables.md#saving-progress-per-bucket) | [Consumer groups](./cpp/example/consumer-groups.md) |

## Key Concepts

- **Log table** — an append-only table (no primary key). Records are immutable once written. Use for event streams, logs, and audit trails.
  - **Offset** — the position of a record within a log table's bucket. Used to track reading progress. Start from `EARLIEST_OFFSET` to read all data, or resolve the current latest offset via `list_offsets` to only read new records.
- **Primary key (PK) table** — a table with a primary key. Supports upsert, delete, and point lookups.
- **Bucket** — the unit of parallelism within a table (similar to Kafka partitions). Each table has one or more buckets. Readers subscribe to individual buckets.
- **Partition** — a way to organize data by column values (e.g. by date or region). Each partition contains its own set of buckets. Partitions can be created explicitly, and by default a write to a partition that doesn't exist creates it.

## Client Overview

Java provides [blocking and asynchronous operations](./java/index.md#working-operations).
Rust uses Tokio, Python uses asyncio, and C++ manages its own Tokio runtime.

To resume a consumer group later, commit the **next** offset for each bucket.
[Java](./java/index.md#consumer-group-configuration) and [Rust](./rust/api-reference.md#consumer-offsets) support
periodic commits. Rust enables them by default; [C++](./cpp/api-reference.md#consumer-offset-management)
defaults to manual commits. Assign each bucket to one active reader when managing subscriptions yourself.
