---
title: "Client Support Matrix"
sidebar_position: 6
---

# Client Feature Support Matrix

Fluss has a rich set of features and native data types available to users. The following tables summarize the features available across various Fluss clients. 

## Data Operations

These data operations are available under TableAppend, TableScan, TableUpsert and TableLookup interfaces.

| Table Type   | Operations                 | [Java Client](./java/index.md) | [Rust Client](./rust/api-reference.md) | [Python Client](./python/api-reference.md) | [C++ Client](./cpp/api-reference.md) |
|--------------|----------------------------|-------------------------------------|-------------|---------------|------------|
| Log          | Append                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Log          | Typed Append               | ✔️                                  |             |               |            |
| Log          | Scan                       | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Log          | Scan with Projection       | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Log          | Scan with Filter           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Log          | Typed Scan                 | ✔️                                  |             |               |            |
| Log          | Batch Scan with Limit      | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Log / Primary Key | Consumer group commits and resume | ✔️ | [✔️](./rust/example/consumer-groups.md) | | [✔️](./cpp/example/consumer-groups.md) |
| Primary Key | Changelog scan | ✔️ | ✔️ | ✔️ | ✔️ |
| Primary Key | Auto-increment column | ✔️ | [✔️](./rust/example/primary-key-tables.md#using-auto-increment-columns) | [✔️](./python/example/primary-key-tables.md#using-auto-increment-columns) | [✔️](./cpp/example/primary-key-tables.md#using-auto-increment-columns) |
| Primary Key  | Upsert                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Primary Key  | Upsert with Partial Update | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Primary Key  | Typed Upsert               | ✔️                                  |             |               |            |
| Primary Key  | Delete                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Primary Key  | Lookup                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Primary Key  | Prefix Lookup              | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Primary Key  | Prefix Lookup with Range Bounds | ✔️                             |             |               |            |
| Primary Key  | Index Range Scan           | ✔️                                  |             |               |            |
| Primary Key  | Ordered Index Reads (Forward/Reverse) | ✔️                        |             |               |            |
| Primary Key  | Typed Lookup               | ✔️                                  |             |               |            |
| Primary Key  | Batch Scan with Limit      | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Primary Key  | Batch Scan (Snapshot) | ✔️ | [Per bucket](./rust/example/primary-key-tables.md#reading-a-kv-snapshot) | | |

The Rust snapshot reader requires the `kv-snapshot` feature and a specific snapshot ID.
For a snapshot combined with the log tail, see UnionRead in [Rust](./rust/example/union-read.md)
and [C++](./cpp/example/union-read.md).

:::tip
For more details, see [Table Overview](../table-design/overview.mdx).
:::

## Data Types

Client support for Fluss data types are as follows:

| DataType                                                          | [Java Client](./java/index.md) | [Rust Client](./rust/data-types.md) | [Python Client](./python/data-types.md) | [C++ Client](./cpp/data-types.md) |
|-------------------------------------------------------------------|-------------------------------------|-------------|---------------|------------|
| BOOLEAN                                                           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TINYINT                                                           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| SMALLINT                                                          | ✔️                                  | ✔️          | ✔️            | ✔️         |
| INT                                                               | ✔️                                  | ✔️          | ✔️            | ✔️         |
| BIGINT                                                            | ✔️                                  | ✔️          | ✔️            | ✔️         |
| FLOAT                                                             | ✔️                                  | ✔️          | ✔️            | ✔️         |
| DOUBLE                                                            | ✔️                                  | ✔️          | ✔️            | ✔️         |
| CHAR(n)                                                           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| STRING                                                            | ✔️                                  | ✔️          | ✔️            | ✔️         |
| DECIMAL(p, s)                                                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| DATE                                                              | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TIME                                                              | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TIME(p)                                                           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TIMESTAMP                                                         | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TIMESTAMP(p)                                                      | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TIMESTAMP_LTZ                                                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| TIMESTAMP_LTZ(p)                                                  | ✔️                                  | ✔️          | ✔️            | ✔️         |
| BINARY(n)                                                         | ✔️                                  | ✔️          | ✔️            | ✔️         |
| BYTES                                                             | ✔️                                  | ✔️          | ✔️            | ✔️         |
| ARRAY\<t\>                                                        | ✔️                                  | ✔️          | ✔️            | ✔️         |
| MAP\<kt, vt\>                                                     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| ROW\<n0 t0, n1 t1, ...\><br/>ROW\<n0 t0 'd0', n1 t1 'd1', ...\>   | ✔️                                  | ✔️          | ✔️            | ✔️         |
| [VARIANT](../table-design/data-types/variant.md) | ✔️ | | | |

:::tip
See [Data Type Summary](../table-design/data-types/overview.md) and [Data Type Mapping](../table-design/data-types/mapping.md).
:::

## Admin Operations

Admin operations are available under FlussAdmin interface.

| Entity    | Operations             | [Java Client](./java/index.md) | [Rust Client](./rust/example/admin-operations.md) | [Python Client](./python/example/admin-operations.md) | [C++ Client](./cpp/example/admin-operations.md) |
|-----------|------------------------|-------------------------------------|-------------|---------------|------------|
| Database  | CreateDatabase         | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Database  | DropDatabase           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Database  | DatabaseExists         | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Database  | GetDatabaseInfo        | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Database  | ListDatabases          | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Database  | AlterDatabase          | ✔️                                  | ✔️          |               |            |
| Database  | ListDatabaseSummaries  | ✔️                                  | ✔️          |               |            |
| Table     | CreateTable            | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Table     | DropTable              | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Table     | TableExists            | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Table     | GetTableInfo           | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Table     | GetTableSchema         | ✔️                                  | ✔️          |               |            |
| Table     | ListTables             | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Table     | AlterTable             | ✔️                                  | ✔️          |               |            |
| Table     | GetTableStats          | ✔️                                  | ✔️          |               |            |
| Partition | CreatePartition        | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Partition | DropPartition          | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Partition | ListPartitionInfos     | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Snapshot  | GetKvSnapshotMetadata  | ✔️                                  | ✔️          |               |            |
| Snapshot  | GetLatestKvSnapshots   | ✔️                                  | ✔️          |               |            |
| Snapshot  | ListKvSnapshots        | ✔️                                  | ✔️          |               |            |
| Snapshot  | GetLatestLakeSnapshot  | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Snapshot  | GetLakeSnapshot        | ✔️                                  | ✔️          |               |            |
| Group | List groups and offsets | ✔️ | ✔️ | | ✔️ |
| Group | Alter or delete offsets | ✔️ | ✔️ | | ✔️ |
| Group | Delete groups | ✔️ | ✔️ | | ✔️ |
| Bucket    | ListOffsets            | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Cluster   | GetClusterHealth       | ✔️                                  | ✔️          |               |            |
| Cluster   | AlterClusterConfigs    | ✔️                                  | ✔️          |               |            |
| Cluster   | DescribeClusterConfigs | ✔️                                  | ✔️          |               |            |
| Cluster   | Rebalance              | ✔️                                  | ✔️          |               |            |
| Cluster   | CancelRebalance        | ✔️                                  | ✔️          |               |            |
| Cluster   | ListRebalanceProgress  | ✔️                                  | ✔️          |               |            |
| Server    | GetServerNodes         | ✔️                                  | ✔️          | ✔️            | ✔️         |
| Server    | AddServerTag           | ✔️                                  | ✔️          |               |            |
| Server    | AddServerTagByRack     | ✔️                                  |             |               |            |
| Server    | RemoveServerTag        | ✔️                                  | ✔️          |               |            |
| Server    | RemoveServerTagByRack  | ✔️                                  |             |               |            |
| ACL       | CreateAcls             | ✔️                                  | ✔️          |               |            |
| ACL       | DropAcls               | ✔️                                  | ✔️          |               |            |
| ACL       | ListAcls               | ✔️                                  | ✔️          |               |            |

## Data Lake Formats

| Format  | [Java Client](./java/index.md) | [Rust Client](./rust/api-reference.md) | [Python Client](./python/api-reference.md) | [C++ Client](./cpp/api-reference.md) |
|---------|-------------------------------------|-------------|---------------|------------|
| Iceberg | ✔️                                  |             |               |            |
| Lance   | ✔️                                  | ✔️          |               |            |
| Paimon  | ✔️ | [UnionRead](./rust/example/union-read.md) | | [UnionRead](./cpp/example/union-read.md) |

Paimon reads require the `paimon` feature in `fluss-lake` or a C++ build with UnionRead enabled.

:::tip
For more details, see [Lakestream](../streaming-lakehouse/overview.mdx).
:::
