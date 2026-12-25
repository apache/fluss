---
title: Updating Configs
sidebar_position: 1
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Updating Configs

## Overview

Fluss allows you to update cluster or table configurations dynamically without requiring a cluster restart or table recreation. This section demonstrates how to modify and apply such configurations.

## Updating Cluster Configs

From Fluss version 0.8 onwards, some of the server configs can be updated without restarting the server.

Currently, the supported dynamically updatable server configurations include:
- `datalake.enabled`: Control whether the cluster is ready to create and manage lakehouse tables. When this option is explicitly configured to true, `datalake.format` must also be configured.
- `datalake.format`: Specify the lakehouse format, e.g., `paimon`, `iceberg`. When enabling lakehouse storage explicitly, use it together with `datalake.enabled = true`.
- Options with prefix `datalake.${datalake.format}`
- `log.retention.roll-active-segment.enabled`: Control whether a non-empty active segment can be
  rolled after the effective local cleanup TTL expires and the high watermark reaches the log end
  offset. See [TTL](../../table-design/data-distribution/ttl.md#local-log-ttl).
- `kv.rocksdb.shared-rate-limiter.bytes-per-sec`: Control RocksDB flush and compaction write rate shared across all RocksDB instances on the TabletServer. The rate limiter is always enabled. Set to a lower value (e.g., 100MB) to limit the rate, or a very high value to effectively disable rate limiting.
- `kv.rocksdb.managed-memory.max-size`, `kv.rocksdb.managed-memory.max-budget-per-replica`, and `kv.rocksdb.managed-memory.write-buffer.flush-threshold-ratio`: Tune the shared RocksDB memory pool on TabletServers that started with managed memory enabled. See [Dynamic memory settings](../configuration.md#dynamic-memory-settings).
- `security.sasl.plain.credentials`: Add, change, or remove the users that can authenticate with SASL/PLAIN, see [Authentication](security/authentication.md#managing-multiple-users).
- `server.historical-partition.thread-pool.max-size`: Change the maximum number of threads used for historical partition operations.
- `netty.server.max-queued-historical-requests`: Change the maximum number of in-flight historical partition operations, including lookups and writes, before throttling new operations.
- `coordinator.rebalance.max-inflight-tasks`: Control the maximum number of bucket-level rebalance tasks that can run concurrently. The value must be at least `1`.
- `remote.data.dirs`: Keep all existing directories and leave the default directory first. When
  migrating from `remote.data.dir`, put its value first. You can add directories or reorder the
  remaining entries. If `remote.data.dirs.strategy` is `WEIGHTED_ROUND_ROBIN`, update
  `remote.data.dirs.weights` in the same operation to match the new directory order.
  Keep the same first entry in `server.yaml` when restarting servers because legacy tables
  and partitions without an explicit directory use it to locate their data.

Disabling `datalake.enabled` pauses tiering for tables that opted in with `table.datalake.enabled=true` and unregisters their lake-tiering metrics. The table settings and committed tiering progress are retained; enabling lakehouse storage again resumes tiering. Logs that have not yet been tiered remain protected from remote-log retention.

You can update the configuration of a cluster with [Java client](#using-java-client) or [Flink SQL](#using-flink-sql).

<Tabs>
<TabItem value="java" label="Java Client" default>

```java
// Enable lakehouse storage with Paimon format
admin.alterClusterConfigs(
        Arrays.asList(
                new AlterConfig(DATALAKE_ENABLED.key(), "true", AlterConfigOpType.SET),
                new AlterConfig(DATALAKE_FORMAT.key(), "paimon", AlterConfigOpType.SET)));

// Disable lakehouse storage
admin.alterClusterConfigs(
        Collections.singletonList(
                new AlterConfig(DATALAKE_ENABLED.key(), "false", AlterConfigOpType.SET)));

// Set RocksDB shared rate limiter to 200MB/sec
admin.alterClusterConfigs(
        Collections.singletonList(
                new AlterConfig(KV_SHARED_RATE_LIMITER_BYTES_PER_SEC.key(), "200MB", AlterConfigOpType.SET)));
```

The `AlterConfig` class contains three properties:
- `key`: The configuration key to be modified (e.g., `datalake.format`)
- `value`: The configuration value to be set (e.g., `paimon`)
- `opType`: The operation type, either `AlterConfigOpType.SET` or `AlterConfigOpType.DELETE`

</TabItem>
<TabItem value="flink-sql" label="Flink SQL">

```sql
-- Use the Fluss catalog (replace 'fluss_catalog' with your catalog name if different)
USE fluss_catalog;

-- Enable lakehouse storage with Paimon format
CALL sys.set_cluster_configs(
  config_pairs => 'datalake.enabled', 'true', 'datalake.format', 'paimon'
);

-- Disable lakehouse storage
CALL sys.set_cluster_configs(
  config_pairs => 'datalake.enabled', 'false'
);

-- Set RocksDB shared rate limiter to 200MB/sec
CALL sys.set_cluster_configs(
  config_pairs => 'kv.rocksdb.shared-rate-limiter.bytes-per-sec', '200MB'
);

-- Allow expired active log segments to be rolled
CALL sys.set_cluster_configs(
  config_pairs => 'log.retention.roll-active-segment.enabled', 'true'
);
```

See [Procedures](../../engine-flink/procedures.md#cluster-configuration-procedures) for detailed documentation on `get_cluster_configs`, `set_cluster_configs`, `append_cluster_configs`, `subtract_cluster_configs`, and `reset_cluster_configs` procedures.

</TabItem>
</Tabs>

### Tune managed RocksDB memory

Run these Flink SQL procedures from your Fluss catalog (or pass equivalent `AlterConfig`
entries to `admin.alterClusterConfigs`). The example updates the managed capacity ceiling,
default per-replica budget, and write buffer flush threshold ratio together. Dynamic `SET`
values must be positive for sizes and in `(0, 1]` for the ratio. Each TabletServer that
started in managed mode applies the values within its startup maximum. TabletServers started
in legacy mode (`0b`) ignore these changes and log a warning.

```sql title="Flink SQL"
CALL sys.set_cluster_configs(
  'kv.rocksdb.managed-memory.max-size', '384mb',
  'kv.rocksdb.managed-memory.max-budget-per-replica', '128mb',
  'kv.rocksdb.managed-memory.write-buffer.flush-threshold-ratio', '0.375'
);
```

Check the [per-TabletServer capacity and threshold metrics](../configuration.md#verify-a-change)
after the update. To undo the change, reset the overrides to restore each TabletServer's
startup values:

```sql title="Flink SQL"
CALL sys.reset_cluster_configs(
  'kv.rocksdb.managed-memory.max-size',
  'kv.rocksdb.managed-memory.max-budget-per-replica',
  'kv.rocksdb.managed-memory.write-buffer.flush-threshold-ratio'
);
```

## Updating Table Configs

The connector options on a table including [Storage Options](../../engine-flink/options.md#storage-options) can be updated dynamically by [ALTER TABLE ... SET](../../engine-flink/ddl.md#set-properties) statement. See the example below:

```sql
-- Enable lakehouse storage for the given table
ALTER TABLE my_table SET ('table.datalake.enabled' = 'true');
```
