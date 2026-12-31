---
sidebar_label: Procedures
title: Procedures
sidebar_position: 3
---

# Spark Procedures

Fluss provides stored procedures to perform administrative and management operations through Spark SQL. All procedures are located in the `sys` namespace and can be invoked using the `CALL` statement.

## Configuration

To enable Fluss procedures in Spark, you need to configure the Spark session extensions:

```scala
spark.conf.set("spark.sql.extensions", "org.apache.fluss.spark.FlussSparkSessionExtensions")
```

Or in `spark-defaults.conf`:

```properties
spark.sql.extensions=org.apache.fluss.spark.FlussSparkSessionExtensions
```

## Syntax

The general syntax for calling a procedure is:

```sql
CALL [catalog_name.]sys.procedure_name(
  parameter_name => 'value',
  another_parameter => 'value'
)
```

### Argument Passing

Procedures support two ways to pass arguments:

1. **Named Arguments** (recommended):
   ```sql
   CALL catalog.sys.procedure_name(parameter => 'value')
   ```

2. **Positional Arguments**:
   ```sql
   CALL catalog.sys.procedure_name('value')
   ```

Note: You cannot mix named and positional arguments in a single procedure call.

## Cluster Configuration Procedures

Fluss provides procedures to dynamically manage cluster configurations without requiring a server restart.

### get_cluster_configs

Retrieve cluster configuration values.

**Syntax:**

```sql
CALL [catalog_name.]sys.get_cluster_configs()
CALL [catalog_name.]sys.get_cluster_configs(config_keys => ARRAY('key1', 'key2'))
```

**Parameters:**

- `config_keys` (optional): Array of configuration keys to retrieve. If omitted, returns all cluster configurations.

**Returns:** A table with columns:

- `config_key`: The configuration key name
- `config_value`: The current value (nullable)
- `config_source`: The source of the configuration (e.g., `DYNAMIC`, `STATIC`)
- `default_value`: The declared default value from the Spark connector's `ConfigOptions`, or `NULL` when the key is unknown or the option has no declared default (nullable). This can differ from the cluster when the connector and server run different versions.
- `is_default`: Whether the current value equals the declared default. Values are compared by parsed type, so equivalent units match (for example `600 s` and `10 min`). `NULL` when there is no known default (nullable)
- `description`: The description of the option from the Spark connector's `ConfigOptions`, or `NULL` when the key is not a known `ConfigOptions` entry (nullable)

**Example:**

```sql title="Spark SQL"
-- Use the Fluss catalog (replace 'fluss_catalog' with your catalog name if different)
USE fluss_catalog;

-- Get all cluster configurations
CALL sys.get_cluster_configs();

-- Get specific configurations
CALL sys.get_cluster_configs(config_keys => ARRAY('kv.rocksdb.shared-rate-limiter.bytes-per-sec', 'datalake.format'));

-- Inspect whether a configuration has been overridden from its default
CALL sys.get_cluster_configs(config_keys => ARRAY('kv.rocksdb.shared-rate-limiter.bytes-per-sec'));
```

### set_cluster_configs

Set cluster configuration values dynamically. The changes are validated, persisted, and applied to all servers without requiring a restart.

**Syntax:**

```sql
CALL [catalog_name.]sys.set_cluster_configs(config_pairs => ARRAY('key1', 'value1', 'key2', 'value2'));
```

**Parameters:**

- `config_pairs` (required): Array of configuration key-value pairs. Keys and values must alternate (key1, value1, key2, value2, ...). The array must be non-null, non-empty, and even in length. Null elements are rejected. Each key is trimmed and must be non-empty. Each value must be non-null and is not trimmed; an empty value is sent to the server, which rejects a value it cannot parse.

**Returns:** One row with a single column:

- `result`: A summary of the whole call, for example `Successfully set 2 configurations: key1=value1, key2=value2.` One configuration uses the singular noun.

**Example:**

```sql title="Spark SQL"
-- Set a single configuration
CALL sys.set_cluster_configs(config_pairs => ARRAY('kv.rocksdb.shared-rate-limiter.bytes-per-sec', '200MB'));

-- Set multiple configurations at once
CALL sys.set_cluster_configs(config_pairs => ARRAY('kv.rocksdb.shared-rate-limiter.bytes-per-sec', '200MB', 'datalake.format', 'paimon'));
```

:::note
Not all configurations support dynamic changes. The server will validate the change and reject it if the configuration cannot be modified dynamically or if the new value is invalid.
:::

### append_cluster_configs

Append values to list-type or map-type cluster configurations dynamically. The changes are validated, persisted, and applied to all servers without requiring a restart.

**Syntax:**

```sql
CALL [catalog_name.]sys.append_cluster_configs(config_pairs => ARRAY('key1', 'value1', 'key2', 'value2'));
```

**Parameters:**

- `config_pairs` (required): Array of configuration key-value pairs. Keys and values must alternate (key1, value1, key2, value2, ...). The array must be non-null, non-empty, and even in length. Null elements are rejected. Each key is trimmed and must be non-empty. Each value must be non-null and is not trimmed; an empty value is sent to the server, which rejects a value it cannot parse.

**Returns:** One row with a single column:

- `result`: A summary of the whole call, for example `Successfully appended 1 configuration: key1=value1.` One configuration uses the singular noun.

**Important Notes:**

- APPEND operations are only supported for list-type or map-type configuration keys
- For map-type configurations, values must use the `map-key:map-value` format
- Appending a map entry whose key already exists is rejected

**Example:**

```sql title="Spark SQL"
-- Add a SASL Plain credential
CALL sys.append_cluster_configs(config_pairs => ARRAY('security.sasl.plain.credentials', 'bob:bob-secret'));

-- Append multiple key-value pairs at once
CALL sys.append_cluster_configs(config_pairs => ARRAY('security.sasl.plain.credentials', 'bob:bob-secret', 'security.sasl.plain.credentials', 'alice:alice-secret'));
```

### subtract_cluster_configs

Subtract values from list-type or map-type cluster configurations dynamically. The changes are validated, persisted, and applied to all servers without requiring a restart.

**Syntax:**

```sql
CALL [catalog_name.]sys.subtract_cluster_configs(config_pairs => ARRAY('key1', 'value1', 'key2', 'value2'));
```

**Parameters:**

- `config_pairs` (required): Array of configuration key-value pairs. Keys and values must alternate (key1, value1, key2, value2, ...). The array must be non-null, non-empty, and even in length. Null elements are rejected. Each key is trimmed and must be non-empty. Each value must be non-null and is not trimmed; an empty value is sent to the server, which rejects a value it cannot parse.

**Returns:** One row with a single column:

- `result`: A summary of the whole call, for example `Successfully subtracted 1 configuration: key1=value1.` One configuration uses the singular noun.

**Important Notes:**

- SUBTRACT operations are only supported for list-type or map-type configuration keys
- For list-type configurations, SUBTRACT removes the exact list value
- For map-type configurations, values must use the `map-key:map-value` format, but removal is matched only by `map-key`; the supplied `map-value` is ignored for matching
- Subtracting a list value or map key that does not exist is a no-op

**Example:**

```sql title="Spark SQL"
-- Remove user "bob" from the SASL Plain credentials map.
-- This removes the "bob" entry even if the stored secret is different.
CALL sys.subtract_cluster_configs(config_pairs => ARRAY('security.sasl.plain.credentials', 'bob:any-secret'));
```

### reset_cluster_configs

Reset cluster configurations to their default values. The changes are validated, persisted, and applied to all servers without requiring a restart.

**Syntax:**

```sql
CALL [catalog_name.]sys.reset_cluster_configs(config_keys => ARRAY('key1', 'key2'));
```

**Parameters:**

- `config_keys` (required): Array of configuration keys to reset to their default values. The array must be non-null and non-empty. Null elements are rejected. Each key is trimmed and must be non-empty.

**Returns:** One row with a single column:

- `result`: A summary of the whole call, for example `Successfully reset 2 configurations: key1, key2.` One configuration uses the singular noun.

**Example:**

```sql title="Spark SQL"
-- Reset a single configuration
CALL sys.reset_cluster_configs(config_keys => ARRAY('kv.rocksdb.shared-rate-limiter.bytes-per-sec'));

-- Reset multiple configurations at once
CALL sys.reset_cluster_configs(config_keys => ARRAY('kv.rocksdb.shared-rate-limiter.bytes-per-sec', 'datalake.format'));
```

## Error Handling

Procedures will throw exceptions in the following cases:

- **Missing Required Parameters**: If a required parameter is not provided
- **Invalid Procedure Name**: If the specified procedure does not exist
- **Type Mismatch**: If a parameter value cannot be converted to the expected type
- **Permission Denied**: If the user does not have permission to perform the operation

## Implementation Notes

- Procedures are executed synchronously and return results immediately
- The `sys` namespace is reserved for system procedures
- Custom procedures can be added by implementing the `Procedure` interface

## See Also

- [Flink Procedures](../../engine-flink/procedures)
