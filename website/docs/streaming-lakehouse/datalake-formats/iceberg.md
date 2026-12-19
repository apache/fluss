---
title: Iceberg
sidebar_position: 2
---

# Iceberg

## Introduction

[Apache Iceberg](https://iceberg.apache.org/) is an open table format for huge analytic datasets. It provides ACID transactions, schema evolution, and efficient data organization for data lakes.
To integrate Fluss with Iceberg, you must enable lakehouse storage and configure Iceberg as the lakehouse storage. For more details, see [Deploying Lakestream](../../install-deploy/deploying-streaming-lakehouse.md).

> **NOTE**: Iceberg requires JDK11 or later. Please ensure that both your Fluss deployment and the Flink cluster used for tiering services are running on JDK11+.

## Dependencies

Apache Fluss publishes the Iceberg lake connector to Maven Central:

| Artifact | Jar |
|----------|-----|
| Fluss Iceberg lake connector | [fluss-lake-iceberg-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-lake-iceberg/$FLUSS_VERSION$/fluss-lake-iceberg-$FLUSS_VERSION$.jar) |

Maven coordinates:

```xml
<dependency>
  <groupId>org.apache.fluss</groupId>
  <artifactId>fluss-lake-iceberg</artifactId>
  <version>$FLUSS_VERSION$</version>
</dependency>
```

Verify downloaded JARs using the [verification instructions](/downloads#verifying-downloads).


## Configure Iceberg as LakeHouse Storage

### Configure Iceberg in Cluster Configurations

To configure Iceberg as the lakehouse storage, you must configure the following configurations in `server.yaml`:
```yaml
# Iceberg configuration
datalake.format: iceberg

# the catalog config about Iceberg, assuming using Hadoop catalog,
datalake.iceberg.type: hadoop
datalake.iceberg.warehouse: /tmp/iceberg
```

#### Configuration Processing

Fluss processes Iceberg configurations by stripping the `datalake.iceberg.` prefix and uses the stripped configurations (without the prefix `datalake.iceberg.`) to initialize the Iceberg catalog.

This approach enables passing custom configurations for Iceberg catalog initialization. Check out the [Iceberg Catalog Properties](https://iceberg.apache.org/docs/1.10.1/configuration/#catalog-properties) for more details on available catalog configurations.

#### Supported Catalog Types

Fluss supports all Iceberg-compatible catalog types:

**Built-in Catalog Types:**
- `hive` - Hive Metastore catalog (see [Hive Metastore](../datalake-catalogs/hive.md))
- `hadoop` - Hadoop catalog
- `rest` - REST catalog (see [Lakekeeper](../datalake-catalogs/lakekeeper.md) and [Polaris](../datalake-catalogs/polaris.md))
- `glue` - AWS Glue catalog (see [AWS Glue](../datalake-catalogs/glue.md))
- `nessie` - Nessie catalog
- `jdbc` - JDBC catalog

:::note
Fluss does not support server-side scan planning. A REST catalog whose configuration requires it (`scan-planning-mode=server`) fails when Fluss creates it. If the REST server only sets it as a default, set `datalake.iceberg.scan-planning-mode: client`. If the server enforces it as an override, change the REST server configuration.
:::

**Custom Catalog Implementation:**
For other catalog types, you can use:
```yaml
datalake.iceberg.catalog-impl: <your_iceberg_catalog_impl_class_name>
```

**Example - Snowflake Catalog:**
```yaml
datalake.iceberg.catalog-impl: org.apache.iceberg.snowflake.SnowflakeCatalog
```

#### Example: Hive Metastore Catalog

**Server Configuration (`server.yaml`):**
```yaml
datalake.format: iceberg
datalake.iceberg.type: hive
datalake.iceberg.uri: thrift://<hive-metastore-host>:9083
datalake.iceberg.warehouse: hdfs:///path/to/iceberg/warehouse
```

**Required Dependencies:**

| Location | JARs |
|----------|------|
| `${FLUSS_HOME}/plugins/iceberg/` | `iceberg-hive-metastore-1.10.1.jar` |
| `${FLINK_HOME}/lib/` (for tiering) | `iceberg-hive-metastore-1.10.1.jar`, Hive client JARs (`hive-metastore-*.jar`, `libfb303-*.jar`) |

```bash
# Download Iceberg Hive Metastore JAR
wget https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-hive-metastore/1.10.1/iceberg-hive-metastore-1.10.1.jar \
    -P ${FLUSS_HOME}/plugins/iceberg/
```

**Start Tiering Service:**
```bash
${FLINK_HOME}/bin/flink run /path/to/fluss-flink-tiering-$FLUSS_VERSION$.jar \
    --fluss.bootstrap.servers localhost:9123 \
    --datalake.format iceberg \
    --datalake.iceberg.type hive \
    --datalake.iceberg.uri thrift://hive-metastore:9083 \
    --datalake.iceberg.warehouse hdfs:///iceberg/warehouse
```

**Quick Troubleshooting:**

| Error | Fix |
|-------|-----|
| `NoClassDefFoundError: IMetaStoreClient` | Add `hive-metastore-*.jar` to classpath |
| `Could not connect to meta store` | Verify HMS URI and network connectivity |

#### Prerequisites

##### 1. Hadoop Dependencies Configuration

Some catalogs (such as `hadoop`, `hive` catalog) require Hadoop-related classes. Please ensure Hadoop-related classes are in your classpath.

**Option 1: Use Existing Hadoop Environment (Recommended)**
```bash
export HADOOP_CLASSPATH=`hadoop classpath`
```
Export Hadoop classpath before starting Fluss. This allows Fluss to automatically load Hadoop dependencies from the machine.

**Option 2: Download Pre-bundled Hadoop JAR**
- Download: [hadoop-apache-3.3.5-2.jar](https://repo1.maven.org/maven2/io/trino/hadoop/hadoop-apache/3.3.5-2/hadoop-apache-3.3.5-2.jar)
- Place the JAR file into `FLUSS_HOME/plugins/iceberg/` directory

**Option 3: Download Complete Hadoop Package**
- Download: [hadoop-3.3.5.tar.gz](https://archive.apache.org/dist/hadoop/common/hadoop-3.3.5/hadoop-3.3.5.tar.gz)
- Extract and configure HADOOP_CLASSPATH:
```bash
# Download and extract Hadoop
wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.5/hadoop-3.3.5.tar.gz
tar -xzf hadoop-3.3.5.tar.gz

# Set HADOOP_HOME to the extracted directory
export HADOOP_HOME=$(pwd)/hadoop-3.3.5

# Set HADOOP_CLASSPATH using the downloaded Hadoop
export HADOOP_CLASSPATH=`$HADOOP_HOME/bin/hadoop classpath`
```

##### 2. Custom Catalog Implementations

Fluss only bundles catalog implementations included in the `iceberg-core` module. For any other catalog implementations not bundled within the `iceberg-core` module (e.g., Hive Catalog), you must place the corresponding JAR file into `FLUSS_HOME/plugins/iceberg/`.

##### 3. Version Compatibility

The Iceberg version that Fluss bundles is based on `1.10.1`. Please ensure the JARs you add are compatible with `Iceberg-1.10.1`.

##### 4. Iceberg 1.12

Fluss also provides an Iceberg plugin based on Iceberg `1.12.0`. It requires Java 17 or later in every process that loads it: the CoordinatorServer, and the Flink or Spark clusters that tier data to Iceberg or read Iceberg-backed tables. TabletServers don't load it. To use it, replace `FLUSS_HOME/plugins/iceberg/fluss-lake-iceberg-$FLUSS_VERSION$.jar` with `FLUSS_HOME/opt/iceberg-1.12/fluss-lake-iceberg-1.12-$FLUSS_VERSION$.jar`. Only one Iceberg plugin can be in `FLUSS_HOME/plugins/`. The JARs you add must then be compatible with `Iceberg-1.12.0`.

A Flink job with state written by a Fluss version older than $FLUSS_VERSION$ must first be restored with the Iceberg `1.10.1` plugin of Fluss $FLUSS_VERSION$, and a savepoint taken, before it can be restored with the Iceberg `1.12.0` plugin. A job restored with the Iceberg `1.12.0` plugin cannot be restored with the Iceberg `1.10.1` plugin again.

#### Important Notes

- Ensure all JAR files are compatible with the Iceberg version of the plugin: `1.10.1` by default, or `1.12.0`
- If using an existing Hadoop environment, it's recommended to use the `HADOOP_CLASSPATH` environment variable
- Configuration changes take effect after restarting the Fluss service

### Start Tiering Service to Iceberg

To tier Fluss's data to Iceberg, you must start the datalake tiering service. For guidance, you can refer to [Deploying Lakestream](../../install-deploy/deploying-streaming-lakehouse.md). Although the example uses Paimon, the process is also applicable to Iceberg.

#### Prerequisites: Hadoop Dependencies

**Important**: Iceberg has a strong dependency on Hadoop. You must ensure Hadoop-related classes are available in the classpath before starting the tiering service.

##### Option 1: Use Existing Hadoop Environment (Recommended)

If you already have a Hadoop environment installed:

```bash
# Export Hadoop classpath
export HADOOP_CLASSPATH=`hadoop classpath`
```

Export Hadoop classpath before starting Flink cluster. This approach allows Flink to automatically load Hadoop dependencies from your existing installation.

##### Option 2: Download Pre-bundled Hadoop JARs

If you don't have a Hadoop environment, download the required JARs:

```bash
# Download the pre-bundled Hadoop JAR
wget https://repo1.maven.org/maven2/io/trino/hadoop/hadoop-apache/3.3.5-2/hadoop-apache-3.3.5-2.jar

# Place it in Flink's lib directory
cp hadoop-apache-3.3.5-2.jar ${FLINK_HOME}/lib/
```

##### Option 3: Download Complete Hadoop Package

```bash
# Download and extract Hadoop
wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.5/hadoop-3.3.5.tar.gz
tar -xzf hadoop-3.3.5.tar.gz

# Set HADOOP_HOME to the extracted directory
export HADOOP_HOME=$(pwd)/hadoop-3.3.5
export HADOOP_CLASSPATH=`$HADOOP_HOME/bin/hadoop classpath`
```

#### Prepare Required JARs

Follow the dependency management guidelines below for required JARs:

##### 1. Core Fluss Components
- **Fluss Flink Connector**: Put the Fluss Flink connector JAR into `${FLINK_HOME}/lib` — see [Dependencies](../../engine-flink/getting-started.md#dependencies) for all supported Flink versions.
  - For Flink 1.20: [fluss-flink-1.20-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-flink-1.20/$FLUSS_VERSION$/fluss-flink-1.20-$FLUSS_VERSION$.jar)

##### 2. Remote Storage Support
If you are using remote storage, download the corresponding Fluss filesystem JAR and place it into `${FLINK_HOME}/lib`:
- **Amazon S3**: see [S3 Dependencies](../../maintenance/tiered-storage/filesystems/s3.md#dependencies)
- **Aliyun OSS**: see [OSS Dependencies](../../maintenance/tiered-storage/filesystems/oss.md#dependencies)
- **HDFS**: see [HDFS Dependencies](../../maintenance/tiered-storage/filesystems/hdfs.md#dependencies)

##### 3. Iceberg Lake Connector
- **Fluss Lake Iceberg**: Put [fluss-lake-iceberg-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-lake-iceberg/$FLUSS_VERSION$/fluss-lake-iceberg-$FLUSS_VERSION$.jar) into `${FLINK_HOME}/lib`
- For Iceberg 1.12, put [fluss-lake-iceberg-1.12-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-lake-iceberg-1.12/$FLUSS_VERSION$/fluss-lake-iceberg-1.12-$FLUSS_VERSION$.jar) into `${FLINK_HOME}/lib` instead, and run the Flink cluster on Java 17 or later. Any Iceberg JARs you add, such as `iceberg-flink-runtime` or `iceberg-aws`, must then also be version `1.12.0`.

Iceberg publishes its Flink connector for some Flink versions only, so pick the plugin that matches your Flink version:

| Iceberg plugin     | Flink versions |
|--------------------|----------------|
| `1.10.1` (default) | 1.19, 1.20     |
| `1.12.0`           | 1.20, 2.2, 2.3 |

##### 4. Iceberg Catalog Dependencies
Put the JARs required by your Iceberg Catalog into `${FLINK_HOME}/lib`.

#### 5. Iceberg FileIO Dependencies
Put the JARs required by your Iceberg FileIO into `${FLINK_HOME}/lib`:

**S3 FileIO:**
```bash
# Required JARs for S3 FileIO
iceberg-aws-1.10.1.jar
iceberg-aws-bundle-1.10.1.jar
failsafe-3.3.2.jar
```

#### Start Datalake Tiering Service

Use Iceberg-specific configurations as parameters when starting the Flink tiering job:

```bash
<FLINK_HOME>/bin/flink run /path/to/fluss-flink-tiering-$FLUSS_VERSION$.jar \
    --fluss.bootstrap.servers localhost:9123 \
    --datalake.format iceberg \
    --datalake.iceberg.type hadoop \
    --datalake.iceberg.warehouse /tmp/iceberg
```

#### Important Notes

- Ensure all JAR files are compatible with the Iceberg version of the plugin: `1.10.1` by default, or `1.12.0`
- Verify that all required dependencies are in the `${FLINK_HOME}/lib` directory
- Check the Flink job logs for any missing dependency errors
- Restart the Flink cluster after adding new JAR files

## Table Mapping Between Fluss and Iceberg

When a Fluss table is created or altered with the option `'table.datalake.enabled' = 'true'` and configured with Iceberg as the datalake format, Fluss will automatically create a corresponding Iceberg table. By default, it uses the same database and table name as the Fluss table. To use different names, see [Configure a Custom Iceberg Table Path](#configure-a-custom-iceberg-table-path).

Newly created Iceberg tables (**clean** tables) contain only the user-defined columns of the Fluss table. Fluss no longer appends the `__bucket`, `__offset`, and `__timestamp` system columns to the physical schema, and a clean table therefore has no `__bucket` partitioning or `__offset` sort order.

:::note
The **Primary Key Tables**, **Log Tables**, and **Partitioned Tables** sections below describe the mapping for the current **clean** layout: only user columns, the bucket transform on the user bucket key (if any), the identity transform on user partition keys, and no sort order.

Iceberg tables created by earlier Fluss versions (**legacy** tables) additionally carry the three trailing `__bucket`/`__offset`/`__timestamp` columns, an `identity(__bucket)` partition for bucket-unaware tables, and an `ASC(__offset)` sort order. These tables are **not** migrated and remain fully readable and writable. Fluss detects the layout from the physical schema — a table is treated as legacy when it carries the system columns, and clean otherwise — so both layouts are supported side by side without any manual migration.

The names `__bucket`, `__offset`, and `__timestamp` remain reserved for Fluss internal use, so user columns must not use these names.

For the rolling-upgrade requirements when moving to a Fluss version that creates clean tables, see [Upgrade Notes](../../maintenance/operations/upgrade-notes-1.0.md).
:::

### Basic Configuration

Here is an example using Flink SQL to create a table with data lake enabled:

```sql title="Flink SQL"
USE CATALOG fluss_catalog;

CREATE TABLE fluss_order_with_lake (
    `order_key` BIGINT,
    `cust_key` INT NOT NULL,
    `total_price` DECIMAL(15, 2),
    `order_date` DATE,
    `order_priority` STRING,
    `clerk` STRING,
    `ptime` AS PROCTIME(),
    PRIMARY KEY (`order_key`) NOT ENFORCED
 ) WITH (
     'table.datalake.enabled' = 'true',
     'table.datalake.freshness' = '30s'
);
```

### Configure a Custom Iceberg Table Path

To use a different database or table name for the physical Iceberg table, set the following options when creating the Fluss table:

```sql
'table.datalake.database-name' = 'iceberg_database',
'table.datalake.table-name' = 'iceberg_table'
```

Both options are optional. If either option is omitted, the corresponding Fluss database or table name is used. The mapping does not rename the Fluss table or set the Iceberg table's filesystem location.

For a Fluss table created after datalake was configured for the cluster, the mapping can also be set in the same `ALTER TABLE` statement that enables lake storage for the first time:

```sql
ALTER TABLE existing_fluss_table SET (
  'table.datalake.enabled' = 'true',
  'table.datalake.database-name' = 'iceberg_database',
  'table.datalake.table-name' = 'iceberg_table'
);
```

### Iceberg Table Properties

You can also specify Iceberg [table properties](https://iceberg.apache.org/docs/latest/configuration/#table-properties) when creating a datalake-enabled Fluss table by using the `iceberg.` prefix within the Fluss table properties clause.

Here is an example to change iceberg format to `orc` and set `commit.retry.num-retries` to `5`:

```sql title="Flink SQL"
CREATE TABLE fluss_order_with_lake (
    `order_key` BIGINT,
    `cust_key` INT NOT NULL,
    `total_price` DECIMAL(15, 2),
    `order_date` DATE,
    `order_priority` STRING,
    `clerk` STRING,
    `ptime` AS PROCTIME(),
    PRIMARY KEY (`order_key`) NOT ENFORCED
 ) WITH (
     'table.datalake.enabled' = 'true',
     'table.datalake.freshness' = '30s',
     'iceberg.write.format.default' = 'orc',
     'iceberg.commit.retry.num-retries' = '5'
);
```

### Primary Key Tables

Primary key tables in Fluss are mapped to Iceberg tables with:

- **Primary key constraints**: The Iceberg table maintains the same primary key definition
- **Merge-on-read (MOR) strategy**: Updates and deletes are handled efficiently using Iceberg's MOR capabilities
- **Bucket partitioning**: Automatically partitioned by the primary key (the bucket key) using Iceberg's bucket transform with the bucket num of Fluss to align with Fluss

```sql title="Primary Key Table Example"
CREATE TABLE user_profiles (
    `user_id` BIGINT,
    `username` STRING,
    `email` STRING,
    `last_login` TIMESTAMP,
    `profile_data` STRING,
    PRIMARY KEY (`user_id`) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'bucket.num' = '4',
    'bucket.key' = 'user_id'
);
```

**Corresponding Iceberg table structure:**
```sql
CREATE TABLE user_profiles (
    user_id BIGINT,
    username STRING,
    email STRING,
    last_login TIMESTAMP,
    profile_data STRING,
    PRIMARY KEY (user_id) NOT ENFORCED
) PARTITIONED BY (bucket(user_id, 4));
```

### Log Tables

The table mapping for Fluss log tables varies depending on whether the bucket key is specified or not.

#### No Bucket Key

Log tables without a bucket key in Fluss are mapped to unpartitioned Iceberg tables containing only the user columns.

```sql title="Log Table without Bucket Key"
CREATE TABLE access_logs (
    `timestamp` TIMESTAMP,
    `user_id` BIGINT,
    `action` STRING,
    `ip_address` STRING
) WITH (
    'table.datalake.enabled' = 'true',
    'bucket.num' = '3'
);
```

**Corresponding Iceberg table:**
```sql
CREATE TABLE access_logs (
    timestamp TIMESTAMP,
    user_id BIGINT,
    action STRING,
    ip_address STRING
);
```

#### Single Bucket Key

Log tables with one bucket key in Fluss are mapped to Iceberg tables with:

- **Bucket partitioning**: Automatically partitioned by the bucket key using Iceberg's bucket transform with the bucket num of Fluss to align with Fluss

```sql title="Log Table with Bucket Key"
CREATE TABLE order_events (
    `order_id` BIGINT,
    `item_id` BIGINT,
    `amount` INT,
    `event_time` TIMESTAMP
) WITH (
    'table.datalake.enabled' = 'true',
    'bucket.num' = '5',
    'bucket.key' = 'order_id'
);
```

**Corresponding Iceberg table:**
```sql
CREATE TABLE order_events (
    order_id BIGINT,
    item_id BIGINT,
    amount INT,
    event_time TIMESTAMP
) PARTITIONED BY (bucket(order_id, 5));
```

### Partitioned Tables

For Fluss partitioned tables, Iceberg first partitions by Fluss partition keys, then follows the above rules:

```sql title="Partitioned Table Example"
CREATE TABLE daily_sales (
    `sale_id` BIGINT,
    `amount` DECIMAL(10,2),
    `customer_id` BIGINT,
    `sale_date` STRING,
    PRIMARY KEY (`sale_id`) NOT ENFORCED
) PARTITIONED BY (`sale_date`)
WITH (
    'table.datalake.enabled' = 'true',
    'bucket.num' = '4',
    'bucket.key' = 'sale_id'
);
```

**Corresponding Iceberg table:**
```sql
CREATE TABLE daily_sales (
    sale_id BIGINT,
    amount DECIMAL(10,2),
    customer_id BIGINT,
    sale_date STRING,
    PRIMARY KEY (sale_id) NOT ENFORCED
) PARTITIONED BY (IDENTITY(sale_date), bucket(sale_id, 4));
```

### System Columns

**Legacy** Iceberg tables (created by earlier Fluss versions) include three trailing system columns. Newly created **clean** tables do not include them.

| Column        | Type          | Description                                   |
|---------------|---------------|-----------------------------------------------|
| `__bucket`    | INT           | Fluss bucket identifier for data distribution |
| `__offset`    | BIGINT        | Fluss log offset for ordering and seeking     |
| `__timestamp` | TIMESTAMP_LTZ | Fluss log timestamp for temporal ordering     |

## Read Tables

### Reading with Apache Flink

When a table has the configuration `table.datalake.enabled = 'true'`, its data exists in two layers:

- Fresh data is retained in Fluss
- Historical data is tiered to Iceberg

#### Union Read of Data in Fluss and Iceberg
You can query a combined view of both layers with second-level latency which is called union read.

##### Prerequisites

You need to place the JARs required by Iceberg to read data into `${FLINK_HOME}/lib`. For detailed dependencies and JAR preparation instructions, refer to [🚀 Start Tiering Service to Iceberg](#start-tiering-service-to-iceberg).

##### Union Read

To read the full dataset, which includes both Fluss (fresh) and Iceberg (historical) data, simply query the table without any suffix.

**Table type support:**
- **Log tables**: Supported in both batch and streaming mode.
- **Primary key tables**: Supported in both batch and streaming mode. Updates tiered to Iceberg are written as equality deletes.

```sql title="Batch mode"
SET 'execution.runtime-mode' = 'batch';

-- Query will union data from Fluss and Iceberg
SELECT SUM(visit_count) FROM fluss_access_log;

-- Aggregations work across both data sources
SELECT COUNT(*), SUM(visit_count) FROM fluss_access_log;

-- Predicates are applied across both Fluss and Iceberg data
SELECT * FROM fluss_access_log WHERE visit_date >= '2024-01-01';
```

```sql title="Streaming mode"
SET 'execution.runtime-mode' = 'streaming';

-- Reads the latest Iceberg snapshot first, then continues from Fluss
SELECT * FROM fluss_access_log;
```

Flink first reads the latest Iceberg snapshot (tiered via tiering service), then switches to Fluss starting from the log offset matching that snapshot. This design minimizes Fluss storage requirements (reducing costs) while using Iceberg as a complete historical archive.

Key behavior for data retention:
- **Expired Fluss log data** (controlled by `table.log.ttl`) remains accessible via Iceberg if previously tiered
- **Cleaned-up partitions** in partitioned tables (controlled by `table.auto-partition.num-retention`) remain accessible via Iceberg if previously tiered

#### Lake-Only Read

To query only the data already tiered to Iceberg, add the `$lake` suffix to the table name:

```sql title="Lake-only read"
-- Reads only the data tiered to Iceberg, not the fresh data still in Fluss
SELECT * FROM fluss_access_log$lake;
```

Data becomes visible through `$lake` as soon as the tiering service commits it: each tiering round produces one Iceberg snapshot, and the commit is readable immediately once it succeeds — there's no separate flush or refresh step.

You can also query Iceberg's system tables through the `$lake$<system-table>` suffix, for example to inspect commit history via the `snapshots` table:

```sql title="Read Iceberg snapshots metadata"
-- Each row corresponds to one tiering commit
SELECT committed_at, snapshot_id, operation, summary FROM fluss_access_log$lake$snapshots;
```

### Reading with Other Engines

Since data tiered to Iceberg from Fluss is stored as standard Iceberg tables, you can use any Iceberg-compatible engine. Below is an example using [StarRocks](https://docs.starrocks.io/docs/data_source/catalog/iceberg/iceberg_catalog/):

#### StarRocks with Hadoop Catalog

```sql title="StarRocks SQL"
CREATE EXTERNAL CATALOG iceberg_catalog
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "hadoop",
    "iceberg.catalog.warehouse" = "/tmp/iceberg"
);
```

#### Query Examples

```sql title="Basic Query"
-- Basic query
SELECT COUNT(*) FROM iceberg_catalog.fluss.orders;
```

```sql title="Time Travel Query"
-- Time travel query
SELECT * FROM iceberg_catalog.fluss.orders FOR SYSTEM_VERSION AS OF 123456789;
```

```sql title="Query with bucket filtering for efficiency"
-- Bucket filtering query
SELECT * FROM iceberg_catalog.fluss.orders WHERE __bucket = 1 AND __offset >= 100;
```

> **NOTE**: The configuration values must match those used when configuring Iceberg as the lakehouse storage for Fluss in `server.yaml`.

## Data Type Mapping

When integrating with Iceberg, Fluss automatically converts between Fluss data types and Iceberg data types:

| Fluss Data Type               | Iceberg Data Type            | Notes               |
|-------------------------------|------------------------------|---------------------|
| BOOLEAN                       | BOOLEAN                      |                     |
| TINYINT                       | INTEGER                      | Promoted to INT     |
| SMALLINT                      | INTEGER                      | Promoted to INT     |
| INT                           | INTEGER                      |                     |
| BIGINT                        | LONG                         |                     |
| FLOAT                         | FLOAT                        |                     |
| DOUBLE                        | DOUBLE                       |                     |
| DECIMAL                       | DECIMAL                      |                     |
| STRING                        | STRING                       |                     |
| CHAR                          | STRING                       | Converted to STRING |
| DATE                          | DATE                         |                     |
| TIME                          | TIME                         |                     |
| TIMESTAMP                     | TIMESTAMP (without timezone) |                     |
| TIMESTAMP WITH LOCAL TIMEZONE | TIMESTAMP (with timezone)    |                     |
| BINARY                        | BINARY                       |                     |
| BYTES                         | BINARY                       | Converted to BINARY |
| ARRAY                         | LIST                         |                     |
| MAP                           | MAP                          |                     |
| ROW                           | STRUCT                       |                     |

## Maintenance and Optimization

### Auto Compaction

The table option `table.datalake.auto-compaction` (disabled by default) provides per-table control over automatic compaction.
When enabled for a specific table, compaction is automatically triggered during write operations to that table by the tiering service.

:::note
Tiering-managed auto compaction is currently only supported for legacy Iceberg lake tables (tables that still carry the `__bucket`/`__offset`/`__timestamp` system columns). Newly created ("clean") Iceberg lake tables contain only user columns and have no `__bucket` column to scope per-bucket compaction, so `table.datalake.auto-compaction` is a no-op for them (a warning is logged by the tiering service). Use external Iceberg compaction to maintain small files for such tables.
:::

#### Configuration

As noted above, `table.datalake.auto-compaction` only takes effect for legacy tables. The following shows the option syntax; it is a no-op on a newly created clean table.

```sql title="Flink SQL (legacy tables only)"
CREATE TABLE example_table (
    id BIGINT,
    data STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.auto-compaction' = 'true'
);
```

#### Compaction Benefits

- **Performance**: Reduces file count and improves query performance
- **Storage**: Optimizes storage usage by removing duplicate data
- **Maintenance**: Automatically handles data organization

### Snapshot Metadata

Fluss adds specific metadata to Iceberg snapshots for traceability:

- **commit-user**: Set to `__fluss_lake_tiering` to identify Fluss-generated snapshots
- **fluss-offsets**: JSON string containing the Fluss bucket offset mapping to track the tiering progress

#### Non-Partitioned Tables

For non-partitioned tables, the metadata structure of `fluss-offsets` is:

```json
[
  {"bucket": 0, "offset": 1234},
  {"bucket": 1, "offset": 5678},
  {"bucket": 2, "offset": 9012}
]
```

#### Partitioned Tables

For partitioned tables, the metadata structure includes partition information:

```json
[
  {
    "partition_name": "date=2025",
    "partition_id": 0,
    "bucket": 0,
    "offset": 3
  },
  {
    "partition_name": "date=2025",
    "partition_id": 1,
    "bucket": 0,
    "offset": 3
  }
]
```

#### Metadata Fields Explanation

| Field            | Description                                  | Example                      |
|------------------|----------------------------------------------|------------------------------|
| `partition_id`   | Unique identifier in Fluss for the partition | `0`, `1`                     |
| `bucket`         | Bucket identifier within the partition       | `0`, `1`, `2`                |
| `partition_name` | Human-readable partition name                | `"date=2025"`, `"date=2026"` |
| `offset`         | Offset within the partition's log            | `3`, `1000`                  |


## Current Limitations

- **Multiple bucket keys**: Not supported until Iceberg implements multi-argument partition transforms
