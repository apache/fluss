<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Fluss for Apache DataFusion

`fluss-datafusion` registers a Fluss cluster as a [DataFusion](https://datafusion.apache.org) catalog, so that SQL over Fluss tables runs inside your process.

```rust,no_run
# use datafusion::error::Result;
# use datafusion::prelude::SessionContext;
# use fluss::client::FlussConnection;
# use fluss_datafusion::register_fluss;
# use std::sync::Arc;
# async fn query(connection: Arc<FlussConnection>) -> Result<()> {
let ctx = SessionContext::new();
register_fluss(&ctx, "fluss", connection).await?;
ctx.sql("SELECT region, count(*) FROM fluss.shop.orders GROUP BY region")
    .await?
    .show()
    .await?;
# Ok(())
# }
```

`SELECT` works on log tables, and on primary key tables, which return the current row of each key. Tables need the default formats: ARROW for `table.log.format` and COMPACTED for `table.kv.format`. `INSERT INTO` works on log tables.

A query reads up to the latest offsets at the time it is planned. If it uses a table more than once, it reads the same rows each time.

A view belongs to the table it was created on. If the table is dropped and recreated, run `CREATE OR REPLACE VIEW`.

`INSERT INTO` returns after the servers have acknowledged all rows. It isn't atomic: if it fails, the rows written so far stay in the table.

## Lake storage

A table with lake storage returns the rows of its latest readable lake snapshot together with the newer rows in Fluss. `orders$lake` returns only the rows in the lake.

This works for Paimon tables, and for Iceberg log tables in a REST catalog on S3-compatible storage. An Iceberg primary key table can't be queried once it has data in the lake.

Lake files are read with the properties of the table, which don't include credentials. To add them, or to change other properties, register the catalog yourself:

```rust,no_run
# use datafusion::error::Result;
# use datafusion::prelude::SessionContext;
# use fluss::client::FlussConnection;
# use fluss_datafusion::FlussCatalogProvider;
# use std::collections::HashMap;
# use std::sync::Arc;
# async fn register(ctx: &SessionContext, connection: Arc<FlussConnection>, secret_key: String) -> Result<()> {
let properties = HashMap::from([
    ("table.datalake.paimon.s3.secret-key".to_string(), secret_key),
]);
let catalog = FlussCatalogProvider::try_new(connection)
    .await?
    .with_lake_properties(properties);
Arc::new(catalog).register(ctx, "fluss");
# Ok(())
# }
```

## Memory

A primary key table is read from a snapshot, and the rows changed since then are kept in memory. They count towards the memory limit of the DataFusion session, and the query fails if they exceed it.

## Features

All features are enabled by default. `kv-snapshot` reads primary key tables that aren't in the lake yet, and builds RocksDB. `paimon` and `iceberg` read tables in these formats.

Fluss keeps snapshots and older log segments in remote storage. To read them from S3 or OSS, also enable `storage-s3` or `storage-oss` of `fluss-rs`.

## Pushdown

Only the columns that the query needs are read, except from KV snapshots, which store whole rows. Comparisons, `IN` and `IS NULL` on integer, string, date and timestamp columns are pushed down, also combined with `AND` and `OR`. They skip partitions and buckets that can't match. If the table collects statistics (`table.statistics.columns`), the servers also skip record batches. DataFusion evaluates all other filters.
