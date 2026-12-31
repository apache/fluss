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

`SELECT` and `INSERT INTO` work on log tables in the ARROW format. With lake storage enabled, only `INSERT INTO` works for now. Primary key tables are listed but can't be queried yet.

A query reads up to the latest offsets at the time it is planned. A table that a query references twice is planned twice, so the two scans can end at different offsets.

A view belongs to the table it was created on. If the table is dropped and recreated, run `CREATE OR REPLACE VIEW`.

`INSERT INTO` returns after the servers have acknowledged all rows. It isn't atomic: if it fails, the rows written so far stay in the table.

## Pushdown

Only the columns that the query needs are read. Comparisons, `IN` and `IS NULL` on integer, string, date and timestamp columns are pushed down, also combined with `AND` and `OR`. They skip partitions and buckets that can't match. If the table collects statistics (`table.statistics.columns`), the servers also skip record batches. DataFusion evaluates all other filters.
