// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A Fluss table as a DataFusion table.

use crate::boundary::ReadBoundary;
use crate::external;
use crate::filter::to_predicate;
use crate::scan::FlussScanExec;
use crate::sink::FlussAppendSink;
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Constraint, Constraints, SchemaExt, not_impl_err, plan_err};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::error::Result;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use fluss::client::FlussConnection;
use fluss::metadata::TableInfo;
use fluss::record::to_arrow_schema;
use fluss_lake::{FlussLakeScan, FlussLakeTable};
use std::collections::HashMap;
use std::sync::Arc;

/// A Fluss table as a DataFusion table.
///
/// A query reads up to the offsets that are the latest when it is planned. A primary key table
/// returns the current row of each key.
///
/// A query that uses the table more than once only reads the same rows each time if the table comes
/// from a catalog that was added with [`FlussCatalogProvider::register`].
///
/// [`FlussCatalogProvider::register`]: crate::FlussCatalogProvider::register
#[derive(Debug, Clone)]
pub struct FlussTableProvider {
    connection: Arc<FlussConnection>,
    table_info: TableInfo,
    schema: SchemaRef,
    constraints: Constraints,
    lake: FlussLakeTable,
    lake_only: bool,
    /// Set for a query that uses the table more than once.
    pub(crate) boundary: Option<Arc<ReadBoundary>>,
}

impl FlussTableProvider {
    /// Creates the table from its metadata, without contacting the cluster.
    pub fn try_new(connection: Arc<FlussConnection>, table_info: TableInfo) -> Result<Self> {
        let schema = to_arrow_schema(table_info.row_type()).map_err(external)?;
        let mut constraints = Vec::new();
        if table_info.has_primary_key() {
            let columns = table_info.schema.primary_key_indexes();
            constraints.push(Constraint::PrimaryKey(columns));
        }
        Ok(Self {
            lake: FlussLakeTable::new(connection.clone(), &table_info.table_path),
            connection,
            table_info,
            schema,
            constraints: Constraints::new_unverified(constraints),
            lake_only: false,
            boundary: None,
        })
    }

    /// Sets lake properties, see [`FlussCatalogProvider::with_lake_properties`].
    ///
    /// [`FlussCatalogProvider::with_lake_properties`]: crate::FlussCatalogProvider::with_lake_properties
    pub fn with_lake_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.lake = self.lake.with_catalog_properties(properties);
        self
    }

    /// Reads only the rows that are already in the lake, without the newer ones in Fluss.
    pub fn with_lake_only(mut self, lake_only: bool) -> Self {
        self.lake_only = lake_only;
        self
    }

    /// Table IDs are only unique within a cluster.
    pub(crate) fn id(&self) -> (*const FlussConnection, i64) {
        (Arc::as_ptr(&self.connection), self.table_info.table_id)
    }

    /// Returns a scan and the filters that it evaluates.
    pub(crate) fn new_scan(&self, filters: &[Expr]) -> (FlussLakeScan, Vec<Expr>) {
        let mut scan = self.lake.new_scan().with_lake_only(self.lake_only);
        let mut pushed_filters = Vec::new();
        for filter in filters {
            if let Some(predicate) = to_predicate(filter) {
                scan = scan.with_filter(predicate);
                pushed_filters.push(filter.clone());
            }
        }
        (scan, pushed_filters)
    }
}

#[async_trait]
impl TableProvider for FlussTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.constraints)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| match to_predicate(filter) {
                // Not `Exact`: DataFusion can still rewrite the filter before the scan, into one
                // that isn't translated.
                Some(_) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table_path = &self.table_info.table_path;
        let schema = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema.clone(),
        };
        // Planning loads the table again, and it may have new columns or be recreated by then.
        let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        let (scan, pushed_filters) = self.new_scan(filters);
        let scan = scan
            .with_projection_by_names(columns)
            .with_max_batch_size(state.config().batch_size());
        let plan = match &self.boundary {
            Some(boundary) => {
                let context = boundary.get(&self.lake).await.map_err(external)?;
                scan.plan_with_context(context).await
            }
            None => scan.plan().await,
        }
        .map_err(external)?;
        if plan.read_context().table_id() != self.table_info.table_id {
            return plan_err!("{table_path} was recreated, create the query or view again");
        }
        // The first batch is usually enough, so other buckets would be opened for nothing.
        let target_partitions = match limit {
            Some(limit) if limit <= state.config().batch_size() => 1,
            _ => state.config().target_partitions(),
        };
        let reader = scan.new_reader();
        // Buckets wait for each other, and the server deletes old snapshots meanwhile.
        reader
            .lease_kv_snapshots(plan.splits())
            .await
            .map_err(external)?;
        Ok(Arc::new(FlussScanExec::new(
            table_path.clone(),
            pushed_filters,
            reader,
            &plan,
            target_partitions,
        )))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table_path = &self.table_info.table_path;
        if self.table_info.has_primary_key() {
            return not_impl_err!("Writing to the primary key table {table_path}");
        }
        if self.lake_only {
            return not_impl_err!("Writing to the lake data of {table_path}");
        }
        if insert_op != InsertOp::Append {
            return not_impl_err!("{insert_op} for the Fluss table {table_path}");
        }
        self.schema
            .logically_equivalent_names_and_types(&input.schema())?;
        let sink = FlussAppendSink::new(
            self.connection.clone(),
            table_path.clone(),
            self.table_info.table_id,
            self.schema.clone(),
        );
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))
    }
}
