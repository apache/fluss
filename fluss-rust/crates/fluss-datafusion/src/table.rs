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

use crate::external;
use crate::filter::to_predicate;
use crate::scan::FlussScanExec;
use crate::sink::FlussAppendSink;
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{SchemaExt, not_impl_err, plan_err};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::error::Result;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use fluss::client::FlussConnection;
use fluss::metadata::TableInfo;
use fluss::record::to_arrow_schema;
use fluss_lake::FlussLakeTable;
use std::sync::Arc;

/// A Fluss table as a DataFusion table.
///
/// Each scan reads up to the offsets that are the latest when the query is planned.
#[derive(Debug)]
pub struct FlussTableProvider {
    connection: Arc<FlussConnection>,
    table_info: TableInfo,
    schema: SchemaRef,
}

impl FlussTableProvider {
    /// Creates the table from its metadata, without contacting the cluster.
    pub fn try_new(connection: Arc<FlussConnection>, table_info: TableInfo) -> Result<Self> {
        let schema = to_arrow_schema(table_info.row_type()).map_err(external)?;
        Ok(Self {
            connection,
            table_info,
            schema,
        })
    }
}

#[async_trait]
impl TableProvider for FlussTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let table_path = &self.table_info.table_path;
        // Lake storage can be enabled after a view was created.
        let admin = self.connection.get_admin().map_err(external)?;
        let table_info = admin.get_table_info(table_path).await.map_err(external)?;
        let table_config = &table_info.table_config;
        let lake_enabled = table_config.is_datalake_enabled().map_err(external)?;
        if table_info.has_primary_key() || lake_enabled {
            // Without KV snapshots and lake files, they are readable only while the log is complete.
            return not_impl_err!("Reading the primary key or lake-enabled table {table_path}");
        }

        let schema = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema.clone(),
        };
        // Planning loads the table again, and it may have new columns or be recreated by then.
        let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        let mut scan = FlussLakeTable::new(self.connection.clone(), table_path)
            .new_scan()
            .with_projection_by_names(columns)
            .with_max_batch_size(state.config().batch_size());
        let mut pushed_filters = Vec::new();
        for filter in filters {
            if let Some(predicate) = to_predicate(filter) {
                scan = scan.with_filter(predicate);
                pushed_filters.push(filter.clone());
            }
        }
        let plan = scan.plan().await.map_err(external)?;
        if plan.read_context().table_id() != self.table_info.table_id {
            return plan_err!("{table_path} was recreated, create the query or view again");
        }
        Ok(Arc::new(FlussScanExec::new(
            table_path.clone(),
            pushed_filters,
            scan.new_reader(),
            &plan,
            state.config().target_partitions(),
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
