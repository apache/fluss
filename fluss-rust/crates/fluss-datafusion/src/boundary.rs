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

//! The rows that a query reads from a table it uses more than once.
use crate::FlussTableProvider;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::{DefaultTableSource, provider_as_source};
use datafusion::error::Result;
use datafusion::logical_expr::{LogicalPlan, TableScan};
use datafusion::optimizer::{AnalyzerRule, OptimizerConfig, OptimizerRule};
use fluss_lake::{FlussLakeReadContext, FlussLakeScan, FlussLakeTable};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::OnceCell;

/// The lake snapshot and end offsets that all uses of a table in one query share.
#[derive(Debug)]
pub(crate) struct ReadBoundary {
    uses: Vec<FlussLakeScan>,
    context: OnceCell<FlussLakeReadContext>,
}

impl ReadBoundary {
    /// Captures the boundary on the first call.
    pub(crate) async fn get(
        &self,
        table: &FlussLakeTable,
    ) -> fluss_lake::Result<&FlussLakeReadContext> {
        self.context
            .get_or_try_init(|| table.capture_read_context_for(&self.uses))
            .await
    }
}

/// Lets a query that uses a table more than once read the same rows each time.
///
/// DataFusion plans every use on its own, up to the offsets that are the latest at that moment.
/// As an analyzer rule, this works even if a session turns the optimizer off. It is also the last
/// optimizer rule, because the boundary covers only the partitions that match the filters of the
/// scans, and the optimizer moves the filters there.
#[derive(Debug)]
pub(crate) struct ShareReadBoundary;

impl ShareReadBoundary {
    pub(crate) const NAME: &str = "fluss_share_read_boundary";

    fn share(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let mut uses: HashMap<_, Vec<_>> = HashMap::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(table) = fluss_table(scan)
            {
                let (lake_scan, _) = table.new_scan(&scan.filters);
                uses.entry(table.id()).or_default().push(lake_scan);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        uses.retain(|_, uses| uses.len() > 1);
        let boundaries: HashMap<_, _> = uses
            .into_iter()
            .map(|(table, uses)| {
                let context = OnceCell::new();
                (table, Arc::new(ReadBoundary { uses, context }))
            })
            .collect();
        plan.transform_down_with_subqueries(|mut node| {
            if let LogicalPlan::TableScan(scan) = &mut node
                && let Some(table) = fluss_table(scan)
            {
                let mut table = table.clone();
                // Also replaces the boundary from an earlier run of the plan.
                table.boundary = boundaries.get(&table.id()).cloned();
                scan.source = provider_as_source(Arc::new(table));
                return Ok(Transformed::yes(node));
            }
            Ok(Transformed::no(node))
        })
    }
}

impl AnalyzerRule for ShareReadBoundary {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(Self::share(plan)?.data)
    }
}

impl OptimizerRule for ShareReadBoundary {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        Self::share(plan)
    }
}

fn fluss_table(scan: &TableScan) -> Option<&FlussTableProvider> {
    let source = scan.source.downcast_ref::<DefaultTableSource>()?;
    source.table_provider.downcast_ref()
}
