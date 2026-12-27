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

//! Physical plan of a Fluss table scan.

use crate::external;
use crate::memory::PoolBudget;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, stats::Precision};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use fluss::metadata::TablePath;
use fluss_lake::{FlussLakeError, FlussLakeReadPlan, FlussLakeReadSplit, FlussLakeReader};
use futures::TryStreamExt;
use std::cmp::Reverse;
use std::fmt::{self, Formatter};
use std::sync::Arc;

/// Reads the splits of a planned scan. Running it again reads the same rows, or fails if Fluss no
/// longer keeps them.
#[derive(Clone, Debug)]
pub(crate) struct FlussScanExec {
    table_path: TablePath,
    filters: Vec<Expr>,
    reader: FlussLakeReader,
    /// Splits of each output partition, read one after another.
    partitions: Vec<Vec<FlussLakeReadSplit>>,
    properties: Arc<PlanProperties>,
}

impl FlussScanExec {
    pub(crate) fn new(
        table_path: TablePath,
        filters: Vec<Expr>,
        reader: FlussLakeReader,
        plan: &FlussLakeReadPlan,
        target_partitions: usize,
    ) -> Self {
        let partitions = assign_splits(
            plan.splits(),
            target_partitions,
            FlussLakeReadSplit::estimated_rows,
        );
        // Not declared as hash partitioned by the bucket key: DataFusion would join the buckets
        // with rows placed by its own hash function.
        let properties = PlanProperties::new(
            EquivalenceProperties::new(plan.schema()),
            Partitioning::UnknownPartitioning(partitions.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            table_path,
            filters,
            reader,
            partitions,
            properties: Arc::new(properties),
        }
    }
}

/// Gives each split, largest first, to the partition with the fewest rows.
fn assign_splits<T: Clone>(
    splits: &[T],
    target_partitions: usize,
    estimated_rows: impl Fn(&T) -> Option<usize>,
) -> Vec<Vec<T>> {
    let known: Vec<_> = splits.iter().filter_map(&estimated_rows).collect();
    let average = known.iter().sum::<usize>() / known.len().max(1);
    // KV snapshots have no row count. Zero rows would put all of them into one partition.
    let rows = |split: &T| estimated_rows(split).unwrap_or(average).max(1);
    let mut splits = splits.to_vec();
    splits.sort_by_key(|split| Reverse(rows(split)));
    let mut partitions = vec![(0, Vec::new()); target_partitions.min(splits.len()).max(1)];
    for split in splits {
        let (assigned_rows, partition) = partitions
            .iter_mut()
            .min_by_key(|(assigned_rows, _)| *assigned_rows)
            .expect("at least one partition");
        *assigned_rows += rows(&split);
        partition.push(split);
    }
    partitions.into_iter().map(|(_, splits)| splits).collect()
}

impl DisplayAs for FlussScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        let schema = self.schema();
        let columns: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let splits: usize = self.partitions.iter().map(Vec::len).sum();
        write!(
            f,
            "FlussScanExec: table={}, projection=[{}], splits={splits}",
            self.table_path,
            columns.join(", ")
        )?;
        if !self.filters.is_empty() {
            let filters: Vec<_> = self.filters.iter().map(Expr::to_string).collect();
            write!(f, ", filters=[{}]", filters.join(", "))?;
        }
        Ok(())
    }
}

impl ExecutionPlan for FlussScanExec {
    fn name(&self) -> &str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        self.replace_children(children, options)
    }

    /// Recursive queries call this before every step. Each step needs its own share of the lease,
    /// because a read gives it up at the end.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scan = Arc::unwrap_or_clone(self);
        scan.reader = scan.reader.fork();
        Ok(Arc::new(scan))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let reservation = MemoryConsumer::new(format!("{}[{partition}]", self.name()))
            .register(context.memory_pool());
        let batches = self
            .reader
            .clone()
            .with_memory_budget(Arc::new(PoolBudget(reservation)))
            .read_splits(&self.partitions[partition])
            .map_err(external)?
            .map_err(|error| match error {
                FlussLakeError::MemoryLimitExceeded(message) => {
                    DataFusionError::ResourcesExhausted(message)
                }
                error => external(error),
            });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let partitions = match args.partition() {
            Some(partition) => &self.partitions[partition..=partition],
            None => &self.partitions,
        };
        let rows: Option<usize> = partitions
            .iter()
            .flatten()
            .map(FlussLakeReadSplit::estimated_rows)
            .sum();
        let mut statistics = Statistics::new_unknown(&self.schema());
        if let Some(rows) = rows {
            // Counted before filtering.
            statistics.num_rows = Precision::Inexact(rows);
        }
        Ok(Arc::new(statistics))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_are_balanced_by_rows() {
        let assign = |splits: &[usize], target| assign_splits(splits, target, |rows| Some(*rows));
        assert_eq!(assign(&[2, 90, 3, 100], 2), [vec![100], vec![90, 3, 2]]);
        assert_eq!(assign(&[1, 2], 8), [vec![2], vec![1]]);
        // DataFusion needs a partition to run even if there is nothing to read.
        assert_eq!(assign(&[], 8), [[0_usize; 0]]);
    }

    #[test]
    fn splits_without_a_row_count_are_spread() {
        let assign = |splits: &[Option<usize>]| assign_splits(splits, 2, |rows| *rows);
        assert_eq!(assign(&[None; 4]), [[None; 2]; 2]);
        // They count as the average of 20 rows.
        assert_eq!(
            assign(&[Some(30), None, Some(10), None]),
            [vec![Some(30), Some(10)], vec![None, None]]
        );
    }
}
