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

//! Snapshot bootstrap followed by the logical Fluss changelog.

use crate::error::execution_client_error;
use crate::executor::{PhysicalProjection, predicate_evaluation_error};
use crate::table::full_changelog;
use crate::{FlussLakeError, FlussLakeReadContext, FlussLakeScan, Result};
use arrow::record_batch::RecordBatch;
use fluss::client::{FlussTable, FollowLogEvent, ReadMemoryBudget};
use fluss::metadata::TableBucket;
use fluss::predicate::{BoundPredicate, PredicateEvaluator};
use fluss::record::{ChangeType, ScanBatch};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

mod bootstrap;
mod checkpoint;
pub use checkpoint::UnionReadCheckpoint;
mod discovery;
pub use bootstrap::BootstrapTask;

/// Initial import and subsequent changes for the captured buckets.
#[non_exhaustive]
pub enum UnionReadEvent {
    /// Rows in the bounded view. Stage these until the bootstrap is complete.
    Snapshot {
        task: BootstrapTask,
        batch: RecordBatch,
    },
    /// All rows of this task were emitted. Commit its staging data with this token
    /// to skip the task if bootstrap is interrupted before the global marker.
    SnapshotTaskFinished(BootstrapTask),
    /// A source batch used a newer schema. Output still uses the captured schema.
    SchemaChanged { captured: i32, observed: i32 },
    /// All snapshot rows have been emitted. Commit them with these next offsets.
    SnapshotFinished(UnionReadCheckpoint),
    /// Commit all batches and their exclusive source offsets together. Progress can
    /// advance even when no row passes the predicate. Merge these offsets into the
    /// checkpoint: buckets absent from this event retain their previous position.
    Changes {
        batches: Vec<UnionReadChangeBatch>,
        next_offsets: HashMap<TableBucket, i64>,
    },
    /// Stage rows from the KV baseline of a newly discovered bucket until BucketReady.
    BucketSnapshot {
        bucket: TableBucket,
        batch: RecordBatch,
    },
    /// Publish this bucket's staged rows and insert its next offset into the checkpoint
    /// together. For a log-only start there are no staged rows.
    BucketReady {
        bucket: TableBucket,
        next_offset: i64,
    },
    /// Remove these buckets from the checkpoint. The positions are the next unread
    /// offsets, not proof that the dropped partitions were fully consumed.
    PartitionsDropped(HashMap<TableBucket, i64>),
}

/// A physically filtered and projected Arrow batch from one bucket.
pub struct UnionReadChangeBatch {
    pub bucket: TableBucket,
    pub batch: RecordBatch,
    /// One kind per output row for PK tables; absent for append tables.
    pub change_types: Option<Vec<ChangeType>>,
}

/// Dropping the stream releases its scanner and pending bootstrap work.
pub type UnionReadStream = BoxStream<'static, Result<UnionReadEvent>>;

/// A fixed-schema snapshot followed by changes. The assignment is fixed by default.
#[derive(Clone)]
pub struct FlussLakeStreamReader {
    scan: FlussLakeScan,
    memory_budget: Option<Arc<dyn ReadMemoryBudget>>,
    bootstrap_concurrency: NonZeroUsize,
    discovery_interval: Option<Duration>,
}

impl FlussLakeScan {
    /// Open a snapshot-and-follow reader using this scan's configuration.
    pub fn new_stream(&self) -> FlussLakeStreamReader {
        FlussLakeStreamReader {
            scan: self.clone(),
            memory_budget: None,
            bootstrap_concurrency: NonZeroUsize::new(2).unwrap(),
            discovery_interval: None,
        }
    }
}

impl FlussLakeStreamReader {
    fn view_digest(&self, context: &FlussLakeReadContext) -> Result<[u8; 32]> {
        let mut boundary = context.to_protobuf()?;
        boundary
            .log_ranges
            .sort_by_key(|r| (r.partition_id, r.bucket_id));
        let schema = context.table_schema();
        let bound = self.scan.bind(schema.row_type())?;
        let mut digest = Sha256::new();
        digest.update(Sha256::digest(boundary.encode_to_vec()));
        digest.update(bound.filter_digest);
        if self.discovery_interval.is_some() {
            digest.update(b"partition-discovery");
        }
        for index in bound
            .projection
            .unwrap_or_else(|| (0..schema.columns().len()).collect())
        {
            digest.update(schema.columns()[index].id().to_be_bytes());
            digest.update((index as u64).to_be_bytes());
        }
        Ok(digest.finalize().into())
    }

    /// Limit retained PK state during bootstrap, as on the bounded reader.
    pub fn with_memory_budget(mut self, budget: Arc<dyn ReadMemoryBudget>) -> Self {
        self.memory_budget = Some(budget);
        self
    }

    /// Maximum number of active snapshot tasks in this reader. Defaults to two;
    /// one reads sequentially. Live log polling is unaffected.
    pub fn with_bootstrap_concurrency(mut self, limit: NonZeroUsize) -> Self {
        self.bootstrap_concurrency = limit;
        self
    }

    /// Discover new partitions while following a full-table or partition-predicate context.
    /// The interval must be positive. Use a single discoverer per logical subscription;
    /// workers assigned fixed ranges should leave discovery disabled.
    pub fn with_partition_discovery(mut self, interval: Duration) -> Self {
        self.discovery_interval = Some(interval);
        self
    }

    /// Bootstrap from a captured boundary; then follow from each exclusive stop.
    pub async fn start(&self, context: &FlussLakeReadContext) -> Result<UnionReadStream> {
        self.resume_bootstrap(context, &[]).await
    }

    /// Retry bootstrap, skipping only tasks whose output the sink durably staged.
    /// Tokens must belong to the same view and physical plan. Discard uncommitted
    /// task output before retrying; publish the staged view at SnapshotFinished.
    pub async fn resume_bootstrap(
        &self,
        context: &FlussLakeReadContext,
        completed: &[BootstrapTask],
    ) -> Result<UnionReadStream> {
        let (changes, offsets) = self.follow(context, None).await?;
        let cp = UnionReadCheckpoint {
            view_digest: self.view_digest(context)?,
            next_offsets: offsets,
        };
        let snapshot = self.bootstrap(context, &cp.view_digest, completed).await?;
        let marker = stream::iter([Ok(UnionReadEvent::SnapshotFinished(cp))]);
        Ok(crate::reader::stop_after_first_error(
            snapshot.chain(marker).chain(changes).boxed(),
        ))
    }

    /// Resume only after the bootstrap was committed. Offsets are the next unread
    /// positions for the selected buckets, excluding confirmed partition drops. Restore the original
    /// projection and predicate; changing the view requires a fresh bootstrap.
    pub async fn resume(
        &self,
        context: &FlussLakeReadContext,
        checkpoint: UnionReadCheckpoint,
    ) -> Result<UnionReadStream> {
        if self.view_digest(context)? != checkpoint.view_digest {
            return Err(FlussLakeError::InvalidReadContext(
                "stream checkpoint belongs to a different boundary, filter or projection".into(),
            ));
        }
        Ok(self.follow(context, Some(checkpoint.next_offsets)).await?.0)
    }

    async fn follow(
        &self,
        context: &FlussLakeReadContext,
        resume: Option<HashMap<TableBucket, i64>>,
    ) -> Result<(UnionReadStream, HashMap<TableBucket, i64>)> {
        let scan = &self.scan;
        scan.validate_configuration()?;
        if scan.lake_only() || context.is_lake_only() || scan.table_path() != context.table_path() {
            return Err(FlussLakeError::InvalidReadContext(
                "follow requires a union boundary for the same table".into(),
            ));
        }
        let connection = scan.connection();
        let admin = connection
            .get_admin()
            .map_err(|e| execution_client_error("open admin", e))?;
        let info = context.table_info(
            &admin
                .get_table_info(scan.table_path())
                .await
                .map_err(|e| execution_client_error("open follow table", e))?,
        )?;
        if info.has_primary_key() && !full_changelog(&info) {
            return Err(FlussLakeError::PlanningFailed(
                "streaming UnionRead on a primary-key table requires table.changelog.image=FULL"
                    .into(),
            ));
        }
        let row_type = info.row_type();
        let bound = scan.bind(row_type)?;
        let offsets: HashMap<_, _> = {
            let mut select = crate::planner::bucket_selector(context, &info, &bound.filter)?;
            let partitions = crate::pruning::PartitionPruner::new(
                row_type,
                context.partition_keys(),
                &bound.filter,
            );
            context
                .log_ranges()
                .iter()
                .filter(|r| {
                    let crate::FlussLakeLogPartition::Ordinary(p) = r.partition();
                    select(r.table_bucket().bucket_id(), r.bucket_count())
                        && partitions.partition_identity_may_match(p)
                })
                .map(|r| (r.table_bucket().clone(), r.stop_offset()))
                .collect()
        };
        let discovery = self
            .discovery_interval
            .map(|interval| {
                discovery::Discovery::new(
                    self,
                    context,
                    &info,
                    admin.clone(),
                    bound.filter.clone(),
                    interval,
                )
            })
            .transpose()?;
        let (offsets, retired) = if let Some(mut restored) = resume {
            let retired = checkpoint::validate_offsets(
                context,
                &admin,
                &offsets,
                &mut restored,
                discovery.as_ref(),
            )
            .await?;
            (restored, retired)
        } else {
            (offsets, HashMap::new())
        };
        let physical =
            PhysicalProjection::resolve(row_type, bound.projection.as_deref(), &bound.filter, &[])?;
        let projection = bound
            .projection
            .as_ref()
            .filter(|p| p.len() != physical.field_indexes.len())
            .map(|p| (0..p.len()).collect());
        let table = FlussTable::new(connection, connection.get_metadata(), info);
        let mut log = table.new_scan();
        if bound.projection.is_some() {
            log = log
                .project(&physical.field_indexes)
                .map_err(predicate_evaluation_error)?;
        }
        if !table.get_table_info().has_primary_key()
            && let Some(filter) = bound.filter.to_pushdown_predicate()
        {
            log = log.filter(filter).map_err(predicate_evaluation_error)?;
        }
        let mut reader = log
            .create_follow_log_reader(offsets.clone())
            .map_err(|e| execution_client_error("open follow reader", e))?;
        let discovered = if let Some(discovery) = discovery {
            let (tx, rx) = futures::channel::mpsc::unbounded();
            reader = reader.with_additional_assignments(rx);
            Some(discovery.events(offsets.keys().cloned().collect(), tx))
        } else {
            None
        };
        let transform = FollowBatches {
            filter: match bound.filter {
                BoundPredicate::AlwaysTrue => None,
                f => Some(f.into_evaluator().map_err(predicate_evaluation_error)?),
            },
            projection,
            max_size: scan.max_batch_size(),
        };
        let captured = context.schema_id();
        let changes = stream::try_unfold(
            (reader, transform, captured),
            move |(mut reader, transform, mut highest)| async move {
                let Some(event) = reader
                    .next_event()
                    .await
                    .map_err(|e| execution_client_error("read live changelog", e))?
                else {
                    return Ok(None);
                };
                let mut events = VecDeque::new();
                match event {
                    FollowLogEvent::PartitionsDropped(d) => {
                        events.push_back(UnionReadEvent::PartitionsDropped(d))
                    }
                    FollowLogEvent::Data {
                        batches,
                        next_offsets,
                    } => {
                        let mut output = Vec::new();
                        for batch in batches {
                            if batch.schema_id() > highest {
                                highest = batch.schema_id();
                                events.push_back(UnionReadEvent::SchemaChanged {
                                    captured,
                                    observed: highest,
                                });
                            }
                            transform.apply(batch, &mut output)?;
                        }
                        events.push_back(UnionReadEvent::Changes {
                            batches: output,
                            next_offsets,
                        });
                    }
                    _ => return Err(FlussLakeError::Internal("unsupported follow event".into())),
                }
                Ok(Some((
                    stream::iter(events.into_iter().map(Ok)),
                    (reader, transform, highest),
                )))
            },
        )
        .try_flatten()
        .boxed();
        let changes = match discovered {
            Some(discoveries) => stream::select(changes, discoveries).boxed(),
            None => changes,
        };
        let drops = (!retired.is_empty()).then_some(Ok(UnionReadEvent::PartitionsDropped(retired)));
        Ok((
            crate::reader::stop_after_first_error(stream::iter(drops).chain(changes).boxed()),
            offsets,
        ))
    }
}

struct FollowBatches {
    filter: Option<PredicateEvaluator>,
    projection: Option<Vec<usize>>,
    max_size: Option<usize>,
}

impl FollowBatches {
    fn apply(&self, source: ScanBatch, out: &mut Vec<UnionReadChangeBatch>) -> Result<()> {
        let bucket = source.bucket().clone();
        let mask = self
            .filter
            .as_ref()
            .map(|f| f.evaluate_batch(source.batch()))
            .transpose()
            .map_err(predicate_evaluation_error)?;
        let types = source.change_types().map(|kinds| match &mask {
            Some(m) => kinds
                .iter()
                .zip(m.iter())
                .filter_map(|(k, pass)| (pass == Some(true)).then_some(*k))
                .collect::<Vec<_>>(),
            None => kinds.to_vec(),
        });
        let Some(batch) = crate::executor::select_output_rows(
            source.into_batch(),
            mask.as_ref(),
            self.projection.as_deref(),
        )?
        else {
            return Ok(());
        };
        let limit = self.max_size.unwrap_or(usize::MAX);
        if batch.num_rows() <= limit {
            if batch.num_rows() > 0 {
                out.push(UnionReadChangeBatch {
                    bucket,
                    batch,
                    change_types: types,
                });
            }
        } else {
            for i in (0..batch.num_rows()).step_by(limit) {
                let n = limit.min(batch.num_rows() - i);
                out.push(UnionReadChangeBatch {
                    bucket: bucket.clone(),
                    batch: batch.slice(i, n),
                    change_types: types.as_ref().map(|v| v[i..i + n].to_vec()),
                });
            }
        }
        Ok(())
    }
}
