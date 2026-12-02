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

use super::*;
use crate::boundary::{
    collect_kv_snapshots, list_server_offsets, partition_bucket_count, partition_identity,
    required_offset, retain_live_ranges,
};
use crate::partition::PartitionScope;
use crate::pruning::PartitionPruner;
use crate::{FlussLakeLogPartition, FlussLakeLogRange, FlussLakePartitionIdentity};
use fluss::client::FlussAdmin;
use fluss::metadata::{PartitionInfo, TableInfo};
use fluss::rpc::message::OffsetSpec;
use futures::channel::mpsc::UnboundedSender;

struct NewPartition {
    id: i64,
    name: String,
    identity: FlussLakePartitionIdentity,
    count: i32,
    buckets: Vec<i32>,
}

pub(super) struct Discovery {
    reader: FlussLakeStreamReader,
    context: FlussLakeReadContext,
    info: TableInfo,
    admin: Arc<FlussAdmin>,
    scope: PartitionScope,
    filter: BoundPredicate,
    interval: Duration,
    seen: HashSet<i64>,
}

impl Discovery {
    pub(super) fn new(
        reader: &FlussLakeStreamReader,
        context: &FlussLakeReadContext,
        info: &TableInfo,
        admin: Arc<FlussAdmin>,
        filter: BoundPredicate,
        interval: Duration,
    ) -> Result<Self> {
        if interval.is_zero()
            || tokio::time::Instant::now().checked_add(interval).is_none()
            || !info.is_partitioned()
            || context.is_bucket_scoped()
        {
            return Err(FlussLakeError::InvalidReadContext(
                "partition discovery requires a positive interval and a complete partitioned-table scope".into()));
        }
        Ok(Self {
            scope: PartitionScope::bind(
                context.partition_scope(),
                info.row_type(),
                context.partition_keys(),
            )?,
            filter,
            seen: context
                .log_ranges()
                .iter()
                .filter_map(|r| r.table_bucket().partition_id())
                .collect(),
            admin,
            reader: reader.clone(),
            context: context.clone(),
            info: info.clone(),
            interval,
        })
    }

    fn select(&self, partitions: impl Iterator<Item = PartitionInfo>) -> Result<Vec<NewPartition>> {
        let mut selected = Vec::new();
        let prune = PartitionPruner::new(
            self.info.row_type(),
            self.context.partition_keys(),
            &self.filter,
        );
        let mut bucket_matches =
            crate::planner::bucket_selector(&self.context, &self.info, &self.filter)?;
        for partition in partitions {
            let identity = partition_identity(&partition);
            if !self.scope.matches(&identity)? || !prune.partition_identity_may_match(&identity) {
                continue;
            }
            let count = partition_bucket_count(&partition)?;
            let buckets = (0..count).filter(|b| bucket_matches(*b, count)).collect();
            selected.push(NewPartition {
                id: partition.get_partition_id(),
                name: partition.get_partition_name(),
                identity,
                count,
                buckets,
            });
        }
        Ok(selected)
    }

    pub(super) fn selected_buckets(
        &self,
        live: Vec<PartitionInfo>,
    ) -> Result<HashSet<TableBucket>> {
        Ok(self
            .select(live.into_iter())?
            .into_iter()
            .flat_map(|p| {
                p.buckets.into_iter().map(move |b| {
                    TableBucket::new_with_partition(self.info.table_id, Some(p.id), b)
                })
            })
            .collect())
    }

    pub(super) fn events(
        self,
        restored: HashSet<TableBucket>,
        tx: UnboundedSender<(TableBucket, i64)>,
    ) -> UnionReadStream {
        let mut timer = tokio::time::interval(self.interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        stream::try_unfold(
            (self, timer, restored),
            |(mut d, mut timer, mut restored)| async move {
                timer.tick().await;
                let ranges = d.discover(&mut restored).await?;
                let events = d.admit(ranges).await?;
                Ok(Some((events, (d, timer, restored))))
            },
        )
        .try_flatten()
        .map(move |event| {
            let event = event?;
            if let UnionReadEvent::BucketReady {
                bucket,
                next_offset,
            } = &event
            {
                // This stream yields the marker in the same poll; the log side of
                // select cannot deliver a record for this bucket before the marker.
                tx.unbounded_send((bucket.clone(), *next_offset))
                    .map_err(|_| {
                        FlussLakeError::Internal(
                            "follow reader closed during partition discovery".into(),
                        )
                    })?;
            }
            Ok(event)
        })
        .boxed()
    }

    async fn list(&self) -> Result<Vec<PartitionInfo>> {
        self.admin
            .list_partition_infos_with_spec(
                self.context.table_path(),
                Some(&self.scope.listing_spec()),
            )
            .await
            .map_err(|e| execution_client_error("discover partitions", e))
    }

    async fn discover(
        &mut self,
        restored: &mut HashSet<TableBucket>,
    ) -> Result<Vec<FlussLakeLogRange>> {
        let listed = self.list().await?;
        let ids = listed.iter().map(PartitionInfo::get_partition_id).collect();
        let mut pending = self.select(
            listed
                .into_iter()
                .filter(|p| !self.seen.contains(&p.get_partition_id())),
        )?;
        self.seen = ids;
        let mut retry = HashSet::new();
        pending.retain_mut(|p| {
            if !restored.is_empty() {
                p.buckets.retain(|b| {
                    !restored.contains(&TableBucket::new_with_partition(
                        self.info.table_id,
                        Some(p.id),
                        *b,
                    ))
                });
            }
            !p.buckets.is_empty()
        });
        let ranges = if pending.is_empty() {
            Vec::new()
        } else {
            let d = &*self;
            let captured: Vec<_> = stream::iter(
                pending
                    .into_iter()
                    .map(|p| async move { (p.id, d.capture(p).await) }),
            )
            .buffered(8)
            .collect()
            .await;
            // The coordinator can list a partition before its tablet has a leader.
            // Retry just that partition next tick, without disturbing active cursors.
            let captured = captured
                .into_iter()
                .filter_map(|(id, result)| {
                    if result.as_ref().is_err_and(awaiting_leader) {
                        retry.insert(id);
                        None
                    } else {
                        Some((Some(id), result))
                    }
                })
                .collect();
            // Offset RPCs resolve names. Never assign a replacement's offsets to an old partition ID.
            let live = self
                .list()
                .await
                .map(|parts| parts.iter().map(PartitionInfo::get_partition_id).collect());
            retain_live_ranges(captured, live)?
        };
        let live = self
            .admin
            .get_table_info(self.context.table_path())
            .await
            .map_err(|e| execution_client_error("recheck discovery table", e))?;
        self.context.validate_table(&live)?;
        for id in &retry {
            self.seen.remove(id);
        }
        restored.retain(|b| b.partition_id().is_some_and(|id| retry.contains(&id)));
        Ok(ranges)
    }

    async fn capture(&self, p: NewPartition) -> Result<Vec<FlussLakeLogRange>> {
        let path = self.context.table_path();
        let snapshots = if self.info.has_primary_key() && cfg!(feature = "kv-snapshot") {
            let latest = self
                .admin
                .get_latest_kv_snapshots(path, Some(&p.name))
                .await
                .map_err(|e| execution_client_error("discover KV snapshot", e))?;
            collect_kv_snapshots(latest, self.info.table_id, Some(p.id), p.count)?
        } else {
            HashMap::new()
        };
        let earliest = list_server_offsets(
            &self.admin,
            path,
            Some(&p.name),
            &p.buckets,
            OffsetSpec::Earliest,
        )
        .await?;
        p.buckets.into_iter().map(|b| {
            let bucket = TableBucket::new_with_partition(self.info.table_id, Some(p.id), b);
            let first = required_offset(&earliest, &bucket, "earliest")?;
            if first < 0 { return Err(FlussLakeError::PlanningFailed(format!("invalid earliest offset {first} for {bucket}"))); }
            let partition = FlussLakeLogPartition::Ordinary(p.identity.clone());
            if let Some(s) = snapshots.get(&b) {
                let seam = s.log_offset.expect("validated KV snapshot");
                let range = FlussLakeLogRange::from_kv_snapshot(bucket, partition, p.count, s, seam, first)?;
                range.validate_available()?;
                Ok(range)
            } else if self.info.has_primary_key() && first != 0 {
                Err(FlussLakeError::DataUnavailable(format!(
                    "new PK bucket {bucket} requires a readable KV baseline: its log starts at {first}")))
            } else {
                Ok(FlussLakeLogRange::new(bucket, partition, p.count, None, first, first))
            }
        }).collect()
    }

    async fn admit(&self, ranges: Vec<FlussLakeLogRange>) -> Result<UnionReadStream> {
        if ranges.is_empty() {
            return Ok(stream::empty().boxed());
        }
        let reader = self
            .reader
            .snapshot_reader(ranges.iter().filter_map(|r| match r.baseline() {
                crate::FlussLakeBaseline::KvSnapshot { snapshot_id } => {
                    Some((r.table_bucket().clone(), snapshot_id))
                }
                _ => None,
            }))
            .await?;
        let mut streams = Vec::with_capacity(ranges.len());
        for range in ranges {
            let bucket = range.table_bucket().clone();
            let next_offset = range.start_offset();
            let rows = if matches!(
                range.baseline(),
                crate::FlussLakeBaseline::KvSnapshot { .. }
            ) {
                let ctx = FlussLakeReadContext::from_bucket_boundary(&self.info, None, range)?;
                let scan = &self.reader.scan;
                let plan = crate::planner::plan_prepared(
                    scan,
                    &ctx,
                    &self.info,
                    scan.bind(self.info.row_type())?,
                )
                .await?;
                reader.read_splits(plan.splits())?
            } else {
                stream::empty().boxed()
            };
            let ready = UnionReadEvent::BucketReady {
                bucket: bucket.clone(),
                next_offset,
            };
            streams.push(
                rows.map_ok(move |batch| UnionReadEvent::BucketSnapshot {
                    bucket: bucket.clone(),
                    batch,
                })
                .chain(stream::iter([Ok(ready)])),
            );
        }
        Ok(stream::iter(streams)
            .flatten_unordered(self.reader.bootstrap_concurrency.get())
            .boxed())
    }
}

fn awaiting_leader(error: &FlussLakeError) -> bool {
    use fluss::error::FlussError::{LeaderNotAvailableException, NotLeaderOrFollower};
    matches!(error, FlussLakeError::Client { source, .. }
        if matches!(source.api_error(), Some(NotLeaderOrFollower | LeaderNotAvailableException)))
}
