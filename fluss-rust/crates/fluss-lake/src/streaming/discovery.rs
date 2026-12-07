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
    required_offset,
};
use crate::partition::PartitionScope;
use crate::pruning::PartitionPruner;
use crate::{FlussLakeLogPartition, FlussLakeLogRange, FlussLakePartitionIdentity};
use fluss::client::FlussAdmin;
use fluss::metadata::{PartitionInfo, TableInfo, TablePath};
use fluss::rpc::message::OffsetSpec;
use futures::channel::mpsc::UnboundedSender;

struct NewPartition {
    id: i64,
    name: String,
    identity: FlussLakePartitionIdentity,
    count: i32,
    buckets: Vec<i32>,
}

struct PreparedRound {
    seen: HashSet<i64>,
    retry: HashSet<i64>,
    events: UnionReadStream,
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
                let round = d.discover(&restored).await;
                let events =
                    finish_round(d.context.table_path(), &mut d.seen, &mut restored, round)?;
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

    async fn discover(&self, restored: &HashSet<TableBucket>) -> Result<PreparedRound> {
        let listed = self.list().await?;
        let mut ids: HashSet<_> = listed.iter().map(PartitionInfo::get_partition_id).collect();
        let mut pending = self.select(
            listed
                .into_iter()
                .filter(|p| !self.seen.contains(&p.get_partition_id())),
        )?;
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
            let captured: Vec<_> = stream::iter(
                pending
                    .into_iter()
                    .map(|p| async move { (p.id, self.capture(p).await) }),
            )
            .buffered(8)
            .collect()
            .await;
            // Offset RPCs resolve names; only admit the partition IDs that survived capture.
            let live = self
                .list()
                .await
                .map(|parts| parts.iter().map(PartitionInfo::get_partition_id).collect());
            discovered_ranges(captured, live, &mut retry)?
        };
        let live = self
            .admin
            .get_table_info(self.context.table_path())
            .await
            .map_err(|e| execution_client_error("recheck discovery table", e))?;
        self.context.validate_table(&live)?;
        for id in &retry {
            ids.remove(id);
        }
        Ok(PreparedRound {
            seen: ids,
            retry,
            events: self.admit(ranges).await?,
        })
    }

    async fn capture(&self, p: NewPartition) -> Result<Vec<FlussLakeLogRange>> {
        let path = self.context.table_path();
        let snapshots = if self.info.has_primary_key() && cfg!(feature = "kv-snapshot") {
            let latest = self
                .admin
                .get_latest_kv_snapshots(path, Some(&p.name))
                .await
                .map_err(|e| crate::error::planning_client_error("discover KV snapshot", e))?;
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

// A round is safe to retry until its event stream has been handed to the caller.
fn finish_round(
    table: &TablePath,
    seen: &mut HashSet<i64>,
    restored: &mut HashSet<TableBucket>,
    round: Result<PreparedRound>,
) -> Result<UnionReadStream> {
    match round {
        Ok(round) => {
            *seen = round.seen;
            restored.retain(|b| b.partition_id().is_some_and(|id| round.retry.contains(&id)));
            Ok(round.events)
        }
        Err(e) if retriable_discovery_error(&e) => {
            log::warn!("Partition discovery for {table} will retry: {e}");
            Ok(stream::empty().boxed())
        }
        Err(e) => Err(e),
    }
}

fn retriable_discovery_error(error: &FlussLakeError) -> bool {
    matches!(error, FlussLakeError::Client { source, .. } if source.is_retriable())
}

fn discovered_ranges(
    captured: Vec<(i64, Result<Vec<FlussLakeLogRange>>)>,
    live: Result<HashSet<i64>>,
    retry: &mut HashSet<i64>,
) -> Result<Vec<FlussLakeLogRange>> {
    // A failed recheck cannot tell whether a capture error belongs to a deleted partition.
    let live = live?;
    let mut ranges = Vec::new();
    for (id, result) in captured {
        if !live.contains(&id) {
            continue;
        }
        match result {
            Err(e) if retriable_discovery_error(&e) => {
                log::warn!("Will retry discovery for partition {id}: {e}");
                retry.insert(id);
            }
            result => ranges.extend(result?),
        }
    }
    Ok(ranges)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::planning_client_error;
    use fluss::error::{FlussError, RpcError};

    fn connection_error(action: &str) -> FlussLakeError {
        execution_client_error(
            action,
            RpcError::ConnectionError("connection refused".into()).into(),
        )
    }

    #[test]
    fn partition_timeout_or_disconnect_does_not_block_ready_partitions() {
        let ready = FlussLakeLogRange::new(
            TableBucket::new_with_partition(7, Some(1), 0),
            FlussLakeLogPartition::Ordinary(FlussLakePartitionIdentity::KeyValues(vec![(
                "region".into(),
                "east".into(),
            )])),
            1,
            None,
            0,
            0,
        );
        let timeout = planning_client_error(
            "list offsets",
            FlussError::RequestTimeOut.to_api_error(None).into(),
        );
        let captured = vec![
            (1, Ok(vec![ready.clone()])),
            (2, Err(timeout)),
            (3, Err(connection_error("list offsets"))),
        ];
        let mut retry = HashSet::new();
        let ranges = discovered_ranges(captured, Ok(HashSet::from([1, 2, 3])), &mut retry).unwrap();
        assert_eq!(ranges, [ready]);
        assert_eq!(retry, HashSet::from([2, 3]));
        let missing_baseline = vec![(
            1,
            Err(FlussLakeError::DataUnavailable("no baseline".into())),
        )];
        assert!(matches!(
            discovered_ranges(missing_baseline, Ok(HashSet::from([1])), &mut retry),
            Err(FlussLakeError::DataUnavailable(_))
        ));
    }

    #[test]
    fn transient_recheck_takes_precedence_over_capture_failure() {
        let captured = vec![(
            2,
            Err(FlussLakeError::DataUnavailable("no baseline".into())),
        )];
        let error = discovered_ranges(
            captured,
            Err(connection_error("recheck partitions")),
            &mut HashSet::new(),
        )
        .unwrap_err();
        assert!(retriable_discovery_error(&error));
    }

    #[tokio::test]
    async fn admission_failure_preserves_discovery_state_until_retry_succeeds() {
        let table = TablePath::new("db", "t");
        let mut seen = HashSet::from([1]);
        let bucket = TableBucket::new_with_partition(7, Some(2), 0);
        let mut restored = HashSet::from([bucket.clone()]);
        let lease_error = connection_error("protect queued KV snapshots");
        let mut events = finish_round(&table, &mut seen, &mut restored, Err(lease_error)).unwrap();
        assert!(events.try_next().await.unwrap().is_none());
        assert_eq!(seen, HashSet::from([1]));
        assert!(restored.contains(&bucket));

        let round = PreparedRound {
            seen: HashSet::from([1, 2]),
            retry: HashSet::new(),
            events: stream::empty().boxed(),
        };
        drop(finish_round(&table, &mut seen, &mut restored, Ok(round)).unwrap());
        assert!(seen.contains(&2));
        assert!(restored.is_empty());
    }
}
