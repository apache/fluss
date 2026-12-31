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
use crate::FlussLakeReadSplit;

/// Identifies one task within an exact bootstrap plan and view. Persist only
/// tokens received from SnapshotTaskFinished together with their staged rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BootstrapTask {
    plan_digest: [u8; 32],
    index: usize,
}

impl FlussLakeStreamReader {
    pub(super) async fn bootstrap(
        &self,
        context: &FlussLakeReadContext,
        view: &[u8; 32],
        completed: &[BootstrapTask],
    ) -> Result<UnionReadStream> {
        let plan = self.scan.plan_with_context(context).await?;
        let mut ordered: Vec<_> = plan.splits().iter().collect();
        ordered.sort_unstable_by(|a, b| a.split_id().cmp(b.split_id()));
        let digest = plan_digest(view, &ordered)?;
        let mut skip = HashSet::new();
        for token in completed {
            if token.plan_digest != digest
                || token.index >= plan.splits().len()
                || !skip.insert(token.index)
            {
                return Err(FlussLakeError::InvalidReadContext(
                    "completed bootstrap task does not belong to this plan or was repeated".into(),
                ));
            }
        }
        let pending = ordered
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !skip.contains(i));
        let reader = self
            .snapshot_reader(pending.clone().filter_map(|(_, s)| {
                let d = s.descriptor();
                Some((d.table_bucket().clone(), d.kv_snapshot_id()?))
            }))
            .await?;
        let streams = pending
            .map(|(index, split)| {
                let task = BootstrapTask {
                    plan_digest: digest,
                    index,
                };
                let rows = reader.read_split(split)?;
                let rows = rows.map_ok(move |batch| UnionReadEvent::Snapshot { task, batch });
                Ok(
                    rows.chain(stream::iter([Ok(UnionReadEvent::SnapshotTaskFinished(
                        task,
                    ))])),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(stream::iter(streams)
            .flatten_unordered(self.bootstrap_concurrency.get())
            .boxed())
    }
    pub(super) async fn snapshot_reader(
        &self,
        snapshots: impl Iterator<Item = (TableBucket, i64)> + Send,
    ) -> Result<crate::FlussLakeReader> {
        let mut reader = self.scan.new_reader();
        if let Some(budget) = &self.memory_budget {
            reader = reader.with_memory_budget(budget.clone());
        }
        #[cfg(feature = "kv-snapshot")]
        {
            use fluss::metadata::{KvSnapshotLeaseForBucket, KvSnapshotLeaseForTable};
            let buckets: Vec<_> = snapshots.collect();
            if !buckets.is_empty() {
                let entries = buckets
                    .iter()
                    .map(|(b, id)| KvSnapshotLeaseForBucket {
                        partition_id: b.partition_id(),
                        bucket_id: b.bucket_id(),
                        snapshot_id: *id,
                    })
                    .collect();
                let admin = self
                    .scan
                    .connection()
                    .get_admin()
                    .map_err(|e| execution_client_error("open bootstrap lease admin", e))?;
                let guard = Arc::new(
                    fluss::client::KvSnapshotReadLease::acquire(
                        admin,
                        KvSnapshotLeaseForTable {
                            table_id: buckets[0].0.table_id(),
                            bucket_snapshots: entries,
                        },
                    )
                    .await
                    .map_err(|e| execution_client_error("protect queued KV snapshots", e))?,
                );
                reader
                    .resources
                    .queued_kv
                    .lock()
                    .unwrap()
                    .extend(buckets.into_iter().map(|(b, _)| (b, guard.clone())));
            }
        }
        #[cfg(not(feature = "kv-snapshot"))]
        let _ = snapshots;
        Ok(reader)
    }
}

// Split IDs alone are only unique within one plan. Bind task positions to the
// actual descriptors so regrouped lake files cannot be silently skipped.
fn plan_digest(view: &[u8; 32], splits: &[&FlussLakeReadSplit]) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(view);
    for split in splits {
        serde_json::to_writer(&mut digest, split.descriptor()).map_err(|e| {
            FlussLakeError::PlanningFailed(format!("cannot fingerprint bootstrap plan: {e}"))
        })?;
    }
    Ok(digest.finalize().into())
}
