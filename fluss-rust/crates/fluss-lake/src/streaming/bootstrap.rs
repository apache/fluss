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
        reader.lease(snapshots).await?;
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
