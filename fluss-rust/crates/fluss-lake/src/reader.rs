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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Scan-configured readers, sequential task consumption and stream cancellation.

use crate::executor::{ReadResources, execute_split};
use crate::{FlussLakeError, FlussLakeReadSplit, FlussLakeScan, RecordBatchStream, Result};
use fluss::metadata::TableBucket;
use futures::StreamExt;
use std::collections::HashSet;
use std::sync::Arc;

/// Reader for one execution attempt. Clones share lazy table metadata and lake source.
/// Create a new reader for each query or retry to recheck the live table identity.
///
/// Execute local tasks with the scan settings that produced them, including a
/// compatible lake backend. Tasks can outlive their plan and be scheduled by
/// an in-process engine; no plan identity or task transport is required.
#[derive(Clone)]
pub struct FlussLakeReader {
    scan: Arc<FlussLakeScan>,
    pub(crate) resources: Arc<ReadResources>,
    memory_budget: Option<Arc<dyn fluss::client::ReadMemoryBudget>>,
}

impl std::fmt::Debug for FlussLakeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlussLakeReader")
            .field("scan", &self.scan)
            .finish_non_exhaustive()
    }
}

impl FlussLakeReader {
    pub(crate) fn from_scan(scan: FlussLakeScan) -> Self {
        Self {
            scan: Arc::new(scan),
            resources: Arc::default(),
            memory_budget: None,
        }
    }

    /// Shares a retained-state budget across this reader's PK tasks and clones.
    ///
    /// Defaults to unlimited. The budget covers the default PK overlay, not lake
    /// backend allocations or output batches. Budget exhaustion is terminal;
    /// dropping the stream releases its remaining reservations. Engines may
    /// share one budget across multiple readers belonging to the same query.
    pub fn with_memory_budget(mut self, budget: Arc<dyn fluss::client::ReadMemoryBudget>) -> Self {
        self.memory_budget = Some(budget);
        self
    }

    /// A reader that can read the tasks once more in the same query. Unlike a clone, it has its
    /// own share of the leases that this reader holds.
    pub fn fork(&self) -> Self {
        Self {
            resources: Arc::new(self.resources.fork()),
            ..self.clone()
        }
    }

    /// Keeps the KV snapshots of these tasks on the server until the tasks are read or the reader
    /// is dropped. Without this, a snapshot can expire while its task waits for others. The first
    /// stream of a task takes over its lease. Use a [`Self::fork`] for each read if the tasks are
    /// read more than once.
    pub async fn lease_kv_snapshots(&self, splits: &[FlussLakeReadSplit]) -> Result<()> {
        self.lease(splits.iter().filter_map(|split| {
            let task = split.descriptor();
            Some((task.table_bucket().clone(), task.kv_snapshot_id()?))
        }))
        .await
    }

    pub(crate) async fn lease(
        &self,
        snapshots: impl Iterator<Item = (TableBucket, i64)> + Send,
    ) -> Result<()> {
        #[cfg(feature = "kv-snapshot")]
        {
            use crate::error::execution_client_error;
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
                    .map_err(|e| execution_client_error("open lease admin", e))?;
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
                self.resources
                    .queued_kv
                    .lock()
                    .unwrap()
                    .extend(buckets.into_iter().map(|(b, _)| (b, guard.clone())));
            }
        }
        #[cfg(not(feature = "kv-snapshot"))]
        if snapshots.count() > 0 {
            return Err(crate::executor::kv_snapshot_feature_missing());
        }
        Ok(())
    }

    /// Read a frozen local task, which may be cloned from a plan.
    /// Construction validates local task compatibility without I/O. Polling
    /// initializes shared metadata on first use and opens the frozen inputs. Initialization
    /// and read failures are terminal stream errors. Drop cancels the read.
    pub fn read_split(&self, split: &FlussLakeReadSplit) -> Result<RecordBatchStream> {
        self.scan.validate_configuration()?;
        execute_split(
            split,
            &self.scan,
            self.resources.clone(),
            self.memory_budget.clone(),
        )
        .map(stop_after_first_error)
    }

    /// Read tasks sequentially in the supplied order. Duplicate tasks are rejected.
    /// Callers control concurrency by scheduling `read_split` streams themselves.
    /// Routing refresh remains managed by the core client.
    /// The first error terminates the stream without starting remaining tasks;
    /// discard this attempt's output before replanning with fresh boundaries.
    pub fn read_splits(&self, splits: &[FlussLakeReadSplit]) -> Result<RecordBatchStream> {
        self.scan.validate_configuration()?;
        let mut seen = HashSet::with_capacity(splits.len());
        for split in splits {
            if !seen.insert(split.split_id()) {
                return Err(FlussLakeError::PlanningFailed(
                    "duplicate read task".to_string(),
                ));
            }
        }
        let streams = splits
            .iter()
            .map(|split| {
                execute_split(
                    split,
                    &self.scan,
                    self.resources.clone(),
                    self.memory_budget.clone(),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(concatenate_split_streams(streams))
    }
}

fn concatenate_split_streams(streams: Vec<RecordBatchStream>) -> RecordBatchStream {
    stop_after_first_error(Box::pin(futures::stream::iter(streams).flatten()))
}

/// Makes the first stream error terminal and immediately drops the source.
///
/// For `read_splits`, this also drops all remaining unpolled task streams.
pub(crate) fn stop_after_first_error<T: Send + 'static>(
    stream: futures::stream::BoxStream<'static, Result<T>>,
) -> futures::stream::BoxStream<'static, Result<T>> {
    Box::pin(futures::stream::unfold(Some(stream), |stream| async move {
        let mut stream = stream?;
        match stream.next().await {
            Some(Ok(batch)) => Some((Ok(batch), Some(stream))),
            Some(Err(error)) => Some((Err(error), None)),
            None => None,
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::record_batch::RecordBatch;
    use futures::TryStreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ActiveRead(Arc<AtomicUsize>);
    impl Drop for ActiveRead {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn counted_stream(active: Arc<AtomicUsize>, peak: Arc<AtomicUsize>) -> RecordBatchStream {
        Box::pin(
            futures::stream::once(async move {
                let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(count, Ordering::SeqCst);
                let guard = ActiveRead(active);
                let batch = RecordBatch::try_from_iter(vec![(
                    "id",
                    Arc::new(Int32Array::from(vec![1])) as arrow::array::ArrayRef,
                )])
                .unwrap();
                Ok::<RecordBatchStream, FlussLakeError>(Box::pin(
                    futures::stream::iter([Ok(batch.clone()), Ok(batch)]).map(move |item| {
                        let _keep_alive = &guard;
                        item
                    }),
                ))
            })
            .try_flatten(),
        )
    }

    #[test]
    fn sequential_reads_release_active_streams_on_completion_and_drop() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<FlussLakeReader>();
        futures::executor::block_on(async {
            let active = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let streams = (0..2)
                .map(|_| counted_stream(active.clone(), peak.clone()))
                .collect();
            let batches = concatenate_split_streams(streams)
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches.len(), 4);
            assert_eq!(peak.load(Ordering::SeqCst), 1);
            assert_eq!(active.load(Ordering::SeqCst), 0);

            let streams = (0..2)
                .map(|_| counted_stream(active.clone(), peak.clone()))
                .collect();
            let mut merged = concatenate_split_streams(streams);
            assert!(merged.next().await.unwrap().is_ok());
            drop(merged);
            assert_eq!(active.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn error_does_not_start_remaining_tasks() {
        futures::executor::block_on(async {
            let active = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let batch = RecordBatch::try_from_iter(vec![(
                "id",
                Arc::new(Int32Array::from(vec![1])) as arrow::array::ArrayRef,
            )])
            .unwrap();
            let streams = vec![
                Box::pin(futures::stream::iter([
                    Ok(batch.clone()),
                    Err(FlussLakeError::DataUnavailable("expired input".into())),
                    Ok(batch),
                ])) as RecordBatchStream,
                counted_stream(active.clone(), peak.clone()),
            ];
            let mut stream = concatenate_split_streams(streams);
            assert!(stream.next().await.unwrap().is_ok());
            assert!(matches!(
                stream.next().await,
                Some(Err(FlussLakeError::DataUnavailable(_)))
            ));
            assert!(stream.next().await.is_none());
            assert_eq!(peak.load(Ordering::SeqCst), 0);
            assert_eq!(active.load(Ordering::SeqCst), 0);
        });
    }
}
