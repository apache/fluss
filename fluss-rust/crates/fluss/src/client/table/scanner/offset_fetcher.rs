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

use super::*;
use crate::client::consumer_offsets::invalid;
use futures::FutureExt;
use std::task::Poll;

#[derive(Default)]
pub(super) struct OffsetFetcher {
    queued: HashSet<TableBucket>,
    requests: Vec<ResetRequest>,
}

struct ResetRequest {
    buckets: Vec<TableBucket>,
    lookup: JoinHandle<Result<ResetReply>>,
}

enum ResetReply {
    Listed(crate::proto::ListOffsetsResponse),
    RefreshNeeded,
    Refreshed,
}

#[derive(Default)]
struct ResetOutcome {
    resolved: HashMap<TableBucket, i64>,
    retry: Vec<TableBucket>,
    failed: Vec<TableBucket>,
    error: Option<Error>,
}

fn retryable(error: &Error) -> bool {
    error.is_retriable()
        || error
            .api_error()
            .is_some_and(|kind| kind.invalidates_metadata())
}

impl ResetOutcome {
    fn from_response(
        response: crate::proto::ListOffsetsResponse,
        buckets: Vec<TableBucket>,
    ) -> Self {
        let mut entries: HashMap<_, _> = response
            .buckets_resp
            .into_iter()
            .map(|b| (b.bucket_id, b))
            .collect();
        let mut outcome = Self::default();
        for bucket in buckets {
            let result = entries
                .remove(&bucket.bucket_id())
                .ok_or_else(|| invalid("ListOffsets omitted a requested bucket"))
                .and_then(|entry| entry.offset_result())
                .and_then(|offset| {
                    if offset >= 0 {
                        Ok(offset)
                    } else {
                        Err(invalid("Negative latest offset"))
                    }
                });
            match result {
                Ok(offset) => {
                    outcome.resolved.insert(bucket, offset);
                }
                Err(error) if retryable(&error) => outcome.retry.push(bucket),
                Err(error) => {
                    outcome.error.get_or_insert(error);
                    outcome.failed.push(bucket);
                }
            }
        }
        outcome
    }
}

impl Drop for ResetRequest {
    fn drop(&mut self) {
        self.lookup.abort();
    }
}

impl OffsetFetcher {
    pub(super) fn queue(&mut self, bucket: TableBucket) {
        self.queued.insert(bucket);
    }

    pub(super) fn forget(&mut self, bucket: &TableBucket) {
        self.queued.remove(bucket);
        self.requests.retain_mut(|request| {
            request.buckets.retain(|b| b != bucket);
            !request.buckets.is_empty()
        });
    }

    fn start(&mut self, scanner: &LogScannerInner) {
        if self.queued.is_empty() {
            return;
        }
        let cluster = scanner.metadata.get_cluster();
        let mut groups = HashMap::<_, Vec<_>>::new();
        for bucket in self.queued.drain() {
            groups
                .entry((
                    bucket.partition_id(),
                    cluster.leader_for(&bucket).map(|n| n.id()),
                ))
                .or_default()
                .push(bucket);
        }
        for ((partition, leader), buckets) in groups {
            let connections = scanner.log_fetcher.conns.clone();
            let first = &buckets[0];
            let table_id = first.table_id();
            let node = leader.and_then(|id| cluster.get_tablet_server(id)).cloned();
            let request = message::ListOffsetsRequest::new(
                table_id,
                partition,
                buckets.iter().map(TableBucket::bucket_id).collect(),
                message::OffsetSpec::Latest,
            )
            .with_routing_bucket_count(cluster.bucket_count(first.table_or_partition()));
            let timeout = scanner.offset_request_timeout();
            let lookup = tokio::spawn(async move {
                let Some(node) = node else {
                    return Ok(ResetReply::RefreshNeeded);
                };
                let call = async {
                    let conn = connections.get_connection(&node).await?;
                    conn.request(request).await
                };
                match tokio::time::timeout(timeout, call).await {
                    Ok(result) => result.map(ResetReply::Listed),
                    Err(_) => Ok(ResetReply::RefreshNeeded),
                }
            });
            self.requests.push(ResetRequest { buckets, lookup });
        }
    }
    fn refresh(&mut self, scanner: &LogScannerInner, buckets: Vec<TableBucket>) {
        let first = &buckets[0];
        let partition = first.partition_id();
        let table_id = first.table_id();
        let path = scanner.table_path.clone();
        let metadata = scanner.metadata.clone();
        let timeout = scanner.offset_request_timeout();
        let lookup = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let paths = HashSet::from([&path]);
            let ids = HashSet::new();
            let update =
                metadata.update_tables_metadata(&paths, &ids, partition.into_iter().collect());
            if let Ok(Err(error)) = tokio::time::timeout(timeout, update).await
                && !retryable(&error)
            {
                return Err(error);
            }
            if metadata
                .get_cluster()
                .get_table_id(&path)
                .is_some_and(|id| id != table_id)
            {
                return Err(invalid("Table was recreated during offset reset"));
            }
            Ok(ResetReply::Refreshed)
        });
        self.requests.push(ResetRequest { buckets, lookup });
    }
}

impl LogScannerInner {
    fn offset_request_timeout(&self) -> Duration {
        self.consumer_group.as_ref().map_or(
            crate::client::consumer_offsets::DEFAULT_OFFSET_REQUEST_TIMEOUT,
            |g| g.request_timeout(),
        )
    }

    async fn complete_next_reset(&self) -> Result<()> {
        std::future::poll_fn(|cx| {
            // A seek/unsubscribe must not slip between selecting a completed request and applying it.
            let _subscription = self.subscription_lock.lock();
            let mut fetcher = self.offset_fetcher.lock();
            for i in 0..fetcher.requests.len() {
                let Poll::Ready(result) =
                    std::pin::Pin::new(&mut fetcher.requests[i].lookup).poll(cx)
                else {
                    continue;
                };
                let mut request = fetcher.requests.swap_remove(i);
                let buckets = std::mem::take(&mut request.buckets);
                match result
                    .map_err(|error| invalid(&error.to_string()))
                    .and_then(|r| r)
                {
                    Ok(ResetReply::Listed(response)) => {
                        let outcome = ResetOutcome::from_response(response, buckets);
                        if !outcome.retry.is_empty() {
                            fetcher.refresh(self, outcome.retry);
                        }
                        fetcher.queued.extend(outcome.failed);
                        drop(fetcher);
                        if !outcome.resolved.is_empty() {
                            self.assign_buckets_at_offsets(outcome.resolved);
                        }
                        return Poll::Ready(outcome.error.map_or(Ok(()), Err));
                    }
                    Ok(ResetReply::RefreshNeeded) => fetcher.refresh(self, buckets),
                    Ok(ResetReply::Refreshed) => fetcher.queued.extend(buckets),
                    Err(error) if retryable(&error) => fetcher.refresh(self, buckets),
                    Err(error) => {
                        fetcher.queued.extend(buckets);
                        return Poll::Ready(Err(error));
                    }
                }
                return Poll::Ready(Ok(()));
            }
            Poll::Pending
        })
        .await
    }

    pub(super) fn reset_positions_if_needed(&self) -> Result<()> {
        let mut resets = self.offset_fetcher.lock();
        resets.start(self);
        if resets.requests.is_empty() {
            return Ok(());
        }
        drop(resets);
        while let Some(result) = self.complete_next_reset().now_or_never() {
            result?;
        }
        self.offset_fetcher.lock().start(self);
        Ok(())
    }

    /// Call before collecting and await only if neither collect made progress.
    /// Returns false when the poll deadline expires.
    pub(super) fn arm_poll_progress_wait(
        &self,
        deadline: tokio::time::Instant,
    ) -> impl Future<Output = Result<bool>> + '_ {
        // Creating Notified now observes notify_waiters() during collection without
        // leaving a permit for the next poll if this one returns data.
        let fetch_completed = self.log_fetcher.fetch_completed.notified();
        async move {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let resetting = !self.offset_fetcher.lock().requests.is_empty();
            tokio::select! {
                ready = self.log_fetcher.log_fetch_buffer.await_not_empty(deadline - now) => ready,
                () = fetch_completed => Ok(true),
                result = self.complete_next_reset(), if resetting => result.map(|()| true),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(bucket_id: i32, offset: i64) -> crate::proto::ListOffsetsResponse {
        crate::proto::ListOffsetsResponse {
            buckets_resp: vec![crate::proto::PbListOffsetsRespForBucket {
                bucket_id,
                offset: Some(offset),
                ..Default::default()
            }],
        }
    }

    #[tokio::test]
    async fn mixed_response_applies_success_before_refreshing_only_the_stale_bucket() -> Result<()>
    {
        let (scanner, _, _) = super::super::tests::scanner_fixture(false)?;
        let a = TableBucket::new(1, 0);
        let b = TableBucket::new(1, 1);
        let mut response = listed(0, 100);
        response
            .buckets_resp
            .push(crate::proto::PbListOffsetsRespForBucket {
                bucket_id: 1,
                error_code: Some(FlussError::NotLeaderOrFollower.code()),
                ..Default::default()
            });
        scanner.offset_fetcher.lock().requests.push(ResetRequest {
            buckets: vec![a.clone(), b.clone()],
            lookup: tokio::spawn(async move { Ok(ResetReply::Listed(response)) }),
        });
        scanner.complete_next_reset().await?;
        assert_eq!(scanner.log_scanner_status.get_bucket_offset(&a), Some(100));
        let fetcher = scanner.offset_fetcher.lock();
        assert_eq!(fetcher.requests.len(), 1);
        assert_eq!(fetcher.requests[0].buckets, [b]);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_routing_for_the_whole_request_refreshes_every_requested_bucket() -> Result<()>
    {
        let (scanner, _, _) = super::super::tests::scanner_fixture(false)?;
        let buckets = vec![TableBucket::new(1, 0), TableBucket::new(1, 1)];
        scanner.offset_fetcher.lock().requests.push(ResetRequest {
            buckets: buckets.clone(),
            lookup: tokio::spawn(async {
                Err(FlussError::InvalidBucketRouting.to_api_error(None).into())
            }),
        });
        scanner.complete_next_reset().await?;
        let fetcher = scanner.offset_fetcher.lock();
        assert_eq!(fetcher.requests.len(), 1);
        assert_eq!(fetcher.requests[0].buckets, buckets);
        Ok(())
    }

    #[tokio::test]
    async fn slow_leader_does_not_block_another_reset_or_override_a_seek() -> Result<()> {
        let (scanner, _, _) = super::super::tests::scanner_fixture(false)?;
        let slow = TableBucket::new(1, 0);
        let fast = TableBucket::new(1, 1);
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let mut requests = vec![
            ResetRequest {
                buckets: vec![slow.clone()],
                lookup: tokio::spawn(async {
                    let _ = wait.await;
                    Ok(ResetReply::Listed(listed(0, 99)))
                }),
            },
            ResetRequest {
                buckets: vec![fast.clone()],
                lookup: tokio::spawn(async { Ok(ResetReply::Listed(listed(1, 7))) }),
            },
        ];
        scanner.offset_fetcher.lock().requests.append(&mut requests);
        scanner.complete_next_reset().await?;
        assert_eq!(scanner.log_scanner_status.get_bucket_offset(&fast), Some(7));
        scanner.assign_buckets_at_offsets(HashMap::from([(slow.clone(), 42)]));
        let _ = release.send(());
        assert!(scanner.offset_fetcher.lock().requests.is_empty());
        assert_eq!(
            scanner.log_scanner_status.get_bucket_offset(&slow),
            Some(42)
        );
        Ok(())
    }
}
