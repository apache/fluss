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
use prost::Message;
use std::collections::VecDeque;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn response_validation_keeps_missing_offsets_and_partial_failures_distinct() {
    assert!(definite_rejection(&Error::FlussAPIError {
        api_error: ApiError::from_code(81, None)
    }));
    assert!(!definite_rejection(&Error::FlussAPIError {
        api_error: ApiError::from_code(999, None)
    }));
    let bucket = TableBucket::new(1, 0);
    let expected = HashSet::from([bucket.clone()]);
    let mut response = proto::GetConsumerOffsetsResponse {
        tables: vec![proto::PbGetConsumerOffsetsResponseTable {
            table_id: 1,
            buckets: vec![proto::PbGetConsumerOffsetsResponseBucket {
                bucket_id: 0,
                ..Default::default()
            }],
        }],
    };
    assert_eq!(
        decode_fetch(response.clone(), Some(&expected)).unwrap()[&bucket],
        None
    );
    response.tables[0].buckets[0].offset = Some(0);
    response.tables[0].buckets[0].metadata = Some(String::new());
    assert_eq!(
        decode_fetch(response.clone(), Some(&expected)).unwrap()[&bucket],
        Some(OffsetAndMetadata {
            offset: 0,
            metadata: Some(String::new())
        })
    );
    response.tables[0].buckets.clear();
    assert!(decode_fetch(response, Some(&expected)).is_err());

    let values = HashMap::from([
        (bucket.clone(), OffsetAndMetadata::new(2)),
        (TableBucket::new(1, 1), OffsetAndMetadata::new(3)),
    ]);
    let result = decode_commit(
        proto::CommitConsumerOffsetsResponse {
            tables: vec![proto::PbCommitConsumerOffsetsResponseTable {
                table_id: 1,
                buckets: vec![
                    proto::PbCommitConsumerOffsetsResponseBucket {
                        bucket_id: 0,
                        ..Default::default()
                    },
                    proto::PbCommitConsumerOffsetsResponseBucket {
                        bucket_id: 1,
                        error_code: Some(80),
                        ..Default::default()
                    },
                ],
            }],
        },
        &values,
    )
    .unwrap();
    assert!(matches!(result[&bucket], OffsetCommitOutcome::Committed));
    assert!(matches!(
        result[&TableBucket::new(1, 1)],
        OffsetCommitOutcome::Rejected(_)
    ));
}

pub(crate) enum Reply {
    AckAfter {
        received: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    },
    BucketErrors(Vec<(i32, FlussError)>),
    Reject(i32),
    Disconnect,
    Withhold,
}

pub(crate) struct CommitPeer {
    pub(crate) group: Arc<ConsumerGroup>,
    pub(crate) received: Arc<Mutex<Vec<i64>>>,
    worker: tokio::task::JoinHandle<()>,
}

impl Drop for CommitPeer {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl CommitPeer {
    // Each action applies to the next commit; remaining requests are acknowledged.
    pub(crate) async fn start(script: impl IntoIterator<Item = Reply>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Arc::new(Mutex::new(VecDeque::from_iter(script)));
        let received = Arc::new(Mutex::new(Vec::new()));
        let log = received.clone();
        let worker = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let script = script.clone();
                let log = log.clone();
                connections.spawn(async move {
                    while let Ok(len) = socket.read_i32().await {
                        let mut frame = vec![0; len as usize];
                        socket.read_exact(&mut frame).await.unwrap();
                        let key = i16::from_be_bytes(frame[..2].try_into().unwrap());
                        let mut error = false;
                        let body = match key {
                            1000 => proto::ApiVersionsResponse {
                                api_versions: [1000, 1068, 1069]
                                    .into_iter()
                                    .map(|api_key| proto::PbApiVersion {
                                        api_key,
                                        min_version: 0,
                                        max_version: 0,
                                    })
                                    .collect(),
                                server_type: Some(ServerType::TabletServer.to_type_id()),
                            }
                            .encode_to_vec(),
                            1068 => proto::FindConsumerGroupOwnerResponse {
                                owner: proto::PbServerNode {
                                    node_id: 1,
                                    host: "127.0.0.1".into(),
                                    port: port.into(),
                                    ..Default::default()
                                },
                            }
                            .encode_to_vec(),
                            1069 => {
                                let request =
                                    proto::CommitConsumerOffsetsRequest::decode(&frame[8..])
                                        .unwrap();
                                let table = &request.tables[0];
                                log.lock().extend(table.buckets.iter().map(|b| b.offset));
                                let reply = script.lock().pop_front();
                                let errors = match reply
                                    .unwrap_or_else(|| Reply::BucketErrors(Vec::new()))
                                {
                                    Reply::AckAfter { received, release } => {
                                        received.send(()).unwrap();
                                        release.await.unwrap();
                                        Ok(Vec::new())
                                    }
                                    Reply::BucketErrors(errors) => Ok(errors),
                                    Reply::Disconnect => break,
                                    Reply::Withhold => continue,
                                    Reply::Reject(code) => Err(code),
                                };
                                match errors {
                                    Err(code) => {
                                        error = true;
                                        proto::ErrorResponse {
                                            error_code: code,
                                            error_message: None,
                                        }
                                        .encode_to_vec()
                                    }
                                    Ok(errors) => proto::CommitConsumerOffsetsResponse {
                                        tables: vec![proto::PbCommitConsumerOffsetsResponseTable {
                                            table_id: table.table_id,
                                            buckets: table
                                                .buckets
                                                .iter()
                                                .map(|b| {
                                                    proto::PbCommitConsumerOffsetsResponseBucket {
                                                        bucket_id: b.bucket_id,
                                                        error_code: errors
                                                            .iter()
                                                            .find(|(id, _)| *id == b.bucket_id)
                                                            .map(|(_, e)| e.code()),
                                                        ..Default::default()
                                                    }
                                                })
                                                .collect(),
                                        }],
                                    }
                                    .encode_to_vec(),
                                }
                            }
                            _ => panic!("unexpected API {key}"),
                        };
                        socket.write_i32((5 + body.len()) as i32).await.unwrap();
                        socket.write_u8(error.into()).await.unwrap();
                        socket.write_all(&frame[4..8]).await.unwrap();
                        socket.write_all(&body).await.unwrap();
                    }
                });
            }
        });
        let cluster = crate::test_utils::build_cluster_with_tables(&[], port.into());
        let group = Arc::new(ConsumerGroup::new(
            ConsumerGroupOptions {
                timeout: Duration::from_secs(2),
                ..ConsumerGroupOptions::new("test")
            },
            Arc::new(RpcClient::new()),
            Arc::new(Metadata::new_for_test(Arc::new(cluster))),
        ));
        Self {
            group,
            received,
            worker,
        }
    }

    async fn connection(&self) -> crate::rpc::ServerConnection {
        let owner = self.group.client.owner().await.unwrap();
        self.group
            .client
            .connections
            .get_connection(&owner)
            .await
            .unwrap()
    }

    fn enqueue(&self, offset: i64) -> Result<PendingCommit> {
        self.group.enqueue(HashMap::from([(
            TableBucket::new(1, 0),
            OffsetAndMetadata::new(offset),
        )]))
    }

    async fn commit(
        &self,
        offset: i64,
    ) -> std::result::Result<OffsetCommitResult, OffsetCommitError> {
        self.enqueue(offset).unwrap().await
    }
}

#[tokio::test]
async fn commit_rediscovers_the_owner_after_it_moves() {
    let old = CommitPeer::start([Reply::Reject(78)]).await;
    let new = CommitPeer::start([]).await;
    *new.group.client.owner.lock() = Some(old.group.client.owner().await.unwrap());
    new.commit(10).await.unwrap();
    assert_eq!(*old.received.lock(), [10]);
    assert_eq!(*new.received.lock(), [10]);
}

#[tokio::test]
async fn bucket_owner_move_retries_only_the_redirected_bucket() {
    let old = CommitPeer::start([Reply::BucketErrors(vec![(
        1,
        FlussError::ConsumerGroupOwnerNotAvailable,
    )])])
    .await;
    let new = CommitPeer::start([]).await;
    *new.group.client.owner.lock() = Some(old.group.client.owner().await.unwrap());
    let offsets = HashMap::from([
        (TableBucket::new(1, 0), OffsetAndMetadata::new(10)),
        (TableBucket::new(1, 1), OffsetAndMetadata::new(20)),
    ]);
    let results = new.group.commit_sync(offsets).await.unwrap();
    assert_eq!(results.len(), 2);
    assert!(
        results
            .values()
            .all(|r| matches!(r, OffsetCommitOutcome::Committed))
    );
    assert_eq!(*new.received.lock(), [20]);
}

#[tokio::test]
async fn bucket_admission_errors_retry_on_the_same_owner_but_after_append_is_unknown() {
    use FlussError::*;
    let owner = CommitPeer::start([
        Reply::BucketErrors(vec![
            (0, DiskWriteLocked),
            (1, NotEnoughReplicasAfterAppendException),
        ]),
        Reply::BucketErrors(vec![(0, NotEnoughReplicasException)]),
        Reply::BucketErrors(vec![(0, StorageBackpressureException)]),
    ])
    .await;
    let bootstrap = CommitPeer::start([]).await;
    *bootstrap.group.client.owner.lock() = Some(owner.group.client.owner().await.unwrap());
    let a = TableBucket::new(1, 0);
    let b = TableBucket::new(1, 1);
    let Err(OffsetCommitError::BucketFailures(results)) = bootstrap
        .group
        .commit_sync(HashMap::from([
            (a.clone(), OffsetAndMetadata::new(10)),
            (b.clone(), OffsetAndMetadata::new(20)),
        ]))
        .await
    else {
        panic!("expected per-bucket failures")
    };
    assert!(matches!(results[&a], OffsetCommitOutcome::Committed));
    assert!(
        matches!(&results[&b], OffsetCommitOutcome::Unknown(e) if e.code == NotEnoughReplicasAfterAppendException.code())
    );
    assert_eq!(&owner.received.lock()[2..], [10, 10, 10]);
    assert!(bootstrap.received.lock().is_empty());
    assert!(matches!(
        bootstrap
            .group
            .commit_sync(HashMap::from([(b, OffsetAndMetadata::new(0))]))
            .await,
        Err(OffsetCommitError::NeedsRecovery)
    ));
}

#[tokio::test]
async fn bucket_retry_keeps_uncertainty_only_for_the_redirected_offset() {
    use FlussError::*;
    let old = CommitPeer::start([Reply::BucketErrors(vec![
        (0, StorageBackpressureException),
        (1, NotConsumerGroupOwner),
    ])])
    .await;
    let new = CommitPeer::start([Reply::Reject(48)]).await;
    *new.group.client.owner.lock() = Some(old.group.client.owner().await.unwrap());
    let a = TableBucket::new(1, 0);
    let b = TableBucket::new(1, 1);
    let Err(OffsetCommitError::BucketFailures(results)) = new
        .group
        .commit_sync(HashMap::from([
            (a.clone(), OffsetAndMetadata::new(10)),
            (b.clone(), OffsetAndMetadata::new(20)),
        ]))
        .await
    else {
        panic!("expected per-bucket failures")
    };
    assert!(matches!(&results[&a], OffsetCommitOutcome::Rejected(e) if e.code == 48));
    assert!(matches!(&results[&b], OffsetCommitOutcome::Unknown(e) if e.code == 48));
    assert!(matches!(
        new.commit(0).await.unwrap()[&a],
        OffsetCommitOutcome::Committed
    ));
    assert!(matches!(
        new.group
            .commit_sync(HashMap::from([(b, OffsetAndMetadata::new(0))]))
            .await,
        Err(OffsetCommitError::NeedsRecovery)
    ));
}

#[tokio::test]
async fn failed_retry_keeps_acknowledged_buckets_and_lost_reply_uncertainty() {
    let old = CommitPeer::start([Reply::BucketErrors(vec![(
        1,
        FlussError::NotConsumerGroupOwner,
    )])])
    .await;
    let new = CommitPeer::start([Reply::Disconnect, Reply::Reject(48)]).await;
    *new.group.client.owner.lock() = Some(old.group.client.owner().await.unwrap());
    let a = TableBucket::new(1, 0);
    let b = TableBucket::new(1, 1);
    let (done, reply) = tokio::sync::oneshot::channel();
    new.group
        .enqueue_callback(
            HashMap::from([
                (a.clone(), OffsetAndMetadata::new(10)),
                (b.clone(), OffsetAndMetadata::new(20)),
            ]),
            move |result| {
                let _ = done.send(result);
            },
        )
        .unwrap();
    new.group.await_pending_commits().await.unwrap();
    let Err(OffsetCommitError::BucketFailures(results)) = reply.await.unwrap() else {
        panic!("expected per-bucket failures in callback")
    };
    assert!(matches!(results[&a], OffsetCommitOutcome::Committed));
    assert!(matches!(&results[&b], OffsetCommitOutcome::Unknown(e) if e.code == 48));
    assert!(matches!(
        new.group
            .commit_sync(HashMap::from([(b, OffsetAndMetadata::new(0))]))
            .await,
        Err(OffsetCommitError::NeedsRecovery)
    ));
    new.commit(0).await.unwrap();
    assert_eq!(*new.received.lock(), [20, 20, 0]);
}

#[tokio::test]
async fn disconnect_before_sending_allows_retry_and_rewind() {
    let peer = CommitPeer::start([]).await;
    let connection = peer.connection().await;
    connection
        .close_before_write_for_test(peer.commit(10))
        .await
        .unwrap();
    peer.commit(5).await.unwrap();
    assert_eq!(*peer.received.lock(), [10, 5]);
}

#[tokio::test]
async fn retry_after_lost_ack_cannot_fence_the_first_write() {
    let peer = CommitPeer::start([Reply::Disconnect]).await;
    peer.commit(10).await.unwrap();
    assert_eq!(*peer.received.lock(), [10, 10]);
    peer.commit(11).await.unwrap();
    assert!(matches!(
        peer.commit(9).await,
        Err(OffsetCommitError::NeedsRecovery)
    ));
    let mut changed = OffsetAndMetadata::new(10);
    changed.metadata = Some("new".into());
    assert!(matches!(
        peer.group
            .enqueue(HashMap::from([(TableBucket::new(1, 0), changed)]))
            .unwrap()
            .await,
        Err(OffsetCommitError::NeedsRecovery)
    ));
    let other = TableBucket::new(1, 1);
    peer.group
        .enqueue(HashMap::from([(other, OffsetAndMetadata::new(1))]))
        .unwrap()
        .await
        .unwrap();
}

#[tokio::test]
async fn rejection_after_lost_ack_leaves_outcome_unknown() {
    let peer = CommitPeer::start([Reply::Disconnect, Reply::Reject(48)]).await;
    assert!(matches!(
        peer.commit(10).await,
        Err(OffsetCommitError::Unknown(_))
    ));
}

#[tokio::test]
async fn timeout_before_sending_leaves_no_late_write() {
    let peer = CommitPeer::start([]).await;
    let result = peer
        .connection()
        .await
        .with_write_lock_for_test(peer.commit(10))
        .await;
    assert!(matches!(result, Err(OffsetCommitError::Rejected(_))));
    peer.commit(9).await.unwrap();
    assert_eq!(*peer.received.lock(), [9]);
}

#[tokio::test]
async fn expired_admin_write_is_not_dispatched_when_the_write_lock_becomes_ready() {
    let peer = CommitPeer::start([]).await;
    let connection = peer.connection().await;
    tokio::time::pause();
    let mut mutation = Box::pin(peer.group.client.alter_offsets(HashMap::from([(
        TableBucket::new(1, 0),
        OffsetAndMetadata::new(10),
    )])));
    connection
        .with_write_lock_for_test(async {
            assert!(mutation.as_mut().now_or_never().is_none());
            tokio::time::advance(peer.group.request_timeout() + Duration::from_millis(1)).await;
        })
        .await;
    assert!(matches!(
        mutation.await,
        Err(OffsetCommitError::Rejected(error)) if error.api_error() == Some(FlussError::RequestTimeOut)
    ));
    tokio::time::resume();
    peer.commit(9).await.unwrap();
    assert_eq!(*peer.received.lock(), [9]);
}

#[test]
fn delete_error_retains_deleted_rejected_and_unconfirmed_items() {
    let outcomes = HashMap::from([
        ("deleted", deletion_result(None, None)),
        (
            "denied",
            deletion_result(Some(FlussError::AuthorizationException.code()), None),
        ),
        (
            "unknown",
            deletion_result(Some(FlussError::RequestTimeOut.code()), None),
        ),
    ]);
    let Err(DeleteConsumerError::ItemFailures(items)) = all_deleted(outcomes) else {
        panic!("expected a partial deletion failure");
    };
    assert!(items["deleted"].is_ok());
    assert!(matches!(
        items["denied"],
        Err(OffsetCommitError::Rejected(_))
    ));
    assert!(matches!(
        items["unknown"],
        Err(OffsetCommitError::Unknown(_))
    ));
}

#[tokio::test]
async fn dispatched_admin_write_timeout_has_a_code_and_an_unknown_outcome() {
    let peer = CommitPeer::start([Reply::Withhold]).await;
    let result = peer
        .group
        .client
        .alter_offsets(HashMap::from([(
            TableBucket::new(1, 0),
            OffsetAndMetadata::new(10),
        )]))
        .await;
    assert!(matches!(result, Err(OffsetCommitError::Unknown(error))
        if error.api_error() == Some(FlussError::RequestTimeOut)));
    assert_eq!(*peer.received.lock(), [10]);
}

#[tokio::test]
async fn admin_alter_reports_partial_failure_with_all_bucket_outcomes() {
    let peer = CommitPeer::start([Reply::BucketErrors(vec![(
        1,
        FlussError::ConsumerOffsetMetadataTooLarge,
    )])])
    .await;
    let a = TableBucket::new(1, 0);
    let b = TableBucket::new(1, 1);
    let result = peer
        .group
        .client
        .alter_offsets(HashMap::from([
            (a.clone(), OffsetAndMetadata::new(10)),
            (b.clone(), OffsetAndMetadata::new(20)),
        ]))
        .await;
    let Err(OffsetCommitError::BucketFailures(outcomes)) = result else {
        panic!("expected partial failure");
    };
    assert!(matches!(outcomes[&a], OffsetCommitOutcome::Committed));
    assert!(matches!(outcomes[&b], OffsetCommitOutcome::Rejected(_)));
}

#[tokio::test]
async fn timeout_after_sending_guards_a_rewind() {
    let peer = CommitPeer::start([Reply::Withhold]).await;
    assert!(matches!(
        peer.commit(10).await,
        Err(OffsetCommitError::Unknown(_))
    ));
    peer.commit(11).await.unwrap();
    assert!(matches!(
        peer.commit(9).await,
        Err(OffsetCommitError::NeedsRecovery)
    ));
}

#[tokio::test]
async fn callbacks_are_delivered_in_order_by_the_next_sync_commit() {
    let peer = CommitPeer::start([]).await;
    let received = Arc::new(Mutex::new(Vec::new()));
    let offsets = |id| HashMap::from([(TableBucket::new(1, 0), OffsetAndMetadata::new(id))]);
    for id in [1, 2] {
        let received = received.clone();
        peer.group
            .enqueue_callback(offsets(id), move |result| {
                assert!(matches!(
                    result.unwrap()[&TableBucket::new(1, 0)],
                    OffsetCommitOutcome::Committed
                ));
                received.lock().push(id);
            })
            .unwrap();
    }
    peer.enqueue(3).unwrap().await.unwrap();
    assert!(received.lock().is_empty());
    peer.group.commit_sync(offsets(4)).await.unwrap();
    assert_eq!(*received.lock(), [1, 2]);
    peer.group.await_pending_commits().await.unwrap();
    assert_eq!(*received.lock(), [1, 2]);
}

#[tokio::test]
async fn dropping_handle_preserves_queue_order_and_capacity() {
    let peer = CommitPeer::start([]).await;
    let connection = peer.connection().await;
    connection
        .with_write_lock_for_test(async {
            drop(peer.enqueue(0).unwrap());
            // Fill the queue without requiring 64 serial TCP exchanges within one deadline.
            for _ in 2..MAX_PENDING_COMMITS {
                drop(peer.group.enqueue(HashMap::new()).unwrap());
            }
            drop(peer.enqueue(1).unwrap());
            assert!(matches!(
                peer.enqueue(100),
                Err(Error::BufferExhausted { .. })
            ));
        })
        .await;
    peer.group.await_pending_commits().await.unwrap();
    assert_eq!(*peer.received.lock(), [0, 1]);
    peer.commit(100).await.unwrap();
}

#[tokio::test]
async fn admin_reset_does_not_retry_a_lost_ack() {
    let peer = CommitPeer::start([Reply::Disconnect]).await;
    let offsets = HashMap::from([(TableBucket::new(1, 0), OffsetAndMetadata::new(10))]);
    assert!(matches!(
        peer.group.client.alter_offsets(offsets).await,
        Err(OffsetCommitError::Unknown(_))
    ));
    assert_eq!(*peer.received.lock(), [10]);
}

#[tokio::test]
async fn empty_commit_completes_without_a_server() {
    let group = Arc::new(ConsumerGroup::new(
        ConsumerGroupOptions::new("group"),
        Arc::new(RpcClient::new()),
        Arc::new(Metadata::new_for_test(Default::default())),
    ));
    assert!(group.commit_sync(HashMap::new()).await.unwrap().is_empty());
}

#[tokio::test]
async fn empty_admin_selections_complete_without_a_server() {
    let admin = crate::client::FlussAdmin::new(
        Arc::new(RpcClient::new()),
        Arc::new(Metadata::new_for_test(Default::default())),
    );
    assert!(
        admin
            .get_consumer_offsets("group", &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        admin
            .alter_consumer_group_offsets("group", HashMap::new())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        admin
            .delete_consumer_group_offsets("group", &[])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn draining_commits_uses_one_deadline_even_when_a_reply_is_missing() {
    use futures::FutureExt;
    let peer = CommitPeer::start([Reply::Withhold]).await;
    let handle = peer.enqueue(5).unwrap();
    let drain = peer.group.await_pending_commits();
    tokio::pin!(drain);
    assert!(drain.as_mut().now_or_never().is_none());
    let _ = drain.await;
    assert!(matches!(handle.await, Err(OffsetCommitError::Unknown(_))));
}

#[tokio::test]
async fn handshake_timeout_discards_stale_owner_for_fetch_and_commit() {
    let peer = CommitPeer::start([]).await;
    // TCP connects, but the old owner never answers ApiVersions.
    let old = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stale = ServerNode::new(
        2,
        "127.0.0.1".into(),
        old.local_addr().unwrap().port().into(),
        ServerType::TabletServer,
    );
    *peer.group.client.owner.lock() = Some(stale.clone());
    assert!(matches!(
        peer.commit(10).await,
        Err(OffsetCommitError::Rejected(_))
    ));
    peer.commit(8).await.unwrap();
    *peer.group.client.owner.lock() = Some(stale);
    assert!(
        peer.group
            .restore_positions(&[TableBucket::new(1, 0)])
            .await
            .is_err()
    );
    peer.commit(9).await.unwrap();
    assert_eq!(*peer.received.lock(), [8, 9]);
}

#[tokio::test]
async fn enqueue_without_runtime_returns_an_error() {
    let peer = CommitPeer::start([]).await;
    let group = peer.group.clone();
    let result = std::thread::spawn(move || group.enqueue(HashMap::new()))
        .join()
        .unwrap();
    assert!(matches!(result, Err(Error::IllegalArgument { .. })));
    peer.commit(10).await.unwrap();
}

#[test]
fn delete_item_redirect_after_append_is_unknown() {
    for error in [
        FlussError::NotConsumerGroupOwner,
        FlussError::ConsumerGroupOwnerNotAvailable,
    ] {
        assert!(matches!(
            deletion_result(Some(error.code()), None),
            Err(OffsetCommitError::Unknown(_))
        ));
    }
    assert!(matches!(
        deletion_result(Some(FlussError::NotEnoughReplicasException.code()), None),
        Err(OffsetCommitError::Rejected(_))
    ));
}

#[tokio::test]
async fn queued_commit_expires_before_close_can_release_its_predecessor() {
    let peer = CommitPeer::start([]).await;
    // Hold the previous operation's completion, not a network response. The queued
    // commit must publish its own timeout without starting any request.
    let (release, prior) = tokio::sync::oneshot::channel();
    *peer.group.tail.lock() = Some(prior);
    let (callback, result) = tokio::sync::oneshot::channel();
    peer.group
        .enqueue_callback(
            HashMap::from([(TableBucket::new(1, 0), OffsetAndMetadata::new(100))]),
            move |outcome| {
                let _ = callback.send(outcome);
            },
        )
        .unwrap();
    let _ = peer.group.await_pending_commits().await;
    assert!(matches!(
        result.await.unwrap(),
        Err(OffsetCommitError::Rejected(_))
    ));
    let finished = peer.group.tail.lock().take().unwrap();
    release.send(()).unwrap();
    let _ = finished.await;
    assert!(peer.received.lock().is_empty());
}
