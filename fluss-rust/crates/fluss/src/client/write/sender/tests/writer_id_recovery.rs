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
use crate::client::RowBytes;
use crate::cluster::{BucketLocation, ServerNode};
use crate::metadata::{
    DataTypes, PhysicalTablePath, Schema, TableDescriptor, TableInfo, TableOrPartition, TablePath,
};
use std::sync::atomic::AtomicI64;
use tokio::sync::oneshot;

mod harness;
use harness::*;

#[tokio::test]
async fn recover_sequence_rejection_with_another_bucket_in_flight() {
    for lose_other_response in [false, true] {
        let next_wid = Arc::new(AtomicI64::new(100));
        let b1_started = Arc::new(tokio::sync::Notify::new());
        let b1_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
        let b0_seq1_started = Arc::new(tokio::sync::Notify::new());
        let b0_seq1_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
        let b0_seq2_rejected = Arc::new(tokio::sync::Notify::new());

        let next_wid_c = Arc::clone(&next_wid);
        let b1_started_c = Arc::clone(&b1_started);
        let b1_release_c = Arc::clone(&b1_release);
        let b0_seq1_started_c = Arc::clone(&b0_seq1_started);
        let b0_seq1_release_c = Arc::clone(&b0_seq1_release);
        let b0_seq2_rejected_c = Arc::clone(&b0_seq2_rejected);

        let harness = RecoveryHarness::start(
            2,
            5,
            5_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::ProduceLog(writes) => {
                    if writes.len() == 1 && writes[0].bucket_id == 1 && writes[0].writer_id == 100 {
                        let (tx, rx) = oneshot::channel();
                        *b1_release_c.lock() = Some(tx);
                        b1_started_c.notify_one();
                        return RequestAction::Hold(rx);
                    }
                    if writes.len() == 1
                        && writes[0].bucket_id == 0
                        && writes[0].writer_id == 100
                        && writes[0].batch_sequence == 1
                    {
                        let (tx, rx) = oneshot::channel();
                        *b0_seq1_release_c.lock() = Some(tx);
                        b0_seq1_started_c.notify_one();
                        return RequestAction::Hold(rx);
                    }
                    if writes.len() == 1
                        && writes[0].bucket_id == 0
                        && writes[0].writer_id == 100
                        && writes[0].batch_sequence == 2
                    {
                        b0_seq2_rejected_c.notify_one();
                        return bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::OutOfOrderSequenceException,
                            "seq 2 rejected before seq 1",
                        );
                    }
                    ok_produce_response(&writes)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        await_handle(harness.append_log(0, 10))
            .await
            .expect("initial write succeeds");
        assert_eq!(harness.idempotence.writer_id(), 100);

        let h_b1 = harness.append_log(1, 20);
        tokio::time::timeout(Duration::from_secs(5), b1_started.notified())
            .await
            .expect("bucket 1 reached server");

        let h_b0_first = harness.append_log(0, 30);
        tokio::time::timeout(Duration::from_secs(5), b0_seq1_started.notified())
            .await
            .expect("bucket 0 seq 1 reached server");

        let h_b0_second = harness.append_log(0, 31);
        tokio::time::timeout(Duration::from_secs(5), b0_seq2_rejected.notified())
            .await
            .expect("bucket 0 seq 2 rejected");

        let tx_seq1 = b0_seq1_release.lock().take().expect("seq 1 release");
        let _ = tx_seq1.send(bucket_error_produce_response(
            &[RecordedBucketWrite {
                table_id: 1,
                partition_id: None,
                bucket_id: 0,
                writer_id: 100,
                batch_sequence: 1,
                row_ids: vec![30],
                is_kv: false,
            }],
            0,
            FlussError::OutOfOrderSequenceException,
            "idle writer expired",
        ));

        tokio::time::timeout(Duration::from_secs(5), async {
            while !harness.idempotence.is_recovering_writer_id() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("sender enters recovery");
        assert_eq!(harness.server.init_writer_calls(), 1);

        let tx = b1_release.lock().take().expect("bucket 1 release channel");
        if lose_other_response {
            let _ = tx.send(RequestAction::ReplyApiError(
                FlussError::RequestTimeOut,
                "lost response on bucket 1".to_string(),
            ));
            let err_first = await_handle(h_b0_first)
                .await
                .expect_err("recovery must fail when other bucket had unknown outcome");
            let err_second = await_handle(h_b0_second)
                .await
                .expect_err("second batch must also fail with recovery cause");
            assert_eq!(
                err_first.api_error(),
                Some(FlussError::OutOfOrderSequenceException)
            );
            assert_eq!(
                err_second.api_error(),
                Some(FlussError::OutOfOrderSequenceException)
            );
            let _ = await_handle(h_b1).await;
            assert_eq!(harness.server.init_writer_calls(), 1);
            assert!(harness.accumulator.has_fatal_error());
            assert!(!harness.accumulator.has_incomplete());
        } else {
            let _ = tx.send(ok_produce_response(&[RecordedBucketWrite {
                table_id: 1,
                partition_id: None,
                bucket_id: 1,
                writer_id: 100,
                batch_sequence: 0,
                row_ids: vec![20],
                is_kv: false,
            }]));
            await_handle(h_b1).await.expect("bucket 1 completes");
            await_handle(h_b0_first)
                .await
                .expect("bucket 0 first batch recovers");
            await_handle(h_b0_second)
                .await
                .expect("bucket 0 second batch recovers");
            assert_eq!(harness.server.init_writer_calls(), 2);
            assert_eq!(harness.idempotence.writer_id(), 101);

            await_handle(harness.append_log(0, 40))
                .await
                .expect("post-recovery write succeeds");

            let writes = harness.server.recorded_writes();
            let recovered_b0: Vec<_> = writes
                .iter()
                .filter(|w| w.bucket_id == 0 && w.writer_id == 101)
                .collect();
            assert_eq!(recovered_b0.len(), 3);
            assert_eq!(recovered_b0[0].batch_sequence, 0);
            assert_eq!(recovered_b0[0].row_ids, vec![30]);
            assert_eq!(recovered_b0[1].batch_sequence, 1);
            assert_eq!(recovered_b0[1].row_ids, vec![31]);
            assert_eq!(recovered_b0[2].batch_sequence, 2);
            assert_eq!(recovered_b0[2].row_ids, vec![40]);
            assert!(!harness.accumulator.has_incomplete());
        }

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn unknown_write_outcome_cannot_replay_under_new_id() {
    let next_wid = Arc::new(AtomicI64::new(100));
    let attempts = Arc::new(AtomicUsize::new(0));
    let next_wid_c = Arc::clone(&next_wid);
    let attempts_c = Arc::clone(&attempts);

    let harness = RecoveryHarness::start(
        1,
        5,
        5_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => {
                init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
            }
            RecordedRequest::ProduceLog(writes) => {
                if writes[0].batch_sequence == 1 {
                    let n = attempts_c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::NotLeaderOrFollower,
                            "leader changed",
                        );
                    }
                    return bucket_error_produce_response(
                        &writes,
                        0,
                        FlussError::OutOfOrderSequenceException,
                        "expired after uncertain attempt",
                    );
                }
                ok_produce_response(&writes)
            }
            RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
        }),
    )
    .await;

    await_handle(harness.append_log(0, 1))
        .await
        .expect("seq 0 succeeds");

    let err = await_handle(harness.append_log(0, 2))
        .await
        .expect_err("uncertain batch must not recover under new writer ID");
    assert_eq!(
        err.api_error(),
        Some(FlussError::OutOfOrderSequenceException)
    );
    assert_eq!(harness.server.init_writer_calls(), 1);
    assert!(harness.accumulator.has_fatal_error());

    harness.shutdown().await;
}

#[tokio::test]
async fn exhausted_timeout_on_another_bucket_stops_recovery() {
    let next_wid = Arc::new(AtomicI64::new(100));
    let b1_attempts = Arc::new(AtomicUsize::new(0));
    let b1_retry_started = Arc::new(tokio::sync::Notify::new());
    let b1_retry_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
    let b0_rejected = Arc::new(tokio::sync::Notify::new());

    let next_wid_c = Arc::clone(&next_wid);
    let b1_attempts_c = Arc::clone(&b1_attempts);
    let b1_retry_started_c = Arc::clone(&b1_retry_started);
    let b1_retry_release_c = Arc::clone(&b1_retry_release);
    let b0_rejected_c = Arc::clone(&b0_rejected);

    let harness = RecoveryHarness::start(
        2,
        1,
        5_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => {
                init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
            }
            RecordedRequest::ProduceLog(writes) => {
                if writes.len() == 1 && writes[0].bucket_id == 1 {
                    if b1_attempts_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        return bucket_error_produce_response(
                            &writes,
                            1,
                            FlussError::RequestTimeOut,
                            "first timeout on bucket 1",
                        );
                    }
                    let (tx, rx) = oneshot::channel();
                    *b1_retry_release_c.lock() = Some(tx);
                    b1_retry_started_c.notify_one();
                    return RequestAction::Hold(rx);
                }
                if writes.len() == 1 && writes[0].bucket_id == 0 && writes[0].batch_sequence == 1 {
                    b0_rejected_c.notify_one();
                    return bucket_error_produce_response(
                        &writes,
                        0,
                        FlussError::OutOfOrderSequenceException,
                        "bucket 0 expired",
                    );
                }
                ok_produce_response(&writes)
            }
            RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
        }),
    )
    .await;

    await_handle(harness.append_log(0, 1))
        .await
        .expect("bucket 0 seq 0 succeeds");

    let h_b1 = harness.append_log(1, 2);
    tokio::time::timeout(Duration::from_secs(5), b1_retry_started.notified())
        .await
        .expect("bucket 1 retry in flight");

    let h_b0 = harness.append_log(0, 3);
    tokio::time::timeout(Duration::from_secs(5), b0_rejected.notified())
        .await
        .expect("bucket 0 rejected");

    tokio::time::timeout(Duration::from_secs(5), async {
        while !harness.idempotence.is_recovering_writer_id() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("recovery started");

    let tx = b1_retry_release.lock().take().expect("b1 retry release");
    let _ = tx.send(RequestAction::ReplyApiError(
        FlussError::RequestTimeOut,
        "retry timed out".to_string(),
    ));

    let err_b1 = await_handle(h_b1)
        .await
        .expect_err("bucket 1 exhausts retries");
    let err_b0 = await_handle(h_b0)
        .await
        .expect_err("recovering bucket 0 aborted with bucket 1 fatal timeout");
    assert_eq!(err_b1.api_error(), Some(FlussError::RequestTimeOut));
    assert_eq!(err_b0.api_error(), Some(FlussError::RequestTimeOut));
    assert_eq!(harness.idempotence.writer_id(), 100);
    assert_eq!(harness.server.init_writer_calls(), 1);
    assert!(!harness.accumulator.has_incomplete());

    harness.shutdown().await;
}

#[tokio::test]
async fn acknowledged_retry_cannot_fence_original_request() {
    for (fail_on_seq, follow_up_error) in [
        (0_i32, FlussError::OutOfOrderSequenceException),
        (1_i32, FlussError::OutOfOrderSequenceException),
        (0_i32, FlussError::UnknownWriterIdException),
    ] {
        let next_wid = Arc::new(AtomicI64::new(100));
        let timed_out_once = Arc::new(AtomicBool::new(false));
        let next_wid_c = Arc::clone(&next_wid);
        let timed_out_once_c = Arc::clone(&timed_out_once);

        let harness = RecoveryHarness::start(
            1,
            5,
            5_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::ProduceLog(writes) => {
                    let seq = writes[0].batch_sequence;
                    if seq == fail_on_seq && !timed_out_once_c.swap(true, Ordering::SeqCst) {
                        return RequestAction::ReplyApiError(
                            FlussError::RequestTimeOut,
                            "transport timeout".to_string(),
                        );
                    }
                    if seq == fail_on_seq + 1 {
                        return bucket_error_produce_response(
                            &writes,
                            0,
                            follow_up_error,
                            "rejected after earlier timeout",
                        );
                    }
                    ok_produce_response(&writes)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        if fail_on_seq == 1 {
            await_handle(harness.append_log(0, 1))
                .await
                .expect("seq 0 succeeds");
        }
        await_handle(harness.append_log(0, 2))
            .await
            .expect("retry succeeds");

        let err = await_handle(harness.append_log(0, 3))
            .await
            .expect_err("writer ID switch must stay blocked after earlier request timeout");
        assert_eq!(err.api_error(), Some(follow_up_error));
        assert!(harness.accumulator.has_fatal_error());
        assert_eq!(harness.server.init_writer_calls(), 1);

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn recovery_wait_for_unmatched_or_stalled_response_is_bounded() {
    for unmatched_response in [false, true] {
        let next_wid = Arc::new(AtomicI64::new(100));
        let b1_seen = Arc::new(tokio::sync::Notify::new());
        let b1_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
        let b0_rejected = Arc::new(tokio::sync::Notify::new());
        let next_wid_c = Arc::clone(&next_wid);
        let b1_seen_c = Arc::clone(&b1_seen);
        let b1_release_c = Arc::clone(&b1_release);
        let b0_rejected_c = Arc::clone(&b0_rejected);

        let harness = RecoveryHarness::start(
            3,
            5,
            150,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::ProduceLog(writes) => {
                    if writes.len() == 1 && writes[0].bucket_id == 1 {
                        b1_seen_c.notify_one();
                        if unmatched_response {
                            let (tx, rx) = oneshot::channel();
                            *b1_release_c.lock() = Some(tx);
                            return RequestAction::Hold(rx);
                        }
                        return RequestAction::DropResponse;
                    }
                    if writes.len() == 1
                        && writes[0].bucket_id == 0
                        && writes[0].batch_sequence == 1
                    {
                        b0_rejected_c.notify_one();
                        return bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::OutOfOrderSequenceException,
                            "expired while other bucket stalled",
                        );
                    }
                    ok_produce_response(&writes)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        await_handle(harness.append_log(0, 1))
            .await
            .expect("seq 0 succeeds");

        let h_b1 = harness.append_log(1, 2);
        tokio::time::timeout(Duration::from_secs(5), b1_seen.notified())
            .await
            .expect("bucket 1 reached server");

        let h_b0 = harness.append_log(0, 3);
        tokio::time::timeout(Duration::from_secs(5), b0_rejected.notified())
            .await
            .expect("bucket 0 rejected");

        tokio::time::timeout(Duration::from_secs(5), async {
            while !harness.idempotence.is_recovering_writer_id() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("recovery started");

        let h_healthy = harness.append_log(2, 4);

        if unmatched_response {
            let tx = b1_release.lock().take().expect("b1 release");
            let _ = tx.send(RequestAction::ReplyOk(
                ProduceLogResponse {
                    buckets_resp: vec![],
                }
                .encode_to_vec(),
            ));
        }

        let err_b0 = await_handle(h_b0)
            .await
            .expect_err("recovery wait must fail");
        let err_b1 = await_handle(h_b1)
            .await
            .expect_err("unresolved bucket must also fail");
        let err_healthy = await_handle(h_healthy)
            .await
            .expect_err("healthy queued bucket must be aborted");
        if unmatched_response {
            assert_eq!(err_b0.api_error(), Some(FlussError::UnknownServerError));
            assert_eq!(err_b1.api_error(), Some(FlussError::UnknownServerError));
            assert_eq!(
                err_healthy.api_error(),
                Some(FlussError::UnknownServerError)
            );
        } else {
            assert!(
                matches!(
                    err_b0.api_error(),
                    Some(FlussError::OutOfOrderSequenceException | FlussError::RequestTimeOut)
                ),
                "unexpected error for stalled recovery wait: {err_b0:?}"
            );
            assert_eq!(err_b1.api_error(), err_b0.api_error());
            assert_eq!(err_healthy.api_error(), err_b0.api_error());
        }
        assert_eq!(harness.server.init_writer_calls(), 1);
        assert!(
            harness
                .server
                .recorded_writes()
                .iter()
                .all(|w| w.bucket_id != 2),
            "healthy bucket must not be drained while recovering"
        );
        assert!(!harness.accumulator.has_incomplete());

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn replay_fails_when_partition_is_recreated_before_send() {
    let next_wid = Arc::new(AtomicI64::new(100));
    let init_held = Arc::new(tokio::sync::Notify::new());
    let init_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
    let rejected_once = Arc::new(AtomicBool::new(false));

    let next_wid_c = Arc::clone(&next_wid);
    let init_held_c = Arc::clone(&init_held);
    let init_release_c = Arc::clone(&init_release);
    let rejected_once_c = Arc::clone(&rejected_once);

    let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
        RecordedRequest::InitWriter => {
            let wid = next_wid_c.fetch_add(1, Ordering::SeqCst);
            if wid == 101 {
                let (tx, rx) = oneshot::channel();
                *init_release_c.lock() = Some(tx);
                init_held_c.notify_one();
                return RequestAction::Hold(rx);
            }
            init_writer_ok(wid)
        }
        RecordedRequest::ProduceLog(writes) => {
            if writes[0].partition_id == Some(10)
                && writes[0].batch_sequence == 1
                && !rejected_once_c.swap(true, Ordering::SeqCst)
            {
                return bucket_error_produce_response(
                    &writes,
                    0,
                    FlussError::OutOfOrderSequenceException,
                    "expired partition writer",
                );
            }
            ok_produce_response(&writes)
        }
        RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
    }))
    .await;

    server.set_partition("20260101", 10);

    let table_path = TablePath::new("db".to_string(), "parts".to_string());
    let descriptor = TableDescriptor::builder()
        .schema(
            Schema::builder()
                .column("id", DataTypes::int())
                .column("dt", DataTypes::string())
                .build()
                .unwrap(),
        )
        .partitioned_by(vec!["dt".to_string()])
        .distributed_by(Some(1), vec![])
        .build()
        .unwrap();
    let table_info = Arc::new(TableInfo::of(table_path.clone(), 1, 1, descriptor, 0, 0));
    let physical_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_path.clone()),
        Some("20260101".to_string()),
    ));
    let node = ServerNode::new(
        1,
        "127.0.0.1".to_string(),
        server.port as u32,
        ServerType::TabletServer,
    );
    let coord = ServerNode::new(
        0,
        "127.0.0.1".to_string(),
        server.port as u32,
        ServerType::CoordinatorServer,
    );
    let bucket_loc = BucketLocation::new(
        TableBucket::new_with_partition(1, Some(10), 0),
        Some(node.clone()),
        Arc::clone(&physical_path),
    );
    let mut bucket_locations = HashMap::new();
    bucket_locations.insert(Arc::clone(&physical_path), vec![bucket_loc]);
    let mut table_id_by_path = HashMap::new();
    table_id_by_path.insert(table_path.clone(), 1);
    let mut table_info_by_path = HashMap::new();
    table_info_by_path.insert(table_path.clone(), (*table_info).clone());
    let mut partitions_id_by_path = HashMap::new();
    partitions_id_by_path.insert(Arc::clone(&physical_path), 10);
    let cluster = Arc::new(Cluster::new(
        Some(coord),
        HashMap::from([(1, node)]),
        bucket_locations,
        table_id_by_path,
        table_info_by_path,
        partitions_id_by_path,
        HashMap::from([
            (TableOrPartition::Table(1), 1),
            (TableOrPartition::Partition(10), 1),
        ]),
    ));

    let harness = RecoveryHarness::from_cluster(
        server,
        server_task,
        cluster,
        table_path.clone(),
        Arc::clone(&table_info),
        5,
        5_000,
        true,
    );

    let append_part = |row_id: i32| {
        let row = GenericRow {
            values: vec![Datum::Int32(row_id), Datum::from("20260101")],
        };
        let record = WriteRecord::for_append(
            Arc::clone(&harness.table_info),
            Arc::clone(&physical_path),
            1,
            &row,
        );
        let c = harness.metadata.get_cluster();
        let res = harness
            .accumulator
            .append(&record, 0, &c, false)
            .expect("append partitioned");
        harness.accumulator.wakeup_sender();
        res.result_handle.expect("handle")
    };

    await_handle(append_part(1)).await.expect("seq 0 succeeds");

    let h_replay = append_part(2);
    tokio::time::timeout(Duration::from_secs(5), init_held.notified())
        .await
        .expect("InitWriter reached server");

    harness.server.set_partition("20260101", 11);
    harness
        .metadata
        .update_physical_table_metadata(std::slice::from_ref(&physical_path))
        .await
        .expect("refresh recreated partition");
    assert_eq!(
        harness
            .metadata
            .get_cluster()
            .get_partition_id(&physical_path),
        Some(11)
    );

    let tx = init_release.lock().take().expect("init release");
    let _ = tx.send(init_writer_ok(101));

    let err = await_handle(h_replay)
        .await
        .expect_err("replay to recreated partition must fail");
    assert_eq!(err.api_error(), Some(FlussError::PartitionNotExists));

    await_handle(append_part(3))
        .await
        .expect("fresh write to recreated partition succeeds");
    let writes = harness.server.recorded_writes();
    let p11_writes: Vec<_> = writes
        .iter()
        .filter(|w| w.partition_id == Some(11))
        .collect();
    assert_eq!(p11_writes.len(), 1);
    assert_eq!(p11_writes[0].writer_id, 101);
    assert_eq!(p11_writes[0].batch_sequence, 0);

    harness.shutdown().await;
}

#[tokio::test]
async fn cold_recovery_after_pre_write_rejection() {
    for (disk_lock_mode, exhaust_retries) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let next_wid = Arc::new(AtomicI64::new(100));
        let disk_lock_rejections = Arc::new(AtomicUsize::new(0));
        let oos_once = Arc::new(AtomicBool::new(false));
        let reject_limit = if exhaust_retries { 2 } else { 1 };

        let next_wid_c = Arc::clone(&next_wid);
        let disk_lock_c = Arc::clone(&disk_lock_rejections);
        let oos_once_c = Arc::clone(&oos_once);

        let harness = RecoveryHarness::start(
            1,
            1,
            5_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::ProduceLog(writes) => {
                    if disk_lock_mode && disk_lock_c.fetch_add(1, Ordering::SeqCst) < reject_limit {
                        return RequestAction::ReplyApiError(
                            FlussError::DiskWriteLocked,
                            "disk locked".to_string(),
                        );
                    }
                    if writes[0].writer_id == 100
                        && writes[0].batch_sequence == 1
                        && !oos_once_c.swap(true, Ordering::SeqCst)
                    {
                        return bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::OutOfOrderSequenceException,
                            "expired after cold rejection",
                        );
                    }
                    ok_produce_response(&writes)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        if !disk_lock_mode {
            next_wid.store(101, Ordering::SeqCst);
            harness.idempotence.set_writer_id(100);
            let (batch, handle) = build_ready_batch(
                harness.accumulator.as_ref(),
                Arc::clone(&harness.cluster),
                Arc::new(harness.table_path.clone()),
            )
            .unwrap();
            let fail_not_sent = |batch: ReadyWriteBatch| {
                let mut inflight = HashMap::new();
                inflight.insert(999, vec![batch]);
                harness.sender.add_to_inflight_batches(&inflight);
                let batch = inflight.remove(&999).unwrap().pop().unwrap();
                let sender = Arc::clone(&harness.sender);
                async move {
                    let _ = sender
                        .dispatch_node_round(999, -1, vec![batch])
                        .await
                        .unwrap();
                }
            };
            if exhaust_retries {
                batch.write_batch.re_enqueued();
                fail_not_sent(batch).await;
                let err = await_handle(handle)
                    .await
                    .expect_err("exhausted not_sent fails and reclaims tail seq");
                assert_eq!(
                    err.api_error(),
                    Some(FlussError::LeaderNotAvailableException)
                );
                assert!(!harness.accumulator.has_fatal_error());
            } else {
                fail_not_sent(batch).await;
                harness.accumulator.wakeup_sender();
                await_handle(handle)
                    .await
                    .expect("retry after not_sent succeeds");
            }
        } else {
            let res = await_handle(harness.append_log(0, 1)).await;
            if exhaust_retries {
                let err = res.expect_err("exhausted DiskWriteLocked reclaims seq");
                assert_eq!(err.api_error(), Some(FlussError::DiskWriteLocked));
                assert!(!harness.accumulator.has_fatal_error());
            } else {
                res.expect("DiskWriteLocked retry succeeds");
            }
        }

        if exhaust_retries {
            await_handle(harness.append_log(0, 2))
                .await
                .expect("fresh write reuses reclaimed seq 0");
            let last = harness
                .server
                .recorded_writes()
                .pop()
                .expect("recorded write");
            assert_eq!(last.writer_id, 100);
            assert_eq!(last.batch_sequence, 0);
        }

        await_handle(harness.append_log(0, 3))
            .await
            .expect("writer recovers after earlier pre-write rejection");
        assert_eq!(harness.idempotence.writer_id(), 101);
        assert_eq!(
            harness.server.init_writer_calls(),
            if disk_lock_mode { 2 } else { 1 }
        );

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn cannot_reuse_sequence_after_timeout_or_after_sending_successor() {
    for send_successor in [false, true] {
        let next_wid = Arc::new(AtomicI64::new(100));
        let seq0_attempts = Arc::new(AtomicUsize::new(0));
        let seq1_seen = Arc::new(tokio::sync::Notify::new());
        let seq0_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
        let seq1_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));

        let next_wid_c = Arc::clone(&next_wid);
        let seq0_attempts_c = Arc::clone(&seq0_attempts);
        let seq1_seen_c = Arc::clone(&seq1_seen);
        let seq0_release_c = Arc::clone(&seq0_release);
        let seq1_release_c = Arc::clone(&seq1_release);

        let harness = RecoveryHarness::start(
            1,
            1,
            5_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::ProduceLog(writes) => {
                    let seq = writes[0].batch_sequence;
                    if !send_successor {
                        if seq0_attempts_c.fetch_add(1, Ordering::SeqCst) == 0 {
                            return RequestAction::ReplyApiError(
                                FlussError::RequestTimeOut,
                                "timeout first".to_string(),
                            );
                        }
                        return RequestAction::ReplyApiError(
                            FlussError::DiskWriteLocked,
                            "disk locked after timeout".to_string(),
                        );
                    }
                    if seq == 0 {
                        if seq0_attempts_c.fetch_add(1, Ordering::SeqCst) == 0 {
                            let (tx, rx) = oneshot::channel();
                            *seq0_release_c.lock() = Some(tx);
                            return RequestAction::Hold(rx);
                        }
                        return RequestAction::ReplyApiError(
                            FlussError::DiskWriteLocked,
                            "disk locked on retry".to_string(),
                        );
                    }
                    let (tx, rx) = oneshot::channel();
                    *seq1_release_c.lock() = Some(tx);
                    seq1_seen_c.notify_one();
                    RequestAction::Hold(rx)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        let h0 = harness.append_log(0, 1);
        let h1 = if send_successor {
            tokio::time::timeout(Duration::from_secs(5), async {
                while seq0_release.lock().is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("seq 0 reached server");
            let h1 = harness.append_log(0, 2);
            tokio::time::timeout(Duration::from_secs(5), seq1_seen.notified())
                .await
                .expect("seq 1 reached server");
            let tx0 = seq0_release.lock().take().expect("seq 0 release");
            let _ = tx0.send(RequestAction::ReplyApiError(
                FlussError::DiskWriteLocked,
                "disk locked first".to_string(),
            ));
            Some(h1)
        } else {
            None
        };

        let err = await_handle(h0)
            .await
            .expect_err("exhausted batch cannot reclaim sequence");
        assert_eq!(err.api_error(), Some(FlussError::DiskWriteLocked));
        assert!(harness.accumulator.has_fatal_error());
        if let Some(h1) = h1 {
            let err1 = await_handle(h1)
                .await
                .expect_err("successor aborted by fatal error");
            assert_eq!(err1.api_error(), Some(FlussError::DiskWriteLocked));
            drop(seq1_release.lock().take());
        }
        assert!(!harness.accumulator.has_incomplete());

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn concurrent_writer_reset_fails_recovery_with_first_rejection() {
    let next_wid = Arc::new(AtomicI64::new(100));
    let b2_started = Arc::new(tokio::sync::Notify::new());
    let b2_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
    let b0_rejected = Arc::new(tokio::sync::Notify::new());

    let next_wid_c = Arc::clone(&next_wid);
    let b2_started_c = Arc::clone(&b2_started);
    let b2_release_c = Arc::clone(&b2_release);
    let b0_rejected_c = Arc::clone(&b0_rejected);

    let harness = RecoveryHarness::start(
        3,
        5,
        5_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => {
                init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
            }
            RecordedRequest::ProduceLog(writes) => {
                if writes.len() == 1 && writes[0].bucket_id == 2 {
                    let (tx, rx) = oneshot::channel();
                    *b2_release_c.lock() = Some(tx);
                    b2_started_c.notify_one();
                    return RequestAction::Hold(rx);
                }
                if writes.len() == 1 && writes[0].bucket_id == 0 && writes[0].batch_sequence == 1 {
                    b0_rejected_c.notify_one();
                    return bucket_error_produce_response(
                        &writes,
                        0,
                        FlussError::OutOfOrderSequenceException,
                        "first cold bucket",
                    );
                }
                ok_produce_response(&writes)
            }
            RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
        }),
    )
    .await;

    await_handle(harness.append_log(0, 1))
        .await
        .expect("b0 seq 0 succeeds");
    await_handle(harness.append_log(1, 2))
        .await
        .expect("b1 seq 0 succeeds");

    let h_b2 = harness.append_log(2, 3);
    tokio::time::timeout(Duration::from_secs(5), b2_started.notified())
        .await
        .expect("b2 reached server");

    let h_b0 = harness.append_log(0, 4);
    tokio::time::timeout(Duration::from_secs(5), b0_rejected.notified())
        .await
        .expect("b0 rejected");

    tokio::time::timeout(Duration::from_secs(5), async {
        while !harness.idempotence.is_recovering_writer_id() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("recovering started");

    let h_b1 = harness.append_log(1, 5);
    let tx = b2_release.lock().take().expect("b2 release");
    let _ = tx.send(bucket_error_produce_response(
        &[RecordedBucketWrite {
            table_id: 1,
            partition_id: None,
            bucket_id: 2,
            writer_id: 100,
            batch_sequence: 0,
            row_ids: vec![3],
            is_kv: false,
        }],
        2,
        FlussError::UnknownWriterIdException,
        "unknown writer id on bucket 2",
    ));

    let err_b2 = await_handle(h_b2).await.expect_err("b2 fails");
    assert_eq!(
        err_b2.api_error(),
        Some(FlussError::UnknownWriterIdException)
    );

    let err_b0 = await_handle(h_b0)
        .await
        .expect_err("b0 fails with first rejection cause");
    assert_eq!(
        err_b0.api_error(),
        Some(FlussError::OutOfOrderSequenceException)
    );
    assert!(
        err_b0.to_string().contains("first cold bucket"),
        "expected first rejection cause, got: {err_b0}"
    );

    let err_b1 = await_handle(h_b1)
        .await
        .expect_err("queued b1 also fails with first rejection cause");
    assert_eq!(
        err_b1.api_error(),
        Some(FlussError::OutOfOrderSequenceException)
    );
    assert!(
        err_b1.to_string().contains("first cold bucket"),
        "expected first rejection cause on b1, got: {err_b1}"
    );
    assert_eq!(harness.server.init_writer_calls(), 1);

    harness.shutdown().await;
}

#[tokio::test]
async fn request_level_out_of_order_cannot_trigger_recovery() {
    let next_wid = Arc::new(AtomicI64::new(100));
    let next_wid_c = Arc::clone(&next_wid);

    let harness = RecoveryHarness::start(
        1,
        5,
        5_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => {
                init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
            }
            RecordedRequest::ProduceLog(writes) => {
                if writes[0].batch_sequence == 1 {
                    return RequestAction::ReplyApiError(
                        FlussError::OutOfOrderSequenceException,
                        "request-level out of order".to_string(),
                    );
                }
                ok_produce_response(&writes)
            }
            RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
        }),
    )
    .await;

    await_handle(harness.append_log(0, 1))
        .await
        .expect("seq 0 succeeds");

    let err = await_handle(harness.append_log(0, 2))
        .await
        .expect_err("request-level OOS must not trigger recovery");
    assert_eq!(
        err.api_error(),
        Some(FlussError::OutOfOrderSequenceException)
    );
    assert_eq!(harness.server.init_writer_calls(), 1);
    assert!(harness.accumulator.has_fatal_error());

    harness.shutdown().await;
}

#[tokio::test]
async fn covering_ack_after_out_of_order_is_fatal_under_recovery_mode() {
    for recover_enabled in [false, true] {
        let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
        let cluster = build_cluster_arc(table_path.as_ref(), 1, 1);
        let metadata = Arc::new(Metadata::new_for_test(Arc::clone(&cluster)));
        let idempotence = Arc::new(IdempotenceManager::new_with_recovery(
            true,
            5,
            recover_enabled,
        ));
        idempotence.set_writer_id(42);
        let accumulator = Arc::new(RecordAccumulator::new(
            Config::default(),
            Arc::clone(&idempotence),
        ));
        let sender = Sender::new(
            metadata,
            Arc::clone(&accumulator),
            1024 * 1024,
            1_000,
            -1,
            5,
            0,
            0,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        );

        let (b0, h0) = build_ready_batch(
            accumulator.as_ref(),
            Arc::clone(&cluster),
            Arc::clone(&table_path),
        )
        .unwrap();
        let (b1, h1) = build_ready_batch(
            accumulator.as_ref(),
            Arc::clone(&cluster),
            Arc::clone(&table_path),
        )
        .unwrap();
        assert_eq!(b0.write_batch.batch_sequence(), 0);
        assert_eq!(b1.write_batch.batch_sequence(), 1);
        let bucket = b0.table_bucket.clone();

        let mut inflight = HashMap::new();
        inflight.insert(1, vec![b0, b1]);
        sender.add_to_inflight_batches(&inflight);
        let mut drained = inflight.remove(&1).unwrap();
        let b1 = drained.pop().unwrap();
        let b0 = drained.pop().unwrap();

        sender.complete_batch(b1);
        await_handle(h1).await.expect("seq 1 completes");

        sender
            .handle_bucket_error_for_test(
                b0,
                FlussError::OutOfOrderSequenceException,
                "expired before covering ack".to_string(),
                &mut Vec::new(),
            )
            .unwrap();

        if recover_enabled {
            let err = await_handle(h0)
                .await
                .expect_err("covering ACK must fail under recovery mode");
            assert_eq!(
                err.api_error(),
                Some(FlussError::OutOfOrderSequenceException)
            );
            assert!(accumulator.has_fatal_error());
        } else {
            await_handle(h0)
                .await
                .expect("covering ACK completes as success without recovery mode");
            assert!(!accumulator.has_fatal_error());
        }
        assert_eq!(idempotence.writer_id(), 42);
        assert_eq!(idempotence.last_acked_sequence(&bucket), 1);
        assert!(!sender.has_in_flight_batches());
        assert!(!accumulator.has_incomplete());
    }
}

#[tokio::test]
async fn reordered_batches_retry_under_original_writer_without_recovery() {
    for ack_first in [false, true] {
        let next_wid = Arc::new(AtomicI64::new(100));
        let seq0_started = Arc::new(tokio::sync::Notify::new());
        let seq0_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
        let seq1_started = Arc::new(tokio::sync::Notify::new());
        let seq1_release = Arc::new(Mutex::new(Option::<oneshot::Sender<RequestAction>>::None));
        let seq1_attempts = Arc::new(AtomicUsize::new(0));

        let next_wid_c = Arc::clone(&next_wid);
        let seq0_started_c = Arc::clone(&seq0_started);
        let seq0_release_c = Arc::clone(&seq0_release);
        let seq1_started_c = Arc::clone(&seq1_started);
        let seq1_release_c = Arc::clone(&seq1_release);
        let seq1_attempts_c = Arc::clone(&seq1_attempts);

        let harness = RecoveryHarness::start(
            1,
            5,
            5_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::ProduceLog(writes) => {
                    let seq = writes[0].batch_sequence;
                    if seq == 0 {
                        let (tx, rx) = oneshot::channel();
                        *seq0_release_c.lock() = Some(tx);
                        seq0_started_c.notify_one();
                        return RequestAction::Hold(rx);
                    }
                    if seq == 1 && seq1_attempts_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        let (tx, rx) = oneshot::channel();
                        *seq1_release_c.lock() = Some(tx);
                        seq1_started_c.notify_one();
                        return RequestAction::Hold(rx);
                    }
                    ok_produce_response(&writes)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        let h0 = harness.append_log(0, 1);
        tokio::time::timeout(Duration::from_secs(5), seq0_started.notified())
            .await
            .expect("seq 0 reached server");

        let h1 = harness.append_log(0, 2);
        tokio::time::timeout(Duration::from_secs(5), seq1_started.notified())
            .await
            .expect("seq 1 reached server");

        let seq0_ack = ok_produce_response(&[RecordedBucketWrite {
            table_id: 1,
            partition_id: None,
            bucket_id: 0,
            writer_id: 100,
            batch_sequence: 0,
            row_ids: vec![1],
            is_kv: false,
        }]);
        let seq1_oos = bucket_error_produce_response(
            &[RecordedBucketWrite {
                table_id: 1,
                partition_id: None,
                bucket_id: 0,
                writer_id: 100,
                batch_sequence: 1,
                row_ids: vec![2],
                is_kv: false,
            }],
            0,
            FlussError::OutOfOrderSequenceException,
            "seq 1 arrived before seq 0",
        );

        let tx0 = seq0_release.lock().take().expect("seq 0 release");
        let tx1 = seq1_release.lock().take().expect("seq 1 release");
        if ack_first {
            let _ = tx0.send(seq0_ack);
            await_handle(h0).await.expect("seq 0 completes");
            let _ = tx1.send(seq1_oos);
        } else {
            let _ = tx1.send(seq1_oos);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !harness.accumulator.has_undrained() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("seq 1 should be re-enqueued while waiting for seq 0");
            let _ = tx0.send(seq0_ack);
            await_handle(h0).await.expect("seq 0 completes");
        }

        await_handle(h1)
            .await
            .expect("reordered seq 1 retries under original writer ID");
        assert_eq!(harness.server.init_writer_calls(), 1);
        assert_eq!(harness.idempotence.writer_id(), 100);
        assert_eq!(
            harness
                .idempotence
                .last_acked_sequence(&TableBucket::new(1, 0)),
            1
        );
        assert!(!harness.accumulator.has_fatal_error());

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn recover_idle_kv_writer_on_out_of_order_sequence() {
    for recover_enabled in [false, true] {
        let next_wid = Arc::new(AtomicI64::new(100));
        let rejected_once = Arc::new(AtomicBool::new(false));
        let next_wid_c = Arc::clone(&next_wid);
        let rejected_once_c = Arc::clone(&rejected_once);

        let harness = RecoveryHarness::start_with_recovery(
            1,
            5,
            5_000,
            recover_enabled,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    init_writer_ok(next_wid_c.fetch_add(1, Ordering::SeqCst))
                }
                RecordedRequest::PutKv(writes) => {
                    if writes[0].writer_id == 100
                        && writes[0].batch_sequence == 1
                        && !rejected_once_c.swap(true, Ordering::SeqCst)
                    {
                        return bucket_error_kv_response(
                            &writes,
                            0,
                            FlussError::OutOfOrderSequenceException,
                            "kv writer expired",
                        );
                    }
                    ok_kv_response(&writes)
                }
                RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
            }),
        )
        .await;

        await_handle(harness.append_kv(0, b"k1", b"v1"))
            .await
            .expect("initial KV write succeeds");
        assert_eq!(harness.idempotence.writer_id(), 100);

        let second = await_handle(harness.append_kv(0, b"k2", b"v2")).await;
        if !recover_enabled {
            let err = second.expect_err("recovery is opt-in and disabled by default");
            assert_eq!(
                err.api_error(),
                Some(FlussError::OutOfOrderSequenceException)
            );
            assert_eq!(harness.server.init_writer_calls(), 1);
            assert!(!harness.idempotence.has_writer_id());
            harness.shutdown().await;
            continue;
        }

        second.expect("KV write recovers under new writer ID");
        assert_eq!(harness.idempotence.writer_id(), 101);
        assert_eq!(harness.server.init_writer_calls(), 2);

        await_handle(harness.append_kv(0, b"k3", b"v3"))
            .await
            .expect("post-recovery KV write advances sequence");

        let writes = harness.server.recorded_writes();
        let recovered_kv: Vec<_> = writes
            .iter()
            .filter(|w| w.is_kv && w.writer_id == 101)
            .collect();
        assert_eq!(recovered_kv.len(), 2);
        assert_eq!(recovered_kv[0].batch_sequence, 0);
        assert_eq!(recovered_kv[1].batch_sequence, 1);

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn init_writer_failure_or_timeout_during_recovery_aborts_pending_writes() {
    for stall_init in [false, true] {
        let init_calls = Arc::new(AtomicUsize::new(0));
        let init_calls_c = Arc::clone(&init_calls);
        let timeout_ms = if stall_init { 50 } else { 5_000 };

        let harness = RecoveryHarness::start(
            1,
            3,
            timeout_ms,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    if init_calls_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        init_writer_ok(100)
                    } else if stall_init {
                        RequestAction::DropResponse
                    } else {
                        RequestAction::ReplyApiError(
                            FlussError::AuthorizationException,
                            "unauthorized to allocate writer id".to_string(),
                        )
                    }
                }
                RecordedRequest::ProduceLog(writes) => {
                    if writes[0].batch_sequence == 1 {
                        return bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::OutOfOrderSequenceException,
                            "expired writer",
                        );
                    }
                    ok_produce_response(&writes)
                }
                RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
            }),
        )
        .await;

        await_handle(harness.append_log(0, 1))
            .await
            .expect("seq 0 succeeds");

        let pending = harness.append_log(0, 2);
        let err = tokio::time::timeout(Duration::from_millis(2_500), await_handle(pending))
            .await
            .expect("recovery InitWriter failure/timeout must complete promptly")
            .expect_err("InitWriter failure during recovery aborts pending writes");
        if stall_init {
            assert_eq!(err.api_error(), Some(FlussError::RequestTimeOut));
        } else {
            assert_eq!(err.api_error(), Some(FlussError::AuthorizationException));
            assert_eq!(harness.server.init_writer_calls(), 2);
        }
        assert!(harness.accumulator.has_fatal_error());
        assert!(!harness.accumulator.has_incomplete());

        harness.shutdown().await;
    }
}

#[tokio::test]
async fn multi_bucket_fatal_error_propagates_same_error_to_all_buckets() {
    for error in [
        FlussError::UnknownServerError,
        FlussError::AuthorizationException,
    ] {
        let harness = RecoveryHarness::start(
            2,
            3,
            1_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => init_writer_ok(100),
                RecordedRequest::ProduceLog(writes) => {
                    assert_eq!(writes.len(), 2);
                    RequestAction::ReplyApiError(error, "request-level failure".to_string())
                }
                RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
            }),
        )
        .await;

        let h0 = harness.append_log(0, 1);
        let h1 = harness.append_log(1, 2);
        let (r0, r1) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(h0.wait(), h1.wait())
        })
        .await
        .expect("both handles should complete");
        assert!(harness.accumulator.has_fatal_error());
        harness.shutdown().await;

        let errs = [
            r0.and_then(|b| h0.result(b)).unwrap_err(),
            r1.and_then(|b| h1.result(b)).unwrap_err(),
        ];
        assert!(
            errs.iter().all(|e| e.api_error() == Some(error)),
            "expected {error:?} for every bucket in the failed request, got {errs:?}"
        );
    }
}

#[tokio::test]
async fn replay_failure_or_timeout_after_rotation_stops_writer() {
    for stall_replay in [false, true] {
        let mut next_wid = 99i64;
        let retries = if stall_replay { 1 } else { 3 };
        let timeout_ms = if stall_replay { 100 } else { 1_000 };
        let harness = RecoveryHarness::start(
            1,
            retries,
            timeout_ms,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => {
                    next_wid += 1;
                    init_writer_ok(next_wid)
                }
                RecordedRequest::ProduceLog(writes) if writes[0].writer_id == 101 => {
                    if stall_replay {
                        RequestAction::DropResponse
                    } else {
                        bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::OutOfOrderSequenceException,
                            "out of order",
                        )
                    }
                }
                RecordedRequest::ProduceLog(writes) if writes[0].batch_sequence == 1 => {
                    bucket_error_produce_response(
                        &writes,
                        0,
                        FlussError::OutOfOrderSequenceException,
                        "expired",
                    )
                }
                RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
                RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
            }),
        )
        .await;

        await_handle(harness.append_log(0, 1))
            .await
            .expect("seq 0 succeeds");
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            await_handle(harness.append_log(0, 2)),
        )
        .await
        .expect("rotated replay must complete promptly")
        .expect_err("rotated replay failure/timeout must fail");
        let trace: Vec<(i64, i32)> = harness
            .server
            .recorded_writes()
            .iter()
            .map(|w| (w.writer_id, w.batch_sequence))
            .collect();
        let expected_err = if stall_replay {
            FlussError::RequestTimeOut
        } else {
            FlussError::OutOfOrderSequenceException
        };
        assert_eq!(err.api_error(), Some(expected_err));
        assert_eq!(trace, vec![(100, 0), (100, 1), (101, 0)]);
        assert!(harness.accumulator.has_fatal_error());
        assert!(!harness.accumulator.has_incomplete());
        harness.shutdown().await;
    }
}

#[tokio::test]
async fn pre_send_failures_do_not_mark_writer_fatal() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener_port(&listener);
    let accept_task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            drop(stream);
        }
    });

    let path = Arc::new(TablePath::new("db", "tbl"));
    let cluster = build_cluster_arc_with_port(&path, 1, 1, port);
    let mgr = Arc::new(IdempotenceManager::new_with_recovery(true, 5, true));
    mgr.set_writer_id(100);
    let acc = Arc::new(RecordAccumulator::new(Config::default(), Arc::clone(&mgr)));
    let sender = Sender::new(
        Arc::new(Metadata::new_for_test(cluster.clone())),
        acc.clone(),
        1024 * 1024,
        1_000,
        -1,
        1,
        0,
        0,
        mgr.clone(),
        Arc::new(WriterMetrics::new()),
    );

    let (batch, handle) = build_ready_batch(&acc, cluster.clone(), Arc::clone(&path)).unwrap();
    sender
        .dispatch_node_round(1, -1, vec![batch])
        .await
        .unwrap();
    let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
    let retry = acc
        .drain(cluster, &nodes, 1024 * 1024)
        .unwrap()
        .remove(&1)
        .unwrap();
    sender.dispatch_node_round(1, -1, retry).await.unwrap();

    let err = await_handle(handle)
        .await
        .expect_err("exhausted handshake retries should fail the batch");
    assert_eq!(err.api_error(), Some(FlussError::NetworkException));
    assert!(!acc.has_fatal_error());
    assert_eq!(mgr.in_flight_count(&TableBucket::new(1, 0)), 0);
    accept_task.abort();

    let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
        RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
        RecordedRequest::InitWriter | RecordedRequest::PutKv(_) => panic!("unexpected request"),
    }))
    .await;
    let cluster = build_cluster_arc_with_port(&path, 1, 1, u32::from(server.port));
    let metadata = Arc::new(Metadata::new_for_test(cluster.clone()));
    let mgr = Arc::new(IdempotenceManager::new_with_recovery(true, 5, true));
    mgr.set_writer_id(100);
    let acc = Arc::new(RecordAccumulator::new(Config::default(), Arc::clone(&mgr)));
    let sender = Sender::new(
        metadata.clone(),
        acc.clone(),
        1024 * 1024,
        1_000,
        -1,
        0,
        0,
        0,
        mgr.clone(),
        Arc::new(WriterMetrics::new()),
    );

    let node = cluster.get_tablet_server(1).unwrap();
    let connection = metadata.get_connection(node).await.unwrap();
    let (mut batch, handle) = build_ready_batch(&acc, cluster.clone(), Arc::clone(&path)).unwrap();
    let request =
        Sender::build_write_request(1, -1, 1_000, std::slice::from_mut(&mut batch)).unwrap();
    let mut by_bucket = HashMap::new();
    by_bucket.insert(batch.table_bucket.clone(), batch);
    let dispatched = connection
        .close_before_write_for_test(sender.dispatch_and_handle_response(
            &connection,
            request,
            1,
            by_bucket,
        ))
        .await
        .unwrap();
    assert!(dispatched.is_none());

    let err = await_handle(handle)
        .await
        .expect_err("connection closed before write should fail the batch");
    assert_eq!(err.api_error(), Some(FlussError::NetworkException));
    assert!(!acc.has_fatal_error());
    assert_eq!(mgr.in_flight_count(&TableBucket::new(1, 0)), 0);
    let (next_batch, _) = build_ready_batch(&acc, cluster, path).unwrap();
    assert_eq!(next_batch.write_batch.batch_sequence(), 0);
    server_task.abort();
}

#[tokio::test]
async fn uncertain_kv_batch_local_build_failure_does_not_reuse_sequence() {
    let mut first_request = true;
    let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
        RecordedRequest::PutKv(_) if first_request => {
            first_request = false;
            RequestAction::ReplyApiError(FlussError::RequestTimeOut, "timeout".to_string())
        }
        RecordedRequest::PutKv(writes) => ok_kv_response(&writes),
        RecordedRequest::InitWriter | RecordedRequest::ProduceLog(_) => {
            panic!("unexpected request")
        }
    }))
    .await;

    let path = Arc::new(TablePath::new("db", "tbl"));
    let cluster = build_cluster_arc_with_port(&path, 1, 2, u32::from(server.port));
    let mgr = Arc::new(IdempotenceManager::new_with_recovery(true, 5, true));
    mgr.set_writer_id(100);
    let acc = Arc::new(RecordAccumulator::new(Config::default(), Arc::clone(&mgr)));
    let sender = Sender::new(
        Arc::new(Metadata::new_for_test(cluster.clone())),
        acc.clone(),
        1024 * 1024,
        1_000,
        -1,
        5,
        0,
        0,
        mgr.clone(),
        Arc::new(WriterMetrics::new()),
    );
    let table = Arc::new(build_table_info((*path).clone(), 1, 2));
    let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
    let append = |bucket, targets, value: &'static [u8]| {
        let record = WriteRecord::for_upsert(
            table.clone(),
            Arc::new(PhysicalTablePath::of(path.clone())),
            1,
            Bytes::from_static(b"k"),
            None,
            WriteFormat::CompactedKv,
            targets,
            Some(RowBytes::Owned(Bytes::from_static(value))),
        );
        acc.append(&record, bucket, &cluster, false)
            .unwrap()
            .result_handle
            .unwrap()
    };
    let drain = || {
        acc.drain(cluster.clone(), &nodes, 1024 * 1024)
            .unwrap()
            .remove(&1)
            .unwrap()
    };

    let h0 = append(0, None, b"v1");
    sender.send_write_request(1, -1, drain()).await.unwrap();

    let h1 = append(1, Some(Arc::new(vec![0])), b"other");
    let round = drain();
    assert_eq!(round.len(), 2);
    sender.send_write_request(1, -1, round).await.unwrap();

    assert!(await_handle(h0).await.is_err());
    assert!(await_handle(h1).await.is_err());
    assert!(acc.has_fatal_error());
    assert_eq!(server.recorded_writes().len(), 1);
    server_task.abort();
}

#[tokio::test]
async fn invalid_bucket_routing_under_recovery_stops_writer() {
    let (seen_tx, seen_rx) = oneshot::channel();
    let (reject_tx, reject_rx) = oneshot::channel();
    let (other_tx, other_rx) = oneshot::channel();
    let mut signal = Some(seen_tx);
    let mut first = Some(reject_rx);
    let mut other = Some(other_rx);

    let harness = RecoveryHarness::start(
        2,
        3,
        1_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => init_writer_ok(100),
            RecordedRequest::ProduceLog(writes) => {
                if let Some(rx) = first.take() {
                    return RequestAction::Hold(rx);
                }
                if let Some(rx) = other.take() {
                    let _ = signal.take().unwrap().send(());
                    return RequestAction::Hold(rx);
                }
                ok_produce_response(&writes)
            }
            RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
        }),
    )
    .await;

    let h0 = harness.append_log(0, 1);
    tokio::time::timeout(Duration::from_secs(2), async {
        while harness.server.recorded_writes().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let h1 = harness.append_log(0, 2);
    tokio::time::timeout(Duration::from_secs(2), seen_rx)
        .await
        .unwrap()
        .unwrap();

    let trace = harness.server.recorded_writes();
    let _ = reject_tx.send(bucket_error_produce_response(
        &trace[0..1],
        0,
        FlussError::InvalidBucketRouting,
        "routing changed",
    ));
    assert_eq!(
        await_handle(h0).await.unwrap_err().api_error(),
        Some(FlussError::InvalidBucketRouting)
    );
    assert!(harness.accumulator.has_fatal_error());

    let _ = other_tx.send(bucket_error_produce_response(
        &trace[1..2],
        0,
        FlussError::InvalidBucketRouting,
        "routing changed",
    ));
    assert_eq!(
        await_handle(h1).await.unwrap_err().api_error(),
        Some(FlussError::InvalidBucketRouting)
    );
    assert_eq!(harness.server.recorded_writes().len(), 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn recovery_preserves_retry_backoff_of_other_buckets() {
    let mut wid = 99i64;
    let harness = RecoveryHarness::start(
        2,
        3,
        1_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => {
                wid += 1;
                init_writer_ok(wid)
            }
            RecordedRequest::ProduceLog(writes)
                if writes[0].writer_id == 100 && writes[0].batch_sequence == 1 =>
            {
                bucket_error_produce_response(
                    &writes,
                    0,
                    FlussError::OutOfOrderSequenceException,
                    "expired",
                )
            }
            RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
            RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
        }),
    )
    .await;

    await_handle(harness.append_log(0, 1))
        .await
        .expect("seq 0 succeeds");
    harness
        .accumulator
        .set_retry_backoff(&TableBucket::new(1, 1), 60_000);
    let other = harness.append_log(1, 42);
    await_handle(harness.append_log(0, 2))
        .await
        .expect("bucket 0 recovers");

    let early = tokio::time::timeout(Duration::from_millis(200), other.wait()).await;
    assert!(
        early.is_err(),
        "60s retry backoff on bucket 1 must survive bucket 0 recovery"
    );

    harness.accumulator.clear_retry_backoff();
    harness.accumulator.wakeup_sender();
    await_handle(other)
        .await
        .expect("bucket 1 completes once backoff clears");
    harness.shutdown().await;
}

#[tokio::test]
async fn aborted_stale_table_batch_blocks_writer_id_recovery() {
    let table_a = TablePath::new("db", "tbl_a");
    let table_b = TablePath::new("db", "tbl_b");
    let mut next_wid = 99i64;
    let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
        RecordedRequest::InitWriter => {
            next_wid += 1;
            init_writer_ok(next_wid)
        }
        RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
        RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
    }))
    .await;

    let make_cluster = |table_a_id: TableId| {
        let server_node = ServerNode::new(
            1,
            "127.0.0.1".to_string(),
            u32::from(server.port),
            ServerType::TabletServer,
        );
        let coordinator = ServerNode::new(
            0,
            "127.0.0.1".to_string(),
            u32::from(server.port),
            ServerType::CoordinatorServer,
        );
        let info_a = build_table_info(table_a.clone(), table_a_id, 1);
        let info_b = build_table_info(table_b.clone(), 2, 1);
        let path_a = Arc::new(PhysicalTablePath::of(Arc::new(table_a.clone())));
        let path_b = Arc::new(PhysicalTablePath::of(Arc::new(table_b.clone())));
        let mut bucket_locations = HashMap::new();
        bucket_locations.insert(
            Arc::clone(&path_a),
            vec![BucketLocation::new(
                TableBucket::new(table_a_id, 0),
                Some(server_node.clone()),
                path_a,
            )],
        );
        bucket_locations.insert(
            Arc::clone(&path_b),
            vec![BucketLocation::new(
                TableBucket::new(2, 0),
                Some(server_node.clone()),
                path_b,
            )],
        );
        Arc::new(Cluster::new(
            Some(coordinator),
            HashMap::from([(1, server_node)]),
            bucket_locations,
            HashMap::from([(table_a.clone(), table_a_id), (table_b.clone(), 2)]),
            HashMap::from([(table_a.clone(), info_a), (table_b.clone(), info_b)]),
            HashMap::new(),
            HashMap::new(),
        ))
    };

    let cluster_v1 = make_cluster(1);
    let metadata = Arc::new(Metadata::new_for_test(Arc::clone(&cluster_v1)));
    let mgr = Arc::new(IdempotenceManager::new_with_recovery(true, 5, true));
    mgr.set_writer_id(100);
    let acc = Arc::new(RecordAccumulator::new(
        Config {
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence: true,
            writer_batch_timeout_ms: 0,
            writer_retry_backoff_ms: 0,
            writer_retry_max_backoff_ms: 0,
            ..Default::default()
        },
        Arc::clone(&mgr),
    ));
    let sender = Sender::new(
        Arc::clone(&metadata),
        Arc::clone(&acc),
        1024 * 1024,
        1_000,
        -1,
        5,
        0,
        0,
        Arc::clone(&mgr),
        Arc::new(WriterMetrics::new()),
    );
    let nodes = HashSet::from([cluster_v1.get_tablet_server(1).unwrap().clone()]);
    let append_and_drain = |path: &TablePath, table_id: TableId, cluster: &Arc<Cluster>| {
        let info = Arc::new(build_table_info(path.clone(), table_id, 1));
        let physical = Arc::new(PhysicalTablePath::of(Arc::new(path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(info, physical, 1, &row);
        let handle = acc
            .append(&record, 0, cluster, false)
            .unwrap()
            .result_handle
            .unwrap();
        let batch = acc
            .drain(Arc::clone(cluster), &nodes, 1024 * 1024)
            .unwrap()
            .remove(&1)
            .unwrap()
            .pop()
            .unwrap();
        (batch, handle)
    };

    let (b_seq0, h_b0) = append_and_drain(&table_b, 2, &cluster_v1);
    sender.complete_batch(b_seq0);
    await_handle(h_b0).await.expect("table B seq 0 succeeds");

    let (a_seq0, h_a0) = append_and_drain(&table_a, 1, &cluster_v1);
    sender
        .handle_bucket_error_for_test(
            a_seq0,
            FlussError::NotLeaderOrFollower,
            "transient leader change".to_string(),
            &mut Vec::new(),
        )
        .unwrap();

    let cluster_v2 = make_cluster(3);
    let _ = acc
        .drain(Arc::clone(&cluster_v2), &nodes, 1024 * 1024)
        .unwrap();
    let stale_err = await_handle(h_a0)
        .await
        .expect_err("stale table A batch must fail with TableNotExist");
    assert_eq!(stale_err.api_error(), Some(FlussError::TableNotExist));

    let (mut b_seq1, h_b1) = append_and_drain(&table_b, 2, &cluster_v2);
    b_seq1.write_batch.set_last_acked_sequence_at_send(0);
    sender
        .handle_bucket_error_for_test(
            b_seq1,
            FlussError::OutOfOrderSequenceException,
            "expired after stale table abort".to_string(),
            &mut Vec::new(),
        )
        .unwrap();

    let err_b1 = await_handle(h_b1)
        .await
        .expect_err("table B recovery must be blocked after stale sequenced batch abort");
    assert_eq!(
        err_b1.api_error(),
        Some(FlussError::OutOfOrderSequenceException)
    );
    assert!(acc.has_fatal_error());
    assert!(!mgr.is_recovering_writer_id());
    assert_eq!(server.init_writer_calls(), 0);
    server_task.abort();
}

#[tokio::test]
async fn disabled_recovery_preserves_timeout_behavior() {
    for delay_init_writer in [false, true] {
        let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
            RecordedRequest::InitWriter if delay_init_writer => {
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let _ = tx.send(init_writer_ok(100));
                });
                RequestAction::Hold(rx)
            }
            RecordedRequest::ProduceLog(writes) if !delay_init_writer => {
                let (tx, rx) = oneshot::channel();
                let resp = ok_produce_response(&writes);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let _ = tx.send(resp);
                });
                RequestAction::Hold(rx)
            }
            RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
            RecordedRequest::InitWriter | RecordedRequest::PutKv(_) => {
                panic!("unexpected request")
            }
        }))
        .await;

        let table_path = TablePath::new("db", "tbl");
        let cluster = build_cluster_arc_with_port(&table_path, 1, 1, u32::from(server.port));
        let metadata = Arc::new(Metadata::new_for_test(Arc::clone(&cluster)));
        let config = Config {
            writer_enable_idempotence: delay_init_writer,
            writer_recover_on_out_of_order_sequence: false,
            writer_batch_timeout_ms: 1,
            writer_retries: if delay_init_writer { 3 } else { 1 },
            writer_retry_backoff_ms: 0,
            writer_retry_max_backoff_ms: 0,
            ..Default::default()
        };
        let idempotence = Arc::new(IdempotenceManager::new_with_recovery(
            delay_init_writer,
            5,
            false,
        ));
        let accumulator = Arc::new(RecordAccumulator::new(config, Arc::clone(&idempotence)));
        let sender = Arc::new(Sender::new(
            metadata,
            Arc::clone(&accumulator),
            1024 * 1024,
            50,
            -1,
            if delay_init_writer { 3 } else { 1 },
            0,
            0,
            idempotence,
            Arc::new(WriterMetrics::new()),
        ));
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        let runner = Arc::clone(&sender);
        let sender_task = tokio::spawn(async move { runner.run_with_shutdown(shutdown_rx).await });

        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path.clone())));
        let table_info = Arc::new(build_table_info(table_path, 1, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(1)],
        };
        let record = WriteRecord::for_append(table_info, physical_path, 1, &row);
        let handle = accumulator
            .append(&record, 0, &cluster, false)
            .unwrap()
            .result_handle
            .unwrap();
        accumulator.wakeup_sender();

        await_handle(handle)
            .await
            .expect("delayed RPC succeeds without client timeout retry when recovery is disabled");
        let writes = server.recorded_writes();
        assert_eq!(writes.len(), 1);
        if delay_init_writer {
            assert_eq!(server.init_writer_calls(), 1);
            assert_eq!(writes[0].writer_id, 100);
        }
        drop(shutdown_tx);
        tokio::time::timeout(Duration::from_secs(5), sender_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        server_task.abort();
    }
}

#[tokio::test]
async fn non_retriable_bucket_error_classification_under_recovery() {
    for (terminal_error, after_uncertain_attempt, expect_fatal) in [
        (FlussError::RecordTooLargeException, false, false),
        (FlussError::RecordTooLargeException, true, true),
        (FlussError::UnknownServerError, false, true),
    ] {
        let mut bucket0_attempts = 0usize;
        let harness = RecoveryHarness::start(
            2,
            3,
            1_000,
            Box::new(move |req| match req {
                RecordedRequest::InitWriter => init_writer_ok(100),
                RecordedRequest::ProduceLog(writes) if writes[0].bucket_id == 0 => {
                    bucket0_attempts += 1;
                    if after_uncertain_attempt && bucket0_attempts == 1 {
                        bucket_error_produce_response(
                            &writes,
                            0,
                            FlussError::NotLeaderOrFollower,
                            "not leader",
                        )
                    } else if (!after_uncertain_attempt && bucket0_attempts == 1)
                        || (after_uncertain_attempt && bucket0_attempts == 2)
                    {
                        bucket_error_produce_response(
                            &writes,
                            0,
                            terminal_error,
                            "terminal bucket error",
                        )
                    } else {
                        ok_produce_response(&writes)
                    }
                }
                RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
                RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
            }),
        )
        .await;

        let err = await_handle(harness.append_log(0, 1))
            .await
            .expect_err("terminal bucket error should fail the batch");
        assert_eq!(err.api_error(), Some(terminal_error));

        if expect_fatal {
            assert!(harness.accumulator.has_fatal_error());
            assert!(
                harness.try_append_log(1, 2).is_err(),
                "writer must stop on unknown or post-uncertain terminal bucket error"
            );
            let expected_writes = if after_uncertain_attempt { 2 } else { 1 };
            assert_eq!(harness.server.recorded_writes().len(), expected_writes);
        } else {
            assert!(!harness.accumulator.has_fatal_error());
            await_handle(harness.append_log(1, 2))
                .await
                .expect("other buckets on shared writer must keep working");
            await_handle(harness.append_log(0, 3))
                .await
                .expect("subsequent valid write on same bucket succeeds");
        }
        assert_eq!(harness.server.init_writer_calls(), 1);
        harness.shutdown().await;
    }
}

#[tokio::test]
async fn pre_append_rejection_with_sent_successor_must_not_reuse_sequence() {
    for is_kv in [false, true] {
        let (seen_a_tx, seen_a_rx) = oneshot::channel();
        let (seen_b_tx, seen_b_rx) = oneshot::channel();
        let (reply_a_tx, reply_a_rx) = oneshot::channel();
        let (reply_b_tx, reply_b_rx) = oneshot::channel();
        let mut seen_a_tx = Some(seen_a_tx);
        let mut seen_b_tx = Some(seen_b_tx);
        let mut reply_a_rx = Some(reply_a_rx);
        let mut reply_b_rx = Some(reply_b_rx);
        let mut writes_seen = 0usize;

        let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
            RecordedRequest::InitWriter => init_writer_ok(100),
            RecordedRequest::ProduceLog(writes) if !is_kv => {
                writes_seen += 1;
                match writes_seen {
                    1 => {
                        let _ = seen_a_tx.take().unwrap().send(writes);
                        RequestAction::Hold(reply_a_rx.take().unwrap())
                    }
                    2 => {
                        let _ = seen_b_tx.take().unwrap().send(writes);
                        RequestAction::Hold(reply_b_rx.take().unwrap())
                    }
                    _ => ok_produce_response(&writes),
                }
            }
            RecordedRequest::PutKv(writes) if is_kv => {
                writes_seen += 1;
                match writes_seen {
                    1 => {
                        let _ = seen_a_tx.take().unwrap().send(writes);
                        RequestAction::Hold(reply_a_rx.take().unwrap())
                    }
                    2 => {
                        let _ = seen_b_tx.take().unwrap().send(writes);
                        RequestAction::Hold(reply_b_rx.take().unwrap())
                    }
                    _ => ok_kv_response(&writes),
                }
            }
            RecordedRequest::ProduceLog(_) | RecordedRequest::PutKv(_) => {
                panic!("unexpected write request kind")
            }
        }))
        .await;

        let table_path = TablePath::new("db", if is_kv { "kv_tbl" } else { "tbl" });
        let cluster = build_cluster_arc_with_port(&table_path, 1, 1, u32::from(server.port));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let harness = RecoveryHarness::from_cluster(
            server,
            server_task,
            cluster,
            table_path,
            table_info,
            3,
            1_000,
            true,
        );

        let h_a = if is_kv {
            harness.append_kv(0, b"k1", b"v1")
        } else {
            harness.append_log(0, 1)
        };
        let writes_a = tokio::time::timeout(Duration::from_secs(3), seen_a_rx)
            .await
            .expect("batch A should be sent")
            .unwrap();
        assert_eq!(writes_a[0].writer_id, 100);
        assert_eq!(writes_a[0].batch_sequence, 0);

        let h_b = if is_kv {
            harness.append_kv(0, b"k2", b"v2")
        } else {
            harness.append_log(0, 2)
        };
        let writes_b = tokio::time::timeout(Duration::from_secs(3), seen_b_rx)
            .await
            .expect("batch B should be sent")
            .unwrap();
        assert_eq!(writes_b[0].writer_id, 100);
        assert_eq!(writes_b[0].batch_sequence, 1);

        let reject_error = if is_kv {
            FlussError::InvalidTargetColumn
        } else {
            FlussError::RecordTooLargeException
        };
        let reply_a = if is_kv {
            bucket_error_kv_response(&writes_a, 0, reject_error, "pre-append rejection")
        } else {
            bucket_error_produce_response(&writes_a, 0, reject_error, "pre-append rejection")
        };
        let _ = reply_a_tx.send(reply_a);
        let err_a = await_handle(h_a)
            .await
            .expect_err("batch A must fail with pre-append error");
        assert_eq!(err_a.api_error(), Some(reject_error));
        assert!(harness.accumulator.has_fatal_error());

        let reply_b = if is_kv {
            bucket_error_kv_response(&writes_b, 0, FlussError::RequestTimeOut, "timeout")
        } else {
            bucket_error_produce_response(&writes_b, 0, FlussError::RequestTimeOut, "timeout")
        };
        let _ = reply_b_tx.send(reply_b);
        let err_b = await_handle(h_b)
            .await
            .expect_err("batch B must fail rather than be renumbered to sequence 0");
        assert_eq!(err_b.api_error(), Some(reject_error));
        if !is_kv {
            assert!(harness.try_append_log(0, 3).is_err());
        }

        let recorded = harness.server.recorded_writes();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].batch_sequence, 0);
        assert_eq!(recorded[1].batch_sequence, 1);
        harness.shutdown().await;
    }
}

#[tokio::test]
async fn unknown_table_abort_blocks_writer_id_recovery() {
    let mut table_b_writes = 0usize;
    let mut next_wid = 99i64;
    let (server, server_task) = RecoveryServer::start(Box::new(move |req| match req {
        RecordedRequest::InitWriter => {
            next_wid += 1;
            init_writer_ok(next_wid)
        }
        RecordedRequest::ProduceLog(writes) => {
            let table_id = writes[0].table_id;
            if table_id == 1 {
                bucket_error_produce_response(
                    &writes,
                    writes[0].bucket_id,
                    FlussError::UnknownTableOrBucketException,
                    "table dropped and recreated",
                )
            } else {
                table_b_writes += 1;
                if table_b_writes == 1 {
                    ok_produce_response(&writes)
                } else {
                    bucket_error_produce_response(
                        &writes,
                        writes[0].bucket_id,
                        FlussError::OutOfOrderSequenceException,
                        "expired after stale table abort",
                    )
                }
            }
        }
        RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
    }))
    .await;
    server.set_table_id("table_a", 3);
    server.set_table_id("table_b", 2);

    let table_a = TablePath::new("db", "table_a");
    let table_b = TablePath::new("db", "table_b");
    let server_node = ServerNode::new(
        1,
        "127.0.0.1".to_string(),
        u32::from(server.port),
        ServerType::TabletServer,
    );
    let coord_node = ServerNode::new(
        0,
        "127.0.0.1".to_string(),
        u32::from(server.port),
        ServerType::CoordinatorServer,
    );
    let mut table_info_by_path = HashMap::new();
    let mut table_id_by_path = HashMap::new();
    let mut bucket_locations_by_path = HashMap::new();
    let mut bucket_count_by_table = HashMap::new();
    for (tp, tid) in [(&table_a, 1i64), (&table_b, 2i64)] {
        let info = build_table_info(tp.clone(), tid, 1);
        table_info_by_path.insert(tp.clone(), info);
        table_id_by_path.insert(tp.clone(), tid);
        let physical = Arc::new(PhysicalTablePath::of(Arc::new(tp.clone())));
        let tb = TableBucket::new(tid, 0);
        let loc = BucketLocation::new(tb, Some(server_node.clone()), physical.clone());
        bucket_locations_by_path.insert(physical, vec![loc]);
        bucket_count_by_table.insert(TableOrPartition::Table(tid), 1);
    }
    let cluster = Arc::new(Cluster::new(
        Some(coord_node),
        HashMap::from([(1, server_node)]),
        bucket_locations_by_path,
        table_id_by_path,
        table_info_by_path,
        HashMap::new(),
        bucket_count_by_table,
    ));
    let metadata = Arc::new(Metadata::new_for_test(Arc::clone(&cluster)));
    let config = Config {
        writer_enable_idempotence: true,
        writer_recover_on_out_of_order_sequence: true,
        writer_batch_timeout_ms: 1,
        writer_retries: 3,
        writer_retry_backoff_ms: 0,
        writer_retry_max_backoff_ms: 0,
        ..Default::default()
    };
    let idempotence = Arc::new(IdempotenceManager::new_with_recovery(true, 5, true));
    let accumulator = Arc::new(RecordAccumulator::new(config, Arc::clone(&idempotence)));
    let sender = Arc::new(Sender::new(
        Arc::clone(&metadata),
        Arc::clone(&accumulator),
        1024 * 1024,
        1_000,
        -1,
        3,
        0,
        0,
        Arc::clone(&idempotence),
        Arc::new(WriterMetrics::new()),
    ));
    let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
    let runner = Arc::clone(&sender);
    let sender_task = tokio::spawn(async move { runner.run_with_shutdown(shutdown_rx).await });

    let append_table = |tp: &TablePath, tid: TableId, id: i32| {
        let physical = Arc::new(PhysicalTablePath::of(Arc::new(tp.clone())));
        let info = Arc::new(build_table_info(tp.clone(), tid, 1));
        let row = GenericRow {
            values: vec![Datum::Int32(id)],
        };
        let record = WriteRecord::for_append(info, physical, 1, &row);
        let handle = accumulator
            .append(&record, 0, &metadata.get_cluster(), false)
            .unwrap()
            .result_handle
            .unwrap();
        accumulator.wakeup_sender();
        handle
    };

    await_handle(append_table(&table_b, 2, 1))
        .await
        .expect("table B initial write should succeed");

    let err_a = await_handle(append_table(&table_a, 1, 2))
        .await
        .expect_err("table A write must fail with TableNotExist after recreation");
    assert_eq!(err_a.api_error(), Some(FlussError::TableNotExist));
    assert!(metadata.get_cluster().get_table_id(&table_a).is_none());
    assert!(!accumulator.has_fatal_error());

    let err_b = await_handle(append_table(&table_b, 2, 3))
        .await
        .expect_err("table B must not recover after UnknownTableOrBucketException aborted table A");
    assert_eq!(
        err_b.api_error(),
        Some(FlussError::OutOfOrderSequenceException)
    );
    assert!(accumulator.has_fatal_error());
    assert_eq!(server.init_writer_calls(), 1);

    drop(shutdown_tx);
    tokio::time::timeout(Duration::from_secs(5), sender_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server_task.abort();
}

#[tokio::test]
async fn replay_fails_when_a_recreated_table_has_fewer_buckets() {
    let (init_tx, init_rx) = oneshot::channel();
    let mut send_init = Some(init_tx);
    let mut next_writer_id = 100;
    let harness = RecoveryHarness::start(
        3,
        3,
        5_000,
        Box::new(move |req| match req {
            RecordedRequest::InitWriter => {
                let id = next_writer_id;
                next_writer_id += 1;
                if id == 100 {
                    return init_writer_ok(id);
                }
                let (tx, rx) = oneshot::channel();
                assert!(send_init.take().unwrap().send(tx).is_ok());
                RequestAction::Hold(rx)
            }
            RecordedRequest::ProduceLog(writes) if writes[0].batch_sequence == 1 => {
                bucket_error_produce_response(
                    &writes,
                    2,
                    FlussError::OutOfOrderSequenceException,
                    "expired",
                )
            }
            RecordedRequest::ProduceLog(writes) => ok_produce_response(&writes),
            RecordedRequest::PutKv(_) => panic!("unexpected PutKv request"),
        }),
    )
    .await;
    await_handle(harness.append_log(2, 10)).await.unwrap();
    let replay = harness.append_log(2, 11);
    let release = tokio::time::timeout(Duration::from_secs(5), init_rx)
        .await
        .unwrap()
        .unwrap();
    assert!(harness.idempotence.is_recovering_writer_id());

    harness.server.set_table_id("tbl", 2);
    harness
        .metadata
        .update_table_metadata(&harness.table_path)
        .await
        .unwrap();
    let cluster = harness.metadata.get_cluster();
    assert_eq!(cluster.get_table_id(&harness.table_path), Some(2));
    assert_eq!(cluster.bucket_count(TableOrPartition::Table(2)), Some(2));
    assert!(release.send(init_writer_ok(101)).is_ok());

    let err = await_handle(replay)
        .await
        .expect_err("replay must fail for the old table");
    assert_eq!(err.api_error(), Some(FlussError::TableNotExist));
    assert_eq!(harness.idempotence.writer_id(), 101);
    assert_eq!(
        harness.idempotence.in_flight_count(&TableBucket::new(1, 2)),
        0
    );
    assert!(!harness.accumulator.has_incomplete());
    assert!(!harness.accumulator.has_fatal_error());
    assert_eq!(harness.server.recorded_writes().len(), 2);
    harness.shutdown().await;
}
