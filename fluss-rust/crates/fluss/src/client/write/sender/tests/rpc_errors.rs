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

use super::{
    ApiError, ApiKey, ApiVersionsResponse, Cluster, Datum, Error, FlussError, FutureExt,
    GenericRow, HashMap, HashSet, PbApiVersion, PbProduceLogRespForBucket, PbPutKvRespForBucket,
    PhysicalTablePath, ProduceLogResponse, PutKvResponse, ReadyWriteBatch, RecordAccumulator,
    Result, ResultHandle, SendQueues, Sender, ServerType, TableBucket, TableInfo, TablePath,
    TcpListener, TcpStream, WriteRecord, WriteResultFuture, api_versions_response, append_write,
    assert_batches_released, bounded, build_cluster_arc, build_cluster_arc_with_port,
    build_ready_batch, build_table_info, disabled_idempotence, enabled_idempotence, finish_sender,
    listener_port, ordered_write_stack, read_kv_sequence, read_produce_request,
    read_produce_sequence, read_request_frame, respond_produce, run_sender, send_controlled_batch,
    test_sender, write_controlled_response, write_error_response,
};
use crate::client::broadcast;
use crate::metadata::JsonSerde;
use crate::proto::MetadataResponse;
use crate::test_utils::{pb_bucket, pb_metadata_response, pb_table_metadata};
use std::sync::Arc;

async fn answer_api_versions_with_metadata(stream: &mut TcpStream) {
    let (key, id, _) = read_request_frame(stream).await;
    assert_eq!(ApiKey::from(key), ApiKey::ApiVersion);
    let mut versions = api_versions_response();
    versions.api_versions.push(PbApiVersion {
        api_key: i32::from(i16::from(ApiKey::MetaData)),
        min_version: 0,
        max_version: 0,
    });
    write_controlled_response(stream, id, versions).await;
}

fn leader_moved_metadata(table: &TableInfo, port: u32) -> MetadataResponse {
    let mut location = pb_bucket(0);
    location.leader_id = Some(2);
    location.replica_id = vec![2];
    location.isr = vec![2];
    let mut metadata = pb_metadata_response(
        vec![pb_table_metadata("tbl", 1, false, vec![location])],
        vec![],
    );
    let descriptor = table
        .to_table_descriptor()
        .unwrap()
        .serialize_json()
        .unwrap();
    metadata.table_metadata[0].table_json = serde_json::to_vec(&descriptor).unwrap();
    metadata.tablet_servers[0].node_id = 2;
    metadata.tablet_servers[0].host = "127.0.0.1".into();
    metadata.tablet_servers[0].port = port as i32;
    metadata
}

fn drain_buckets(
    accumulator: &RecordAccumulator,
    cluster: &Arc<Cluster>,
    table_path: &Arc<TablePath>,
    num_buckets: i32,
) -> Result<(HashMap<TableBucket, ReadyWriteBatch>, Vec<ResultHandle>)> {
    let table_info = Arc::new(build_table_info(
        table_path.as_ref().clone(),
        1,
        num_buckets,
    ));
    let physical_path = Arc::new(PhysicalTablePath::of(Arc::clone(table_path)));
    let row = GenericRow {
        values: vec![Datum::Int32(1)],
    };
    let record = WriteRecord::for_append(table_info, physical_path, 1, &row);
    let mut handles = Vec::with_capacity(num_buckets as usize);
    for bucket in 0..num_buckets {
        handles.push(
            accumulator
                .append(&record, bucket, cluster, false)?
                .result_handle
                .expect("result handle"),
        );
    }
    let server = cluster.get_tablet_server(1).expect("server").clone();
    let drained = accumulator
        .drain(Arc::clone(cluster), &HashSet::from([server]), 1024 * 1024)?
        .remove(&1)
        .expect("drained");
    let records_by_bucket = drained
        .into_iter()
        .map(|batch| (batch.table_bucket.clone(), batch))
        .collect();
    Ok((records_by_bucket, handles))
}

#[tokio::test]
async fn rpc_non_retriable_errors_fail_without_retrying_as_network_error() {
    #[derive(Clone, Copy)]
    enum Case {
        HandshakeApi(FlussError, &'static str),
        ResponseApi(FlussError, &'static str),
        UnsupportedProduce,
    }

    bounded(async {
        for case in [
            Case::HandshakeApi(FlussError::AuthenticateException, "bad credentials"),
            Case::ResponseApi(FlussError::AuthorizationException, "forbidden"),
            Case::UnsupportedProduce,
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let handle = append_write(&sender, &cluster, &table, false);
            let (tx, task) = run_sender(&sender);

            let (mut stream, _) = listener.accept().await.expect("accept");
            let expected = match case {
                Case::HandshakeApi(err, msg) => {
                    let (api_key, id, _) = read_request_frame(&mut stream).await;
                    assert_eq!(api_key, 1000);
                    write_error_response(&mut stream, id, err.code(), msg).await;
                    (err, Some(msg))
                }
                Case::ResponseApi(err, msg) => {
                    let id = read_produce_request(&mut stream).await;
                    write_error_response(&mut stream, id, err.code(), msg).await;
                    (err, Some(msg))
                }
                Case::UnsupportedProduce => {
                    let (api_key, id, _) = read_request_frame(&mut stream).await;
                    assert_eq!(api_key, 1000);
                    write_controlled_response(
                        &mut stream,
                        id,
                        ApiVersionsResponse {
                            api_versions: vec![PbApiVersion {
                                api_key: 1000,
                                min_version: 0,
                                max_version: 0,
                            }],
                            server_type: Some(ServerType::TabletServer.to_type_id()),
                        },
                    )
                    .await;
                    (FlussError::UnsupportedVersion, None)
                }
            };

            let result = handle.wait().await.expect("write handle");
            assert!(
                matches!(
                    &result,
                    Err(broadcast::Error::WriteFailed { code, message })
                        if *code == expected.0.code()
                            && expected.1.is_none_or(|msg| message == msg)
                ),
                "expected {expected:?}, got {result:?}"
            );
            if matches!(case, Case::UnsupportedProduce) {
                assert!(sender.idempotence_manager.has_writer_id());
                assert_eq!(
                    sender
                        .idempotence_manager
                        .next_sequence_and_increment(&TableBucket::new(1, 0)),
                    0
                );
            }
            finish_sender(&sender, tx, task).await;
        }
    })
    .await;
}

#[tokio::test]
async fn write_future_preserves_unrecognized_rpc_error_code() {
    bounded(async {
        for header_error in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let handle = append_write(&sender, &cluster, &table, true);
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.unwrap();
            let (id, _) = read_kv_sequence(&mut stream).await;
            if header_error {
                write_error_response(&mut stream, id, 89, "invalid mutation").await;
            } else {
                write_controlled_response(
                    &mut stream,
                    id,
                    PutKvResponse {
                        buckets_resp: vec![PbPutKvRespForBucket {
                            bucket_id: 0,
                            error_code: Some(89),
                            error_message: Some("invalid mutation".into()),
                            ..Default::default()
                        }],
                    },
                )
                .await;
            }

            let error = WriteResultFuture::new(handle).await.unwrap_err();
            assert_eq!(
                sender
                    .idempotence_manager
                    .next_sequence_and_increment(&TableBucket::new(1, 0)),
                1
            );
            finish_sender(&sender, tx, task).await;
            assert!(!error.is_retriable());
            let Error::FlussAPIError { api_error } = error else {
                panic!("Expected API error, got {error:?}");
            };
            assert_eq!(api_error.message, "invalid mutation");
            assert_eq!(api_error.code, 89);
        }
    })
    .await;
}

#[tokio::test]
async fn denied_retry_does_not_reuse_an_appended_sequence_for_another_row() {
    bounded(async {
        for denial in [
            FlussError::AuthorizationException,
            FlussError::UnsupportedVersion,
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let first = WriteResultFuture::new(append_write(&sender, &cluster, &table, false));
            let (tx, task) = run_sender(&sender);
            let (mut stream, _) = listener.accept().await.unwrap();
            let (first_id, first_seq) = read_produce_sequence(&mut stream).await;
            respond_produce(
                &mut stream,
                first_id,
                FlussError::NotEnoughReplicasAfterAppendException,
            )
            .await;

            let (retry_id, retry_seq) = read_produce_sequence(&mut stream).await;
            assert_eq!(first_seq, retry_seq);
            write_error_response(&mut stream, retry_id, denial.code(), "denied").await;
            assert_eq!(first.await.unwrap_err().api_error(), Some(denial));

            let second = WriteResultFuture::new(append_write(&sender, &cluster, &table, false));
            let (second_id, second_seq) = read_produce_sequence(&mut stream).await;
            respond_produce(&mut stream, second_id, FlussError::None).await;
            second.await.unwrap();
            finish_sender(&sender, tx, task).await;
            assert_ne!(
                second_seq, first_seq,
                "both rows used writer 42 and sequence {first_seq}"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn retry_waits_for_a_new_leader_while_metadata_is_pending() {
    bounded(async {
        for request_error in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
            let path = Arc::new(table.table_path.clone());
            let (batch, handle) =
                build_ready_batch(&sender.accumulator, cluster, path.clone()).unwrap();
            let bucket = batch.table_bucket.clone();
            let send = send_controlled_batch(&sender, batch);
            let (mut stream, _) = listener.accept().await.unwrap();
            answer_api_versions_with_metadata(&mut stream).await;
            let (id, seq) = read_produce_sequence(&mut stream).await;
            if request_error {
                write_error_response(
                    &mut stream,
                    id,
                    FlussError::LeaderNotAvailableException.code(),
                    "no leader",
                )
                .await;
            } else {
                respond_produce(&mut stream, id, FlussError::NotLeaderOrFollower).await;
            }

            let (key, id, _) = read_request_frame(&mut stream).await;
            assert_eq!(ApiKey::from(key), ApiKey::MetaData);
            assert!(sender.accumulator.has_undrained());
            sender.accumulator.clear_retry_backoff();
            let (ready, _, unknown) = sender.drain_ready_sends(&SendQueues::default()).unwrap();
            assert!(ready.is_empty(), "the old leader is still sendable");
            assert!(unknown.contains(&PhysicalTablePath::of(path)));
            assert!(sender.metadata.get_cluster().leader_for(&bucket).is_none());

            let next = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let metadata = leader_moved_metadata(&table, listener_port(&next));
            write_controlled_response(&mut stream, id, metadata).await;
            send.await.unwrap().unwrap();

            let (mut ready, _, _) = sender.drain_ready_sends(&SendQueues::default()).unwrap();
            let retry = ready.remove(&2).expect("retry on the new leader");
            assert!(ready.is_empty());
            let (sent, ()) = tokio::join!(sender.send_write_request(2, -1, retry), async {
                let (mut stream, _) = next.accept().await.unwrap();
                let (id, retry_seq) = read_produce_sequence(&mut stream).await;
                assert_eq!(retry_seq, seq);
                respond_produce(&mut stream, id, FlussError::None).await;
            });
            sent.unwrap();
            WriteResultFuture::new(handle).await.unwrap();
            assert_batches_released(&sender);
        }
    })
    .await;
}

#[tokio::test]
async fn handle_write_response_ignores_unmatched_bucket_and_fails_missing_bucket() -> Result<()> {
    let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
    let cluster = build_cluster_arc(table_path.as_ref(), 1, 2);
    let sender = test_sender(cluster.clone(), disabled_idempotence(), 1);
    let (mut records_by_bucket, handles) =
        drain_buckets(&sender.accumulator, &cluster, &table_path, 2)?;
    let [handle0, handle1]: [ResultHandle; 2] = handles.try_into().unwrap();

    let response = PutKvResponse {
        buckets_resp: vec![
            PbPutKvRespForBucket {
                bucket_id: 99,
                error_code: Some(FlussError::UnknownServerError.code()),
                error_message: Some("unknown bucket".to_string()),
                pressure: Some(1.0),
                ..Default::default()
            },
            PbPutKvRespForBucket {
                bucket_id: 0,
                ..Default::default()
            },
        ],
    };

    sender
        .handle_write_response(1, &mut records_by_bucket, response)
        .await;

    assert!(records_by_bucket.is_empty());
    assert!(handle0.wait().await?.is_ok());
    assert!(matches!(
        handle1.wait().await?,
        Err(broadcast::Error::WriteFailed { code, .. })
            if code == FlussError::UnknownServerError.code()
    ));
    assert!(!sender.accumulator.is_throttled(&TableBucket::new(1, 99)));
    Ok(())
}

#[tokio::test]
async fn late_bucket_error_is_not_covered_by_a_new_writers_ack() {
    check_late_out_of_order_error(false).await;
}

#[tokio::test]
async fn late_rpc_error_is_not_covered_by_a_new_writers_ack() {
    check_late_out_of_order_error(true).await;
}

async fn check_late_out_of_order_error(header_error: bool) {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (sender, cluster, [kv, log]) = super::two_table_write_stack(listener_port(&listener));
        let append_kv = || WriteResultFuture::new(append_write(&sender, &cluster, &kv, true));
        let append_log = || WriteResultFuture::new(append_write(&sender, &cluster, &log, false));
        let first = append_kv();
        let (tx, task) = run_sender(&sender);
        let (mut stream, _) = listener.accept().await.unwrap();
        let (id, seq) = read_kv_sequence(&mut stream).await;
        assert_eq!(seq, 0);
        super::respond_kv(&mut stream, id).await;
        first.await.unwrap();
        let first_log = append_log();
        let (id, seq) = read_produce_sequence(&mut stream).await;
        assert_eq!(seq, 0);
        respond_produce(&mut stream, id, FlussError::None).await;
        first_log.await.unwrap();

        let old = append_kv();
        let (old_id, seq) = read_kv_sequence(&mut stream).await;
        assert_eq!(seq, 1);
        assert_eq!(sender.idempotence_manager.writer_id(), 42);
        let reset = append_log();
        let (id, seq) = read_produce_sequence(&mut stream).await;
        assert_eq!(seq, 1);
        let error = FlussError::OutOfOrderSequenceException;
        respond_produce(&mut stream, id, error).await;
        assert_eq!(reset.await.unwrap_err().api_error(), Some(error));
        assert!(!sender.idempotence_manager.has_writer_id());

        let new_first = append_kv();
        super::complete_kv_after_init(&mut stream, &kv).await;
        new_first.await.unwrap();
        let new_second = append_kv();
        let (id, seq) = read_kv_sequence(&mut stream).await;
        assert_eq!(seq, 1);
        super::respond_kv(&mut stream, id).await;
        new_second.await.unwrap();
        assert_eq!(sender.idempotence_manager.writer_id(), 43);

        if header_error {
            write_error_response(&mut stream, old_id, error.code(), "out of order").await;
        } else {
            write_controlled_response(
                &mut stream,
                old_id,
                PutKvResponse {
                    buckets_resp: vec![PbPutKvRespForBucket {
                        bucket_id: 0,
                        error_code: Some(error.code()),
                        ..Default::default()
                    }],
                },
            )
            .await;
        }
        let old_result = old.await;
        finish_sender(&sender, tx, task).await;
        assert_eq!(sender.idempotence_manager.writer_id(), 43);
        assert_eq!(
            old_result.unwrap_err().api_error(),
            Some(FlussError::UnknownWriterIdException)
        );
    })
    .await;
}

#[tokio::test]
async fn sibling_writer_reset_prevents_deferred_retry_with_stale_writer_id() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener_port(&listener);
    let reject_task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            drop(stream);
        }
    });

    let table_path = Arc::new(TablePath::new("db".to_string(), "tbl".to_string()));
    let cluster = build_cluster_arc_with_port(table_path.as_ref(), 1, 2, port);
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let sender = test_sender(cluster.clone(), Arc::clone(&idempotence), 3);
    let (mut records_by_bucket, handles) =
        drain_buckets(&sender.accumulator, &cluster, &table_path, 2)?;
    let [handle0, handle1]: [ResultHandle; 2] = handles.try_into().unwrap();

    let response = ProduceLogResponse {
        buckets_resp: vec![
            PbProduceLogRespForBucket {
                bucket_id: 0,
                error_code: Some(FlussError::NotLeaderOrFollower.code()),
                error_message: Some("not leader".to_string()),
                ..Default::default()
            },
            PbProduceLogRespForBucket {
                bucket_id: 1,
                error_code: Some(FlussError::UnknownWriterIdException.code()),
                error_message: Some("unknown writer".to_string()),
                ..Default::default()
            },
        ],
    };

    sender
        .handle_write_response(1, &mut records_by_bucket, response)
        .await;
    reject_task.abort();

    assert!(!idempotence.has_writer_id());
    for handle in [handle0, handle1] {
        let result = handle
            .wait()
            .now_or_never()
            .expect("bucket must fail instead of retrying with stale writer id")?;
        assert!(matches!(
            result,
            Err(broadcast::Error::WriteFailed { code, .. })
                if code == FlussError::UnknownWriterIdException.code()
        ));
    }
    assert!(!sender.accumulator.has_undrained());
    Ok(())
}

#[test]
fn classify_rpc_error_maps_api_version_transport_and_local_errors() {
    assert!(matches!(
        Sender::classify_rpc_error(
            &Error::FlussAPIError {
                api_error: ApiError {
                    code: 89,
                    message: "invalid mutation".to_string(),
                },
            },
            "fallback",
        ),
        Some(ApiError { code: 89, message }) if message == "invalid mutation"
    ));
    assert!(matches!(
        Sender::classify_rpc_error(
            &Error::UnsupportedVersion {
                message: "v1 unsupported".to_string(),
            },
            "fallback",
        ),
        Some(ApiError { code, message })
            if code == FlussError::UnsupportedVersion.code() && message == "v1 unsupported"
    ));
    assert!(matches!(
        Sender::classify_rpc_error(
            &Error::RpcError {
                message: "broken pipe".to_string(),
                source: crate::rpc::RpcError::ConnectionError("broken pipe".to_string()),
            },
            "Failed to send",
        ),
        Some(ApiError { code, message })
            if code == FlussError::NetworkException.code() && message.starts_with("Failed to send: ")
    ));
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    drop(tx);
    let recv_err = rx.now_or_never().unwrap().unwrap_err();
    assert!(matches!(
        Sender::classify_rpc_error(
            &Error::UnexpectedError {
                message: "Receive error: response channel closed".to_string(),
                source: Some(Box::new(recv_err)),
            },
            "Failed to receive",
        ),
        Some(ApiError { code, .. }) if code == FlussError::NetworkException.code()
    ));
    assert!(
        Sender::classify_rpc_error(
            &Error::IllegalArgument {
                message: "invalid TLS server name".to_string(),
            },
            "Failed to connect",
        )
        .is_none()
    );
}

#[tokio::test]
async fn response_protocol_error_fails_without_reusing_the_sequence() -> Result<()> {
    let (sender, cluster, table) = ordered_write_stack(0, 0, 1);
    let (batch, handle) = build_ready_batch(
        &sender.accumulator,
        cluster,
        Arc::new(table.table_path.clone()),
    )?;
    let bucket = batch.table_bucket.clone();
    let error = Error::from(crate::rpc::RpcError::TooMuchData {
        message_size: 12,
        read: 10,
        api_key: ApiKey::ProduceLog,
        api_version: ApiKey::ProduceLog.supported_versions().unwrap().min(),
    });
    assert!(Sender::classify_rpc_error(&error, "receive").is_none());

    sender
        .handle_rpc_error(vec![batch], &error, "receive", true)
        .await;
    assert!(!sender.accumulator.has_undrained());
    let result = handle.wait().now_or_never().expect("terminal error")?;
    assert!(matches!(result, Err(broadcast::Error::Client { .. })));
    assert_eq!(
        sender
            .idempotence_manager
            .next_sequence_and_increment(&bucket),
        1
    );
    Ok(())
}
