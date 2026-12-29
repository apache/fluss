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
use crate::metadata::{JsonSerde, PhysicalTablePath, TableInfo, TableOrPartition, TablePath};
use crate::proto::InitWriterResponse;
use crate::record::{ReadContext, to_arrow_schema};
use crate::row::DataGetters;
use crate::test_utils::{pb_bucket, pb_metadata_response, pb_table_metadata};

#[derive(Clone, Copy)]
enum RecoveryFailureMode {
    StalledInFlight,
    InitWriterTimeout,
    InitWriterDenied,
}

fn handle_request_error_and_publish(
    sender: &Sender,
    batch: ReadyWriteBatch,
    error: FlussError,
    message: &str,
) {
    let mut outcomes = WriteErrorOutcomes::default();
    sender.handle_write_batch_error(
        batch,
        ApiError::from_code(error.code(), Some(message.to_string())),
        FailedAttempt::request_error(error),
        &mut outcomes,
    );
    sender.publish_deferred_retries(outcomes);
}

fn recovery_sender(
    cluster: Arc<Cluster>,
    retries: i32,
    timeout_ms: i32,
    recover_enabled: bool,
) -> (Arc<Sender>, Arc<RecordAccumulator>, Arc<IdempotenceManager>) {
    recovery_sender_with_batch_timeout(cluster, retries, timeout_ms, 0, recover_enabled)
}

fn recovery_sender_with_batch_timeout(
    cluster: Arc<Cluster>,
    retries: i32,
    timeout_ms: i32,
    batch_timeout_ms: i64,
    recover_enabled: bool,
) -> (Arc<Sender>, Arc<RecordAccumulator>, Arc<IdempotenceManager>) {
    let manager = Arc::new(IdempotenceManager::new(true, 5, recover_enabled));
    let accumulator = Arc::new(RecordAccumulator::new(
        Config {
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence: recover_enabled,
            writer_batch_timeout_ms: batch_timeout_ms,
            writer_retries: retries,
            writer_retry_backoff_ms: 0,
            writer_retry_max_backoff_ms: 0,
            ..Config::default()
        },
        Arc::clone(&manager),
    ));
    let sender = Arc::new(Sender::new(
        Arc::new(Metadata::new_for_test(cluster)),
        Arc::clone(&accumulator),
        1024 * 1024,
        timeout_ms,
        -1,
        retries,
        0,
        0,
        Arc::clone(&manager),
        Arc::new(WriterMetrics::new()),
    ));
    (sender, accumulator, manager)
}

fn append_log_row(
    sender: &Sender,
    cluster: &Cluster,
    table: &Arc<TableInfo>,
    bucket: BucketId,
    id: i32,
) -> ResultHandle {
    let path = Arc::new(PhysicalTablePath::of(Arc::new(table.table_path.clone())));
    let row = GenericRow {
        values: vec![Datum::Int32(id)],
    };
    let handle = sender
        .accumulator
        .append(
            &WriteRecord::for_append(Arc::clone(table), path, 1, &row),
            bucket,
            cluster,
            false,
        )
        .expect("append log")
        .result_handle
        .expect("result handle");
    sender.accumulator.wakeup_sender();
    handle
}

fn append_kv_row(
    sender: &Sender,
    cluster: &Cluster,
    table: &Arc<TableInfo>,
    bucket: BucketId,
    key: &'static [u8],
    value: &'static [u8],
) -> ResultHandle {
    let path = Arc::new(PhysicalTablePath::of(Arc::new(table.table_path.clone())));
    let handle = sender
        .accumulator
        .append(
            &WriteRecord::for_upsert(
                Arc::clone(table),
                path,
                1,
                Bytes::from_static(key),
                None,
                WriteFormat::CompactedKv,
                None,
                Some(RowBytes::Owned(Bytes::from_static(value))),
            ),
            bucket,
            cluster,
            false,
        )
        .expect("append kv")
        .result_handle
        .expect("result handle");
    sender.accumulator.wakeup_sender();
    handle
}

async fn await_write(handle: ResultHandle) -> Result<()> {
    WriteResultFuture::new(handle).await
}

fn drain_one_from_acc(sender: &Sender, cluster: &Arc<Cluster>) -> ReadyWriteBatch {
    let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
    sender
        .accumulator
        .drain(Arc::clone(cluster), &nodes, 1024 * 1024)
        .unwrap()
        .remove(&1)
        .unwrap()
        .pop()
        .unwrap()
}

fn drain_one_batch(
    sender: &Sender,
    cluster: &Arc<Cluster>,
    table: &Arc<TableInfo>,
    bucket: BucketId,
    id: i32,
) -> (ReadyWriteBatch, ResultHandle) {
    let handle = append_log_row(sender, cluster, table, bucket, id);
    let batch = drain_one_from_acc(sender, cluster);
    let mut inflight = HashMap::from([(1, vec![batch])]);
    sender.add_to_inflight_batches(&inflight);
    (inflight.remove(&1).unwrap().pop().unwrap(), handle)
}

async fn read_produce(stream: &mut TcpStream) -> (i32, BucketId, LogRecordBatch) {
    let (api, id, body) = read_write_request(stream).await;
    assert_eq!(api, i16::from(ApiKey::ProduceLog));
    let req = crate::proto::ProduceLogRequest::decode(&body[..]).unwrap();
    assert_eq!(req.buckets_req.len(), 1);
    let batch = LogRecordBatch::new(req.buckets_req[0].records.clone());
    batch.ensure_valid().expect("valid log batch");
    (id, req.buckets_req[0].bucket_id, batch)
}

async fn read_kv(stream: &mut TcpStream) -> (i32, BucketId, i64, i32) {
    let (api, id, body) = read_write_request(stream).await;
    assert_eq!(api, i16::from(ApiKey::PutKv));
    let req = crate::proto::PutKvRequest::decode(&body[..]).unwrap();
    assert_eq!(req.buckets_req.len(), 1);
    let batch = KvRecordBatch::new(Bytes::copy_from_slice(&req.buckets_req[0].records), 0);
    (
        id,
        req.buckets_req[0].bucket_id,
        batch.writer_id().unwrap(),
        batch.batch_sequence().unwrap(),
    )
}

type LocalSetup = (
    Arc<Cluster>,
    Arc<TableInfo>,
    Arc<Sender>,
    Arc<RecordAccumulator>,
    Arc<IdempotenceManager>,
);

fn local_setup(buckets: i32, retries: i32, recover_enabled: bool) -> LocalSetup {
    let path = TablePath::new("db", "tbl");
    let cluster = build_cluster_arc(&path, 1, buckets);
    let table = Arc::new(build_table_info(path, 1, buckets));
    let (sender, acc, manager) =
        recovery_sender(Arc::clone(&cluster), retries, 1_000, recover_enabled);
    manager.set_writer_id(100);
    (cluster, table, sender, acc, manager)
}

async fn assert_api_err(handle: ResultHandle, expected: FlussError) {
    assert_eq!(
        await_write(handle).await.unwrap_err().api_error(),
        Some(expected)
    );
}

fn bucket_error_fields(error: FlussError, msg: Option<&str>) -> (Option<i32>, Option<String>) {
    (error != FlussError::None)
        .then(|| (error.code(), msg.unwrap_or(error.message()).to_string()))
        .unzip()
}

fn produce_bucket_resp(
    bucket: BucketId,
    error: FlussError,
    msg: Option<&str>,
) -> PbProduceLogRespForBucket {
    let (error_code, error_message) = bucket_error_fields(error, msg);
    PbProduceLogRespForBucket {
        bucket_id: bucket,
        error_code,
        error_message,
        ..Default::default()
    }
}

async fn ack_one_batch(
    sender: &Sender,
    cluster: &Arc<Cluster>,
    table: &Arc<TableInfo>,
    bucket: BucketId,
    id: i32,
) {
    let (batch, handle) = drain_one_batch(sender, cluster, table, bucket, id);
    sender.complete_batch(batch);
    await_write(handle).await.unwrap();
}

async fn respond_produce_bucket(
    stream: &mut TcpStream,
    id: i32,
    bucket: BucketId,
    error: FlussError,
) {
    write_controlled_response(
        stream,
        id,
        ProduceLogResponse {
            buckets_resp: vec![produce_bucket_resp(bucket, error, None)],
        },
    )
    .await;
}

async fn respond_kv_bucket(stream: &mut TcpStream, id: i32, bucket: BucketId, error: FlussError) {
    let (error_code, error_message) = bucket_error_fields(error, None);
    write_controlled_response(
        stream,
        id,
        PutKvResponse {
            buckets_resp: vec![PbPutKvRespForBucket {
                bucket_id: bucket,
                error_code,
                error_message,
                ..Default::default()
            }],
        },
    )
    .await;
}

async fn respond_init_writer(stream: &mut TcpStream, id: i32, writer_id: i64) {
    write_controlled_response(stream, id, InitWriterResponse { writer_id }).await;
}

async fn init_and_ack_first_log(
    listener: &TcpListener,
    sender: &Sender,
    cluster: &Cluster,
    table: &Arc<TableInfo>,
    row_id: i32,
    writer_id: i64,
) -> TcpStream {
    let handle = append_log_row(sender, cluster, table, 0, row_id);
    let (mut stream, _) = listener.accept().await.unwrap();
    let (init_id, _) = read_init_writer(&mut stream).await;
    respond_init_writer(&mut stream, init_id, writer_id).await;
    let (id, bucket, batch) = read_produce(&mut stream).await;
    assert_eq!(
        (bucket, batch.writer_id(), batch.batch_sequence()),
        (0, writer_id, 0)
    );
    respond_produce_bucket(&mut stream, id, 0, FlussError::None).await;
    await_write(handle).await.unwrap();
    stream
}

fn decode_row_ids(table: &TableInfo, batch: &LogRecordBatch) -> Vec<i32> {
    let row_type = Arc::new(table.get_row_type().clone());
    let context = ReadContext::new(to_arrow_schema(&row_type).unwrap(), row_type, false);
    batch
        .records(&context)
        .unwrap()
        .map(|record| record.row().get_int(0).unwrap())
        .collect()
}

async fn read_non_metadata_request(stream: &mut TcpStream) -> (i16, i32, Vec<u8>) {
    loop {
        let (api, id, body) = read_write_request(stream).await;
        if api != i16::from(ApiKey::MetaData) {
            return (api, id, body);
        }
    }
}

async fn assert_log_recovery(
    stream: &mut TcpStream,
    sender: &Sender,
    cluster: &Cluster,
    table: &Arc<TableInfo>,
    manager: &IdempotenceManager,
    row_id: i32,
    new_writer_id: i64,
) {
    let handle = append_log_row(sender, cluster, table, 0, row_id);
    let (api, id, body) = read_non_metadata_request(stream).await;
    assert_eq!(api, i16::from(ApiKey::ProduceLog));
    let req = crate::proto::ProduceLogRequest::decode(&body[..]).unwrap();
    assert_eq!(req.table_id, table.table_id);
    respond_produce_bucket(stream, id, 0, FlussError::OutOfOrderSequenceException).await;

    let (init_api, init_id, _) = read_non_metadata_request(stream).await;
    assert_eq!(init_api, i16::from(ApiKey::InitWriter));
    respond_init_writer(stream, init_id, new_writer_id).await;

    let (replay_api, replay_id, replay_body) = read_non_metadata_request(stream).await;
    assert_eq!(replay_api, i16::from(ApiKey::ProduceLog));
    let replay_req = crate::proto::ProduceLogRequest::decode(&replay_body[..]).unwrap();
    let replay_batch = LogRecordBatch::new(replay_req.buckets_req[0].records.clone());
    replay_batch.ensure_valid().expect("valid log batch");
    assert_eq!(
        (replay_batch.writer_id(), replay_batch.batch_sequence()),
        (new_writer_id, 0)
    );
    respond_produce_bucket(stream, replay_id, 0, FlussError::None).await;
    await_write(handle).await.unwrap();
    assert_eq!(manager.writer_id(), new_writer_id);
}

fn assert_writer_closed(err: Error, needle: &str) {
    assert!(matches!(err, Error::WriterClosed { .. }), "{err:?}");
    assert!(!err.is_retriable());
    assert!(err.to_string().contains(needle), "{err}");
}

#[tokio::test]
async fn out_of_order_covering_ack_predecessor_and_concurrent_reset() {
    for recover_enabled in [false, true] {
        let (cluster, table, sender, acc, _) = local_setup(1, 5, recover_enabled);
        let (first_batch, first_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
        let (second_batch, second_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
        sender.complete_batch(second_batch);
        await_write(second_handle).await.unwrap();
        handle_batch_error_and_publish(
            &sender,
            first_batch,
            FlussError::OutOfOrderSequenceException,
            "expired",
        );
        if recover_enabled {
            assert_api_err(first_handle, FlussError::OutOfOrderSequenceException).await;
            assert!(acc.has_fatal_error());
        } else {
            await_write(first_handle).await.unwrap();
            assert!(!acc.has_fatal_error());
        }
        assert_batches_released(&sender);
    }

    let (cluster, table, sender, acc, manager) = local_setup(1, 5, true);
    let (first_batch, first_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    let (second_batch, second_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    handle_batch_error_and_publish(
        &sender,
        second_batch,
        FlussError::OutOfOrderSequenceException,
        "reordered",
    );
    assert!(!manager.is_recovering_writer_id());
    assert!(!acc.has_fatal_error());
    sender.complete_batch(first_batch);
    await_write(first_handle).await.unwrap();
    let retry_batch = drain_one_from_acc(&sender, &cluster);
    assert_eq!(
        (
            retry_batch.write_batch.writer_id(),
            retry_batch.write_batch.batch_sequence()
        ),
        (100, 1)
    );
    sender.complete_batch(retry_batch);
    await_write(second_handle).await.unwrap();
    assert_eq!(manager.writer_id(), 100);

    let (cluster, table, sender, acc, manager) = local_setup(3, 5, true);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;
    let (sibling_batch, sibling_handle) = drain_one_batch(&sender, &cluster, &table, 2, 2);
    let (mut expired_batch, expired_handle) = drain_one_batch(&sender, &cluster, &table, 0, 3);
    expired_batch.write_batch.set_last_acked_sequence_at_send(0);
    handle_batch_error_and_publish(
        &sender,
        expired_batch,
        FlussError::OutOfOrderSequenceException,
        "first cold bucket",
    );
    handle_batch_error_and_publish(
        &sender,
        sibling_batch,
        FlussError::UnknownWriterIdException,
        "unknown writer id",
    );
    assert_api_err(sibling_handle, FlussError::UnknownWriterIdException).await;
    assert!(!acc.has_fatal_error());
    let cause = manager.check_can_recover_writer_id().unwrap_err();
    assert_eq!(cause.error, FlussError::OutOfOrderSequenceException);
    assert_eq!(cause.message, "first cold bucket");
    let fatal = broadcast::Error::WriteFailed {
        code: cause.error.code(),
        message: cause.message,
    };
    assert!(sender.record_recovery_fatal_error(fatal.clone()));
    sender.abort_batches_on_fatal(&fatal);
    assert_api_err(expired_handle, FlussError::OutOfOrderSequenceException).await;
}

#[tokio::test]
async fn uncertain_attempt_and_acknowledged_retry_block_recovery() {
    let (cluster, table, sender, acc, manager) = local_setup(1, 5, true);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;

    let (second_batch, second_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    handle_batch_error_and_publish(
        &sender,
        second_batch,
        FlussError::NotLeaderOrFollower,
        "not leader",
    );
    let mut retry_batch = drain_one_from_acc(&sender, &cluster);
    retry_batch.write_batch.set_last_acked_sequence_at_send(0);
    handle_batch_error_and_publish(
        &sender,
        retry_batch,
        FlussError::OutOfOrderSequenceException,
        "expired after uncertain attempt",
    );
    assert_api_err(second_handle, FlussError::OutOfOrderSequenceException).await;
    assert!(acc.has_fatal_error());
    assert!(!manager.is_recovering_writer_id());

    let (cluster, table, sender, acc, manager) = local_setup(1, 5, true);
    let (timed_out_batch, timed_out_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    handle_request_error_and_publish(
        &sender,
        timed_out_batch,
        FlussError::RequestTimeOut,
        "timeout",
    );
    let retry_batch = drain_one_from_acc(&sender, &cluster);
    sender.complete_batch(retry_batch);
    await_write(timed_out_handle).await.unwrap();

    let (mut next_batch, next_handle) = drain_one_batch(&sender, &cluster, &table, 0, 3);
    next_batch.write_batch.set_last_acked_sequence_at_send(0);
    handle_batch_error_and_publish(
        &sender,
        next_batch,
        FlussError::OutOfOrderSequenceException,
        "rejected after earlier timeout",
    );
    assert_api_err(next_handle, FlussError::OutOfOrderSequenceException).await;
    assert!(acc.has_fatal_error());
    assert!(!manager.is_recovering_writer_id());
}

#[tokio::test]
async fn request_level_out_of_order_and_server_invalid_bucket_routing_stop_writer() {
    let (cluster, table, sender, acc, manager) = local_setup(1, 5, true);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;
    let (mut second_batch, second_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    second_batch.write_batch.set_last_acked_sequence_at_send(0);
    handle_request_error_and_publish(
        &sender,
        second_batch,
        FlussError::OutOfOrderSequenceException,
        "request-level oos",
    );
    assert_api_err(second_handle, FlussError::OutOfOrderSequenceException).await;
    assert!(acc.has_fatal_error());
    assert!(!manager.is_recovering_writer_id());

    let (cluster, table, sender, acc, _) = local_setup(1, 5, true);
    let (first_batch, first_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    handle_batch_error_and_publish(
        &sender,
        first_batch,
        FlussError::InvalidBucketRouting,
        "stale count",
    );
    assert_api_err(first_handle, FlussError::InvalidBucketRouting).await;
    assert!(acc.has_fatal_error());
}

#[tokio::test]
async fn cold_recovery_and_tail_sequence_reclamation() {
    let (cluster, table, sender, acc, manager) = local_setup(1, 1, true);
    let (rejected_batch, rejected_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    rejected_batch.write_batch.re_enqueued();
    handle_request_error_and_publish(
        &sender,
        rejected_batch,
        FlussError::DiskWriteLocked,
        "disk locked",
    );
    assert_api_err(rejected_handle, FlussError::DiskWriteLocked).await;
    assert!(!acc.has_fatal_error());
    let (reused_batch, reused_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    assert_eq!(reused_batch.write_batch.batch_sequence(), 0);
    sender.complete_batch(reused_batch);
    await_write(reused_handle).await.unwrap();

    let (mut next_batch, _) = drain_one_batch(&sender, &cluster, &table, 0, 3);
    next_batch.write_batch.set_last_acked_sequence_at_send(0);
    handle_batch_error_and_publish(
        &sender,
        next_batch,
        FlussError::OutOfOrderSequenceException,
        "expired",
    );
    assert!(manager.is_recovering_writer_id());
    assert!(manager.check_can_recover_writer_id().is_ok());

    for send_successor in [false, true] {
        let (cluster, table, sender, acc, manager) = local_setup(1, 1, true);
        let (first_batch, first_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
        let successor = if send_successor {
            Some(drain_one_batch(&sender, &cluster, &table, 0, 2))
        } else {
            manager.record_uncertain_attempt(
                &first_batch.table_bucket,
                &first_batch.write_batch,
                true,
                FlussError::RequestTimeOut,
            );
            None
        };
        first_batch.write_batch.re_enqueued();
        handle_request_error_and_publish(
            &sender,
            first_batch,
            FlussError::DiskWriteLocked,
            "disk locked",
        );
        assert_api_err(first_handle, FlussError::DiskWriteLocked).await;
        assert!(acc.has_fatal_error());
        if let Some((succ_batch, succ_handle)) = successor {
            sender.fail_with_fatal(succ_batch, acc.fatal_error().unwrap());
            assert_writer_closed(
                await_write(succ_handle).await.unwrap_err(),
                "delivery outcome is unknown",
            );
        }
    }
}

#[tokio::test]
async fn disabled_recovery_preserves_pre_append_reclaim_and_uncertain_protection() {
    let (cluster, table, sender, _, _) = local_setup(1, 3, false);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;

    let (denied_batch, denied_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    assert_eq!(denied_batch.write_batch.batch_sequence(), 1);
    handle_request_error_and_publish(
        &sender,
        denied_batch,
        FlussError::AuthorizationException,
        "denied",
    );
    assert_api_err(denied_handle, FlussError::AuthorizationException).await;
    let (reclaimed_batch, _) = drain_one_batch(&sender, &cluster, &table, 0, 3);
    assert_eq!(reclaimed_batch.write_batch.batch_sequence(), 1);

    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = TablePath::new("db", "tbl");
        let cluster = build_cluster_arc_with_port(&path, 1, 1, listener_port(&listener));
        let table = Arc::new(build_table_info(path, 1, 1));
        let (sender, _, manager) = recovery_sender(Arc::clone(&cluster), 3, 1_000, false);
        manager.set_writer_id(100);
        let (tx, task) = run_sender(&sender);
        let first = append_log_row(&sender, &cluster, &table, 0, 11);
        let (mut stream, _) = listener.accept().await.unwrap();
        let (id, _, batch) = read_produce(&mut stream).await;
        assert_eq!(decode_row_ids(&table, &batch), vec![11]);
        assert_eq!((batch.writer_id(), batch.batch_sequence()), (100, 0));
        write_error_response(
            &mut stream,
            id,
            FlussError::UnknownServerError.code(),
            "lost ACK",
        )
        .await;
        assert_api_err(first, FlussError::UnknownServerError).await;

        let second = append_log_row(&sender, &cluster, &table, 0, 22);
        let (id, _, batch) = read_produce(&mut stream).await;
        assert_eq!(decode_row_ids(&table, &batch), vec![22]);
        assert_eq!((batch.writer_id(), batch.batch_sequence()), (100, 1));
        respond_produce_bucket(&mut stream, id, 0, FlussError::None).await;
        await_write(second).await.unwrap();
        finish_sender(&sender, tx, task).await;
    })
    .await;
}

#[tokio::test]
async fn non_retriable_bucket_error_adjusts_same_bucket_and_successor_sequences() {
    let (cluster, table, sender, acc, manager) = local_setup(2, 3, true);
    let (too_large, too_large_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    let (mut successor, successor_handle) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    let (other_bucket, other_handle) = drain_one_batch(&sender, &cluster, &table, 1, 3);
    assert_eq!(successor.write_batch.batch_sequence(), 1);
    handle_batch_error_and_publish(
        &sender,
        too_large,
        FlussError::RecordTooLargeException,
        "too large",
    );
    assert_api_err(too_large_handle, FlussError::RecordTooLargeException).await;
    assert!(!acc.has_fatal_error());
    sender.complete_batch(other_bucket);
    await_write(other_handle).await.unwrap();
    manager.prepare_batch_for_send(&successor.table_bucket, &mut successor.write_batch);
    assert_eq!(successor.write_batch.batch_sequence(), 0);
    sender.complete_batch(successor);
    await_write(successor_handle).await.unwrap();
    let (next_on_b0, next_on_b0_handle) = drain_one_batch(&sender, &cluster, &table, 0, 4);
    assert_eq!(next_on_b0.write_batch.batch_sequence(), 1);
    sender.complete_batch(next_on_b0);
    await_write(next_on_b0_handle).await.unwrap();

    let (cluster, table, sender, acc, _) = local_setup(2, 3, true);
    let (unknown_batch, unknown_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    handle_batch_error_and_publish(
        &sender,
        unknown_batch,
        FlussError::UnknownServerError,
        "unknown",
    );
    assert_api_err(unknown_handle, FlussError::UnknownServerError).await;
    assert!(!acc.has_fatal_error());
    let (after_unknown, _) = drain_one_batch(&sender, &cluster, &table, 0, 2);
    assert_eq!(after_unknown.write_batch.batch_sequence(), 1);

    let (cluster, table, sender, acc, manager) = local_setup(2, 3, true);
    let (uncertain_batch, uncertain_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    manager.record_uncertain_attempt(
        &uncertain_batch.table_bucket,
        &uncertain_batch.write_batch,
        false,
        FlussError::NotLeaderOrFollower,
    );
    handle_batch_error_and_publish(
        &sender,
        uncertain_batch,
        FlussError::RecordTooLargeException,
        "too large",
    );
    assert_api_err(uncertain_handle, FlussError::RecordTooLargeException).await;
    assert!(acc.has_fatal_error());
    assert_eq!(
        manager.next_sequence_and_increment(&TableBucket::new(1, 0)),
        1
    );

    let (cluster, table, sender, acc, manager) = local_setup(2, 5, true);
    let kv_handle = append_kv_row(&sender, &cluster, &table, 0, b"k", b"v1");
    let kv_batch = drain_one_from_acc(&sender, &cluster);
    manager.record_uncertain_attempt(
        &kv_batch.table_bucket,
        &kv_batch.write_batch,
        false,
        FlussError::RequestTimeOut,
    );
    sender.handle_batches_with_local_error(vec![kv_batch], "local build error".into(), false);
    assert!(await_write(kv_handle).await.is_err());
    assert!(acc.has_fatal_error());
    assert_eq!(
        manager.next_sequence_and_increment(&TableBucket::new(1, 0)),
        1
    );
    assert_batches_released(&sender);
}

#[tokio::test]
async fn fatal_error_preserves_ack_and_closes_aborted_siblings_with_writer_closed() {
    let (cluster, table, sender, acc, manager) = local_setup(5, 5, true);

    let (fatal_batch, fatal_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    let (acked_batch, acked_handle) = drain_one_batch(&sender, &cluster, &table, 1, 2);
    let (dup_batch, dup_handle) = drain_one_batch(&sender, &cluster, &table, 2, 3);
    let (_in_flight_batch, in_flight_handle) = drain_one_batch(&sender, &cluster, &table, 3, 4);
    let unsent_handle = append_log_row(&sender, &cluster, &table, 4, 5);
    manager.record_uncertain_attempt(
        &fatal_batch.table_bucket,
        &fatal_batch.write_batch,
        false,
        FlussError::NotLeaderOrFollower,
    );

    let mut by_bucket = HashMap::from([
        (fatal_batch.table_bucket.clone(), fatal_batch),
        (acked_batch.table_bucket.clone(), acked_batch),
        (dup_batch.table_bucket.clone(), dup_batch),
    ]);
    sender
        .handle_write_response(
            1,
            &mut by_bucket,
            ProduceLogResponse {
                buckets_resp: vec![
                    produce_bucket_resp(
                        0,
                        FlussError::OutOfOrderSequenceException,
                        Some("expired"),
                    ),
                    produce_bucket_resp(1, FlussError::None, None),
                    produce_bucket_resp(
                        2,
                        FlussError::DuplicateSequenceException,
                        Some("duplicate"),
                    ),
                ],
            },
        )
        .await;

    assert_api_err(fatal_handle, FlussError::OutOfOrderSequenceException).await;
    await_write(acked_handle).await.unwrap();
    await_write(dup_handle).await.unwrap();
    assert!(acc.has_fatal_error());

    sender.abort_batches_on_fatal(&acc.fatal_error().unwrap());
    assert_writer_closed(
        await_write(in_flight_handle).await.unwrap_err(),
        "delivery outcome is unknown",
    );
    assert_writer_closed(
        await_write(unsent_handle).await.unwrap_err(),
        "batch was not sent",
    );
}

#[tokio::test]
async fn recovery_preserves_retry_backoff_of_other_buckets() {
    let path = TablePath::new("db", "tbl");
    let cluster = build_cluster_arc(&path, 1, 2);
    let table = Arc::new(build_table_info(path, 1, 2));
    let (sender, acc, manager) =
        recovery_sender_with_batch_timeout(Arc::clone(&cluster), 5, 1_000, 100, true);
    manager.set_writer_id(100);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;

    let (backed_off_batch, _backed_off_handle) = drain_one_batch(&sender, &cluster, &table, 1, 2);
    sender.re_enqueue_batch_with_backoff(backed_off_batch, 5_000);
    let before = acc.ready(&cluster).unwrap();
    assert!(before.ready_nodes.is_empty());
    assert!(before.next_ready_check_delay_ms > 0);

    let (mut expired_batch, _expired_handle) = drain_one_batch(&sender, &cluster, &table, 0, 3);
    expired_batch.write_batch.set_last_acked_sequence_at_send(0);
    handle_batch_error_and_publish(
        &sender,
        expired_batch,
        FlussError::OutOfOrderSequenceException,
        "expired",
    );
    manager.complete_writer_id_recovery(101).unwrap();
    let after = acc.ready(&cluster).unwrap();
    assert!(!after.ready_nodes.is_empty());
    let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
    let drained = acc
        .drain(Arc::clone(&cluster), &nodes, 1024 * 1024)
        .unwrap();
    let bucket_ids: Vec<i32> = drained
        .get(&1)
        .unwrap()
        .iter()
        .map(|b| b.table_bucket.bucket_id())
        .collect();
    assert_eq!(bucket_ids, vec![0]);
    let remaining = acc.ready(&cluster).unwrap();
    assert!(remaining.ready_nodes.is_empty());
    assert!(remaining.next_ready_check_delay_ms > 0);
}

#[tokio::test]
async fn table_abort_blocks_writer_id_recovery() {
    for via_unknown_table_rpc in [false, true] {
        bounded(async move {
            let (coord_task, get_table_requests, port) = if via_unknown_table_rpc {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener_port(&listener);
                let (task, reqs) = spawn_get_table_server(listener, GetTableReply::Exists(3));
                (Some(task), Some(reqs), port)
            } else {
                (None, None, 9092)
            };

            let table_a = TablePath::new("db", "tbl_a");
            let table_b = TablePath::new("db", "tbl_b");
            let info_a = Arc::new(build_table_info(table_a.clone(), 1, 1));
            let info_b = Arc::new(build_table_info(table_b.clone(), 2, 1));
            let cluster_v1 = Arc::new(build_cluster_with_tables(
                &[(&table_a, 1, 1), (&table_b, 2, 1)],
                port,
            ));
            let (sender, acc, manager) = recovery_sender(Arc::clone(&cluster_v1), 3, 1_000, true);
            manager.set_writer_id(100);
            ack_one_batch(&sender, &cluster_v1, &info_b, 0, 1).await;

            let (table_a_batch, table_a_handle) =
                drain_one_batch(&sender, &cluster_v1, &info_a, 0, 2);
            let cluster_next = if via_unknown_table_rpc {
                let mut by_bucket =
                    HashMap::from([(table_a_batch.table_bucket.clone(), table_a_batch)]);
                sender
                    .handle_write_response(
                        1,
                        &mut by_bucket,
                        ProduceLogResponse {
                            buckets_resp: vec![produce_bucket_resp(
                                0,
                                FlussError::UnknownTableOrBucketException,
                                Some("recreated"),
                            )],
                        },
                    )
                    .await;
                cluster_v1
            } else {
                handle_batch_error_and_publish(
                    &sender,
                    table_a_batch,
                    FlussError::NotLeaderOrFollower,
                    "not leader",
                );
                let cluster_v2 = Arc::new(build_cluster_with_tables(
                    &[(&table_a, 3, 1), (&table_b, 2, 1)],
                    port,
                ));
                let nodes = HashSet::from([cluster_v2.get_tablet_server(1).unwrap().clone()]);
                assert!(
                    acc.drain(Arc::clone(&cluster_v2), &nodes, 1024 * 1024)
                        .unwrap()
                        .is_empty()
                );
                cluster_v2
            };
            assert_api_err(table_a_handle, FlussError::TableNotExist).await;
            assert!(!acc.has_fatal_error());

            let (mut table_b_next, table_b_next_handle) =
                drain_one_batch(&sender, &cluster_next, &info_b, 0, 3);
            table_b_next.write_batch.set_last_acked_sequence_at_send(0);
            handle_batch_error_and_publish(
                &sender,
                table_b_next,
                FlussError::OutOfOrderSequenceException,
                "expired",
            );
            assert_api_err(table_b_next_handle, FlussError::OutOfOrderSequenceException).await;
            assert!(acc.has_fatal_error());
            assert!(!manager.is_recovering_writer_id());
            if let Some(reqs) = get_table_requests {
                assert!(reqs.load(Ordering::SeqCst) >= 1);
            }
            if let Some(task) = coord_task {
                task.abort();
            }
        })
        .await;
    }
}

#[tokio::test]
async fn recover_log_writer_with_another_bucket_in_flight() {
    for lose_other_response in [false, true] {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let path = TablePath::new("db", "tbl");
            let cluster = build_cluster_arc_with_port(&path, 1, 2, listener_port(&listener));
            let table = Arc::new(build_table_info(path, 1, 2));
            let (sender, acc, manager) = recovery_sender(Arc::clone(&cluster), 5, 5_000, true);
            let (tx, task) = run_sender(&sender);

            let mut stream =
                init_and_ack_first_log(&listener, &sender, &cluster, &table, 10, 100).await;

            let other_handle = append_log_row(&sender, &cluster, &table, 1, 20);
            let (other_id, other_bucket, _) = read_produce(&mut stream).await;
            assert_eq!(other_bucket, 1);

            let first_expired_handle = append_log_row(&sender, &cluster, &table, 0, 30);
            let (first_expired_id, _, first_expired_batch) = read_produce(&mut stream).await;
            assert_eq!(first_expired_batch.batch_sequence(), 1);

            let second_expired_handle = append_log_row(&sender, &cluster, &table, 0, 31);
            let (second_expired_id, _, second_expired_batch) = read_produce(&mut stream).await;
            assert_eq!(second_expired_batch.batch_sequence(), 2);

            for id in [second_expired_id, first_expired_id] {
                respond_produce_bucket(&mut stream, id, 0, FlussError::OutOfOrderSequenceException)
                    .await;
            }
            while !manager.is_recovering_writer_id() {
                tokio::task::yield_now().await;
            }

            if lose_other_response {
                respond_init_error(&mut stream, other_id, FlussError::RequestTimeOut).await;
                for handle in [first_expired_handle, second_expired_handle] {
                    assert_api_err(handle, FlussError::OutOfOrderSequenceException).await;
                }
                assert_writer_closed(
                    await_write(other_handle).await.unwrap_err(),
                    "delivery outcome is unknown",
                );
                assert!(acc.has_fatal_error());
                assert_eq!(manager.writer_id(), 100);
            } else {
                respond_produce_bucket(&mut stream, other_id, 1, FlussError::None).await;
                await_write(other_handle).await.unwrap();

                let (rec_init_id, _) = read_init_writer(&mut stream).await;
                respond_init_writer(&mut stream, rec_init_id, 101).await;

                for (expected_seq, expected_row) in [(0, 30), (1, 31)] {
                    let (r_id, r_bucket, r_batch) = read_produce(&mut stream).await;
                    assert_eq!(
                        (r_bucket, r_batch.writer_id(), r_batch.batch_sequence()),
                        (0, 101, expected_seq)
                    );
                    assert_eq!(decode_row_ids(&table, &r_batch), vec![expected_row]);
                    respond_produce_bucket(&mut stream, r_id, 0, FlussError::None).await;
                }
                await_write(first_expired_handle).await.unwrap();
                await_write(second_expired_handle).await.unwrap();
                assert_eq!(manager.writer_id(), 101);

                let after_handle = append_log_row(&sender, &cluster, &table, 0, 40);
                let (r3_id, _, r3_batch) = read_produce(&mut stream).await;
                assert_eq!((r3_batch.writer_id(), r3_batch.batch_sequence()), (101, 2));
                respond_produce_bucket(&mut stream, r3_id, 0, FlussError::None).await;
                await_write(after_handle).await.unwrap();
            }

            finish_sender(&sender, tx, task).await;
        })
        .await;
    }
}

#[tokio::test]
async fn recover_idle_kv_writer_on_out_of_order_sequence() {
    for recover_enabled in [false, true] {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let path = TablePath::new("db", "kv_tbl");
            let cluster = build_cluster_arc_with_port(&path, 1, 1, listener_port(&listener));
            let table = Arc::new(build_table_info(path, 1, 1));
            let (sender, _, manager) =
                recovery_sender(Arc::clone(&cluster), 5, 5_000, recover_enabled);
            let (tx, task) = run_sender(&sender);

            let first_handle = append_kv_row(&sender, &cluster, &table, 0, b"k1", b"v1");
            let (mut stream, _) = listener.accept().await.unwrap();
            let (init_id, _) = read_init_writer(&mut stream).await;
            respond_init_writer(&mut stream, init_id, 100).await;
            let (id0, _, wid0, seq0) = read_kv(&mut stream).await;
            assert_eq!((wid0, seq0), (100, 0));
            respond_kv_bucket(&mut stream, id0, 0, FlussError::None).await;
            await_write(first_handle).await.unwrap();

            let expired_handle = append_kv_row(&sender, &cluster, &table, 0, b"k2", b"v2");
            let (id1, _, wid1, seq1) = read_kv(&mut stream).await;
            assert_eq!((wid1, seq1), (100, 1));
            respond_kv_bucket(&mut stream, id1, 0, FlussError::OutOfOrderSequenceException).await;

            if !recover_enabled {
                assert_api_err(expired_handle, FlussError::OutOfOrderSequenceException).await;
                assert!(!manager.has_writer_id());
            } else {
                let (rec_id, _) = read_init_writer(&mut stream).await;
                respond_init_writer(&mut stream, rec_id, 101).await;
                let (r1_id, _, r1_wid, r1_seq) = read_kv(&mut stream).await;
                assert_eq!((r1_wid, r1_seq), (101, 0));
                respond_kv_bucket(&mut stream, r1_id, 0, FlussError::None).await;
                await_write(expired_handle).await.unwrap();

                let next_handle = append_kv_row(&sender, &cluster, &table, 0, b"k3", b"v3");
                let (r2_id, _, r2_wid, r2_seq) = read_kv(&mut stream).await;
                assert_eq!((r2_wid, r2_seq), (101, 1));
                respond_kv_bucket(&mut stream, r2_id, 0, FlussError::None).await;
                await_write(next_handle).await.unwrap();
            }

            finish_sender(&sender, tx, task).await;
        })
        .await;
    }
}

#[tokio::test]
async fn recovery_barrier_ignores_metadata_refresh_followups() {
    for pre_send_failure in [false, true] {
        bounded(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener_port(&listener);
            let table_a = TablePath::new("db", "tbl_a");
            let table_b = TablePath::new("db", "tbl_b");
            let info_a = Arc::new(build_table_info(table_a.clone(), 1, 1));
            let info_b = Arc::new(build_table_info(table_b.clone(), 2, 1));
            let cluster = if pre_send_failure {
                let live = ServerNode::new(1, "127.0.0.1".into(), port, ServerType::TabletServer);
                let missing = ServerNode::new(2, "127.0.0.1".into(), 1, ServerType::TabletServer);
                let loc = |path: &TablePath, table_id, node| {
                    let p = Arc::new(PhysicalTablePath::of(Arc::new(path.clone())));
                    (
                        Arc::clone(&p),
                        vec![BucketLocation::new(
                            TableBucket::new(table_id, 0),
                            Some(node),
                            p,
                        )],
                    )
                };
                Arc::new(Cluster::new(
                    None,
                    HashMap::from([(1, live.clone())]),
                    HashMap::from([loc(&table_a, 1, live), loc(&table_b, 2, missing)]),
                    HashMap::from([(table_a.clone(), 1), (table_b.clone(), 2)]),
                    HashMap::from([
                        (table_a, info_a.as_ref().clone()),
                        (table_b, info_b.as_ref().clone()),
                    ]),
                    HashMap::new(),
                    HashMap::from([
                        (TableOrPartition::Table(1), 1),
                        (TableOrPartition::Table(2), 1),
                    ]),
                ))
            } else {
                Arc::new(build_cluster_with_tables(
                    &[(&table_a, 1, 1), (&table_b, 2, 1)],
                    port,
                ))
            };
            let (sender, _, manager) = recovery_sender(Arc::clone(&cluster), 3, 250, true);
            let (tx, task) = run_sender(&sender);

            let mut stream =
                init_and_ack_first_log(&listener, &sender, &cluster, &info_a, 1, 100).await;

            if pre_send_failure {
                let _missing_node_handle = append_log_row(&sender, &cluster, &info_b, 0, 2);
                let (meta_api, _held_meta_id, _) = read_write_request(&mut stream).await;
                assert_eq!(meta_api, i16::from(ApiKey::MetaData));
                assert!(!sender.has_in_flight_batches());
                assert!(!sender.has_outstanding_write_responses());
            } else {
                let table_b_handle = append_log_row(&sender, &cluster, &info_b, 0, 2);
                let (id_b0, _, _) = read_produce(&mut stream).await;
                respond_produce_bucket(&mut stream, id_b0, 0, FlussError::NotLeaderOrFollower)
                    .await;

                let (meta_api_1, _held_meta_id, _) = read_write_request(&mut stream).await;
                assert_eq!(meta_api_1, i16::from(ApiKey::MetaData));
                let (meta_api_2, refresh_meta_id, _) = read_write_request(&mut stream).await;
                assert_eq!(meta_api_2, i16::from(ApiKey::MetaData));

                let mut location = pb_bucket(0);
                location.leader_id = Some(1);
                location.replica_id = vec![1];
                location.isr = vec![1];
                let mut meta_resp = pb_metadata_response(
                    vec![pb_table_metadata("tbl_b", 2, false, vec![location])],
                    vec![],
                );
                let descriptor = info_b
                    .to_table_descriptor()
                    .unwrap()
                    .serialize_json()
                    .unwrap();
                meta_resp.table_metadata[0].table_json = serde_json::to_vec(&descriptor).unwrap();
                meta_resp.tablet_servers[0].node_id = 1;
                meta_resp.tablet_servers[0].host = "127.0.0.1".into();
                meta_resp.tablet_servers[0].port = port as i32;
                write_controlled_response(&mut stream, refresh_meta_id, meta_resp).await;

                let (retry_b0_id, _, _) = read_produce(&mut stream).await;
                respond_produce_bucket(&mut stream, retry_b0_id, 0, FlussError::None).await;
                await_write(table_b_handle).await.unwrap();
            }

            assert_log_recovery(&mut stream, &sender, &cluster, &info_a, &manager, 3, 101).await;

            task.abort();
            drop(stream);
            drop(tx);
        })
        .await;
    }
}

#[tokio::test]
async fn ordinary_slow_write_does_not_timeout_or_block_recovery() {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = TablePath::new("db", "tbl");
        let cluster = build_cluster_arc_with_port(&path, 1, 1, listener_port(&listener));
        let table = Arc::new(build_table_info(path, 1, 1));
        let (sender, _, manager) = recovery_sender(Arc::clone(&cluster), 5, 100, true);
        let (tx, task) = run_sender(&sender);

        let first_handle = append_log_row(&sender, &cluster, &table, 0, 1);
        let (mut stream, _) = listener.accept().await.unwrap();
        let (init_id, _) = read_init_writer(&mut stream).await;
        respond_init_writer(&mut stream, init_id, 100).await;
        let (id0, _, batch0) = read_produce(&mut stream).await;
        assert_eq!((batch0.writer_id(), batch0.batch_sequence()), (100, 0));
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        respond_produce_bucket(&mut stream, id0, 0, FlussError::None).await;
        await_write(first_handle).await.unwrap();

        assert_log_recovery(&mut stream, &sender, &cluster, &table, &manager, 2, 101).await;

        finish_sender(&sender, tx, task).await;
    })
    .await;
}

#[tokio::test]
async fn recovery_wait_and_init_writer_are_bounded_by_request_timeout() {
    for mode in [
        RecoveryFailureMode::StalledInFlight,
        RecoveryFailureMode::InitWriterTimeout,
        RecoveryFailureMode::InitWriterDenied,
    ] {
        bounded(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let path = TablePath::new("db", "tbl");
            let cluster = build_cluster_arc_with_port(&path, 1, 2, listener_port(&listener));
            let table = Arc::new(build_table_info(path, 1, 2));
            let timeout_ms = if matches!(mode, RecoveryFailureMode::InitWriterDenied) {
                5_000
            } else {
                100
            };
            let (sender, acc, manager) = recovery_sender(Arc::clone(&cluster), 5, timeout_ms, true);
            let (tx, task) = run_sender(&sender);

            let mut stream =
                init_and_ack_first_log(&listener, &sender, &cluster, &table, 1, 100).await;

            let stalled_handle = if matches!(mode, RecoveryFailureMode::StalledInFlight) {
                let h = append_log_row(&sender, &cluster, &table, 1, 2);
                let _ = read_produce(&mut stream).await;
                Some(h)
            } else {
                None
            };

            let expired_handle = append_log_row(&sender, &cluster, &table, 0, 3);
            let (oos_id, _, _) = read_produce(&mut stream).await;
            respond_produce_bucket(
                &mut stream,
                oos_id,
                0,
                FlussError::OutOfOrderSequenceException,
            )
            .await;

            if matches!(
                mode,
                RecoveryFailureMode::InitWriterTimeout | RecoveryFailureMode::InitWriterDenied
            ) {
                let (rec_id, _) = read_init_writer(&mut stream).await;
                if matches!(mode, RecoveryFailureMode::InitWriterDenied) {
                    respond_init_error(&mut stream, rec_id, FlussError::AuthorizationException)
                        .await;
                }
            }

            let expected = if matches!(mode, RecoveryFailureMode::InitWriterDenied) {
                FlussError::AuthorizationException
            } else {
                FlussError::RequestTimeOut
            };
            assert_api_err(expired_handle, expected).await;
            if let Some(stalled_handle) = stalled_handle {
                assert_writer_closed(
                    await_write(stalled_handle).await.unwrap_err(),
                    "delivery outcome is unknown",
                );
            }
            assert!(acc.has_fatal_error());
            assert_eq!(manager.writer_id(), 100);
            finish_sender(&sender, tx, task).await;
        })
        .await;
    }
}

#[tokio::test]
async fn pre_send_connection_close_reclaims_sequence_without_fatal_error() {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = TablePath::new("db", "tbl");
        let cluster = build_cluster_arc_with_port(&path, 1, 1, listener_port(&listener));
        let table = Arc::new(build_table_info(path, 1, 1));
        let (sender, acc, manager) = recovery_sender(Arc::clone(&cluster), 0, 1_000, true);
        manager.set_writer_id(100);

        let accept_task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            answer_api_versions(&mut stream).await;
            stream
        });
        let node = cluster.get_tablet_server(1).unwrap();
        let connection = sender.metadata.get_connection(node).await.unwrap();
        let _server_stream = accept_task.await.unwrap();

        let (mut batch, handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
        let request =
            Sender::build_write_request(1, -1, 1_000, std::slice::from_mut(&mut batch)).unwrap();
        let by_bucket = HashMap::from([(batch.table_bucket.clone(), batch)]);
        let _followup = connection
            .close_before_write_for_test(sender.dispatch_and_handle_response(
                &connection,
                request,
                1,
                by_bucket,
            ))
            .await
            .unwrap();
        assert_api_err(handle, FlussError::NetworkException).await;
        assert!(!acc.has_fatal_error());
        let (next, _) = drain_one_batch(&sender, &cluster, &table, 0, 2);
        assert_eq!(next.write_batch.batch_sequence(), 0);
    })
    .await;
}

#[tokio::test]
async fn response_decode_failure_does_not_claim_the_request_was_unsent() {
    let (cluster, table, sender, acc, _) = local_setup(1, 3, true);
    let (sent, sent_handle) = drain_one_batch(&sender, &cluster, &table, 0, 1);
    let error = Error::from(crate::rpc::RpcError::TooMuchData {
        message_size: 12,
        read: 10,
        api_key: ApiKey::ProduceLog,
        api_version: ApiKey::ProduceLog.supported_versions().unwrap().min(),
    });
    sender
        .handle_rpc_error(vec![sent], &error, "Failed to receive write response", true)
        .await;
    let trigger_err = await_write(sent_handle).await.unwrap_err().to_string();
    assert!(
        !trigger_err.contains("before request was sent"),
        "{trigger_err}"
    );
    assert!(
        trigger_err.contains("delivery outcome is unknown"),
        "{trigger_err}"
    );
    let reason = acc.fatal_closed_error().unwrap().to_string();
    assert!(!reason.contains("before request was sent"), "{reason}");
    assert!(reason.contains("delivery outcome is unknown"), "{reason}");

    let path = Arc::new(PhysicalTablePath::of(Arc::new(table.table_path.clone())));
    let row = GenericRow {
        values: vec![Datum::Int32(2)],
    };
    let next_err = acc
        .append(
            &WriteRecord::for_append(Arc::clone(&table), path, 1, &row),
            0,
            &cluster,
            false,
        )
        .err()
        .expect("subsequent append must fail");
    assert!(!next_err.to_string().contains("before request was sent"));
    assert!(
        next_err.to_string().contains("this write was not sent"),
        "{next_err}"
    );
    assert_writer_closed(next_err, "delivery outcome is unknown");
}

#[tokio::test]
async fn requeued_sibling_does_not_inherit_recovery_timeout() {
    let (cluster, table, sender, acc, manager) = local_setup(4, 3, true);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;
    let (other, other_handle) = drain_one_batch(&sender, &cluster, &table, 1, 2);
    let (_in_flight, in_flight_handle) = drain_one_batch(&sender, &cluster, &table, 2, 3);
    let (mut cold, cold_handle) = drain_one_batch(&sender, &cluster, &table, 0, 5);
    let unsent_handle = append_log_row(&sender, &cluster, &table, 3, 4);
    manager.prepare_batch_for_send(&cold.table_bucket, &mut cold.write_batch);
    handle_batch_error_and_publish(&sender, other, FlussError::DiskWriteLocked, "locked");
    handle_batch_error_and_publish(
        &sender,
        cold,
        FlussError::OutOfOrderSequenceException,
        "expired",
    );
    assert!(manager.check_can_recover_writer_id().is_ok());
    assert!(
        sender.record_recovery_fatal_error(broadcast::Error::WriteFailed {
            code: FlussError::RequestTimeOut.code(),
            message: "InitWriter timeout".into(),
        })
    );
    sender.abort_batches_on_fatal(&acc.fatal_error().unwrap());
    assert_api_err(cold_handle, FlussError::RequestTimeOut).await;
    assert_writer_closed(
        await_write(other_handle).await.unwrap_err(),
        "InitWriter timeout",
    );
    assert_writer_closed(
        await_write(in_flight_handle).await.unwrap_err(),
        "delivery outcome is unknown",
    );
    assert_writer_closed(
        await_write(unsent_handle).await.unwrap_err(),
        "batch was not sent",
    );
}

#[tokio::test]
async fn exhausted_timeout_on_other_bucket_stops_recovery_with_writer_closed() {
    let (cluster, table, sender, acc, manager) = local_setup(2, 1, true);
    ack_one_batch(&sender, &cluster, &table, 0, 1).await;
    let (other, other_handle) = drain_one_batch(&sender, &cluster, &table, 1, 2);
    other.write_batch.re_enqueued();
    let (mut cold, cold_handle) = drain_one_batch(&sender, &cluster, &table, 0, 3);
    manager.prepare_batch_for_send(&cold.table_bucket, &mut cold.write_batch);
    handle_batch_error_and_publish(
        &sender,
        cold,
        FlussError::OutOfOrderSequenceException,
        "expired",
    );
    assert!(manager.is_recovering_writer_id());
    handle_request_error_and_publish(&sender, other, FlussError::RequestTimeOut, "last retry");
    assert_api_err(other_handle, FlussError::RequestTimeOut).await;
    assert!(acc.has_fatal_error());
    sender.abort_batches_on_fatal(&acc.fatal_error().unwrap());
    assert_writer_closed(await_write(cold_handle).await.unwrap_err(), "last retry");
}

#[tokio::test]
async fn mixed_bucket_results_do_not_depend_on_response_order() {
    for fatal_first in [false, true] {
        let (cluster, table, sender, acc, _) = local_setup(2, 1, true);
        let (first, first_handle) = drain_one_batch(&sender, &cluster, &table, 0, 11);
        handle_batch_error_and_publish(&sender, first, FlussError::RequestTimeOut, "first try");
        let retry = drain_one_from_acc(&sender, &cluster);
        assert_eq!(retry.write_batch.attempts(), 1);
        let (other, other_handle) = drain_one_batch(&sender, &cluster, &table, 1, 22);
        let mut by_bucket = HashMap::from([
            (retry.table_bucket.clone(), retry),
            (other.table_bucket.clone(), other),
        ]);
        let mut buckets_resp = vec![
            produce_bucket_resp(0, FlussError::RequestTimeOut, Some("last retry")),
            produce_bucket_resp(
                1,
                FlussError::RecordTooLargeException,
                Some("row too large"),
            ),
        ];
        if !fatal_first {
            buckets_resp.reverse();
        }
        sender
            .handle_write_response(1, &mut by_bucket, ProduceLogResponse { buckets_resp })
            .await;
        assert!(acc.has_fatal_error());
        assert_api_err(first_handle, FlussError::RequestTimeOut).await;
        assert_api_err(other_handle, FlussError::RecordTooLargeException).await;
    }
}

#[tokio::test]
async fn reclaim_releases_reordered_batch_ids() {
    let (cluster, table, sender, acc, manager) = local_setup(1, 1, true);
    for i in 0..8 {
        let (first, first_result) = drain_one_batch(&sender, &cluster, &table, 0, i * 2);
        let (second, second_result) = drain_one_batch(&sender, &cluster, &table, 0, i * 2 + 1);
        handle_batch_error_and_publish(
            &sender,
            second,
            FlussError::OutOfOrderSequenceException,
            "reordered",
        );
        assert!(!manager.is_recovering_writer_id());
        sender.complete_batch(first);
        await_write(first_result).await.unwrap();
        let retry = drain_one_from_acc(&sender, &cluster);
        assert_eq!(retry.write_batch.attempts(), 1);
        handle_batch_error_and_publish(&sender, retry, FlussError::DiskWriteLocked, "locked");
        assert_api_err(second_result, FlussError::DiskWriteLocked).await;
        assert!(!acc.has_fatal_error());
        assert!(!acc.has_incomplete());
    }
    assert!(manager.take_sequence_rejected_batch_ids().is_empty());
}

#[tokio::test]
async fn terminal_disk_rejection_is_independent_of_batch_order() {
    for request_level in [true, false] {
        for fatal_first in [false, true] {
            let (cluster, table, sender, acc, _) = local_setup(2, 1, true);
            let (timed_out_batch, timed_out_handle) =
                drain_one_batch(&sender, &cluster, &table, 0, 11);
            let (rejected_batch, rejected_handle) =
                drain_one_batch(&sender, &cluster, &table, 1, 22);
            handle_batch_error_and_publish(
                &sender,
                timed_out_batch,
                FlussError::RequestTimeOut,
                "unknown",
            );
            handle_request_error_and_publish(
                &sender,
                rejected_batch,
                FlussError::DiskWriteLocked,
                "locked",
            );
            let nodes = HashSet::from([cluster.get_tablet_server(1).unwrap().clone()]);
            let mut retries = acc
                .drain(Arc::clone(&cluster), &nodes, 1024 * 1024)
                .unwrap();
            sender.add_to_inflight_batches(&retries);
            let mut batches = retries.remove(&1).unwrap();
            assert_eq!(batches.len(), 2);
            assert!(batches.iter().all(|b| b.write_batch.attempts() == 1));
            batches.sort_by_key(|batch| batch.table_bucket.bucket_id());
            if !fatal_first {
                batches.reverse();
            }
            let locked = FlussError::DiskWriteLocked;
            if request_level {
                let outcomes = sender.process_batches_with_error(
                    batches,
                    locked.to_api_error(Some("disk locked".into())),
                    true,
                );
                sender.invalidate_metadata_and_retry(outcomes).await;
            } else {
                let buckets_resp = batches
                    .iter()
                    .map(|b| produce_bucket_resp(b.table_bucket.bucket_id(), locked, None))
                    .collect();
                let mut by_bucket = batches
                    .into_iter()
                    .map(|b| (b.table_bucket.clone(), b))
                    .collect();
                sender
                    .handle_write_response(1, &mut by_bucket, ProduceLogResponse { buckets_resp })
                    .await;
            }
            assert!(acc.has_fatal_error());
            assert_api_err(timed_out_handle, locked).await;
            let result = await_write(rejected_handle).await.unwrap_err();
            assert_eq!(
                result.api_error(),
                Some(locked),
                "request_level={request_level}, fatal_first={fatal_first}, rejected_batch: {result:?}"
            );
            assert!(!acc.has_incomplete());
        }
    }
}
