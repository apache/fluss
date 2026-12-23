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
    SendQueues, Sender, answer_api_versions, append_write, bounded, finish_sender, listener_port,
    ordered_write_stack, read_kv_sequence, read_request_frame, respond_kv, run_sender,
    write_controlled_response, write_stack_over,
};
use crate::client::{WriteCallbackBatch, WriteResultFuture};
use crate::error::{Error, FlussError};
use crate::metadata::TablePath;
use crate::proto::{ErrorResponse, InitWriterResponse};
use crate::rpc::ApiKey;
use crate::test_utils::{build_cluster_with_tables, build_table_info};
use futures::FutureExt;
use prost::Message;
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

#[tokio::test]
async fn failed_writer_init_aborts_queued_and_in_flight_batches() {
    let first = TablePath::new("db", "first");
    let second = TablePath::new("db", "second");
    let cluster = Arc::new(build_cluster_with_tables(
        &[(&first, 1, 1), (&second, 2, 1)],
        9092,
    ));
    let sender = write_stack_over(Arc::clone(&cluster), 0, 5);
    let first = Arc::new(build_table_info(first, 1, 1));
    let second = Arc::new(build_table_info(second, 2, 1));
    let in_flight = append_write(&sender, &cluster, &first, false);
    let mut drained = sender.drain_ready_sends(&SendQueues::default()).unwrap().0;
    let batch = drained.remove(&1).unwrap().pop().unwrap();
    sender.idempotence_manager.reset_writer_id();
    let queued = append_write(&sender, &cluster, &second, false);

    let error = FlussError::RequestTimeOut.to_api_error(Some("allocation timed out".into()));
    sender.abort_on_init_failure(Error::FlussAPIError {
        api_error: error.clone(),
    });
    for handle in [queued, in_flight] {
        let result = WriteResultFuture::new(handle).now_or_never().unwrap();
        assert!(matches!(result, Err(Error::FlussAPIError { api_error })
            if api_error.code == error.code && api_error.message == error.message));
    }
    assert!(!sender.accumulator.has_incomplete());
    assert!(!sender.accumulator.has_undrained());
    assert!(sender.in_flight_batches.lock().is_empty());
    assert_eq!(
        sender.accumulator.buffer_available_bytes(),
        sender.accumulator.buffer_total_bytes()
    );

    // A late success for the old writer must not publish a second result.
    assert!(batch.write_batch.is_done());
    sender.complete_batch(batch);
}

#[tokio::test]
async fn writer_recovers_after_init_retries_are_exhausted() {
    bounded(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (sender, cluster, table) = ordered_write_stack(listener_port(&listener), 0, 5);
        sender.idempotence_manager.reset_writer_id();
        let pending = append_write(&sender, &cluster, &table, false);
        let (tx, task) = run_sender(&sender);
        let (mut stream, _) = listener.accept().await.unwrap();
        answer_api_versions(&mut stream).await;
        let init_writer = i16::from(ApiKey::InitWriter);
        let body = ErrorResponse {
            error_code: FlussError::RequestTimeOut.code(),
            error_message: Some("allocation timed out".into()),
        }
        .encode_to_vec();
        for _ in 0..=Sender::WRITER_ID_RETRY_TIMES {
            let (api, id, _) = read_request_frame(&mut stream).await;
            assert_eq!(api, init_writer);
            stream.write_i32((5 + body.len()) as i32).await.unwrap();
            stream.write_u8(1).await.unwrap();
            stream.write_i32(id).await.unwrap();
            stream.write_all(&body).await.unwrap();
        }
        let error = WriteResultFuture::new(pending).await.unwrap_err();
        assert_eq!(
            error.api_error(),
            Some(FlussError::RequestTimeOut),
            "{error}"
        );

        let next = append_write(&sender, &cluster, &table, true);
        let (api, id, _) = read_request_frame(&mut stream).await;
        assert_eq!(api, init_writer);
        write_controlled_response(&mut stream, id, InitWriterResponse { writer_id: 42 }).await;
        let (id, sequence) = read_kv_sequence(&mut stream).await;
        assert_eq!(sequence, 0);
        respond_kv(&mut stream, id).await;
        WriteResultFuture::new(next).await.unwrap();
        finish_sender(&sender, tx, task).await;
    })
    .await;
}

#[test]
fn abort_preserves_a_batch_registered_during_completion() {
    let (sender, cluster, table) = ordered_write_stack(9092, 0, 5);
    sender.idempotence_manager.reset_writer_id();
    let handle = append_write(&sender, &cluster, &table, false);

    // Run the dispatcher inline to submit the next write before abort finishes cleanup.
    let (tx, rx) = mpsc::channel();
    let producer = Arc::clone(&sender);
    assert!(
        WriteResultFuture::new(handle)
            .try_on_complete(
                move |result| {
                    let next = append_write(&producer, &cluster, &table, false);
                    tx.send((result, next)).unwrap();
                },
                WriteCallbackBatch::run,
            )
            .is_ok()
    );

    let aborter = Arc::clone(&sender);
    let task = std::thread::spawn(move || {
        aborter.abort_on_init_failure(Error::UnexpectedError {
            message: "No tablet server available".into(),
            source: None,
        });
    });
    let (result, next) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    task.join().unwrap();
    assert!(matches!(result, Err(Error::UnexpectedError { message, .. })
        if message.contains("No tablet server available")));
    assert!(sender.accumulator.has_incomplete());
    assert!(next.wait().now_or_never().is_none());

    sender.idempotence_manager.set_writer_id(43);
    let mut drained = sender.drain_ready_sends(&SendQueues::default()).unwrap().0;
    sender.complete_batch(drained.remove(&1).unwrap().pop().unwrap());
    assert!(WriteResultFuture::new(next).now_or_never().unwrap().is_ok());
    assert!(!sender.accumulator.has_incomplete());
    assert_eq!(
        sender.accumulator.buffer_available_bytes(),
        sender.accumulator.buffer_total_bytes()
    );
}
