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

use super::super::*;
use crate::client::RowBytes;
use crate::metadata::{
    DataField, DataTypes, JsonSerde, PhysicalTablePath, RowType, Schema, TableDescriptor,
    TableInfo, TablePath,
};
use crate::proto::{
    GetTableInfoRequest, GetTableInfoResponse, InitWriterResponse, MetadataRequest,
    MetadataResponse, PbBucketMetadata, PbPartitionMetadata, PbPutKvRespForBucket, PbServerNode,
    PbTableMetadata, PbTablePath, ProduceLogRequest as PbProduceLogRequest,
    PutKvRequest as PbPutKvRequest, PutKvResponse,
};
use crate::record::{ReadContext, to_arrow_schema};
use crate::row::DataGetters;
use crate::rpc::ApiKey;
use tokio::sync::oneshot;

#[derive(Debug, Clone)]
pub(super) struct RecordedBucketWrite {
    pub(super) table_id: TableId,
    pub(super) partition_id: Option<PartitionId>,
    pub(super) bucket_id: BucketId,
    pub(super) writer_id: i64,
    pub(super) batch_sequence: i32,
    pub(super) row_ids: Vec<i32>,
    pub(super) is_kv: bool,
}

#[derive(Debug, Clone)]
pub(super) enum RecordedRequest {
    InitWriter,
    ProduceLog(Vec<RecordedBucketWrite>),
    PutKv(Vec<RecordedBucketWrite>),
}

pub(super) enum RequestAction {
    ReplyOk(Vec<u8>),
    ReplyApiError(FlussError, String),
    DropResponse,
    Hold(oneshot::Receiver<RequestAction>),
}

pub(super) type RequestHandler = Box<dyn FnMut(RecordedRequest) -> RequestAction + Send>;

pub(super) struct RecoveryServer {
    pub(super) port: u16,
    init_writer_calls: AtomicUsize,
    recorded_writes: Mutex<Vec<RecordedBucketWrite>>,
    partitions: Mutex<HashMap<String, PartitionId>>,
    table_ids: Mutex<HashMap<String, TableId>>,
    handler: Mutex<RequestHandler>,
}

impl RecoveryServer {
    pub(super) async fn start(handler: RequestHandler) -> (Arc<Self>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let server = Arc::new(Self {
            port: listener.local_addr().expect("addr").port(),
            init_writer_calls: AtomicUsize::new(0),
            recorded_writes: Mutex::new(Vec::new()),
            partitions: Mutex::new(HashMap::new()),
            table_ids: Mutex::new(HashMap::new()),
            handler: Mutex::new(handler),
        });
        let serving = Arc::clone(&server);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(Arc::clone(&serving).serve(stream));
            }
        });
        (server, task)
    }

    pub(super) fn init_writer_calls(&self) -> usize {
        self.init_writer_calls.load(Ordering::SeqCst)
    }

    pub(super) fn recorded_writes(&self) -> Vec<RecordedBucketWrite> {
        self.recorded_writes.lock().clone()
    }

    pub(super) fn set_partition(&self, name: &str, id: PartitionId) {
        self.partitions.lock().insert(name.to_string(), id);
    }

    pub(super) fn set_table_id(&self, table_name: &str, table_id: TableId) {
        self.table_ids
            .lock()
            .insert(table_name.to_string(), table_id);
    }

    async fn serve(self: Arc<Self>, stream: TcpStream) {
        let (mut reader, writer) = stream.into_split();
        let writer = Arc::new(tokio::sync::Mutex::new(writer));
        loop {
            let Ok(len) = reader.read_i32().await else {
                return;
            };
            let mut payload = vec![0u8; len as usize];
            if reader.read_exact(&mut payload).await.is_err() {
                return;
            }
            let api_key = i16::from_be_bytes([payload[0], payload[1]]);
            let request_id = i32::from_be_bytes(payload[4..8].try_into().unwrap());
            let body = payload[REQUEST_HEADER_LENGTH..].to_vec();

            let action = self.dispatch_action(api_key, &body);
            let writer = Arc::clone(&writer);
            tokio::spawn(async move {
                let final_action = match action {
                    RequestAction::Hold(rx) => match rx.await {
                        Ok(inner) => inner,
                        Err(_) => return,
                    },
                    other => other,
                };
                let (response_type, resp_body) = match final_action {
                    RequestAction::ReplyOk(bytes) => (0u8, bytes),
                    RequestAction::ReplyApiError(err, msg) => (
                        1u8,
                        crate::proto::ErrorResponse {
                            error_code: err.code(),
                            error_message: Some(msg),
                        }
                        .encode_to_vec(),
                    ),
                    RequestAction::DropResponse | RequestAction::Hold(_) => return,
                };
                let mut frame = Vec::with_capacity(9 + resp_body.len());
                frame.extend_from_slice(&((5 + resp_body.len()) as i32).to_be_bytes());
                frame.push(response_type);
                frame.extend_from_slice(&request_id.to_be_bytes());
                frame.extend_from_slice(&resp_body);
                let mut w = writer.lock().await;
                let _ = w.write_all(&frame).await;
            });
        }
    }

    fn dispatch_action(&self, api_key: i16, body: &[u8]) -> RequestAction {
        match ApiKey::from(api_key) {
            ApiKey::ApiVersion => RequestAction::ReplyOk(
                ApiVersionsResponse {
                    api_versions: [
                        ApiKey::ApiVersion,
                        ApiKey::MetaData,
                        ApiKey::GetTable,
                        ApiKey::InitWriter,
                        ApiKey::ProduceLog,
                        ApiKey::PutKv,
                    ]
                    .into_iter()
                    .map(|k| PbApiVersion {
                        api_key: i32::from(i16::from(k)),
                        min_version: 0,
                        max_version: 0,
                    })
                    .collect(),
                    server_type: None,
                }
                .encode_to_vec(),
            ),
            ApiKey::GetTable => {
                let req = GetTableInfoRequest::decode(body).expect("get table request");
                let table_id = *self
                    .table_ids
                    .lock()
                    .get(&req.table_path.table_name)
                    .expect("table ID configured for GetTable");
                RequestAction::ReplyOk(
                    GetTableInfoResponse {
                        table_id,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
            ApiKey::MetaData => {
                let req = MetadataRequest::decode(body).expect("metadata request");
                let partitions = self.partitions.lock();
                let mut partition_metadata = Vec::new();
                for path in &req.partitions_path {
                    let Some(name) = path.partition_name.as_ref() else {
                        continue;
                    };
                    let Some(&partition_id) = partitions.get(name) else {
                        return RequestAction::ReplyApiError(
                            FlussError::PartitionNotExists,
                            format!("Partition {name} does not exist"),
                        );
                    };
                    partition_metadata.push(PbPartitionMetadata {
                        table_id: 1,
                        partition_name: name.clone(),
                        partition_id,
                        bucket_count: Some(1),
                        bucket_metadata: vec![PbBucketMetadata {
                            bucket_id: 0,
                            leader_id: Some(1),
                            leader_epoch: Some(1),
                            replica_id: vec![1],
                            ..Default::default()
                        }],
                    });
                }
                let table_metadata = req
                    .table_path
                    .iter()
                    .map(|tp| {
                        let is_partitioned = tp.table_name == "parts";
                        let mut builder = TableDescriptor::builder().schema(
                            Schema::builder()
                                .column("id", DataTypes::int())
                                .build()
                                .unwrap(),
                        );
                        if is_partitioned {
                            builder = builder
                                .schema(
                                    Schema::builder()
                                        .column("id", DataTypes::int())
                                        .column("dt", DataTypes::string())
                                        .build()
                                        .unwrap(),
                                )
                                .partitioned_by(vec!["dt".to_string()])
                                .distributed_by(Some(1), vec![]);
                        } else {
                            builder = builder.distributed_by(Some(2), vec![]);
                        }
                        let descriptor = builder.build().unwrap();
                        let table_id = *self.table_ids.lock().get(&tp.table_name).unwrap_or(&1);
                        PbTableMetadata {
                            table_path: PbTablePath {
                                database_name: tp.database_name.clone(),
                                table_name: tp.table_name.clone(),
                            },
                            table_id,
                            schema_id: 1,
                            table_json: descriptor
                                .serialize_json()
                                .unwrap()
                                .to_string()
                                .into_bytes(),
                            bucket_metadata: if is_partitioned {
                                vec![]
                            } else {
                                (0..2)
                                    .map(|bucket_id| PbBucketMetadata {
                                        bucket_id,
                                        leader_id: Some(1),
                                        leader_epoch: Some(1),
                                        replica_id: vec![1],
                                        ..Default::default()
                                    })
                                    .collect()
                            },
                            created_time: 0,
                            modified_time: 0,
                            ..Default::default()
                        }
                    })
                    .collect();
                RequestAction::ReplyOk(
                    MetadataResponse {
                        coordinator_server: Some(PbServerNode {
                            node_id: 0,
                            host: "127.0.0.1".to_string(),
                            port: self.port as i32,
                            listeners: None,
                            ..Default::default()
                        }),
                        tablet_servers: vec![PbServerNode {
                            node_id: 1,
                            host: "127.0.0.1".to_string(),
                            port: self.port as i32,
                            listeners: None,
                            ..Default::default()
                        }],
                        table_metadata,
                        partition_metadata,
                    }
                    .encode_to_vec(),
                )
            }
            ApiKey::InitWriter => {
                self.init_writer_calls.fetch_add(1, Ordering::SeqCst);
                let mut handler = self.handler.lock();
                handler(RecordedRequest::InitWriter)
            }
            ApiKey::ProduceLog => {
                let req = PbProduceLogRequest::decode(body).expect("produce log");
                let row_type = RowType::new(vec![DataField::new(
                    "id".to_string(),
                    DataTypes::int(),
                    None,
                )]);
                let read_context = ReadContext::new(
                    to_arrow_schema(&row_type).unwrap(),
                    Arc::new(row_type),
                    false,
                );
                let mut writes = Vec::with_capacity(req.buckets_req.len());
                for bucket_req in req.buckets_req {
                    let batch = LogRecordBatch::new(bucket_req.records);
                    batch
                        .ensure_valid()
                        .expect("replayed log batch must have valid CRC");
                    let row_ids = if batch.record_count() > 0 {
                        batch
                            .records(&read_context)
                            .map(|iter| iter.map(|r| r.row().get_int(0).unwrap()).collect())
                            .unwrap_or_default()
                    } else {
                        vec![]
                    };
                    let rec = RecordedBucketWrite {
                        table_id: req.table_id,
                        partition_id: bucket_req.partition_id,
                        bucket_id: bucket_req.bucket_id,
                        writer_id: batch.writer_id(),
                        batch_sequence: batch.batch_sequence(),
                        row_ids,
                        is_kv: false,
                    };
                    self.recorded_writes.lock().push(rec.clone());
                    writes.push(rec);
                }
                let mut handler = self.handler.lock();
                handler(RecordedRequest::ProduceLog(writes))
            }
            ApiKey::PutKv => {
                let req = PbPutKvRequest::decode(body).expect("put kv");
                let mut writes = Vec::with_capacity(req.buckets_req.len());
                for bucket_req in req.buckets_req {
                    let batch = KvRecordBatch::new(bucket_req.records, 0);
                    assert!(
                        batch.is_valid(),
                        "replayed KV batch must have valid checksum"
                    );
                    let rec = RecordedBucketWrite {
                        table_id: req.table_id,
                        partition_id: bucket_req.partition_id,
                        bucket_id: bucket_req.bucket_id,
                        writer_id: batch.writer_id().expect("kv writer_id"),
                        batch_sequence: batch.batch_sequence().expect("kv batch_sequence"),
                        row_ids: vec![],
                        is_kv: true,
                    };
                    self.recorded_writes.lock().push(rec.clone());
                    writes.push(rec);
                }
                let mut handler = self.handler.lock();
                handler(RecordedRequest::PutKv(writes))
            }
            other => panic!("unexpected api key in recovery test server: {other:?}"),
        }
    }
}

pub(super) fn ok_produce_response(writes: &[RecordedBucketWrite]) -> RequestAction {
    RequestAction::ReplyOk(
        ProduceLogResponse {
            buckets_resp: writes
                .iter()
                .map(|w| PbProduceLogRespForBucket {
                    partition_id: w.partition_id,
                    bucket_id: w.bucket_id,
                    base_offset: Some(0),
                    error_code: None,
                    error_message: None,
                    ..Default::default()
                })
                .collect(),
        }
        .encode_to_vec(),
    )
}

pub(super) fn bucket_error_produce_response(
    writes: &[RecordedBucketWrite],
    target_bucket: BucketId,
    error: FlussError,
    message: &str,
) -> RequestAction {
    RequestAction::ReplyOk(
        ProduceLogResponse {
            buckets_resp: writes
                .iter()
                .map(|w| {
                    if w.bucket_id == target_bucket {
                        PbProduceLogRespForBucket {
                            partition_id: w.partition_id,
                            bucket_id: w.bucket_id,
                            base_offset: None,
                            error_code: Some(error.code()),
                            error_message: Some(message.to_string()),
                            ..Default::default()
                        }
                    } else {
                        PbProduceLogRespForBucket {
                            partition_id: w.partition_id,
                            bucket_id: w.bucket_id,
                            base_offset: Some(0),
                            error_code: None,
                            error_message: None,
                            ..Default::default()
                        }
                    }
                })
                .collect(),
        }
        .encode_to_vec(),
    )
}

pub(super) fn ok_kv_response(writes: &[RecordedBucketWrite]) -> RequestAction {
    RequestAction::ReplyOk(
        PutKvResponse {
            buckets_resp: writes
                .iter()
                .map(|w| PbPutKvRespForBucket {
                    partition_id: w.partition_id,
                    bucket_id: w.bucket_id,
                    error_code: None,
                    error_message: None,
                    pressure: None,
                    ..Default::default()
                })
                .collect(),
        }
        .encode_to_vec(),
    )
}

pub(super) fn bucket_error_kv_response(
    writes: &[RecordedBucketWrite],
    target_bucket: BucketId,
    error: FlussError,
    message: &str,
) -> RequestAction {
    RequestAction::ReplyOk(
        PutKvResponse {
            buckets_resp: writes
                .iter()
                .map(|w| {
                    if w.bucket_id == target_bucket {
                        PbPutKvRespForBucket {
                            partition_id: w.partition_id,
                            bucket_id: w.bucket_id,
                            error_code: Some(error.code()),
                            error_message: Some(message.to_string()),
                            pressure: None,
                            ..Default::default()
                        }
                    } else {
                        PbPutKvRespForBucket {
                            partition_id: w.partition_id,
                            bucket_id: w.bucket_id,
                            error_code: None,
                            error_message: None,
                            pressure: None,
                            ..Default::default()
                        }
                    }
                })
                .collect(),
        }
        .encode_to_vec(),
    )
}

pub(super) fn init_writer_ok(writer_id: i64) -> RequestAction {
    RequestAction::ReplyOk(InitWriterResponse { writer_id }.encode_to_vec())
}

pub(super) struct RecoveryHarness {
    pub(super) server: Arc<RecoveryServer>,
    server_task: JoinHandle<()>,
    pub(super) cluster: Arc<Cluster>,
    pub(super) metadata: Arc<Metadata>,
    pub(super) accumulator: Arc<RecordAccumulator>,
    pub(super) idempotence: Arc<IdempotenceManager>,
    pub(super) sender: Arc<Sender>,
    shutdown_tx: Option<mpsc::Sender<()>>,
    sender_task: Option<JoinHandle<Result<()>>>,
    pub(super) table_path: TablePath,
    pub(super) table_info: Arc<TableInfo>,
}

impl RecoveryHarness {
    pub(super) async fn start(
        num_buckets: i32,
        retries: i32,
        max_request_timeout_ms: i32,
        handler: RequestHandler,
    ) -> Self {
        Self::start_with_recovery(num_buckets, retries, max_request_timeout_ms, true, handler).await
    }

    pub(super) async fn start_with_recovery(
        num_buckets: i32,
        retries: i32,
        max_request_timeout_ms: i32,
        recover_on_out_of_order_sequence: bool,
        handler: RequestHandler,
    ) -> Self {
        let (server, server_task) = RecoveryServer::start(handler).await;
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let cluster =
            build_cluster_arc_with_port(&table_path, 1, num_buckets, u32::from(server.port));
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, num_buckets));
        Self::from_cluster(
            server,
            server_task,
            cluster,
            table_path,
            table_info,
            retries,
            max_request_timeout_ms,
            recover_on_out_of_order_sequence,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn from_cluster(
        server: Arc<RecoveryServer>,
        server_task: JoinHandle<()>,
        cluster: Arc<Cluster>,
        table_path: TablePath,
        table_info: Arc<TableInfo>,
        retries: i32,
        max_request_timeout_ms: i32,
        recover_on_out_of_order_sequence: bool,
    ) -> Self {
        let metadata = Arc::new(Metadata::new_for_test(Arc::clone(&cluster)));
        let config = Config {
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence: recover_on_out_of_order_sequence,
            writer_batch_timeout_ms: 1,
            writer_retries: retries,
            writer_retry_backoff_ms: 0,
            writer_retry_max_backoff_ms: 0,
            ..Default::default()
        };
        let idempotence = Arc::new(IdempotenceManager::new_with_recovery(
            true,
            config.writer_max_inflight_requests_per_bucket,
            recover_on_out_of_order_sequence,
        ));
        let accumulator = Arc::new(RecordAccumulator::new(config, Arc::clone(&idempotence)));
        let sender = Arc::new(Sender::new(
            Arc::clone(&metadata),
            Arc::clone(&accumulator),
            1024 * 1024,
            max_request_timeout_ms,
            -1,
            retries,
            0,
            0,
            Arc::clone(&idempotence),
            Arc::new(crate::metrics::WriterMetrics::new()),
        ));
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        let runner = Arc::clone(&sender);
        let sender_task = tokio::spawn(async move { runner.run_with_shutdown(shutdown_rx).await });

        Self {
            server,
            server_task,
            cluster,
            metadata,
            accumulator,
            idempotence,
            sender,
            shutdown_tx: Some(shutdown_tx),
            sender_task: Some(sender_task),
            table_path,
            table_info,
        }
    }

    pub(super) fn try_append_log(&self, bucket_id: BucketId, row_id: i32) -> Result<ResultHandle> {
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(self.table_path.clone())));
        let row = GenericRow {
            values: vec![Datum::Int32(row_id)],
        };
        let record = WriteRecord::for_append(Arc::clone(&self.table_info), physical_path, 1, &row);
        let cluster = self.metadata.get_cluster();
        let res = self
            .accumulator
            .append(&record, bucket_id, &cluster, false)?;
        self.accumulator.wakeup_sender();
        Ok(res.result_handle.expect("result handle"))
    }

    pub(super) fn append_log(&self, bucket_id: BucketId, row_id: i32) -> ResultHandle {
        self.try_append_log(bucket_id, row_id).expect("append log")
    }

    pub(super) fn append_kv(&self, bucket_id: BucketId, key: &[u8], val: &[u8]) -> ResultHandle {
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(self.table_path.clone())));
        let record = WriteRecord::for_upsert(
            Arc::clone(&self.table_info),
            physical_path,
            1,
            Bytes::copy_from_slice(key),
            None,
            WriteFormat::CompactedKv,
            None,
            Some(RowBytes::Owned(Bytes::copy_from_slice(val))),
        );
        let cluster = self.metadata.get_cluster();
        let res = self
            .accumulator
            .append(&record, bucket_id, &cluster, false)
            .expect("append kv");
        self.accumulator.wakeup_sender();
        res.result_handle.expect("result handle")
    }

    pub(super) async fn shutdown(mut self) {
        self.shutdown_tx.take();
        if let Some(task) = self.sender_task.take() {
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("sender task timed out during shutdown")
                .expect("sender task panicked")
                .expect("sender task returned error");
        }
        self.server_task.abort();
    }
}

pub(super) async fn await_handle(
    handle: ResultHandle,
) -> std::result::Result<(), crate::error::Error> {
    let batch_res = tokio::time::timeout(Duration::from_secs(5), handle.wait())
        .await
        .expect("write handle timed out")
        .expect("broadcast wait failed");
    handle.result(batch_res)
}
