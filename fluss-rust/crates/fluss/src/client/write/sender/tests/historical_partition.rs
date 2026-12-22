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
use crate::cluster::ServerNode;
use crate::metadata::{DataTypes, JsonSerde, Schema, TableDescriptor};
use crate::rpc::ApiKey;
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI64};
use tokio::sync::Notify;

const HISTORICAL_PARTITION_ID: PartitionId = 1;

type FailOnceMap = HashMap<(Option<PartitionId>, Option<String>), FlussError>;
type RecordedBatchSequences = Vec<Vec<(Option<String>, i32)>>;
type RecordedWritePayloads = Vec<Vec<(Option<String>, Bytes)>>;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedWrite {
    is_kv: bool,
    partition_id: Option<PartitionId>,
    bucket_id: BucketId,
    original_partition_name: Option<String>,
}

fn reroute_target(historical_path: Arc<PhysicalTablePath>) -> HistoricalRerouteTarget {
    HistoricalRerouteTarget {
        historical_path,
        table_id: 1,
        retired_partition_id: None,
        historical_partition_id: HISTORICAL_PARTITION_ID,
        historical_bucket_count: 1,
        checked_cluster_generation: None,
    }
}

struct HistoricalServer {
    port: u16,
    is_kv_table: bool,
    table_id: AtomicI64,
    historical_enabled: AtomicBool,
    historical_enabled_override: Mutex<Option<String>>,
    produce_log_max_version: AtomicI16,
    put_kv_max_version: AtomicI16,
    partitions: Mutex<HashMap<String, PartitionId>>,
    dropped_partition_ids: Mutex<HashSet<PartitionId>>,
    create_requests: Mutex<Vec<String>>,
    metadata_partition_requests: Mutex<Vec<String>>,
    write_requests: Mutex<Vec<Vec<RecordedWrite>>>,
    write_sequences: Mutex<RecordedBatchSequences>,
    write_payloads: Mutex<RecordedWritePayloads>,
    fail_once: Mutex<FailOnceMap>,
    fail_write_header_once: Mutex<Option<FlussError>>,
    bucket_routing_error_once: Mutex<HashMap<PartitionId, FlussError>>,
    hold_write_for_partition: Mutex<Option<PartitionId>>,
    write_held: Notify,
    release_write: Notify,
    hold_metadata_for_partition: Mutex<Option<String>>,
    metadata_held: Notify,
    release_metadata: Notify,
}

impl HistoricalServer {
    async fn start(
        is_kv_table: bool,
        partitions: &[(&str, PartitionId)],
    ) -> (Arc<Self>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let server = Arc::new(Self {
            port: listener.local_addr().expect("address").port(),
            is_kv_table,
            table_id: AtomicI64::new(1),
            historical_enabled: AtomicBool::new(true),
            historical_enabled_override: Mutex::default(),
            produce_log_max_version: AtomicI16::new(1),
            put_kv_max_version: AtomicI16::new(3),
            partitions: Mutex::new(
                partitions
                    .iter()
                    .map(|(name, id)| (name.to_string(), *id))
                    .collect(),
            ),
            dropped_partition_ids: Mutex::default(),
            create_requests: Mutex::default(),
            metadata_partition_requests: Mutex::default(),
            write_requests: Mutex::default(),
            write_sequences: Mutex::default(),
            write_payloads: Mutex::default(),
            fail_once: Mutex::default(),
            fail_write_header_once: Mutex::default(),
            bucket_routing_error_once: Mutex::default(),
            hold_write_for_partition: Mutex::default(),
            write_held: Notify::new(),
            release_write: Notify::new(),
            hold_metadata_for_partition: Mutex::default(),
            metadata_held: Notify::new(),
            release_metadata: Notify::new(),
        });
        let serving = Arc::clone(&server);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(Arc::clone(&serving).serve(stream));
            }
        });
        (server, task)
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
            let body_slice = payload[REQUEST_HEADER_LENGTH..].to_vec();

            let hold = matches!(ApiKey::from(api_key), ApiKey::ProduceLog | ApiKey::PutKv)
                && self.hold_write_for_partition.lock().is_some_and(
                    |target_pid| match ApiKey::from(api_key) {
                        ApiKey::ProduceLog => {
                            crate::proto::ProduceLogRequest::decode(body_slice.as_slice())
                                .expect("produce log")
                                .buckets_req
                                .iter()
                                .any(|b| b.partition_id == Some(target_pid))
                        }
                        ApiKey::PutKv => crate::proto::PutKvRequest::decode(body_slice.as_slice())
                            .expect("put kv")
                            .buckets_req
                            .iter()
                            .any(|b| b.partition_id == Some(target_pid)),
                        _ => false,
                    },
                );

            if hold {
                *self.hold_write_for_partition.lock() = None;
                let server = Arc::clone(&self);
                let writer = Arc::clone(&writer);
                tokio::spawn(async move {
                    server.write_held.notify_one();
                    server.release_write.notified().await;
                    let reply = server.answer(api_key, &body_slice);
                    Self::write_reply(&writer, request_id, reply).await;
                });
                continue;
            }

            let hold_meta = matches!(ApiKey::from(api_key), ApiKey::MetaData)
                && self
                    .hold_metadata_for_partition
                    .lock()
                    .as_ref()
                    .is_some_and(|target_name| {
                        crate::proto::MetadataRequest::decode(body_slice.as_slice())
                            .expect("metadata request")
                            .partitions_path
                            .iter()
                            .any(|p| p.partition_name.as_deref() == Some(target_name.as_str()))
                    });

            if hold_meta {
                *self.hold_metadata_for_partition.lock() = None;
                let server = Arc::clone(&self);
                let writer = Arc::clone(&writer);
                tokio::spawn(async move {
                    server.metadata_held.notify_one();
                    server.release_metadata.notified().await;
                    let reply = server.answer(api_key, &body_slice);
                    Self::write_reply(&writer, request_id, reply).await;
                });
                continue;
            }

            let reply = self.answer(api_key, &body_slice);
            if !Self::write_reply(&writer, request_id, reply).await {
                return;
            }
        }
    }

    async fn write_reply(
        writer: &Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
        request_id: i32,
        reply: std::result::Result<Vec<u8>, FlussError>,
    ) -> bool {
        let (response_type, body) = match reply {
            Ok(body) => (0u8, body),
            Err(error) => (
                1u8,
                crate::proto::ErrorResponse {
                    error_code: error.code(),
                    error_message: Some(error.message().to_string()),
                }
                .encode_to_vec(),
            ),
        };
        let mut response = Vec::with_capacity(9 + body.len());
        response.extend_from_slice(&((5 + body.len()) as i32).to_be_bytes());
        response.push(response_type);
        response.extend_from_slice(&request_id.to_be_bytes());
        response.extend_from_slice(&body);
        writer.lock().await.write_all(&response).await.is_ok()
    }

    fn answer(&self, api_key: i16, body: &[u8]) -> std::result::Result<Vec<u8>, FlussError> {
        match ApiKey::from(api_key) {
            ApiKey::ApiVersion => Ok(ApiVersionsResponse {
                api_versions: vec![
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::ApiVersion)),
                        min_version: 0,
                        max_version: 0,
                    },
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::MetaData)),
                        min_version: 0,
                        max_version: 0,
                    },
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::CreatePartition)),
                        min_version: 0,
                        max_version: 0,
                    },
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::GetTable)),
                        min_version: 0,
                        max_version: 0,
                    },
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::InitWriter)),
                        min_version: 0,
                        max_version: 0,
                    },
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::ProduceLog)),
                        min_version: 0,
                        max_version: i32::from(
                            self.produce_log_max_version.load(Ordering::Relaxed),
                        ),
                    },
                    PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::PutKv)),
                        min_version: 0,
                        max_version: i32::from(self.put_kv_max_version.load(Ordering::Relaxed)),
                    },
                ],
                server_type: None,
            }
            .encode_to_vec()),
            ApiKey::MetaData => {
                let request =
                    crate::proto::MetadataRequest::decode(body).expect("metadata request");
                let partitions = self.partitions.lock();
                let mut partition_metas = Vec::new();
                for path in request.partitions_path {
                    let partition_name = path.partition_name.expect("partition name");
                    self.metadata_partition_requests
                        .lock()
                        .push(partition_name.clone());
                    let partition_id = *partitions
                        .get(&partition_name)
                        .ok_or(FlussError::PartitionNotExists)?;
                    let current_table_id = self.table_id.load(Ordering::Relaxed);
                    partition_metas.push(crate::proto::PbPartitionMetadata {
                        table_id: current_table_id,
                        partition_name,
                        partition_id,
                        bucket_metadata: vec![crate::proto::PbBucketMetadata {
                            bucket_id: 0,
                            leader_id: Some(1),
                            ..Default::default()
                        }],
                        bucket_count: Some(1),
                    });
                }
                let node = |node_id| crate::proto::PbServerNode {
                    node_id,
                    host: "127.0.0.1".to_string(),
                    port: i32::from(self.port),
                    ..Default::default()
                };
                let current_table_id = self.table_id.load(Ordering::Relaxed);
                let table_metadata = request
                    .table_path
                    .iter()
                    .map(|_| crate::proto::PbTableMetadata {
                        table_path: PbTablePath {
                            database_name: "db".to_string(),
                            table_name: "hist".to_string(),
                        },
                        table_id: current_table_id,
                        schema_id: 1,
                        table_json: serde_json::to_vec(
                            &historical_table_descriptor_with_flag(
                                self.is_kv_table,
                                self.historical_enabled_override
                                    .lock()
                                    .as_deref()
                                    .unwrap_or(
                                        if self.historical_enabled.load(Ordering::Relaxed) {
                                            "true"
                                        } else {
                                            "false"
                                        },
                                    ),
                            )
                            .serialize_json()
                            .expect("table json"),
                        )
                        .expect("table json"),
                        ..Default::default()
                    })
                    .collect();
                Ok(crate::proto::MetadataResponse {
                    coordinator_server: Some(node(0)),
                    tablet_servers: vec![node(1)],
                    table_metadata,
                    partition_metadata: partition_metas,
                }
                .encode_to_vec())
            }
            ApiKey::CreatePartition => {
                let request = crate::proto::CreatePartitionRequest::decode(body)
                    .expect("create partition request");
                let partition_name = request.partition_spec.partition_key_values[0].value.clone();
                self.create_requests.lock().push(partition_name.clone());
                let mut partitions = self.partitions.lock();
                let next_id = partitions.values().max().map_or(10, |id| id + 1);
                partitions.entry(partition_name).or_insert(next_id);
                Ok(crate::proto::CreatePartitionResponse {}.encode_to_vec())
            }
            ApiKey::ProduceLog => {
                let request =
                    crate::proto::ProduceLogRequest::decode(body).expect("produce log request");
                let mut recorded = Vec::with_capacity(request.buckets_req.len());
                let mut recorded_seqs = Vec::with_capacity(request.buckets_req.len());
                let mut recorded_payloads = Vec::with_capacity(request.buckets_req.len());
                if let Some(header_err) = self.fail_write_header_once.lock().take() {
                    for bucket in &request.buckets_req {
                        recorded.push(RecordedWrite {
                            is_kv: false,
                            partition_id: bucket.partition_id,
                            bucket_id: bucket.bucket_id,
                            original_partition_name: bucket.original_partition_name.clone(),
                        });
                    }
                    self.write_requests.lock().push(recorded);
                    return Err(header_err);
                }
                let mut resps = Vec::with_capacity(request.buckets_req.len());
                let mut bucket_errors_sent = HashSet::new();
                for bucket in request.buckets_req {
                    let payload = bucket.records;
                    let log_batch = crate::record::LogRecordBatch::new(payload.clone());
                    log_batch
                        .ensure_valid()
                        .expect("valid produce log batch payload");
                    recorded_seqs.push((
                        bucket.original_partition_name.clone(),
                        log_batch.batch_sequence(),
                    ));
                    recorded_payloads.push((bucket.original_partition_name.clone(), payload));
                    recorded.push(RecordedWrite {
                        is_kv: false,
                        partition_id: bucket.partition_id,
                        bucket_id: bucket.bucket_id,
                        original_partition_name: bucket.original_partition_name.clone(),
                    });
                    if let Some(pid) = bucket.partition_id {
                        if let Some(routing_err) =
                            self.bucket_routing_error_once.lock().remove(&pid)
                        {
                            bucket_errors_sent.insert(pid);
                            resps.push(PbProduceLogRespForBucket {
                                partition_id: Some(pid),
                                bucket_id: bucket.bucket_id,
                                base_offset: None,
                                error_code: Some(routing_err.code()),
                                error_message: Some(routing_err.message().to_string()),
                                original_partition_name: None,
                            });
                            continue;
                        }
                        if bucket_errors_sent.contains(&pid) {
                            continue;
                        }
                    }
                    let error = self.take_write_error(
                        bucket.partition_id,
                        bucket.original_partition_name.as_deref(),
                    );
                    resps.push(PbProduceLogRespForBucket {
                        partition_id: bucket.partition_id,
                        bucket_id: bucket.bucket_id,
                        base_offset: error.is_none().then_some(0),
                        error_code: error.map(|e| e.code()),
                        error_message: error.map(|e| e.message().to_string()),
                        original_partition_name: bucket.original_partition_name,
                    });
                }
                self.write_requests.lock().push(recorded);
                self.write_sequences.lock().push(recorded_seqs);
                self.write_payloads.lock().push(recorded_payloads);
                Ok(ProduceLogResponse {
                    buckets_resp: resps,
                }
                .encode_to_vec())
            }
            ApiKey::PutKv => {
                let request = crate::proto::PutKvRequest::decode(body).expect("put kv request");
                let mut recorded = Vec::with_capacity(request.buckets_req.len());
                let mut recorded_seqs = Vec::with_capacity(request.buckets_req.len());
                if let Some(header_err) = self.fail_write_header_once.lock().take() {
                    for bucket in &request.buckets_req {
                        recorded.push(RecordedWrite {
                            is_kv: true,
                            partition_id: bucket.partition_id,
                            bucket_id: bucket.bucket_id,
                            original_partition_name: bucket.original_partition_name.clone(),
                        });
                    }
                    self.write_requests.lock().push(recorded);
                    return Err(header_err);
                }
                let mut resps = Vec::with_capacity(request.buckets_req.len());
                let mut bucket_errors_sent = HashSet::new();
                for bucket in request.buckets_req {
                    let kv_batch = crate::record::kv::KvRecordBatch::new(bucket.records, 0);
                    assert!(kv_batch.is_valid(), "valid put kv batch payload");
                    recorded_seqs.push((
                        bucket.original_partition_name.clone(),
                        kv_batch.batch_sequence().expect("kv batch sequence"),
                    ));
                    recorded.push(RecordedWrite {
                        is_kv: true,
                        partition_id: bucket.partition_id,
                        bucket_id: bucket.bucket_id,
                        original_partition_name: bucket.original_partition_name.clone(),
                    });
                    if let Some(pid) = bucket.partition_id {
                        if let Some(routing_err) =
                            self.bucket_routing_error_once.lock().remove(&pid)
                        {
                            bucket_errors_sent.insert(pid);
                            resps.push(PbPutKvRespForBucket {
                                partition_id: Some(pid),
                                bucket_id: bucket.bucket_id,
                                error_code: Some(routing_err.code()),
                                error_message: Some(routing_err.message().to_string()),
                                log_end_offset: None,
                                pressure: None,
                                original_partition_name: None,
                            });
                            continue;
                        }
                        if bucket_errors_sent.contains(&pid) {
                            continue;
                        }
                    }
                    let error = self.take_write_error(
                        bucket.partition_id,
                        bucket.original_partition_name.as_deref(),
                    );
                    resps.push(PbPutKvRespForBucket {
                        partition_id: bucket.partition_id,
                        bucket_id: bucket.bucket_id,
                        error_code: error.map(|e| e.code()),
                        error_message: error.map(|e| e.message().to_string()),
                        log_end_offset: error.is_none().then_some(1),
                        pressure: None,
                        original_partition_name: bucket.original_partition_name,
                    });
                }
                self.write_requests.lock().push(recorded);
                self.write_sequences.lock().push(recorded_seqs);
                Ok(PutKvResponse {
                    buckets_resp: resps,
                }
                .encode_to_vec())
            }
            ApiKey::InitWriter => {
                Ok(crate::proto::InitWriterResponse { writer_id: 42 }.encode_to_vec())
            }
            ApiKey::GetTable => Ok(crate::proto::GetTableInfoResponse {
                table_id: self.table_id.load(Ordering::Relaxed),
                schema_id: 1,
                table_json: serde_json::to_vec(
                    &historical_table_descriptor(
                        self.is_kv_table,
                        self.historical_enabled.load(Ordering::Relaxed),
                    )
                    .serialize_json()
                    .expect("table json"),
                )
                .expect("table json"),
                created_time: 0,
                modified_time: 0,
                ..Default::default()
            }
            .encode_to_vec()),
            _ => Err(FlussError::UnknownServerError),
        }
    }

    fn take_write_error(
        &self,
        partition_id: Option<PartitionId>,
        original_partition_name: Option<&str>,
    ) -> Option<FlussError> {
        if let Some(pid) = partition_id {
            if self.dropped_partition_ids.lock().contains(&pid) {
                return Some(FlussError::UnknownTableOrBucketException);
            }
        }
        self.fail_once
            .lock()
            .remove(&(partition_id, original_partition_name.map(str::to_string)))
    }
}

fn historical_table_descriptor(is_kv: bool, historical_enabled: bool) -> TableDescriptor {
    historical_table_descriptor_with_flag(is_kv, if historical_enabled { "true" } else { "false" })
}

fn historical_table_descriptor_with_flag(
    is_kv: bool,
    historical_enabled_value: &str,
) -> TableDescriptor {
    let mut schema_builder = Schema::builder()
        .column("id", DataTypes::int())
        .column("dt", DataTypes::string());
    if is_kv {
        schema_builder = schema_builder
            .primary_key(vec!["id", "dt"])
            .expect("primary key");
    }
    let schema = schema_builder.build().expect("schema");
    TableDescriptor::builder()
        .schema(schema)
        .partitioned_by(vec!["dt"])
        .distributed_by(Some(1), vec![])
        .property("table.datalake.enabled", "true")
        .property("table.datalake.format", "paimon")
        .property(
            "table.datalake.historical-partition.enabled",
            historical_enabled_value,
        )
        .property("table.auto-partition.enabled", "true")
        .property("table.auto-partition.time-unit", "DAY")
        .property("table.auto-partition.num-retention", "7")
        .property("table.auto-partition.time-zone", "UTC")
        .build()
        .expect("descriptor")
}

fn build_historical_stack(
    port: u16,
    is_kv: bool,
    create_partitions: bool,
    initial_partitions: &[(&str, PartitionId)],
) -> (Sender, Arc<Metadata>, Arc<TableInfo>) {
    build_stack_with_historical_flag(port, is_kv, true, create_partitions, initial_partitions)
}

fn build_stack_with_historical_flag(
    port: u16,
    is_kv: bool,
    historical_enabled: bool,
    create_partitions: bool,
    initial_partitions: &[(&str, PartitionId)],
) -> (Sender, Arc<Metadata>, Arc<TableInfo>) {
    build_stack_with_options(
        port,
        is_kv,
        historical_enabled,
        create_partitions,
        20,
        initial_partitions,
    )
}

fn build_stack_with_options(
    port: u16,
    is_kv: bool,
    historical_enabled: bool,
    create_partitions: bool,
    max_throttle_ms: u64,
    initial_partitions: &[(&str, PartitionId)],
) -> (Sender, Arc<Metadata>, Arc<TableInfo>) {
    let table_path = TablePath::new("db", "hist");
    let descriptor = historical_table_descriptor(is_kv, historical_enabled);
    let table_info = TableInfo::of(table_path.clone(), 1, 1, descriptor, 0, 0);
    let node = |id, server_type| {
        ServerNode::new(id, "127.0.0.1".to_string(), u32::from(port), server_type)
    };
    let ts = node(1, ServerType::TabletServer);

    let mut locations = HashMap::new();
    let mut partitions_by_path = HashMap::new();
    let mut bucket_counts = HashMap::new();
    for (name, pid) in initial_partitions {
        let phys = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_path.clone()),
            Some((*name).to_string()),
        ));
        let tb = TableBucket::new_with_partition(1, Some(*pid), 0);
        locations.insert(
            Arc::clone(&phys),
            vec![crate::cluster::BucketLocation::new(
                tb,
                Some(ts.clone()),
                Arc::clone(&phys),
            )],
        );
        partitions_by_path.insert(phys, *pid);
        bucket_counts.insert(TableOrPartition::Partition(*pid), 1);
    }

    let cluster = Cluster::new(
        Some(node(0, ServerType::CoordinatorServer)),
        HashMap::from([(1, ts)]),
        locations,
        HashMap::from([(table_path.clone(), 1)]),
        HashMap::from([(table_path, table_info.clone())]),
        partitions_by_path,
        bucket_counts,
    );
    let metadata = Arc::new(Metadata::new_for_test(Arc::new(cluster)));
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let config = Config {
        writer_kv_backpressure_max_throttle_ms: max_throttle_ms,
        ..Default::default()
    };
    let accumulator = Arc::new(RecordAccumulator::new(config, Arc::clone(&idempotence)));
    let mut sender = Sender::new(
        Arc::clone(&metadata),
        accumulator,
        1024 * 1024,
        5_000,
        -1,
        i32::MAX,
        0,
        0,
        idempotence,
        Arc::new(crate::metrics::WriterMetrics::new()),
    );
    if create_partitions {
        sender = sender.with_partition_creator(Arc::new(FlussAdmin::new(
            Arc::new(crate::rpc::RpcClient::new()),
            Arc::clone(&metadata),
        )));
    }
    (sender, metadata, Arc::new(table_info))
}

fn enqueue_record(
    sender: &Sender,
    table_info: &Arc<TableInfo>,
    is_kv: bool,
    partition_name: &str,
    id: i32,
) -> (Arc<PhysicalTablePath>, ResultHandle) {
    let path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some(partition_name.to_string()),
    ));
    let handle = if is_kv {
        let key = Bytes::from(id.to_be_bytes().to_vec());
        let value = Bytes::from(partition_name.as_bytes().to_vec());
        let record = WriteRecord::for_upsert(
            Arc::clone(table_info),
            Arc::clone(&path),
            1,
            key.clone(),
            Some(key),
            WriteFormat::CompactedKv,
            None,
            Some(crate::client::RowBytes::Owned(value)),
        );
        sender
            .accumulator
            .append(&record, 0, &sender.metadata.get_cluster(), false)
            .expect("append kv")
            .result_handle
            .expect("result handle")
    } else {
        let row = GenericRow {
            values: vec![Datum::Int32(id), Datum::String(partition_name.into())],
        };
        let record = WriteRecord::for_append(Arc::clone(table_info), Arc::clone(&path), 1, &row);
        sender
            .accumulator
            .append(&record, 0, &sender.metadata.get_cluster(), false)
            .expect("append log")
            .result_handle
            .expect("result handle")
    };
    sender.accumulator.wakeup_sender();
    (path, handle)
}

async fn run_sender_until<F, T>(sender: Arc<Sender>, body: F) -> T
where
    F: Future<Output = T>,
{
    let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
    let running = Arc::clone(&sender);
    let sender_task = tokio::spawn(async move { running.run_with_shutdown(shutdown_rx).await });
    let result = body.await;
    drop(shutdown_tx);
    sender_task
        .await
        .expect("sender task")
        .expect("sender exit");
    result
}

#[tokio::test]
async fn expired_partition_routes_to_historical_for_log_and_kv() {
    for (is_kv, create_partitions) in [(false, true), (false, false), (true, true), (true, false)] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            )
            .await;
            let (sender, _metadata, table_info) =
                build_historical_stack(server.port, is_kv, create_partitions, &[]);
            let sender = Arc::new(sender);

            let (_, handle) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
            sender.accumulator.close();

            run_sender_until(Arc::clone(&sender), async {
                let result = handle.wait().await.expect("result");
                assert!(
                    result.is_ok(),
                    "expected historical write to succeed (is_kv={is_kv}, create_partitions={create_partitions}), got {result:?}"
                );
            })
            .await;

            assert!(
                server.create_requests.lock().is_empty(),
                "expired partition must not trigger CreatePartition"
            );
            let requests = server.write_requests.lock().clone();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0],
                vec![RecordedWrite {
                    is_kv,
                    partition_id: Some(HISTORICAL_PARTITION_ID),
                    bucket_id: 0,
                    original_partition_name: Some("20200101".to_string()),
                }]
            );
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn multiple_expired_partitions_and_normal_partition_split_requests_and_correlate_responses() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 10),
                ],
            )
            .await;
            server.fail_once.lock().insert(
                (Some(HISTORICAL_PARTITION_ID), Some("20200101".to_string())),
                FlussError::AuthorizationException,
            );
            let (sender, _metadata, table_info) = build_historical_stack(
                server.port,
                is_kv,
                false,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 10),
                ],
            );
            let sender = Arc::new(sender);

            let (p1, h1) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
            let (p2, h2) = enqueue_record(&sender, &table_info, is_kv, "20200102", 2);
            let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
                Arc::new(table_info.table_path.clone()),
                Some(HISTORICAL_PARTITION_VALUE.to_string()),
            ));
            assert_eq!(
                sender.accumulator.reroute_queued_writes_to_historical(
                    &p1,
                    reroute_target(Arc::clone(&historical_path))
                ),
                Some(1)
            );
            assert_eq!(
                sender
                    .accumulator
                    .reroute_queued_writes_to_historical(&p2, reroute_target(historical_path)),
                Some(1)
            );
            let (_, h_normal) = enqueue_record(&sender, &table_info, is_kv, "20990101", 3);
            sender.accumulator.close();

            run_sender_until(Arc::clone(&sender), async {
                let err = h1
                    .wait()
                    .await
                    .expect("h1")
                    .expect_err("20200101 must receive its correlated error");
                assert!(
                    matches!(
                        err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::AuthorizationException.code()
                    ),
                    "expected AuthorizationException for 20200101, got {err:?}"
                );
                assert!(h2.wait().await.expect("h2").is_ok());
                assert!(h_normal.wait().await.expect("h_normal").is_ok());
            })
            .await;

            let requests = server.write_requests.lock().clone();
            assert_eq!(
                requests.len(),
                2,
                "expected 1 normal + 1 historical RPC: {requests:?}"
            );
            for req in &requests {
                let has_normal = req.iter().any(|w| w.original_partition_name.is_none());
                let has_hist = req.iter().any(|w| w.original_partition_name.is_some());
                assert!(
                    !(has_normal && has_hist),
                    "mixed normal and historical writes in one RPC: {req:?}"
                );
            }
            let all_writes: Vec<RecordedWrite> = requests.into_iter().flatten().collect();
            assert_eq!(all_writes.len(), 3);
            assert!(all_writes.contains(&RecordedWrite {
                is_kv,
                partition_id: Some(HISTORICAL_PARTITION_ID),
                bucket_id: 0,
                original_partition_name: Some("20200101".to_string()),
            }));
            assert!(all_writes.contains(&RecordedWrite {
                is_kv,
                partition_id: Some(HISTORICAL_PARTITION_ID),
                bucket_id: 0,
                original_partition_name: Some("20200102".to_string()),
            }));
            assert!(all_writes.contains(&RecordedWrite {
                is_kv,
                partition_id: Some(10),
                bucket_id: 0,
                original_partition_name: None,
            }));
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn cached_expired_partition_is_rechecked_before_sending() {
    for server_retains_partition in [false, true] {
        bounded(async move {
            let server_partitions: &[(&str, PartitionId)] = if server_retains_partition {
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20200101", 10),
                ]
            } else {
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)]
            };
            let (server, server_task) = HistoricalServer::start(false, server_partitions).await;
            let (sender, metadata, table_info) =
                build_historical_stack(server.port, false, true, &[("20200101", 10)]);
            let sender = Arc::new(sender);

            let (path, handle) = enqueue_record(&sender, &table_info, false, "20200101", 1);
            sender.accumulator.close();

            run_sender_until(Arc::clone(&sender), async {
                assert!(handle.wait().await.expect("result").is_ok());
            })
            .await;

            assert_eq!(
                metadata.get_cluster().get_partition_id(&path),
                if server_retains_partition {
                    Some(10)
                } else {
                    None
                }
            );

            let all_writes: Vec<RecordedWrite> = server
                .write_requests
                .lock()
                .iter()
                .flatten()
                .cloned()
                .collect();
            let expected = if server_retains_partition {
                RecordedWrite {
                    is_kv: false,
                    partition_id: Some(10),
                    bucket_id: 0,
                    original_partition_name: None,
                }
            } else {
                RecordedWrite {
                    is_kv: false,
                    partition_id: Some(HISTORICAL_PARTITION_ID),
                    bucket_id: 0,
                    original_partition_name: Some("20200101".to_string()),
                }
            };
            assert_eq!(all_writes, vec![expected]);
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn sequenced_batch_for_dropped_original_partition_fails_instead_of_rerouting() {
    bounded(async {
        let (server, server_task) = HistoricalServer::start(
            false,
            &[
                (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                ("20200101", 10),
            ],
        )
        .await;
        server.partitions.lock().remove("20200101");
        server.dropped_partition_ids.lock().insert(10);

        let (sender, _metadata, table_info) =
            build_historical_stack(server.port, false, true, &[("20200101", 10)]);
        let sender = Arc::new(sender);

        let (path, sequenced_handle) = enqueue_record(&sender, &table_info, false, "20200101", 1);
        sender.accumulator.clear_retirement_check(&path);

        run_sender_until(Arc::clone(&sender), async {
            let err = sequenced_handle
                .wait()
                .await
                .expect("result")
                .expect_err("sequenced batch must fail");
            assert!(
                matches!(
                    err,
                    broadcast::Error::WriteFailed { code, .. }
                        if code == FlussError::PartitionNotExists.code()
                ),
                "expected PartitionNotExists, got {err:?}"
            );

            let (_, fresh_handle) = enqueue_record(&sender, &table_info, false, "20200101", 2);
            sender.accumulator.close();
            assert!(fresh_handle.wait().await.expect("fresh").is_ok());
        })
        .await;

        let all_writes: Vec<RecordedWrite> = server
            .write_requests
            .lock()
            .iter()
            .flatten()
            .cloned()
            .collect();
        assert_eq!(
            all_writes.last(),
            Some(&RecordedWrite {
                is_kv: false,
                partition_id: Some(HISTORICAL_PARTITION_ID),
                bucket_id: 0,
                original_partition_name: Some("20200101".to_string()),
            })
        );
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn missing_historical_target_fails_writes_without_trying_to_create_historical_partition() {
    bounded(async {
        let (server, server_task) = HistoricalServer::start(false, &[]).await;
        let (sender, _metadata, table_info) = build_historical_stack(server.port, false, true, &[]);
        let sender = Arc::new(sender);

        let (_, handle) = enqueue_record(&sender, &table_info, false, "20200101", 1);
        sender.accumulator.close();

        run_sender_until(Arc::clone(&sender), async {
            let err = handle
                .wait()
                .await
                .expect("result")
                .expect_err("must fail without __historical__");
            assert!(
                matches!(
                    err,
                    broadcast::Error::WriteFailed { code, .. }
                        if code == FlussError::PartitionNotExists.code()
                ),
                "expected PartitionNotExists, got {err:?}"
            );
        })
        .await;

        assert!(
            server.create_requests.lock().is_empty(),
            "must never attempt to create __historical__ or expired partition"
        );
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn non_routed_missing_partition_respects_dynamic_partition_creation() {
    for (historical_enabled, partition_name) in [(true, "20990101"), (false, "20200101")] {
        for create_partitions in [true, false] {
            bounded(async move {
                let (server, server_task) = HistoricalServer::start(
                    false,
                    &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
                )
                .await;
                server
                    .historical_enabled
                    .store(historical_enabled, Ordering::Relaxed);
                let (sender, _metadata, table_info) = build_stack_with_historical_flag(
                    server.port,
                    false,
                    historical_enabled,
                    create_partitions,
                    &[],
                );
                let sender = Arc::new(sender);

                let (_, handle) = enqueue_record(&sender, &table_info, false, partition_name, 1);
                sender.accumulator.close();

                run_sender_until(Arc::clone(&sender), async {
                    let result = handle.wait().await.expect("result");
                    if create_partitions {
                        assert!(result.is_ok());
                    } else {
                        assert!(
                            matches!(
                                result,
                                Err(broadcast::Error::WriteFailed { code, .. })
                                    if code == FlussError::PartitionNotExists.code()
                            ),
                            "expected PartitionNotExists when dynamic creation is disabled, got {result:?}"
                        );
                    }
                })
                .await;

                if create_partitions {
                    assert_eq!(
                        *server.create_requests.lock(),
                        vec![partition_name.to_string()]
                    );
                    let all_writes: Vec<RecordedWrite> = server
                        .write_requests
                        .lock()
                        .iter()
                        .flatten()
                        .cloned()
                        .collect();
                    assert_eq!(all_writes.len(), 1);
                    assert_eq!(all_writes[0].original_partition_name, None);
                    assert_ne!(all_writes[0].partition_id, Some(HISTORICAL_PARTITION_ID));
                } else {
                    assert!(server.create_requests.lock().is_empty());
                    assert!(server.write_requests.lock().is_empty());
                }
                server_task.abort();
            })
            .await;
        }
    }
}

#[tokio::test]
async fn historical_partition_throttled_and_not_leader_retry_via_historical_target() {
    bounded(async {
        let (server, server_task) = HistoricalServer::start(
            true,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        )
        .await;
        server.fail_once.lock().insert(
            (Some(HISTORICAL_PARTITION_ID), Some("20200101".to_string())),
            FlussError::HistoricalPartitionThrottled,
        );
        let (sender, _metadata, table_info) = build_historical_stack(server.port, true, false, &[]);
        let sender = Arc::new(sender);

        let (_, handle) = enqueue_record(&sender, &table_info, true, "20200101", 1);
        sender.accumulator.close();

        run_sender_until(Arc::clone(&sender), async {
            assert!(handle.wait().await.expect("result").is_ok());
        })
        .await;

        assert_eq!(server.write_requests.lock().len(), 2);

        let (server2, server2_task) = HistoricalServer::start(
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        )
        .await;
        server2.fail_once.lock().insert(
            (Some(HISTORICAL_PARTITION_ID), Some("20200102".to_string())),
            FlussError::NotLeaderOrFollower,
        );
        let (sender2, _metadata2, table_info2) =
            build_historical_stack(server2.port, false, false, &[]);
        let sender2 = Arc::new(sender2);

        let (_, handle2) = enqueue_record(&sender2, &table_info2, false, "20200102", 2);
        sender2.accumulator.close();

        run_sender_until(Arc::clone(&sender2), async {
            assert!(handle2.wait().await.expect("result2").is_ok());
        })
        .await;

        assert_eq!(server2.write_requests.lock().len(), 2);
        let meta_reqs = server2.metadata_partition_requests.lock().clone();
        assert!(
            meta_reqs
                .iter()
                .filter(|p| p.as_str() == HISTORICAL_PARTITION_VALUE)
                .count()
                >= 2,
            "expected NotLeaderOrFollower refresh to target __historical__, got {meta_reqs:?}"
        );

        server_task.abort();
        server2_task.abort();
    })
    .await;
}

#[tokio::test]
async fn historical_write_fails_with_unsupported_version_on_old_server() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            )
            .await;
            if is_kv {
                server.put_kv_max_version.store(2, Ordering::Relaxed);
            } else {
                server.produce_log_max_version.store(0, Ordering::Relaxed);
            }
            let (sender, _metadata, table_info) =
                build_historical_stack(server.port, is_kv, false, &[]);
            let sender = Arc::new(sender);

            let (_, handle) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
            sender.accumulator.close();

            run_sender_until(Arc::clone(&sender), async {
                let err = handle
                    .wait()
                    .await
                    .expect("result")
                    .expect_err("must fail on legacy write API version");
                assert!(
                    matches!(
                        err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::UnsupportedVersion.code()
                    ),
                    "expected UnsupportedVersion (is_kv={is_kv}), got {err:?}"
                );
            })
            .await;

            assert!(server.write_requests.lock().is_empty());
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn in_flight_original_write_prevents_rerouting_and_fails_queued_batches() {
    for in_flight_succeeds in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                false,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20200101", 10),
                    ("20990101", 20),
                ],
            )
            .await;
            *server.hold_write_for_partition.lock() = Some(10);

            let (sender, _metadata, table_info) = build_historical_stack(
                server.port,
                false,
                true,
                &[("20200101", 10), ("20990101", 20)],
            );
            let sender = Arc::new(sender);

            let (path, in_flight_handle) =
                enqueue_record(&sender, &table_info, false, "20200101", 1);
            sender.accumulator.clear_retirement_check(&path);

            run_sender_until(Arc::clone(&sender), async {
                server.write_held.notified().await;

                server.partitions.lock().remove("20200101");
                if !in_flight_succeeds {
                    server.dropped_partition_ids.lock().insert(10);
                }

                let (_, queued_handle) = enqueue_record(&sender, &table_info, false, "20200101", 2);

                let outcome = sender.refresh_partition(&path).await;
                assert_eq!(outcome, RefreshOutcome::Done);

                let queued_err = queued_handle
                    .wait()
                    .await
                    .expect("queued result")
                    .expect_err("queued batch must fail while in-flight write exists");
                assert!(
                    matches!(
                        queued_err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::PartitionNotExists.code()
                    ),
                    "expected PartitionNotExists, got {queued_err:?}"
                );

                let (_, second_queued_handle) =
                    enqueue_record(&sender, &table_info, false, "20200101", 3);
                let second_outcome = sender.refresh_partition(&path).await;
                assert_eq!(second_outcome, RefreshOutcome::Done);
                let second_queued_err = second_queued_handle
                    .wait()
                    .await
                    .expect("second queued result")
                    .expect_err("second refresh must still block while in-flight write exists");
                assert!(
                    matches!(
                        second_queued_err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::PartitionNotExists.code()
                    ),
                    "expected PartitionNotExists on second refresh, got {second_queued_err:?}"
                );
                assert!(server.create_requests.lock().is_empty());
                assert!(
                    server
                        .write_requests
                        .lock()
                        .iter()
                        .flatten()
                        .all(|w| w.partition_id != Some(HISTORICAL_PARTITION_ID))
                );

                let (_, other_partition_handle) =
                    enqueue_record(&sender, &table_info, false, "20990101", 4);
                assert!(
                    other_partition_handle
                        .wait()
                        .await
                        .expect("other partition result")
                        .is_ok()
                );

                server.release_write.notify_one();
                let in_flight_result = in_flight_handle.wait().await.expect("in-flight result");
                if in_flight_succeeds {
                    assert!(
                        in_flight_result.is_ok(),
                        "expected late ack to succeed, got {in_flight_result:?}"
                    );
                } else {
                    let in_flight_err =
                        in_flight_result.expect_err("in-flight sequenced batch must fail");
                    assert!(
                        matches!(
                            in_flight_err,
                            broadcast::Error::WriteFailed { code, .. }
                                if code == FlussError::PartitionNotExists.code()
                        ),
                        "expected PartitionNotExists, got {in_flight_err:?}"
                    );
                }
                sender.accumulator.close();
            })
            .await;

            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn dropped_historical_target_fails_all_routed_original_partitions() {
    bounded(async {
        let (server, server_task) = HistoricalServer::start(false, &[]).await;
        server
            .dropped_partition_ids
            .lock()
            .insert(HISTORICAL_PARTITION_ID);
        let (sender, metadata, table_info) = build_historical_stack(
            server.port,
            false,
            true,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        );
        let sender = Arc::new(sender);

        let (p1, h1) = enqueue_record(&sender, &table_info, false, "20200101", 1);
        let (p2, h2) = enqueue_record(&sender, &table_info, false, "20200102", 2);
        let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_info.table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        assert_eq!(
            sender.accumulator.reroute_queued_writes_to_historical(
                &p1,
                reroute_target(Arc::clone(&historical_path)),
            ),
            Some(1)
        );
        assert_eq!(
            sender.accumulator.reroute_queued_writes_to_historical(
                &p2,
                reroute_target(Arc::clone(&historical_path)),
            ),
            Some(1)
        );
        sender.accumulator.close();

        run_sender_until(Arc::clone(&sender), async {
            for handle in [h1, h2] {
                let err = handle
                    .wait()
                    .await
                    .expect("result")
                    .expect_err("must fail when __historical__ is dropped");
                assert!(
                    matches!(
                        err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::PartitionNotExists.code()
                    ),
                    "expected PartitionNotExists, got {err:?}"
                );
            }
        })
        .await;
        assert!(
            metadata
                .get_cluster()
                .get_partition_id(&historical_path)
                .is_none()
        );
        assert!(server.create_requests.lock().is_empty());
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn bucket_level_routing_error_fans_out_to_all_historical_batches_without_panicking() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            )
            .await;
            server
                .bucket_routing_error_once
                .lock()
                .insert(HISTORICAL_PARTITION_ID, FlussError::NotLeaderOrFollower);
            let (sender, _metadata, table_info) = build_historical_stack(
                server.port,
                is_kv,
                false,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            );
            let sender = Arc::new(sender);

            let (p1, h1) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
            let (p2, h2) = enqueue_record(&sender, &table_info, is_kv, "20200102", 2);
            let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
                Arc::new(table_info.table_path.clone()),
                Some(HISTORICAL_PARTITION_VALUE.to_string()),
            ));
            assert_eq!(
                sender.accumulator.reroute_queued_writes_to_historical(
                    &p1,
                    reroute_target(Arc::clone(&historical_path))
                ),
                Some(1)
            );
            assert_eq!(
                sender
                    .accumulator
                    .reroute_queued_writes_to_historical(&p2, reroute_target(historical_path)),
                Some(1)
            );
            sender.accumulator.close();

            run_sender_until(Arc::clone(&sender), async {
                assert!(h1.wait().await.expect("h1").is_ok());
                assert!(h2.wait().await.expect("h2").is_ok());
            })
            .await;

            assert!(
                server.write_requests.lock().len() >= 2,
                "expected retry after bucket-level NotLeaderOrFollower"
            );
            server_task.abort();
        })
        .await;
    }

    bounded(async {
        let (server, server_task) = HistoricalServer::start(
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        )
        .await;
        let (sender, metadata, table_info) = build_historical_stack(
            server.port,
            false,
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        );
        let (p1, h1) = enqueue_record(&sender, &table_info, false, "20200101", 1);
        let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_info.table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        assert_eq!(
            sender
                .accumulator
                .reroute_queued_writes_to_historical(&p1, reroute_target(historical_path)),
            Some(1)
        );
        sender.accumulator.close();
        let cluster = metadata.get_cluster();
        let ready = sender.accumulator.ready(&cluster).expect("ready");
        let mut drained = sender
            .accumulator
            .drain(cluster, &ready.ready_nodes, i32::MAX)
            .expect("drain");
        let batch = drained
            .remove(&1)
            .expect("batches")
            .pop()
            .expect("historical batch");
        let key = WriteBatchKey::from_batch(&batch);
        let mut records_by_key = HashMap::from([(key, batch)]);
        let unmatched_response = ProduceLogResponse {
            buckets_resp: vec![PbProduceLogRespForBucket {
                partition_id: Some(HISTORICAL_PARTITION_ID),
                bucket_id: 0,
                base_offset: Some(0),
                error_code: None,
                error_message: None,
                original_partition_name: None,
            }],
        };
        sender
            .handle_write_response(1, &mut records_by_key, unmatched_response)
            .await
            .expect("unmatched response must not error or panic");
        let err = h1
            .wait()
            .await
            .expect("h1")
            .expect_err("unmatched success response must fail batch diagnostically");
        assert!(matches!(
            err,
            broadcast::Error::WriteFailed { code, .. }
                if code == FlussError::UnknownServerError.code()
        ));

        let (sender2, metadata2, table_info2) = build_historical_stack(
            server.port,
            false,
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        );
        let (p2, h2) = enqueue_record(&sender2, &table_info2, false, "20200102", 2);
        let historical_path2 = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_info2.table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        assert_eq!(
            sender2
                .accumulator
                .reroute_queued_writes_to_historical(&p2, reroute_target(historical_path2)),
            Some(1)
        );
        sender2.accumulator.close();
        let cluster2 = metadata2.get_cluster();
        let ready2 = sender2.accumulator.ready(&cluster2).expect("ready");
        let mut drained2 = sender2
            .accumulator
            .drain(cluster2, &ready2.ready_nodes, i32::MAX)
            .expect("drain");
        let batch2 = drained2
            .remove(&1)
            .expect("batches")
            .pop()
            .expect("historical batch");
        let key2 = WriteBatchKey::from_batch(&batch2);
        let mut records_by_key2 = HashMap::from([(key2, batch2)]);
        let dup_entry = PbProduceLogRespForBucket {
            partition_id: Some(HISTORICAL_PARTITION_ID),
            bucket_id: 0,
            base_offset: Some(0),
            error_code: None,
            error_message: None,
            original_partition_name: Some("20200102".to_string()),
        };
        let duplicate_response = ProduceLogResponse {
            buckets_resp: vec![dup_entry.clone(), dup_entry],
        };
        sender2
            .handle_write_response(1, &mut records_by_key2, duplicate_response)
            .await
            .expect("duplicate response must not error or panic");
        assert!(h2.wait().await.expect("h2").is_ok());
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn recreated_table_without_historical_target_fails_old_table_historical_writes() {
    bounded(async {
        let (server, server_task) = HistoricalServer::start(false, &[("20990101", 20)]).await;
        server.table_id.store(2, Ordering::Relaxed);
        server.historical_enabled.store(false, Ordering::Relaxed);

        let (sender, metadata, old_table_info) = build_historical_stack(
            server.port,
            false,
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        );
        let sender = Arc::new(sender);

        let (old_p, old_handle) = enqueue_record(&sender, &old_table_info, false, "20200101", 1);
        let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(old_table_info.table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        assert_eq!(
            sender.accumulator.reroute_queued_writes_to_historical(
                &old_p,
                reroute_target(Arc::clone(&historical_path)),
            ),
            Some(1)
        );

        let outcome = sender.refresh_partition(&historical_path).await;
        assert_eq!(outcome, RefreshOutcome::Done);

        let err = old_handle
            .wait()
            .await
            .expect("old table result")
            .expect_err("old table historical write must fail with TableNotExist");
        assert!(
            matches!(
                err,
                broadcast::Error::WriteFailed { code, .. }
                    if code == FlussError::TableNotExist.code()
            ),
            "expected TableNotExist, got {err:?}"
        );
        assert!(!sender.accumulator.has_incomplete());

        let new_table_info = Arc::new(
            metadata
                .get_cluster()
                .get_table(&old_table_info.table_path)
                .expect("recreated table info")
                .clone(),
        );
        assert_eq!(new_table_info.table_id, 2);
        let (_, new_handle) = enqueue_record(&sender, &new_table_info, false, "20990101", 2);
        sender.accumulator.close();
        run_sender_until(Arc::clone(&sender), async {
            assert!(new_handle.wait().await.expect("new table write").is_ok());
        })
        .await;
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn recreated_partition_writes_go_to_replacement_id_for_both_dynamic_create_modes() {
    for create_partitions in [true, false] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                false,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 10),
                ],
            )
            .await;
            let (sender, metadata, table_info) =
                build_historical_stack(server.port, false, create_partitions, &[("20990101", 10)]);
            let sender = Arc::new(sender);

            let (path, h_before) = enqueue_record(&sender, &table_info, false, "20990101", 1);
            run_sender_until(Arc::clone(&sender), async {
                assert!(h_before.wait().await.expect("before").is_ok());

                server.partitions.lock().remove("20990101");
                server.dropped_partition_ids.lock().insert(10);

                if !create_partitions {
                    let (_, h_missing) = enqueue_record(&sender, &table_info, false, "20990101", 2);
                    let err = h_missing
                        .wait()
                        .await
                        .expect("missing")
                        .expect_err("must fail with PartitionNotExists when create is off");
                    assert!(matches!(
                        err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::PartitionNotExists.code()
                    ));
                    server.partitions.lock().insert("20990101".to_string(), 11);
                    metadata
                        .update_physical_table_metadata(std::slice::from_ref(&path))
                        .await
                        .expect("refresh replacement partition");
                } else {
                    server.partitions.lock().insert("20990101".to_string(), 11);
                    metadata
                        .update_physical_table_metadata(std::slice::from_ref(&path))
                        .await
                        .expect("refresh replacement partition");
                }

                let (_, h_after) = enqueue_record(&sender, &table_info, false, "20990101", 3);
                sender.accumulator.close();
                assert!(h_after.wait().await.expect("after").is_ok());
            })
            .await;

            let all_writes: Vec<RecordedWrite> = server
                .write_requests
                .lock()
                .iter()
                .flatten()
                .cloned()
                .collect();
            assert!(
                all_writes
                    .iter()
                    .all(|w| w.partition_id != Some(HISTORICAL_PARTITION_ID)),
                "non-expired recreated partition must never route to __historical__: {all_writes:?}"
            );
            assert_eq!(
                all_writes.last(),
                Some(&RecordedWrite {
                    is_kv: false,
                    partition_id: Some(11),
                    bucket_id: 0,
                    original_partition_name: None,
                })
            );
            server_task.abort();
        })
        .await;
    }

    bounded(async {
        let (server, server_task) = HistoricalServer::start(
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        )
        .await;
        let (sender, metadata, table_info) = build_historical_stack(server.port, false, false, &[]);
        let sender = Arc::new(sender);

        let (path, h_hist) = enqueue_record(&sender, &table_info, false, "20200101", 1);
        run_sender_until(Arc::clone(&sender), async {
            assert!(h_hist.wait().await.expect("historical").is_ok());

            server.partitions.lock().insert("20200101".to_string(), 11);
            metadata
                .update_physical_table_metadata(std::slice::from_ref(&path))
                .await
                .expect("refresh recreated partition");

            let (_, h_recreated) = enqueue_record(&sender, &table_info, false, "20200101", 2);
            sender.accumulator.close();
            assert!(h_recreated.wait().await.expect("recreated").is_ok());
        })
        .await;

        let all_writes: Vec<RecordedWrite> = server
            .write_requests
            .lock()
            .iter()
            .flatten()
            .cloned()
            .collect();
        assert_eq!(
            all_writes,
            vec![
                RecordedWrite {
                    is_kv: false,
                    partition_id: Some(HISTORICAL_PARTITION_ID),
                    bucket_id: 0,
                    original_partition_name: Some("20200101".to_string()),
                },
                RecordedWrite {
                    is_kv: false,
                    partition_id: Some(11),
                    bucket_id: 0,
                    original_partition_name: None,
                },
            ]
        );
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn public_writers_route_expired_partitions_and_reject_malformed_or_reserved_names() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 10),
                ],
            )
            .await;
            let conn = crate::client::FlussConnection::new(Config {
                bootstrap_servers: format!("127.0.0.1:{}", server.port),
                writer_dynamic_create_partition_enabled: false,
                writer_batch_timeout_ms: 5,
                ..Default::default()
            })
            .await
            .expect("connection");
            let table = conn
                .get_table(&TablePath::new("db", "hist"))
                .await
                .expect("table");

            let make_row = |id: i32, dt: &str| {
                let mut row = GenericRow::new(2);
                row.set_field(0, id);
                row.set_field(1, dt.to_string());
                row
            };

            if is_kv {
                let writer = table
                    .new_upsert()
                    .expect("new_upsert")
                    .create_writer()
                    .expect("upsert writer");
                writer
                    .upsert(&make_row(1, "20200101"))
                    .expect("enqueue expired")
                    .await
                    .expect("expired upsert must route to __historical__");
                writer
                    .upsert(&make_row(4, "20990101"))
                    .expect("enqueue active")
                    .await
                    .expect("active upsert must route normally");

                assert!(matches!(
                    writer.upsert(&make_row(2, HISTORICAL_PARTITION_VALUE)),
                    Err(Error::IllegalArgument { .. })
                ));

                for bad_partition in ["000", "2020-01-01"] {
                    let err = writer
                        .upsert(&make_row(3, bad_partition))
                        .expect("enqueue malformed")
                        .await
                        .expect_err("malformed partition must not route to __historical__");
                    assert_eq!(err.api_error(), Some(FlussError::PartitionNotExists));
                }
            } else {
                let writer = table
                    .new_append()
                    .expect("new_append")
                    .create_writer()
                    .expect("append writer");
                writer
                    .append(&make_row(1, "20200101"))
                    .expect("enqueue expired")
                    .await
                    .expect("expired append must route to __historical__");
                writer
                    .append(&make_row(4, "20990101"))
                    .expect("enqueue active")
                    .await
                    .expect("active append must route normally");

                assert!(matches!(
                    writer.append(&make_row(2, HISTORICAL_PARTITION_VALUE)),
                    Err(Error::IllegalArgument { .. })
                ));

                for bad_partition in ["000", "2020-01-01"] {
                    let err = writer
                        .append(&make_row(3, bad_partition))
                        .expect("enqueue malformed")
                        .await
                        .expect_err("malformed partition must not route to __historical__");
                    assert_eq!(err.api_error(), Some(FlussError::PartitionNotExists));
                }
            }

            let all_writes: Vec<RecordedWrite> = server
                .write_requests
                .lock()
                .iter()
                .flatten()
                .cloned()
                .collect();
            assert_eq!(
                all_writes,
                vec![
                    RecordedWrite {
                        is_kv,
                        partition_id: Some(HISTORICAL_PARTITION_ID),
                        bucket_id: 0,
                        original_partition_name: Some("20200101".to_string()),
                    },
                    RecordedWrite {
                        is_kv,
                        partition_id: Some(10),
                        bucket_id: 0,
                        original_partition_name: None,
                    },
                ]
            );
            drop(table);
            drop(conn);
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn concurrent_original_partition_discovery_during_historical_refresh_uses_live_partition() {
    for initial_cached_id in [None, Some(20)] {
        for historical_exists in [true, false] {
            bounded(async move {
                let server_parts: Vec<(&str, PartitionId)> = if historical_exists {
                    vec![(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)]
                } else {
                    vec![]
                };
                let (server, server_task) = HistoricalServer::start(false, &server_parts).await;
                let initial_parts: Vec<(&str, PartitionId)> = initial_cached_id
                    .into_iter()
                    .map(|id| ("20200101", id))
                    .collect();
                let (sender, metadata, table_info) =
                    build_historical_stack(server.port, false, false, &initial_parts);
                let sender = Arc::new(sender);

                let (path, handle1) = enqueue_record(&sender, &table_info, false, "20200101", 1);
                *server.hold_metadata_for_partition.lock() =
                    Some(HISTORICAL_PARTITION_VALUE.to_string());

                let refresh_sender = Arc::clone(&sender);
                let refresh_path = Arc::clone(&path);
                let refresh_task = tokio::spawn(async move {
                    refresh_sender.refresh_partition(&refresh_path).await
                });

                server.metadata_held.notified().await;
                server.partitions.lock().insert("20200101".to_string(), 25);
                metadata
                    .update_physical_table_metadata(std::slice::from_ref(&path))
                    .await
                    .expect("concurrent original refresh");
                let (_, handle2) = enqueue_record(&sender, &table_info, false, "20200101", 2);
                server.release_metadata.notify_one();

                assert_eq!(
                    refresh_task.await.expect("refresh task"),
                    RefreshOutcome::Done
                );

                sender.accumulator.close();
                run_sender_until(Arc::clone(&sender), async {
                    assert!(
                        handle1.wait().await.expect("result1").is_ok(),
                        "initial_cached_id={initial_cached_id:?}, historical_exists={historical_exists}"
                    );
                    assert!(
                        handle2.wait().await.expect("result2").is_ok(),
                        "initial_cached_id={initial_cached_id:?}, historical_exists={historical_exists}"
                    );
                })
                .await;

                let all_writes: Vec<RecordedWrite> = server
                    .write_requests
                    .lock()
                    .iter()
                    .flatten()
                    .cloned()
                    .collect();
                assert!(!all_writes.is_empty());
                assert!(all_writes.iter().all(|w| {
                    !w.is_kv && w.partition_id == Some(25) && w.original_partition_name.is_none()
                }));
                server_task.abort();
            })
            .await;
        }
    }
}

#[tokio::test]
async fn not_leader_invalidates_stale_leader_before_re_enqueueing_historical_retry() {
    for request_level_error in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                false,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 20),
                ],
            )
            .await;
            let (sender, metadata, table_info) = build_historical_stack(
                server.port,
                false,
                false,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 20),
                ],
            );
            let sender = Arc::new(sender);

            let (hist_orig, hist_handle) =
                enqueue_record(&sender, &table_info, false, "20200101", 1);
            let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
                Arc::new(table_info.table_path.clone()),
                Some(HISTORICAL_PARTITION_VALUE.to_string()),
            ));
            assert_eq!(
                sender.accumulator.reroute_queued_writes_to_historical(
                    &hist_orig,
                    reroute_target(Arc::clone(&historical_path)),
                ),
                Some(1)
            );
            sender.accumulator.close();

            let cluster = metadata.get_cluster();
            let ready = sender.accumulator.ready(&cluster).expect("ready");
            let mut drained = sender
                .accumulator
                .drain(cluster, &ready.ready_nodes, i32::MAX)
                .expect("drain");
            let hist_batch = drained
                .remove(&1)
                .expect("node 1")
                .pop()
                .expect("historical batch");
            let hist_tb = hist_batch.table_bucket.clone();

            let (_, normal_handle) = enqueue_record(&sender, &table_info, false, "20990101", 2);

            *server.hold_metadata_for_partition.lock() =
                Some(HISTORICAL_PARTITION_VALUE.to_string());
            let resp_sender = Arc::clone(&sender);
            let resp_task = tokio::spawn(async move {
                if request_level_error {
                    resp_sender
                        .handle_batches_with_error(
                            vec![hist_batch],
                            FlussError::NotLeaderOrFollower,
                            "not leader".to_string(),
                        )
                        .await
                        .expect("handle request error");
                } else {
                    let key = WriteBatchKey::from_batch(&hist_batch);
                    let mut records_by_key = HashMap::from([(key, hist_batch)]);
                    let resp = ProduceLogResponse {
                        buckets_resp: vec![PbProduceLogRespForBucket {
                            partition_id: Some(HISTORICAL_PARTITION_ID),
                            bucket_id: 0,
                            base_offset: None,
                            error_code: Some(FlussError::NotLeaderOrFollower.code()),
                            error_message: Some("not leader".to_string()),
                            original_partition_name: None,
                        }],
                    };
                    resp_sender
                        .handle_write_response(1, &mut records_by_key, resp)
                        .await
                        .expect("handle response");
                }
            });

            server.metadata_held.notified().await;

            let paused_cluster = metadata.get_cluster();
            assert!(paused_cluster.leader_for(&hist_tb).is_none());
            let paused_ready = sender
                .accumulator
                .ready(&paused_cluster)
                .expect("paused ready");
            assert!(
                paused_ready
                    .unknown_leader_tables
                    .contains(&historical_path)
            );
            let paused_drained = sender
                .accumulator
                .drain(paused_cluster, &paused_ready.ready_nodes, i32::MAX)
                .expect("paused drain");
            let drained_pids: Vec<Option<PartitionId>> = paused_drained
                .get(&1)
                .expect("normal partition still drains")
                .iter()
                .map(|b| b.table_bucket.partition_id())
                .collect();
            assert_eq!(drained_pids, vec![Some(20)]);
            for batch in paused_drained.into_values().flatten() {
                batch.write_batch.complete(Ok(()));
                sender
                    .accumulator
                    .remove_incomplete_batches(batch.write_batch.batch_id());
            }
            assert!(normal_handle.wait().await.expect("normal").is_ok());

            server.release_metadata.notify_one();
            resp_task.await.expect("resp task");

            run_sender_until(Arc::clone(&sender), async {
                assert!(hist_handle.wait().await.expect("hist retry").is_ok());
            })
            .await;
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn rpc_header_permanent_error_fails_immediately() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            )
            .await;
            *server.fail_write_header_once.lock() = Some(FlussError::AuthorizationException);
            let (sender, _metadata, table_info) =
                build_historical_stack(server.port, is_kv, false, &[]);
            let sender = Arc::new(sender);

            let (_, handle) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
            sender.accumulator.close();

            run_sender_until(Arc::clone(&sender), async {
                let err = handle
                    .wait()
                    .await
                    .expect("result")
                    .expect_err("permanent RPC header error must not retry");
                assert!(
                    matches!(
                        err,
                        broadcast::Error::WriteFailed { code, .. }
                            if code == FlussError::AuthorizationException.code()
                    ),
                    "expected AuthorizationException (is_kv={is_kv}), got {err:?}"
                );
            })
            .await;

            assert_eq!(server.write_requests.lock().len(), 1);
            assert!(!sender.accumulator.has_incomplete());
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn rpc_header_throttled_backs_off_before_retrying() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            )
            .await;
            *server.fail_write_header_once.lock() = Some(FlussError::HistoricalPartitionThrottled);
            let (sender, metadata, table_info) = build_stack_with_options(
                server.port,
                is_kv,
                true,
                false,
                5_000,
                &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
            );
            let sender = Arc::new(sender);

            let (orig_path, handle) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
            let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
                Arc::new(table_info.table_path.clone()),
                Some(HISTORICAL_PARTITION_VALUE.to_string()),
            ));
            assert_eq!(
                sender.accumulator.reroute_queued_writes_to_historical(
                    &orig_path,
                    reroute_target(historical_path)
                ),
                Some(1)
            );
            sender.accumulator.close();

            let cluster = metadata.get_cluster();
            let ready = sender.accumulator.ready(&cluster).expect("ready");
            let mut drained = sender
                .accumulator
                .drain(Arc::clone(&cluster), &ready.ready_nodes, i32::MAX)
                .expect("drain");
            let batches = drained.remove(&1).expect("node 1");
            let hist_tb = batches[0].table_bucket.clone();
            let send_futures = sender
                .dispatch_node_round(1, -1, batches)
                .await
                .expect("dispatch");
            for fut in send_futures {
                fut.await.expect("throttled response");
            }
            assert_eq!(server.write_requests.lock().len(), 1);

            sender.accumulator.clear_retry_backoff();
            let throttled_ready = sender.accumulator.ready(&cluster).expect("throttled ready");
            assert!(
                throttled_ready.ready_nodes.is_empty(),
                "throttled historical bucket must not be immediately ready (is_kv={is_kv})"
            );
            assert!(throttled_ready.next_ready_check_delay_ms > 0);
            let ts = cluster.get_tablet_server(1).expect("ts").clone();
            let throttled_drain = sender
                .accumulator
                .drain(Arc::clone(&cluster), &HashSet::from([ts]), i32::MAX)
                .expect("throttled drain");
            assert!(
                throttled_drain
                    .get(&1)
                    .map(|b| b.is_empty())
                    .unwrap_or(true),
                "throttled historical bucket must not drain while throttle is active"
            );

            sender.accumulator.update_throttle(&hist_tb, 0.0);
            run_sender_until(Arc::clone(&sender), async {
                assert!(handle.wait().await.expect("throttled retry").is_ok());
            })
            .await;

            assert_eq!(server.write_requests.lock().len(), 2);
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn deferred_retry_fails_when_another_bucket_in_same_response_resets_writer() {
    for retry_before_reset in [true, false] {
        bounded(async move {
            let (server, server_task) =
                HistoricalServer::start(false, &[("20990101", 10), ("20990102", 11)]).await;
            server.historical_enabled.store(false, Ordering::Relaxed);
            let (sender, metadata, table_info) = build_stack_with_historical_flag(
                server.port,
                false,
                false,
                false,
                &[("20990101", 10), ("20990102", 11)],
            );
            let sender = Arc::new(sender);
            let total_buffer = sender.accumulator.buffer_total_bytes();

            let (_, h_a) = enqueue_record(&sender, &table_info, false, "20990101", 1);
            let (_, h_b) = enqueue_record(&sender, &table_info, false, "20990102", 2);
            sender.accumulator.close();

            let cluster = metadata.get_cluster();
            let ready = sender.accumulator.ready(&cluster).expect("ready");
            let drained = sender
                .accumulator
                .drain(cluster, &ready.ready_nodes, i32::MAX)
                .expect("drain");
            sender.add_to_inflight_batches(&drained);
            let mut records_by_key = HashMap::new();
            for batch in drained.into_values().flatten() {
                records_by_key.insert(WriteBatchKey::from_batch(&batch), batch);
            }
            assert_eq!(records_by_key.len(), 2);

            let resp_a = PbProduceLogRespForBucket {
                partition_id: Some(10),
                bucket_id: 0,
                base_offset: None,
                error_code: Some(FlussError::NotLeaderOrFollower.code()),
                error_message: Some("not leader".to_string()),
                original_partition_name: None,
            };
            let resp_b = PbProduceLogRespForBucket {
                partition_id: Some(11),
                bucket_id: 0,
                base_offset: None,
                error_code: Some(FlussError::OutOfOrderSequenceException.code()),
                error_message: Some("out of order".to_string()),
                original_partition_name: None,
            };
            let buckets_resp = if retry_before_reset {
                vec![resp_a, resp_b]
            } else {
                vec![resp_b, resp_a]
            };

            sender
                .handle_write_response(1, &mut records_by_key, ProduceLogResponse { buckets_resp })
                .await
                .expect("handle response must not panic");

            let err_a = h_a
                .wait()
                .await
                .expect("h_a")
                .expect_err("deferred retry must fail after writer reset");
            assert!(
                matches!(
                    err_a,
                    broadcast::Error::WriteFailed { code, .. }
                        if code == FlussError::UnknownWriterIdException.code()
                ),
                "expected UnknownWriterIdException (retry_before_reset={retry_before_reset}), got {err_a:?}"
            );
            let err_b = h_b
                .wait()
                .await
                .expect("h_b")
                .expect_err("out-of-order bucket must fail");
            assert!(
                matches!(
                    err_b,
                    broadcast::Error::WriteFailed { code, .. }
                        if code == FlussError::OutOfOrderSequenceException.code()
                ),
                "expected OutOfOrderSequenceException, got {err_b:?}"
            );
            assert!(!sender.accumulator.has_incomplete());
            sender.accumulator.begin_flush();
            sender
                .accumulator
                .await_flush_completion()
                .await
                .expect("flush completes");
            assert_eq!(sender.accumulator.buffer_available_bytes(), total_buffer);
            server_task.abort();
        })
        .await;
    }
}

#[tokio::test]
async fn shared_historical_bucket_retry_encodes_adjusted_sequence_for_log_and_kv() {
    for is_kv in [false, true] {
        for scenario in [
            "ooo_then_fail",
            "fail_then_ooo",
            "fail_after_drain_before_dispatch",
        ] {
            bounded(async move {
                let (server, server_task) = HistoricalServer::start(
                    is_kv,
                    &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
                )
                .await;
                let (sender, metadata, table_info) = build_historical_stack(
                    server.port,
                    is_kv,
                    false,
                    &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
                );
                let sender = Arc::new(sender);

                let (p0, h0) = enqueue_record(&sender, &table_info, is_kv, "20200101", 1);
                let (p1, h1) = enqueue_record(&sender, &table_info, is_kv, "20200102", 2);
                let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
                    Arc::new(table_info.table_path.clone()),
                    Some(HISTORICAL_PARTITION_VALUE.to_string()),
                ));
                assert_eq!(
                    sender.accumulator.reroute_queued_writes_to_historical(
                        &p0,
                        reroute_target(Arc::clone(&historical_path)),
                    ),
                    Some(1)
                );
                assert_eq!(
                    sender.accumulator.reroute_queued_writes_to_historical(
                        &p1,
                        reroute_target(Arc::clone(&historical_path)),
                    ),
                    Some(1)
                );
                sender.accumulator.close();

                let cluster = metadata.get_cluster();
                let ready = sender.accumulator.ready(&cluster).expect("ready");
                let mut drained = sender
                    .accumulator
                    .drain(Arc::clone(&cluster), &ready.ready_nodes, i32::MAX)
                    .expect("drain");
                sender.add_to_inflight_batches(&drained);
                let mut batches = drained.remove(&1).expect("node 1");
                batches.sort_by_key(|b| b.write_batch.batch_sequence());
                assert_eq!(batches.len(), 2);
                let mut b0 = batches.remove(0);
                let mut b1 = batches.remove(0);
                assert_eq!(b0.write_batch.batch_sequence(), 0);
                assert_eq!(b1.write_batch.batch_sequence(), 1);
                let initial_b0 = b0.write_batch.build().expect("initial build b0");
                let initial_b1 = b1.write_batch.build().expect("initial build b1");
                assert!(!initial_b0.is_empty());
                assert!(!initial_b1.is_empty());
                let orig0 = b0
                    .write_batch
                    .original_partition_name()
                    .expect("orig0")
                    .to_string();
                let orig1 = b1
                    .write_batch
                    .original_partition_name()
                    .expect("orig1")
                    .to_string();
                let (failed_handle, retried_handle, expected_retried_id) = if orig0 == "20200101" {
                    (h0, h1, 2i32)
                } else {
                    (h1, h0, 1i32)
                };

                let deliver = |sender: Arc<Sender>,
                               batch: ReadyWriteBatch,
                               orig: String,
                               err: FlussError| async move {
                    let key = WriteBatchKey::from_batch(&batch);
                    let mut map = HashMap::from([(key, batch)]);
                    if is_kv {
                        let resp = PutKvResponse {
                            buckets_resp: vec![PbPutKvRespForBucket {
                                partition_id: Some(HISTORICAL_PARTITION_ID),
                                bucket_id: 0,
                                error_code: Some(err.code()),
                                error_message: Some(err.message().to_string()),
                                log_end_offset: None,
                                pressure: None,
                                original_partition_name: Some(orig),
                            }],
                        };
                        sender
                            .handle_write_response(1, &mut map, resp)
                            .await
                            .expect("kv response");
                    } else {
                        let resp = ProduceLogResponse {
                            buckets_resp: vec![PbProduceLogRespForBucket {
                                partition_id: Some(HISTORICAL_PARTITION_ID),
                                bucket_id: 0,
                                base_offset: None,
                                error_code: Some(err.code()),
                                error_message: Some(err.message().to_string()),
                                original_partition_name: Some(orig),
                            }],
                        };
                        sender
                            .handle_write_response(1, &mut map, resp)
                            .await
                            .expect("log response");
                    }
                };

                match scenario {
                    "ooo_then_fail" => {
                        deliver(
                            Arc::clone(&sender),
                            b1,
                            orig1.clone(),
                            FlussError::OutOfOrderSequenceException,
                        )
                        .await;
                        deliver(
                            Arc::clone(&sender),
                            b0,
                            orig0.clone(),
                            FlussError::AuthorizationException,
                        )
                        .await;
                        run_sender_until(Arc::clone(&sender), async {
                            assert!(retried_handle.wait().await.expect("retried").is_ok());
                        })
                        .await;
                    }
                    "fail_then_ooo" => {
                        deliver(
                            Arc::clone(&sender),
                            b0,
                            orig0.clone(),
                            FlussError::AuthorizationException,
                        )
                        .await;
                        deliver(
                            Arc::clone(&sender),
                            b1,
                            orig1.clone(),
                            FlussError::OutOfOrderSequenceException,
                        )
                        .await;
                        run_sender_until(Arc::clone(&sender), async {
                            assert!(retried_handle.wait().await.expect("retried").is_ok());
                        })
                        .await;
                    }
                    "fail_after_drain_before_dispatch" => {
                        deliver(
                            Arc::clone(&sender),
                            b0,
                            orig0.clone(),
                            FlussError::AuthorizationException,
                        )
                        .await;
                        assert_eq!(b1.write_batch.batch_sequence(), 1);
                        let send_futures = sender
                            .dispatch_node_round(1, -1, vec![b1])
                            .await
                            .expect("dispatch");
                        for fut in send_futures {
                            fut.await.expect("retry response");
                        }
                        assert!(retried_handle.wait().await.expect("retried").is_ok());
                    }
                    _ => unreachable!(),
                }

                let failed_err = failed_handle
                    .wait()
                    .await
                    .expect("failed handle")
                    .expect_err("batch 0 must fail with AuthorizationException");
                assert!(matches!(
                    failed_err,
                    broadcast::Error::WriteFailed { code, .. }
                        if code == FlussError::AuthorizationException.code()
                ));
                let seqs = server.write_sequences.lock().clone();
                assert_eq!(
                    seqs,
                    vec![vec![(Some(orig1.clone()), 0)]],
                    "retried batch must encode adjusted sequence 0 (is_kv={is_kv}, scenario={scenario})"
                );
                if !is_kv {
                    let row_type = table_info.get_row_type().clone();
                    let read_context = crate::record::ReadContext::new(
                        crate::record::to_arrow_schema(&row_type).expect("arrow schema"),
                        Arc::new(row_type),
                        false,
                    );
                    let initial_arrow = LogRecordBatch::new(initial_b1)
                        .record_batch(&read_context)
                        .expect("initial arrow batch");
                    let retried_payloads = server.write_payloads.lock().clone();
                    assert_eq!(retried_payloads.len(), 1);
                    let retried_log = LogRecordBatch::new(retried_payloads[0][0].1.clone());
                    retried_log.ensure_valid().expect("valid retried log batch");
                    let retried_arrow = retried_log
                        .record_batch(&read_context)
                        .expect("decodable retried arrow batch");
                    assert_eq!(retried_arrow.num_rows(), initial_arrow.num_rows());
                    assert_eq!(retried_arrow.num_rows(), 1);
                    let ids = retried_arrow
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int32Array>()
                        .expect("id column");
                    let dts = retried_arrow
                        .column(1)
                        .as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .expect("dt column");
                    assert_eq!(ids.value(0), expected_retried_id);
                    assert_eq!(dts.value(0), orig1.as_str());
                }
                server_task.abort();
            })
            .await;
        }
    }
}

#[tokio::test]
async fn invalid_historical_partition_config_fails_queued_writes_on_refresh() {
    bounded(async {
        let (server, server_task) = HistoricalServer::start(
            false,
            &[(HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID)],
        )
        .await;
        *server.historical_enabled_override.lock() = Some("not-a-bool".to_string());
        let (sender, _metadata, valid_table_info) =
            build_historical_stack(server.port, false, true, &[]);
        let sender = Arc::new(sender);

        let (path, handle) = enqueue_record(&sender, &valid_table_info, false, "20200101", 1);

        assert_eq!(sender.refresh_partition(&path).await, RefreshOutcome::Done);
        let err = handle
            .wait()
            .await
            .expect("result")
            .expect_err("invalid historical config must fail queued write");
        assert!(
            matches!(
                err,
                broadcast::Error::WriteFailed { code, .. }
                    if code == FlussError::InvalidTableException.code()
            ),
            "expected InvalidTableException, got {err:?}"
        );
        assert!(server.create_requests.lock().is_empty());
        server_task.abort();
    })
    .await;
}

#[tokio::test]
async fn writer_reset_while_normal_group_awaits_write_lock_skips_historical_group() {
    for is_kv in [false, true] {
        bounded(async move {
            let (server, server_task) = HistoricalServer::start(
                is_kv,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 10),
                    ("20990102", 11),
                ],
            )
            .await;
            let (sender, metadata, table_info) = build_historical_stack(
                server.port,
                is_kv,
                false,
                &[
                    (HISTORICAL_PARTITION_VALUE, HISTORICAL_PARTITION_ID),
                    ("20990101", 10),
                    ("20990102", 11),
                ],
            );
            let sender = Arc::new(sender);
            let total_buffer = sender.accumulator.buffer_total_bytes();

            let cluster = metadata.get_cluster();
            let ts = cluster.get_tablet_server(1).expect("ts").clone();
            let connection = metadata.get_connection(&ts).await.expect("connection");

            let (_, prior_handle) = enqueue_record(&sender, &table_info, is_kv, "20990102", 1);
            let _ = sender.accumulator.ready(&cluster).expect("ready prior");
            let drained_prior = sender
                .accumulator
                .drain(Arc::clone(&cluster), &HashSet::from([ts.clone()]), i32::MAX)
                .expect("drain prior");
            sender.add_to_inflight_batches(&drained_prior);
            let prior_batch = drained_prior
                .into_values()
                .flatten()
                .next()
                .expect("prior batch");

            let (_, normal_handle) = enqueue_record(&sender, &table_info, is_kv, "20990101", 2);
            let (hist_orig, hist_handle) =
                enqueue_record(&sender, &table_info, is_kv, "20200101", 3);
            let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
                Arc::new(table_info.table_path.clone()),
                Some(HISTORICAL_PARTITION_VALUE.to_string()),
            ));
            assert_eq!(
                sender.accumulator.reroute_queued_writes_to_historical(
                    &hist_orig,
                    reroute_target(historical_path),
                ),
                Some(1)
            );
            sender.accumulator.close();

            let ready = sender.accumulator.ready(&cluster).expect("ready round");
            let drained = sender
                .accumulator
                .drain(Arc::clone(&cluster), &ready.ready_nodes, i32::MAX)
                .expect("drain round");
            sender.add_to_inflight_batches(&drained);
            let round_batches: Vec<ReadyWriteBatch> = drained.into_values().flatten().collect();
            assert_eq!(round_batches.len(), 2);

            let dispatch_sender = Arc::clone(&sender);
            let reset_sender = Arc::clone(&sender);
            let conn_for_wait = Arc::clone(&connection);
            let dispatch_task = connection
                .with_write_lock_for_test(async move {
                    let task = tokio::spawn(async move {
                        let futures = dispatch_sender
                            .dispatch_node_round(1, -1, round_batches)
                            .await
                            .expect("dispatch");
                        for fut in futures {
                            fut.await.expect("send response");
                        }
                    });
                    while !conn_for_wait.has_pending_requests_for_test() {
                        tokio::task::yield_now().await;
                    }
                    let mut records_by_key =
                        HashMap::from([(WriteBatchKey::from_batch(&prior_batch), prior_batch)]);
                    if is_kv {
                        let reset_resp = PutKvResponse {
                            buckets_resp: vec![PbPutKvRespForBucket {
                                partition_id: Some(11),
                                bucket_id: 0,
                                error_code: Some(FlussError::OutOfOrderSequenceException.code()),
                                error_message: Some("out of order".to_string()),
                                log_end_offset: None,
                                pressure: None,
                                original_partition_name: None,
                            }],
                        };
                        reset_sender
                            .handle_write_response(1, &mut records_by_key, reset_resp)
                            .await
                            .expect("handle reset response");
                    } else {
                        let reset_resp = ProduceLogResponse {
                            buckets_resp: vec![PbProduceLogRespForBucket {
                                partition_id: Some(11),
                                bucket_id: 0,
                                base_offset: None,
                                error_code: Some(FlussError::OutOfOrderSequenceException.code()),
                                error_message: Some("out of order".to_string()),
                                original_partition_name: None,
                            }],
                        };
                        reset_sender
                            .handle_write_response(1, &mut records_by_key, reset_resp)
                            .await
                            .expect("handle reset response");
                    }
                    Some(task)
                })
                .await
                .expect("spawned dispatch task");

            dispatch_task.await.expect("dispatch task");

            let prior_err = prior_handle
                .wait()
                .await
                .expect("prior handle")
                .expect_err("prior batch must fail with OutOfOrderSequenceException");
            assert!(matches!(
                prior_err,
                broadcast::Error::WriteFailed { code, .. }
                    if code == FlussError::OutOfOrderSequenceException.code()
            ));
            assert!(normal_handle.wait().await.expect("normal handle").is_ok());

            let hist_err = hist_handle
                .wait()
                .await
                .expect("hist handle")
                .expect_err("historical group must fail instead of sending stale writer ID");
            assert!(
                matches!(
                    hist_err,
                    broadcast::Error::WriteFailed { code, .. }
                        if code == FlussError::UnknownWriterIdException.code()
                ),
                "expected UnknownWriterIdException (is_kv={is_kv}), got {hist_err:?}"
            );

            let sent_writes: Vec<RecordedWrite> = server
                .write_requests
                .lock()
                .iter()
                .flatten()
                .cloned()
                .collect();
            assert_eq!(
                sent_writes,
                vec![RecordedWrite {
                    is_kv,
                    partition_id: Some(10),
                    bucket_id: 0,
                    original_partition_name: None,
                }]
            );
            assert!(!sender.accumulator.has_incomplete());
            sender.accumulator.begin_flush();
            sender
                .accumulator
                .await_flush_completion()
                .await
                .expect("flush completes");
            assert_eq!(sender.accumulator.buffer_available_bytes(), total_buffer);
            server_task.abort();
        })
        .await;
    }
}
