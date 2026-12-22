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

#[tokio::test]
async fn reroute_queued_writes_to_historical_handles_sequenced_unsequenced_and_recreated_table()
-> Result<()> {
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let accumulator = RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));
    let (table_info, partition_path) = partitioned_table(2, false);
    let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some(HISTORICAL_PARTITION_VALUE.to_string()),
    ));

    let row = partition_row();
    let record = WriteRecord::for_append(
        Arc::clone(&table_info),
        Arc::clone(&partition_path),
        1,
        &row,
    );
    let original_cluster = partitioned_cluster_with_id(&table_info, &partition_path, 20, Some(2));
    let seq_handle = accumulator
        .append(&record, 0, &original_cluster, false)?
        .result_handle
        .expect("sequenced handle");
    let nodes = HashSet::from([original_cluster
        .get_tablet_server(1)
        .expect("server")
        .clone()]);
    let mut drained = accumulator.drain(Arc::clone(&original_cluster), &nodes, i32::MAX)?;
    accumulator.re_enqueue(drained.remove(&1).expect("drained").pop().expect("batch"));

    let unseq_handle = accumulator
        .append(&record, 0, &original_cluster, false)?
        .result_handle
        .expect("unsequenced handle");

    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &partition_path,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 999,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        None
    );
    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &partition_path,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 1,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        Some(1)
    );
    assert_eq!(
        accumulator.routing_bucket_count(&partition_path, &table_info, &original_cluster)?,
        1
    );
    let older_cluster = partitioned_cluster_with_id(&table_info, &partition_path, 19, Some(2));
    assert_eq!(
        accumulator.routing_bucket_count(&partition_path, &table_info, &older_cluster)?,
        1
    );
    let same_retired_cluster =
        partitioned_cluster_with_id(&table_info, &partition_path, 20, Some(2));
    assert_eq!(
        accumulator.routing_bucket_count(&partition_path, &table_info, &same_retired_cluster)?,
        1
    );
    assert_eq!(
        accumulator.write_target_paths(),
        vec![Arc::clone(&historical_path)]
    );
    assert_eq!(
        accumulator.historical_queue_count.load(Ordering::Acquire),
        1
    );

    let seq_result = tokio::time::timeout(Duration::from_secs(10), seq_handle.wait())
        .await
        .expect("sequenced batch must fail")?;
    assert!(matches!(
        seq_result,
        Err(broadcast::Error::WriteFailed { code, .. })
            if code == FlussError::PartitionNotExists.code()
    ));
    assert!(unseq_handle.wait().now_or_never().is_none());

    let server = ServerNode::new(
        1,
        "127.0.0.1".to_string(),
        9092,
        crate::cluster::ServerType::TabletServer,
    );
    let legacy_historical_cluster = Arc::new(Cluster::new(
        None,
        HashMap::from([(server.id(), server.clone())]),
        HashMap::from([(
            Arc::clone(&historical_path),
            vec![BucketLocation::new(
                TableBucket::new_with_partition(table_info.table_id, Some(1), 0),
                Some(server),
                Arc::clone(&historical_path),
            )],
        )]),
        HashMap::from([(table_info.table_path.clone(), table_info.table_id)]),
        HashMap::from([(table_info.table_path.clone(), (*table_info).clone())]),
        HashMap::from([(Arc::clone(&historical_path), 1)]),
        HashMap::new(),
    ));
    let ready = accumulator.ready(&legacy_historical_cluster)?;
    assert_eq!(ready.ready_nodes.len(), 0);
    accumulator.close();
    let ready = accumulator.ready(&legacy_historical_cluster)?;
    assert_eq!(ready.ready_nodes.len(), 1);
    let mut hist_drained =
        accumulator.drain(Arc::clone(&legacy_historical_cluster), &nodes, i32::MAX)?;
    let hist_batch = hist_drained
        .remove(&1)
        .expect("historical drained")
        .pop()
        .expect("historical batch");
    assert!(hist_batch.write_batch.targets_historical_partition());
    assert_eq!(hist_batch.write_batch.routing_bucket_count(), Some(1));
    assert_eq!(hist_batch.table_bucket.partition_id(), Some(1));
    assert_eq!(
        hist_batch.write_batch.original_partition_name(),
        partition_path.get_partition_name().map(String::as_str)
    );
    accumulator.re_enqueue(hist_batch);

    let recreated_part_cluster =
        partitioned_cluster_with_id(&table_info, &partition_path, 21, Some(2));
    assert_eq!(
        accumulator.routing_bucket_count(&partition_path, &table_info, &recreated_part_cluster)?,
        1
    );
    let mut retry_drained =
        accumulator.drain(Arc::clone(&legacy_historical_cluster), &nodes, i32::MAX)?;
    let retried_hist_batch = retry_drained
        .remove(&1)
        .expect("retried historical drained")
        .pop()
        .expect("retried historical batch");
    assert!(
        retried_hist_batch
            .write_batch
            .targets_historical_partition()
    );
    assert_eq!(retried_hist_batch.table_bucket.partition_id(), Some(1));
    let unseq_hist_handle = accumulator
        .append(&record, 0, &legacy_historical_cluster, false)?
        .result_handle
        .expect("unsequenced historical handle");
    retried_hist_batch.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(retried_hist_batch.write_batch.batch_id());
    assert!(unseq_handle.wait().await?.is_ok());

    assert_eq!(
        accumulator.routing_bucket_count(&partition_path, &table_info, &recreated_part_cluster)?,
        2
    );
    assert_eq!(
        accumulator.historical_queue_count.load(Ordering::Acquire),
        0
    );
    assert!(unseq_hist_handle.wait().now_or_never().is_none());
    let restored_ready = accumulator.ready(&recreated_part_cluster)?;
    let mut restored_drained = accumulator.drain(
        recreated_part_cluster,
        &restored_ready.ready_nodes,
        i32::MAX,
    )?;
    let restored_batch = restored_drained
        .remove(&1)
        .expect("restored drained")
        .pop()
        .expect("restored batch");
    assert!(!restored_batch.write_batch.targets_historical_partition());
    assert_eq!(restored_batch.write_batch.original_partition_name(), None);
    assert_eq!(restored_batch.table_bucket.partition_id(), Some(21));
    restored_batch.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(restored_batch.write_batch.batch_id());
    assert!(unseq_hist_handle.wait().await?.is_ok());

    let mut recreated = (*table_info).clone();
    recreated.table_id = 2;
    let recreated_table_info = Arc::new(recreated);
    let recreated_cluster =
        partitioned_cluster_with_id(&recreated_table_info, &partition_path, 30, Some(2));
    assert_eq!(
        accumulator.routing_bucket_count(
            &partition_path,
            &recreated_table_info,
            &recreated_cluster
        )?,
        2
    );
    let context = accumulator
        .write_batches
        .get(&partition_path)
        .expect("recreated context");
    assert_eq!(context.table_id, 2);
    assert!(!context.is_historical_target());
    assert_eq!(context.historical_target.target_path, partition_path);

    let bad_table_path = TablePath::new("db".to_string(), "bad_hist_cfg".to_string());
    let bad_descriptor = TableDescriptor::builder()
        .schema(
            Schema::builder()
                .column("id", DataTypes::int())
                .column("dt", DataTypes::string())
                .build()
                .expect("schema"),
        )
        .partitioned_by(vec!["dt"])
        .distributed_by(Some(1), vec![])
        .property("table.datalake.historical-partition.enabled", "not_a_bool")
        .build()
        .expect("descriptor");
    let bad_table_info = Arc::new(TableInfo::of(
        bad_table_path.clone(),
        3,
        1,
        bad_descriptor,
        0,
        0,
    ));
    let bad_part_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(bad_table_path),
        Some("20200101".to_string()),
    ));
    let bad_cluster = partitioned_cluster_with_id(&bad_table_info, &bad_part_path, 40, Some(1));
    let err = accumulator
        .routing_bucket_count(&bad_part_path, &bad_table_info, &bad_cluster)
        .expect_err("invalid boolean config must fail context creation");
    assert_eq!(err.api_error(), Some(FlussError::InvalidTableException));
    Ok(())
}

#[tokio::test]
async fn same_node_ready_partition_does_not_drain_partition_pending_historical_recheck()
-> Result<()> {
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let accumulator = RecordAccumulator::new(Config::default(), Arc::clone(&idempotence));

    let table_path = TablePath::new("db".to_string(), "hist_parts".to_string());
    let schema = Schema::builder()
        .column("id", DataTypes::int())
        .column("dt", DataTypes::string())
        .build()
        .expect("schema");
    let descriptor = TableDescriptor::builder()
        .schema(schema)
        .partitioned_by(vec!["dt"])
        .distributed_by(Some(1), vec![])
        .property("table.datalake.enabled", "true")
        .property("table.datalake.format", "paimon")
        .property("table.datalake.historical-partition.enabled", "true")
        .property("table.auto-partition.enabled", "true")
        .property("table.auto-partition.time-unit", "DAY")
        .property("table.auto-partition.num-retention", "7")
        .property("table.auto-partition.time-zone", "UTC")
        .build()
        .expect("descriptor");
    let table_info = Arc::new(TableInfo::of(table_path.clone(), 1, 1, descriptor, 0, 0));

    let expired_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_path.clone()),
        Some("20200101".to_string()),
    ));
    let active_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_path.clone()),
        Some("20990101".to_string()),
    ));
    let server = ServerNode::new(
        1,
        "127.0.0.1".to_string(),
        9092,
        crate::cluster::ServerType::TabletServer,
    );
    let cluster = Arc::new(Cluster::new(
        None,
        HashMap::from([(server.id(), server.clone())]),
        HashMap::from([
            (
                Arc::clone(&expired_path),
                vec![BucketLocation::new(
                    TableBucket::new_with_partition(1, Some(10), 0),
                    Some(server.clone()),
                    Arc::clone(&expired_path),
                )],
            ),
            (
                Arc::clone(&active_path),
                vec![BucketLocation::new(
                    TableBucket::new_with_partition(1, Some(11), 0),
                    Some(server),
                    Arc::clone(&active_path),
                )],
            ),
        ]),
        HashMap::from([(table_path.clone(), 1)]),
        HashMap::from([(table_path, (*table_info).clone())]),
        HashMap::from([
            (Arc::clone(&expired_path), 10),
            (Arc::clone(&active_path), 11),
        ]),
        HashMap::from([
            (TableOrPartition::Partition(10), 1),
            (TableOrPartition::Partition(11), 1),
        ]),
    ));

    let mut expired_row = GenericRow::new(2);
    expired_row.set_field(0, 1);
    expired_row.set_field(1, "20200101");
    let expired_record = WriteRecord::for_append(
        Arc::clone(&table_info),
        Arc::clone(&expired_path),
        1,
        &expired_row,
    );
    let _expired_handle = accumulator
        .append(&expired_record, 0, &cluster, false)?
        .result_handle
        .expect("expired handle");

    let mut active_row = GenericRow::new(2);
    active_row.set_field(0, 2);
    active_row.set_field(1, "20990101");
    let active_record = WriteRecord::for_append(
        Arc::clone(&table_info),
        Arc::clone(&active_path),
        1,
        &active_row,
    );
    let _active_handle = accumulator
        .append(&active_record, 0, &cluster, false)?
        .result_handle
        .expect("active handle");

    accumulator.close();
    let ready = accumulator.ready(&cluster)?;
    assert!(ready.unknown_leader_tables.contains(&expired_path));
    assert_eq!(ready.ready_nodes.len(), 1);

    let drained = accumulator.drain(Arc::clone(&cluster), &ready.ready_nodes, i32::MAX)?;
    let drained_partition_ids: Vec<Option<PartitionId>> = drained
        .get(&1)
        .expect("node 1 batches")
        .iter()
        .map(|batch| batch.table_bucket.partition_id())
        .collect();
    assert_eq!(drained_partition_ids, vec![Some(11)]);

    accumulator.clear_retirement_check(&expired_path);
    let ready = accumulator.ready(&cluster)?;
    assert_eq!(ready.ready_nodes.len(), 1);
    let drained = accumulator.drain(Arc::clone(&cluster), &ready.ready_nodes, i32::MAX)?;
    let drained_partition_ids: Vec<Option<PartitionId>> = drained
        .get(&1)
        .expect("node 1 batches")
        .iter()
        .map(|batch| batch.table_bucket.partition_id())
        .collect();
    assert_eq!(drained_partition_ids, vec![Some(10)]);

    let accumulator = Arc::new(RecordAccumulator::new(
        Config {
            writer_batch_timeout_ms: 0,
            ..Default::default()
        },
        Arc::clone(&idempotence),
    ));
    let _active_handle = accumulator
        .append(&active_record, 0, &cluster, false)?
        .result_handle
        .expect("active handle");
    let _seed_handle = accumulator
        .append(&expired_record, 0, &cluster, false)?
        .result_handle
        .expect("seed handle");
    accumulator.clear_retirement_check(&expired_path);
    let ready = accumulator.ready(&cluster)?;
    let _ = accumulator.drain(Arc::clone(&cluster), &ready.ready_nodes, i32::MAX)?;

    let _active_handle2 = accumulator
        .append(&active_record, 0, &cluster, false)?
        .result_handle
        .expect("active handle 2");
    {
        let active_dq = accumulator
            .write_batches
            .get(&active_path)
            .expect("active context")
            .batches
            .get(&0)
            .expect("active bucket 0 deque")
            .clone();
        active_dq
            .lock()
            .back_mut()
            .expect("active batch 1")
            .close()?;
    }
    let _active_handle3 = accumulator
        .append(&active_record, 0, &cluster, false)?
        .result_handle
        .expect("active handle 3");
    let active_dq = accumulator
        .write_batches
        .get(&active_path)
        .expect("active context")
        .batches
        .get(&0)
        .expect("active bucket 0 deque")
        .clone();
    assert_eq!(active_dq.lock().len(), 2);

    let expired_dq = accumulator
        .write_batches
        .get(&expired_path)
        .expect("expired context")
        .batches
        .get(&0)
        .expect("bucket 0 deque")
        .clone();
    let expired_flags = Arc::clone(
        &accumulator
            .write_batches
            .get(&expired_path)
            .expect("expired context")
            .historical_target
            .flags,
    );
    let expired_estimator = Arc::clone(
        &accumulator
            .write_batches
            .get(&expired_path)
            .expect("expired context")
            .compression_ratio_estimator,
    );
    accumulator.close();
    let ready = accumulator.ready(&cluster)?;
    assert_eq!(ready.ready_nodes.len(), 1);

    let buckets = accumulator
        .get_all_buckets_in_current_node(ready.ready_nodes.iter().next().expect("node"), &cluster);
    let active_idx = buckets
        .iter()
        .position(|candidate| candidate.bucket_location.physical_table_path() == &active_path)
        .expect("active bucket index");
    let expired_idx = buckets
        .iter()
        .position(|candidate| candidate.bucket_location.physical_table_path() == &expired_path)
        .expect("expired bucket index");
    assert_eq!(buckets.len(), 2);
    accumulator.nodes_drain_index.lock().insert(1, expired_idx);
    assert_eq!((expired_idx + 1) % buckets.len(), active_idx);

    assert!(expired_dq.lock().is_empty());
    assert!(!expired_flags.needs_retirement_check());

    let (worker_handshake, main_handshake) = timed_handshake();
    let hook_expired_path = Arc::clone(&expired_path);
    accumulator.set_before_drain_deque_lock_hook(Some(Arc::new(move |path| {
        if path == hook_expired_path.as_ref() {
            worker_handshake.pause();
        }
    })));

    let drain_acc = Arc::clone(&accumulator);
    let drain_cluster = Arc::clone(&cluster);
    let drain_nodes = ready.ready_nodes.clone();
    let drain_thread =
        std::thread::spawn(move || drain_acc.drain(drain_cluster, &drain_nodes, i32::MAX));

    main_handshake.wait_paused();
    {
        let mut dq_guard = expired_dq.lock();
        let permit = accumulator
            .memory_limiter
            .acquire_within(1024, None)
            .expect("permit");
        let _raced_handle = accumulator
            .append_new_batch(
                &cluster,
                &expired_record,
                &mut dq_guard,
                permit,
                1024,
                1,
                expired_estimator,
                &expired_flags,
            )?
            .result_handle
            .expect("raced handle");
        assert!(expired_flags.needs_retirement_check());
    }
    main_handshake.resume();

    let drained = drain_thread.join().expect("drain thread")?;
    accumulator.set_before_drain_deque_lock_hook(None);
    let drained_partition_ids: Vec<Option<PartitionId>> = drained
        .get(&1)
        .expect("node 1 batches")
        .iter()
        .map(|batch| batch.table_bucket.partition_id())
        .collect();
    assert_eq!(drained_partition_ids, vec![Some(11)]);
    assert_eq!(active_dq.lock().len(), 1);
    let remaining = expired_dq.lock();
    assert_eq!(remaining.len(), 1);
    assert!(!remaining.front().unwrap().has_batch_sequence());
    Ok(())
}

struct WorkerPause {
    paused_tx: std::sync::mpsc::SyncSender<()>,
    resume_rx: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl WorkerPause {
    fn pause(&self) {
        let _ = self.paused_tx.send(());
        let _ = self.resume_rx.lock().recv_timeout(Duration::from_secs(5));
    }
}

struct MainPause {
    paused_rx: std::sync::mpsc::Receiver<()>,
    resume_tx: Option<std::sync::mpsc::SyncSender<()>>,
}

impl MainPause {
    fn wait_paused(&self) {
        self.paused_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("worker did not reach handshake within timeout");
    }

    fn resume(mut self) {
        if let Some(tx) = self.resume_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for MainPause {
    fn drop(&mut self) {
        if let Some(tx) = self.resume_tx.take() {
            let _ = tx.send(());
        }
    }
}

fn timed_handshake() -> (WorkerPause, MainPause) {
    let (paused_tx, paused_rx) = std::sync::mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
    (
        WorkerPause {
            paused_tx,
            resume_rx: Mutex::new(resume_rx),
        },
        MainPause {
            paused_rx,
            resume_tx: Some(resume_tx),
        },
    )
}

#[tokio::test]
async fn restore_during_drain_does_not_pair_normal_batch_with_historical_bucket() -> Result<()> {
    for (replacement_bucket_count, has_bucket_key) in [(1, false), (2, false), (2, true)] {
        let idempotence = enabled_idempotence();
        idempotence.set_writer_id(42);
        let accumulator = Arc::new(RecordAccumulator::new(
            Config {
                writer_batch_timeout_ms: 0,
                ..Default::default()
            },
            Arc::clone(&idempotence),
        ));
        let (table_info, original_path) = partitioned_table(1, has_bucket_key);
        let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_info.table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        let row = partition_row();
        let record =
            WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&original_path), 1, &row);
        let hist_cluster = partitioned_cluster_with_id(&table_info, &historical_path, 1, Some(1));
        let handle = accumulator
            .append(&record, 0, &hist_cluster, false)?
            .result_handle
            .expect("handle");
        assert_eq!(
            accumulator.reroute_queued_writes_to_historical(
                &original_path,
                HistoricalRerouteTarget {
                    historical_path: Arc::clone(&historical_path),
                    table_id: 1,
                    retired_partition_id: Some(20),
                    historical_partition_id: 1,
                    historical_bucket_count: 1,
                    checked_cluster_generation: None,
                },
            ),
            Some(1)
        );
        accumulator.close();
        let ready = accumulator.ready(&hist_cluster)?;
        assert_eq!(ready.ready_nodes.len(), 1);

        let (worker_handshake, main_handshake) = timed_handshake();
        let hook_path = Arc::clone(&original_path);
        accumulator.set_before_drain_deque_lock_hook(Some(Arc::new(move |path| {
            if path == hook_path.as_ref() {
                worker_handshake.pause();
            }
        })));

        let drain_acc = Arc::clone(&accumulator);
        let drain_cluster = Arc::clone(&hist_cluster);
        let drain_nodes = ready.ready_nodes.clone();
        let drain_thread =
            std::thread::spawn(move || drain_acc.drain(drain_cluster, &drain_nodes, i32::MAX));

        main_handshake.wait_paused();
        let replacement_cluster = partitioned_cluster_with_id(
            &table_info,
            &original_path,
            25,
            Some(replacement_bucket_count),
        );
        assert_eq!(
            accumulator.routing_bucket_count(&original_path, &table_info, &replacement_cluster)?,
            replacement_bucket_count
        );
        main_handshake.resume();

        let stale_drained = drain_thread.join().expect("drain thread")?;
        accumulator.set_before_drain_deque_lock_hook(None);
        assert!(
            stale_drained
                .get(&1)
                .map(|batches| batches.is_empty())
                .unwrap_or(true),
            "stale historical bucket selection must be deferred (bucket_count={replacement_bucket_count}, has_bucket_key={has_bucket_key})"
        );

        let next_ready = accumulator.ready(&replacement_cluster)?;
        if has_bucket_key && replacement_bucket_count != 1 {
            assert!(next_ready.ready_nodes.is_empty());
            let err = handle
                .wait()
                .await?
                .expect_err("keyed batch routed with old bucket count must fail");
            assert!(matches!(
                err,
                broadcast::Error::WriteFailed { code, .. }
                    if code == FlussError::InvalidBucketRouting.code()
            ));
        } else {
            let mut next_drained = accumulator.drain(
                Arc::clone(&replacement_cluster),
                &next_ready.ready_nodes,
                i32::MAX,
            )?;
            let batch = next_drained
                .remove(&1)
                .expect("restored batches")
                .pop()
                .expect("restored batch");
            assert_eq!(batch.table_bucket.partition_id(), Some(25));
            assert!(!batch.write_batch.targets_historical_partition());
            assert_eq!(batch.write_batch.original_partition_name(), None);
            batch.write_batch.complete(Ok(()));
            accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
            assert!(handle.wait().await?.is_ok());
        }
    }
    Ok(())
}

#[tokio::test]
async fn stale_historical_reroute_does_not_overwrite_restored_original_batch() -> Result<()> {
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let accumulator = Arc::new(RecordAccumulator::new(
        Config {
            writer_batch_timeout_ms: 0,
            ..Default::default()
        },
        Arc::clone(&idempotence),
    ));
    let (table_info, original_path) = partitioned_table(1, false);
    let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some(HISTORICAL_PARTITION_VALUE.to_string()),
    ));
    let old_cluster = partitioned_cluster_with_id(&table_info, &original_path, 20, Some(1));
    let row = partition_row();
    let record =
        WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&original_path), 1, &row);
    let handle = accumulator
        .append(&record, 0, &old_cluster, false)?
        .result_handle
        .expect("handle");

    let (worker_handshake, main_handshake) = timed_handshake();
    let hook_path = Arc::clone(&original_path);
    accumulator.set_before_reroute_deque_update_hook(Some(Arc::new(move |path| {
        if path == hook_path.as_ref() {
            worker_handshake.pause();
        }
    })));

    let reroute_acc = Arc::clone(&accumulator);
    let reroute_orig = Arc::clone(&original_path);
    let reroute_hist = Arc::clone(&historical_path);
    let reroute_thread = std::thread::spawn(move || {
        reroute_acc.reroute_queued_writes_to_historical(
            &reroute_orig,
            HistoricalRerouteTarget {
                historical_path: reroute_hist,
                table_id: 1,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        )
    });

    main_handshake.wait_paused();
    let replacement_cluster = partitioned_cluster_with_id(&table_info, &original_path, 21, Some(1));
    assert_eq!(
        accumulator.routing_bucket_count(&original_path, &table_info, &replacement_cluster)?,
        1
    );
    main_handshake.resume();

    let reroute_result = reroute_thread.join().expect("reroute thread");
    accumulator.set_before_reroute_deque_update_hook(None);
    assert_eq!(reroute_result, None);
    assert!(
        !accumulator
            .write_batches
            .get(&original_path)
            .expect("context")
            .is_historical_target()
    );

    let ready = accumulator.ready(&replacement_cluster)?;
    assert_eq!(ready.ready_nodes.len(), 1);
    let mut drained = accumulator.drain(replacement_cluster, &ready.ready_nodes, i32::MAX)?;
    let batch = drained
        .remove(&1)
        .expect("drained batches")
        .pop()
        .expect("batch for partition 21");
    assert_eq!(batch.table_bucket.partition_id(), Some(21));
    assert!(!batch.write_batch.targets_historical_partition());
    assert_eq!(batch.write_batch.original_partition_name(), None);
    batch.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
    assert!(handle.wait().await?.is_ok());
    Ok(())
}

#[tokio::test]
async fn restoring_one_original_partition_preserves_shared_historical_bucket_sequence() -> Result<()>
{
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let accumulator = RecordAccumulator::new(
        Config {
            writer_batch_timeout_ms: 0,
            ..Default::default()
        },
        Arc::clone(&idempotence),
    );
    let (table_info, path_a) = partitioned_table(1, false);
    let path_b = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some("20200102".to_string()),
    ));
    let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some(HISTORICAL_PARTITION_VALUE.to_string()),
    ));
    let hist_cluster = partitioned_cluster_with_id(&table_info, &historical_path, 1, Some(1));

    let row_a = partition_row();
    let record_a = WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&path_a), 1, &row_a);
    let mut row_b = GenericRow::new(2);
    row_b.set_field(0, 2);
    row_b.set_field(1, "20200102");
    let record_b = WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&path_b), 1, &row_b);

    let handle_a = accumulator
        .append(&record_a, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle a");
    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &path_a,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 1,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        Some(1)
    );
    let ready = accumulator.ready(&hist_cluster)?;
    let mut drained = accumulator.drain(Arc::clone(&hist_cluster), &ready.ready_nodes, i32::MAX)?;
    let batch_a = drained.remove(&1).expect("node 1").pop().expect("batch a");
    assert_eq!(batch_a.write_batch.batch_sequence(), 0);
    assert_eq!(batch_a.table_bucket.partition_id(), Some(1));
    accumulator.re_enqueue(batch_a);

    let handle_b = accumulator
        .append(&record_b, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle b");
    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &path_b,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 1,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        Some(1)
    );

    let replacement_a_cluster = partitioned_cluster_with_id(&table_info, &path_a, 25, Some(1));
    assert_eq!(
        accumulator.routing_bucket_count(&path_a, &table_info, &replacement_a_cluster)?,
        1
    );
    assert!(
        accumulator
            .write_batches
            .get(&path_a)
            .expect("context a")
            .is_historical_target()
    );

    let ready = accumulator.ready(&hist_cluster)?;
    let mut drained = accumulator.drain(Arc::clone(&hist_cluster), &ready.ready_nodes, i32::MAX)?;
    let mut batches = drained.remove(&1).expect("shared historical batches");
    batches.sort_by_key(|batch| batch.write_batch.batch_sequence());
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].write_batch.batch_sequence(), 0);
    assert_eq!(
        batches[0].write_batch.original_partition_name(),
        path_a.get_partition_name().map(String::as_str)
    );
    assert_eq!(batches[1].write_batch.batch_sequence(), 1);
    assert_eq!(
        batches[1].write_batch.original_partition_name(),
        Some("20200102")
    );

    for batch in batches {
        idempotence.handle_completed_batch(
            &batch.table_bucket,
            batch.write_batch.batch_id(),
            batch.write_batch.writer_id(),
        );
        batch.write_batch.complete(Ok(()));
        accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
    }
    assert!(handle_a.wait().await?.is_ok());
    assert!(handle_b.wait().await?.is_ok());

    let handle_a2 = accumulator
        .append(&record_a, 0, &replacement_a_cluster, false)?
        .result_handle
        .expect("handle a2");
    let ready = accumulator.ready(&replacement_a_cluster)?;
    let mut drained = accumulator.drain(replacement_a_cluster, &ready.ready_nodes, i32::MAX)?;
    let restored = drained
        .remove(&1)
        .expect("restored a2")
        .pop()
        .expect("batch a2");
    assert_eq!(restored.table_bucket.partition_id(), Some(25));
    assert!(!restored.write_batch.targets_historical_partition());
    assert_eq!(restored.write_batch.original_partition_name(), None);
    restored.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(restored.write_batch.batch_id());
    assert!(handle_a2.wait().await?.is_ok());
    Ok(())
}

fn combined_historical_and_original_cluster(
    table_info: &Arc<TableInfo>,
    historical_path: &Arc<PhysicalTablePath>,
    original_path: &Arc<PhysicalTablePath>,
    replacement_partition_id: PartitionId,
) -> Arc<Cluster> {
    let server = ServerNode::new(
        1,
        "127.0.0.1".to_string(),
        9123,
        crate::cluster::ServerType::TabletServer,
    );
    let mut locations = HashMap::new();
    locations.insert(
        Arc::clone(historical_path),
        vec![BucketLocation::new(
            TableBucket::new_with_partition(1, Some(1), 0),
            Some(server.clone()),
            Arc::clone(historical_path),
        )],
    );
    locations.insert(
        Arc::clone(original_path),
        vec![BucketLocation::new(
            TableBucket::new_with_partition(1, Some(replacement_partition_id), 0),
            Some(server.clone()),
            Arc::clone(original_path),
        )],
    );
    let mut partitions_id_by_path = HashMap::new();
    partitions_id_by_path.insert(Arc::clone(historical_path), 1);
    partitions_id_by_path.insert(Arc::clone(original_path), replacement_partition_id);
    let mut bucket_count_by_table_or_partition = HashMap::new();
    bucket_count_by_table_or_partition.insert(TableOrPartition::Table(1), 1);
    bucket_count_by_table_or_partition.insert(TableOrPartition::Partition(1), 1);
    bucket_count_by_table_or_partition
        .insert(TableOrPartition::Partition(replacement_partition_id), 1);
    Arc::new(Cluster::new(
        None,
        HashMap::from([(1, server)]),
        locations,
        HashMap::from([(table_info.table_path.clone(), 1)]),
        HashMap::from([(table_info.table_path.clone(), table_info.as_ref().clone())]),
        partitions_id_by_path,
        bucket_count_by_table_or_partition,
    ))
}

#[tokio::test]
async fn restoring_original_partition_holds_new_batches_under_overlapping_historical_traffic()
-> Result<()> {
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let accumulator = RecordAccumulator::new(
        Config {
            writer_batch_timeout_ms: 0,
            ..Default::default()
        },
        Arc::clone(&idempotence),
    );
    let (table_info, path_a) = partitioned_table(1, false);
    let path_b = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some("20200102".to_string()),
    ));
    let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some(HISTORICAL_PARTITION_VALUE.to_string()),
    ));
    let hist_cluster = partitioned_cluster_with_id(&table_info, &historical_path, 1, Some(1));

    let row_a = partition_row();
    let record_a = WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&path_a), 1, &row_a);
    let mut row_b = GenericRow::new(2);
    row_b.set_field(0, 2);
    row_b.set_field(1, "20200102");
    let record_b = WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&path_b), 1, &row_b);

    let handle_a1 = accumulator
        .append(&record_a, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle a1");
    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &path_a,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 1,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        Some(1)
    );
    let ready = accumulator.ready(&hist_cluster)?;
    let mut drained = accumulator.drain(Arc::clone(&hist_cluster), &ready.ready_nodes, i32::MAX)?;
    let active_a1 = drained.remove(&1).expect("node 1").pop().expect("a1");
    assert_eq!(active_a1.table_bucket.partition_id(), Some(1));

    let handle_b1 = accumulator
        .append(&record_b, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle b1");
    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &path_b,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 1,
                retired_partition_id: Some(20),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        Some(1)
    );

    let combined_cluster =
        combined_historical_and_original_cluster(&table_info, &historical_path, &path_a, 25);

    assert_eq!(
        accumulator.routing_bucket_count(&path_a, &table_info, &combined_cluster)?,
        1
    );
    let handle_a2 = accumulator
        .append(&record_a, 0, &combined_cluster, false)?
        .result_handle
        .expect("handle a2");

    let ready = accumulator.ready(&combined_cluster)?;
    let mut drained =
        accumulator.drain(Arc::clone(&combined_cluster), &ready.ready_nodes, i32::MAX)?;
    let b_batches = drained.remove(&1).expect("node 1");
    assert_eq!(b_batches.len(), 1);
    assert_eq!(
        b_batches[0].write_batch.original_partition_name(),
        Some("20200102")
    );
    assert_eq!(b_batches[0].table_bucket.partition_id(), Some(1));
    for batch in b_batches {
        idempotence.handle_completed_batch(
            &batch.table_bucket,
            batch.write_batch.batch_id(),
            batch.write_batch.writer_id(),
        );
        batch.write_batch.complete(Ok(()));
        accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
    }
    assert!(handle_b1.wait().await?.is_ok());

    let held_ready = accumulator.ready(&combined_cluster)?;
    assert!(held_ready.ready_nodes.is_empty());

    idempotence.handle_completed_batch(
        &active_a1.table_bucket,
        active_a1.write_batch.batch_id(),
        active_a1.write_batch.writer_id(),
    );
    active_a1.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(active_a1.write_batch.batch_id());
    assert!(handle_a1.wait().await?.is_ok());

    let restored_ready = accumulator.ready(&combined_cluster)?;
    assert_eq!(restored_ready.ready_nodes.len(), 1);
    let mut restored_drained = accumulator.drain(
        Arc::clone(&combined_cluster),
        &restored_ready.ready_nodes,
        i32::MAX,
    )?;
    let a2_batch = restored_drained
        .remove(&1)
        .expect("restored node 1")
        .pop()
        .expect("batch a2");
    assert_eq!(a2_batch.table_bucket.partition_id(), Some(25));
    assert!(!a2_batch.write_batch.targets_historical_partition());
    assert_eq!(a2_batch.write_batch.original_partition_name(), None);
    a2_batch.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(a2_batch.write_batch.batch_id());
    assert!(handle_a2.wait().await?.is_ok());

    let handle_a3 = accumulator
        .append(&record_a, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle a3");
    assert_eq!(
        accumulator.reroute_queued_writes_to_historical(
            &path_a,
            HistoricalRerouteTarget {
                historical_path: Arc::clone(&historical_path),
                table_id: 1,
                retired_partition_id: Some(25),
                historical_partition_id: 1,
                historical_bucket_count: 1,
                checked_cluster_generation: None,
            },
        ),
        Some(1)
    );
    let ready = accumulator.ready(&hist_cluster)?;
    let mut drained = accumulator.drain(Arc::clone(&hist_cluster), &ready.ready_nodes, i32::MAX)?;
    let active_a3 = drained.remove(&1).expect("node 1").pop().expect("a3");
    let transient_replacement = partitioned_cluster_with_id(&table_info, &path_a, 30, Some(1));
    assert_eq!(
        accumulator.routing_bucket_count(&path_a, &table_info, &transient_replacement)?,
        1
    );
    let handle_a4 = accumulator
        .append(&record_a, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle a4");
    idempotence.handle_completed_batch(
        &active_a3.table_bucket,
        active_a3.write_batch.batch_id(),
        active_a3.write_batch.writer_id(),
    );
    active_a3.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(active_a3.write_batch.batch_id());
    assert!(handle_a3.wait().await?.is_ok());

    let newer_hist_only = partitioned_cluster_with_id(&table_info, &historical_path, 1, Some(1));
    let resumed_ready = accumulator.ready(&newer_hist_only)?;
    assert_eq!(resumed_ready.ready_nodes.len(), 1);
    let mut resumed_drained = accumulator.drain(
        Arc::clone(&newer_hist_only),
        &resumed_ready.ready_nodes,
        i32::MAX,
    )?;
    let a4_batch = resumed_drained
        .remove(&1)
        .expect("resumed node 1")
        .pop()
        .expect("batch a4");
    assert_eq!(a4_batch.table_bucket.partition_id(), Some(1));
    assert!(a4_batch.write_batch.targets_historical_partition());
    a4_batch.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(a4_batch.write_batch.batch_id());
    assert!(handle_a4.wait().await?.is_ok());
    Ok(())
}

#[tokio::test]
async fn restoring_original_partition_allows_historical_retry_with_and_without_idempotence()
-> Result<()> {
    for enable_idempotence in [false, true] {
        let idempotence = if enable_idempotence {
            let mgr = enabled_idempotence();
            mgr.set_writer_id(42);
            mgr
        } else {
            disabled_idempotence()
        };
        let accumulator = RecordAccumulator::new(
            Config {
                writer_batch_timeout_ms: 0,
                ..Default::default()
            },
            Arc::clone(&idempotence),
        );
        let (table_info, path_a) = partitioned_table(1, false);
        let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
            Arc::new(table_info.table_path.clone()),
            Some(HISTORICAL_PARTITION_VALUE.to_string()),
        ));
        let hist_cluster = partitioned_cluster_with_id(&table_info, &historical_path, 1, Some(1));
        let row_a = partition_row();
        let record_a =
            WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&path_a), 1, &row_a);

        let handle_a1 = accumulator
            .append(&record_a, 0, &hist_cluster, false)?
            .result_handle
            .expect("handle a1");
        assert_eq!(
            accumulator.reroute_queued_writes_to_historical(
                &path_a,
                HistoricalRerouteTarget {
                    historical_path: Arc::clone(&historical_path),
                    table_id: 1,
                    retired_partition_id: Some(20),
                    historical_partition_id: 1,
                    historical_bucket_count: 1,
                    checked_cluster_generation: None,
                },
            ),
            Some(1)
        );
        let ready = accumulator.ready(&hist_cluster)?;
        let mut drained =
            accumulator.drain(Arc::clone(&hist_cluster), &ready.ready_nodes, i32::MAX)?;
        let batch_a1 = drained.remove(&1).expect("node 1").pop().expect("a1");
        assert_eq!(batch_a1.table_bucket.partition_id(), Some(1));
        assert_eq!(
            batch_a1.write_batch.has_batch_sequence(),
            enable_idempotence
        );

        let combined_cluster =
            combined_historical_and_original_cluster(&table_info, &historical_path, &path_a, 25);

        assert_eq!(
            accumulator.routing_bucket_count(&path_a, &table_info, &combined_cluster)?,
            1
        );
        let handle_a2 = accumulator
            .append(&record_a, 0, &combined_cluster, false)?
            .result_handle
            .expect("handle a2");

        let hist_tb = batch_a1.table_bucket.clone();
        accumulator.update_throttle(&hist_tb, 1.0);
        accumulator.re_enqueue(batch_a1);
        accumulator.update_throttle(&hist_tb, 0.0);
        accumulator.clear_retry_backoff();

        let retry_ready = accumulator.ready(&combined_cluster)?;
        assert_eq!(
            retry_ready.ready_nodes.len(),
            1,
            "historical retry must drain while pending restore (enable_idempotence={enable_idempotence})"
        );
        let mut retry_drained = accumulator.drain(
            Arc::clone(&combined_cluster),
            &retry_ready.ready_nodes,
            i32::MAX,
        )?;
        let retried_a1 = retry_drained
            .remove(&1)
            .expect("node 1")
            .pop()
            .expect("retried a1");
        assert_eq!(retried_a1.table_bucket.partition_id(), Some(1));
        assert!(retried_a1.write_batch.targets_historical_partition());
        assert!(retried_a1.write_batch.attempts() >= 1);

        let held_ready = accumulator.ready(&combined_cluster)?;
        assert!(held_ready.ready_nodes.is_empty());

        if enable_idempotence {
            idempotence.handle_completed_batch(
                &retried_a1.table_bucket,
                retried_a1.write_batch.batch_id(),
                retried_a1.write_batch.writer_id(),
            );
        }
        retried_a1.write_batch.complete(Ok(()));
        accumulator.remove_incomplete_batches(retried_a1.write_batch.batch_id());
        assert!(handle_a1.wait().await?.is_ok());

        let restored_ready = accumulator.ready(&combined_cluster)?;
        assert_eq!(restored_ready.ready_nodes.len(), 1);
        let mut restored_drained = accumulator.drain(
            Arc::clone(&combined_cluster),
            &restored_ready.ready_nodes,
            i32::MAX,
        )?;
        let restored_a2 = restored_drained
            .remove(&1)
            .expect("restored node 1")
            .pop()
            .expect("batch a2");
        assert_eq!(restored_a2.table_bucket.partition_id(), Some(25));
        assert!(!restored_a2.write_batch.targets_historical_partition());
        assert_eq!(restored_a2.write_batch.original_partition_name(), None);
        restored_a2.write_batch.complete(Ok(()));
        accumulator.remove_incomplete_batches(restored_a2.write_batch.batch_id());
        assert!(handle_a2.wait().await?.is_ok());
        assert!(!accumulator.has_incomplete());
        accumulator.begin_flush();
        accumulator.await_flush_completion().await?;
    }
    Ok(())
}

#[tokio::test]
async fn shared_historical_bucket_re_enqueue_orders_retries_by_live_adjusted_sequences()
-> Result<()> {
    let idempotence = enabled_idempotence();
    idempotence.set_writer_id(42);
    let accumulator = RecordAccumulator::new(
        Config {
            writer_batch_timeout_ms: 0,
            ..Default::default()
        },
        Arc::clone(&idempotence),
    );
    let (table_info, path_a) = partitioned_table(1, false);
    let path_b = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some("20200102".to_string()),
    ));
    let historical_path = Arc::new(PhysicalTablePath::of_partitioned(
        Arc::new(table_info.table_path.clone()),
        Some(HISTORICAL_PARTITION_VALUE.to_string()),
    ));
    let hist_cluster = partitioned_cluster_with_id(&table_info, &historical_path, 1, Some(1));
    let nodes = HashSet::from([hist_cluster.get_tablet_server(1).expect("server").clone()]);

    let make_row = |id: i32, dt: &'static str| {
        let mut row = GenericRow::new(2);
        row.set_field(0, id);
        row.set_field(1, dt);
        row
    };
    let append_and_drain = |path: &Arc<PhysicalTablePath>,
                            dt: &'static str,
                            id: i32,
                            reroute: bool|
     -> Result<(ReadyWriteBatch, ResultHandle)> {
        let row = make_row(id, dt);
        let record = WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(path), 1, &row);
        let handle = accumulator
            .append(&record, 0, &hist_cluster, false)?
            .result_handle
            .expect("handle");
        if reroute {
            assert_eq!(
                accumulator.reroute_queued_writes_to_historical(
                    path,
                    HistoricalRerouteTarget {
                        historical_path: Arc::clone(&historical_path),
                        table_id: 1,
                        retired_partition_id: Some(20),
                        historical_partition_id: 1,
                        historical_bucket_count: 1,
                        checked_cluster_generation: None,
                    },
                ),
                Some(1)
            );
        }
        let ready = accumulator.ready(&hist_cluster)?;
        assert_eq!(ready.ready_nodes.len(), 1);
        let mut drained = accumulator.drain(Arc::clone(&hist_cluster), &nodes, i32::MAX)?;
        let mut batch = drained.remove(&1).expect("node 1").pop().expect("batch");
        let _ = batch.write_batch.build()?;
        Ok((batch, handle))
    };

    let (b0, h0) = append_and_drain(&path_a, "20200101", 0, true)?;
    let (b1, h1) = append_and_drain(&path_a, "20200101", 1, false)?;
    let (b2, h2) = append_and_drain(&path_a, "20200101", 2, false)?;
    let (b3, h3) = append_and_drain(&path_b, "20200102", 3, true)?;
    let (b4, h4) = append_and_drain(&path_b, "20200102", 4, false)?;
    assert_eq!(b0.write_batch.batch_sequence(), 0);
    assert_eq!(b1.write_batch.batch_sequence(), 1);
    assert_eq!(b2.write_batch.batch_sequence(), 2);
    assert_eq!(b3.write_batch.batch_sequence(), 3);
    assert_eq!(b4.write_batch.batch_sequence(), 4);

    let row5 = make_row(5, "20200102");
    let rec5 = WriteRecord::for_append(Arc::clone(&table_info), Arc::clone(&path_b), 1, &row5);
    let h5 = accumulator
        .append(&rec5, 0, &hist_cluster, false)?
        .result_handle
        .expect("handle 5");

    let b3_id = b3.write_batch.batch_id();
    let b4_id = b4.write_batch.batch_id();
    accumulator.re_enqueue(b3);

    for batch in [b1, b2] {
        idempotence.handle_failed_batch(
            &batch.table_bucket,
            batch.write_batch.batch_id(),
            batch.write_batch.writer_id(),
            Some(FlussError::AuthorizationException),
            true,
        );
        batch
            .write_batch
            .complete(Err(broadcast::Error::WriteFailed {
                code: FlussError::AuthorizationException.code(),
                message: "denied".to_string(),
            }));
        accumulator.remove_incomplete_batches(batch.write_batch.batch_id());
    }
    assert!(h1.wait().await?.is_err());
    assert!(h2.wait().await?.is_err());

    accumulator.re_enqueue(b4);

    idempotence.handle_completed_batch(
        &b0.table_bucket,
        b0.write_batch.batch_id(),
        b0.write_batch.writer_id(),
    );
    b0.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(b0.write_batch.batch_id());
    assert!(h0.wait().await?.is_ok());

    let mut drained1 = accumulator.drain(Arc::clone(&hist_cluster), &nodes, i32::MAX)?;
    let mut next_b3 = drained1
        .remove(&1)
        .expect("b3 must drain first")
        .pop()
        .expect("b3");
    assert_eq!(next_b3.write_batch.batch_id(), b3_id);
    assert_eq!(next_b3.write_batch.batch_sequence(), 1);
    let b3_bytes = next_b3.write_batch.build()?;
    let b3_log = crate::record::LogRecordBatch::new(b3_bytes);
    b3_log.ensure_valid()?;
    assert_eq!(b3_log.batch_sequence(), 1);
    idempotence.handle_completed_batch(
        &next_b3.table_bucket,
        next_b3.write_batch.batch_id(),
        next_b3.write_batch.writer_id(),
    );
    next_b3.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(next_b3.write_batch.batch_id());
    assert!(h3.wait().await?.is_ok());

    let mut drained2 = accumulator.drain(Arc::clone(&hist_cluster), &nodes, i32::MAX)?;
    let mut next_b4 = drained2
        .remove(&1)
        .expect("b4 must drain second")
        .pop()
        .expect("b4");
    assert_eq!(next_b4.write_batch.batch_id(), b4_id);
    assert_eq!(next_b4.write_batch.batch_sequence(), 2);
    let b4_bytes = next_b4.write_batch.build()?;
    let b4_log = crate::record::LogRecordBatch::new(b4_bytes);
    b4_log.ensure_valid()?;
    assert_eq!(b4_log.batch_sequence(), 2);
    idempotence.handle_completed_batch(
        &next_b4.table_bucket,
        next_b4.write_batch.batch_id(),
        next_b4.write_batch.writer_id(),
    );
    next_b4.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(next_b4.write_batch.batch_id());
    assert!(h4.wait().await?.is_ok());

    let mut drained3 = accumulator.drain(Arc::clone(&hist_cluster), &nodes, i32::MAX)?;
    let next_b5 = drained3
        .remove(&1)
        .expect("fresh b5 must drain after retries")
        .pop()
        .expect("b5");
    assert_eq!(next_b5.write_batch.batch_sequence(), 3);
    idempotence.handle_completed_batch(
        &next_b5.table_bucket,
        next_b5.write_batch.batch_id(),
        next_b5.write_batch.writer_id(),
    );
    next_b5.write_batch.complete(Ok(()));
    accumulator.remove_incomplete_batches(next_b5.write_batch.batch_id());
    assert!(h5.wait().await?.is_ok());

    assert!(!accumulator.has_incomplete());
    accumulator.begin_flush();
    accumulator.await_flush_completion().await?;
    Ok(())
}
