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

#![cfg(feature = "integration_tests")]

mod support;

use arrow::array::{Array, ArrayRef, Int32Array, StringArray};
use arrow::record_batch::RecordBatch;
use fluss::metadata::{
    AddColumn, AlterTableChanges, ColumnPositionType, DataTypes, JsonSerde, Schema, TableBucket,
    TableDescriptor, TableInfo, TablePath,
};
use fluss::predicate::col;
use fluss::row::GenericRow;
use fluss::rpc::message::OffsetSpec;
use fluss_lake::{
    FlussLakeError, FlussLakeLogPartition, FlussLakeLogRange, FlussLakePartitionIdentity,
    FlussLakeReadContext, FlussLakeTable, LakePlannerContext, LakeReaderContext, LakeSource,
    LakeSplit, RecordBatchStream,
};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use std::sync::Arc;
use std::time::Duration;

fn append_schema() -> Schema {
    Schema::builder()
        .column("id", DataTypes::int())
        .column("name", DataTypes::string())
        .build()
        .unwrap()
}

fn pk_schema() -> Schema {
    Schema::builder()
        .column("id", DataTypes::int())
        .column("name", DataTypes::string())
        .primary_key(vec!["id"])
        .unwrap()
        .build()
        .unwrap()
}

fn sorted_ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut ids: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn append_batch(ids: Vec<i32>, names: Vec<&str>) -> RecordBatch {
    RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
        ("name", Arc::new(StringArray::from(names)) as ArrayRef),
    ])
    .expect("Failed to build append record batch")
}

#[tokio::test]
async fn append_log_plan_uses_frozen_stop_offset_after_planning() {
    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "test_union_read_frozen_append_log");
    let descriptor = TableDescriptor::builder()
        .schema(append_schema())
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let table = connection.get_table(&path).await.unwrap();
    let writer = table.new_append().unwrap().create_writer().unwrap();
    writer
        .append_arrow_batch(append_batch(vec![1, 2, 3], vec!["one", "two", "three"]))
        .unwrap();
    writer.flush().await.unwrap();

    let lake_table = FlussLakeTable::new(connection.clone(), &path);
    let scan = lake_table.new_scan().with_projection(vec![0]);
    let plan = scan.plan().await.unwrap();
    let context = plan.read_context().clone();
    drop(plan);

    writer
        .append_arrow_batch(append_batch(vec![4, 5], vec!["four", "five"]))
        .unwrap();
    writer.flush().await.unwrap();

    let splits = scan
        .plan_with_context(&context)
        .await
        .unwrap()
        .splits()
        .to_vec();
    let batches = tokio::time::timeout(
        Duration::from_secs(10),
        scan.new_reader()
            .read_splits(&splits)
            .unwrap()
            .try_collect::<Vec<_>>(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(sorted_ids(&batches), [1, 2, 3]);
    // A lake-only reader must reject the log range instead of returning no rows.
    assert!(matches!(
        lake_table
            .new_scan()
            .with_lake_only(true)
            .new_reader()
            .read_split(&splits[0]),
        Err(FlussLakeError::PlanningFailed(_))
    ));
    // Neither prefix is pushed into Fluss log statistics. The task must still
    // distinguish their exact row filters when the worker rebuilds the scan.
    let filtered = scan.clone().with_filter(col("name").starts_with("t"));
    let plan = filtered.plan_with_context(&context).await.unwrap();
    let task = &plan.splits()[0];
    let wire = context.to_protobuf().unwrap();
    let descriptors = std::slice::from_ref(task.descriptor());
    let imported = filtered.import_splits(&wire, descriptors).await.unwrap();
    assert_eq!(
        sorted_ids(
            &filtered
                .new_reader()
                .read_splits(&imported)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        ),
        [2, 3]
    );
    assert!(matches!(
        scan.new_reader().read_split(task),
        Err(FlussLakeError::InvalidReadContext(_))
    ));
    let wrong = scan.clone().with_filter(col("name").starts_with("o"));
    assert!(matches!(
        wrong.import_splits(&wire, descriptors).await,
        Err(FlussLakeError::InvalidReadContext(_))
    ));
    drop(writer);
    admin.drop_table(&path, false).await.unwrap();
    assert!(matches!(
        scan.plan_with_context(&context).await,
        Err(FlussLakeError::DataUnavailable(_))
    ));
}

#[tokio::test]
async fn frozen_schema_survives_alter_table_after_planning() {
    let cluster = support::get_shared_cluster();
    let connection = Arc::new(cluster.get_fluss_connection().await);
    let admin = connection.get_admin().expect("Failed to get Fluss admin");
    let table_path = TablePath::new("fluss", "test_union_read_stale_schema");
    let table_descriptor = TableDescriptor::builder()
        .schema(
            Schema::builder()
                .column("id", DataTypes::int())
                .column("name", DataTypes::string())
                .build()
                .expect("Failed to build UnionRead integration test schema"),
        )
        .property("table.datalake.enabled", "true")
        .property("table.datalake.format", "paimon")
        .build()
        .expect("Failed to build UnionRead integration test table descriptor");
    support::create_table(&admin, &table_path, &table_descriptor).await;

    let table = connection
        .get_table(&table_path)
        .await
        .expect("Failed to open UnionRead integration test table");
    let frozen_info = table.get_table_info().clone();
    let writer = table
        .new_append()
        .expect("Failed to create append operation")
        .create_writer()
        .expect("Failed to create append writer");
    writer
        .append_arrow_batch(append_batch(vec![1, 2], vec!["a", "b"]))
        .expect("Failed to append pre-plan batch");
    writer
        .flush()
        .await
        .expect("Failed to flush pre-plan batch");

    let lake_table = FlussLakeTable::new(connection.clone(), &table_path);
    let scan = lake_table.new_scan();
    let plan = scan
        .plan()
        .await
        .expect("Failed to plan append-log UnionRead");
    assert_eq!(plan.splits().len(), 1);
    let mut live_events = scan.new_stream().start(plan.read_context()).await.unwrap();
    while !matches!(
        live_events.try_next().await.unwrap().unwrap(),
        fluss_lake::UnionReadEvent::SnapshotFinished(_)
    ) {}
    let stale_split = plan.splits()[0].clone();

    let age_type_json = serde_json::to_vec(
        &DataTypes::int()
            .serialize_json()
            .expect("Failed to serialize INT type"),
    )
    .expect("Failed to encode INT type json");
    admin
        .alter_table(
            &table_path,
            false,
            AlterTableChanges {
                add_columns: vec![AddColumn {
                    column_name: "age".to_string(),
                    data_type_json: age_type_json,
                    comment: None,
                    position: ColumnPositionType::Last,
                }],
                ..Default::default()
            },
        )
        .await
        .expect("Failed to alter UnionRead integration test table");

    let replanned = scan.plan_with_context(plan.read_context()).await.unwrap();
    assert_eq!(replanned.schema(), plan.schema());
    let retained = stale_split.clone();
    let expected_schema = plan.schema().clone();
    drop(plan);
    drop(scan);
    let reopened_table = FlussLakeTable::new(connection.clone(), &table_path);
    let batches = tokio::time::timeout(Duration::from_secs(10), async {
        reopened_table
            .new_scan()
            .new_reader()
            .read_split(&retained)?
            .try_collect::<Vec<_>>()
            .await
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert!(
        batches
            .iter()
            .all(|batch| batch.schema() == expected_schema)
    );

    // The schema may also change during capture: old schema, newer stop.
    let live_table = connection.get_table(&table_path).await.unwrap();
    let live_writer = live_table.new_append().unwrap().create_writer().unwrap();
    live_writer
        .append_arrow_batch(
            RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int32Array::from(vec![3])) as ArrayRef),
                ("name", Arc::new(StringArray::from(vec!["c"])) as ArrayRef),
                ("age", Arc::new(Int32Array::from(vec![30])) as ArrayRef),
            ])
            .unwrap(),
        )
        .unwrap();
    live_writer.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        use fluss_lake::UnionReadEvent::{Changes, SchemaChanged};
        let Some(SchemaChanged { captured, observed }) = live_events.try_next().await.unwrap()
        else {
            panic!("expected schema notification before the new row");
        };
        assert_eq!(
            (captured, observed),
            (frozen_info.schema_id, live_table.get_table_info().schema_id)
        );
        let Some(Changes { batches, .. }) = live_events.try_next().await.unwrap() else {
            panic!("missing change after schema notification");
        };
        assert_eq!(batches[0].batch.schema(), expected_schema);
    })
    .await
    .unwrap();
    drop(live_events);
    let later = reopened_table.capture_read_context().await.unwrap();
    let mixed =
        FlussLakeReadContext::from_boundary(&frozen_info, None, later.log_ranges().to_vec())
            .unwrap();
    let reopened_scan = reopened_table.new_scan().with_filter(col("id").eq(3_i32));
    let mixed_plan = reopened_scan.plan_with_context(&mixed).await.unwrap();
    let batches: Vec<_> = reopened_scan
        .new_reader()
        .read_splits(mixed_plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(batches[0].schema(), expected_schema);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        3
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "c"
    );
    drop(live_writer);
    drop(writer);
    admin
        .drop_table(&table_path, false)
        .await
        .expect("Failed to drop UnionRead integration test table");
}

#[tokio::test]
async fn shared_read_metadata_does_not_outlive_the_read_attempt() {
    let cluster = support::get_shared_cluster();
    let connection = Arc::new(cluster.get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "test_union_read_metadata_session");
    let descriptor = TableDescriptor::builder()
        .schema(append_schema())
        .distributed_by(Some(2), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let lake_table = FlussLakeTable::new(connection.clone(), &path);
    let scan = lake_table.new_scan();
    let mut previous_splits = None;

    for generation in 0..2 {
        let reader = scan.new_reader();
        if generation > 0 {
            admin.drop_table(&path, false).await.unwrap();
            support::create_table(&admin, &path, &descriptor).await;
            // A fresh attempt must reject tasks for the dropped table.
            let result = reader
                .read_splits(previous_splits.as_deref().unwrap())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await;
            assert!(matches!(result, Err(FlussLakeError::DataUnavailable(_))));
        }
        let table = connection.get_table(&path).await.unwrap();
        let writer = table.new_append().unwrap().create_writer().unwrap();
        let expected: Vec<i32> = (generation * 100..generation * 100 + 16).collect();
        writer
            .append_arrow_batch(append_batch(expected.clone(), vec!["value"; 16]))
            .unwrap();
        writer.flush().await.unwrap();
        drop(writer);
        let plan = scan.plan().await.unwrap();
        assert_eq!(plan.splits().len(), 2);
        let batches = tokio::time::timeout(
            Duration::from_secs(10),
            reader
                .read_splits(plan.splits())
                .unwrap()
                .try_collect::<Vec<_>>(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(sorted_ids(&batches), expected);
        previous_splits = Some(plan.splits().to_vec());
    }
    admin.drop_table(&path, false).await.unwrap();
}

fn lake_context(info: &TableInfo, seam: i64, stop: i64) -> FlussLakeReadContext {
    FlussLakeReadContext::from_boundary(
        info,
        Some(1),
        vec![FlussLakeLogRange::new(
            TableBucket::new(info.table_id, 0),
            FlussLakeLogPartition::Ordinary(FlussLakePartitionIdentity::Unpartitioned),
            1,
            Some(seam),
            stop,
            0,
        )],
    )
    .unwrap()
}

fn baseline_file(snapshot_id: i64, file: u8) -> LakeSplit {
    LakeSplit {
        format: "paimon".into(),
        snapshot_id,
        partition: FlussLakePartitionIdentity::Unpartitioned,
        bucket_id: 0,
        bucket_count: 1,
        estimated_rows: None,
        estimated_size: None,
        payload_version: 1,
        payload: vec![file],
    }
}

struct Baseline(RecordBatch);
impl LakeSource for Baseline {
    fn format(&self) -> &str {
        "paimon"
    }
    fn plan<'a>(
        &'a self,
        ctx: LakePlannerContext<'a>,
    ) -> BoxFuture<'a, fluss_lake::Result<Vec<LakeSplit>>> {
        Box::pin(async move { Ok(vec![baseline_file(ctx.snapshot_id, 1)]) })
    }
    fn read<'a>(
        &'a self,
        ctx: LakeReaderContext<'a>,
    ) -> BoxFuture<'a, fluss_lake::Result<RecordBatchStream>> {
        Box::pin(async move {
            let batch = self.0.project(ctx.projection).unwrap();
            Ok(Box::pin(futures::stream::iter([Ok(batch)])) as RecordBatchStream)
        })
    }
}

// Model a slow file without relying on timing: each lake read waits for its permit.
struct GatedFiles {
    files: std::ops::Range<u8>,
    opened: tokio::sync::mpsc::UnboundedSender<(u8, tokio::sync::oneshot::Sender<()>)>,
}

impl LakeSource for GatedFiles {
    fn format(&self) -> &str {
        "paimon"
    }

    fn plan<'a>(
        &'a self,
        ctx: LakePlannerContext<'a>,
    ) -> BoxFuture<'a, fluss_lake::Result<Vec<LakeSplit>>> {
        Box::pin(async move {
            Ok(self
                .files
                .clone()
                .map(|id| baseline_file(ctx.snapshot_id, id))
                .collect())
        })
    }

    fn read<'a>(
        &'a self,
        ctx: LakeReaderContext<'a>,
    ) -> BoxFuture<'a, fluss_lake::Result<RecordBatchStream>> {
        Box::pin(async move {
            let id = ctx.splits[0].payload[0];
            let (allow, wait) = tokio::sync::oneshot::channel();
            self.opened.send((id, allow)).unwrap();
            wait.await.unwrap();
            Baseline(append_batch(vec![i32::from(id)], vec!["file"]))
                .read(ctx)
                .await
        })
    }
}

#[tokio::test]
async fn bootstrap_refills_free_slots_and_resumes_only_unfinished_files() {
    use fluss_lake::UnionReadEvent::*;
    let conn = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = conn.get_admin().unwrap();
    let path = TablePath::new("fluss", "stream_slow_lake_file");
    let descriptor = TableDescriptor::builder()
        .schema(append_schema())
        .property("table.datalake.enabled", "true")
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let table = conn.get_table(&path).await.unwrap();
    let ctx = lake_context(table.get_table_info(), 0, 0);
    let (opened, mut reads) = tokio::sync::mpsc::unbounded_channel();
    let scan = FlussLakeTable::new(conn.clone(), &path).new_scan();
    let plan_files = |files| {
        scan.clone()
            .with_lake_source(Arc::new(GatedFiles {
                files,
                opened: opened.clone(),
            }))
            .new_stream()
    };
    let reader = plan_files(0..3);
    let mut stream = reader.start(&ctx).await.unwrap();
    let scenario = async {
        let gates = async {
            let (slow_id, slow) = reads.recv().await.unwrap();
            let (_, fast) = reads.recv().await.unwrap();
            assert!(reads.try_recv().is_err(), "opened more than two files");
            fast.send(()).unwrap();
            let (_, next) = reads.recv().await.unwrap();
            next.send(()).unwrap();
            (slow_id, slow)
        };
        let consume = async {
            let mut done = Vec::new();
            while done.len() < 2 {
                match stream.try_next().await.unwrap().unwrap() {
                    Snapshot { .. } => {}
                    SnapshotTaskFinished(task) => done.push(task),
                    _ => panic!("unfinished file must prevent global completion"),
                }
            }
            done
        };
        let ((slow_id, slow), done) = tokio::join!(gates, consume);
        drop(stream);
        assert!(slow.send(()).is_err(), "dropped reader still owns a file");
        let saved = serde_json::to_vec(&done).unwrap();
        let done: Vec<_> = serde_json::from_slice(&saved).unwrap();
        // Same boundary and task indices, but the files belong to another plan.
        assert!(matches!(
            plan_files(3..6).resume_bootstrap(&ctx, &done).await,
            Err(FlussLakeError::InvalidReadContext(_))
        ));
        let mut restored = reader.resume_bootstrap(&ctx, &done).await.unwrap();
        let release_remaining = async {
            let (id, permit) = reads.recv().await.unwrap();
            assert_eq!(id, slow_id);
            permit.send(()).unwrap();
        };
        let finish = async {
            let Some(Snapshot { task, batch }) = restored.try_next().await.unwrap() else {
                panic!("missing unfinished file")
            };
            assert_eq!(sorted_ids(&[batch]), [i32::from(slow_id)]);
            assert!(
                matches!(restored.try_next().await.unwrap(), Some(SnapshotTaskFinished(t)) if t == task)
            );
            assert!(matches!(
                restored.try_next().await.unwrap(),
                Some(SnapshotFinished(_))
            ));
        };
        tokio::join!(release_remaining, finish);
    };
    tokio::time::timeout(Duration::from_secs(15), scenario)
        .await
        .unwrap();
    admin.drop_table(&path, false).await.unwrap();
}

#[tokio::test]
async fn append_reads_lake_baseline_and_only_the_log_tail() {
    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "test_union_read_stub_lake_and_tail");
    let descriptor = TableDescriptor::builder()
        .schema(append_schema())
        .property("table.datalake.enabled", "true")
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let table = connection.get_table(&path).await.unwrap();
    let writer = table.new_append().unwrap().create_writer().unwrap();
    writer
        .append_arrow_batch(append_batch(vec![1, 2], vec!["baseline", "tail"]))
        .unwrap();
    writer.flush().await.unwrap();
    let info = table.get_table_info();
    // Supply an engine-captured boundary: offset 0 is already in the lake.
    let context = lake_context(info, 1, 2);
    let scan = FlussLakeTable::new(connection.clone(), &path)
        .new_scan()
        .with_lake_source(Arc::new(Baseline(append_batch(vec![1], vec!["baseline"]))))
        .with_projection(vec![0]);
    let plan = scan.plan_with_context(&context).await.unwrap();
    let batches = scan
        .new_reader()
        .read_splits(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(sorted_ids(&batches), [1, 2]);
    admin.drop_table(&path, false).await.unwrap();
}

#[tokio::test]
async fn pk_lake_baseline_with_an_empty_tail_needs_no_overlay_budget() {
    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "union_read_pk_empty_tail");
    let descriptor = TableDescriptor::builder()
        .schema(pk_schema())
        .property("table.datalake.enabled", "true")
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let info = admin.get_table_info(&path).await.unwrap();
    let context = lake_context(&info, 0, 0);
    let scan = FlussLakeTable::new(connection, &path)
        .new_scan()
        .with_lake_source(Arc::new(Baseline(append_batch(vec![1], vec!["baseline"]))))
        .with_projection(vec![1]);
    let plan = scan.plan_with_context(&context).await.unwrap();
    let batches = scan
        .new_reader()
        .with_memory_budget(Arc::new(fluss::client::LimitedReadMemoryBudget::new(0)))
        .read_splits(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        batches,
        [RecordBatch::try_new(
            plan.schema(),
            vec![Arc::new(StringArray::from(vec!["baseline"]))]
        )
        .unwrap()]
    );
    admin.drop_table(&path, false).await.unwrap();
}

#[tokio::test]
async fn pk_lake_and_sparse_tail_filter_the_reconciled_rows() {
    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "union_read_pk_lake_and_sparse_tail");
    let descriptor = TableDescriptor::builder()
        .schema(pk_schema())
        .property("table.datalake.enabled", "true")
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let table = connection.get_table(&path).await.unwrap();
    let writer = table.new_upsert().unwrap().create_writer().unwrap();
    for row in [
        pk_row(1, "keep"),
        pk_row(2, "keep"),
        pk_row(3, "old"),
        pk_row(4, "keep"),
    ] {
        writer.upsert(&row).unwrap().await.unwrap();
    }
    let seam = admin
        .list_offsets(&path, &[0], OffsetSpec::Latest)
        .await
        .unwrap()[&0];
    writer.upsert(&pk_row(1, "old")).unwrap().await.unwrap();
    // Each missing-key delete is acknowledged separately so it forms a zero-row CDC batch.
    writer.delete(&pk_row(99, "")).unwrap().await.unwrap();
    writer.delete(&pk_row(2, "keep")).unwrap().await.unwrap();
    writer.upsert(&pk_row(3, "keep")).unwrap().await.unwrap();
    writer.delete(&pk_row(99, "")).unwrap().await.unwrap();
    let stop = admin
        .list_offsets(&path, &[0], OffsetSpec::Latest)
        .await
        .unwrap()[&0];
    let context = lake_context(table.get_table_info(), seam, stop);
    let baseline = Baseline(append_batch(
        vec![1, 2, 3, 4],
        vec!["keep", "keep", "old", "keep"],
    ));
    let scan = FlussLakeTable::new(connection.clone(), &path)
        .new_scan()
        .with_lake_source(Arc::new(baseline))
        .with_filter(col("name").eq("keep"))
        .with_projection(vec![0]);
    let plan = scan.plan_with_context(&context).await.unwrap();
    let rows = scan.new_reader().read_splits(plan.splits()).unwrap();
    let batches = tokio::time::timeout(Duration::from_secs(30), rows.try_collect::<Vec<_>>())
        .await
        .expect("PK read did not finish after consuming the final empty batch")
        .unwrap();
    assert_eq!(sorted_ids(&batches), [3, 4]);

    // A lake-only scan can share the boundary and ignores the changes after the seam.
    let scan = scan.with_lake_only(true);
    let plan = scan.plan_with_context(&context).await.unwrap();
    let rows = scan.new_reader().read_splits(plan.splits()).unwrap();
    let batches = rows.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(sorted_ids(&batches), [1, 2, 4]);
    admin.drop_table(&path, false).await.unwrap();
}

#[tokio::test]
async fn dropped_partition_fails_a_frozen_log_read() {
    use fluss::metadata::PartitionSpec;
    use std::collections::HashMap;

    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "test_union_read_expired_partition");
    let descriptor = TableDescriptor::builder()
        .schema(append_schema())
        .partitioned_by(vec!["name"])
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let partition = PartitionSpec::new(HashMap::from([("name", "expired")]));
    admin
        .create_partition(&path, &partition, false)
        .await
        .unwrap();
    let table = connection.get_table(&path).await.unwrap();
    let writer = table.new_append().unwrap().create_writer().unwrap();
    writer
        .append_arrow_batch(append_batch(vec![1], vec!["expired"]))
        .unwrap();
    writer.flush().await.unwrap();
    let scan = FlussLakeTable::new(connection.clone(), &path).new_scan();
    let plan = scan.plan().await.unwrap();
    // Keep a core reader subscribed across deletion; checking only when a split
    // opens would miss a partition disappearing after its first batch.
    let scanner = table.new_scan().create_record_batch_log_scanner().unwrap();
    let mut active = fluss::client::RecordBatchLogReader::new_from_ranges(
        scanner,
        vec![fluss::client::BoundedLogReadRange {
            bucket: plan.read_context().log_ranges()[0].table_bucket().clone(),
            starting_offset: 0,
            stopping_offset: 2,
        }],
    )
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(15), active.next_batch())
            .await
            .unwrap()
            .unwrap()
            .is_some()
    );
    admin
        .drop_partition(&path, &partition, false)
        .await
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(15), active.next_batch())
        .await
        .expect("bounded reader must observe deletion")
        .unwrap_err();
    assert_eq!(
        error.api_error(),
        Some(fluss::error::FlussError::PartitionNotExists)
    );
    let stream = scan.new_reader().read_splits(plan.splits()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(15), stream.try_collect::<Vec<_>>())
        .await
        .expect("bounded read must terminate");
    assert!(
        matches!(result, Err(FlussLakeError::DataUnavailable(_))),
        "{result:?}"
    );
    admin.drop_table(&path, false).await.unwrap();
}

fn pk_row(id: i32, name: &'static str) -> GenericRow<'static> {
    let mut row = GenericRow::new(2);
    row.set_field(0, id);
    row.set_field(1, name);
    row
}

#[tokio::test]
async fn complete_log_pk_read_applies_changes_only_up_to_the_frozen_stop() {
    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "union_read_pk_complete_log");
    let descriptor = TableDescriptor::builder()
        .schema(pk_schema())
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let table = connection.get_table(&path).await.unwrap();
    let writer = table.new_upsert().unwrap().create_writer().unwrap();
    for value in [pk_row(1, "old"), pk_row(2, "remove"), pk_row(1, "kept")] {
        writer.upsert(&value).unwrap().await.unwrap();
    }
    writer.delete(&pk_row(2, "remove")).unwrap().await.unwrap();
    let scan = FlussLakeTable::new(connection.clone(), &path)
        .new_scan()
        .with_projection(vec![1]);
    // The cluster periodically creates KV snapshots. Pin the complete-log path
    // explicitly so this read does not depend on snapshot timing.
    let info = table.get_table_info();
    let stop = admin
        .list_offsets(&path, &[0], fluss::rpc::message::OffsetSpec::Latest)
        .await
        .unwrap()[&0];
    let context = FlussLakeReadContext::from_boundary(
        info,
        None,
        vec![fluss_lake::FlussLakeLogRange::new(
            fluss::metadata::TableBucket::new(info.table_id, 0),
            fluss_lake::FlussLakeLogPartition::Ordinary(
                fluss_lake::FlussLakePartitionIdentity::Unpartitioned,
            ),
            1,
            None,
            stop,
            0,
        )],
    )
    .unwrap();
    let plan = scan.plan_with_context(&context).await.unwrap();
    writer
        .upsert(&pk_row(1, "too late"))
        .unwrap()
        .await
        .unwrap();
    let batches = scan
        .new_reader()
        .read_splits(plan.splits())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let names: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
        })
        .collect();
    assert_eq!(names, [Some("kept")]);
    admin.drop_table(&path, false).await.unwrap();
}

#[cfg(feature = "kv-snapshot")]
#[tokio::test]
async fn kv_snapshot_and_retained_tail_recover_the_frozen_pk_view() {
    let connection = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new("fluss", "union_read_pk_truncated");
    let descriptor = TableDescriptor::builder()
        .schema(pk_schema())
        .distributed_by(Some(1), vec!["id".into()])
        .property("table.log.ttl", "2s")
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let table = connection.get_table(&path).await.unwrap();
    let writer = table.new_upsert().unwrap().create_writer().unwrap();
    for row in [
        pk_row(1, "untouched"),
        pk_row(2, "old"),
        pk_row(3, "deleted"),
    ] {
        writer.upsert(&row).unwrap().await.unwrap();
    }

    // Wait for real retention: the untouched row can now only come from the snapshot.
    let lake_table = FlussLakeTable::new(connection.clone(), &path);
    let mut wire = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let context = lake_table.capture_read_context().await.unwrap();
            if context.log_ranges()[0].earliest_offset() == 3 {
                break context.to_protobuf().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("baseline changelog was never truncated");
    let original_snapshot = wire.log_ranges[0].kv_snapshot_id.unwrap();
    // Keep the tail available even on a slow worker.
    admin
        .alter_table(
            &path,
            false,
            AlterTableChanges {
                config_changes: vec![fluss::metadata::AlterConfig::new(
                    "table.log.ttl",
                    None,
                    fluss::metadata::AlterConfigOpType::Delete,
                )],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    writer.upsert(&pk_row(2, "updated")).unwrap().await.unwrap();
    writer.delete(&pk_row(3, "")).unwrap().await.unwrap();
    writer
        .upsert(&pk_row(4, "inserted"))
        .unwrap()
        .await
        .unwrap();
    let stop = admin
        .list_offsets(&path, &[0], OffsetSpec::Latest)
        .await
        .unwrap()[&0];
    // Select the stop after the writes while keeping the original snapshot ID and seam.
    wire.log_ranges[0].stop_offset = Some(stop);
    let scan = lake_table.new_scan().with_projection(vec![1]);
    let read = async |wire: &fluss::protocol::PbUnionReadContext| {
        let context = lake_table.import_read_context(wire).await?;
        let plan = scan.plan_with_context(&context).await?;
        scan.new_reader()
            .read_splits(plan.splits())?
            .try_collect::<Vec<_>>()
            .await
    };
    writer
        .upsert(&pk_row(2, "too late"))
        .unwrap()
        .await
        .unwrap();
    let batches = read(&wire).await.unwrap();
    fn frozen_names(batches: &[RecordBatch]) -> Vec<&str> {
        use arrow::array::AsArray;
        let mut names: Vec<_> = batches
            .iter()
            .flat_map(|b| b.column(0).as_string::<i32>().iter().flatten())
            .collect();
        names.sort_unstable();
        names
    }
    assert_eq!(frozen_names(&batches), ["inserted", "untouched", "updated"]);

    let seam = wire.log_ranges[0].start_offset.unwrap();
    wire.log_ranges[0].start_offset = Some(seam + 1);
    assert!(matches!(
        read(&wire).await,
        Err(FlussLakeError::InvalidReadContext(_))
    ));
    wire.log_ranges[0].start_offset = Some(seam);
    wire.log_ranges[0].kv_snapshot_id = Some(i64::MAX);
    let missing = read(&wire).await;
    assert!(
        matches!(missing, Err(FlussLakeError::DataUnavailable(_))),
        "{missing:?}"
    );
    let stream_reader = scan.new_stream();
    let missing = lake_table.import_read_context(&wire).await.unwrap();
    let error = match stream_reader.start(&missing).await {
        Err(e) => e,
        Ok(mut stream) => stream
            .try_next()
            .await
            .err()
            .expect("missing KV snapshot produced output"),
    };
    assert!(matches!(error, FlussLakeError::DataUnavailable(_)));

    // Leave the reader unpolled until a *younger* snapshot has been collected.
    // Only a lease acquired while its task is still queued can protect the original.
    wire.log_ranges[0].kv_snapshot_id = Some(original_snapshot);
    let context = lake_table.import_read_context(&wire).await.unwrap();
    let mut queued = stream_reader.start(&context).await.unwrap();
    let table_id = context.table_id();
    tokio::time::timeout(Duration::from_secs(90), async {
        let mut younger = None;
        for n in 10.. {
            let active = admin.list_kv_snapshots(table_id, None).await.unwrap();
            let ids: Vec<_> = active
                .active_snapshots
                .iter()
                .filter_map(|s| s.snapshot_id)
                .collect();
            if let Some(id) = younger {
                if !ids.contains(&id) {
                    assert!(ids.contains(&original_snapshot));
                    break;
                }
            } else {
                younger = ids
                    .iter()
                    .copied()
                    .find(|id| *id > original_snapshot && *id < i64::MAX);
            }
            writer
                .upsert(&pk_row(n, "after cut"))
                .unwrap()
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("retention never collected a younger snapshot");
    let mut rows = Vec::new();
    loop {
        use fluss_lake::UnionReadEvent::*;
        match queued.try_next().await.unwrap().unwrap() {
            Snapshot { batch, .. } => rows.push(batch),
            SnapshotTaskFinished(_) => {}
            SnapshotFinished(_) => break,
            _ => panic!("live event before bootstrap finished"),
        }
    }
    assert_eq!(frozen_names(&rows), frozen_names(&batches));
    admin.drop_table(&path, false).await.unwrap();
}

#[tokio::test]
async fn stream_append_reads_writes_made_during_bootstrap() {
    use arrow::array::AsArray;
    use fluss_lake::UnionReadEvent::*;

    let conn = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = conn.get_admin().unwrap();
    let path = TablePath::new("fluss", "stream_append_cutover");
    let desc = TableDescriptor::builder()
        .schema(append_schema())
        .partitioned_by(vec!["name"])
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &desc).await;
    for name in ["east", "west"] {
        let spec =
            fluss::metadata::PartitionSpec::new(std::collections::HashMap::from([("name", name)]));
        admin.create_partition(&path, &spec, false).await.unwrap();
    }
    let table = conn.get_table(&path).await.unwrap();
    let writer = table.new_append().unwrap().create_writer().unwrap();
    writer
        .append_arrow_batch(append_batch(vec![1], vec!["east"]))
        .unwrap();
    writer.flush().await.unwrap();
    let source = FlussLakeTable::new(conn.clone(), &path);
    let context = source.capture_read_context().await.unwrap();
    let narrow = source
        .new_scan()
        .with_filter(col("name").eq("west"))
        .new_stream();
    let mut narrow = narrow.start(&context).await.unwrap();
    let Some(SnapshotFinished(cp)) = narrow.try_next().await.unwrap() else {
        panic!("empty west partition")
    };
    assert_eq!(cp.next_offsets.len(), 1);
    drop(narrow);
    let reader = source
        .new_scan()
        .with_projection_by_names(vec!["id".into()])
        .with_filter(col("name").is_in(["east", "west"]))
        .with_filter(col("id").gt(0_i32))
        .new_stream();
    let mut events = reader.start(&context).await.unwrap();
    writer
        .append_arrow_batch(append_batch(vec![2, 3], vec!["east", "west"]))
        .unwrap();
    writer.flush().await.unwrap();
    let mut baseline = vec![];
    let checkpoint = loop {
        match events.try_next().await.unwrap().unwrap() {
            Snapshot { batch, .. } => baseline.extend(sorted_ids(&[batch])),
            SnapshotTaskFinished(_) => {}
            SnapshotFinished(cp) => break cp,
            _ => panic!("change before initial import"),
        }
    };
    assert_eq!(baseline, [1]);
    let mut checkpoint = serde_json::from_slice::<fluss_lake::UnionReadCheckpoint>(
        &serde_json::to_vec(&checkpoint).unwrap(),
    )
    .unwrap();
    assert_eq!(checkpoint.next_offsets.len(), 2);

    tokio::time::timeout(Duration::from_secs(15), async {
        let mut ids = vec![];
        while ids.len() < 2 {
            let Changes {
                batches,
                next_offsets,
            } = events.try_next().await.unwrap().unwrap()
            else {
                panic!()
            };
            checkpoint.next_offsets.extend(next_offsets);
            for b in batches {
                assert!(b.change_types.is_none());
                ids.extend(sorted_ids(&[b.batch]));
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, [2, 3]);
    })
    .await
    .unwrap();
    // A poll with no matching rows must still advance past the filtered write.
    writer
        .append_arrow_batch(append_batch(vec![-1], vec!["east"]))
        .unwrap();
    writer.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let Changes {
                batches,
                next_offsets,
            } = events.try_next().await.unwrap().unwrap()
            else {
                panic!()
            };
            assert!(batches.is_empty());
            let reached = next_offsets.values().any(|o| *o == 3);
            checkpoint.next_offsets.extend(next_offsets);
            if reached {
                break;
            }
        }
    })
    .await
    .unwrap();
    let east =
        fluss::metadata::PartitionSpec::new(std::collections::HashMap::from([("name", "east")]));
    admin.drop_partition(&path, &east, false).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(15), events.try_next())
        .await
        .unwrap();
    let Some(PartitionsDropped(dropped)) = result.unwrap() else {
        panic!("expected a partition drop")
    };
    assert_eq!(dropped.len(), 1);
    for (b, o) in dropped {
        assert_eq!(o, 3);
        assert_eq!(checkpoint.next_offsets.remove(&b), Some(o));
    }
    writer
        .append_arrow_batch(append_batch(vec![4], vec!["west"]))
        .unwrap();
    writer.flush().await.unwrap();
    for mut stream in [events, reader.resume(&context, checkpoint).await.unwrap()] {
        let Some(Changes { batches, .. }) =
            tokio::time::timeout(Duration::from_secs(15), stream.try_next())
                .await
                .unwrap()
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(
            batches[0]
                .batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int32Type>()
                .value(0),
            4
        );
    }
}

#[tokio::test]
async fn stream_pk_lake_handoff_and_checkpoint_resume() {
    use arrow::array::AsArray;
    use fluss::record::ChangeType;
    use fluss_lake::UnionReadEvent::*;

    let conn = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = conn.get_admin().unwrap();
    let path = TablePath::new("fluss", "stream_pk_cutover");
    let desc = TableDescriptor::builder()
        .schema(pk_schema())
        .property("table.datalake.enabled", "true")
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &desc).await;
    let table = conn.get_table(&path).await.unwrap();
    let writer = table.new_upsert().unwrap().create_writer().unwrap();
    writer
        .upsert(&pk_row(1, "baseline"))
        .unwrap()
        .await
        .unwrap();
    writer.upsert(&pk_row(2, "tail")).unwrap().await.unwrap();
    let ctx = lake_context(table.get_table_info(), 1, 2);
    let bucket = ctx.log_ranges()[0].table_bucket().clone();
    let source = FlussLakeTable::new(conn.clone(), &path);
    let scan = || {
        source
            .new_scan()
            .with_lake_source(Arc::new(Baseline(append_batch(vec![1], vec!["baseline"]))))
    };
    let limited = scan()
        .new_stream()
        .with_memory_budget(Arc::new(fluss::client::LimitedReadMemoryBudget::new(0)));
    let mut failed = limited.start(&ctx).await.unwrap();
    assert!(matches!(
        failed.try_next().await,
        Err(FlussLakeError::MemoryLimitExceeded(_))
    ));
    assert!(failed.try_next().await.unwrap().is_none());
    let source = scan().new_stream();
    let mut events = source.start(&ctx).await.unwrap();
    writer.upsert(&pk_row(1, "updated")).unwrap().await.unwrap();
    writer.delete(&pk_row(2, "tail")).unwrap().await.unwrap();
    // The target lost its uncommitted staging area. Even with newer log records,
    // bootstrapping again from the same context must emit the original view.
    assert!(matches!(
        events.try_next().await.unwrap(),
        Some(Snapshot { .. })
    ));
    drop(events);
    let mut events = source.start(&ctx).await.unwrap();
    let mut ids = vec![];
    let mut checkpoint = loop {
        match events.try_next().await.unwrap().unwrap() {
            Snapshot { batch, .. } => ids.extend(sorted_ids(&[batch])),
            SnapshotTaskFinished(_) => continue,
            SnapshotFinished(cp) => break cp,
            _ => panic!("change before initial import"),
        }
    };
    ids.sort();
    assert_eq!(ids, [1, 2]);
    assert_eq!(checkpoint.next_offsets[&bucket], 2);
    let mut before_stop = checkpoint.clone();
    before_stop.next_offsets.insert(bucket.clone(), 1);
    assert!(matches!(
        source.resume(&ctx, before_stop).await,
        Err(FlussLakeError::InvalidReadContext(_))
    ));
    // A missing-key delete advances the log without emitting a CDC row.
    writer.delete(&pk_row(99, "")).unwrap().await.unwrap();
    let stop = admin
        .list_offsets(&path, &[0], OffsetSpec::Latest)
        .await
        .unwrap()[&0];
    let mut changes = Vec::new();

    tokio::time::timeout(Duration::from_secs(15), async {
        while checkpoint.next_offsets[&bucket] < stop {
            let Changes {
                batches,
                next_offsets,
            } = events.try_next().await.unwrap().unwrap()
            else {
                panic!()
            };
            for b in batches {
                for (i, k) in b.change_types.unwrap().into_iter().enumerate() {
                    changes.push((
                        k,
                        b.batch
                            .column(0)
                            .as_primitive::<arrow::datatypes::Int32Type>()
                            .value(i),
                        b.batch.column(1).as_string::<i32>().value(i).to_owned(),
                    ));
                }
            }
            checkpoint.next_offsets.extend(next_offsets);
        }
    })
    .await
    .unwrap();
    assert_eq!(checkpoint.next_offsets[&bucket], stop);
    assert_eq!(
        changes,
        [
            (ChangeType::UpdateBefore, 1, "baseline".into()),
            (ChangeType::UpdateAfter, 1, "updated".into()),
            (ChangeType::Delete, 2, "tail".into())
        ]
    );
    drop(events);
    writer
        .upsert(&pk_row(3, "after restart"))
        .unwrap()
        .await
        .unwrap();
    for changed_view in [
        scan().with_projection(vec![0]),
        scan().with_filter(fluss::predicate::col("id").gt(1_i32)),
    ] {
        assert!(matches!(
            changed_view
                .new_stream()
                .resume(&ctx, checkpoint.clone())
                .await,
            Err(FlussLakeError::InvalidReadContext(_))
        ));
    }
    let mut resumed = source.resume(&ctx, checkpoint.clone()).await.unwrap();
    let Some(Changes {
        batches,
        next_offsets,
    }) = tokio::time::timeout(Duration::from_secs(15), resumed.try_next())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(next_offsets[&bucket], checkpoint.next_offsets[&bucket] + 1);
    assert_eq!(
        batches[0].change_types.as_deref(),
        Some(&[ChangeType::Insert][..])
    );
    assert_eq!(
        sorted_ids(&[batches.into_iter().next().unwrap().batch]),
        [3]
    );
}

#[tokio::test]
async fn stream_filtered_pk_changes_after_restart() {
    use arrow::array::AsArray;
    use fluss::record::ChangeType::*;
    use fluss_lake::UnionReadEvent::*;

    let conn = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = conn.get_admin().unwrap();
    for image in ["FULL", "WAL"] {
        let path = TablePath::new("fluss", format!("stream_filtered_pk_{image}"));
        let desc = TableDescriptor::builder()
            .schema(pk_schema())
            .distributed_by(Some(1), vec!["id".into()])
            .property("table.changelog.image", image)
            .build()
            .unwrap();
        support::create_table(&admin, &path, &desc).await;
        let table = conn.get_table(&path).await.unwrap();
        let writer = table.new_upsert().unwrap().create_writer().unwrap();
        writer.upsert(&pk_row(1, "yes")).unwrap().await.unwrap();
        writer.upsert(&pk_row(2, "no")).unwrap().await.unwrap();
        let info = table.get_table_info();
        let bucket = TableBucket::new(info.table_id, 0);
        let stop = admin
            .list_offsets(&path, &[0], OffsetSpec::Latest)
            .await
            .unwrap()[&0];
        let ctx = FlussLakeReadContext::from_boundary(
            info,
            None,
            vec![FlussLakeLogRange::new(
                bucket.clone(),
                FlussLakeLogPartition::Ordinary(FlussLakePartitionIdentity::Unpartitioned),
                1,
                None,
                stop,
                0,
            )],
        )
        .unwrap();
        let source = FlussLakeTable::new(conn.clone(), &path)
            .new_scan()
            .with_projection(vec![1])
            .with_filter(col("name").eq("yes"))
            .new_stream();
        if image == "WAL" {
            assert!(matches!(
                source.start(&ctx).await,
                Err(FlussLakeError::PlanningFailed(_))
            ));
            continue;
        }
        let mut stream = source.start(&ctx).await.unwrap();
        let mut snapshot = vec![];
        let checkpoint = loop {
            match stream.try_next().await.unwrap().unwrap() {
                Snapshot { batch: b, .. } => {
                    assert_eq!(b.num_columns(), 1);
                    snapshot.extend(
                        b.column(0)
                            .as_string::<i32>()
                            .iter()
                            .map(|v| v.unwrap().to_owned()),
                    );
                }
                SnapshotTaskFinished(_) => continue,
                SnapshotFinished(offsets) => break offsets,
                _ => panic!("unexpected live rows"),
            }
        };
        assert_eq!(snapshot, ["yes"]);
        drop(stream);
        for (id, name) in [(1, "no"), (2, "no-again"), (2, "yes")] {
            writer.upsert(&pk_row(id, name)).unwrap().await.unwrap();
        }
        writer.delete(&pk_row(2, "yes")).unwrap().await.unwrap();
        let end = admin
            .list_offsets(&path, &[0], OffsetSpec::Latest)
            .await
            .unwrap()[&0];
        let mut stream = source.resume(&ctx, checkpoint).await.unwrap();
        let mut actual = vec![];
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let Changes {
                    batches,
                    next_offsets,
                } = stream.try_next().await.unwrap().unwrap()
                else {
                    panic!()
                };
                for b in batches {
                    assert_eq!(b.batch.num_columns(), 1);
                    let kinds = b.change_types.unwrap();
                    assert_eq!(kinds.len(), b.batch.num_rows());
                    assert!(
                        b.batch
                            .column(0)
                            .as_string::<i32>()
                            .iter()
                            .all(|v| v == Some("yes"))
                    );
                    actual.extend(kinds);
                }
                if next_offsets.get(&bucket) == Some(&end) {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(actual, [UpdateBefore, UpdateAfter, Delete]);
    }
}

fn region_partition(name: &str) -> fluss::metadata::PartitionSpec {
    fluss::metadata::PartitionSpec::new(std::collections::HashMap::from([("name", name)]))
}

async fn next_stream_event(stream: &mut fluss_lake::UnionReadStream) -> fluss_lake::UnionReadEvent {
    tokio::time::timeout(Duration::from_secs(15), stream.try_next())
        .await
        .expect("stream made no progress")
        .unwrap()
        .expect("stream ended")
}

#[tokio::test]
async fn discovery_follows_new_append_partitions_and_restores_by_id() {
    use fluss_lake::UnionReadEvent::*;
    let conn = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = conn.get_admin().unwrap();
    let path = TablePath::new("fluss", "stream_discover_append");
    let desc = TableDescriptor::builder()
        .schema(append_schema())
        .partitioned_by(vec!["name"])
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &desc).await;
    let source = FlussLakeTable::new(conn.clone(), &path);
    let ctx = source
        .capture_read_context_with_partition_scope(&col("name").is_in(["east", "west", "north"]))
        .await
        .unwrap();
    let scan = source.new_scan().with_projection(vec![0]);
    let reader = scan
        .new_stream()
        .with_partition_discovery(Duration::from_millis(50));
    let mut events = reader.start(&ctx).await.unwrap();
    let SnapshotFinished(mut cp) = next_stream_event(&mut events).await else {
        panic!()
    };
    let table = conn.get_table(&path).await.unwrap();
    let writer = table.new_append().unwrap().create_writer().unwrap();
    for name in ["east", "outside"] {
        admin
            .create_partition(&path, &region_partition(name), false)
            .await
            .unwrap();
    }
    writer
        .append_arrow_batch(append_batch(vec![1, 99], vec!["east", "outside"]))
        .unwrap();
    writer.flush().await.unwrap();
    let mut fixed = scan.new_stream().start(&ctx).await.unwrap();
    assert!(matches!(
        next_stream_event(&mut fixed).await,
        SnapshotFinished(_)
    ));
    assert!(fixed.try_next().await.unwrap().is_none());
    let BucketReady {
        bucket: east,
        next_offset: 0,
    } = next_stream_event(&mut events).await
    else {
        panic!("new partition did not start at earliest")
    };
    let Changes {
        batches,
        next_offsets,
    } = next_stream_event(&mut events).await
    else {
        panic!()
    };
    assert_eq!(
        sorted_ids(&batches.into_iter().map(|b| b.batch).collect::<Vec<_>>()),
        [1]
    );
    cp.next_offsets.extend(next_offsets);
    assert_eq!(cp.next_offsets[&east], 1);
    drop(events);
    let bucket_for = async |name: &str| {
        let partitions = admin
            .list_partition_infos_with_spec(&path, Some(&region_partition(name)))
            .await
            .unwrap();
        let [partition] = partitions.as_slice() else {
            panic!("expected partition {name}")
        };
        TableBucket::new_with_partition(ctx.table_id(), Some(partition.get_partition_id()), 0)
    };
    let mut outside = cp.clone();
    outside.next_offsets.insert(bucket_for("outside").await, 0);
    assert!(matches!(
        reader.resume(&ctx, outside).await,
        Err(FlussLakeError::InvalidReadContext(_))
    ));
    assert!(scan.new_stream().resume(&ctx, cp.clone()).await.is_err());
    let mut resumed = scan
        .new_stream()
        .with_partition_discovery(Duration::from_millis(80))
        .resume(&ctx, cp.clone())
        .await
        .unwrap();
    // Create north only after west is admitted so we observe two discovery rounds.
    for name in ["west", "north"] {
        admin
            .create_partition(&path, &region_partition(name), false)
            .await
            .unwrap();
        let BucketReady {
            bucket,
            next_offset: 0,
        } = next_stream_event(&mut resumed).await
        else {
            panic!("expected new partition {name}")
        };
        assert_eq!(bucket, bucket_for(name).await);
        cp.next_offsets.insert(bucket, 0);
    }
    writer
        .append_arrow_batch(append_batch(vec![2, 3], vec!["east", "west"]))
        .unwrap();
    writer.flush().await.unwrap();
    let mut ids = Vec::new();
    while ids.len() < 2 {
        let Changes {
            batches,
            next_offsets,
        } = next_stream_event(&mut resumed).await
        else {
            panic!("restored bucket admitted twice")
        };
        ids.extend(sorted_ids(
            &batches.into_iter().map(|b| b.batch).collect::<Vec<_>>(),
        ));
        cp.next_offsets.extend(next_offsets);
    }
    ids.sort_unstable();
    assert_eq!(ids, [2, 3]);
    drop(resumed);
    admin
        .drop_partition(&path, &region_partition("east"), false)
        .await
        .unwrap();
    admin
        .create_partition(&path, &region_partition("east"), false)
        .await
        .unwrap();
    let mut resumed = reader.resume(&ctx, cp).await.unwrap();
    let PartitionsDropped(drops) = next_stream_event(&mut resumed).await else {
        panic!()
    };
    assert_eq!(drops.get(&east), Some(&2));
    let BucketReady {
        bucket: new,
        next_offset: 0,
    } = next_stream_event(&mut resumed).await
    else {
        panic!()
    };
    assert_ne!(new.partition_id(), east.partition_id());
    admin.drop_table(&path, false).await.unwrap();
}

#[tokio::test]
async fn discovery_bootstraps_truncated_pk_partition_before_committing_its_cursor() {
    use fluss_lake::UnionReadEvent::*;
    let conn = Arc::new(support::get_shared_cluster().get_fluss_connection().await);
    let admin = conn.get_admin().unwrap();
    let path = TablePath::new("fluss", "stream_discover_pk");
    let schema = Schema::builder()
        .column("id", DataTypes::int())
        .column("name", DataTypes::string())
        .primary_key(vec!["id", "name"])
        .unwrap()
        .build()
        .unwrap();
    let desc = TableDescriptor::builder()
        .schema(schema)
        .partitioned_by(vec!["name"])
        .distributed_by(Some(1), vec!["id".into()])
        .property("table.log.ttl", "2s")
        .build()
        .unwrap();
    support::create_table(&admin, &path, &desc).await;
    let source = FlussLakeTable::new(conn.clone(), &path);
    let ctx = source.capture_read_context().await.unwrap();
    let reader = source
        .new_scan()
        .with_max_batch_size(1)
        .with_projection(vec![0])
        .new_stream()
        .with_partition_discovery(Duration::from_millis(100));
    let mut events = reader.start(&ctx).await.unwrap();
    let SnapshotFinished(mut cp) = next_stream_event(&mut events).await else {
        panic!()
    };
    admin
        .create_partition(&path, &region_partition("first"), false)
        .await
        .unwrap();
    let BucketReady {
        bucket: first,
        next_offset: 0,
    } = next_stream_event(&mut events).await
    else {
        panic!("new empty PK bucket must start at zero");
    };
    let table = conn.get_table(&path).await.unwrap();
    let writer = table.new_upsert().unwrap().create_writer().unwrap();
    writer.upsert(&pk_row(9, "first")).unwrap().await.unwrap();
    let Changes {
        batches,
        next_offsets,
    } = next_stream_event(&mut events).await
    else {
        panic!()
    };
    assert_eq!(
        sorted_ids(&[batches.into_iter().next().unwrap().batch]),
        [9]
    );
    assert_eq!(next_offsets[&first], 1);
    cp.next_offsets.extend(next_offsets);
    admin
        .create_partition(&path, &region_partition("east"), false)
        .await
        .unwrap();
    for id in [1, 2] {
        writer.upsert(&pk_row(id, "east")).unwrap().await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        while admin
            .list_partition_offsets(&path, "east", &[0], OffsetSpec::Earliest)
            .await
            .unwrap()[&0]
            != 2
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("test requires a truncated log");
    if cfg!(feature = "kv-snapshot") {
        assert!(matches!(
            next_stream_event(&mut events).await,
            BucketSnapshot { .. }
        ));
        drop(events);
        let mut resumed = reader.resume(&ctx, cp.clone()).await.unwrap();
        let mut ids = Vec::new();
        let (bucket, seam) = loop {
            match next_stream_event(&mut resumed).await {
                BucketSnapshot { batch, .. } => ids.extend(sorted_ids(&[batch])),
                BucketReady {
                    bucket,
                    next_offset,
                } => break (bucket, next_offset),
                _ => panic!("live data before baseline committed"),
            }
        };
        ids.sort_unstable();
        assert_eq!(ids, [1, 2]);
        assert_eq!(seam, 2);
        let mut cp = cp;
        cp.next_offsets.insert(bucket.clone(), seam);
        drop(resumed);
        let mut resumed = reader.resume(&ctx, cp).await.unwrap();
        writer.delete(&pk_row(2, "east")).unwrap().await.unwrap();
        let Changes {
            batches,
            next_offsets,
        } = next_stream_event(&mut resumed).await
        else {
            panic!()
        };
        assert_eq!(next_offsets[&bucket], 3);
        assert_eq!(
            batches[0].change_types.as_deref(),
            Some([fluss::record::ChangeType::Delete].as_slice())
        );
        assert_eq!(
            sorted_ids(&[batches.into_iter().next().unwrap().batch]),
            [2]
        );
    } else {
        let result = tokio::time::timeout(Duration::from_secs(15), events.try_next())
            .await
            .unwrap();
        assert!(matches!(result, Err(FlussLakeError::DataUnavailable(_))));
        assert!(events.try_next().await.unwrap().is_none());
    }
    admin.drop_table(&path, false).await.unwrap();
}
