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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use crate::{
    FlussLakeLogPartition, FlussLakeLogRange, LakePlannerContext, LakeReadSemantics,
    LakeReaderContext, LakeSource, LakeSplit,
};
use arrow::array::{
    Array, AsArray, BinaryArray, FixedSizeBinaryArray, Int8Array, Int16Array, Int32Array,
    StringArray, StructArray, Time32MillisecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray,
};
use arrow::datatypes::Int32Type;
use arrow::record_batch::RecordBatch;
use arrow_array_58 as v58;
use fluss::metadata::{DataTypes, Schema, TableBucket};
use fluss::predicate::{Predicate as FlussPredicate, col};
use iceberg::TableCreation;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, ListType, NestedField, PartitionKey, Struct,
    StructType, UnboundPartitionSpec,
};
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use std::sync::atomic::{AtomicUsize, Ordering};

const DATABASE: &str = "fluss";

/// Iceberg tables in a local directory, written as Fluss tiering lays them out.
struct Warehouse {
    _dir: tempfile::TempDir,
    catalog: Arc<dyn Catalog>,
}

impl Warehouse {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    dir.path().to_str().unwrap().to_string(),
                )]),
            )
            .await
            .unwrap();
        let catalog: Arc<dyn Catalog> = Arc::new(catalog);
        catalog
            .create_namespace(&NamespaceIdent::new(DATABASE.into()), HashMap::new())
            .await
            .unwrap();
        Self { _dir: dir, catalog }
    }

    /// Creates a table with optional columns, partitioned by `(source column, transform)`.
    async fn create(
        &self,
        name: &str,
        columns: &[(&str, Type)],
        partitioning: &[(&str, Transform)],
    ) -> Table {
        let fields = (1..)
            .zip(columns)
            .map(|(id, (name, ty))| NestedField::optional(id, *name, ty.clone()).into());
        let schema = iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .unwrap();
        let mut spec = UnboundPartitionSpec::builder();
        for (column, transform) in partitioning {
            spec = spec
                .add_partition_field(
                    schema.field_id_by_name(column).unwrap(),
                    format!("{column}_partition"),
                    *transform,
                )
                .unwrap();
        }
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(schema)
            .partition_spec(spec.build())
            .build();
        self.catalog
            .create_table(&NamespaceIdent::new(DATABASE.into()), creation)
            .await
            .unwrap()
    }

    async fn load(&self, name: &str) -> Table {
        self.catalog
            .load_table(&TableIdent::from_strs([DATABASE, name]).unwrap())
            .await
            .unwrap()
    }

    /// Commits one data file per batch and returns the new snapshot id.
    async fn append(&self, name: &str, files: Vec<(Vec<IcebergLiteral>, Columns)>) -> i64 {
        let table = self.load(name).await;
        let mut data_files = Vec::new();
        for (partition, columns) in files {
            data_files.push(write_file(&table, partition, columns).await);
        }
        self.commit(name, data_files).await
    }

    async fn add_column(&self, name: &str, column: &str, ty: Type) {
        let table = self.load(name).await;
        let transaction = Transaction::new(&table);
        transaction
            .update_schema()
            .add_column(AddColumn::optional(column, ty))
            .apply(transaction)
            .unwrap()
            .commit(self.catalog.as_ref())
            .await
            .unwrap();
    }

    async fn commit(&self, name: &str, data_files: Vec<DataFile>) -> i64 {
        let table = self.load(name).await;
        let transaction = Transaction::new(&table);
        let table = transaction
            .fast_append()
            .add_data_files(data_files)
            .set_snapshot_properties(HashMap::from([(
                "commit-user".to_string(),
                "fluss-tiering".to_string(),
            )]))
            .apply(transaction)
            .unwrap()
            .commit(self.catalog.as_ref())
            .await
            .unwrap();
        table.metadata().current_snapshot_id().unwrap()
    }

    fn source(&self) -> IcebergLakeSource {
        let info = info("any", Schema::builder().column("id", DataTypes::int()), &[]);
        let source = IcebergLakeSource::new(&info, &HashMap::new()).unwrap();
        source.catalog.set(self.catalog.clone()).ok().unwrap();
        source
    }
}

type Columns = Vec<v58::ArrayRef>;

async fn write_file(table: &Table, partition: Vec<IcebergLiteral>, columns: Columns) -> DataFile {
    static FILES: AtomicUsize = AtomicUsize::new(0);
    let metadata = table.metadata();
    let schema = metadata.current_schema();
    let partition = PartitionKey::new(
        metadata.default_partition_spec().as_ref().clone(),
        schema.clone(),
        Struct::from_iter(partition.into_iter().map(Some)),
    );
    let batch =
        v58::RecordBatch::try_new(Arc::new(schema_to_arrow_schema(schema).unwrap()), columns)
            .unwrap();
    let name = format!("file-{}", FILES.fetch_add(1, Ordering::Relaxed));
    let mut writer =
        DataFileWriterBuilder::new(RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(Default::default(), schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(metadata).unwrap(),
            DefaultFileNameGenerator::new(name, None, DataFileFormat::Parquet),
        ))
        .build(Some(partition))
        .await
        .unwrap();
    writer.write(batch).await.unwrap();
    writer.close().await.unwrap().remove(0)
}

fn ints(values: impl IntoIterator<Item = i32>) -> v58::ArrayRef {
    Arc::new(v58::Int32Array::from_iter_values(values))
}

fn strings(values: &[&str]) -> v58::ArrayRef {
    Arc::new(v58::StringArray::from(values.to_vec()))
}

fn int() -> Type {
    Type::Primitive(PrimitiveType::Int)
}

fn string() -> Type {
    Type::Primitive(PrimitiveType::String)
}

fn info(name: &str, schema: fluss::metadata::SchemaBuilder, partition_keys: &[&str]) -> TableInfo {
    let schema = schema.build().unwrap();
    let bucket_keys = vec![schema.columns()[0].name().to_string()];
    TableInfo::new(
        TablePath::new(DATABASE, name),
        7,
        1,
        schema,
        bucket_keys,
        partition_keys
            .iter()
            .map(|key| key.to_string())
            .collect::<Vec<_>>()
            .into(),
        2,
        HashMap::from([
            ("table.datalake.format".into(), "iceberg".into()),
            ("table.datalake.iceberg.type".into(), "rest".into()),
            ("table.datalake.iceberg.uri".into(), "http://catalog".into()),
        ]),
        HashMap::new(),
        None,
        0,
        0,
    )
}

fn planner<'a>(
    info: &'a TableInfo,
    snapshot_id: i64,
    filter: &'a BoundPredicate,
) -> LakePlannerContext<'a> {
    LakePlannerContext {
        table_info: info,
        snapshot_id,
        semantics: LakeReadSemantics::Append,
        reconcile_primary_key: false,
        partition_scope: None,
        selected_bucket: None,
        filter,
    }
}

fn bind(info: &TableInfo, predicate: &FlussPredicate) -> BoundPredicate {
    BoundPredicate::bind(Some(predicate), info.row_type()).unwrap()
}

async fn plan(
    source: &IcebergLakeSource,
    info: &TableInfo,
    snapshot_id: i64,
    predicate: &FlussPredicate,
) -> Vec<LakeSplit> {
    source
        .plan(planner(info, snapshot_id, &bind(info, predicate)))
        .await
        .unwrap()
}

async fn read(
    source: &IcebergLakeSource,
    info: &TableInfo,
    split: &LakeSplit,
    projection: &[usize],
    filter: &BoundPredicate,
) -> Result<RecordBatch> {
    let schema = fluss::record::to_arrow_schema(info.row_type())
        .unwrap()
        .project(projection)
        .map(Arc::new)
        .unwrap();
    let batches: Vec<_> = source
        .read(LakeReaderContext {
            table_info: info,
            snapshot_id: split.snapshot_id,
            semantics: LakeReadSemantics::Append,
            reconcile_primary_key: false,
            splits: std::slice::from_ref(split),
            projection,
            schema: schema.clone(),
            filter,
        })
        .await?
        .try_collect()
        .await?;
    Ok(arrow::compute::concat_batches(&schema, &batches).unwrap())
}

/// Reads the first (integer) column of every split.
async fn ids(source: &IcebergLakeSource, info: &TableInfo, splits: &[LakeSplit]) -> Vec<i32> {
    let mut ids = Vec::new();
    for split in splits {
        let batch = read(source, info, split, &[0], &BoundPredicate::AlwaysTrue)
            .await
            .unwrap();
        ids.extend(batch.column(0).as_primitive::<Int32Type>().values());
    }
    ids.sort_unstable();
    ids
}

async fn plan_error(
    source: &IcebergLakeSource,
    info: &TableInfo,
    snapshot_id: i64,
) -> FlussLakeError {
    source
        .plan(planner(info, snapshot_id, &BoundPredicate::AlwaysTrue))
        .await
        .unwrap_err()
}

fn edit_payload(split: &LakeSplit, edit: impl FnOnce(&mut IcebergFile)) -> LakeSplit {
    let mut file = serde_json::from_slice(&split.payload).unwrap();
    edit(&mut file);
    LakeSplit {
        payload: serde_json::to_vec(&file).unwrap(),
        ..split.clone()
    }
}

#[tokio::test]
async fn later_commits_and_schema_changes_do_not_move_a_pinned_snapshot() {
    let warehouse = Warehouse::new().await;
    warehouse.create("orders", &[("id", int())], &[]).await;
    let pinned = warehouse
        .append("orders", vec![(vec![], vec![ints([1, 2])])])
        .await;
    let info_at_capture = info(
        "orders",
        Schema::builder().column("id", DataTypes::int()),
        &[],
    );
    let splits = plan(
        &warehouse.source(),
        &info_at_capture,
        pinned,
        &col("id").is_not_null(),
    )
    .await;

    // Tiering commits more rows and a new column while the query is running.
    warehouse.add_column("orders", "note", string()).await;
    let latest = warehouse
        .append("orders", vec![(vec![], vec![ints([3]), strings(&["new"])])])
        .await;

    // A worker opens the table only now, and a second plan runs after the commits.
    let worker = warehouse.source();
    assert_eq!(ids(&worker, &info_at_capture, &splits).await, [1, 2]);
    assert_eq!(
        plan(&worker, &info_at_capture, pinned, &col("id").is_not_null()).await,
        splits
    );

    let evolved = info(
        "orders",
        Schema::builder()
            .column("id", DataTypes::int())
            .column("note", DataTypes::string()),
        &[],
    );
    let splits = plan(&worker, &evolved, latest, &col("id").is_not_null()).await;
    assert_eq!(ids(&worker, &evolved, &splits).await, [1, 2, 3]);
    // The captured schema does not know the column that the latest snapshot has.
    assert!(matches!(
        plan_error(&worker, &info_at_capture, latest).await,
        FlussLakeError::SchemaIncompatible(_)
    ));
}

#[tokio::test]
async fn missing_snapshots_tables_and_files_are_unavailable() {
    let warehouse = Warehouse::new().await;
    warehouse.create("orders", &[("id", int())], &[]).await;
    let snapshot = warehouse
        .append("orders", vec![(vec![], vec![ints([1])])])
        .await;
    let orders = || {
        info(
            "orders",
            Schema::builder().column("id", DataTypes::int()),
            &[],
        )
    };
    let missing = || {
        info(
            "missing",
            Schema::builder().column("id", DataTypes::int()),
            &[],
        )
    };
    // Snapshots of old writers do not say which schema they have.
    let mut metadata = serde_json::to_value(warehouse.load("orders").await.metadata()).unwrap();
    let snapshots = metadata["snapshots"][0].as_object_mut().unwrap();
    snapshots.remove("schema-id").unwrap();
    let location = warehouse._dir.path().join("old.metadata.json");
    std::fs::write(&location, metadata.to_string()).unwrap();
    let old = TableIdent::from_strs([DATABASE, "old"]).unwrap();
    warehouse
        .catalog
        .register_table(&old, location.to_str().unwrap().into())
        .await
        .unwrap();
    let old = info("old", Schema::builder().column("id", DataTypes::int()), &[]);
    let source = warehouse.source();
    assert!(matches!(
        plan_error(&source, &old, snapshot).await,
        FlussLakeError::NotLakeReadable(_)
    ));
    for (info, snapshot_id) in [(orders(), snapshot ^ 1), (missing(), snapshot)] {
        assert!(matches!(
            plan_error(&source, &info, snapshot_id).await,
            FlussLakeError::DataUnavailable(_)
        ));
    }

    let split = plan(&source, &orders(), snapshot, &col("id").is_not_null())
        .await
        .remove(0);
    let gone = edit_payload(&split, |file| file.path.push_str(".gone"));
    read(&source, &orders(), &gone, &[0], &BoundPredicate::AlwaysTrue)
        .await
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn files_map_to_fluss_partitions_and_buckets() {
    let warehouse = Warehouse::new().await;
    warehouse
        .create(
            "orders",
            &[("id", int()), ("region", string())],
            &[
                ("region", Transform::Identity),
                ("id", Transform::Bucket(2)),
            ],
        )
        .await;
    let file = |region: &str, bucket: i32, id: i32| {
        (
            vec![IcebergLiteral::string(region), IcebergLiteral::int(bucket)],
            vec![ints([id]), strings(&[region])],
        )
    };
    // Fluss buckets keys with Iceberg's hash, so an equality on the bucket key may prune.
    let bucket_of = |id: i32| {
        let function = iceberg::transform::create_transform_function(&Transform::Bucket(2));
        let buckets = function.unwrap().transform(ints([id])).unwrap();
        buckets
            .as_any()
            .downcast_ref::<v58::Int32Array>()
            .unwrap()
            .value(0)
    };
    let mut files = Vec::new();
    for id in 0..12 {
        files.push(file(if id < 8 { "eu" } else { "us" }, bucket_of(id), id));
    }
    let (first, second) = files.split_at(7);
    warehouse.append("orders", first.to_vec()).await;
    let snapshot = warehouse.append("orders", second.to_vec()).await;
    let info = info(
        "orders",
        Schema::builder()
            .column("id", DataTypes::int())
            .column("region", DataTypes::string()),
        &["region"],
    );
    let source = warehouse.source();

    let splits = plan(&source, &info, snapshot, &col("id").is_not_null()).await;
    assert_eq!(splits.len(), 12);
    // Bootstrap tokens refer to files by their position in the plan.
    let replanned = plan(&source, &info, snapshot, &col("id").is_not_null()).await;
    assert_eq!(replanned, splits);
    let mut buckets = std::collections::HashSet::new();
    for split in &splits {
        // Each file is an independent task that carries its own layout.
        let batch = read(&source, &info, split, &[1, 0], &BoundPredicate::AlwaysTrue)
            .await
            .unwrap();
        let region = batch.column(0).as_string::<i32>().value(0);
        let id = batch.column(1).as_primitive::<Int32Type>().value(0);
        assert_eq!(
            split.partition,
            FlussLakePartitionIdentity::KeyValues(vec![("region".into(), region.into())])
        );
        assert_eq!((split.bucket_id, split.bucket_count), (bucket_of(id), 2));
        assert_eq!(split.estimated_rows, Some(1));
        assert!(split.estimated_size.unwrap() > 0);
        buckets.insert(split.bucket_id);
    }
    assert_eq!(buckets.len(), 2);

    // Partition, bucket and column-bound pruning happen in the manifests.
    let pruned = [
        (col("region").eq("us"), 4),
        (col("id").eq(3_i32), 1),
        (col("id").lt(3_i32), 3),
        (col("region").eq("us").and(col("id").gt(9_i32)), 2),
        (col("region").eq("us").or(col("id").eq(0_i32)), 5),
        (col("region").eq("asia"), 0),
    ];
    for (predicate, expected) in pruned {
        let splits = plan(&source, &info, snapshot, &predicate).await;
        assert_eq!(splits.len(), expected, "{predicate:?}");
    }

    let scope = col("region").eq("eu");
    let range = |bucket_count| {
        FlussLakeLogRange::new(
            TableBucket::new_with_partition(info.table_id, Some(1), 1),
            FlussLakeLogPartition::Ordinary(FlussLakePartitionIdentity::KeyValues(vec![(
                "region".into(),
                "eu".into(),
            )])),
            bucket_count,
            Some(0),
            0,
            0,
        )
    };
    let everything = BoundPredicate::AlwaysTrue;
    let scoped = source
        .plan(LakePlannerContext {
            partition_scope: Some(&scope),
            ..planner(&info, snapshot, &everything)
        })
        .await
        .unwrap();
    assert_eq!(
        ids(&source, &info, &scoped).await,
        (0..8).collect::<Vec<_>>()
    );
    let bucket: Vec<_> = scoped
        .iter()
        .filter(|split| split.bucket_id == 1)
        .cloned()
        .collect();
    // Files of another layout are not skipped, so that the planner can reject them.
    for (bucket_count, expected) in [(2, bucket), (4, scoped)] {
        let selected = source
            .plan(LakePlannerContext {
                selected_bucket: Some(&range(bucket_count)),
                ..planner(&info, snapshot, &everything)
            })
            .await
            .unwrap();
        assert_eq!(selected, expected);
    }
}

#[tokio::test]
async fn filters_keep_rows_whose_partition_column_is_only_in_metadata() {
    let warehouse = Warehouse::new().await;
    warehouse
        .create(
            "orders",
            &[("id", int()), ("region", string())],
            &[("region", Transform::Identity)],
        )
        .await;
    // Files imported from a Hive layout do not repeat the partition column.
    let imported = warehouse.create("imported", &[("id", int())], &[]).await;
    let written = write_file(&imported, vec![], vec![ints([7, 8])]).await;
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(written.file_path().to_string())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([Some(IcebergLiteral::string("eu"))]))
        .partition_spec_id(0)
        .record_count(written.record_count())
        .file_size_in_bytes(written.file_size_in_bytes())
        .build()
        .unwrap();
    let snapshot = warehouse.commit("orders", vec![file]).await;
    let info = info(
        "orders",
        Schema::builder()
            .column("id", DataTypes::int())
            .column("region", DataTypes::string()),
        &["region"],
    );
    let source = warehouse.source();
    let predicate = col("region").is_not_null().and(col("id").eq(7_i32));
    let splits = plan(&source, &info, snapshot, &predicate).await;
    assert_eq!(splits.len(), 1);
    for (filter, expected) in [
        (BoundPredicate::AlwaysTrue, vec![(7, "eu"), (8, "eu")]),
        (bind(&info, &predicate), vec![(7, "eu")]),
    ] {
        let batch = read(&source, &info, &splits[0], &[0, 1], &filter)
            .await
            .unwrap();
        let ids = batch.column(0).as_primitive::<Int32Type>().values();
        let regions = batch.column(1).as_string::<i32>().iter().flatten();
        let rows: Vec<_> = ids.iter().copied().zip(regions).collect();
        for row in expected {
            assert!(rows.contains(&row), "{filter:?} lost {row:?}: {rows:?}");
        }
    }
}

#[tokio::test]
async fn an_added_column_is_null_in_older_files() {
    let warehouse = Warehouse::new().await;
    warehouse.create("orders", &[("id", int())], &[]).await;
    warehouse
        .append("orders", vec![(vec![], vec![ints([7])])])
        .await;
    warehouse.add_column("orders", "score", int()).await;
    let snapshot = warehouse
        .append("orders", vec![(vec![], vec![ints([8]), ints([80])])])
        .await;
    let info = info(
        "orders",
        Schema::builder()
            .column("id", DataTypes::int())
            .column("score", DataTypes::int()),
        &[],
    );
    let source = warehouse.source();
    let splits = plan(&source, &info, snapshot, &col("id").is_not_null()).await;
    // `id` has the same type, so the older file must not pass it off as `score`.
    let mut scores = Vec::new();
    for split in &splits {
        let batch = read(&source, &info, split, &[1], &BoundPredicate::AlwaysTrue)
            .await
            .unwrap();
        scores.extend(batch.column(0).as_primitive::<Int32Type>().iter());
    }
    scores.sort_unstable();
    assert_eq!(scores, [None, Some(80)]);
}

#[test]
fn a_shared_source_can_outlive_the_runtime_that_opened_it() {
    let runtime = || tokio::runtime::Runtime::new().unwrap();
    let info = info(
        "orders",
        Schema::builder().column("id", DataTypes::int()),
        &[],
    );
    let first = runtime();
    let (_warehouse, source, snapshot) = first.block_on(async {
        let warehouse = Warehouse::new().await;
        warehouse.create("orders", &[("id", int())], &[]).await;
        let snapshot = warehouse
            .append("orders", vec![(vec![], vec![ints([1, 2])])])
            .await;
        let source = warehouse.source();
        plan(&source, &info, snapshot, &col("id").is_not_null()).await;
        (warehouse, source, snapshot)
    });
    drop(first);
    runtime().block_on(async {
        let splits = plan(&source, &info, snapshot, &col("id").is_not_null()).await;
        assert_eq!(ids(&source, &info, &splits).await, [1, 2]);
    });
}

#[tokio::test]
async fn tables_without_a_bucket_transform_have_no_lake_bucket() {
    let warehouse = Warehouse::new().await;
    // Tables created before clean lake schemas carry three trailing system columns.
    let system = [
        ("__bucket", int()),
        ("__offset", Type::Primitive(PrimitiveType::Long)),
        ("__timestamp", Type::Primitive(PrimitiveType::Timestamptz)),
    ];
    let columns: Vec<_> = [("id", int())].into_iter().chain(system).collect();
    warehouse
        .create("legacy", &columns, &[("__bucket", Transform::Identity)])
        .await;
    let snapshot = warehouse
        .append(
            "legacy",
            vec![(
                vec![IcebergLiteral::int(1)],
                vec![
                    ints([5]),
                    ints([1]),
                    Arc::new(v58::Int64Array::from(vec![0])),
                    Arc::new(v58::TimestampMicrosecondArray::from(vec![0]).with_timezone("+00:00")),
                ],
            )],
        )
        .await;
    // The captured schema already has a column that tiering has not added yet.
    let info = info(
        "legacy",
        Schema::builder()
            .column("id", DataTypes::int())
            .column("note", DataTypes::string()),
        &[],
    );
    let source = warehouse.source();
    let splits = plan(&source, &info, snapshot, &col("id").is_not_null()).await;
    assert_eq!((splits[0].bucket_id, splits[0].bucket_count), (-1, -1));
    assert_eq!(
        splits[0].partition,
        FlussLakePartitionIdentity::Unpartitioned
    );

    let filter = bind(&info, &col("note").is_null());
    let batch = read(&source, &info, &splits[0], &[1, 0], &filter)
        .await
        .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_string::<i32>()
            .iter()
            .collect::<Vec<_>>(),
        [None]
    );
    assert_eq!(batch.column(1).as_primitive::<Int32Type>().values(), &[5]);
    // Only the missing column is requested, so the row count must come from the file.
    let batch = read(&source, &info, &splits[0], &[1], &filter)
        .await
        .unwrap();
    assert_eq!((batch.num_rows(), batch.column(0).null_count()), (1, 1));
}

#[tokio::test]
async fn filters_and_empty_snapshots_can_leave_nothing_to_read() {
    let warehouse = Warehouse::new().await;
    warehouse.create("orders", &[("id", int())], &[]).await;
    let empty = warehouse.append("orders", vec![]).await;
    let snapshot = warehouse
        .append("orders", vec![(vec![], vec![ints(0..5000)])])
        .await;
    let info = info(
        "orders",
        Schema::builder().column("id", DataTypes::int()),
        &[],
    );
    let source = warehouse.source();
    let splits = plan(&source, &info, empty, &col("id").is_not_null()).await;
    assert!(splits.is_empty());

    assert!(
        plan(&source, &info, snapshot, &col("id").gt(5000_i32))
            .await
            .is_empty()
    );
    let splits = plan(&source, &info, snapshot, &col("id").gt(4998_i32)).await;
    assert_eq!(splits.len(), 1);
}

#[tokio::test]
async fn every_type_written_by_tiering_reads_as_its_fluss_type() {
    use v58::builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder};

    let primitive = Type::Primitive;
    let nested = Type::Struct(StructType::new(vec![
        NestedField::optional(20, "x", int()).into(),
        NestedField::optional(21, "y", string()).into(),
    ]));
    let columns = [
        ("i", int()),
        ("tiny", int()),
        ("small", int()),
        ("bytes", primitive(PrimitiveType::Binary)),
        ("fixed", primitive(PrimitiveType::Binary)),
        ("time", primitive(PrimitiveType::Time)),
        ("millis", primitive(PrimitiveType::Timestamp)),
        ("instant", primitive(PrimitiveType::Timestamptz)),
        ("char", string()),
        ("row", nested),
        (
            "list",
            Type::List(ListType::new(
                NestedField::list_element(22, string(), false).into(),
            )),
        ),
    ];
    let warehouse = Warehouse::new().await;
    let table = warehouse.create("types", &columns, &[]).await;
    let arrow = schema_to_arrow_schema(table.metadata().current_schema()).unwrap();
    let arrow_schema_58::DataType::Struct(row_fields) = arrow.field(9).data_type() else {
        unreachable!()
    };
    let arrow_schema_58::DataType::List(element) = arrow.field(10).data_type() else {
        unreachable!()
    };
    let mut rows = StructBuilder::new(
        row_fields.clone(),
        vec![
            Box::new(Int32Builder::new()),
            Box::new(StringBuilder::new()),
        ],
    );
    rows.field_builder::<Int32Builder>(0)
        .unwrap()
        .append_value(1);
    rows.field_builder::<StringBuilder>(1)
        .unwrap()
        .append_null();
    rows.append(true);
    rows.field_builder::<Int32Builder>(0).unwrap().append_null();
    rows.field_builder::<StringBuilder>(1)
        .unwrap()
        .append_null();
    rows.append(false);
    let mut lists = ListBuilder::new(StringBuilder::new()).with_field(element.clone());
    lists.append_value([Some("a"), None]);
    lists.append_null();

    let micros = |value| v58::TimestampMicrosecondArray::from(vec![Some(value), None]);
    let binary = |value: &'static [u8]| -> v58::ArrayRef {
        Arc::new(v58::LargeBinaryArray::from(vec![Some(value), None]))
    };
    let int32 =
        |value| -> v58::ArrayRef { Arc::new(v58::Int32Array::from(vec![Some(value), None])) };
    let snapshot = warehouse
        .append(
            "types",
            vec![(
                vec![],
                vec![
                    int32(i32::MIN),
                    int32(-128),
                    int32(32_767),
                    binary(b"\0\xff"),
                    binary(b"abcd"),
                    Arc::new(v58::Time64MicrosecondArray::from(vec![Some(1_000), None])),
                    Arc::new(micros(-1_000)),
                    Arc::new(micros(-1).with_timezone("+00:00")),
                    Arc::new(v58::StringArray::from(vec![Some("ab "), None])),
                    Arc::new(rows.finish()),
                    Arc::new(lists.finish()),
                ],
            )],
        )
        .await;
    let row = DataTypes::row(vec![
        DataTypes::field("x", DataTypes::int()),
        DataTypes::field("y", DataTypes::string()),
    ]);
    let info = info(
        "types",
        Schema::builder()
            .column("i", DataTypes::int())
            .column("tiny", DataTypes::tinyint())
            .column("small", DataTypes::smallint())
            .column("bytes", DataTypes::bytes())
            .column("fixed", DataTypes::binary(4))
            .column("time", DataTypes::time_with_precision(3))
            .column("millis", DataTypes::timestamp_with_precision(3))
            .column("instant", DataTypes::timestamp_ltz_with_precision(6))
            .column("char", DataTypes::char(3))
            .column("row", row)
            .column("list", DataTypes::array(DataTypes::string())),
        &[],
    );
    let source = warehouse.source();
    for (millis, files) in [([1, 5], 1), ([5, 6], 0)] {
        let times = FlussPredicate::Leaf {
            field: "time".into(),
            function: LeafFunction::In,
            literals: millis.map(Literal::Time).to_vec(),
        };
        assert_eq!(plan(&source, &info, snapshot, &times).await.len(), files);
    }
    let splits = plan(&source, &info, snapshot, &col("i").is_not_null()).await;
    let all: Vec<_> = (0..info.row_type().fields().len()).collect();
    let batch = read(
        &source,
        &info,
        &splits[0],
        &all,
        &BoundPredicate::AlwaysTrue,
    )
    .await
    .unwrap();
    let expected: [Arc<dyn Array>; 9] = [
        Arc::new(Int32Array::from(vec![Some(i32::MIN), None])),
        Arc::new(Int8Array::from(vec![Some(-128), None])),
        Arc::new(Int16Array::from(vec![Some(32_767), None])),
        Arc::new(BinaryArray::from(vec![Some(b"\0\xff".as_slice()), None])),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some(b"abcd"), None].into_iter(),
                4,
            )
            .unwrap(),
        ),
        Arc::new(Time32MillisecondArray::from(vec![Some(1), None])),
        Arc::new(TimestampMillisecondArray::from(vec![Some(-1), None])),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None]).with_timezone("UTC")),
        Arc::new(StringArray::from(vec![Some("ab "), None])),
    ];
    for (index, expected) in expected.iter().enumerate() {
        assert_eq!(batch.column(index), expected);
    }
    let rows: &StructArray = batch.column(9).as_struct();
    assert_eq!(
        rows.nulls().unwrap().iter().collect::<Vec<_>>(),
        [true, false]
    );
    assert_eq!(rows.column(0).as_primitive::<Int32Type>().value(0), 1);
    assert!(rows.column(1).is_null(0));
    let lists = batch.column(10).as_list::<i32>();
    assert!(lists.is_null(1));
    assert_eq!(
        lists.value(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("a"), None]
    );
}

#[tokio::test]
async fn deletes_are_applied_and_unreadable_files_are_rejected() {
    let warehouse = Warehouse::new().await;
    warehouse
        .create("orders", &[("id", int()), ("v", int())], &[])
        .await;
    let snapshot = warehouse
        .append("orders", vec![(vec![], vec![ints(0..4), ints(10..14)])])
        .await;
    // A position-delete file is a Parquet file with two reserved columns.
    let deletes = warehouse
        .create(
            "deletes",
            &[
                ("file_path", string()),
                ("pos", Type::Primitive(PrimitiveType::Long)),
            ],
            &[],
        )
        .await;
    let info = info(
        "orders",
        Schema::builder()
            .column("id", DataTypes::int())
            .column("v", DataTypes::int()),
        &[],
    );
    let source = warehouse.source();
    let split = plan(&source, &info, snapshot, &col("id").is_not_null())
        .await
        .remove(0);
    let file: IcebergFile = serde_json::from_slice(&split.payload).unwrap();
    let written = write_file(
        &deletes,
        vec![],
        vec![
            strings(&[&file.path, &file.path]),
            Arc::new(v58::Int64Array::from(vec![0, 2])),
        ],
    )
    .await;
    let delete = |file: &DataFile, equality_ids: Option<Vec<i32>>, key_metadata| {
        FileScanTaskDeleteFile::builder()
            .with_file_path(file.file_path().to_string())
            .with_file_size_in_bytes(file.file_size_in_bytes())
            .with_file_type(match equality_ids {
                Some(_) => DataContentType::EqualityDeletes,
                None => DataContentType::PositionDeletes,
            })
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .with_equality_ids(equality_ids)
            .with_key_metadata(key_metadata)
            .build()
    };
    let positions = edit_payload(&split, |file| {
        file.deletes.push(delete(&written, None, None));
    });
    // An equality-delete file holds the deleted values of `id`, which is not projected.
    let keys = warehouse.create("keys", &[("id", int())], &[]).await;
    let keys = write_file(&keys, vec![], vec![ints([1, 9])]).await;
    let equality = edit_payload(&split, |file| {
        file.deletes.push(delete(&keys, Some(vec![1]), None));
    });
    for (split, expected) in [(&positions, vec![11, 13]), (&equality, vec![10, 12, 13])] {
        let batch = read(&source, &info, split, &[1], &BoundPredicate::AlwaysTrue)
            .await
            .unwrap();
        assert_eq!(
            batch.column(0).as_primitive::<Int32Type>().values(),
            &expected
        );
    }

    // Planning keeps the delete files of a task and sorts them by path.
    let snapshot = source.pinned_snapshot(&info, snapshot).await.unwrap();
    let deletes = vec![
        delete(&written, None, None),
        delete(&keys, Some(vec![1]), None),
    ];
    let reversed = edit_payload(&split, |file| {
        file.deletes = deletes.iter().rev().cloned().collect();
    });
    let file: IcebergFile = serde_json::from_slice(&reversed.payload).unwrap();
    let task = file.into_task(&snapshot, vec![1]).unwrap();
    assert_eq!(IcebergFile::from_task(&task).unwrap().deletes, deletes);

    // Keys would leave the process in the payload, so encrypted files never become tasks.
    for (format, task_key, delete_key) in [
        (DataFileFormat::Parquet, Some(vec![1]), None),
        (DataFileFormat::Parquet, None, Some(vec![1].into())),
        (DataFileFormat::Orc, None, None),
    ] {
        let task = FileScanTask::builder()
            .with_data_file_path("file".into())
            .with_data_file_format(format)
            .with_file_size_in_bytes(1)
            .with_start(0)
            .with_length(1)
            .with_schema(snapshot.schema.clone())
            .with_project_field_ids(vec![1])
            .with_deletes(vec![delete(&written, None, delete_key)])
            .with_case_sensitive(true)
            .with_key_metadata(task_key.map(Vec::into_boxed_slice))
            .build()
            .unwrap();
        assert!(matches!(
            IcebergFile::from_task(&task),
            Err(FlussLakeError::NotLakeReadable(_))
        ));
    }
}

#[tokio::test]
async fn unsupported_or_inconsistent_inputs_are_rejected() {
    let warehouse = Warehouse::new().await;
    warehouse
        .create("orders", &[("id", int()), ("region", string())], &[])
        .await;
    let snapshot = warehouse
        .append("orders", vec![(vec![], vec![ints([1]), strings(&["eu"])])])
        .await;
    let columns = || {
        Schema::builder()
            .column("id", DataTypes::int())
            .column("region", DataTypes::string())
    };
    let source = warehouse.source();
    let table = info("orders", columns(), &[]);

    // The lake files cannot tell which Fluss partition they belong to.
    assert!(matches!(
        plan_error(&source, &info("orders", columns(), &["region"]), snapshot).await,
        FlussLakeError::PlanningFailed(_)
    ));
    let keyed = Schema::builder()
        .column("id", DataTypes::int().as_non_nullable())
        .column("region", DataTypes::string())
        .primary_key(["id"])
        .unwrap();
    assert!(matches!(
        plan_error(&source, &info("orders", keyed, &[]), snapshot).await,
        FlussLakeError::NotLakeReadable(_)
    ));
    let mut elsewhere = info("orders", columns(), &[]);
    elsewhere.properties.insert(
        "table.datalake.iceberg.uri".into(),
        "http://other-catalog".into(),
    );
    assert!(matches!(
        plan_error(&source, &elsewhere, snapshot).await,
        FlussLakeError::InvalidReadContext(_)
    ));

    let split = plan(&source, &table, snapshot, &col("id").is_not_null())
        .await
        .remove(0);
    let everything = BoundPredicate::AlwaysTrue;
    let next_version = LakeSplit {
        payload_version: ICEBERG_PAYLOAD_VERSION + 1,
        ..split.clone()
    };
    assert!(matches!(
        read(&source, &table, &next_version, &[0], &everything).await,
        Err(FlussLakeError::IncompatibleSplitVersion(_))
    ));
    let corrupt = LakeSplit {
        payload: b"{}".to_vec(),
        ..split.clone()
    };
    let other_bucket = LakeSplit {
        bucket_id: 0,
        bucket_count: 2,
        ..split.clone()
    };
    for split in [corrupt, other_bucket] {
        assert!(matches!(
            read(&source, &table, &split, &[0], &everything).await,
            Err(FlussLakeError::PlanningFailed(_))
        ));
    }
    let unknown_spec = edit_payload(&split, |file| file.partition_spec_id = 99);
    assert!(matches!(
        read(&source, &table, &unknown_spec, &[0], &everything).await,
        Err(FlussLakeError::DataUnavailable(_))
    ));
}

/// Workers of another build must read a V1 payload, whatever iceberg-rust they use.
#[test]
fn payload_format_is_stable() {
    let payload = serde_json::json!({
        "path": "s3://lake/data.parquet",
        "size_in_bytes": 10,
        "record_count": 2,
        "partition_spec_id": 0,
        "partition": {"1000": "eu"},
        "deletes": [{
            "file_path": "s3://lake/delete.parquet",
            "file_size_in_bytes": 5,
            "file_type": "EqualityDeletes",
            "file_format": "parquet",
            "partition_spec_id": 0,
            "equality_ids": [1],
            "record_count": 1,
        }],
    });
    let file: IcebergFile = serde_json::from_value(payload.clone()).unwrap();
    assert_eq!(serde_json::to_value(&file).unwrap(), payload);
}
