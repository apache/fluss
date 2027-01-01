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

//! Union reads of Iceberg tables that a Fluss server created in a REST catalog, with the
//! test acting as the tiering service: it writes the rows below each bucket's seam.

#![cfg(all(feature = "integration_tests", feature = "iceberg"))]

#[allow(dead_code)]
mod support;

use arrow::array::{ArrayRef, AsArray, Int32Array, StringArray};
use arrow::datatypes::{Int32Type, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow_array_58 as v58;
use fluss::client::FlussConnection;
use fluss::metadata::{
    DataTypes, PartitionSpec, Schema, TableBucket, TableDescriptor, TableInfo, TablePath,
};
use fluss::predicate::col;
use fluss::rpc::message::OffsetSpec;
use fluss_lake::{
    FlussLakeError, FlussLakeLogPartition, FlussLakeLogRange, FlussLakePartitionIdentity,
    FlussLakeReadContext, FlussLakeReadPlan, FlussLakeScan, FlussLakeTable,
};
use fluss_test_cluster::{FlussTestingCluster, IcebergTestingCatalog};
use futures::TryStreamExt;
use iceberg::spec::{DataFileFormat, Literal, PartitionKey, Struct, Transform};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

const DATABASE: &str = "fluss";
const BUCKETS: i32 = 2;
const REGIONS: [&str; 2] = ["eu", "us"];

struct Lakehouse {
    cluster: FlussTestingCluster,
    catalog: IcebergTestingCatalog,
    client_options: HashMap<String, String>,
}

static LAKEHOUSE: LazyLock<Lakehouse> = LazyLock::new(|| {
    let (catalog, client_options) = std::thread::spawn(|| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let name = format!("rust-union-read-{}", std::process::id());
            let catalog = IcebergTestingCatalog::start(&name).await;
            let client_options = catalog.client_options().await;
            // The catalog fails when tests that create their first table race to create it.
            lake_catalog(client_options.clone())
                .await
                .create_namespace(&NamespaceIdent::new(DATABASE.into()), HashMap::new())
                .await
                .unwrap();
            (catalog, client_options)
        })
    })
    .join()
    .expect("Failed to start the Iceberg catalog");
    let cluster = support::start_cluster(catalog.server_conf());
    support::stop_at_exit(stop_lakehouse);
    Lakehouse {
        cluster,
        catalog,
        client_options,
    }
});

extern "C" fn stop_lakehouse() {
    LAKEHOUSE.cluster.stop();
    LAKEHOUSE.catalog.stop();
}

type Offsets = BTreeMap<(String, i32), i64>;

/// A partitioned log table `(id, region, note)` with its Iceberg table.
struct Orders {
    connection: Arc<FlussConnection>,
    path: TablePath,
    info: TableInfo,
    partition_ids: HashMap<String, i64>,
    lake: Arc<dyn Catalog>,
}

impl Orders {
    async fn create(name: &str) -> Self {
        let connection = Arc::new(LAKEHOUSE.cluster.get_fluss_connection().await);
        let admin = connection.get_admin().unwrap();
        let path = TablePath::new(DATABASE, name);
        let descriptor = TableDescriptor::builder()
            .schema(
                Schema::builder()
                    .column("id", DataTypes::int())
                    .column("region", DataTypes::string())
                    .column("note", DataTypes::string())
                    .build()
                    .unwrap(),
            )
            .partitioned_by(vec!["region"])
            .property("table.datalake.enabled", "true")
            .distributed_by(Some(BUCKETS), vec!["id".into()])
            .build()
            .unwrap();
        support::create_table(&admin, &path, &descriptor).await;
        let mut partition_ids = HashMap::new();
        for region in REGIONS {
            let spec = PartitionSpec::new(HashMap::from([("region", region)]));
            admin.create_partition(&path, &spec, false).await.unwrap();
        }
        for partition in admin.list_partition_infos(&path).await.unwrap() {
            partition_ids.insert(partition.get_partition_name(), partition.get_partition_id());
        }
        let info = admin.get_table_info(&path).await.unwrap();
        Self {
            connection,
            path,
            info,
            partition_ids,
            lake: lake_catalog(LAKEHOUSE.client_options.clone()).await,
        }
    }

    /// Appends one row per id, alternating regions, and returns the log end offsets.
    async fn append(&self, ids: std::ops::Range<i32>) -> Offsets {
        let table = self.connection.get_table(&self.path).await.unwrap();
        let writer = table.new_append().unwrap().create_writer().unwrap();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int32Array::from_iter_values(ids.clone()))),
            (
                "region",
                Arc::new(StringArray::from_iter_values(ids.clone().map(region_of))),
            ),
            (
                "note",
                Arc::new(StringArray::from_iter_values(ids.map(note_of))),
            ),
        ];
        writer
            .append_arrow_batch(RecordBatch::try_from_iter(columns).unwrap())
            .unwrap();
        writer.flush().await.unwrap();
        let admin = self.connection.get_admin().unwrap();
        let mut offsets = Offsets::new();
        for region in REGIONS {
            let buckets: Vec<_> = (0..BUCKETS).collect();
            for (bucket, offset) in admin
                .list_partition_offsets(&self.path, region, &buckets, OffsetSpec::Latest)
                .await
                .unwrap()
            {
                offsets.insert((region.to_string(), bucket), offset);
            }
        }
        offsets
    }

    /// Commits the ids to Iceberg, one file per partition and bucket.
    async fn tier(&self, ids: std::ops::Range<i32>) -> i64 {
        let table = load(self.lake.as_ref(), &self.path).await;
        let mut buckets: BTreeMap<(&str, i32), Vec<i32>> = BTreeMap::new();
        for id in ids {
            buckets
                .entry((region_of(id), bucket_of(id)))
                .or_default()
                .push(id);
        }
        let mut files = Vec::new();
        for ((region, bucket), ids) in buckets {
            files.push(
                write_file(
                    &table,
                    vec![Literal::string(region), Literal::int(bucket)],
                    ids.len(),
                    |column| match column {
                        "id" => Some(Arc::new(v58::Int32Array::from(ids.clone()))),
                        "region" => Some(Arc::new(v58::StringArray::from(vec![region; ids.len()]))),
                        "note" => Some(Arc::new(v58::StringArray::from_iter_values(
                            ids.iter().copied().map(note_of),
                        ))),
                        "__bucket" => {
                            Some(Arc::new(v58::Int32Array::from(vec![bucket; ids.len()])))
                        }
                        _ => None,
                    },
                )
                .await,
            );
        }
        commit(self.lake.as_ref(), &table, files).await
    }

    fn context(
        &self,
        snapshot_id: Option<i64>,
        seams: &Offsets,
        stops: &Offsets,
    ) -> FlussLakeReadContext {
        let ranges = stops
            .iter()
            .map(|((region, bucket), stop)| {
                FlussLakeLogRange::new(
                    TableBucket::new_with_partition(
                        self.info.table_id,
                        Some(self.partition_ids[region]),
                        *bucket,
                    ),
                    FlussLakeLogPartition::Ordinary(FlussLakePartitionIdentity::KeyValues(vec![(
                        "region".into(),
                        region.clone(),
                    )])),
                    BUCKETS,
                    snapshot_id.map(|_| seams[&(region.clone(), *bucket)]),
                    *stop,
                    0,
                )
            })
            .collect();
        FlussLakeReadContext::from_boundary(&self.info, snapshot_id, ranges).unwrap()
    }

    fn scan(&self) -> FlussLakeScan {
        FlussLakeTable::new(self.connection.clone(), &self.path)
            .with_catalog_properties(LAKEHOUSE.client_options.clone())
            .new_scan()
    }
}

fn region_of(id: i32) -> &'static str {
    REGIONS[id as usize % REGIONS.len()]
}

fn note_of(id: i32) -> String {
    format!("note-{id}")
}

/// Iceberg's own transform, which must agree with the bucket Fluss chose for the row.
fn bucket_of(id: i32) -> i32 {
    let transform = Transform::Bucket(BUCKETS as u32);
    let function = iceberg::transform::create_transform_function(&transform).unwrap();
    let buckets = function
        .transform(Arc::new(v58::Int32Array::from(vec![id])))
        .unwrap();
    v58::cast::AsArray::as_primitive::<v58::types::Int32Type>(&buckets).value(0)
}

async fn lake_catalog(options: HashMap<String, String>) -> Arc<dyn Catalog> {
    let catalog = iceberg_catalog_rest::RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(
            iceberg_storage_opendal::OpenDalResolvingStorageFactory::new(),
        ))
        .load("test", options)
        .await
        .unwrap();
    Arc::new(catalog)
}

async fn load(catalog: &dyn Catalog, path: &TablePath) -> iceberg::table::Table {
    let identifier = TableIdent::from_strs([path.database(), path.table()]).unwrap();
    catalog.load_table(&identifier).await.unwrap()
}

/// Writes one data file. Columns that `column` does not provide are null.
async fn write_file(
    table: &iceberg::table::Table,
    partition: Vec<Literal>,
    rows: usize,
    column: impl Fn(&str) -> Option<v58::ArrayRef>,
) -> iceberg::spec::DataFile {
    static FILES: AtomicUsize = AtomicUsize::new(0);
    let metadata = table.metadata();
    let schema = metadata.current_schema();
    let arrow_schema = Arc::new(iceberg::arrow::schema_to_arrow_schema(schema).unwrap());
    let columns = arrow_schema
        .fields()
        .iter()
        .map(|field| {
            column(field.name()).unwrap_or_else(|| match field.is_nullable() {
                true => v58::new_null_array(field.data_type(), rows),
                // Legacy tables have required `__offset` and `__timestamp` columns.
                false => v58::make_array(
                    v58::Array::into_data(v58::Int64Array::from(vec![0; rows]))
                        .into_builder()
                        .data_type(field.data_type().clone())
                        .build()
                        .unwrap(),
                ),
            })
        })
        .collect();
    let name = format!("tiered-{}", FILES.fetch_add(1, Ordering::Relaxed));
    let mut writer =
        DataFileWriterBuilder::new(RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(Default::default(), schema.clone()),
            table.file_io().clone(),
            DefaultLocationGenerator::new(metadata).unwrap(),
            DefaultFileNameGenerator::new(name, None, DataFileFormat::Parquet),
        ))
        .build(Some(PartitionKey::new(
            metadata.default_partition_spec().as_ref().clone(),
            schema.clone(),
            Struct::from_iter(partition.into_iter().map(Some)),
        )))
        .await
        .unwrap();
    writer
        .write(v58::RecordBatch::try_new(arrow_schema, columns).unwrap())
        .await
        .unwrap();
    writer.close().await.unwrap().remove(0)
}

async fn commit(
    catalog: &dyn Catalog,
    table: &iceberg::table::Table,
    files: Vec<iceberg::spec::DataFile>,
) -> i64 {
    let transaction = Transaction::new(table);
    transaction
        .fast_append()
        .add_data_files(files)
        .apply(transaction)
        .unwrap()
        .commit(catalog)
        .await
        .unwrap()
        .metadata()
        .current_snapshot_id()
        .unwrap()
}

/// Reads every split in its own task, as an engine would, checking the output schema.
async fn read(
    scan: &FlussLakeScan,
    plan: &FlussLakeReadPlan,
) -> Result<Vec<RecordBatch>, FlussLakeError> {
    let schema: SchemaRef = plan.schema();
    let tasks: Vec<_> = plan
        .splits()
        .iter()
        .map(|split| {
            let stream = scan.new_reader().read_splits(std::slice::from_ref(split));
            tokio::spawn(async move { stream?.try_collect::<Vec<_>>().await })
        })
        .collect();
    let mut batches = Vec::new();
    for task in tasks {
        batches.extend(task.await.unwrap()?);
    }
    assert!(batches.iter().all(|batch| batch.schema() == schema));
    Ok(batches)
}

async fn read_ids(scan: &FlussLakeScan, context: &FlussLakeReadContext) -> Vec<i32> {
    let plan = scan.plan_with_context(context).await.unwrap();
    ids(&read(scan, &plan).await.unwrap())
}

fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut ids: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn history_and_log_tail_join_without_gaps_or_duplicates() {
    let orders = Orders::create("iceberg_union_read").await;
    orders.append(0..10).await;
    let first = orders.tier(0..10).await;
    let seams = orders.append(10..20).await;
    let snapshot = orders.tier(10..20).await;
    // The number of rows per bucket agrees, so Iceberg and Fluss hash the key alike.
    for ((region, bucket), seam) in &seams {
        let tiered = (0..20)
            .filter(|id| region_of(*id) == region && bucket_of(*id) == *bucket)
            .count();
        assert_eq!(*seam, tiered as i64);
    }
    let stops = orders.append(20..30).await;
    let context = orders.context(Some(snapshot), &seams, &stops);

    let scan = orders.scan();
    let plan = scan.plan_with_context(&context).await.unwrap();
    let batches = read(&scan, &plan).await.unwrap();
    assert_eq!(ids(&batches), (0..30).collect::<Vec<_>>());
    for batch in &batches {
        let ids = batch.column(0).as_primitive::<Int32Type>();
        for (row, id) in ids.values().iter().enumerate() {
            assert_eq!(
                batch.column(1).as_string::<i32>().value(row),
                region_of(*id)
            );
            assert_eq!(batch.column(2).as_string::<i32>().value(row), note_of(*id));
        }
    }
    // Two commits of one file for each of the four buckets, all independently readable.
    let lake_only = orders.context(Some(snapshot), &seams, &seams);
    let history = scan.plan_with_context(&lake_only).await.unwrap();
    assert_eq!(history.split_count(), 8);
    assert_eq!(
        ids(&read(&scan, &history).await.unwrap()),
        (0..20).collect::<Vec<_>>()
    );
    let earlier =
        FlussLakeReadContext::from_lake_snapshot(&orders.info, Some(first), None).unwrap();
    assert_eq!(
        read_ids(&orders.scan().with_lake_only(true), &earlier).await,
        (0..10).collect::<Vec<_>>()
    );

    // Filters apply to both sides, hidden filter columns included, and prune lake files.
    let filtered = orders
        .scan()
        .with_projection(vec![2, 0])
        .with_filter(col("region").eq("us").and(col("id").ge(15_i32)));
    let plan = filtered.plan_with_context(&context).await.unwrap();
    assert!(
        plan.split_count()
            < scan
                .plan_with_context(&context)
                .await
                .unwrap()
                .split_count()
    );
    let batches = read(&filtered, &plan).await.unwrap();
    assert_eq!(plan.schema().field(0).name(), "note");
    assert_eq!(ids(&batches), [15, 17, 19, 21, 23, 25, 27, 29]);
    let nothing = orders.scan().with_filter(col("note").eq("absent"));
    assert_eq!(read_ids(&nothing, &context).await, [] as [i32; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn tiering_during_a_query_does_not_change_its_result() {
    let orders = Orders::create("iceberg_concurrent_tiering").await;
    let seams = orders.append(0..12).await;
    let snapshot = orders.tier(0..12).await;
    let stops = orders.append(12..20).await;
    let context = orders.context(Some(snapshot), &seams, &stops);
    let expected: Vec<_> = (0..20).collect();

    let scan = orders.scan();
    let planned = scan.plan_with_context(&context).await.unwrap();
    // Tiering keeps committing the tail, and producers keep appending, while it runs.
    let tiering = async {
        let mut snapshot = 0;
        for id in 12..20 {
            snapshot = orders.tier(id..id + 1).await;
            tokio::task::yield_now().await;
        }
        snapshot
    };
    let queries = async {
        for _ in 0..4 {
            assert_eq!(ids(&read(&scan, &planned).await.unwrap()), expected);
            // A new scan opens the table again and must still pin the captured snapshot.
            assert_eq!(read_ids(&orders.scan(), &context).await, expected);
        }
    };
    let (latest, ()) = tokio::join!(tiering, queries);
    orders.append(20..24).await;
    assert_eq!(ids(&read(&scan, &planned).await.unwrap()), expected);

    // The next query starts from the new snapshot, with the seam moved along with it.
    let advanced = orders.context(Some(latest), &stops, &stops);
    assert_eq!(read_ids(&orders.scan(), &advanced).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_lake_inputs_fail_instead_of_returning_less() {
    let orders = Orders::create("iceberg_missing_inputs").await;
    let seams = orders.append(0..8).await;
    let snapshot = orders.tier(0..8).await;
    let scan = orders.scan();

    let expired = orders.context(Some(snapshot ^ 1), &seams, &seams);
    assert!(matches!(
        scan.plan_with_context(&expired).await,
        Err(FlussLakeError::DataUnavailable(_))
    ));

    let context = orders.context(Some(snapshot), &seams, &seams);
    let mut unreachable = LAKEHOUSE.client_options.clone();
    unreachable.insert("uri".into(), "http://127.0.0.1:1".into());
    let offline = FlussLakeTable::new(orders.connection.clone(), &orders.path)
        .with_catalog_properties(unreachable)
        .new_scan();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(60), offline.plan_with_context(&context))
            .await
            .expect("an unreachable catalog must not hang the query"),
        Err(FlussLakeError::ConnectionError(_))
    ));

    let plan = scan.plan_with_context(&context).await.unwrap();
    let table = load(orders.lake.as_ref(), &orders.path).await;
    let mut files = table.scan().build().unwrap().plan_files().await.unwrap();
    let file = files.try_next().await.unwrap().unwrap();
    table.file_io().delete(file.data_file_path()).await.unwrap();
    assert!(matches!(
        read(&scan, &plan).await,
        Err(FlussLakeError::DataUnavailable(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn schemas_created_by_the_server_are_readable() {
    let connection = Arc::new(LAKEHOUSE.cluster.get_fluss_connection().await);
    let admin = connection.get_admin().unwrap();
    let path = TablePath::new(DATABASE, "iceberg_all_types");
    let types = [
        ("boolean", DataTypes::boolean()),
        ("tinyint", DataTypes::tinyint()),
        ("smallint", DataTypes::smallint()),
        ("bigint", DataTypes::bigint()),
        ("float", DataTypes::float()),
        ("double", DataTypes::double()),
        ("char", DataTypes::char(3)),
        ("string", DataTypes::string()),
        ("decimal", DataTypes::decimal(20, 3)),
        ("binary", DataTypes::binary(4)),
        ("bytes", DataTypes::bytes()),
        ("date", DataTypes::date()),
        ("time", DataTypes::time_with_precision(3)),
        ("timestamp", DataTypes::timestamp_with_precision(3)),
        ("timestamp_ltz", DataTypes::timestamp_ltz_with_precision(6)),
        ("array", DataTypes::array(DataTypes::int())),
        ("map", DataTypes::map(DataTypes::string(), DataTypes::int())),
        (
            "row",
            DataTypes::row(vec![DataTypes::field("x", DataTypes::string())]),
        ),
    ];
    let schema = types.into_iter().fold(
        Schema::builder().column("id", DataTypes::int()),
        |schema, (name, ty)| schema.column(name, ty),
    );
    let descriptor = TableDescriptor::builder()
        .schema(schema.build().unwrap())
        .property("table.datalake.enabled", "true")
        .distributed_by(Some(1), vec!["id".into()])
        .build()
        .unwrap();
    support::create_table(&admin, &path, &descriptor).await;
    let info = admin.get_table_info(&path).await.unwrap();

    let catalog = lake_catalog(LAKEHOUSE.client_options.clone()).await;
    let table = load(catalog.as_ref(), &path).await;
    let file = write_file(&table, vec![Literal::int(0)], 2, |column| match column {
        "id" => Some(Arc::new(v58::Int32Array::from(vec![1, 2]))),
        "__bucket" => Some(Arc::new(v58::Int32Array::from(vec![0, 0]))),
        _ => None,
    })
    .await;
    let snapshot = commit(catalog.as_ref(), &table, vec![file]).await;
    let context = FlussLakeReadContext::from_lake_snapshot(&info, Some(snapshot), None).unwrap();
    let scan = FlussLakeTable::new(connection.clone(), &path)
        .with_catalog_properties(LAKEHOUSE.client_options.clone())
        .new_scan()
        .with_lake_only(true);
    let plan = scan.plan_with_context(&context).await.unwrap();
    let batches = read(&scan, &plan).await.unwrap();
    assert_eq!(ids(&batches), [1, 2]);
    let nulls: HashSet<_> = batches[0].columns()[1..]
        .iter()
        .map(|column| column.null_count())
        .collect();
    assert_eq!(nulls, HashSet::from([2]));
}
