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

//! Iceberg lake snapshot planning and reading.
//!
//! The physical lake database and table use `table.datalake.database-name`
//! and `table.datalake.table-name`, falling back to the logical Fluss names.
//! Catalog settings come from `table.datalake.iceberg.*` properties and runtime
//! overrides. Planning resolves the captured snapshot, never the current one, into
//! one independently readable task per data file. iceberg-rust plans the files,
//! applies their delete files and decodes Parquet.
//!
//! Only log tables, REST catalogs and S3-compatible storage are supported.

use crate::error::error_message;
use crate::lake_format::{self, LakeProjection, PinnedTableKey, PinnedTables};
use crate::{FlussLakeError, FlussLakePartitionIdentity, RecordBatchStream, Result};
use fluss::metadata::{DataType, TableInfo, TablePath};
use fluss::predicate::{BoundPredicate, CompoundFunction, LeafFunction, Literal};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::expr::{Bind, Predicate, Reference};
use iceberg::metadata_columns::RESERVED_FIELD_ID_FILE;
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{
    DataFileFormat, Datum, Literal as IcebergLiteral, PrimitiveLiteral, PrimitiveType, SchemaRef,
    Transform, Type,
};
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, Runtime, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;
use tokio::sync::OnceCell;

mod arrow_bridge;
#[cfg(test)]
mod reader_tests;

/// Property prefix carrying the Iceberg catalog configuration of a table.
const ICEBERG_PROPERTY_PREFIX: &str = "table.datalake.iceberg.";

const ICEBERG_PAYLOAD_VERSION: u32 = 1;

const REST_CATALOG_TYPE: &str = "rest";

const REST_CATALOG_IMPL: &str = "org.apache.iceberg.rest.RESTCatalog";

const DEFAULT_CATALOG_NAME: &str = "fluss-iceberg-catalog";

const SCAN_PLANNING_MODE: &str = "scan-planning-mode";

/// Default Iceberg LakeSource. Planning and reading share the same catalog mapping.
/// Credentials stay in this runtime object, never in the split payload.
pub struct IcebergLakeSource {
    catalog_options: IcebergCatalogOptions,
    catalog_overrides: HashMap<String, String>,
    catalog: OnceCell<Arc<dyn Catalog>>,
    snapshots: PinnedTables<PinnedSnapshot>,
}

/// A table opened at the captured snapshot, with that snapshot's own schema.
struct PinnedSnapshot {
    table: Table,
    schema: SchemaRef,
}

impl IcebergLakeSource {
    /// Resolve the runtime catalog from table properties and explicit overrides.
    pub fn new(table_info: &TableInfo, overrides: &HashMap<String, String>) -> Result<Self> {
        Ok(Self {
            catalog_options: IcebergCatalogOptions::resolve(table_info, overrides)?,
            catalog_overrides: overrides.clone(),
            catalog: OnceCell::new(),
            snapshots: PinnedTables::default(),
        })
    }

    async fn catalog(&self) -> Result<&Arc<dyn Catalog>> {
        self.catalog
            .get_or_try_init(|| async {
                let options = &self.catalog_options.0;
                let name = options
                    .get("name")
                    .map_or(DEFAULT_CATALOG_NAME, String::as_str);
                let catalog = RestCatalogBuilder::default()
                    .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
                    .load(name, options.clone())
                    .await
                    .map_err(|error| iceberg_error("create Iceberg catalog", error))?;
                Ok(Arc::new(catalog) as Arc<dyn Catalog>)
            })
            .await
    }

    async fn pinned_snapshot(
        &self,
        info: &TableInfo,
        snapshot_id: i64,
    ) -> Result<Arc<PinnedSnapshot>> {
        // Key changes need the deletion vectors of the captured snapshot, which this
        // source does not reconcile with the log tail.
        if info.has_primary_key() {
            return Err(FlussLakeError::NotLakeReadable(format!(
                "{}: Iceberg reads support log tables only, not primary-key tables",
                info.table_path
            )));
        }
        let resolved = IcebergCatalogOptions::resolve(info, &self.catalog_overrides)?;
        if resolved.identity() != self.catalog_options.identity() {
            return Err(FlussLakeError::InvalidReadContext(format!(
                "table {} uses a different Iceberg catalog than this source; create a source per catalog",
                info.table_path
            )));
        }
        let path = crate::table::resolve_lake_table_path(info)?;
        let key = PinnedTableKey {
            table_id: info.table_id,
            path: path.clone(),
            snapshot_id,
        };
        let snapshot = self
            .snapshots
            .get_or_open(key, || async {
                open_snapshot(self.catalog().await?.as_ref(), &path, snapshot_id).await
            })
            .await?;
        // Callers can use the same snapshot with different capture metadata.
        lake_format::validate_additive_schema(
            info.row_type(),
            snapshot
                .schema
                .as_struct()
                .fields()
                .iter()
                .map(|field| (field.name.as_str(), field.field_type.as_ref())),
            types_match,
        )?;
        Ok(snapshot)
    }
}

impl crate::LakeSource for IcebergLakeSource {
    fn format(&self) -> &str {
        "iceberg"
    }

    fn plan<'a>(
        &'a self,
        context: crate::LakePlannerContext<'a>,
    ) -> futures::future::BoxFuture<'a, Result<Vec<crate::LakeSplit>>> {
        Box::pin(plan_files(self, context))
    }

    fn read<'a>(
        &'a self,
        context: crate::LakeReaderContext<'a>,
    ) -> futures::future::BoxFuture<'a, Result<RecordBatchStream>> {
        Box::pin(read_files(self, context))
    }
}

/// Catalog configuration needed to reopen one Iceberg table. It holds credentials, so it
/// is never serialized and has no `Debug`.
struct IcebergCatalogOptions(HashMap<String, String>);

impl IcebergCatalogOptions {
    fn resolve(info: &TableInfo, overrides: &HashMap<String, String>) -> Result<Self> {
        let mut options = lake_format::catalog_options(info, overrides, ICEBERG_PROPERTY_PREFIX);
        // iceberg-rust lets this option hide a catalog that insists on planning scans itself.
        options
            .retain(|key, mode| key != SCAN_PLANNING_MODE || !mode.eq_ignore_ascii_case("client"));
        // Iceberg gives `catalog-impl` precedence and otherwise defaults to Hive.
        let is_rest = match (options.get("catalog-impl"), options.get("type")) {
            (Some(class), _) => class == REST_CATALOG_IMPL,
            (None, Some(name)) => name.eq_ignore_ascii_case(REST_CATALOG_TYPE),
            (None, None) => false,
        };
        if !is_rest {
            return Err(FlussLakeError::NotLakeReadable(format!(
                "{}: Iceberg reads require a REST catalog ('{ICEBERG_PROPERTY_PREFIX}type' = '{REST_CATALOG_TYPE}')",
                info.table_path
            )));
        }
        if !options.contains_key("uri") {
            return Err(FlussLakeError::PlanningFailed(format!(
                "table {} has a readable lake snapshot but no {ICEBERG_PROPERTY_PREFIX}uri property",
                info.table_path
            )));
        }
        Ok(Self(options))
    }

    /// The options that name a catalog, ignoring a trailing slash.
    fn identity(&self) -> [Option<&str>; 3] {
        ["uri", "warehouse", "prefix"]
            .map(|key| self.0.get(key).map(|value| value.trim_end_matches('/')))
    }
}

/// Opens a table and resolves exactly the captured snapshot, whatever is current now.
async fn open_snapshot(
    catalog: &dyn Catalog,
    path: &TablePath,
    snapshot_id: i64,
) -> Result<PinnedSnapshot> {
    let identifier = TableIdent::new(
        NamespaceIdent::new(path.database().to_string()),
        path.table().to_string(),
    );
    let table = catalog
        .load_table(&identifier)
        .await
        .map_err(|error| iceberg_error("open Iceberg table", error))?;
    // A server that insists on planning scans may be enforcing row or column policies.
    if table
        .file_io()
        .config()
        .get(SCAN_PLANNING_MODE)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("server"))
    {
        return Err(FlussLakeError::NotLakeReadable(format!(
            "{path}: the Iceberg REST catalog requires server-side scan planning"
        )));
    }
    let metadata = table.metadata();
    let snapshot = metadata.snapshot_by_id(snapshot_id).ok_or_else(|| {
        FlussLakeError::DataUnavailable(format!(
            "cannot resolve frozen Iceberg snapshot {snapshot_id} for {path}"
        ))
    })?;
    // Iceberg would fall back to the current schema, which later commits can change.
    if snapshot.schema_id().is_none() {
        return Err(FlussLakeError::NotLakeReadable(format!(
            "{path}: Iceberg snapshot {snapshot_id} does not record its schema"
        )));
    }
    let schema = snapshot
        .schema(metadata)
        .map_err(|error| iceberg_error("resolve Iceberg snapshot schema", error))?;
    Ok(PinnedSnapshot { table, schema })
}

/// Everything a reader needs to scan one data file of the pinned snapshot.
///
/// Iceberg's own task cannot be serialized with its partition values. The schema,
/// partition spec and name mapping come from the table that the reader opens.
#[derive(Serialize, Deserialize)]
struct IcebergFile {
    path: String,
    size_in_bytes: u64,
    record_count: Option<u64>,
    partition_spec_id: i32,
    /// Partition values in Iceberg's single-value JSON form.
    partition: serde_json::Value,
    deletes: Vec<FileScanTaskDeleteFile>,
}

impl IcebergFile {
    fn from_task(task: &FileScanTask) -> Result<Self> {
        let unsupported = |reason: &str| {
            FlussLakeError::NotLakeReadable(format!(
                "Iceberg data file {} {reason}",
                task.data_file_path()
            ))
        };
        // Key metadata can hold a plaintext key, which must not enter a payload.
        if task.key_metadata().is_some()
            || task
                .deletes()
                .iter()
                .any(|file| file.key_metadata.is_some())
        {
            return Err(unsupported("is encrypted"));
        }
        if task.data_file_format() != DataFileFormat::Parquet {
            return Err(unsupported("is not a Parquet file"));
        }
        let (Some(spec), Some(partition)) = (task.partition_spec(), task.partition()) else {
            return Err(FlussLakeError::PlanningFailed(
                "Iceberg planned a file without partition metadata".into(),
            ));
        };
        let partition = spec
            .partition_type(task.schema())
            .and_then(|ty| {
                IcebergLiteral::Struct(partition.clone()).try_into_json(&Type::Struct(ty))
            })
            .map_err(|error| iceberg_error("encode Iceberg partition", error))?;
        // Equal tasks need equal payloads, but iceberg-rust finds delete files in any order.
        let mut deletes = task.deletes().to_vec();
        deletes.sort_unstable_by(|a, b| a.file_path.cmp(&b.file_path));
        Ok(Self {
            path: task.data_file_path().to_string(),
            size_in_bytes: task.file_size_in_bytes(),
            record_count: task.record_count(),
            partition_spec_id: spec.spec_id(),
            partition,
            deletes,
        })
    }

    fn into_task(self, snapshot: &PinnedSnapshot, field_ids: Vec<i32>) -> Result<FileScanTask> {
        let metadata = snapshot.table.metadata();
        let spec = metadata
            .partition_spec_by_id(self.partition_spec_id)
            .ok_or_else(|| {
                FlussLakeError::DataUnavailable(format!(
                    "Iceberg partition spec {} no longer exists",
                    self.partition_spec_id
                ))
            })?;
        let decode_error = |error| iceberg_error("decode Iceberg task", error);
        let partition_type = spec
            .partition_type(&snapshot.schema)
            .map_err(decode_error)?;
        let partition =
            IcebergLiteral::try_from_json(self.partition, &Type::Struct(partition_type))
                .map_err(decode_error)?;
        let Some(IcebergLiteral::Struct(partition)) = partition else {
            return Err(FlussLakeError::PlanningFailed(
                "Iceberg task has no partition values".into(),
            ));
        };
        let name_mapping = metadata
            .table_properties()
            .default_name_mapping()
            .map_err(decode_error)?;
        FileScanTask::builder()
            .with_data_file_path(self.path)
            .with_data_file_format(DataFileFormat::Parquet)
            .with_file_size_in_bytes(self.size_in_bytes)
            .with_start(0)
            .with_length(self.size_in_bytes)
            .with_record_count(self.record_count)
            .with_schema(snapshot.schema.clone())
            .with_project_field_ids(field_ids)
            .with_deletes(self.deletes)
            .with_partition(Some(partition))
            .with_partition_spec(Some(spec.clone()))
            .with_name_mapping(name_mapping.map(Arc::new))
            .with_case_sensitive(true)
            .build()
            .map_err(decode_error)
    }
}

/// Returns the table with its planning bound to the caller's runtime.
///
/// A shared source can outlive the runtime that opened a table. iceberg-rust 0.11 would
/// still plan on that runtime, and report no files at all once it has shut down
/// (apache/iceberg-rust#4044).
fn on_current_runtime(table: &Table) -> iceberg::Result<Table> {
    Table::builder()
        .identifier(table.identifier().clone())
        .file_io(table.file_io().clone())
        .metadata(table.metadata_ref())
        .runtime(Runtime::try_current()?)
        .build()
}

/// Plans one task per data file of the captured snapshot.
async fn plan_files(
    source: &IcebergLakeSource,
    context: crate::LakePlannerContext<'_>,
) -> Result<Vec<crate::LakeSplit>> {
    let info = context.table_info;
    let snapshot_id = context.snapshot_id;
    let snapshot = source.pinned_snapshot(info, snapshot_id).await?;
    let scope = BoundPredicate::bind(context.partition_scope, info.row_type())
        .map_err(|error| crate::error::planning_client_error("bind lake partition scope", error))?;
    let mut filters: Vec<_> = [context.filter, &scope]
        .into_iter()
        .filter_map(|filter| to_iceberg_predicate(filter, &snapshot.schema))
        .collect();
    let selected = context.selected_bucket.map(|range| range.partition());
    if let Some(crate::FlussLakeLogPartition::Ordinary(FlussLakePartitionIdentity::KeyValues(
        values,
    ))) = selected
    {
        filters.extend(
            values
                .iter()
                .map(|(key, value)| Reference::new(key).equal_to(Datum::string(value))),
        );
    }
    let table = on_current_runtime(&snapshot.table)
        .map_err(|error| iceberg_error("resolve the Iceberg planner runtime", error))?;
    let mut scan = table.scan().snapshot_id(snapshot_id);
    if let Some(filter) = filters.into_iter().reduce(Predicate::and) {
        scan = scan.with_filter(filter);
    }
    let mut files = scan
        .build()
        .map_err(|error| iceberg_error("plan Iceberg snapshot", error))?
        .plan_files()
        .await
        .map_err(|error| iceberg_error("plan Iceberg snapshot", error))?;

    let mut splits = Vec::new();
    while let Some(task) = files
        .try_next()
        .await
        .map_err(|error| iceberg_error("plan Iceberg data files", error))?
    {
        let (partition, (bucket_id, bucket_count)) = file_layout(&task, info)?;
        // iceberg-rust has no bucket filter. The planner rejects files of another layout.
        if context.selected_bucket.is_some_and(|range| {
            bucket_count == range.bucket_count() && bucket_id != range.table_bucket().bucket_id()
        }) {
            continue;
        }
        let file = IcebergFile::from_task(&task)?;
        splits.push(crate::LakeSplit {
            format: "iceberg".to_string(),
            snapshot_id,
            partition,
            bucket_id,
            bucket_count,
            estimated_rows: file.record_count.and_then(|rows| rows.try_into().ok()),
            estimated_size: file.size_in_bytes.try_into().ok(),
            payload_version: ICEBERG_PAYLOAD_VERSION,
            payload: serde_json::to_vec(&file).map_err(|error| {
                FlussLakeError::PlanningFailed(format!("failed to encode Iceberg task: {error}"))
            })?,
        });
    }
    // iceberg-rust finds files in any order, but a bootstrap resumes only with the same plan.
    splits.sort_unstable_by(|a, b| a.payload.cmp(&b.payload));
    Ok(splits)
}

/// Maps a file's partition tuple to its Fluss partition and `(bucket id, bucket count)`.
///
/// Tiering writes `identity(partition key)...` followed by `bucket[N](bucket key)`, whose
/// value is the Fluss bucket. Bucket-unaware tables, and those partitioned by the legacy
/// `__bucket` column, have no lake bucket, which is `(-1, -1)`.
fn file_layout(
    task: &FileScanTask,
    info: &TableInfo,
) -> Result<(FlussLakePartitionIdentity, (i32, i32))> {
    let fields = task.partition_spec().map_or(&[][..], |spec| spec.fields());
    let values = task.partition().map_or(&[][..], |values| values.fields());
    let value_of = |key: &str, transform_matches: fn(&Transform) -> bool| {
        let source_id = task.schema().as_struct().field_by_name(key)?.id;
        let index = fields.iter().position(|field| {
            field.source_id == source_id && transform_matches(&field.transform)
        })?;
        Some((&fields[index].transform, values.get(index)?.as_ref()))
    };
    let partition = info
        .partition_keys
        .iter()
        .map(|key| match value_of(key, |t| *t == Transform::Identity) {
            Some((_, Some(IcebergLiteral::Primitive(PrimitiveLiteral::String(value))))) => {
                Ok((key.clone(), value.clone()))
            }
            _ => Err(FlussLakeError::PlanningFailed(format!(
                "Iceberg data file {} has no string value for Fluss partition key {key}",
                task.data_file_path()
            ))),
        })
        .collect::<Result<Vec<_>>>()?;
    let partition = if partition.is_empty() {
        FlussLakePartitionIdentity::Unpartitioned
    } else {
        FlussLakePartitionIdentity::KeyValues(partition)
    };
    let bucket = match info.bucket_keys.as_slice() {
        [key] => value_of(key, |t| matches!(t, Transform::Bucket(_))),
        _ => None,
    };
    let bucket = match bucket {
        Some((
            Transform::Bucket(count),
            Some(IcebergLiteral::Primitive(PrimitiveLiteral::Int(id))),
        )) => (*id, *count as i32),
        _ => (-1, -1),
    };
    Ok((partition, bucket))
}

/// Streams the planned files, one open file at a time.
async fn read_files(
    source: &IcebergLakeSource,
    context: crate::LakeReaderContext<'_>,
) -> Result<RecordBatchStream> {
    let info = context.table_info;
    let snapshot = source.pinned_snapshot(info, context.snapshot_id).await?;
    let lake_fields = snapshot.schema.as_struct();
    let projection = LakeProjection::resolve(
        info.row_type(),
        |name| lake_fields.field_by_name(name).is_some(),
        context.schema,
    )?;
    // A file older than all requested columns has none of them. iceberg-rust 0.11 then reads
    // every column, and only renames them if their number and types happen to agree
    // (apache/iceberg-rust#3475). No file has the constant `_file` column, so asking for it
    // makes field IDs decide.
    let field_ids: Vec<i32> = projection
        .names
        .iter()
        .filter_map(|name| lake_fields.field_by_name(name))
        .map(|field| field.id)
        .chain([RESERVED_FIELD_ID_FILE])
        .collect();
    let file_column = field_ids.len() - 1;
    let tasks = context
        .splits
        .iter()
        .map(|split| {
            split.validate("iceberg", context.snapshot_id)?;
            if split.payload_version != ICEBERG_PAYLOAD_VERSION {
                return Err(FlussLakeError::IncompatibleSplitVersion(format!(
                    "Iceberg requires V{ICEBERG_PAYLOAD_VERSION} lake task payloads"
                )));
            }
            let file: IcebergFile = serde_json::from_slice(&split.payload).map_err(|error| {
                FlussLakeError::PlanningFailed(format!("failed to decode Iceberg task: {error}"))
            })?;
            let task = file.into_task(&snapshot, field_ids.clone())?;
            let (partition, bucket) = file_layout(&task, info)?;
            if partition != split.partition || bucket != (split.bucket_id, split.bucket_count) {
                return Err(FlussLakeError::PlanningFailed(
                    "Iceberg payload layout does not match its envelope".into(),
                ));
            }
            Ok(task)
        })
        .collect::<Result<Vec<_>>>()?;
    let runtime = Runtime::try_current()
        .map_err(|error| iceberg_error("resolve the Iceberg reader runtime", error))?;
    // The executor applies the filter. Inside a file, iceberg-rust 0.11 can drop matching rows:
    // it treats a partition column that the file does not repeat as null, and misreads some
    // statistics (apache/iceberg-rust#3617 and #3618).
    //
    // The engine schedules splits, so parallelism inside one would only add memory.
    let batches = ArrowReaderBuilder::new(snapshot.table.file_io().clone(), runtime)
        .with_data_file_concurrency_limit(1)
        .build()
        .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())
        .map_err(|error| iceberg_error("read Iceberg data files", error))?
        .stream();
    Ok(Box::pin(batches.map(move |batch| {
        let mut batch = batch.map_err(|error| iceberg_error("read Iceberg data file", error))?;
        batch.remove_column(file_column);
        let batch = arrow_bridge::import_batch(&batch).map_err(|error| {
            FlussLakeError::Internal(format!("failed to import Iceberg batch: {error}"))
        })?;
        projection.normalize(batch)
    })))
}

/// Whether an Iceberg type is what Fluss tiering writes for a Fluss type.
fn types_match(lake: &Type, fluss: &DataType) -> bool {
    use PrimitiveType as Lake;
    match (lake, fluss) {
        (Type::Primitive(lake), fluss) => match (lake, fluss) {
            (Lake::Boolean, DataType::Boolean(_))
            | (Lake::Int, DataType::TinyInt(_) | DataType::SmallInt(_) | DataType::Int(_))
            | (Lake::Long, DataType::BigInt(_))
            | (Lake::Float, DataType::Float(_))
            | (Lake::Double, DataType::Double(_))
            | (Lake::Date, DataType::Date(_))
            | (Lake::Time, DataType::Time(_))
            | (Lake::Timestamp, DataType::Timestamp(_))
            | (Lake::Timestamptz, DataType::TimestampLTz(_))
            | (Lake::String, DataType::Char(_) | DataType::String(_))
            | (Lake::Binary, DataType::Binary(_) | DataType::Bytes(_)) => true,
            (Lake::Decimal { precision, scale }, DataType::Decimal(fluss)) => {
                (*precision, *scale) == (fluss.precision(), fluss.scale())
            }
            _ => false,
        },
        (Type::List(lake), DataType::Array(fluss)) => {
            types_match(&lake.element_field.field_type, fluss.get_element_type())
        }
        (Type::Map(lake), DataType::Map(fluss)) => {
            types_match(&lake.key_field.field_type, fluss.key_type())
                && types_match(&lake.value_field.field_type, fluss.value_type())
        }
        (Type::Struct(lake), DataType::Row(fluss)) => {
            lake.fields().len() == fluss.fields().len()
                && lake
                    .fields()
                    .iter()
                    .zip(fluss.fields())
                    .all(|(lake, fluss)| {
                        lake.name == fluss.name()
                            && types_match(&lake.field_type, fluss.data_type())
                    })
        }
        _ => false,
    }
}

/// Converts a predicate to one that keeps every matching row, or `None` if it cannot prune.
///
/// The executor applies the exact predicate afterwards, so anything that Iceberg might
/// evaluate differently is dropped: floats (NaN and signed zero), decimals and binary.
fn to_iceberg_predicate(predicate: &BoundPredicate, schema: &SchemaRef) -> Option<Predicate> {
    match predicate {
        BoundPredicate::AlwaysTrue => None,
        BoundPredicate::Compound { function, children } => {
            let converted = children
                .iter()
                .map(|child| to_iceberg_predicate(child, schema));
            match function {
                // Dropping a conjunct only broadens the candidate set. Dropping
                // an OR branch could instead discard matching rows.
                CompoundFunction::And => converted.flatten().reduce(Predicate::and),
                CompoundFunction::Or => converted
                    .collect::<Option<Vec<_>>>()?
                    .into_iter()
                    .reduce(Predicate::or),
            }
        }
        BoundPredicate::Leaf {
            field_name,
            function,
            literals,
            ..
        } => {
            let field = Reference::new(field_name);
            let first = || literals.first().and_then(to_iceberg_datum);
            let converted = match function {
                LeafFunction::IsNull => field.is_null(),
                LeafFunction::IsNotNull => field.is_not_null(),
                LeafFunction::Equal => field.equal_to(first()?),
                LeafFunction::LessThan => field.less_than(first()?),
                LeafFunction::LessOrEqual => field.less_than_or_equal_to(first()?),
                LeafFunction::GreaterThan => field.greater_than(first()?),
                LeafFunction::GreaterOrEqual => field.greater_than_or_equal_to(first()?),
                LeafFunction::StartsWith => field.starts_with(first()?),
                LeafFunction::In => field.is_in(
                    literals
                        .iter()
                        .filter(|literal| !literal.is_null())
                        .map(to_iceberg_datum)
                        .collect::<Option<Vec<_>>>()?,
                ),
                LeafFunction::NotEqual
                | LeafFunction::NotIn
                | LeafFunction::EndsWith
                | LeafFunction::Contains => return None,
            };
            // The snapshot can lack a column added later, and Iceberg refuses some types.
            converted.bind(schema.clone(), true).ok()?;
            Some(converted)
        }
    }
}

fn to_iceberg_datum(literal: &Literal) -> Option<Datum> {
    // Iceberg stores microseconds. Truncating a finer bound could exclude its own rows.
    let micros = |millis: i64, nanos: i32| {
        (nanos % 1_000 == 0)
            .then(|| {
                millis
                    .checked_mul(1_000)?
                    .checked_add(i64::from(nanos / 1_000))
            })
            .flatten()
    };
    Some(match literal {
        Literal::Bool(value) => Datum::bool(*value),
        Literal::Int8(value) => Datum::int(*value),
        Literal::Int16(value) => Datum::int(*value),
        Literal::Int32(value) => Datum::int(*value),
        Literal::Int64(value) => Datum::long(*value),
        Literal::String(value) => Datum::string(value),
        Literal::Date(days) => Datum::date(*days),
        Literal::Time(millis) => Datum::time_micros(i64::from(*millis) * 1_000).ok()?,
        Literal::TimestampNtz(value) => Datum::timestamp_micros(micros(
            value.get_millisecond(),
            value.get_nano_of_millisecond(),
        )?),
        Literal::TimestampLtz(value) => Datum::timestamptz_micros(micros(
            value.get_epoch_millisecond(),
            value.get_nano_of_millisecond(),
        )?),
        Literal::Null
        | Literal::Float32(_)
        | Literal::Float64(_)
        | Literal::Bytes(_)
        | Literal::Decimal(_) => return None,
    })
}

type FailureKind = fn(String) -> FlussLakeError;

/// Classifies an Iceberg failure by its first typed cause; message text is not stable.
fn iceberg_error(action: &str, error: iceberg::Error) -> FlussLakeError {
    let causes = || {
        std::iter::successors(Some(&error as &(dyn Error + 'static)), |&cause| {
            cause.source()
        })
    };
    let kind = causes()
        .find_map(iceberg_failure_kind)
        .unwrap_or(FlussLakeError::Internal);
    // iceberg-rust quotes a response that it cannot parse, with any credentials in it.
    match causes().find(|cause| cause.is::<serde_json::Error>()) {
        Some(cause) => kind(format!("failed to {action}: {}: {cause}", error.message())),
        None => kind(error_message(action, &error)),
    }
}

fn iceberg_failure_kind(cause: &(dyn Error + 'static)) -> Option<FailureKind> {
    if cause
        .downcast_ref::<reqwest::Error>()
        .is_some_and(|error| error.is_connect() || error.is_timeout() || error.is_request())
    {
        return Some(FlussLakeError::ConnectionError);
    }
    if let Some(error) = cause.downcast_ref::<opendal_058::Error>() {
        return Some(match error.kind() {
            opendal_058::ErrorKind::NotFound => FlussLakeError::DataUnavailable,
            _ => FlussLakeError::ConnectionError,
        });
    }
    match cause.downcast_ref::<iceberg::Error>()?.kind() {
        ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => {
            Some(FlussLakeError::DataUnavailable)
        }
        ErrorKind::FeatureUnsupported => Some(FlussLakeError::NotLakeReadable),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluss::metadata::{DataTypes, RowType, Schema};
    use fluss::predicate::{Predicate as FlussPredicate, col};
    use fluss::row::TimestampNtz;
    use iceberg::spec::NestedField;

    fn table_info(properties: &[(&str, &str)]) -> TableInfo {
        TableInfo::new(
            TablePath::new("fluss", "orders"),
            7,
            1,
            Schema::builder()
                .column("id", DataTypes::int())
                .build()
                .unwrap(),
            vec![],
            Vec::<String>::new().into(),
            1,
            properties
                .iter()
                .map(|(key, value)| (format!("{ICEBERG_PROPERTY_PREFIX}{key}"), value.to_string()))
                .collect(),
            HashMap::new(),
            None,
            0,
            0,
        )
    }

    fn resolve(properties: &[(&str, &str)]) -> Result<IcebergCatalogOptions> {
        IcebergCatalogOptions::resolve(&table_info(properties), &HashMap::new())
    }

    #[test]
    fn only_rest_catalogs_with_a_uri_are_accepted() {
        let uri = ("uri", "http://catalog/");
        for accepted in [
            [uri, ("type", "REST")],
            [uri, ("catalog-impl", REST_CATALOG_IMPL)],
        ] {
            resolve(&accepted).unwrap();
        }
        let jdbc = ("catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog");
        for rejected in [
            vec![uri],
            vec![uri, ("type", "hive")],
            vec![uri, jdbc],
            vec![uri, jdbc, ("type", "rest")],
        ] {
            assert!(matches!(
                resolve(&rejected),
                Err(FlussLakeError::NotLakeReadable(_))
            ));
        }
        assert!(matches!(
            resolve(&[("type", "rest")]),
            Err(FlussLakeError::PlanningFailed(_))
        ));
    }

    #[test]
    fn overrides_replace_table_properties() {
        let info = table_info(&[
            ("type", "rest"),
            ("uri", "http://internal"),
            ("prefix", "p"),
        ]);
        let overrides = HashMap::from([
            ("uri".to_string(), "http://external".to_string()),
            (
                "table.datalake.iceberg.token".to_string(),
                "secret".to_string(),
            ),
            (
                "table.datalake.paimon.warehouse".to_string(),
                "other".to_string(),
            ),
        ]);
        let options = IcebergCatalogOptions::resolve(&info, &overrides).unwrap();
        assert_eq!(
            options.identity(),
            [Some("http://external"), None, Some("p")]
        );
        assert_eq!(options.0["token"], "secret");
        assert_eq!(options.0["prefix"], "p");
        assert_eq!(options.0.len(), 4);
    }

    #[test]
    fn a_client_cannot_hide_that_the_catalog_plans_scans() {
        let options = |mode| {
            resolve(&[
                ("type", "rest"),
                ("uri", "http://catalog"),
                (SCAN_PLANNING_MODE, mode),
            ])
            .unwrap()
        };
        assert!(!options("client").0.contains_key(SCAN_PLANNING_MODE));
        assert_eq!(options("server").0[SCAN_PLANNING_MODE], "server");
    }

    fn predicate_fixture() -> (RowType, SchemaRef) {
        let columns = [
            ("i", PrimitiveType::Int, DataTypes::int()),
            ("s", PrimitiveType::String, DataTypes::string()),
            (
                "t",
                PrimitiveType::Timestamp,
                DataTypes::timestamp_with_precision(9),
            ),
            ("f", PrimitiveType::Double, DataTypes::double()),
            ("b", PrimitiveType::Binary, DataTypes::bytes()),
            (
                "d",
                PrimitiveType::Decimal {
                    precision: 5,
                    scale: 2,
                },
                DataTypes::decimal(5, 2),
            ),
        ];
        let lake = iceberg::spec::Schema::builder()
            .with_fields((1..).zip(&columns).map(|(id, (name, ty, _))| {
                NestedField::optional(id, *name, Type::Primitive(ty.clone())).into()
            }))
            .build()
            .unwrap();
        let mut fields: Vec<_> = columns
            .into_iter()
            .map(|(name, _, ty)| DataTypes::field(name, ty))
            .collect();
        // Added to Fluss after the snapshot was written.
        fields.push(DataTypes::field("added", DataTypes::int()));
        (RowType::new(fields), Arc::new(lake))
    }

    #[test]
    fn predicates_convert_only_when_no_matching_row_can_be_lost() {
        let (row_type, schema) = predicate_fixture();
        let convert = |predicate: &FlussPredicate| {
            let bound = BoundPredicate::bind(Some(predicate), &row_type).unwrap();
            to_iceberg_predicate(&bound, &schema).map(|converted| converted.to_string())
        };
        let ts = |nanos| TimestampNtz::from_millis_nanos(1, nanos).unwrap();
        let one = || col("i").eq(1_i32);
        for (predicate, expected) in [
            (one(), Some("i = 1")),
            (col("s").starts_with("a"), Some(r#"s STARTS WITH "a""#)),
            (col("s").is_null(), Some("s IS NULL")),
            (one().and(col("s").contains("a")), Some("i = 1")),
            (one().or(col("s").contains("a")), None),
            (one().or(col("s").eq("a")), Some(r#"(i = 1) OR (s = "a")"#)),
            (
                col("t").eq(ts(2_000)),
                Some("t = 1970-01-01 00:00:00.001002"),
            ),
            (col("t").gt(ts(2_001)), None),
            (col("i").ne(1_i32), None),
            (col("f").eq(1.0_f64), None),
            (col("b").eq(b"a".to_vec()), None),
            (col("d").gt(1_i32), None),
            (col("added").is_null(), None),
        ] {
            assert_eq!(convert(&predicate).as_deref(), expected, "{predicate:?}");
        }
    }

    #[test]
    fn membership_ignores_nulls_and_an_empty_set_matches_nothing() {
        let (row_type, schema) = predicate_fixture();
        let convert = |literals| {
            let predicate = FlussPredicate::Leaf {
                field: "i".into(),
                function: LeafFunction::In,
                literals,
            };
            let bound = BoundPredicate::bind(Some(&predicate), &row_type).unwrap();
            to_iceberg_predicate(&bound, &schema).unwrap()
        };
        assert_eq!(
            convert(vec![Literal::Int32(1), Literal::Null]).to_string(),
            "i IN (1)"
        );
        assert_eq!(
            convert(vec![Literal::Null])
                .bind(schema.clone(), true)
                .unwrap(),
            iceberg::expr::BoundPredicate::AlwaysFalse
        );
    }

    #[test]
    fn lake_types_must_be_what_tiering_writes() {
        let lake = |ty| Type::Primitive(ty);
        for (lake, fluss, expected) in [
            (lake(PrimitiveType::Int), DataTypes::smallint(), true),
            (lake(PrimitiveType::Long), DataTypes::int(), false),
            (
                lake(PrimitiveType::Timestamp),
                DataTypes::timestamp_ltz(),
                false,
            ),
            (
                lake(PrimitiveType::TimestampNs),
                DataTypes::timestamp(),
                false,
            ),
            (lake(PrimitiveType::Uuid), DataTypes::binary(16), false),
            (
                lake(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2,
                }),
                DataTypes::decimal(10, 3),
                false,
            ),
        ] {
            assert_eq!(types_match(&lake, &fluss), expected, "{lake} as {fluss}");
        }
        let row = |name| {
            Type::Struct(iceberg::spec::StructType::new(vec![
                NestedField::optional(9, name, lake(PrimitiveType::Int)).into(),
            ]))
        };
        let fluss = DataTypes::row(vec![DataTypes::field("x", DataTypes::int())]);
        assert!(types_match(&row("x"), &fluss));
        assert!(!types_match(&row("y"), &fluss));
    }

    #[test]
    fn failures_are_classified_by_typed_cause() {
        let storage = |kind| {
            // The reader wraps storage failures in its own errors.
            iceberg::Error::new(ErrorKind::Unexpected, "read file").with_source(
                iceberg::Error::new(ErrorKind::Unexpected, "io")
                    .with_source(opendal_058::Error::new(kind, "request")),
            )
        };
        let error = |kind| iceberg::Error::new(kind, "failure");
        let cases: Vec<(iceberg::Error, FailureKind)> = vec![
            (
                storage(opendal_058::ErrorKind::NotFound),
                FlussLakeError::DataUnavailable,
            ),
            (
                storage(opendal_058::ErrorKind::RateLimited),
                FlussLakeError::ConnectionError,
            ),
            (
                error(ErrorKind::TableNotFound),
                FlussLakeError::DataUnavailable,
            ),
            (
                error(ErrorKind::FeatureUnsupported),
                FlussLakeError::NotLakeReadable,
            ),
            (error(ErrorKind::DataInvalid), FlussLakeError::Internal),
        ];
        for (error, expected) in cases {
            assert_eq!(
                std::mem::discriminant(&iceberg_error("read", error)),
                std::mem::discriminant(&expected(String::new()))
            );
        }
    }

    #[test]
    fn unparsable_catalog_responses_are_not_quoted() {
        let response = r#"{"config": {"s3.secret-access-key": "secret"}}"#;
        let cause = serde_json::from_str::<i32>(response).unwrap_err();
        let error = iceberg::Error::new(ErrorKind::Unexpected, "cannot parse response")
            .with_context("json", response)
            .with_source(cause);
        assert!(error.to_string().contains("secret"));
        let message = iceberg_error("open Iceberg table", error).to_string();
        assert!(message.contains("cannot parse response"), "{message}");
        assert!(!message.contains("secret"), "{message}");
    }
}
