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

use crate::async_nif;
use crate::atoms::to_nif_err;
use crate::connection::ConnectionResource;
use crate::schema::{DataType, NifSchema, TableDescriptorResource, to_fluss_type};
use fluss::client::{FlussAdmin, Metadata};
use fluss::error::Error;
use fluss::metadata::{
    AddColumn, AlterConfig, AlterConfigOpType, AlterTableChanges, ColumnPositionType,
    DatabaseDescriptor, DatabaseInfo, DropColumn, JsonSerde, ModifyColumn, PartitionInfo,
    PartitionSpec, RenameColumn, ResolvedPartitionSpec, SchemaInfo, TableInfo, TablePath,
};
use fluss::rpc::message::OffsetSpec;
use fluss::{ServerNode, ServerType};
use rustler::{Env, NifMap, NifStruct, NifTaggedEnum, NifUnitEnum, ResourceArc, Term};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(NifUnitEnum)]
pub enum NifServerType {
    TabletServer,
    CoordinatorServer,
    Unknown,
}

#[derive(NifStruct)]
#[module = "Fluss.ServerNode"]
pub struct NifServerNode {
    pub id: i32,
    pub uid: String,
    pub host: String,
    pub port: u32,
    pub server_type: NifServerType,
}

impl NifServerNode {
    pub fn from_core(node: &ServerNode) -> Self {
        Self {
            id: node.id(),
            uid: node.uid().to_string(),
            host: node.host().to_string(),
            port: node.port(),
            server_type: match node.server_type() {
                ServerType::TabletServer => NifServerType::TabletServer,
                ServerType::CoordinatorServer => NifServerType::CoordinatorServer,
                ServerType::Unknown => NifServerType::Unknown,
            },
        }
    }
}

#[derive(NifUnitEnum)]
enum NifServerTag {
    PermanentOffline,
    TemporaryOffline,
}

#[derive(NifMap)]
struct NifDescribedServer {
    node: NifServerNode,
    rack: Option<String>,
    server_tag: Option<NifServerTag>,
    software_version: Option<String>,
}

impl From<fluss::metadata::DescribedServer> for NifDescribedServer {
    fn from(s: fluss::metadata::DescribedServer) -> Self {
        use fluss::metadata::ServerTag;
        Self {
            node: NifServerNode::from_core(&s.node),
            rack: s.rack,
            server_tag: s.server_tag.map(|tag| match tag {
                ServerTag::PermanentOffline => NifServerTag::PermanentOffline,
                ServerTag::TemporaryOffline => NifServerTag::TemporaryOffline,
            }),
            software_version: s.software_version,
        }
    }
}

#[derive(NifMap)]
struct NifTabletServerLoad {
    num_replicas: i32,
    in_sync_replicas: i32,
    num_leader_replicas: i32,
    active_leader_replicas: i32,
    leaderless_replicas: i32,
}

impl From<fluss::metadata::TabletServerLoad> for NifTabletServerLoad {
    fn from(load: fluss::metadata::TabletServerLoad) -> Self {
        Self {
            num_replicas: load.num_replicas,
            in_sync_replicas: load.in_sync_replicas,
            num_leader_replicas: load.num_leader_replicas,
            active_leader_replicas: load.active_leader_replicas,
            leaderless_replicas: load.leaderless_replicas,
        }
    }
}

#[derive(NifStruct)]
#[module = "Fluss.ClusterDescription"]
struct NifClusterDescription {
    coordinator_server: Option<NifDescribedServer>,
    coordinator_standbys: Vec<NifDescribedServer>,
    tablet_servers: HashMap<i32, NifDescribedServer>,
    tablet_server_loads: HashMap<i32, NifTabletServerLoad>,
}

#[derive(NifStruct)]
#[module = "Fluss.DatabaseDescriptor"]
pub struct NifDatabaseDescriptor {
    pub comment: Option<String>,
    pub custom_properties: HashMap<String, String>,
}

impl NifDatabaseDescriptor {
    pub fn from_core(desc: &DatabaseDescriptor) -> Self {
        Self {
            comment: desc.comment().map(String::from),
            custom_properties: desc.custom_properties().clone(),
        }
    }

    pub fn to_core(&self) -> DatabaseDescriptor {
        let mut desc = DatabaseDescriptor::builder();
        if let Some(comment) = &self.comment {
            desc = desc.comment(comment);
        }

        desc.custom_properties(self.custom_properties.clone())
            .build()
    }
}

#[derive(NifStruct)]
#[module = "Fluss.DatabaseInfo"]
pub struct NifDatabaseInfo {
    pub database_name: String,
    pub descriptor: NifDatabaseDescriptor,
    pub created_time: i64,
    pub modified_time: i64,
}

impl NifDatabaseInfo {
    pub fn from_core(info: &DatabaseInfo) -> Self {
        Self {
            database_name: info.database_name().to_string(),
            descriptor: NifDatabaseDescriptor::from_core(info.database_descriptor()),
            created_time: info.created_time(),
            modified_time: info.modified_time(),
        }
    }
}

#[derive(NifStruct)]
#[module = "Fluss.TableInfo"]
pub struct NifTableInfo {
    pub database_name: String,
    pub table_name: String,
    pub table_id: i64,
    pub schema_id: i32,
    pub schema: NifSchema,
    pub num_buckets: i32,
    pub has_primary_key: bool,
    pub primary_keys: Vec<String>,
    pub physical_primary_keys: Vec<String>,
    pub bucket_keys: Vec<String>,
    pub has_bucket_key: bool,
    pub is_default_bucket_key: bool,
    pub is_partitioned: bool,
    pub is_auto_partitioned: bool,
    pub partition_keys: Vec<String>,
    pub comment: Option<String>,
    pub properties: HashMap<String, String>,
    pub custom_properties: HashMap<String, String>,
    pub created_time: i64,
    pub modified_time: i64,
}

impl NifTableInfo {
    pub fn from_core(info: &TableInfo) -> Result<Self, Error> {
        let table_path: &TablePath = info.get_table_path();

        Ok(Self {
            database_name: table_path.database().to_string(),
            table_name: table_path.table().to_string(),
            table_id: info.get_table_id(),
            schema_id: info.get_schema_id(),
            schema: NifSchema::from_core(info.get_schema())?,
            num_buckets: info.get_num_buckets(),
            has_primary_key: info.has_primary_key(),
            primary_keys: info.get_primary_keys().to_vec(),
            physical_primary_keys: info.get_physical_primary_keys().to_vec(),
            bucket_keys: info.get_bucket_keys().to_vec(),
            has_bucket_key: info.has_bucket_key(),
            is_default_bucket_key: info.is_default_bucket_key(),
            is_partitioned: info.is_partitioned(),
            is_auto_partitioned: info.is_auto_partitioned(),
            partition_keys: info.get_partition_keys().to_vec(),
            comment: info.get_comment().map(String::from),
            properties: info.get_properties().clone(),
            custom_properties: info.get_custom_properties().clone(),
            created_time: info.get_created_time(),
            modified_time: info.get_modified_time(),
        })
    }
}

// Options arrive validated, with every key present, from `Fluss.Admin`. One struct per
// function, so each can gain options independently.

#[derive(NifMap)]
pub struct CreateDatabaseOpts {
    ignore_if_exists: bool,
}

#[derive(NifMap)]
pub struct DropDatabaseOpts {
    ignore_if_not_exists: bool,
    cascade: bool,
}

#[derive(NifMap)]
pub struct CreateTableOpts {
    ignore_if_exists: bool,
}

#[derive(NifMap)]
pub struct DropTableOpts {
    ignore_if_not_exists: bool,
}

#[derive(NifMap)]
pub struct CreatePartitionOpts {
    ignore_if_exists: bool,
}

#[derive(NifMap)]
pub struct DropPartitionOpts {
    ignore_if_not_exists: bool,
}

#[derive(NifMap)]
pub struct AlterTableOpts {
    ignore_if_not_exists: bool,
}

#[derive(NifMap)]
pub struct AlterDatabaseOpts {
    ignore_if_not_exists: bool,
}

pub struct AdminResource {
    pub inner: Arc<FlussAdmin>,
    /// The connection's metadata cache, for partition keys.
    metadata: Arc<Metadata>,
}

impl std::panic::RefUnwindSafe for AdminResource {}

#[rustler::resource_impl]
impl rustler::Resource for AdminResource {}

#[rustler::nif]
fn admin_new(
    conn: ResourceArc<ConnectionResource>,
) -> Result<ResourceArc<AdminResource>, rustler::Error> {
    let inner = conn.inner.get_admin().map_err(to_nif_err)?;
    let metadata = conn.inner.get_metadata();
    Ok(ResourceArc::new(AdminResource { inner, metadata }))
}

#[rustler::nif]
fn admin_describe_cluster<'a>(env: Env<'a>, admin: ResourceArc<AdminResource>) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let d = admin
            .inner
            .describe_cluster()
            .await
            .map_err(|err| match err {
                Error::UnsupportedVersion { message } => fluss::rpc::FlussError::UnsupportedVersion
                    .to_api_error(Some(message))
                    .into(),
                err => err,
            })?;
        Ok(NifClusterDescription {
            coordinator_server: d.coordinator_server.map(Into::into),
            coordinator_standbys: d.coordinator_standbys.into_iter().map(Into::into).collect(),
            tablet_servers: d
                .tablet_servers
                .into_iter()
                .map(|(id, s)| (id, s.into()))
                .collect(),
            tablet_server_loads: d
                .tablet_server_loads
                .into_iter()
                .map(|(id, load)| (id, load.into()))
                .collect(),
        })
    })
}

#[rustler::nif]
fn admin_get_server_nodes<'a>(env: Env<'a>, admin: ResourceArc<AdminResource>) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let nodes: Vec<ServerNode> = admin.inner.get_server_nodes().await?;
        let wrapped: Vec<NifServerNode> = nodes.iter().map(NifServerNode::from_core).collect();
        Ok(wrapped)
    })
}

#[rustler::nif]
fn admin_create_database<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    descriptor: NifDatabaseDescriptor,
    opts: CreateDatabaseOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        admin
            .inner
            .create_database(
                &database_name,
                Some(&descriptor.to_core()),
                opts.ignore_if_exists,
            )
            .await
    })
}

#[rustler::nif]
fn admin_get_database_info<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let info: DatabaseInfo = admin.inner.get_database_info(&database_name).await?;
        Ok(NifDatabaseInfo::from_core(&info))
    })
}

#[rustler::nif]
fn admin_drop_database<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    opts: DropDatabaseOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        admin
            .inner
            .drop_database(&database_name, opts.ignore_if_not_exists, opts.cascade)
            .await
    })
}

/// Built by `Fluss.Admin`: a `nil` comment is already sent as `""`.
#[derive(NifTaggedEnum)]
pub enum NifDatabaseChange {
    SetProperty(String, String),
    ResetProperty(String),
    SetComment(String),
}

#[rustler::nif]
fn admin_alter_database<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    changes: Vec<NifDatabaseChange>,
    opts: AlterDatabaseOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        let mut config_changes = Vec::new();
        let mut comment = None;
        for change in changes {
            match change {
                NifDatabaseChange::SetProperty(key, value) => {
                    config_changes.push(AlterConfig::new(key, Some(value), AlterConfigOpType::Set))
                }
                NifDatabaseChange::ResetProperty(key) => {
                    config_changes.push(AlterConfig::new(key, None, AlterConfigOpType::Delete))
                }
                NifDatabaseChange::SetComment(new_comment) => comment = Some(new_comment),
            }
        }
        admin
            .inner
            .alter_database(
                &database_name,
                config_changes,
                comment.as_deref(),
                opts.ignore_if_not_exists,
            )
            .await
    })
}

#[rustler::nif]
fn admin_list_databases<'a>(env: Env<'a>, admin: ResourceArc<AdminResource>) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move { admin.inner.list_databases().await })
}

#[rustler::nif]
fn admin_database_exists<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        admin.inner.database_exists(&database_name).await
    })
}

#[rustler::nif]
fn admin_create_table<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    descriptor: ResourceArc<TableDescriptorResource>,
    opts: CreateTableOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        admin
            .inner
            .create_table(&path, &descriptor.inner, opts.ignore_if_exists)
            .await
    })
}

#[rustler::nif]
fn admin_drop_table<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    opts: DropTableOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        admin
            .inner
            .drop_table(&path, opts.ignore_if_not_exists)
            .await
    })
}

/// Built by `Fluss.Admin`: types are valid, `nil` means "no change" (a `nil` modify comment is
/// already sent as `""`), and there is at most one bucket count.
#[derive(NifTaggedEnum)]
pub enum NifTableChange {
    AddColumn(String, DataType, Option<String>),
    DropColumn(String),
    RenameColumn(String, String),
    ModifyColumn(String, DataType, Option<String>),
    SetProperty(String, String),
    ResetProperty(String),
    SetBucketCount(i32),
}

fn type_json(data_type: &DataType) -> Result<Vec<u8>, Error> {
    Ok(to_fluss_type(data_type)
        .serialize_json()?
        .to_string()
        .into_bytes())
}

fn to_alter_table_changes(changes: Vec<NifTableChange>) -> Result<AlterTableChanges, Error> {
    let mut result = AlterTableChanges::default();
    for change in changes {
        match change {
            NifTableChange::AddColumn(column_name, data_type, comment) => {
                result.add_columns.push(AddColumn {
                    column_name,
                    data_type_json: type_json(&data_type)?,
                    comment,
                    position: ColumnPositionType::Last,
                })
            }
            NifTableChange::DropColumn(column_name) => {
                result.drop_columns.push(DropColumn { column_name })
            }
            NifTableChange::RenameColumn(old_column_name, new_column_name) => {
                result.rename_columns.push(RenameColumn {
                    old_column_name,
                    new_column_name,
                })
            }
            NifTableChange::ModifyColumn(column_name, data_type, comment) => {
                result.modify_columns.push(ModifyColumn {
                    column_name,
                    data_type_json: Some(type_json(&data_type)?),
                    comment,
                    position: None,
                })
            }
            NifTableChange::SetProperty(key, value) => result
                .config_changes
                .push(AlterConfig::new(key, Some(value), AlterConfigOpType::Set)),
            NifTableChange::ResetProperty(key) => {
                result
                    .config_changes
                    .push(AlterConfig::new(key, None, AlterConfigOpType::Delete))
            }
            NifTableChange::SetBucketCount(count) => result.new_bucket_count = Some(count),
        }
    }
    Ok(result)
}

#[rustler::nif]
fn admin_alter_table<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    changes: Vec<NifTableChange>,
    opts: AlterTableOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        let changes = to_alter_table_changes(changes)?;
        admin
            .inner
            .alter_table(&path, opts.ignore_if_not_exists, changes)
            .await
    })
}

#[rustler::nif]
fn admin_list_tables<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
) -> Term<'a> {
    async_nif::spawn_task_with_result(
        env,
        async move { admin.inner.list_tables(&database_name).await },
    )
}

#[rustler::nif]
fn admin_table_exists<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let table_path = TablePath::new(database_name, table_name);
        admin.inner.table_exists(&table_path).await
    })
}

#[rustler::nif]
fn admin_get_table_info<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let table_path = TablePath::new(database_name, table_name);
        let table_info = admin.inner.get_table_info(&table_path).await?;
        NifTableInfo::from_core(&table_info)
    })
}

#[derive(NifStruct)]
#[module = "Fluss.PartitionInfo"]
pub struct NifPartitionInfo {
    pub partition_id: i64,
    pub partition_name: String,
    pub partition_spec: HashMap<String, String>,
    pub bucket_count: i32,
}

impl NifPartitionInfo {
    pub fn from_core(info: &PartitionInfo) -> Self {
        Self {
            partition_id: info.get_partition_id(),
            partition_name: info.get_partition_name(),
            partition_spec: info.get_partition_spec().get_spec_map().clone(),
            bucket_count: info.get_bucket_count(),
        }
    }
}

// Specs arrive validated, with string keys, from `Fluss.Admin`.

#[rustler::nif]
fn admin_create_partition<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    spec: HashMap<String, String>,
    opts: CreatePartitionOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        admin
            .inner
            .create_partition(&path, &PartitionSpec::new(spec), opts.ignore_if_exists)
            .await
    })
}

#[rustler::nif]
fn admin_drop_partition<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    spec: HashMap<String, String>,
    opts: DropPartitionOpts,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        admin
            .inner
            .drop_partition(&path, &PartitionSpec::new(spec), opts.ignore_if_not_exists)
            .await
    })
}

#[rustler::nif]
fn admin_list_partition_infos<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    spec: Option<HashMap<String, String>>,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        let spec = spec.map(PartitionSpec::new);
        let infos = admin
            .inner
            .list_partition_infos_with_spec(&path, spec.as_ref())
            .await?;
        Ok(infos
            .iter()
            .map(NifPartitionInfo::from_core)
            .collect::<Vec<_>>())
    })
}

#[derive(NifStruct)]
#[module = "Fluss.SchemaInfo"]
pub struct NifSchemaInfo {
    pub schema: NifSchema,
    pub schema_id: i32,
}

impl NifSchemaInfo {
    pub fn from_core(info: &SchemaInfo) -> Result<Self, Error> {
        Ok(Self {
            schema: NifSchema::from_core(info.schema())?,
            schema_id: info.schema_id(),
        })
    }
}

#[rustler::nif]
fn admin_get_table_schema<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    schema_id: Option<i32>,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let table_path = TablePath::new(database_name, table_name);
        let schema_info = admin.inner.get_table_schema(&table_path, schema_id).await?;
        NifSchemaInfo::from_core(&schema_info)
    })
}

/// `:earliest | :latest | {:timestamp, milliseconds}`; `Fluss.Admin` validates it first.
#[derive(NifTaggedEnum)]
pub enum NifOffsetSpec {
    Earliest,
    Latest,
    Timestamp(i64),
}

impl From<NifOffsetSpec> for OffsetSpec {
    fn from(spec: NifOffsetSpec) -> Self {
        match spec {
            NifOffsetSpec::Earliest => OffsetSpec::Earliest,
            NifOffsetSpec::Latest => OffsetSpec::Latest,
            NifOffsetSpec::Timestamp(milliseconds) => OffsetSpec::Timestamp(milliseconds),
        }
    }
}

#[rustler::nif]
fn admin_list_offsets<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    bucket_ids: Vec<i32>,
    spec: NifOffsetSpec,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        admin
            .inner
            .list_offsets(&path, &bucket_ids, spec.into())
            .await
    })
}

/// `{:name, name}` or `{:spec, %{column => value}}`; built by `Fluss.Admin`.
#[derive(NifTaggedEnum)]
pub enum NifPartition {
    Name(String),
    Spec(HashMap<String, String>),
}

/// Core takes the partition name: values joined in partition-key order. The keys are
/// refreshed on each call, as the table may have been re-created. Core fills a missing key
/// with `""`, so the key set is checked here (a non-partitioned table has no keys).
async fn partition_name(
    metadata: &Metadata,
    path: &TablePath,
    partition: NifPartition,
) -> Result<String, Error> {
    let spec = match partition {
        NifPartition::Name(name) => return Ok(name),
        NifPartition::Spec(spec) => spec,
    };

    metadata.update_table_metadata(path).await?;
    let keys = metadata
        .get_cluster()
        .get_table(path)?
        .get_partition_keys()
        .clone();

    if spec.len() != keys.len() || !keys.iter().all(|key| spec.contains_key(key)) {
        let mut given: Vec<&String> = spec.keys().collect();
        given.sort();
        return Err(Error::invalid_partition(format!(
            "expected partition columns {keys:?}, got {given:?}"
        )));
    }

    let spec = PartitionSpec::new(spec);
    Ok(ResolvedPartitionSpec::from_partition_spec(keys, &spec).get_partition_name())
}

#[rustler::nif]
fn admin_list_partition_offsets<'a>(
    env: Env<'a>,
    admin: ResourceArc<AdminResource>,
    database_name: String,
    table_name: String,
    partition: NifPartition,
    bucket_ids: Vec<i32>,
    spec: NifOffsetSpec,
) -> Term<'a> {
    async_nif::spawn_task_with_result(env, async move {
        let path = TablePath::new(&database_name, &table_name);
        let name = partition_name(&admin.metadata, &path, partition).await?;
        admin
            .inner
            .list_partition_offsets(&path, &name, &bucket_ids, spec.into())
            .await
    })
}
