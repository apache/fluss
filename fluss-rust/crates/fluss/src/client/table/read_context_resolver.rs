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

//! Per-schema `ReadContext` cache for schema evolution support.
//!
//! In DYNAMIC mode (no projection), records are returned with their write-time
//! schema: old-schema batches return fewer columns, new-schema batches return
//! more columns.
//!
//! When projection is active, the schema is pinned at scanner creation time
//! for output. Server-projected batches contain only the selected fields that
//! existed at write time, while remote batches contain the full write schema.
//!
//! When fixed-schema mode is active, batches are still decoded with their
//! write-time schema and then aligned to the scanner creation schema.

use crate::client::ClientSchemaGetter;
use crate::error::{Error, Result};
use crate::metadata::{RowType, Schema, index_mapping};
use crate::record::{ReadContext, to_arrow_schema};
use arrow_schema::SchemaRef;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

/// Resolves `ReadContext` per schema version to support schema evolution.
pub(crate) struct ReadContextResolver {
    pub(super) variant_projection: Option<crate::record::VariantProjection>,
    /// Schema ID at scanner creation time.
    initial_schema_id: i16,
    compacted: bool,
    /// ReadContexts keyed by schema_id. Contains both local and remote contexts.
    contexts: RwLock<HashMap<i16, ResolvedContexts>>,
    /// When Some, projection is active and schema is pinned to the initial one.
    projected_fields: Option<Vec<usize>>,
    /// Used to lazily fetch schema versions when decoding a batch whose schema
    /// was not prewarmed by the fetch response path.
    schema_getter: Option<Arc<ClientSchemaGetter>>,
    /// Fixed-schema target captured when the scanner is created. When set,
    /// older batches decode with their write-time schema and then align to
    /// this target by stable Fluss column ID.
    fixed_target: Option<FixedSchemaTarget>,
    /// Whether fetched batches are checked against their CRC (`scanner_log_check_crc`).
    check_crc: bool,
}

/// A pair of ReadContexts for local and remote reads.
struct ResolvedContexts {
    local: Arc<ReadContext>,
    remote: Arc<ReadContext>,
}

struct FixedSchemaTarget {
    fluss_schema: Schema,
    arrow_schema: SchemaRef,
    row_type: Arc<RowType>,
}

impl ReadContextResolver {
    /// Create a new resolver with the initial schema's ReadContexts.
    pub fn new(
        initial_schema_id: i16,
        local_context: Arc<ReadContext>,
        remote_context: Arc<ReadContext>,
        projected_fields: Option<Vec<usize>>,
    ) -> Self {
        let compacted = local_context.compacted.is_some();
        let mut map = HashMap::new();
        map.insert(
            initial_schema_id,
            ResolvedContexts {
                local: local_context,
                remote: remote_context,
            },
        );
        Self {
            initial_schema_id,
            compacted,
            contexts: RwLock::new(map),
            projected_fields,
            variant_projection: None,
            schema_getter: None,
            fixed_target: None,
            check_crc: true,
        }
    }

    pub fn with_check_crc(mut self, check_crc: bool) -> Self {
        self.check_crc = check_crc;
        self
    }

    /// Whether a fetched batch is checked against its CRC. The server rewrites a local
    /// batch fetched with a projection without updating its CRC, so that one is skipped.
    pub fn checks_crc(&self, is_remote: bool) -> bool {
        self.check_crc && !self.is_server_projected(is_remote)
    }

    pub(crate) fn may_prune_remote_file(&self, schema_id: i16) -> bool {
        if self.compacted || (self.fixed_target.is_none() && self.projected_fields.is_none()) {
            return false;
        }
        // An uncached write schema may omit or add source columns during alignment.
        self.resolve(schema_id, true)
            .is_none_or(|context| context.can_prune_file())
    }

    fn is_server_projected(&self, is_remote: bool) -> bool {
        !self.compacted && !is_remote && self.projected_fields.is_some()
    }

    pub fn with_schema_getter(mut self, schema_getter: Arc<ClientSchemaGetter>) -> Self {
        self.schema_getter = Some(schema_getter);
        self
    }

    pub fn with_fixed_schema(mut self, target_fluss_schema: &Schema) -> Self {
        self.fixed_target = {
            let guard = self.contexts.read();
            guard
                .get(&self.initial_schema_id)
                .map(|ctx| FixedSchemaTarget {
                    fluss_schema: target_fluss_schema.clone(),
                    arrow_schema: ctx.local.target_schema(),
                    row_type: ctx.local.row_type_arc(),
                })
        };
        self
    }

    /// Resolve the ReadContext for the given schema_id.
    /// Returns None when the batch requires a schema that is not yet cached.
    pub fn resolve(&self, schema_id: i16, is_remote: bool) -> Option<Arc<ReadContext>> {
        // New nullable columns are appended at the end. A server projection still has
        // the initial layout even if the full schema now contains an unknown type.
        let effective_id = if self.is_server_projected(is_remote) {
            schema_id.min(self.initial_schema_id)
        } else {
            schema_id
        };

        let guard = self.contexts.read();
        guard.get(&effective_id).map(|ctx| {
            if is_remote {
                Arc::clone(&ctx.remote)
            } else {
                Arc::clone(&ctx.local)
            }
        })
    }

    /// Fetch and register one schema version without blocking a Tokio worker.
    ///
    /// Callers should invoke this only after encountering a concrete batch
    /// whose schema is absent. This keeps remote log files streaming: no scan
    /// of the remaining segment is needed to discover all schema IDs up front.
    pub async fn fetch_and_register(&self, schema_id: i16) -> Result<()> {
        if self.contexts.read().contains_key(&schema_id) {
            return Ok(());
        }

        let schema_getter = self
            .schema_getter
            .as_ref()
            .ok_or_else(|| Error::UnexpectedError {
                message: format!("No schema getter configured for schema_id {schema_id}"),
                source: None,
            })?
            .clone();
        let schema = schema_getter.get_schema(schema_id as i32).await?;
        self.register_schema(schema_id, &schema)?;
        Ok(())
    }

    /// Register a new schema by its ID. Builds ReadContexts from the Schema.
    /// No-op if already cached.
    pub fn register_schema(&self, schema_id: i16, schema: &Schema) -> Result<()> {
        if self.contexts.read().contains_key(&schema_id) {
            return Ok(());
        }

        let source_row_type = schema.row_type();
        let source_row_type_arc = Arc::new(source_row_type.clone());
        let fixed_target = self
            .fixed_target
            .as_ref()
            .map(|target| {
                index_mapping(schema, &target.fluss_schema).map(|mapping| {
                    let mapping = match &self.projected_fields {
                        Some(fields) => fields.iter().map(|&field| mapping[field]).collect(),
                        None => mapping,
                    };
                    (
                        target.arrow_schema.clone(),
                        target.row_type.clone(),
                        Arc::<[i32]>::from(mapping.into_boxed_slice()),
                    )
                })
            })
            .transpose()?;
        let output_row_type = fixed_target
            .as_ref()
            .map(|(_, row_type, _)| row_type.clone())
            .unwrap_or(source_row_type_arc);

        // COMPACTED records always contain the full write-time row, regardless
        // of whether they came from a TabletServer or a remote log file.
        if self.compacted {
            let context = Arc::new(ReadContext::compacted(
                source_row_type,
                output_row_type,
                fixed_target.map(|(_, _, mapping)| mapping),
            )?);
            self.contexts.write().insert(
                schema_id,
                ResolvedContexts {
                    local: context.clone(),
                    remote: context,
                },
            );
            return Ok(());
        }
        let source_arrow_schema = to_arrow_schema(source_row_type)?;
        let mut local_context =
            ReadContext::new(source_arrow_schema.clone(), output_row_type.clone(), false)
                .with_fluss_row_type(output_row_type.clone());
        let mut remote_context =
            ReadContext::new(source_arrow_schema, output_row_type.clone(), true)
                .with_fluss_row_type(output_row_type);

        if let Some((target_schema, _, schema_alignment)) = fixed_target {
            local_context = match &self.projected_fields {
                Some(fields) => local_context.with_server_projection(
                    target_schema.clone(),
                    fields,
                    &schema_alignment,
                )?,
                None => local_context.with_target_schema_alignment(
                    target_schema.clone(),
                    Arc::clone(&schema_alignment),
                    false,
                ),
            };
            remote_context =
                remote_context.with_target_schema_alignment(target_schema, schema_alignment, true);
        }

        let local_context = Arc::new(local_context);
        let remote_context = Arc::new(remote_context);

        self.contexts.write().insert(
            schema_id,
            ResolvedContexts {
                local: local_context,
                remote: remote_context,
            },
        );
        Ok(())
    }

    /// Returns the initial schema ID.
    pub fn initial_schema_id(&self) -> i16 {
        self.initial_schema_id
    }

    /// Returns the projection fields if active, used for fetch request pushdown.
    #[allow(dead_code)]
    pub fn projected_fields(&self) -> Option<&[usize]> {
        self.projected_fields.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::ReadContextResolver;
    use crate::error::Result;
    use crate::metadata::{DataTypes, Schema};
    use crate::record::{ReadContext, to_arrow_schema};
    use std::sync::Arc;

    #[test]
    fn compacted_historical_changelog_projects_added_columns_and_inline_change_types() -> Result<()>
    {
        use crate::record::{
            BatchHeaderFields, ChangeType, LogRecordBatch, RECORD_BATCH_HEADER_SIZE,
            write_batch_header_fields,
        };
        use crate::row::DataGetters;

        let source = Schema::builder().column("id", DataTypes::int()).build()?;
        let target = Schema::builder()
            .column("id", DataTypes::int())
            .column("v", DataTypes::variant())
            .build()?;
        let fields = vec![1, 0];
        let output = Arc::new(target.row_type().project(&fields)?);
        let context = Arc::new(ReadContext::compacted(
            target.row_type(),
            output,
            Some(Arc::from([1, 0])),
        )?);
        let resolver = ReadContextResolver::new(1, context.clone(), context, Some(fields))
            .with_fixed_schema(&target);
        assert!(resolver.resolve(0, false).is_none());
        resolver.register_schema(0, &source)?;
        let context = resolver.resolve(0, false).unwrap();
        assert!(context.project_fields_in_order().is_none());
        // The V0 changelog stores an attribute before each row (no Arrow change vector).
        let mut bytes = vec![0; RECORD_BATCH_HEADER_SIZE];
        bytes.extend_from_slice(&[3, 0, 0, 0, 2, 0, 10, 3, 0, 0, 0, 3, 0, 20]);
        write_batch_header_fields(
            &mut bytes,
            BatchHeaderFields {
                base_log_offset: 7,
                magic: 0,
                schema_id: 0,
                writer_id: -1,
                batch_sequence: -1,
                record_count: 2,
                statistics_length: 0,
            },
        )?;
        bytes[crate::record::ATTRIBUTES_OFFSET] = 0;
        let records = LogRecordBatch::new(bytes.into())
            .records(&context)?
            .map(|r| {
                Ok((
                    r.offset(),
                    *r.change_type(),
                    r.row().is_null_at(0)?,
                    r.row().get_int(1)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(
            records,
            [
                (7, ChangeType::UpdateBefore, true, 10),
                (8, ChangeType::UpdateAfter, true, 20)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn fixed_schema_captures_projected_target() -> Result<()> {
        let schema = Schema::builder()
            .column("id", DataTypes::int())
            .column("name", DataTypes::string())
            .build()?;
        let arrow_schema = to_arrow_schema(schema.row_type())?;
        let projected_fields = vec![0];
        let projected_row_type = Arc::new(schema.row_type().project(&projected_fields)?);
        let local_context = Arc::new(ReadContext::with_projection_pushdown(
            arrow_schema.clone(),
            Arc::clone(&projected_row_type),
            projected_fields.clone(),
            false,
        )?);
        let remote_context = Arc::new(ReadContext::with_projection_pushdown(
            arrow_schema,
            projected_row_type,
            projected_fields.clone(),
            true,
        )?);

        let resolver =
            ReadContextResolver::new(1, local_context, remote_context, Some(projected_fields))
                .with_fixed_schema(&schema);

        assert!(resolver.fixed_target.is_some());
        assert!(resolver.resolve(2, false).is_some());
        assert!(resolver.resolve(2, true).is_none());
        assert!(resolver.resolve(0, false).is_none());
        assert!(resolver.resolve(0, true).is_none());
        // A failed lookup must not install a context or prevent a later retry.
        assert!(resolver.fetch_and_register(0).await.is_err());
        assert!(resolver.resolve(0, true).is_none());
        let historical = Schema::builder().column("id", DataTypes::int()).build()?;
        resolver.register_schema(0, &historical)?;
        let remote = resolver.resolve(0, true).unwrap();
        assert_eq!(
            remote.target_schema(),
            resolver.resolve(1, true).unwrap().target_schema()
        );
        resolver.fetch_and_register(0).await?;
        assert!(Arc::ptr_eq(&remote, &resolver.resolve(0, true).unwrap()));
        assert_eq!(
            resolver.resolve(0, false).unwrap().target_schema(),
            remote.target_schema()
        );
        Ok(())
    }

    #[test]
    fn unprojected_fixed_scan_can_prune_columns_of_another_write_schema() -> Result<()> {
        let target = Schema::builder().column("id", DataTypes::int()).build()?;
        let context = Arc::new(ReadContext::new(
            to_arrow_schema(target.row_type())?,
            Arc::new(target.row_type().clone()),
            true,
        ));
        let resolver = ReadContextResolver::new(2, context.clone(), context, None);
        assert!(!resolver.may_prune_remote_file(1));
        let resolver = resolver.with_fixed_schema(&target);
        assert!(!resolver.may_prune_remote_file(2));
        assert!(resolver.may_prune_remote_file(1));
        let source = Schema::builder()
            .column("id", DataTypes::int())
            .column("removed", DataTypes::string())
            .build()?;
        resolver.register_schema(1, &source)?;
        assert!(resolver.may_prune_remote_file(1));
        Ok(())
    }

    #[test]
    fn crc_is_not_checked_for_server_projected_batches() -> Result<()> {
        let schema = Schema::builder().column("id", DataTypes::int()).build()?;
        let arrow_schema = to_arrow_schema(schema.row_type())?;
        let row_type = Arc::new(schema.row_type().clone());
        let resolver = |projected_fields: Option<Vec<usize>>| -> Result<ReadContextResolver> {
            let context = |is_remote| match &projected_fields {
                None => Ok(ReadContext::new(
                    arrow_schema.clone(),
                    Arc::clone(&row_type),
                    is_remote,
                )),
                Some(fields) => ReadContext::with_projection_pushdown(
                    arrow_schema.clone(),
                    Arc::clone(&row_type),
                    fields.clone(),
                    is_remote,
                ),
            };
            Ok(ReadContextResolver::new(
                1,
                Arc::new(context(false)?),
                Arc::new(context(true)?),
                projected_fields,
            ))
        };

        let unprojected = resolver(None)?;
        assert!(unprojected.checks_crc(false));
        assert!(unprojected.checks_crc(true));

        let projected = resolver(Some(vec![0]))?;
        assert!(!projected.checks_crc(false));
        assert!(projected.checks_crc(true));

        let disabled = resolver(None)?.with_check_crc(false);
        assert!(!disabled.checks_crc(false));
        assert!(!disabled.checks_crc(true));
        Ok(())
    }
}
