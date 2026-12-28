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

//! Format-neutral parts of a lake backend: the open-snapshot cache, the mapping from
//! the captured Fluss schema to a lake snapshot, and lossless Arrow adaptation.

use crate::{FlussLakeError, Result};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use fluss::metadata::{DataType, RowType, TableInfo, TablePath};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell};

mod arrow_conversion;

/// Merges caller-provided catalog properties over server table metadata.
///
/// Full `table.datalake.<format>.*` keys are preferred. Bare catalog option
/// names remain accepted for execution-context compatibility.
pub(crate) fn catalog_options(
    table_info: &TableInfo,
    overrides: &HashMap<String, String>,
    prefix: &str,
) -> HashMap<String, String> {
    let mut options: HashMap<String, String> = table_info
        .properties
        .iter()
        .chain(table_info.custom_properties.iter())
        .filter_map(|(key, value)| {
            key.strip_prefix(prefix)
                .map(|suffix| (suffix.to_string(), value.clone()))
        })
        .collect();
    for (key, value) in overrides {
        if let Some(suffix) = key.strip_prefix(prefix) {
            options.insert(suffix.to_string(), value.clone());
        } else if !key.starts_with("table.datalake.") {
            options.insert(key.clone(), value.clone());
        }
    }
    options
}

/// Pinned snapshots a shared source keeps open; older ones are reopened on demand.
pub(crate) const MAX_PINNED_TABLES: usize = 4;

#[derive(PartialEq, Eq)]
pub(crate) struct PinnedTableKey {
    pub(crate) table_id: i64,
    pub(crate) path: TablePath,
    pub(crate) snapshot_id: i64,
}

type PinnedTableCell<T> = Arc<OnceCell<Arc<T>>>;

/// The most recently pinned tables, each opened once however many tasks ask for it.
pub(crate) struct PinnedTables<T> {
    entries: Mutex<VecDeque<(PinnedTableKey, PinnedTableCell<T>)>>,
}

impl<T> Default for PinnedTables<T> {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
        }
    }
}

impl<T> PinnedTables<T> {
    pub(crate) async fn get_or_open<F, Fut>(&self, key: PinnedTableKey, open: F) -> Result<Arc<T>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        // Open outside the lock so a slow snapshot never delays the others.
        self.cell(key)
            .await
            .get_or_try_init(|| async { open().await.map(Arc::new) })
            .await
            .cloned()
    }

    /// Returns the key's cell as the most recently used entry.
    async fn cell(&self, key: PinnedTableKey) -> PinnedTableCell<T> {
        let mut entries = self.entries.lock().await;
        let cached = entries
            .iter()
            .position(|(cached, _)| *cached == key)
            .and_then(|index| entries.remove(index));
        let cell = match cached {
            Some((_, cell)) => cell,
            None => {
                // A cell held by a caller has an open in flight; evicting it would open twice.
                while entries.len() >= MAX_PINNED_TABLES {
                    let Some(idle) = entries
                        .iter()
                        .position(|(_, cell)| Arc::strong_count(cell) == 1)
                    else {
                        break;
                    };
                    entries.remove(idle);
                }
                PinnedTableCell::default()
            }
        };
        entries.push_back((key, Arc::clone(&cell)));
        cell
    }
}

// Fluss lake schema evolution currently appends nullable business columns.
// Lake field IDs belong to the lake format (legacy system fields also consume
// IDs), so never reinterpret a Fluss field ID as a lake field ID.
pub(crate) fn validate_additive_schema<'a, T>(
    row_type: &RowType,
    lake_fields: impl IntoIterator<Item = (&'a str, T)>,
    types_match: impl Fn(T, &DataType) -> bool,
) -> Result<()> {
    let mut added = row_type.fields().iter();
    let matches = lake_fields
        .into_iter()
        .filter(|(name, _)| !matches!(*name, "__bucket" | "__offset" | "__timestamp"))
        .all(|(name, lake_type)| {
            added.next().is_some_and(|fluss| {
                name == fluss.name() && types_match(lake_type, fluss.data_type())
            })
        });
    if !matches || added.any(|field| !field.data_type().is_nullable()) {
        return Err(FlussLakeError::SchemaIncompatible(
            "lake snapshot schema must match the captured schema or lack only newly added nullable columns".into(),
        ));
    }
    Ok(())
}

/// Reads the requested columns that a lake snapshot has and fills the added ones with nulls.
pub(crate) struct LakeProjection {
    pub(crate) names: Vec<String>,
    pub(crate) physical_schema: SchemaRef,
    output_schema: SchemaRef,
    alignment: Option<Vec<i32>>,
}

impl LakeProjection {
    pub(crate) fn resolve(
        row_type: &RowType,
        lake_has_column: impl Fn(&str) -> bool,
        output_schema: SchemaRef,
    ) -> Result<Self> {
        let mut names = Vec::new();
        let mut physical_fields = Vec::new();
        let alignment: Vec<i32> = output_schema
            .fields()
            .iter()
            .map(|field| {
                if lake_has_column(field.name()) {
                    let index = names.len() as i32;
                    names.push(field.name().clone());
                    physical_fields.push(field.clone());
                    index
                } else {
                    -1
                }
            })
            .collect();
        let alignment = (alignment.is_empty() || alignment.contains(&-1)).then_some(alignment);
        // A projection consisting only of added columns still needs the row
        // count from the old files. Read one existing column and discard it.
        if names.is_empty() {
            let schema = fluss::record::to_arrow_schema(row_type).map_err(|error| {
                crate::error::planning_client_error("resolve lake projection", error)
            })?;
            names.push(schema.field(0).name().clone());
            physical_fields.push(schema.fields()[0].clone());
        }
        Ok(Self {
            names,
            physical_schema: Arc::new(Schema::new(physical_fields)),
            output_schema,
            alignment,
        })
    }

    pub(crate) fn normalize(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let batch = arrow_conversion::normalize_batch(batch, self.physical_schema.clone())?;
        match &self.alignment {
            Some(alignment) => fluss::record::align_record_batch_to_schema(
                batch,
                self.output_schema.clone(),
                alignment,
            )
            .map_err(|error| FlussLakeError::SchemaIncompatible(error.to_string())),
            None => Ok(batch),
        }
    }
}
