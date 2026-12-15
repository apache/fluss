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

use crate::compression::ArrowCompressionInfo;
use crate::error::Error::IllegalArgument;
use crate::error::{Error, Result};
use crate::metadata::DataLakeFormat;
use crate::metadata::datatype::{
    DataField, DataType, RowType, UNASSIGNED_FIELD_ID, reassign_field_ids,
};
use crate::record::is_supported_statistics_type;
use crate::{BucketId, PartitionId, SnapshotId, TableId};
use core::fmt;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt::{Display, Formatter};
use std::sync::Arc;
use strum_macros::EnumString;

/// Sentinel for a column whose stable id has not yet been assigned.
pub const UNKNOWN_COLUMN_ID: i32 = -1;

/// Table property selecting the columns that written batches collect statistics
/// for, either `*` or a comma-separated list.
pub const TABLE_STATISTICS_COLUMNS: &str = "table.statistics.columns";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Column {
    name: String,
    data_type: DataType,
    comment: Option<String>,
    id: i32,
}

impl Column {
    pub fn new<N: Into<String>>(name: N, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            comment: None,
            id: UNKNOWN_COLUMN_ID,
        }
    }

    pub fn with_comment<C: Into<String>>(mut self, comment: C) -> Self {
        self.comment = Some(comment.into());
        self
    }

    pub fn with_data_type(&self, data_type: DataType) -> Self {
        Self {
            name: self.name.clone(),
            data_type: data_type.clone(),
            comment: self.comment.clone(),
            id: self.id,
        }
    }

    pub fn with_id(mut self, id: i32) -> Self {
        self.id = id;
        self
    }

    // Getters...
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }

    /// Returns the stable column id, or [`UNKNOWN_COLUMN_ID`] when the
    /// id has not yet been assigned by a [`SchemaBuilder`].
    pub fn id(&self) -> i32 {
        self.id
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrimaryKey {
    constraint_name: String,
    column_names: Vec<String>,
}

impl PrimaryKey {
    pub fn new<N: Into<String>>(constraint_name: N, column_names: Vec<String>) -> Self {
        Self {
            constraint_name: constraint_name.into(),
            column_names,
        }
    }

    // Getters...
    pub fn constraint_name(&self) -> &str {
        &self.constraint_name
    }

    pub fn column_names(&self) -> &[String] {
        &self.column_names
    }
}

fn collect_field_id_state(data_type: &DataType, max_id: &mut i32, has_unassigned: &mut bool) {
    match data_type {
        DataType::Row(rt) => {
            for f in rt.fields() {
                if f.field_id == UNASSIGNED_FIELD_ID {
                    *has_unassigned = true;
                } else {
                    *max_id = (*max_id).max(f.field_id);
                }
                collect_field_id_state(&f.data_type, max_id, has_unassigned);
            }
        }
        DataType::Array(at) => {
            collect_field_id_state(at.get_element_type(), max_id, has_unassigned);
        }
        DataType::Map(mt) => {
            collect_field_id_state(mt.key_type(), max_id, has_unassigned);
            collect_field_id_state(mt.value_type(), max_id, has_unassigned);
        }
        _ => {}
    }
}

fn collect_nested_field_ids(data_type: &DataType, ids: &mut Vec<i32>) {
    match data_type {
        DataType::Row(rt) => {
            for f in rt.fields() {
                if f.field_id != UNASSIGNED_FIELD_ID {
                    ids.push(f.field_id);
                }
                collect_nested_field_ids(&f.data_type, ids);
            }
        }
        DataType::Array(at) => collect_nested_field_ids(at.get_element_type(), ids),
        DataType::Map(mt) => {
            collect_nested_field_ids(mt.key_type(), ids);
            collect_nested_field_ids(mt.value_type(), ids);
        }
        _ => {}
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Schema {
    columns: Vec<Column>,
    primary_key: Option<PrimaryKey>,
    row_type: RowType,
    auto_increment_col_names: Vec<String>,
    highest_field_id: i32,
}

impl Schema {
    pub fn empty() -> Result<Self> {
        Self::builder().build()
    }

    pub fn builder() -> SchemaBuilder {
        SchemaBuilder::new()
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub fn primary_key(&self) -> Option<&PrimaryKey> {
        self.primary_key.as_ref()
    }

    pub fn row_type(&self) -> &RowType {
        &self.row_type
    }

    pub fn primary_key_indexes(&self) -> Vec<usize> {
        self.primary_key
            .as_ref()
            .map(|pk| {
                pk.column_names
                    .iter()
                    .filter_map(|name| self.columns.iter().position(|c| &c.name == name))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn primary_key_column_names(&self) -> Vec<&str> {
        self.primary_key
            .as_ref()
            .map(|pk| pk.column_names.iter().map(|s| s.as_str()).collect())
            .unwrap_or_default()
    }

    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|c| c.name.as_str()).collect()
    }

    pub fn auto_increment_col_names(&self) -> &Vec<String> {
        &self.auto_increment_col_names
    }

    pub fn highest_field_id(&self) -> i32 {
        self.highest_field_id
    }
}

/// A schema together with its server-assigned version id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaInfo {
    schema: Schema,
    schema_id: i32,
}

impl SchemaInfo {
    pub fn new(schema: Schema, schema_id: i32) -> Self {
        Self { schema, schema_id }
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn schema_id(&self) -> i32 {
        self.schema_id
    }

    pub fn into_parts(self) -> (Schema, i32) {
        (self.schema, self.schema_id)
    }
}

#[derive(Debug, Default)]
pub struct SchemaBuilder {
    columns: Vec<Column>,
    primary_key: Option<PrimaryKey>,
    auto_increment_col_names: Vec<String>,
    highest_field_id: Option<i32>,
}

impl SchemaBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_row_type(mut self, row_type: &DataType) -> Self {
        match row_type {
            DataType::Row(row) => {
                for data_field in row.fields() {
                    self = self.column(&data_field.name, data_field.data_type.clone())
                }
                self
            }
            _ => {
                panic!("data type must be row type")
            }
        }
    }

    pub fn column<N: Into<String>>(mut self, name: N, data_type: DataType) -> Self {
        self.columns.push(Column::new(name.into(), data_type));
        self
    }

    pub fn with_columns(mut self, columns: Vec<Column>) -> Self {
        self.columns.extend_from_slice(columns.as_ref());
        self
    }

    pub fn with_comment<C: Into<String>>(mut self, comment: C) -> Self {
        if let Some(last) = self.columns.last_mut() {
            *last = last.clone().with_comment(comment.into());
        }
        self
    }

    pub fn primary_key<I, S>(self, column_names: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let names: Vec<String> = column_names.into_iter().map(|s| s.into()).collect();

        let constraint_name = format!("PK_{}", names.join("_"));

        self.primary_key_named(&constraint_name, names)
    }

    pub fn primary_key_named<N: Into<String>, P: Into<String>>(
        mut self,
        constraint_name: N,
        column_names: Vec<P>,
    ) -> Result<Self> {
        if self.primary_key.is_some() {
            return Err(IllegalArgument {
                message: "Multiple primary keys are not supported.".to_string(),
            });
        }

        self.primary_key = Some(PrimaryKey::new(
            constraint_name.into(),
            column_names.into_iter().map(|s| s.into()).collect(),
        ));
        Ok(self)
    }

    /// Declares a column to be auto-incremented. With an auto-increment column in the table,
    /// whenever a new row is inserted into the table, the new row will be assigned with the next
    /// available value from the auto-increment sequence. A table can have at most one auto
    /// increment column.
    pub fn enable_auto_increment<N: Into<String>>(mut self, column_name: N) -> Result<Self> {
        if !self.auto_increment_col_names.is_empty() {
            return Err(IllegalArgument {
                message: "Multiple auto increment columns are not supported yet.".to_string(),
            });
        }

        self.auto_increment_col_names.push(column_name.into());
        Ok(self)
    }

    pub(crate) fn highest_field_id(mut self, highest_field_id: i32) -> Self {
        self.highest_field_id = Some(highest_field_id);
        self
    }

    pub fn build(&self) -> Result<Schema> {
        let columns = Self::normalize_columns(&self.columns, self.primary_key.as_ref())?;
        let (columns_with_ids, maximum_field_id) = Self::assign_all_field_ids(columns)?;
        let highest_field_id = self
            .highest_field_id
            .unwrap_or(maximum_field_id)
            .max(maximum_field_id);

        if !self.auto_increment_col_names.is_empty() && self.primary_key.is_none() {
            return Err(IllegalArgument {
                message: "Auto increment column can only be used in primary-key table.".to_string(),
            });
        }

        let column_names: HashSet<_> = columns_with_ids.iter().map(|c| &c.name).collect();
        for auto_inc_col in &self.auto_increment_col_names {
            if !column_names.contains(auto_inc_col) {
                return Err(IllegalArgument {
                    message: format!(
                        "Auto increment column '{auto_inc_col}' is not found in the schema columns."
                    ),
                });
            }
            if self
                .primary_key
                .as_ref()
                .is_some_and(|pk| pk.column_names().contains(auto_inc_col))
            {
                return Err(IllegalArgument {
                    message: "Auto increment column can not be used as the primary key."
                        .to_string(),
                });
            }
            let auto_inc_type = columns_with_ids
                .iter()
                .find(|c| &c.name == auto_inc_col)
                .map(|c| c.data_type());
            if !matches!(
                auto_inc_type,
                Some(DataType::Int(_)) | Some(DataType::BigInt(_))
            ) {
                return Err(IllegalArgument {
                    message: "The data type of auto increment column must be INT or BIGINT."
                        .to_string(),
                });
            }
        }

        let data_fields = columns_with_ids
            .iter()
            .map(|c| DataField {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                description: c.comment.clone(),
                field_id: c.id,
            })
            .collect();

        Ok(Schema {
            columns: columns_with_ids,
            primary_key: self.primary_key.clone(),
            row_type: RowType::new(data_fields),
            auto_increment_col_names: self.auto_increment_col_names.clone(),
            highest_field_id,
        })
    }

    fn assign_all_field_ids(columns: Vec<Column>) -> Result<(Vec<Column>, i32)> {
        let with_top_id = columns.iter().filter(|c| c.id != UNKNOWN_COLUMN_ID).count();
        let none_set = with_top_id == 0;
        let all_top_set = with_top_id == columns.len();

        if !none_set && !all_top_set {
            return Err(IllegalArgument {
                message: "All columns must have an id assigned, or none of them must.".to_string(),
            });
        }

        let mut max_nested_id = -1_i32;
        let mut has_unassigned_nested = false;
        for c in &columns {
            collect_field_id_state(&c.data_type, &mut max_nested_id, &mut has_unassigned_nested);
        }

        if all_top_set && !has_unassigned_nested {
            let mut seen: HashSet<i32> = HashSet::new();
            let mut max_id = -1_i32;
            for col in &columns {
                if col.id < 0 {
                    return Err(IllegalArgument {
                        message: format!(
                            "Column '{}' has invalid id {}; ids must be non-negative",
                            col.name, col.id
                        ),
                    });
                }
                if !seen.insert(col.id) {
                    return Err(IllegalArgument {
                        message: format!("Duplicate field id {} in schema", col.id),
                    });
                }
                max_id = max_id.max(col.id);

                let mut nested_ids = Vec::new();
                collect_nested_field_ids(&col.data_type, &mut nested_ids);
                for id in nested_ids {
                    if id < 0 {
                        return Err(IllegalArgument {
                            message: format!(
                                "Nested DataField in column '{}' has invalid id {}; ids must be non-negative",
                                col.name, id
                            ),
                        });
                    }
                    if !seen.insert(id) {
                        return Err(IllegalArgument {
                            message: format!(
                                "Duplicate field id {} in schema (column '{}')",
                                id, col.name
                            ),
                        });
                    }
                }
            }
            max_id = max_id.max(max_nested_id);
            return Ok((columns, max_id));
        }

        if all_top_set && has_unassigned_nested {
            return Err(IllegalArgument {
                message: "Top-level column ids are set but some nested DataField ids are unassigned; reassign all or none."
                    .to_string(),
            });
        }

        let mut counter: i32 = -1;
        let new_columns: Vec<Column> = columns
            .into_iter()
            .map(|c| {
                counter += 1;
                let id = counter;
                let new_data_type = reassign_field_ids(&c.data_type, &mut counter);
                Column {
                    name: c.name,
                    data_type: new_data_type,
                    comment: c.comment,
                    id,
                }
            })
            .collect();
        Ok((new_columns, counter))
    }

    /// All-or-none: preserve ids if every column has one, auto-assign
    /// 0..N-1 if none do, error on mixed input. When preserving ids,
    /// also reject duplicates and negative-but-not-sentinel values.
    #[allow(dead_code)]
    fn assign_column_ids(columns: Vec<Column>) -> Result<Vec<Column>> {
        let with_id = columns.iter().filter(|c| c.id != UNKNOWN_COLUMN_ID).count();
        if with_id == 0 {
            return Ok(columns
                .into_iter()
                .enumerate()
                .map(|(i, c)| c.with_id(i as i32))
                .collect());
        }
        if with_id != columns.len() {
            return Err(IllegalArgument {
                message: "All columns must have an id assigned, or none of them must.".to_string(),
            });
        }
        let mut seen: HashSet<i32> = HashSet::with_capacity(columns.len());
        for col in &columns {
            if col.id < 0 {
                return Err(IllegalArgument {
                    message: format!(
                        "Column '{}' has invalid id {}; ids must be non-negative",
                        col.name, col.id
                    ),
                });
            }
            if !seen.insert(col.id) {
                return Err(IllegalArgument {
                    message: format!("Duplicate column id {} in schema", col.id),
                });
            }
        }
        Ok(columns)
    }

    fn normalize_columns(
        columns: &[Column],
        primary_key: Option<&PrimaryKey>,
    ) -> Result<Vec<Column>> {
        let names: Vec<_> = columns.iter().map(|c| &c.name).collect();
        if names.iter().any(|name| name.trim().is_empty()) {
            return Err(Error::invalid_table(
                "Field names must contain at least one non-whitespace character.",
            ));
        }
        if let Some(duplicates) = Self::find_duplicates(&names) {
            return Err(Error::invalid_table(format!(
                "Duplicate column names found: {duplicates:?}"
            )));
        }
        for column in columns {
            column
                .data_type()
                .validate_row_field_names()
                .map_err(|error| match error {
                    IllegalArgument { message } => Error::invalid_table(message),
                    other => other,
                })?;
        }

        let Some(pk) = primary_key else {
            return Ok(columns.to_vec());
        };

        if pk.column_names.is_empty() {
            return Err(Error::invalid_table(
                "Primary key constraint must be defined for at least a single column.",
            ));
        }

        let primary_key_names: Vec<_> = pk.column_names.iter().collect();
        if let Some(duplicates) = Self::find_duplicates(&primary_key_names) {
            return Err(Error::invalid_table(format!(
                "Primary key constraint must not contain duplicate columns. Found: {duplicates:?}"
            )));
        }

        let pk_set: HashSet<_> = pk.column_names.iter().collect();
        let all_columns: HashSet<_> = columns.iter().map(|c| &c.name).collect();
        if !pk_set.is_subset(&all_columns) {
            return Err(Error::invalid_table(format!(
                "Primary key columns {pk_set:?} not found in schema"
            )));
        }

        Ok(columns
            .iter()
            .map(|col| {
                if pk_set.contains(&col.name) && col.data_type.is_nullable() {
                    col.with_data_type(col.data_type.as_non_nullable())
                } else {
                    col.clone()
                }
            })
            .collect())
    }

    fn find_duplicates<'a>(names: &'a [&String]) -> Option<HashSet<&'a String>> {
        let mut seen = HashSet::new();
        let mut duplicates = HashSet::new();

        for name in names {
            if !seen.insert(name) {
                duplicates.insert(*name);
            }
        }

        if duplicates.is_empty() {
            None
        } else {
            Some(duplicates)
        }
    }
}

/// distribution of table
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableDistribution {
    bucket_count: Option<i32>,
    bucket_keys: Vec<String>,
}

impl TableDistribution {
    pub fn bucket_keys(&self) -> &[String] {
        &self.bucket_keys
    }

    pub fn bucket_count(&self) -> Option<i32> {
        self.bucket_count
    }
}

#[derive(Debug, Default)]
pub struct TableDescriptorBuilder {
    schema: Option<Schema>,
    properties: HashMap<String, String>,
    custom_properties: HashMap<String, String>,
    partition_keys: Arc<[String]>,
    comment: Option<String>,
    table_distribution: Option<TableDistribution>,
}

impl TableDescriptorBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn schema(mut self, schema: Schema) -> Self {
        self.schema = Some(schema);
        self
    }

    pub fn log_format(mut self, log_format: LogFormat) -> Self {
        self.properties
            .insert("table.log.format".to_string(), log_format.to_string());
        self
    }

    pub fn kv_format(mut self, kv_format: KvFormat) -> Self {
        self.properties
            .insert("table.kv.format".to_string(), kv_format.to_string());
        self
    }

    pub fn property<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    pub fn properties<K: Into<String>, V: Into<String>>(
        mut self,
        properties: HashMap<K, V>,
    ) -> Self {
        for (k, v) in properties {
            self.properties.insert(k.into(), v.into());
        }
        self
    }

    pub fn custom_property<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.custom_properties.insert(key.into(), value.into());
        self
    }

    pub fn custom_properties<K: Into<String>, V: Into<String>>(
        mut self,
        custom_properties: HashMap<K, V>,
    ) -> Self {
        for (k, v) in custom_properties {
            self.custom_properties.insert(k.into(), v.into());
        }
        self
    }

    pub fn partitioned_by<P: Into<String>>(mut self, partition_keys: Vec<P>) -> Self {
        self.partition_keys = Arc::from(
            partition_keys
                .into_iter()
                .map(|s| s.into())
                .collect::<Vec<String>>(),
        );
        self
    }

    pub fn distributed_by(mut self, bucket_count: Option<i32>, bucket_keys: Vec<String>) -> Self {
        self.table_distribution = Some(TableDistribution {
            bucket_count,
            bucket_keys,
        });
        self
    }

    pub fn comment<S: Into<String>>(mut self, comment: S) -> Self {
        self.comment = Some(comment.into());
        self
    }

    pub fn build(self) -> Result<TableDescriptor> {
        let schema = self.schema.ok_or_else(|| IllegalArgument {
            message: "Schema must be set".to_string(),
        })?;
        let table_distribution = TableDescriptor::normalize_distribution(
            &schema,
            &self.partition_keys,
            self.table_distribution,
        )?;
        Ok(TableDescriptor {
            schema,
            comment: self.comment,
            partition_keys: self.partition_keys,
            table_distribution,
            properties: self.properties,
            custom_properties: self.custom_properties,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableDescriptor {
    schema: Schema,
    comment: Option<String>,
    partition_keys: Arc<[String]>,
    table_distribution: Option<TableDistribution>,
    properties: HashMap<String, String>,
    custom_properties: HashMap<String, String>,
}

impl TableDescriptor {
    pub fn builder() -> TableDescriptorBuilder {
        TableDescriptorBuilder::new()
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn bucket_keys(&self) -> Vec<&str> {
        self.table_distribution
            .as_ref()
            .map(|td| td.bucket_keys.iter().map(|s| s.as_str()).collect())
            .unwrap_or_default()
    }

    pub fn is_default_bucket_key(&self) -> Result<bool> {
        if self.schema.primary_key().is_some() {
            Ok(self.bucket_keys()
                == Self::default_bucket_key_of_primary_key_table(
                    self.schema(),
                    &self.partition_keys,
                )?
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>())
        } else {
            Ok(self.bucket_keys().is_empty())
        }
    }

    pub fn is_partitioned(&self) -> bool {
        !self.partition_keys.is_empty()
    }

    pub fn has_primary_key(&self) -> bool {
        self.schema.primary_key().is_some()
    }

    pub fn partition_keys(&self) -> &[String] {
        &self.partition_keys
    }

    pub fn table_distribution(&self) -> Option<&TableDistribution> {
        self.table_distribution.as_ref()
    }

    pub fn properties(&self) -> &HashMap<String, String> {
        &self.properties
    }

    pub fn custom_properties(&self) -> &HashMap<String, String> {
        &self.custom_properties
    }

    pub fn replication_factor(&self) -> Result<i32> {
        self.properties
            .get("table.replication.factor")
            .ok_or_else(|| Error::invalid_table("Replication factor is not set"))?
            .parse()
            .map_err(|_e| Error::invalid_table("Replication factor can't be converted to int"))
    }

    pub fn with_properties<K: Into<String>, V: Into<String>>(
        &self,
        new_properties: HashMap<K, V>,
    ) -> Self {
        let mut properties = HashMap::new();
        for (k, v) in new_properties {
            properties.insert(k.into(), v.into());
        }
        Self {
            properties,
            ..self.clone()
        }
    }

    pub fn with_replication_factor(&self, new_replication_factor: i32) -> Self {
        let mut properties = self.properties.clone();
        properties.insert(
            "table.replication.factor".to_string(),
            new_replication_factor.to_string(),
        );
        self.with_properties(properties)
    }

    pub fn with_bucket_count(&self, new_bucket_count: i32) -> Self {
        Self {
            table_distribution: Some(TableDistribution {
                bucket_count: Some(new_bucket_count),
                bucket_keys: self
                    .table_distribution
                    .as_ref()
                    .map(|td| td.bucket_keys.clone())
                    .unwrap_or_default(),
            }),
            ..self.clone()
        }
    }

    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }

    fn default_bucket_key_of_primary_key_table(
        schema: &Schema,
        partition_keys: &[String],
    ) -> Result<Vec<String>> {
        let mut bucket_keys = schema
            .primary_key()
            .expect("Primary key must be set")
            .column_names()
            .to_vec();

        bucket_keys.retain(|k| !partition_keys.contains(k));

        if bucket_keys.is_empty() {
            return Err(Error::invalid_table(format!(
                "Primary Key constraint {:?} should not be same with partition fields {:?}.",
                schema.primary_key().unwrap().column_names(),
                partition_keys
            )));
        }

        Ok(bucket_keys)
    }

    fn normalize_distribution(
        schema: &Schema,
        partition_keys: &[String],
        origin_distribution: Option<TableDistribution>,
    ) -> Result<Option<TableDistribution>> {
        if let Some(distribution) = origin_distribution {
            if distribution
                .bucket_keys
                .iter()
                .any(|k| partition_keys.contains(k))
            {
                return Err(Error::invalid_table(format!(
                    "Bucket key {:?} shouldn't include any column in partition keys {:?}.",
                    distribution.bucket_keys, partition_keys
                )));
            }

            return if let Some(pk) = schema.primary_key() {
                if distribution.bucket_keys.is_empty() {
                    Ok(Some(TableDistribution {
                        bucket_count: distribution.bucket_count,
                        bucket_keys: Self::default_bucket_key_of_primary_key_table(
                            schema,
                            partition_keys,
                        )?,
                    }))
                } else {
                    let pk_columns: HashSet<_> = pk.column_names().iter().collect();
                    if !distribution
                        .bucket_keys
                        .iter()
                        .all(|k| pk_columns.contains(k))
                    {
                        return Err(Error::invalid_table(format!(
                            "Bucket keys must be a subset of primary keys excluding partition keys for primary-key tables. \
                            The primary keys are {:?}, the partition keys are {:?}, but the user-defined bucket keys are {:?}.",
                            pk.column_names(),
                            partition_keys,
                            distribution.bucket_keys
                        )));
                    }
                    Ok(Some(distribution))
                }
            } else {
                Ok(Some(distribution))
            };
        } else if schema.primary_key().is_some() {
            return Ok(Some(TableDistribution {
                bucket_count: None,
                bucket_keys: Self::default_bucket_key_of_primary_key_table(schema, partition_keys)?,
            }));
        }

        Ok(None)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum LogFormat {
    ARROW,
    INDEXED,
}

impl Display for LogFormat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            LogFormat::ARROW => {
                write!(f, "ARROW")?;
            }
            LogFormat::INDEXED => {
                write!(f, "INDEXED")?;
            }
        }
        Ok(())
    }
}

impl LogFormat {
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_uppercase().as_str() {
            "ARROW" => Ok(LogFormat::ARROW),
            "INDEXED" => Ok(LogFormat::INDEXED),
            _ => Err(Error::invalid_table(format!("Unknown log format: {s}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, EnumString)]
pub enum KvFormat {
    INDEXED,
    COMPACTED,
}

impl Display for KvFormat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            KvFormat::COMPACTED => write!(f, "COMPACTED")?,
            KvFormat::INDEXED => write!(f, "INDEXED")?,
        }
        Ok(())
    }
}

impl KvFormat {
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_uppercase().as_str() {
            "INDEXED" => Ok(KvFormat::INDEXED),
            "COMPACTED" => Ok(KvFormat::COMPACTED),
            _ => Err(Error::invalid_table(format!("Unknown kv format: {s}"))),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash, Clone, Serialize, Deserialize)]
pub struct TablePath {
    database: String,
    table: String,
}

impl Display for TablePath {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.database, self.table)
    }
}

const MAX_NAME_LENGTH: usize = 200;

const INTERNAL_NAME_PREFIX: &str = "__";

impl TablePath {
    pub fn new<D: Into<String>, T: Into<String>>(db: D, tbl: T) -> Self {
        TablePath {
            database: db.into(),
            table: tbl.into(),
        }
    }

    #[inline]
    pub fn database(&self) -> &str {
        &self.database
    }

    #[inline]
    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn detect_invalid_name(identifier: &str) -> Option<String> {
        if identifier.is_empty() {
            return Some("the empty string is not allowed".to_string());
        }
        if identifier == "." {
            return Some("'.' is not allowed".to_string());
        }
        if identifier == ".." {
            return Some("'..' is not allowed".to_string());
        }
        if identifier.len() > MAX_NAME_LENGTH {
            return Some(format!(
                "the length of '{identifier}' is longer than the max allowed length {MAX_NAME_LENGTH}"
            ));
        }
        if Self::contains_invalid_pattern(identifier) {
            return Some(format!(
                "'{identifier}' contains one or more characters other than ASCII alphanumerics, '_' and '-'"
            ));
        }
        None
    }

    pub fn validate_prefix(identifier: &str) -> Option<String> {
        if identifier.starts_with(INTERNAL_NAME_PREFIX) {
            return Some(format!(
                "'{INTERNAL_NAME_PREFIX}' is not allowed as prefix, since it is reserved for internal databases/internal tables/internal partitions in Fluss server"
            ));
        }
        None
    }

    // Valid characters for Fluss table names are the ASCII alphanumerics, '_' and '-'.
    fn contains_invalid_pattern(identifier: &str) -> bool {
        for c in identifier.chars() {
            let valid_char = c.is_ascii_alphanumeric() || c == '_' || c == '-';
            if !valid_char {
                return true;
            }
        }
        false
    }
}

/// A database name, table name and partition name combo. It's used to represent the physical path of
/// a bucket. If the bucket belongs to a partition (i.e., the table is a partitioned table),
/// `partition_name` will be `Some(...)`; otherwise, it will be `None`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PhysicalTablePath {
    table_path: Arc<TablePath>,
    partition_name: Option<String>,
}

impl PhysicalTablePath {
    pub fn of(table_path: Arc<TablePath>) -> Self {
        Self {
            table_path,
            partition_name: None,
        }
    }

    pub fn of_partitioned(table_path: Arc<TablePath>, partition_name: Option<String>) -> Self {
        Self {
            table_path,
            partition_name,
        }
    }

    pub fn of_with_names<D: Into<String>, T: Into<String>, P: Into<String>>(
        database_name: D,
        table_name: T,
        partition_name: Option<P>,
    ) -> Self {
        Self {
            table_path: Arc::new(TablePath::new(database_name, table_name)),
            partition_name: partition_name.map(|p| p.into()),
        }
    }

    pub fn get_table_path(&self) -> &TablePath {
        &self.table_path
    }

    pub fn get_database_name(&self) -> &str {
        self.table_path.database()
    }

    pub fn get_table_name(&self) -> &str {
        self.table_path.table()
    }

    pub fn get_partition_name(&self) -> Option<&String> {
        self.partition_name.as_ref()
    }
}

impl Display for PhysicalTablePath {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.partition_name {
            Some(partition) => write!(f, "{}(p={})", self.table_path, partition),
            None => write!(f, "{}", self.table_path),
        }
    }
}

/// Resolves `table.statistics.columns` against `row_type`, keeping any failure
/// as a message so that it can be surfaced later without breaking construction.
fn resolve_stats_index_mapping(
    table_config: &TableConfig,
    row_type: &RowType,
) -> std::result::Result<Vec<usize>, String> {
    let names = match table_config.get_statistics_columns() {
        StatisticsColumns::Disabled => return Ok(Vec::new()),
        StatisticsColumns::All => {
            return Ok(row_type
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| is_supported_statistics_type(field.data_type()))
                .map(|(index, _)| index)
                .collect());
        }
        StatisticsColumns::Specified(names) => names,
    };

    names
        .iter()
        .map(|name| {
            row_type
                .fields()
                .iter()
                .position(|field| field.name() == name)
                .ok_or_else(|| format!("Statistics column '{name}' not found in table schema"))
        })
        .collect()
}

#[derive(Debug, Clone)]
pub struct TableInfo {
    pub table_path: TablePath,
    pub table_id: TableId,
    pub schema_id: i32,
    pub schema: Schema,
    pub row_type: RowType,
    pub primary_keys: Vec<String>,
    pub physical_primary_keys: Vec<String>,
    pub bucket_keys: Vec<String>,
    pub partition_keys: Arc<[String]>,
    pub num_buckets: i32,
    pub properties: HashMap<String, String>,
    pub table_config: TableConfig,
    pub custom_properties: HashMap<String, String>,
    pub comment: Option<String>,
    pub created_time: i64,
    pub modified_time: i64,
    /// Resolved once at construction. The failure is held rather than raised so
    /// that a malformed property only breaks writers, not metadata loading.
    stats_index_mapping: std::result::Result<Vec<usize>, String>,
    bucket_count_epoch: i64,
}

impl TableInfo {
    pub fn row_type(&self) -> &RowType {
        &self.row_type
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoPartitionStrategy {
    auto_partition_enabled: bool,
    auto_partition_key: Option<String>,
    auto_partition_time_unit: String,
    auto_partition_time_format: Option<String>,
    auto_partition_num_precreate: i32,
    auto_partition_num_retention: i32,
    auto_partition_timezone: String,
}

impl AutoPartitionStrategy {
    pub fn from(properties: &HashMap<String, String>) -> Self {
        Self {
            auto_partition_enabled: properties
                .get("table.auto-partition.enabled")
                .and_then(|s| s.parse().ok())
                .unwrap_or(false),
            auto_partition_key: properties
                .get("table.auto-partition.key")
                .map(|s| s.to_string()),
            auto_partition_time_unit: properties
                .get("table.auto-partition.time-unit")
                .map(|s| s.to_string())
                .unwrap_or_else(|| "DAY".to_string()),
            auto_partition_time_format: properties
                .get("table.auto-partition.time-format")
                .map(|s| s.to_string()),
            auto_partition_num_precreate: properties
                .get("table.auto-partition.num-precreate")
                .and_then(|s| s.parse().ok())
                .unwrap_or(2),
            auto_partition_num_retention: properties
                .get("table.auto-partition.num-retention")
                .and_then(|s| s.parse().ok())
                .unwrap_or(7),
            auto_partition_timezone: properties
                .get("table.auto-partition.time-zone")
                .map(|s| s.to_string())
                .unwrap_or_else(|| {
                    jiff::tz::TimeZone::system()
                        .iana_name()
                        .unwrap_or("UTC")
                        .to_string()
                }),
        }
    }

    pub fn is_auto_partition_enabled(&self) -> bool {
        self.auto_partition_enabled
    }

    pub fn key(&self) -> Option<&str> {
        self.auto_partition_key.as_deref()
    }

    pub fn time_unit(&self) -> &str {
        &self.auto_partition_time_unit
    }

    pub fn time_format(&self) -> Option<&str> {
        self.auto_partition_time_format.as_deref()
    }

    pub fn num_precreate(&self) -> i32 {
        self.auto_partition_num_precreate
    }

    pub fn num_retention(&self) -> i32 {
        self.auto_partition_num_retention
    }

    pub fn timezone(&self) -> &str {
        &self.auto_partition_timezone
    }

    fn resolved_time_format(&self) -> Option<&str> {
        let default_format = match self.auto_partition_time_unit.to_ascii_uppercase().as_str() {
            "YEAR" => "yyyy",
            "QUARTER" => "yyyyQ",
            "MONTH" => "yyyyMM",
            "DAY" => "yyyyMMdd",
            "HOUR" => "yyyyMMddHH",
            _ => return None,
        };
        Some(
            self.auto_partition_time_format
                .as_deref()
                .filter(|f| !f.trim().is_empty())
                .unwrap_or(default_format),
        )
    }

    /// Returns the earliest partition name retained under this strategy at `now`, or `None`
    /// when retention is disabled (`num_retention < 0`) or the time unit/format cannot be
    /// evaluated.
    pub(crate) fn earliest_retained_partition(&self, now: jiff::Timestamp) -> Option<String> {
        if self.auto_partition_num_retention < 0 {
            return None;
        }
        let format = self.resolved_time_format()?;
        let tz = parse_auto_partition_timezone(&self.auto_partition_timezone);
        let current = now.to_zoned(tz);
        let retain = i64::from(self.auto_partition_num_retention);
        let target = match self.auto_partition_time_unit.to_ascii_uppercase().as_str() {
            "YEAR" => current
                .checked_add(jiff::Span::new().try_years(-retain).ok()?)
                .ok()?,
            "QUARTER" => current
                .checked_add(jiff::Span::new().try_months(-retain.checked_mul(3)?).ok()?)
                .ok()?,
            "MONTH" => current
                .checked_add(jiff::Span::new().try_months(-retain).ok()?)
                .ok()?,
            "DAY" => current
                .checked_add(jiff::Span::new().try_days(-retain).ok()?)
                .ok()?,
            "HOUR" => current
                .checked_add(jiff::Span::new().try_hours(-retain).ok()?)
                .ok()?,
            _ => return None,
        };
        format_auto_partition_time(&target, format)
    }

    /// Returns whether `partition_name` is a valid time-formatted partition name old enough that
    /// it may have expired under this table's retention policy.
    pub(crate) fn may_be_expired_partition(
        &self,
        partition_name: &str,
        now: jiff::Timestamp,
    ) -> bool {
        if partition_name == crate::metadata::HISTORICAL_PARTITION_VALUE {
            return false;
        }
        let Some(format) = self.resolved_time_format() else {
            return false;
        };
        if !is_valid_auto_partition_time(partition_name, format) {
            return false;
        }
        self.earliest_retained_partition(now)
            .is_some_and(|earliest| partition_name < earliest.as_str())
    }
}

/// Resolves a JDK `TimeZone.getTimeZone` ID (custom `GMT[+-]...` offset, legacy JDK short alias,
/// or exact-case IANA zone name without whitespace trimming), falling back to UTC/GMT for
/// unrecognized IDs.
fn parse_auto_partition_timezone(tz: &str) -> jiff::tz::TimeZone {
    if tz.is_empty() || tz == "UTC" || tz == "GMT" {
        return jiff::tz::TimeZone::UTC;
    }
    if let Some(offset) = parse_jdk_custom_gmt_offset(tz) {
        return jiff::tz::TimeZone::fixed(offset);
    }
    if let Some(zone) = resolve_jdk_timezone_alias(tz) {
        return zone;
    }
    // Match JDK `TimeZone.getTimeZone`: custom offsets must use exact `GMT[+-]...` syntax and
    // IANA zone IDs are matched case-sensitively without trimming whitespace.
    if tz.trim() != tz
        || tz.starts_with('+')
        || tz.starts_with('-')
        || tz.starts_with("UTC+")
        || tz.starts_with("UTC-")
        || tz.starts_with("utc+")
        || tz.starts_with("utc-")
        || tz.starts_with("gmt+")
        || tz.starts_with("gmt-")
    {
        return jiff::tz::TimeZone::UTC;
    }
    if let Ok(zone) = jiff::tz::TimeZone::get(tz)
        && (zone.iana_name() == Some(tz)
            || jiff::tz::db().available().any(|name| name.as_str() == tz))
    {
        return zone;
    }
    jiff::tz::TimeZone::UTC
}

/// Resolves JDK legacy 3-letter `TimeZone` / `ZoneId.SHORT_IDS` aliases not present in IANA tzdb.
fn resolve_jdk_timezone_alias(id: &str) -> Option<jiff::tz::TimeZone> {
    let fixed_hours = match id {
        "EST" => Some(-5),
        "MST" => Some(-7),
        "HST" => Some(-10),
        _ => None,
    };
    if let Some(hours) = fixed_hours {
        return jiff::tz::Offset::from_seconds(hours * 3600)
            .ok()
            .map(jiff::tz::TimeZone::fixed);
    }
    let canonical = match id {
        "ACT" => "Australia/Darwin",
        "AET" => "Australia/Sydney",
        "AGT" => "America/Argentina/Buenos_Aires",
        "ART" => "Africa/Cairo",
        "AST" => "America/Anchorage",
        "BET" => "America/Sao_Paulo",
        "BST" => "Asia/Dhaka",
        "CAT" => "Africa/Harare",
        "CNT" => "America/St_Johns",
        "CST" => "America/Chicago",
        "CTT" => "Asia/Shanghai",
        "EAT" => "Africa/Addis_Ababa",
        "ECT" => "Europe/Paris",
        "IET" => "America/Indiana/Indianapolis",
        "IST" => "Asia/Kolkata",
        "JST" => "Asia/Tokyo",
        "MIT" => "Pacific/Apia",
        "NET" => "Asia/Yerevan",
        "NST" => "Pacific/Auckland",
        "PLT" => "Asia/Karachi",
        "PNT" => "America/Phoenix",
        "PRT" => "America/Puerto_Rico",
        "PST" => "America/Los_Angeles",
        "SST" => "Pacific/Guadalcanal",
        "VST" => "Asia/Ho_Chi_Minh",
        _ => return None,
    };
    jiff::tz::TimeZone::get(canonical).ok()
}

fn parse_jdk_custom_gmt_offset(raw: &str) -> Option<jiff::tz::Offset> {
    let rest = raw.strip_prefix("GMT")?;
    let (sign, digits) = if let Some(r) = rest.strip_prefix('+') {
        (1i32, r)
    } else {
        let r = rest.strip_prefix('-')?;
        (-1i32, r)
    };
    let (hours, minutes) = if let Some((h, m)) = digits.split_once(':') {
        if !(1..=2).contains(&h.len())
            || m.len() != 2
            || !h.bytes().all(|b| b.is_ascii_digit())
            || !m.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        (h.parse::<i32>().ok()?, m.parse::<i32>().ok()?)
    } else {
        if !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        match digits.len() {
            1 | 2 => (digits.parse::<i32>().ok()?, 0),
            3 => (
                digits[..1].parse::<i32>().ok()?,
                digits[1..].parse::<i32>().ok()?,
            ),
            4 => (
                digits[..2].parse::<i32>().ok()?,
                digits[2..].parse::<i32>().ok()?,
            ),
            _ => return None,
        }
    };
    if !(0..=23).contains(&hours) || !(0..=59).contains(&minutes) {
        return None;
    }
    let total_seconds = sign * (hours * 3600 + minutes * 60);
    jiff::tz::Offset::from_seconds(total_seconds).ok()
}

/// Validates that `value` strictly matches a Java `DateTimeFormatter` auto-partition pattern
/// and represents a valid calendar date/time.
fn is_valid_auto_partition_time(value: &str, pattern: &str) -> bool {
    let pat_bytes = pattern.as_bytes();
    let mut pi = 0;
    let mut vi = 0;
    let mut in_literal = false;
    let mut year: Option<i16> = None;
    let mut quarter: Option<i8> = None;
    let mut month: Option<i8> = None;
    let mut day: Option<i8> = None;

    while pi < pat_bytes.len() {
        let ch = pat_bytes[pi] as char;
        if ch == '\'' {
            if pi + 1 < pat_bytes.len() && pat_bytes[pi + 1] == b'\'' {
                if !value[vi..].starts_with('\'') {
                    return false;
                }
                vi += 1;
                pi += 2;
            } else {
                in_literal = !in_literal;
                pi += 1;
            }
            continue;
        }
        if in_literal || !ch.is_ascii_alphabetic() {
            let Some(expected) = pattern[pi..].chars().next() else {
                return false;
            };
            let Some(actual) = value[vi..].chars().next() else {
                return false;
            };
            if actual != expected {
                return false;
            }
            pi += expected.len_utf8();
            vi += actual.len_utf8();
            continue;
        }
        let start = pi;
        while pi < pat_bytes.len() && pat_bytes[pi] as char == ch {
            pi += 1;
        }
        let width = pi - start;
        let Some(slice) = value.get(vi..vi + width) else {
            return false;
        };
        if !slice.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        vi += width;
        match (ch, width) {
            ('y' | 'u', 4) => {
                let Ok(y) = slice.parse::<i16>() else {
                    return false;
                };
                if year.is_some_and(|prev| prev != y) {
                    return false;
                }
                year = Some(y);
            }
            ('Q' | 'q', 1) => {
                let Ok(q) = slice.parse::<i8>() else {
                    return false;
                };
                if !(1..=4).contains(&q) || quarter.is_some_and(|prev| prev != q) {
                    return false;
                }
                quarter = Some(q);
            }
            ('M' | 'L', 2) => {
                let Ok(m) = slice.parse::<i8>() else {
                    return false;
                };
                if !(1..=12).contains(&m) || month.is_some_and(|prev| prev != m) {
                    return false;
                }
                month = Some(m);
            }
            ('d', 2) => {
                let Ok(d) = slice.parse::<i8>() else {
                    return false;
                };
                if !(1..=31).contains(&d) || day.is_some_and(|prev| prev != d) {
                    return false;
                }
                day = Some(d);
            }
            ('H', 2) => {
                let Ok(h) = slice.parse::<i8>() else {
                    return false;
                };
                if !(0..=23).contains(&h) {
                    return false;
                }
            }
            _ => return false,
        }
    }
    if in_literal || vi != value.len() {
        return false;
    }
    if let (Some(q), Some(m)) = (quarter, month) {
        if q != (m - 1) / 3 + 1 {
            return false;
        }
    }
    if let (Some(y), Some(m), Some(d)) = (year, month, day) {
        if jiff::civil::Date::new(y, m, d).is_err() {
            return false;
        }
    }
    true
}

/// Formats `dt` using a Java `DateTimeFormatter` auto-partition pattern (`y`/`u`, `Q`/`q`,
/// `M`/`L`, `d`, `H`, quoted literals, and non-letter separators).
fn format_auto_partition_time(dt: &jiff::Zoned, pattern: &str) -> Option<String> {
    let mut out = String::with_capacity(pattern.len() + 4);
    let bytes = pattern.as_bytes();
    let mut i = 0;
    let mut in_literal = false;
    while i < bytes.len() {
        let ch = bytes[i] as char;
        if ch == '\'' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                out.push('\'');
                i += 2;
            } else {
                in_literal = !in_literal;
                i += 1;
            }
            continue;
        }
        if in_literal || !ch.is_ascii_alphabetic() {
            let s = &pattern[i..];
            let c = s.chars().next()?;
            out.push(c);
            i += c.len_utf8();
            continue;
        }
        let start = i;
        while i < bytes.len() && bytes[i] as char == ch {
            i += 1;
        }
        let width = i - start;
        match (ch, width) {
            ('y' | 'u', 4) => {
                use std::fmt::Write;
                write!(&mut out, "{:04}", dt.year()).ok()?;
            }
            ('Q' | 'q', 1) => {
                use std::fmt::Write;
                let quarter = (dt.month() - 1) / 3 + 1;
                write!(&mut out, "{quarter}").ok()?;
            }
            ('M' | 'L', 2) => {
                use std::fmt::Write;
                write!(&mut out, "{:02}", dt.month()).ok()?;
            }
            ('d', 2) => {
                use std::fmt::Write;
                write!(&mut out, "{:02}", dt.day()).ok()?;
            }
            ('H', 2) => {
                use std::fmt::Write;
                write!(&mut out, "{:02}", dt.hour()).ok()?;
            }
            _ => return None,
        }
    }
    if in_literal {
        return None;
    }
    Some(out)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableConfig {
    pub properties: HashMap<String, String>,
}

/// Merge engine configured for a primary-key table.
///
/// The absence of `table.merge-engine` is the ordinary deduplicate/upsert
/// behavior. These explicit engines require semantics different from the
/// deduplicate current-view reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString)]
#[strum(ascii_case_insensitive)]
pub enum MergeEngineType {
    #[strum(serialize = "first_row")]
    FirstRow,
    #[strum(serialize = "versioned")]
    Versioned,
    #[strum(serialize = "aggregation")]
    Aggregation,
}

impl Display for MergeEngineType {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::FirstRow => "first_row",
            Self::Versioned => "versioned",
            Self::Aggregation => "aggregation",
        })
    }
}

impl TableConfig {
    pub fn from_properties(properties: HashMap<String, String>) -> Self {
        TableConfig { properties }
    }

    /// Returns whether lake storage is enabled for the table.
    ///
    /// A table may preconfigure `table.datalake.format` while leaving lake
    /// storage disabled, so callers must not infer enablement from the format.
    pub fn is_datalake_enabled(&self) -> Result<bool> {
        match self.properties.get("table.datalake.enabled") {
            None => Ok(false),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
            Some(value) => Err(Error::invalid_table(format!(
                "Invalid table.datalake.enabled {value:?}: expected true or false"
            ))),
        }
    }

    /// Returns whether historical partition access is enabled for the table.
    pub fn is_historical_partition_enabled(&self) -> Result<bool> {
        match self
            .properties
            .get("table.datalake.historical-partition.enabled")
        {
            None => Ok(false),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
            Some(value) => Err(Error::invalid_table(format!(
                "Invalid table.datalake.historical-partition.enabled {value:?}: expected true or false"
            ))),
        }
    }

    pub fn get_arrow_compression_info(&self) -> Result<ArrowCompressionInfo> {
        ArrowCompressionInfo::from_conf(&self.properties)
    }

    /// Returns the data lake format if configured, or None if not set.
    pub fn get_datalake_format(&self) -> Result<Option<DataLakeFormat>> {
        self.properties
            .get("table.datalake.format")
            .map(|f| f.parse().map_err(Error::from))
            .transpose()
    }

    pub fn get_kv_format(&self) -> Result<KvFormat> {
        // TODO: Consolidate configurations logic, constants, defaults in a single place
        const DEFAULT_KV_FORMAT: &str = "COMPACTED";
        let kv_format = self
            .properties
            .get("table.kv.format")
            .map(String::as_str)
            .unwrap_or(DEFAULT_KV_FORMAT);
        kv_format.parse().map_err(Into::into)
    }

    /// Returns the KV-format version of the table, defaulting to `1` when the
    /// `table.kv.format-version` property is absent. Matches Java's
    /// `TableConfig.getKvFormatVersion().orElse(1)` semantics.
    pub fn get_kv_format_version(&self) -> Result<i32> {
        const DEFAULT: i32 = 1;
        match self.properties.get("table.kv.format-version") {
            Some(v) => v.parse::<i32>().map_err(|e| {
                Error::invalid_table(format!("Invalid table.kv.format-version {v:?}: {e}"))
            }),
            None => Ok(DEFAULT),
        }
    }

    pub fn get_log_format(&self) -> Result<LogFormat> {
        // TODO: Consolidate configurations logic, constants, defaults in a single place
        const DEFAULT_LOG_FORMAT: &str = "ARROW";
        let log_format = self
            .properties
            .get("table.log.format")
            .map(String::as_str)
            .unwrap_or(DEFAULT_LOG_FORMAT);
        LogFormat::parse(log_format)
    }

    /// Returns the explicitly configured primary-key merge engine.
    ///
    /// `None` is the default deduplicate/upsert behavior.
    pub fn get_merge_engine_type(&self) -> Result<Option<MergeEngineType>> {
        self.properties
            .get("table.merge-engine")
            .map(|value| {
                value.parse().map_err(|error| {
                    Error::invalid_table(format!("Invalid table.merge-engine {value:?}: {error}"))
                })
            })
            .transpose()
    }

    pub fn get_auto_partition_strategy(&self) -> AutoPartitionStrategy {
        AutoPartitionStrategy::from(&self.properties)
    }

    /// Reads `table.statistics.columns`, which decides whether written batches
    /// carry the statistics the server prunes by.
    pub fn get_statistics_columns(&self) -> StatisticsColumns {
        match self.properties.get(TABLE_STATISTICS_COLUMNS) {
            None => StatisticsColumns::Disabled,
            Some(value) if value == "*" => StatisticsColumns::All,
            Some(value) => StatisticsColumns::Specified(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(str::to_string)
                    .collect(),
            ),
        }
    }
}

/// Which columns a table collects statistics for, mirroring Java's
/// `StatisticsColumnsConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatisticsColumns {
    /// The property is unset, so batches stay in the V0 format.
    Disabled,
    /// `*`, meaning every column whose type supports statistics.
    All,
    /// An explicit column list, taken as given.
    Specified(Vec<String>),
}

impl StatisticsColumns {
    pub fn is_enabled(&self) -> bool {
        !matches!(self, StatisticsColumns::Disabled)
    }
}

impl TableInfo {
    pub fn of(
        table_path: TablePath,
        table_id: i64,
        schema_id: i32,
        table_descriptor: TableDescriptor,
        created_time: i64,
        modified_time: i64,
    ) -> TableInfo {
        let TableDescriptor {
            schema,
            table_distribution,
            comment,
            partition_keys,
            properties,
            custom_properties,
        } = table_descriptor;
        let TableDistribution {
            bucket_count,
            bucket_keys,
        } = table_distribution.unwrap();
        TableInfo::new(
            table_path,
            table_id,
            schema_id,
            schema,
            bucket_keys,
            partition_keys,
            bucket_count.unwrap(),
            properties,
            custom_properties,
            comment,
            created_time,
            modified_time,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_path: TablePath,
        table_id: TableId,
        schema_id: i32,
        schema: Schema,
        bucket_keys: Vec<String>,
        partition_keys: Arc<[String]>,
        num_buckets: i32,
        properties: HashMap<String, String>,
        custom_properties: HashMap<String, String>,
        comment: Option<String>,
        created_time: i64,
        modified_time: i64,
    ) -> Self {
        let row_type = schema.row_type.clone();
        let primary_keys: Vec<String> = schema
            .primary_key_column_names()
            .iter()
            .map(|col| (*col).to_string())
            .collect();
        let physical_primary_keys =
            Self::generate_physical_primary_key(&primary_keys, &partition_keys);
        let table_config = TableConfig::from_properties(properties.clone());
        let stats_index_mapping = resolve_stats_index_mapping(&table_config, &row_type);

        TableInfo {
            table_path,
            table_id,
            schema_id,
            schema,
            row_type,
            primary_keys,
            physical_primary_keys,
            bucket_keys,
            partition_keys,
            num_buckets,
            properties,
            table_config,
            custom_properties,
            comment,
            created_time,
            modified_time,
            stats_index_mapping,
            bucket_count_epoch: 0,
        }
    }

    pub fn with_bucket_count_epoch(mut self, bucket_count_epoch: i64) -> Self {
        self.bucket_count_epoch = bucket_count_epoch;
        self
    }

    pub fn get_table_path(&self) -> &TablePath {
        &self.table_path
    }

    pub fn get_table_id(&self) -> i64 {
        self.table_id
    }

    pub fn get_schema_id(&self) -> i32 {
        self.schema_id
    }

    pub fn get_schema(&self) -> &Schema {
        &self.schema
    }

    pub fn get_row_type(&self) -> &RowType {
        &self.row_type
    }

    pub fn has_primary_key(&self) -> bool {
        !self.primary_keys.is_empty()
    }

    pub fn get_primary_keys(&self) -> &Vec<String> {
        &self.primary_keys
    }

    pub fn get_physical_primary_keys(&self) -> &[String] {
        &self.physical_primary_keys
    }

    pub fn has_bucket_key(&self) -> bool {
        !self.bucket_keys.is_empty()
    }

    pub fn is_default_bucket_key(&self) -> bool {
        if self.has_primary_key() {
            self.bucket_keys == self.physical_primary_keys
        } else {
            self.bucket_keys.is_empty()
        }
    }

    pub fn get_bucket_keys(&self) -> &[String] {
        &self.bucket_keys
    }

    pub fn is_partitioned(&self) -> bool {
        !self.partition_keys.is_empty()
    }

    pub fn is_auto_partitioned(&self) -> bool {
        self.is_partitioned()
            && self
                .table_config
                .get_auto_partition_strategy()
                .is_auto_partition_enabled()
    }

    pub fn get_partition_keys(&self) -> &Arc<[String]> {
        &self.partition_keys
    }

    pub fn get_num_buckets(&self) -> i32 {
        self.num_buckets
    }

    /// Above 0, `bucket.num` has changed and partitions may differ from `num_buckets`.
    pub fn get_bucket_count_epoch(&self) -> i64 {
        self.bucket_count_epoch
    }

    pub fn get_properties(&self) -> &HashMap<String, String> {
        &self.properties
    }

    /// Column indices, in order, that written batches collect statistics for.
    ///
    /// Empty when the table has not enabled statistics. `*` keeps only the
    /// columns whose type supports statistics, while an explicit list is taken
    /// as given: the server already rejects an unsupported type when the table
    /// is created or altered, so the client trusts it as Java's does.
    ///
    /// # Errors
    /// Returns an error if a named column is absent from the table schema.
    pub fn get_stats_index_mapping(&self) -> Result<&[usize]> {
        match &self.stats_index_mapping {
            Ok(mapping) => Ok(mapping),
            Err(message) => Err(IllegalArgument {
                message: message.clone(),
            }),
        }
    }

    pub fn get_table_config(&self) -> &TableConfig {
        &self.table_config
    }

    pub fn get_custom_properties(&self) -> &HashMap<String, String> {
        &self.custom_properties
    }

    pub fn get_comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }

    pub fn get_created_time(&self) -> i64 {
        self.created_time
    }

    pub fn get_modified_time(&self) -> i64 {
        self.modified_time
    }

    pub fn to_table_descriptor(&self) -> Result<TableDescriptor> {
        let mut builder = TableDescriptor::builder()
            .schema(self.schema.clone())
            .partitioned_by(self.partition_keys.to_vec())
            .distributed_by(Some(self.num_buckets), self.bucket_keys.clone())
            .properties(self.properties.clone())
            .custom_properties(self.custom_properties.clone());

        if let Some(comment) = &self.comment {
            builder = builder.comment(comment.clone());
        }

        builder.build()
    }

    fn generate_physical_primary_key(
        primary_keys: &[String],
        partition_keys: &[String],
    ) -> Vec<String> {
        primary_keys
            .iter()
            .filter(|pk| !partition_keys.contains(*pk))
            .cloned()
            .collect()
    }
}

impl Display for TableInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TableInfo{{ table_path={:?}, table_id={}, schema_id={}, schema={:?}, physical_primary_keys={:?}, bucket_keys={:?}, partition_keys={:?}, num_buckets={}, properties={:?}, custom_properties={:?}, comment={:?}, created_time={}, modified_time={} }}",
            self.table_path,
            self.table_id,
            self.schema_id,
            self.schema,
            self.physical_primary_keys,
            self.bucket_keys,
            self.partition_keys,
            self.num_buckets,
            self.properties,
            self.custom_properties,
            self.comment,
            self.created_time,
            self.modified_time
        )
    }
}

/// The owner of a bucket layout: a non-partitioned table, or one partition of a partitioned table.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum TableOrPartition {
    Table(TableId),
    Partition(PartitionId),
}

impl TableOrPartition {
    /// Returns the partition when `partition_id` is set, otherwise the table.
    pub fn of(table_id: TableId, partition_id: Option<PartitionId>) -> Self {
        match partition_id {
            Some(partition_id) => TableOrPartition::Partition(partition_id),
            None => TableOrPartition::Table(table_id),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Hash, PartialEq, Eq)]
pub struct TableBucket {
    table_id: TableId,
    partition_id: Option<PartitionId>,
    bucket: BucketId,
}

impl TableBucket {
    pub fn new(table_id: TableId, bucket: BucketId) -> Self {
        Self {
            table_id,
            partition_id: None,
            bucket,
        }
    }

    pub fn new_with_partition(
        table_id: TableId,
        partition_id: Option<PartitionId>,
        bucket: BucketId,
    ) -> Self {
        TableBucket {
            table_id,
            partition_id,
            bucket,
        }
    }

    pub fn table_id(&self) -> TableId {
        self.table_id
    }

    pub fn bucket_id(&self) -> BucketId {
        self.bucket
    }

    pub fn partition_id(&self) -> Option<PartitionId> {
        self.partition_id
    }

    pub fn table_or_partition(&self) -> TableOrPartition {
        TableOrPartition::of(self.table_id, self.partition_id)
    }

    pub fn to_pb(&self) -> crate::proto::PbTableBucket {
        crate::proto::PbTableBucket {
            table_id: self.table_id,
            partition_id: self.partition_id,
            bucket_id: self.bucket,
        }
    }

    pub fn from_pb(pb: &crate::proto::PbTableBucket) -> Self {
        Self {
            table_id: pb.table_id,
            partition_id: pb.partition_id,
            bucket: pb.bucket_id,
        }
    }
}

impl Display for TableBucket {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if let Some(partition_id) = self.partition_id {
            write!(
                f,
                "TableBucket(table_id={}, partition_id={}, bucket={})",
                self.table_id, partition_id, self.bucket
            )
        } else {
            write!(
                f,
                "TableBucket(table_id={}, bucket={})",
                self.table_id, self.bucket
            )
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LakeSnapshot {
    pub snapshot_id: SnapshotId,
    pub table_buckets_offset: HashMap<TableBucket, i64>,
}

impl LakeSnapshot {
    pub fn new(snapshot_id: SnapshotId, table_buckets_offset: HashMap<TableBucket, i64>) -> Self {
        Self {
            snapshot_id,
            table_buckets_offset,
        }
    }

    pub fn snapshot_id(&self) -> SnapshotId {
        self.snapshot_id
    }

    pub fn table_buckets_offset(&self) -> &HashMap<TableBucket, i64> {
        &self.table_buckets_offset
    }
}

/// Tests for [`TablePath`].
#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::DataTypes;

    #[test]
    fn invalid_primary_keys_are_rejected() {
        for (primary_keys, expected_message) in [
            (
                Vec::<&str>::new(),
                "Primary key constraint must be defined for at least a single column.",
            ),
            (
                vec!["id", "id"],
                "Primary key constraint must not contain duplicate columns.",
            ),
        ] {
            let err = Schema::builder()
                .column("id", DataTypes::int())
                .primary_key(primary_keys)
                .unwrap()
                .build()
                .unwrap_err();

            assert!(
                err.to_string().contains(expected_message),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn blank_column_names_are_rejected() {
        let err = Schema::builder()
            .column(" \t", DataTypes::int())
            .build()
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("Field names must contain at least one non-whitespace character."),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn multiple_primary_keys_are_rejected() {
        let err = Schema::builder()
            .column("id", DataTypes::int())
            .primary_key(["id"])
            .unwrap()
            .primary_key_named("another_pk", vec!["id"])
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("Multiple primary keys are not supported."),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn invalid_nested_row_field_names_are_rejected() {
        let err = Schema::builder()
            .column(
                "payload",
                DataTypes::array(DataTypes::map(
                    DataTypes::string(),
                    DataTypes::row(vec![
                        DataTypes::field("value", DataTypes::int()),
                        DataTypes::field("value", DataTypes::bigint()),
                    ]),
                )),
            )
            .build()
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("Field names must be unique. Found duplicates:"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn table_config_parses_explicit_merge_engines_and_keeps_default_deduplicate() {
        let default = TableConfig::from_properties(HashMap::new());
        assert_eq!(default.get_merge_engine_type().unwrap(), None);

        for (value, expected) in [
            ("first_row", MergeEngineType::FirstRow),
            ("VERSIONED", MergeEngineType::Versioned),
            ("aggregation", MergeEngineType::Aggregation),
        ] {
            let config = TableConfig::from_properties(HashMap::from([(
                "table.merge-engine".to_string(),
                value.to_string(),
            )]));
            assert_eq!(config.get_merge_engine_type().unwrap(), Some(expected));
        }
    }

    #[test]
    fn table_config_rejects_unknown_merge_engine() {
        let config = TableConfig::from_properties(HashMap::from([(
            "table.merge-engine".to_string(),
            "deduplicate".to_string(),
        )]));

        assert!(config.get_merge_engine_type().is_err());
    }

    #[test]
    fn table_config_distinguishes_lake_format_from_lake_enablement() {
        let format_only = TableConfig::from_properties(HashMap::from([(
            "table.datalake.format".to_string(),
            "paimon".to_string(),
        )]));
        assert!(!format_only.is_datalake_enabled().unwrap());

        let enabled = TableConfig::from_properties(HashMap::from([
            ("table.datalake.enabled".to_string(), "TRUE".to_string()),
            ("table.datalake.format".to_string(), "paimon".to_string()),
        ]));
        assert!(enabled.is_datalake_enabled().unwrap());
    }

    #[test]
    fn table_config_rejects_invalid_lake_enablement() {
        let config = TableConfig::from_properties(HashMap::from([(
            "table.datalake.enabled".to_string(),
            "yes".to_string(),
        )]));

        assert!(config.is_datalake_enabled().is_err());
    }

    #[test]
    fn table_config_parses_historical_partition_enablement() {
        let default = TableConfig::from_properties(HashMap::new());
        assert!(!default.is_historical_partition_enabled().unwrap());

        let enabled = TableConfig::from_properties(HashMap::from([(
            "table.datalake.historical-partition.enabled".to_string(),
            "TRUE".to_string(),
        )]));
        assert!(enabled.is_historical_partition_enabled().unwrap());

        let disabled = TableConfig::from_properties(HashMap::from([(
            "table.datalake.historical-partition.enabled".to_string(),
            "false".to_string(),
        )]));
        assert!(!disabled.is_historical_partition_enabled().unwrap());

        let invalid = TableConfig::from_properties(HashMap::from([(
            "table.datalake.historical-partition.enabled".to_string(),
            "yes".to_string(),
        )]));
        assert!(invalid.is_historical_partition_enabled().is_err());
    }

    #[test]
    fn auto_partition_strategy_detects_potentially_expired_partitions() {
        let now: jiff::Timestamp = "2026-08-24T00:00:00Z".parse().unwrap();

        let hour = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.enabled".to_string(),
                "true".to_string(),
            ),
            (
                "table.auto-partition.time-unit".to_string(),
                "HOUR".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "48".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "UTC".to_string(),
            ),
        ]));
        assert!(hour.may_be_expired_partition("2026082123", now));
        assert!(!hour.may_be_expired_partition("2026082200", now));
        assert!(!hour.may_be_expired_partition(crate::metadata::HISTORICAL_PARTITION_VALUE, now));

        let day_custom = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.enabled".to_string(),
                "true".to_string(),
            ),
            (
                "table.auto-partition.time-unit".to_string(),
                "DAY".to_string(),
            ),
            (
                "table.auto-partition.time-format".to_string(),
                "yyyy-MM-dd".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "7".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "GMT+8".to_string(),
            ),
        ]));
        assert_eq!(
            day_custom.earliest_retained_partition(now).as_deref(),
            Some("2026-08-17")
        );
        assert!(day_custom.may_be_expired_partition("2026-08-16", now));
        assert!(!day_custom.may_be_expired_partition("2026-08-17", now));
        assert!(!day_custom.may_be_expired_partition("20260816", now));

        let quarter = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.enabled".to_string(),
                "true".to_string(),
            ),
            (
                "table.auto-partition.time-unit".to_string(),
                "QUARTER".to_string(),
            ),
            (
                "table.auto-partition.time-format".to_string(),
                "yyyy'Q'Q".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "2".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "UTC".to_string(),
            ),
        ]));
        assert_eq!(
            quarter.earliest_retained_partition(now).as_deref(),
            Some("2026Q1")
        );
        assert!(quarter.may_be_expired_partition("2025Q4", now));
        assert!(!quarter.may_be_expired_partition("2026Q1", now));
        assert!(!quarter.may_be_expired_partition("2025Q0", now));
        assert!(!quarter.may_be_expired_partition("2025Q5", now));

        let month = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.time-unit".to_string(),
                "MONTH".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "3".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "UTC".to_string(),
            ),
        ]));
        assert_eq!(
            month.earliest_retained_partition(now).as_deref(),
            Some("202605")
        );

        let year = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.time-unit".to_string(),
                "YEAR".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "2".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "UTC".to_string(),
            ),
        ]));
        assert_eq!(
            year.earliest_retained_partition(now).as_deref(),
            Some("2024")
        );

        let infinite = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.time-unit".to_string(),
                "DAY".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "-1".to_string(),
            ),
        ]));
        assert_eq!(infinite.earliest_retained_partition(now), None);
        assert!(!infinite.may_be_expired_partition("19990101", now));

        let iana_tz = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.time-unit".to_string(),
                "DAY".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "1".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "Asia/Shanghai".to_string(),
            ),
        ]));
        let boundary_now: jiff::Timestamp = "2026-08-23T16:30:00Z".parse().unwrap();
        assert_eq!(
            iana_tz.earliest_retained_partition(boundary_now).as_deref(),
            Some("20260823")
        );

        for (tz, expected_earliest, expected_20260816_expired) in [
            ("Asia/Shanghai", "20260817", true),
            ("asia/shanghai", "20260816", false),
            (" Asia/Shanghai ", "20260816", false),
            ("Etc/GMT-8", "20260817", true),
            ("PRC", "20260817", true),
            ("GMT+0800", "20260817", true),
            (" GMT+0800 ", "20260816", false),
            ("GMT+08:00", "20260817", true),
            ("GMT+08", "20260817", true),
            ("GMT+830", "20260817", true),
            ("GMT+8:30", "20260817", true),
            ("UTC+0800", "20260816", false),
            ("+0800", "20260816", false),
            ("gmt+0800", "20260816", false),
            ("GMT+0530", "20260816", false),
            ("GMT-0530", "20260816", false),
            ("GMT-05:30", "20260816", false),
            ("GMT++8", "20260816", false),
            ("GMT+2400", "20260816", false),
            ("GMT+0860", "20260816", false),
            ("GMT+8:5", "20260816", false),
        ] {
            let strat = AutoPartitionStrategy::from(&HashMap::from([
                (
                    "table.auto-partition.time-unit".to_string(),
                    "DAY".to_string(),
                ),
                (
                    "table.auto-partition.num-retention".to_string(),
                    "7".to_string(),
                ),
                ("table.auto-partition.time-zone".to_string(), tz.to_string()),
            ]));
            assert_eq!(
                strat.earliest_retained_partition(boundary_now).as_deref(),
                Some(expected_earliest),
                "timezone={tz}"
            );
            assert_eq!(
                strat.may_be_expired_partition("20260816", boundary_now),
                expected_20260816_expired,
                "timezone={tz}"
            );
            assert!(!strat.may_be_expired_partition("000", boundary_now));
            assert!(!strat.may_be_expired_partition("2020-01-01", boundary_now));
            assert!(!strat.may_be_expired_partition("20200230", boundary_now));
            assert!(!strat.may_be_expired_partition("20210229", boundary_now));
            assert!(strat.may_be_expired_partition("20200229", boundary_now));
        }

        let neg_boundary_now: jiff::Timestamp = "2026-08-24T02:00:00Z".parse().unwrap();
        for (tz, expected_earliest, expected_20260816_expired) in [
            ("UTC", "20260817", true),
            ("UTC-0800", "20260817", true),
            ("-0800", "20260817", true),
            ("GMT-0530", "20260816", false),
            ("GMT-05:30", "20260816", false),
            ("GMT-0800", "20260816", false),
        ] {
            let strat = AutoPartitionStrategy::from(&HashMap::from([
                (
                    "table.auto-partition.time-unit".to_string(),
                    "DAY".to_string(),
                ),
                (
                    "table.auto-partition.num-retention".to_string(),
                    "7".to_string(),
                ),
                ("table.auto-partition.time-zone".to_string(), tz.to_string()),
            ]));
            assert_eq!(
                strat
                    .earliest_retained_partition(neg_boundary_now)
                    .as_deref(),
                Some(expected_earliest),
                "timezone={tz}"
            );
            assert_eq!(
                strat.may_be_expired_partition("20260816", neg_boundary_now),
                expected_20260816_expired,
                "timezone={tz}"
            );
        }

        let ist_boundary_now: jiff::Timestamp = "2026-08-23T20:00:00Z".parse().unwrap();
        for (tz, expected_earliest, expected_20260816_expired) in [
            ("IST", "20260817", true),
            ("Asia/Kolkata", "20260817", true),
            ("GMT+0530", "20260817", true),
            ("Invalid/Zone", "20260816", false),
        ] {
            let strat = AutoPartitionStrategy::from(&HashMap::from([
                (
                    "table.auto-partition.time-unit".to_string(),
                    "DAY".to_string(),
                ),
                (
                    "table.auto-partition.num-retention".to_string(),
                    "7".to_string(),
                ),
                ("table.auto-partition.time-zone".to_string(), tz.to_string()),
            ]));
            assert_eq!(
                strat
                    .earliest_retained_partition(ist_boundary_now)
                    .as_deref(),
                Some(expected_earliest),
                "timezone={tz}"
            );
            assert_eq!(
                strat.may_be_expired_partition("20260816", ist_boundary_now),
                expected_20260816_expired,
                "timezone={tz}"
            );
        }

        let blank_format = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.time-unit".to_string(),
                "DAY".to_string(),
            ),
            (
                "table.auto-partition.time-format".to_string(),
                "   ".to_string(),
            ),
            (
                "table.auto-partition.num-retention".to_string(),
                "7".to_string(),
            ),
            (
                "table.auto-partition.time-zone".to_string(),
                "UTC".to_string(),
            ),
        ]));
        assert_eq!(
            blank_format.earliest_retained_partition(now).as_deref(),
            Some("20260817")
        );

        let invalid_format = AutoPartitionStrategy::from(&HashMap::from([
            (
                "table.auto-partition.time-unit".to_string(),
                "DAY".to_string(),
            ),
            (
                "table.auto-partition.time-format".to_string(),
                "yyyy-'unclosed".to_string(),
            ),
        ]));
        assert_eq!(invalid_format.earliest_retained_partition(now), None);
    }

    #[test]
    fn auto_increment_column_requires_a_primary_key_table() {
        let err = Schema::builder()
            .column("id", DataTypes::int())
            .column("seq", DataTypes::bigint())
            .enable_auto_increment("seq")
            .unwrap()
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Auto increment column can only be used in primary-key table."),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn auto_increment_column_can_not_be_a_primary_key_column() {
        let err = Schema::builder()
            .column("id", DataTypes::bigint())
            .column("name", DataTypes::string())
            .primary_key(["id"])
            .unwrap()
            .enable_auto_increment("id")
            .unwrap()
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Auto increment column can not be used as the primary key."),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn auto_increment_column_must_be_int_or_bigint() {
        let err = Schema::builder()
            .column("id", DataTypes::int())
            .column("seq", DataTypes::string())
            .primary_key(["id"])
            .unwrap()
            .enable_auto_increment("seq")
            .unwrap()
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("The data type of auto increment column must be INT or BIGINT."),
            "unexpected error: {err}"
        );

        for accepted in [DataTypes::int(), DataTypes::bigint()] {
            Schema::builder()
                .column("id", DataTypes::int())
                .column("seq", accepted)
                .primary_key(["id"])
                .unwrap()
                .enable_auto_increment("seq")
                .unwrap()
                .build()
                .expect("INT and BIGINT auto increment columns should be accepted");
        }
    }

    #[test]
    fn test_validate() {
        // assert valid name
        let path = TablePath::new("db_2-abc3".to_string(), "table-1_abc_2".to_string());
        assert!(TablePath::detect_invalid_name(path.database()).is_none());
        assert!(TablePath::detect_invalid_name(path.table()).is_none());
        assert_eq!(path.to_string(), "db_2-abc3.table-1_abc_2");

        // assert invalid name prefix
        assert!(
            TablePath::validate_prefix("__table-1")
                .unwrap()
                .contains("'__' is not allowed as prefix")
        );

        // check max length
        let long_name = "a".repeat(200);
        assert!(TablePath::detect_invalid_name(&long_name).is_none());

        // assert invalid names
        assert_invalid_name("*abc", "'*abc' contains one or more characters other than");
        assert_invalid_name(
            "table.abc",
            "'table.abc' contains one or more characters other than",
        );
        assert_invalid_name("", "the empty string is not allowed");
        assert_invalid_name(" ", "' ' contains one or more characters other than");
        assert_invalid_name(".", "'.' is not allowed");
        assert_invalid_name("..", "'..' is not allowed");
        let invalid_long_name = "a".repeat(201);
        assert_invalid_name(
            &invalid_long_name,
            &format!(
                "the length of '{invalid_long_name}' is longer than the max allowed length {MAX_NAME_LENGTH}"
            ),
        );
    }

    fn assert_invalid_name(name: &str, expected_message: &str) {
        let result = TablePath::detect_invalid_name(name);
        assert!(
            result.is_some(),
            "Expected '{name}' to be invalid, but it was valid"
        );
        assert!(
            result.as_ref().unwrap().contains(expected_message),
            "Expected message containing '{}', but got '{}'",
            expected_message,
            result.unwrap()
        );
    }

    #[test]
    fn test_is_auto_partitioned() {
        let schema = Schema::builder()
            .column("id", DataTypes::int())
            .column("name", DataTypes::string())
            .primary_key(vec!["id".to_string()])
            .unwrap()
            .build()
            .unwrap();

        let table_path = TablePath::new("db".to_string(), "tbl".to_string());

        // 1. Not partitioned, auto partition disabled
        let mut properties = HashMap::new();
        let table_info = TableInfo::new(
            table_path.clone(),
            1,
            1,
            schema.clone(),
            vec!["id".to_string()],
            Arc::from(vec![]), // No partition keys
            1,
            properties.clone(),
            HashMap::new(),
            None,
            0,
            0,
        );
        assert!(!table_info.is_auto_partitioned());

        // 2. Not partitioned, auto partition enabled
        properties.insert(
            "table.auto-partition.enabled".to_string(),
            "true".to_string(),
        );
        let table_info = TableInfo::new(
            table_path.clone(),
            1,
            1,
            schema.clone(),
            vec!["id".to_string()],
            Arc::from(vec![]), // No partition keys
            1,
            properties.clone(),
            HashMap::new(),
            None,
            0,
            0,
        );
        assert!(!table_info.is_auto_partitioned());

        // 3. Partitioned, auto partition disabled
        properties.insert(
            "table.auto-partition.enabled".to_string(),
            "false".to_string(),
        );
        let table_info = TableInfo::new(
            table_path.clone(),
            1,
            1,
            schema.clone(),
            vec!["id".to_string()],
            Arc::from(vec!["name".to_string()]), // Partition keys
            1,
            properties.clone(),
            HashMap::new(),
            None,
            0,
            0,
        );
        assert!(!table_info.is_auto_partitioned());

        // 4. Partitioned, auto partition enabled
        properties.insert(
            "table.auto-partition.enabled".to_string(),
            "true".to_string(),
        );
        let table_info = TableInfo::new(
            table_path.clone(),
            1,
            1,
            schema.clone(),
            vec!["id".to_string()],
            Arc::from(vec!["name".to_string()]), // Partition keys
            1,
            properties.clone(),
            HashMap::new(),
            None,
            0,
            0,
        );
        assert!(table_info.is_auto_partitioned());
    }

    #[test]
    fn table_descriptor_builder_requires_schema() {
        let result = TableDescriptor::builder().build();

        assert!(matches!(
            result,
            Err(Error::IllegalArgument { message }) if message == "Schema must be set"
        ));
    }

    fn stats_table(property: Option<&str>) -> TableInfo {
        let schema = Schema::builder()
            .column("id", DataTypes::int())
            .column("name", DataTypes::string())
            .column("payload", DataTypes::bytes())
            .build()
            .expect("schema");
        let mut descriptor = TableDescriptor::builder()
            .schema(schema)
            .distributed_by(Some(1), vec![]);
        if let Some(value) = property {
            descriptor = descriptor.property(TABLE_STATISTICS_COLUMNS, value);
        }
        TableInfo::of(
            TablePath::new("db", "tbl"),
            1,
            1,
            descriptor.build().expect("descriptor"),
            0,
            0,
        )
    }

    #[test]
    fn statistics_are_disabled_without_the_property() {
        let table = stats_table(None);
        assert_eq!(
            table.get_table_config().get_statistics_columns(),
            StatisticsColumns::Disabled
        );
        assert!(table.get_stats_index_mapping().expect("mapping").is_empty());
    }

    #[test]
    fn star_keeps_only_columns_whose_type_supports_statistics() {
        let table = stats_table(Some("*"));
        assert_eq!(
            table.get_table_config().get_statistics_columns(),
            StatisticsColumns::All
        );
        // BYTES has no statistics support, so the payload column drops out.
        assert_eq!(
            table.get_stats_index_mapping().expect("mapping"),
            vec![0, 1]
        );
    }

    #[test]
    fn a_named_list_is_taken_as_given_and_trimmed() {
        let table = stats_table(Some(" name , id "));
        assert_eq!(
            table.get_table_config().get_statistics_columns(),
            StatisticsColumns::Specified(vec!["name".to_string(), "id".to_string()])
        );
        // Order follows the property, not the schema.
        assert_eq!(
            table.get_stats_index_mapping().expect("mapping"),
            vec![1, 0]
        );
    }

    #[test]
    fn an_unknown_statistics_column_is_rejected() {
        let table = stats_table(Some("nope"));
        assert!(matches!(
            table.get_stats_index_mapping(),
            Err(Error::IllegalArgument { .. })
        ));
    }
}
