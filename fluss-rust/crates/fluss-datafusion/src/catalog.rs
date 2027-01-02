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

//! Fluss databases and tables as DataFusion schemas and tables.

use crate::boundary::ShareReadBoundary;
use crate::{FlussTableProvider, external};
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::Result;
use datafusion::logical_expr::TableType;
use datafusion::prelude::SessionContext;
use fluss::client::FlussConnection;
use fluss::error::FlussError;
use fluss::metadata::TablePath;
use futures::{StreamExt, TryStreamExt};
use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, RwLock};

/// `orders$lake` is the part of the table `orders` that is already in the lake.
const LAKE_SUFFIX: &str = "$lake";

/// Can hold credentials, so `Debug` prints only the names.
#[derive(Clone, Default)]
struct LakeProperties(HashMap<String, String>);

impl Debug for LakeProperties {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// A Fluss cluster as a DataFusion catalog.
///
/// DataFusion lists names synchronously, so the catalog keeps the names it saw on creation or on
/// the last [`refresh`](Self::refresh). Only listings such as `SHOW TABLES` use them: a query
/// always asks the cluster for its tables, including the ones created later.
#[derive(Debug)]
pub struct FlussCatalogProvider {
    connection: Arc<FlussConnection>,
    /// Table names by database.
    names: RwLock<BTreeMap<String, Vec<String>>>,
    lake_properties: LakeProperties,
}

impl FlussCatalogProvider {
    /// Creates the catalog and lists its databases and tables.
    pub async fn try_new(connection: Arc<FlussConnection>) -> Result<Self> {
        let names = RwLock::new(list_names(&connection).await?);
        Ok(Self {
            connection,
            names,
            lake_properties: LakeProperties::default(),
        })
    }

    /// Sets properties for reading lake files, such as storage credentials.
    ///
    /// They override the properties of the tables and have the same names, for example
    /// `table.datalake.paimon.s3.access-key`.
    pub fn with_lake_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.lake_properties = LakeProperties(properties);
        self
    }

    /// Adds the catalog to the session as `name`.
    ///
    /// Use this instead of [`SessionContext::register_catalog`]: it also lets a query that uses a
    /// table more than once read the same rows each time.
    pub fn register(self: Arc<Self>, ctx: &SessionContext, name: &str) {
        ctx.register_catalog(name, self);
        let state = ctx.state();
        let mut rules = state.optimizers().iter();
        if !rules.any(|rule| rule.name() == ShareReadBoundary::NAME) {
            ctx.add_analyzer_rule(Arc::new(ShareReadBoundary));
            ctx.add_optimizer_rule(Arc::new(ShareReadBoundary));
        }
    }

    /// Lists the databases and tables again.
    pub async fn refresh(&self) -> Result<()> {
        let names = list_names(&self.connection).await?;
        *self.names.write().unwrap() = names;
        Ok(())
    }
}

impl CatalogProvider for FlussCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.names.read().unwrap().keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        // An unknown database may be newer than the listing.
        let tables = self.names.read().unwrap().get(name).cloned();
        Some(Arc::new(FlussSchemaProvider {
            connection: self.connection.clone(),
            database: name.to_string(),
            tables: tables.unwrap_or_default(),
            lake_properties: self.lake_properties.clone(),
        }))
    }
}

async fn list_names(connection: &FlussConnection) -> Result<BTreeMap<String, Vec<String>>> {
    let admin = connection.get_admin().map_err(external)?;
    let databases = admin.list_databases().await.map_err(external)?;
    futures::stream::iter(databases)
        .map(|database| async {
            let tables = match admin.list_tables(&database).await {
                // Dropped after the databases were listed.
                Err(error) if error.api_error() == Some(FlussError::DatabaseNotExist) => vec![],
                tables => tables.map_err(external)?,
            };
            Ok((database, tables))
        })
        .buffered(8)
        .try_collect()
        .await
}

/// A Fluss database as a DataFusion schema.
#[derive(Debug)]
pub struct FlussSchemaProvider {
    connection: Arc<FlussConnection>,
    database: String,
    /// Listed table names, see [`FlussCatalogProvider`].
    tables: Vec<String>,
    lake_properties: LakeProperties,
}

#[async_trait]
impl SchemaProvider for FlussSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.tables.clone()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let admin = self.connection.get_admin().map_err(external)?;
        // Fluss doesn't allow `$` in table names.
        let (name, lake_only) = match name.strip_suffix(LAKE_SUFFIX) {
            Some(name) => (name, true),
            None => (name, false),
        };
        let table_path = TablePath::new(self.database.as_str(), name);
        let table_info = match admin.get_table_info(&table_path).await {
            Ok(table_info) => table_info,
            Err(error)
                if matches!(
                    error.api_error(),
                    Some(FlussError::TableNotExist | FlussError::DatabaseNotExist)
                ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(external(error)),
        };
        let table = FlussTableProvider::try_new(self.connection.clone(), table_info)?
            .with_lake_properties(self.lake_properties.0.clone())
            .with_lake_only(lake_only);
        Ok(Some(Arc::new(table)))
    }

    /// Avoids loading every table for `SHOW TABLES`.
    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        Ok(self.table_exist(name).then_some(TableType::Base))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.iter().any(|table| table == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lake_property_values_are_not_printed() {
        let properties = HashMap::from([("secret-key".to_string(), "hidden".to_string())]);
        let printed = format!("{:?}", LakeProperties(properties));
        assert_eq!(printed, r#"{"secret-key"}"#);
    }
}
