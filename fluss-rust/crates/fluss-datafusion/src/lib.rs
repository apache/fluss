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

#![doc = include_str!("../README.md")]

mod boundary;
mod catalog;
mod filter;
mod memory;
mod scan;
mod sink;
mod table;

pub use catalog::{FlussCatalogProvider, FlussSchemaProvider};
pub use table::FlussTableProvider;

use datafusion::common::error::GenericError;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use fluss::client::FlussConnection;
use std::sync::Arc;

/// Registers the Fluss cluster behind `connection` as the catalog `name`.
///
/// Returns the catalog, so that the caller can [refresh](FlussCatalogProvider::refresh) it.
pub async fn register_fluss(
    ctx: &SessionContext,
    name: &str,
    connection: Arc<FlussConnection>,
) -> Result<Arc<FlussCatalogProvider>> {
    let catalog = Arc::new(FlussCatalogProvider::try_new(connection).await?);
    catalog.clone().register(ctx, name);
    Ok(catalog)
}

/// Keeps the client error as the source, so that callers can downcast it.
fn external(error: impl Into<GenericError>) -> DataFusionError {
    DataFusionError::External(error.into())
}
