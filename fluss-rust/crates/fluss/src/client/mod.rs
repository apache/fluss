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

mod admin;
mod admin_gateway;
mod connection;
mod credentials;
pub mod lookup;
mod metadata;
mod schema_getter;
mod table;
mod write;

pub use admin::*;
pub use connection::*;
pub use credentials::*;
pub use lookup::LookupClient;
pub use metadata::*;
pub(crate) use schema_getter::ClientSchemaGetter;
pub use table::*;
pub use write::*;

mod consumer_offsets;
pub use consumer_offsets::{
    ConsumerGroupOptions, ConsumerOffsetReset, DeleteConsumerError, DeleteConsumerResult,
    OffsetAndMetadata, OffsetCommitError, OffsetCommitOutcome, OffsetCommitResult,
};
