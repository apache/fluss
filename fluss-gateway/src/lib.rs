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

//! Stateless REST gateway for Apache Fluss.
//!
//! [`auth::Authenticator`] and [`GatewayBuilder`] provide compile-time extension points.
//! Provider implementations and their registration belong in downstream executables;
//! the community binary uses only built-in providers.
//!
//! # Statelessness contract
//!
//! The gateway has no client session store, cursor store, or replay cache. Immutable credential stores,
//! connection pools, and schema caches are process services, not per-client sessions. Requests carry their
//! own credentials and operation context, so instances can be added or removed behind a load balancer.

pub mod auth;
pub mod backend;
mod builder;
pub mod config;
pub mod error;
pub mod lifecycle;
pub mod observability;
pub mod protocol;

pub use builder::GatewayBuilder;
