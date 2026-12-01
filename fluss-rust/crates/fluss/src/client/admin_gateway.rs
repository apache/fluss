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

use super::Metadata;
use crate::cluster::ServerNode;
use crate::error::{Error, FlussError, Result};
use crate::metadata::TablePath;
use crate::proto::MetadataResponse;
use crate::rpc::message::{ReadType, RequestBody, WriteType};
use crate::rpc::{RpcClient, RpcError};
use arc_swap::ArcSwap;
use std::future::Future;
use std::io::Cursor;
use std::sync::Arc;
use tokio::sync::OnceCell;

#[derive(Clone, Copy, Debug)]
pub(super) enum GatewayTarget {
    TabletServer,
    Coordinator,
}

impl GatewayTarget {
    pub(super) fn is_available(self, response: &MetadataResponse) -> bool {
        match self {
            Self::TabletServer => !response.tablet_servers.is_empty(),
            Self::Coordinator => response.coordinator_server.is_some(),
        }
    }

    pub(super) fn needs_refresh(error: &Error) -> bool {
        error.is_retriable() || matches!(error, Error::InvalidServerType { .. })
    }
}

pub(super) struct RetryableGateway {
    target: GatewayTarget,
    metadata: Arc<Metadata>,
    client: Arc<RpcClient>,
    refresh: ArcSwap<OnceCell<()>>,
}

impl RetryableGateway {
    pub(super) fn new(
        target: GatewayTarget,
        metadata: Arc<Metadata>,
        client: Arc<RpcClient>,
    ) -> Self {
        Self {
            target,
            metadata,
            client,
            refresh: ArcSwap::from_pointee(OnceCell::new()),
        }
    }

    fn select(&self) -> Result<ServerNode> {
        let cluster = self.metadata.get_cluster();
        let (server, missing) = match self.target {
            GatewayTarget::TabletServer => (
                cluster.get_one_available_server(),
                "No available tablet server for a read-only Admin request",
            ),
            GatewayTarget::Coordinator => (
                cluster.get_coordinator_server(),
                "No coordinator in cluster metadata",
            ),
        };
        server
            .cloned()
            .ok_or_else(|| RpcError::ConnectionError(missing.into()).into())
    }

    pub(super) async fn request<R>(&self, request: R) -> Result<R::ResponseBody>
    where
        R: RequestBody + Sync + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        self.send_request(request, matches!(self.target, GatewayTarget::TabletServer))
            .await
    }

    pub(super) async fn request_read_only<R>(&self, request: R) -> Result<R::ResponseBody>
    where
        R: RequestBody + Sync + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        self.send_request(request, true).await
    }

    async fn send_request<R>(&self, request: R, read_only: bool) -> Result<R::ResponseBody>
    where
        R: RequestBody + Sync + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        let request = &request;
        self.call(|server| async move {
            // The Admin RPC has not been sent if connecting or handshaking fails.
            let connection = self
                .client
                .get_connection(&server)
                .await
                .map_err(|e| (e, true))?;
            connection.request(request).await.map_err(|e| {
                // A lost response can hide a successful mutation; a standby rejects it before execution.
                let replay =
                    read_only || e.api_error() == Some(FlussError::NotCoordinatorLeaderException);
                (e, replay)
            })
        })
        .await
    }

    pub(super) async fn refresh_table_routing(&self, table: &TablePath) -> Result<()> {
        self.call(|server| async move {
            self.metadata
                .refresh_table_routing(server, table)
                .await
                .map_err(|e| (e, true))
        })
        .await
    }

    async fn call<T, F: Future<Output = std::result::Result<T, (Error, bool)>>>(
        &self,
        send: impl Fn(ServerNode) -> F,
    ) -> Result<T> {
        // Capture the round before sending: even a late failure from the same batch can
        // reuse discovery already completed by a sibling.
        let round = self.refresh.load_full();
        let (error, replay) = match self.select() {
            Ok(server) => match send(server).await {
                Ok(response) => return Ok(response),
                Err(failure) => failure,
            },
            // No destination was selected, so nothing has been sent, even for a mutation.
            Err(e) => (e, true),
        };
        if !GatewayTarget::needs_refresh(&error) {
            return Err(error);
        }
        round
            .get_or_init(|| async {
                if let Err(e) = self.metadata.refresh_server_nodes(Some(self.target)).await {
                    log::warn!("Failed to refresh {:?}: {e}", self.target);
                }
                self.refresh.store(Arc::new(OnceCell::new()));
            })
            .await;
        // A concurrent update can install a usable endpoint even if this refresh failed.
        if replay && let Ok(server) = self.select() {
            return send(server).await.map_err(|(e, _)| e);
        }
        Err(error)
    }
}
