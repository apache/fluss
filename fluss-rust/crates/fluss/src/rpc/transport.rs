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

use crate::rpc::error::RpcError;
use std::net::SocketAddr;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::rustls::pki_types::ServerName;

#[derive(Debug)]
pub enum Transport {
    Plain { inner: TcpStream },
    Tls { inner: Box<TlsStream<TcpStream>> },
}

impl AsyncRead for Transport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_read(cx, buf),
            Self::Tls { inner } => Pin::new(inner).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_write(cx, buf),
            Self::Tls { inner } => Pin::new(inner).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_flush(cx),
            Self::Tls { inner } => Pin::new(inner).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_shutdown(cx),
            Self::Tls { inner } => Pin::new(inner).poll_shutdown(cx),
        }
    }
}

impl Transport {
    /// Connects to `host`, and runs the TLS handshake when `tls` is set. The server certificate
    /// is checked against `host`, the name the client was given, not the resolved address.
    pub async fn connect(
        host: &str,
        port: u32,
        tls: Option<(&Arc<ClientConfig>, ServerName<'static>)>,
    ) -> Result<Self, RpcError> {
        let tcp_stream = async {
            let port = u16::try_from(port).map_err(std::io::Error::other)?;
            TcpStream::connect(resolve(host, port).await?.as_slice()).await
        }
        .await
        .map_err(|e| {
            RpcError::ConnectionError(format!("Failed to connect to {host}:{port}: {e}"))
        })?;
        let Some((tls, server_name)) = tls else {
            return Ok(Transport::Plain { inner: tcp_stream });
        };
        // Handshake errors stay `io::Error`s, which carry the `rustls::Error` that
        // `RpcClient` reports as an authentication failure.
        let tls_stream = TlsConnector::from(Arc::clone(tls))
            .connect(server_name, tcp_stream)
            .await?;
        Ok(Transport::Tls {
            inner: Box::new(tls_stream),
        })
    }
}

/// Resolves `host` with its IPv4 addresses first. `TcpStream::connect` tries them in this order.
async fn resolve(host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
    let mut addresses: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
    addresses.sort_by_key(SocketAddr::is_ipv6);
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolves_host_names_and_prefers_ipv4() {
        for (host, expected) in [
            ("127.0.0.1", "127.0.0.1:8080"),
            ("localhost", "127.0.0.1:8080"),
            ("::1", "[::1]:8080"),
        ] {
            let addresses = resolve(host, 8080).await.unwrap();
            assert_eq!(addresses[0].to_string(), expected, "{host}");
        }
    }
}
