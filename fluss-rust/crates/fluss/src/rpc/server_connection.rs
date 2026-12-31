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

use crate::cluster::{ServerNode, ServerType};
use crate::config::Config;
use crate::error::Error;
use crate::metrics::{
    CLIENT_BYTES_RECEIVED_TOTAL, CLIENT_BYTES_SENT_TOTAL, CLIENT_REQUEST_LATENCY_MS,
    CLIENT_REQUESTS_IN_FLIGHT, CLIENT_REQUESTS_TOTAL, CLIENT_RESPONSES_TOTAL, LABEL_API_KEY,
    api_key_label,
};
use crate::proto::PbApiVersion;
use crate::rpc::api_key::ApiKey;
use crate::rpc::api_version::ApiVersion;
use crate::rpc::error::RpcError;
use crate::rpc::error::RpcError::ConnectionError;
use crate::rpc::fluss_api_error::{ApiError, FlussError};
use crate::rpc::frame::{AsyncMessageRead, AsyncMessageWrite, ReadError, WriteError};
use crate::rpc::message::{
    ApiVersionsRequest, AuthenticateRequest, REQUEST_HEADER_LENGTH, ReadType, RequestBody,
    RequestHeader, ResponseFrame, ResponseHeader, WriteType,
};
use crate::rpc::tls::{TlsFiles, reload_if_changed};
use crate::rpc::transport::Transport;
use arc_swap::ArcSwap;
use futures::future::BoxFuture;
use log::warn;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::fmt;
use std::io::{self, Cursor};
use std::marker::PhantomData;
use std::ops::DerefMut;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufStream, WriteHalf};
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::Notify;
use tokio::sync::oneshot::{Receiver, Sender, channel};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{self, ClientConfig};

pub type MessengerTransport = ServerConnectionInner<BufStream<Transport>>;

pub type ServerConnection = Arc<MessengerTransport>;

/// Whether a failed request could have reached the server. A partial write is uncertain.
#[derive(Debug)]
pub(crate) enum RequestFailure {
    NotSent(Error),
    MaybeSent(Error),
}

impl RequestFailure {
    fn into_error(self) -> Error {
        match self {
            Self::NotSent(error) | Self::MaybeSent(error) => error,
        }
    }
}

// Matches Java's ExponentialBackoff(100ms initial, 2x multiplier, 5000ms max, 0.2 jitter).
const AUTH_INITIAL_BACKOFF_MS: f64 = 100.0;
const AUTH_MAX_BACKOFF_MS: f64 = 5000.0;
const AUTH_BACKOFF_MULTIPLIER: f64 = 2.0;
const AUTH_JITTER: f64 = 0.2;

#[derive(Clone)]
pub struct SaslConfig {
    pub username: String,
    pub password: String,
    pub authorization_id: Option<String>,
}

impl fmt::Debug for SaslConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SaslConfig")
            .field("username", &"[REDACTED]")
            .field("password", &"[REDACTED]")
            .field("authorization_id", &"[REDACTED]")
            .finish()
    }
}

/// How a connection authenticates after the API version check.
#[derive(Clone, Debug)]
enum Authentication {
    Sasl(SaslConfig),
    /// The server takes the identity from the client certificate of the TLS handshake.
    MutualTls,
}

/// Returns the TLS protocol error that failed `error`, if any. The handshake reports it as an
/// `io::Error`. An alert received after the handshake, such as the server rejecting the client
/// certificate in TLS 1.3, fails the first read and reaches the requests through the poisoned
/// connection.
fn tls_error(error: &RpcError) -> Option<&rustls::Error> {
    let io_error = match error {
        RpcError::Poisoned(cause) => return tls_error(cause),
        RpcError::IO(e)
        | RpcError::ReadMessageError(ReadError::IO(e))
        | RpcError::WriteMessageError(WriteError::IO(e)) => e,
        _ => return None,
    };
    io_error.get_ref()?.downcast_ref::<rustls::Error>()
}

fn connection_tls_error(error: &Error) -> Option<&rustls::Error> {
    match error {
        Error::RpcError { source, .. } => tls_error(source),
        _ => None,
    }
}

/// Reports a TLS protocol error during connection setup as a non-retriable
/// `AuthenticateException`, like a rejected SASL password. A later connection can succeed once the
/// reload task has loaded renewed files.
fn tls_error_to_authentication_failure(error: Error, url: &str) -> Error {
    let Some(tls) = connection_tls_error(&error) else {
        return error;
    };
    let hint = match tls {
        rustls::Error::InvalidMessage(_) => {
            " Check that the listener is listed in security.ssl.enabled.listeners."
        }
        _ => "",
    };
    ApiError {
        code: FlussError::AuthenticateException.code(),
        message: format!("TLS connection to {url} failed: {tls}.{hint}"),
    }
    .into()
}

/// Represents the negotiated API versions between the client and a server node.
/// Built from the server's `ApiVersionsResponse` by intersecting each API's
/// client-supported range with the server-supported range, keeping the highest
/// usable version.
#[derive(Clone, Debug)]
pub struct ServerApiVersions {
    versions: HashMap<ApiKey, Result<ApiVersion, String>>,
}

impl ServerApiVersions {
    /// Build from the server's advertised API version list, returning an error if a relevant
    /// protocol value cannot be represented by the client's API version types.
    pub(crate) fn new(server_versions: &[PbApiVersion]) -> Result<Self, Error> {
        let to_i16 = |field_name: &str, value: i32| {
            i16::try_from(value).map_err(|source| Error::UnexpectedError {
                message: format!(
                    "Server advertised {field_name} value {value}, which is outside the supported i16 range"
                ),
                source: Some(Box::new(source)),
            })
        };

        let mut versions = HashMap::new();
        for sv in server_versions {
            let api_key = ApiKey::from(to_i16("api_key", sv.api_key)?);
            // Skip unknown API keys — the client does not support them.
            let client_range = match api_key.supported_versions() {
                Some(range) => range,
                None => continue,
            };
            let server_min = to_i16("min_version", sv.min_version)?;
            let server_max = to_i16("max_version", sv.max_version)?;
            let min_version = client_range.min().0.max(server_min);
            let max_version = client_range.max().0.min(server_max);
            if min_version > max_version {
                versions.insert(
                    api_key,
                    Err(format!(
                        "The server does not support {:?} with version in range [{},{}]. \
                         The supported range is [{},{}].",
                        api_key,
                        client_range.min(),
                        client_range.max(),
                        server_min,
                        server_max,
                    )),
                );
            } else {
                versions.insert(api_key, Ok(ApiVersion(max_version)));
            }
        }
        Ok(Self { versions })
    }

    /// Get the negotiated (highest usable) version for a given API key.
    pub fn highest_available_version(&self, api_key: ApiKey) -> Result<ApiVersion, Error> {
        match self.versions.get(&api_key) {
            Some(Ok(version)) => Ok(*version),
            Some(Err(msg)) => Err(Error::UnsupportedVersion {
                message: msg.clone(),
            }),
            None => Err(Error::UnsupportedVersion {
                message: format!("The server does not support {:?}", api_key),
            }),
        }
    }
}

/// Resolve the API version to use for a given API key.
fn resolve_api_version_for(
    api_versions: Option<&ServerApiVersions>,
    api_key: ApiKey,
) -> Result<ApiVersion, Error> {
    // version equals highestSupportedVersion might happen when requesting api version check
    // before serverApiVersions is initialized. We always use the highest version for api
    // version checking.
    let default_version = api_key
        .supported_versions()
        .map(|range| range.max())
        .unwrap();
    match api_versions {
        Some(versions) => versions.highest_available_version(api_key),
        None => Ok(default_version),
    }
}

/// Validate that the server's advertised `server_type` matches the type we expect
/// for the target `ServerNode`.
fn validate_server_type(
    expected: &ServerType,
    response_server_type: Option<i32>,
) -> Result<(), Error> {
    if *expected == ServerType::Unknown {
        return Ok(());
    }

    // For forward-compat with servers that do not populate `server_type`, validation is skipped.
    let Some(type_id) = response_server_type else {
        return Ok(());
    };
    let actual = ServerType::from_type_id(type_id);
    if &actual == expected {
        return Ok(());
    }
    Err(Error::InvalidServerType {
        message: format!(
            "Expected server type {expected} but the server advertised {actual}. \
             The client may be talking to the wrong endpoint \
             (e.g. coordinator vs tablet server)."
        ),
    })
}

/// Identifies a cached connection by server UID, host and port.
///
/// Connections to different endpoints of one server may coexist: `ServerNode` carries no epoch,
/// so the client cannot tell which endpoint is newer while callers hold different metadata
/// snapshots. Once a metadata refresh advertises a server at another endpoint,
/// [`RpcClient::disconnect_superseded_endpoints`] drops the connections to its old endpoints.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ConnectionKey {
    server_uid: String,
    host: String,
    port: u32,
}

impl From<&ServerNode> for ConnectionKey {
    fn from(node: &ServerNode) -> Self {
        ConnectionKey {
            server_uid: node.uid().to_owned(),
            host: node.host().to_owned(),
            port: node.port(),
        }
    }
}

impl fmt::Display for ConnectionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}:{}", self.server_uid, self.host, self.port)
    }
}

#[derive(Debug, Default)]
struct ConnectionCache {
    connections: HashMap<ConnectionKey, ServerConnection>,
    /// The endpoint of each server, by UID, in the metadata last passed to
    /// [`RpcClient::disconnect_superseded_endpoints`].
    advertised: HashMap<String, ConnectionKey>,
}

/// Returns the endpoint at which `advertised` lists the server of `key`, if it is another one.
fn superseding_endpoint<'a>(
    advertised: &'a HashMap<String, ConnectionKey>,
    key: &ConnectionKey,
) -> Option<&'a ConnectionKey> {
    advertised
        .get(&key.server_uid)
        .filter(|endpoint| *endpoint != key)
}

/// Closes and evicts the cached connections without reads or writes for at least `max_idle_time`
/// at `now`.
///
/// Returns when to evict next: `max_idle_time` after `now`, for the connections cached later, or
/// when a kept connection becomes idle, if earlier, unless that is beyond the range of the clock.
fn evict_idle_connections(
    cache: &RwLock<ConnectionCache>,
    now: Instant,
    max_idle_time: Duration,
) -> Option<Instant> {
    let mut evicted = Vec::new();
    let mut next_eviction = now.checked_add(max_idle_time);
    cache.write().connections.retain(|key, connection| {
        if let Some(idle_time) = connection.close_if_idle(now, max_idle_time) {
            evicted.push((key.clone(), idle_time));
            return false;
        }
        if let Some(idle_at) = connection.last_activity().checked_add(max_idle_time) {
            next_eviction = Some(next_eviction.map_or(idle_at, |next| next.min(idle_at)));
        }
        true
    });
    for (key, idle_time) in evicted {
        log::info!("Closed the connection to {key} after {idle_time:?} without reads or writes.");
    }
    next_eviction
}

/// Closes each cached connection once it becomes idle, until the cache is dropped.
async fn evict_idle_connections_until_dropped(
    cache: Weak<RwLock<ConnectionCache>>,
    max_idle_time: Duration,
) {
    while let Some(deadline) = cache
        .upgrade()
        .and_then(|cache| evict_idle_connections(&cache, Instant::now(), max_idle_time))
    {
        tokio::time::sleep_until(deadline).await;
    }
}

/// The minimum time between two checks of the TLS files caused by failed handshakes.
const TLS_RELOAD_MIN_INTERVAL: Duration = Duration::from_secs(10);

/// Checks the TLS files every `interval`, unless it is zero. A `failed_handshake` causes an
/// additional check, at most once every [`TLS_RELOAD_MIN_INTERVAL`].
async fn reload_tls_until_dropped(
    tls: Weak<ArcSwap<ClientConfig>>,
    config: Config,
    files: TlsFiles,
    interval: Duration,
    failed_handshake: Arc<Notify>,
) {
    let config = Arc::new(config);
    let paths = [
        &config.security_ssl_ca_path,
        &config.security_ssl_certificate_path,
        &config.security_ssl_key_path,
    ]
    .into_iter()
    .flatten()
    .map(|path| format!("'{path}'"))
    .collect::<Vec<_>>()
    .join(", ");
    let mut files = Arc::new(files);
    let mut last_error = None;
    let mut next_triggered_check = Instant::now();
    loop {
        let handshake_failed = async {
            tokio::time::sleep_until(next_triggered_check).await;
            failed_handshake.notified().await;
        };
        tokio::select! {
            () = tokio::time::sleep(interval), if !interval.is_zero() => {}
            () = handshake_failed => {
                next_triggered_check = Instant::now() + TLS_RELOAD_MIN_INTERVAL;
            }
        }
        let Some(tls) = tls.upgrade() else {
            return;
        };
        reload_tls_once(&tls, &config, &paths, &mut files, &mut last_error).await;
    }
}

/// Reads the TLS files once. When their contents differ from `files`, publishes the settings
/// built from them to `tls` and updates `files`. `paths` names the files in log messages.
async fn reload_tls_once(
    tls: &ArcSwap<ClientConfig>,
    config: &Arc<Config>,
    paths: &str,
    files: &mut Arc<TlsFiles>,
    last_error: &mut Option<String>,
) {
    let (reload_config, previous) = (Arc::clone(config), Arc::clone(files));
    let reloaded =
        tokio::task::spawn_blocking(move || reload_if_changed(&reload_config, &previous))
            .await
            .map_err(|e| format!("the reload task failed: {e}"))
            .and_then(|result| result.map_err(|e| e.to_string()));
    match reloaded {
        Ok(None) => *last_error = None,
        Ok(Some((new_tls, new_files))) => {
            *last_error = None;
            tls.store(new_tls);
            *files = Arc::new(new_files);
            log::info!("Reloaded the TLS files {paths}. New connections use them.");
        }
        Err(error) => {
            if last_error.as_ref() == Some(&error) {
                log::debug!("Failed again to reload the TLS files {paths}: {error}");
            } else {
                log::warn!(
                    "Failed to reload the TLS files {paths}. New connections keep using the \
                     certificates loaded before. Cause: {error}"
                );
            }
            *last_error = Some(error);
        }
    }
}

#[derive(Debug, Default)]
pub struct RpcClient {
    cache: Arc<RwLock<ConnectionCache>>,
    client_id: Arc<str>,
    timeout: Option<Duration>,
    max_idle_time: Option<Duration>,
    /// Closes idle connections, started once a connection is made.
    idle_eviction_task: OnceLock<JoinHandle<()>>,
    max_message_size: usize,
    /// Read once per connection attempt, so that a reload reaches only new connections.
    tls: Option<Arc<ArcSwap<ClientConfig>>>,
    tls_reload_task: Option<JoinHandle<()>>,
    /// Wakes the reload task: the server may already use a certificate that only the new files
    /// trust, or reject the client certificate loaded before.
    tls_handshake_failed: Arc<Notify>,
    authentication: Option<Authentication>,
}

impl RpcClient {
    pub fn new() -> Self {
        RpcClient {
            cache: Default::default(),
            client_id: Arc::from(""),
            timeout: None,
            max_idle_time: None,
            idle_eviction_task: OnceLock::new(),
            max_message_size: usize::MAX,
            tls: None,
            tls_reload_task: None,
            tls_handshake_failed: Default::default(),
            authentication: None,
        }
    }

    /// Bounds establishing a connection, including TCP connect, TLS handshake, API negotiation
    /// and authentication.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Closes cached connections without reads or writes for `max_idle_time`, like Java's
    /// `netty.connection.max-idle-time`. As in Java, the requests still waiting on a closed
    /// connection for a response or to be written fail with a retriable error, and later requests
    /// open a new connection. Zero, the default, disables closing idle connections.
    pub fn with_max_idle_time(mut self, max_idle_time: Duration) -> Self {
        self.max_idle_time = (!max_idle_time.is_zero()).then_some(max_idle_time);
        self
    }

    /// Authenticate with SASL/PLAIN as the supplied user.
    pub fn with_sasl(self, username: String, password: String) -> Self {
        self.with_sasl_and_authorization_id(username, password, None)
    }

    /// Authenticate with SASL/PLAIN and optionally act as the given authorization ID.
    pub fn with_sasl_and_authorization_id(
        mut self,
        username: String,
        password: String,
        authorization_id: Option<String>,
    ) -> Self {
        self.authentication = Some(Authentication::Sasl(SaslConfig {
            username,
            password,
            authorization_id,
        }));
        self
    }

    /// Connects over TLS with these settings.
    pub(crate) fn with_tls(mut self, tls: Arc<ClientConfig>) -> Self {
        self.tls = Some(Arc::new(ArcSwap::new(tls)));
        self
    }

    /// Checks the files of `config` every `interval` and after a failed handshake, and connects
    /// new connections with the TLS settings built from them once their contents differ from
    /// `files`. Open connections keep the settings of their handshake. It does nothing when no
    /// file is configured, or when [`with_tls`](Self::with_tls) was not called. The caller must
    /// run it inside a tokio runtime.
    pub(crate) fn with_tls_reload(
        mut self,
        config: Config,
        files: TlsFiles,
        interval: Duration,
    ) -> Self {
        if let Some(tls) = &self.tls {
            if !files.is_empty() {
                self.tls_reload_task = Some(tokio::spawn(reload_tls_until_dropped(
                    Arc::downgrade(tls),
                    config,
                    files,
                    interval,
                    Arc::clone(&self.tls_handshake_failed),
                )));
            }
        }
        self
    }

    /// Authenticates with the client certificate of the TLS handshake (`mTLS`).
    pub(crate) fn with_mutual_tls(mut self) -> Self {
        self.authentication = Some(Authentication::MutualTls);
        self
    }

    /// Drops the cached connection to the endpoint of `server_node`. Requests already sent on it
    /// still complete, since they hold their own reference to the connection.
    pub(crate) fn disconnect_endpoint(&self, server_node: &ServerNode) {
        self.cache
            .write()
            .connections
            .remove(&ConnectionKey::from(server_node));
    }

    /// Drops the cached connections of servers that `live_nodes` advertise at another endpoint.
    ///
    /// A server that moved may have left its old address to another server, so the connection to
    /// the old address must not be reused. While the latest call advertises the server at another
    /// endpoint, [`get_connection`](Self::get_connection) does not cache connections to the old
    /// address either, including those whose handshake is in progress during this call.
    /// Connections of servers missing from `live_nodes` are kept until they are idle for
    /// [`with_max_idle_time`](Self::with_max_idle_time).
    pub(crate) fn disconnect_superseded_endpoints(&self, live_nodes: &[ServerNode]) {
        let advertised: HashMap<String, ConnectionKey> = live_nodes
            .iter()
            .map(|node| (node.uid().to_owned(), ConnectionKey::from(node)))
            .collect();
        let mut dropped = Vec::new();
        {
            let mut guard = self.cache.write();
            let cache = &mut *guard;
            cache.advertised = advertised;
            cache.connections.retain(
                |key, _| match superseding_endpoint(&cache.advertised, key) {
                    Some(endpoint) => {
                        dropped.push((key.clone(), endpoint.clone()));
                        false
                    }
                    None => true,
                },
            );
        }
        for (key, endpoint) in dropped {
            log::info!(
                "Dropping the connection to {key}: the server moved to {}:{}.",
                endpoint.host,
                endpoint.port
            );
        }
    }

    pub(crate) async fn get_connection(
        &self,
        server_node: &ServerNode,
    ) -> Result<ServerConnection, Error> {
        let key = ConnectionKey::from(server_node);
        {
            let cache = self.cache.read();
            if let Some(conn) = cache.connections.get(&key).cloned() {
                if !conn.is_poisoned() {
                    return Ok(conn);
                }
            }
        }
        let new_server = self.connect(server_node).await?;
        let superseded = {
            let mut cache = self.cache.write();
            if let Some(race_conn) = cache.connections.get(&key) {
                if !race_conn.is_poisoned() {
                    return Ok(race_conn.clone());
                }
            }

            // A superseded endpoint means the request was routed with metadata older than the
            // latest refresh, which may have run during the handshake. Caching the connection
            // would keep it past that refresh.
            match superseding_endpoint(&cache.advertised, &key).cloned() {
                Some(endpoint) => Some((key, endpoint)),
                None => {
                    cache.connections.insert(key, new_server.clone());
                    None
                }
            }
        };
        self.start_idle_eviction();
        if let Some((key, endpoint)) = superseded {
            // The caller still sends its request to the endpoint it was routed to; the
            // connection closes once it is released.
            log::info!(
                "Not caching the connection to {key}: the server moved to {}:{}.",
                endpoint.host,
                endpoint.port
            );
        }
        Ok(new_server)
    }

    fn start_idle_eviction(&self) {
        if let Some(max_idle_time) = self.max_idle_time {
            self.idle_eviction_task.get_or_init(|| {
                tokio::spawn(evict_idle_connections_until_dropped(
                    Arc::downgrade(&self.cache),
                    max_idle_time,
                ))
            });
        }
    }

    async fn connect(&self, server_node: &ServerNode) -> Result<ServerConnection, Error> {
        let url = server_node.url();
        let connecting = async {
            // A host name that is not a valid TLS server name fails every attempt, so it is
            // reported as an illegal argument, which is not retried.
            let tls = match &self.tls {
                Some(tls) => {
                    let host = server_node.host();
                    let name = ServerName::try_from(host.to_owned()).map_err(|e| {
                        Error::IllegalArgument {
                            message: format!("Invalid TLS server name '{host}': {e}"),
                        }
                    })?;
                    Some((tls.load_full(), name))
                }
                None => None,
            };
            let transport = Transport::connect(server_node.host(), server_node.port(), tls).await?;

            let messenger = ServerConnectionInner::new(
                BufStream::new(transport),
                self.max_message_size,
                self.client_id.clone(),
            );
            let connection = ServerConnection::new(messenger);

            // Negotiate API versions (must happen before authentication).
            Self::check_api_versions(&connection, server_node.server_type()).await?;

            match &self.authentication {
                Some(Authentication::Sasl(sasl)) => {
                    Self::authenticate(
                        &connection,
                        AuthenticateRequest::new_plain_with_authorization_id(
                            &sasl.username,
                            &sasl.password,
                            sasl.authorization_id.as_deref(),
                        ),
                    )
                    .await?
                }
                Some(Authentication::MutualTls) => {
                    Self::authenticate(&connection, AuthenticateRequest::new_mtls()).await?
                }
                None => {}
            }

            Ok(connection)
        };
        let connecting = async {
            connecting.await.map_err(|e| {
                if connection_tls_error(&e)
                    .is_some_and(|tls| !matches!(tls, rustls::Error::InvalidMessage(_)))
                {
                    self.tls_handshake_failed.notify_one();
                }
                tls_error_to_authentication_failure(e, &url)
            })
        };
        match self.timeout {
            Some(timeout) => tokio::time::timeout(timeout, connecting)
                .await
                .unwrap_or_else(|_| {
                    Err(RpcError::IO(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("Connection to {url} did not complete within {timeout:?}"),
                    ))
                    .into())
                }),
            None => connecting.await,
        }
    }

    /// Send an `ApiVersionsRequest`, validate the advertised `server_type`, and
    /// store the negotiated versions on the connection.
    async fn check_api_versions(
        connection: &ServerConnection,
        expected_server_type: &ServerType,
    ) -> Result<(), Error> {
        let request = ApiVersionsRequest::new("fluss-rust", env!("CARGO_PKG_VERSION"));
        let response = connection.request(request).await?;
        validate_server_type(expected_server_type, response.server_type)?;
        let api_versions = ServerApiVersions::new(&response.api_versions)?;
        *connection.api_versions.lock() = Some(api_versions);
        Ok(())
    }

    /// Sends `initial_request`, and answers a server challenge.
    ///
    /// Retries on `RetriableAuthenticateException` with exponential backoff until the configured
    /// connection establishment deadline. Non-retriable errors
    /// (wrong password, unknown user) propagate immediately as
    /// `Error::FlussAPIError` with the original error code.
    async fn authenticate(
        connection: &ServerConnection,
        initial_request: AuthenticateRequest,
    ) -> Result<(), Error> {
        use rand::Rng;

        let mut retry_count: u32 = 0;

        loop {
            let request = initial_request.clone();
            let result = connection.request(request).await;

            match result {
                Ok(response) => {
                    // Check for server challenge (multi-round auth).
                    // PLAIN mechanism never sends a challenge, but we handle it
                    // for protocol correctness matching Java's handleAuthenticateResponse.
                    if let Some(challenge) = response.challenge {
                        let challenge_req = AuthenticateRequest::from_challenge(
                            &initial_request.inner_request.protocol,
                            challenge,
                        );
                        connection.request(challenge_req).await?;
                    }
                    return Ok(());
                }
                Err(Error::FlussAPIError { ref api_error })
                    if FlussError::for_code(api_error.code)
                        == FlussError::RetriableAuthenticateException =>
                {
                    retry_count += 1;
                    // Cap the exponent like Java's ExponentialBackoff.expMax so that
                    // jitter still produces a range at steady state instead of being
                    // clamped to AUTH_MAX_BACKOFF_MS.
                    let exp_max = (AUTH_MAX_BACKOFF_MS / AUTH_INITIAL_BACKOFF_MS).log2();
                    let exp = ((retry_count as f64) - 1.0).min(exp_max);
                    let term = AUTH_INITIAL_BACKOFF_MS * AUTH_BACKOFF_MULTIPLIER.powf(exp);
                    let jitter_factor =
                        1.0 - AUTH_JITTER + rand::rng().random::<f64>() * (2.0 * AUTH_JITTER);
                    let backoff_ms = (term * jitter_factor) as u64;
                    log::warn!(
                        "Authentication retriable failure (attempt {retry_count}), \
                         retrying in {backoff_ms}ms: {}",
                        api_error.message
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                }
                // Server-side auth errors (wrong password, unknown user, etc.)
                // propagate with their original error code preserved.
                Err(e) => return Err(e),
            }
        }
    }
}

impl Drop for RpcClient {
    fn drop(&mut self) {
        if let Some(idle_eviction_task) = self.idle_eviction_task.get() {
            idle_eviction_task.abort();
        }
        if let Some(tls_reload_task) = &self.tls_reload_task {
            tls_reload_task.abort();
        }
    }
}

#[cfg(test)]
impl RpcClient {
    /// Drops the cached connections to every endpoint of the server `server_uid`. Requests
    /// already sent on them still complete, since they hold their own reference to the connection.
    pub(crate) fn disconnect(&self, server_uid: &str) {
        self.cache
            .write()
            .connections
            .retain(|key, _| key.server_uid != server_uid);
    }

    pub(crate) fn cached_endpoints(&self) -> std::collections::HashSet<String> {
        self.cache
            .read()
            .connections
            .keys()
            .map(ToString::to_string)
            .collect()
    }
}

#[derive(Debug)]
struct Response {
    #[allow(dead_code)]
    header: ResponseHeader,
    data: Cursor<Vec<u8>>,
}

#[derive(Debug)]
struct ActiveRequest {
    channel: Sender<Result<Response, RpcError>>,
}

/// Tracks per-request connection metrics and ensures in-flight gauge cleanup on drop.
struct RequestMetricsLifecycle {
    label: Option<&'static str>,
    start: Instant,
    completed: bool,
}

impl RequestMetricsLifecycle {
    fn begin(api_key: crate::rpc::ApiKey, request_bytes: u64) -> Self {
        let label = api_key_label(api_key);
        if let Some(label) = label {
            metrics::counter!(CLIENT_REQUESTS_TOTAL, LABEL_API_KEY => label).increment(1);
            metrics::counter!(CLIENT_BYTES_SENT_TOTAL, LABEL_API_KEY => label)
                .increment(request_bytes);
            metrics::gauge!(CLIENT_REQUESTS_IN_FLIGHT, LABEL_API_KEY => label).increment(1.0);
        }
        Self {
            label,
            start: Instant::now(),
            completed: false,
        }
    }

    fn complete(&mut self, response_bytes: u64) {
        let Some(label) = self.label else {
            return;
        };
        if self.completed {
            return;
        }

        metrics::counter!(CLIENT_RESPONSES_TOTAL, LABEL_API_KEY => label).increment(1);
        metrics::counter!(CLIENT_BYTES_RECEIVED_TOTAL, LABEL_API_KEY => label)
            .increment(response_bytes);
        metrics::gauge!(CLIENT_REQUESTS_IN_FLIGHT, LABEL_API_KEY => label).decrement(1.0);
        metrics::histogram!(CLIENT_REQUEST_LATENCY_MS, LABEL_API_KEY => label)
            .record(self.start.elapsed().as_secs_f64() * 1000.0);
        self.completed = true;
    }
}

impl Drop for RequestMetricsLifecycle {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if let Some(label) = self.label {
            metrics::gauge!(CLIENT_REQUESTS_IN_FLIGHT, LABEL_API_KEY => label).decrement(1.0);
            self.completed = true;
        }
    }
}

#[derive(Debug)]
enum ConnectionState {
    /// Currently active requests by request ID.
    ///
    /// An active request is one that got prepared or send but the response wasn't received yet.
    RequestMap(HashMap<i32, ActiveRequest>),

    /// One or our streams died and we are unable to process any more requests.
    Poison(Arc<RpcError>),
}

impl ConnectionState {
    fn poison(&mut self, err: RpcError) -> Arc<RpcError> {
        match self {
            Self::RequestMap(map) => {
                let err = Arc::new(err);

                // inform all active requests
                for (_request_id, active_request) in map.drain() {
                    // it's OK if the other side is gone
                    active_request
                        .channel
                        .send(Err(RpcError::Poisoned(Arc::clone(&err))))
                        .ok();
                }
                *self = Self::Poison(Arc::clone(&err));
                err
            }
            Self::Poison(e) => {
                // already poisoned, used existing error
                Arc::clone(e)
            }
        }
    }
}

/// The time of the last read or write on a connection: when a whole response frame is read, or
/// when a request frame starts being written and when it is flushed. As in Java, whose idle
/// handler follows the frame decoder, partially received responses do not count, so a connection
/// receiving one response for longer than the max idle time is closed and that request fails.
#[derive(Debug)]
struct LastActivity {
    origin: Instant,
    /// Nanoseconds from `origin` to the last read or write.
    elapsed_nanos: AtomicU64,
}

impl LastActivity {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            elapsed_nanos: AtomicU64::new(0),
        }
    }

    fn record(&self) {
        let elapsed_nanos = u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        // The read task and the writers record concurrently, so keep the latest.
        self.elapsed_nanos
            .fetch_max(elapsed_nanos, Ordering::Relaxed);
    }

    fn get(&self) -> Instant {
        self.origin + Duration::from_nanos(self.elapsed_nanos.load(Ordering::Relaxed))
    }
}

#[derive(Debug)]
pub struct ServerConnectionInner<RW> {
    /// The half of the stream that we use to send data TO the broker.
    ///
    /// This will be used by [`request`](Self::request) to queue up messages.
    stream_write: Arc<AsyncMutex<WriteHalf<RW>>>,

    client_id: Arc<str>,

    request_id: AtomicI32,

    state: Arc<Mutex<ConnectionState>>,

    /// Negotiated API versions for this connection.
    /// `None` until the ApiVersions handshake completes.
    api_versions: Mutex<Option<ServerApiVersions>>,

    last_activity: Arc<LastActivity>,

    /// Notified when the connection is closed or dropped, to abandon a write in progress.
    closed: Arc<Notify>,

    join_handle: JoinHandle<()>,
}

impl<RW> ServerConnectionInner<RW>
where
    RW: AsyncRead + AsyncWrite + Send + 'static,
{
    pub fn new(stream: RW, max_message_size: usize, client_id: Arc<str>) -> Self {
        let (stream_read, stream_write) = tokio::io::split(stream);
        let state = Arc::new(Mutex::new(ConnectionState::RequestMap(HashMap::default())));
        let state_captured = Arc::clone(&state);
        let last_activity = Arc::new(LastActivity::new());
        let last_activity_captured = Arc::clone(&last_activity);

        let join_handle = tokio::spawn(async move {
            let mut stream_read = stream_read;
            loop {
                match stream_read.read_message(max_message_size).await {
                    Ok(msg) => {
                        last_activity_captured.record();
                        // message was read, so all subsequent errors should not poison the whole stream
                        let mut cursor = Cursor::new(msg);
                        let header = match ResponseFrame::read(&mut cursor) {
                            Ok(ResponseFrame::Response(header)) => header,
                            Ok(ResponseFrame::ServerFailure(error)) => {
                                state_captured
                                    .lock()
                                    .poison(RpcError::ServerFailure(ApiError::from(error)));
                                return;
                            }
                            Err(err) => {
                                log::warn!("Cannot read message header, ignoring message: {err:?}");
                                continue;
                            }
                        };

                        let active_request = match state_captured.lock().deref_mut() {
                            ConnectionState::RequestMap(map) => {
                                match map.remove(&header.request_id) {
                                    Some(active_request) => active_request,
                                    _ => {
                                        log::warn!(
                                            request_id:% = header.request_id;
                                            "Got response for unknown request",
                                        );
                                        continue;
                                    }
                                }
                            }
                            ConnectionState::Poison(_) => {
                                // stream is poisoned, no need to anything
                                return;
                            }
                        };

                        // we don't care if the other side is gone
                        active_request
                            .channel
                            .send(Ok(Response {
                                header,
                                data: cursor,
                            }))
                            .ok();
                    }
                    Err(e) => {
                        state_captured.lock().poison(RpcError::ReadMessageError(e));
                        return;
                    }
                }
            }
        });

        Self {
            stream_write: Arc::new(AsyncMutex::new(stream_write)),
            client_id,
            request_id: AtomicI32::new(0),
            state,
            api_versions: Mutex::new(None),
            last_activity,
            closed: Arc::new(Notify::new()),
            join_handle,
        }
    }

    fn resolve_api_version(&self, api_key: ApiKey) -> Result<ApiVersion, Error> {
        let guard = self.api_versions.lock();
        resolve_api_version_for(guard.as_ref(), api_key)
    }

    fn is_poisoned(&self) -> bool {
        let guard = self.state.lock();
        matches!(*guard, ConnectionState::Poison(_))
    }

    /// The time of the last read or write, or of the connection's creation if there was none.
    fn last_activity(&self) -> Instant {
        self.last_activity.get()
    }

    /// Closes the connection if it has had no reads or writes for `max_idle_time` at `now`, and
    /// returns for how long. As in Java, the requests waiting for a response or to be written fail
    /// with a retriable error, and those not written yet are not sent.
    fn close_if_idle(&self, now: Instant, max_idle_time: Duration) -> Option<Duration> {
        let mut state = self.state.lock();
        let idle_time = now.saturating_duration_since(self.last_activity());
        if idle_time < max_idle_time {
            return None;
        }
        state.poison(RpcError::IdleConnectionClosed(idle_time));
        drop(state);
        self.closed.notify_waiters();
        // The socket closes once the requests that just failed release the connection.
        self.join_handle.abort();
        Some(idle_time)
    }

    pub(crate) async fn request<R>(&self, msg: R) -> Result<R::ResponseBody, Error>
    where
        R: RequestBody + Send + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        self.dispatch_request(msg)
            .await
            .map_err(RequestFailure::into_error)?
            .receive()
            .await
    }

    pub(crate) async fn request_with_send_status<R>(
        &self,
        msg: R,
        write_started: &mut bool,
        deadline: Option<Instant>,
    ) -> Result<R::ResponseBody, RequestFailure>
    where
        R: RequestBody + Send + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        self.dispatch_with_send_status(msg, write_started, deadline)
            .await?
            .receive()
            .await
            .map_err(RequestFailure::MaybeSent)
    }

    #[cfg(test)]
    pub(crate) async fn with_write_lock_for_test<F: Future>(&self, request: F) -> F::Output {
        let _guard = self.stream_write.lock().await;
        request.await
    }

    #[cfg(test)]
    pub(crate) async fn close_before_write_for_test<F: Future>(&self, request: F) -> F::Output {
        let write_guard = self.stream_write.lock().await;
        tokio::pin!(request);
        tokio::select! {
            _ = &mut request => panic!("request completed while writes were blocked"),
            () = async {
                while !matches!(&*self.state.lock(), ConnectionState::RequestMap(map) if !map.is_empty()) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        self.close_if_idle(Instant::now(), Duration::ZERO).unwrap();
        drop(write_guard);
        request.await
    }

    /// Writes the complete request frame without waiting for the response.
    ///
    /// Ordered callers must serialize this phase, including connection acquisition, rather
    /// than racing multiple dispatch futures for the socket lock. The returned handle owns
    /// response decoding, request registration and round-trip metrics. The caller must
    /// retain the connection until the response completes, keeping its read task alive.
    pub(crate) async fn dispatch_request<R>(
        &self,
        msg: R,
    ) -> Result<PendingResponse<R::ResponseBody>, RequestFailure>
    where
        R: RequestBody + Send + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        self.dispatch_with_send_status(msg, &mut false, None).await
    }

    async fn dispatch_with_send_status<R>(
        &self,
        msg: R,
        write_started: &mut bool,
        deadline: Option<Instant>,
    ) -> Result<PendingResponse<R::ResponseBody>, RequestFailure>
    where
        R: RequestBody + Send + WriteType<Vec<u8>>,
        R::ResponseBody: ReadType<Cursor<Vec<u8>>>,
    {
        let api_version = self
            .resolve_api_version(R::API_KEY)
            .map_err(RequestFailure::NotSent)?;
        msg.check_version(api_version)
            .map_err(RequestFailure::NotSent)?;
        let request_id = self.request_id.fetch_add(1, Ordering::SeqCst) & 0x7FFFFFFF;
        let header = RequestHeader {
            request_api_key: R::API_KEY,
            request_api_version: api_version,
            request_id,
            client_id: Some(String::from(self.client_id.as_ref())),
        };

        let mut buf = Vec::new();
        // write header
        header
            .write(&mut buf)
            .map_err(|e| RequestFailure::NotSent(RpcError::WriteMessageError(e).into()))?;
        // write message body
        msg.write_versioned(&mut buf, api_version)
            .map_err(|e| RequestFailure::NotSent(RpcError::WriteMessageError(e).into()))?;

        let (tx, rx) = channel();

        // to prevent stale data in inner state, ensure that we would remove the request again if we are cancelled while
        // sending the request
        let registration = CleanupRequestStateOnCancel::new(Arc::clone(&self.state), request_id);

        match self.state.lock().deref_mut() {
            ConnectionState::RequestMap(map) => {
                map.insert(request_id, ActiveRequest { channel: tx });
            }
            ConnectionState::Poison(e) => {
                return Err(RequestFailure::NotSent(
                    RpcError::Poisoned(Arc::clone(e)).into(),
                ));
            }
        }

        // count only the API message body, excluding the protocol header.
        let request_body_bytes = buf.len().saturating_sub(REQUEST_HEADER_LENGTH) as u64;
        let mut request_metrics = RequestMetricsLifecycle::begin(R::API_KEY, request_body_bytes);

        self.send_message(buf, write_started, deadline)
            .await
            .inspect_err(|_| request_metrics.complete(0))?;
        Ok(PendingResponse {
            rx,
            request_metrics,
            _registration: registration,
            api_key: R::API_KEY,
            api_version,
            response_type: PhantomData,
        })
    }

    async fn send_message(
        &self,
        msg: Vec<u8>,
        write_started: &mut bool,
        deadline: Option<Instant>,
    ) -> Result<(), RequestFailure> {
        let mut stream_write = Arc::clone(&self.stream_write).lock_owned().await;
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(RequestFailure::NotSent(
                crate::rpc::fluss_api_error::FlussError::RequestTimeOut
                    .to_api_error(Some("Commit deadline expired before dispatch".into()))
                    .into(),
            ));
        }
        let state = Arc::clone(&self.state);
        let last_activity = Arc::clone(&self.last_activity);
        let closed = Arc::clone(&self.closed);

        // Once the cancellation-safe writer starts, dropping the request cannot stop the frame.
        *write_started = true;
        // use a wrapper so that cancellation doesn't cancel the send operation and leaves half-send messages on the wire
        let fut = CancellationSafeFuture::new(async move {
            // Created before the state check, so that a close after the check wakes it.
            let closed = closed.notified();
            match &*state.lock() {
                ConnectionState::Poison(error) => {
                    return Err(RequestFailure::NotSent(
                        RpcError::Poisoned(Arc::clone(error)).into(),
                    ));
                }
                // Under the state lock, so that closing for idleness either sees this write and
                // keeps the connection, or comes first and the write is not sent.
                ConnectionState::RequestMap(_) => last_activity.record(),
            }
            let write = async {
                stream_write.write_message(&msg).await?;
                stream_write.flush().await?;
                last_activity.record();
                Ok(())
            };
            let result = tokio::select! {
                // A write that completes at once does not register for the close.
                biased;
                result = write => result,
                // Closing poisons the connection first, so `poison` below keeps its original error.
                () = closed => Err(ConnectionError("closed while writing".to_string())),
            };
            // This must live inside the cancellation-safe future: if the caller is
            // cancelled mid-frame, a failure of its background write still poisons
            // the connection before the write lock is released to another request.
            result.map_err(|error| {
                RequestFailure::MaybeSent(RpcError::Poisoned(state.lock().poison(error)).into())
            })
        });

        fut.await
    }
}

/// An already-dispatched request whose response may be awaited independently of later writes.
pub(crate) struct PendingResponse<T> {
    rx: Receiver<Result<Response, RpcError>>,
    request_metrics: RequestMetricsLifecycle,
    _registration: CleanupRequestStateOnCancel,
    api_key: ApiKey,
    api_version: ApiVersion,
    response_type: PhantomData<fn() -> T>,
}

impl<T: ReadType<Cursor<Vec<u8>>>> PendingResponse<T> {
    pub(crate) async fn receive(self) -> Result<T, Error> {
        let Self {
            rx,
            mut request_metrics,
            _registration,
            api_key,
            api_version,
            ..
        } = self;
        let mut response = rx
            .await
            .map_err(|e| Error::UnexpectedError {
                message: "Receive error: response channel closed".to_string(),
                source: Some(Box::new(e)),
            })
            .and_then(|r| r.map_err(Error::from))
            .inspect_err(|_| request_metrics.complete(0))?;

        // count only the API message body, excluding the response header.
        let response_bytes =
            (response.data.get_ref().len() as u64).saturating_sub(response.data.position());
        request_metrics.complete(response_bytes);

        if let Some(mut error_response) = response.header.error_response {
            if api_key == ApiKey::Authenticate {
                // Server messages may echo credentials; discard them before errors reach logs.
                error_response.error_message =
                    Some("Authentication failed (details redacted)".to_string());
            }
            return Err(Error::FlussAPIError {
                api_error: crate::rpc::ApiError::from(error_response),
            });
        }

        let body = T::read(&mut response.data).map_err(RpcError::ReadMessageError)?;

        let read_bytes = response.data.position();
        let message_bytes = response.data.into_inner().len() as u64;
        if read_bytes != message_bytes {
            return Err(RpcError::TooMuchData {
                message_size: message_bytes,
                read: read_bytes,
                api_key,
                api_version,
            }
            .into());
        }
        Ok(body)
    }
}

impl<RW> Drop for ServerConnectionInner<RW> {
    fn drop(&mut self) {
        // A cancelled handshake may leave a write running on an uncached connection. No caller
        // can reuse the connection now, so release its transport instead of finishing the frame.
        self.state
            .lock()
            .poison(ConnectionError("connection dropped".to_string()));
        self.closed.notify_waiters();
        self.join_handle.abort();
    }
}

struct CancellationSafeFuture<F>
where
    F: Future + Send + 'static,
{
    /// Mark if the inner future finished. If not, we must spawn a helper task on drop.
    done: bool,

    /// Inner future.
    ///
    /// Wrapped in an `Option` so we can extract it during drop. Inside that option however we also need a pinned
    /// box because once this wrapper is polled, it will be pinned in memory -- even during drop. Now the inner
    /// future does not necessarily implement `Unpin`, so we need a heap allocation to pin it in memory even when we
    /// move it out of this option.
    inner: Option<BoxFuture<'static, F::Output>>,
}

impl<F> CancellationSafeFuture<F>
where
    F: Future + Send,
{
    fn new(fut: F) -> Self {
        Self {
            done: false,
            inner: Some(Box::pin(fut)),
        }
    }
}

impl<F> Future for CancellationSafeFuture<F>
where
    F: Future + Send,
{
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let inner = self
            .inner
            .as_mut()
            .expect("CancellationSafeFuture polled after completion");

        match inner.as_mut().poll(cx) {
            Poll::Ready(res) => {
                self.done = true;
                self.inner = None; // Prevent re-polling
                Poll::Ready(res)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F> Drop for CancellationSafeFuture<F>
where
    F: Future + Send + 'static,
{
    fn drop(&mut self) {
        // If the future hasn't finished yet, we must ensure it completes in the background.
        // This prevents leaving half-sent messages on the wire if the caller cancels the request.
        if let Some(fut) = self.inner.take() {
            // Attempt to get a handle to the current Tokio runtime.
            // This avoids a panic if the runtime has already shut down.
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = fut.await;
                });
            } else {
                // Fallback: If no runtime is active, we cannot spawn.
                // At this point, the future 'fut' will be dropped.
                // Since the runtime is likely shutting down anyway,
                // the underlying connection is probably being closed.
                warn!("Tokio runtime not found during drop; background task cancelled.");
            }
        }
    }
}

/// Unregisters a cancelled request, both during dispatch and while waiting for its response.
struct CleanupRequestStateOnCancel {
    state: Arc<Mutex<ConnectionState>>,
    request_id: i32,
}

impl CleanupRequestStateOnCancel {
    /// Create new helper.
    fn new(state: Arc<Mutex<ConnectionState>>, request_id: i32) -> Self {
        Self { state, request_id }
    }
}

impl Drop for CleanupRequestStateOnCancel {
    fn drop(&mut self) {
        if let ConnectionState::RequestMap(map) = self.state.lock().deref_mut() {
            map.remove(&self.request_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::rpc::ApiKey;
    use crate::rpc::api_version::ApiVersion;
    use crate::rpc::frame::{ReadError, WriteError};
    use crate::rpc::message::{ReadType, RequestBody, WriteType};
    use futures::FutureExt;
    use metrics::{SharedString, Unit};
    use metrics_util::CompositeKey;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use std::collections::HashSet;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream, DuplexStream};
    use tokio::net::{TcpListener, TcpStream};

    // -- Test-only request/response types --------------------------------

    struct TestProduceRequest;
    struct TestProduceResponse;

    impl RequestBody for TestProduceRequest {
        type ResponseBody = TestProduceResponse;
        const API_KEY: ApiKey = ApiKey::ProduceLog;
    }

    impl WriteType<Vec<u8>> for TestProduceRequest {
        fn write(&self, _w: &mut Vec<u8>) -> Result<(), WriteError> {
            Ok(())
        }
    }

    impl ReadType<Cursor<Vec<u8>>> for TestProduceResponse {
        fn read(_r: &mut Cursor<Vec<u8>>) -> Result<Self, ReadError> {
            Ok(TestProduceResponse)
        }
    }

    struct TestMetadataRequest;
    struct TestMetadataResponse;

    impl RequestBody for TestMetadataRequest {
        type ResponseBody = TestMetadataResponse;
        const API_KEY: ApiKey = ApiKey::MetaData;
    }

    impl WriteType<Vec<u8>> for TestMetadataRequest {
        fn write(&self, _w: &mut Vec<u8>) -> Result<(), WriteError> {
            Ok(())
        }
    }

    impl ReadType<Cursor<Vec<u8>>> for TestMetadataResponse {
        fn read(_r: &mut Cursor<Vec<u8>>) -> Result<Self, ReadError> {
            Ok(TestMetadataResponse)
        }
    }

    // -- Mock server -----------------------------------------------------

    /// Reads framed requests and echoes back minimal success responses.
    async fn mock_echo_server(mut stream: tokio::io::DuplexStream) {
        loop {
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).await.is_err() {
                return;
            }
            let len = i32::from_be_bytes(len_buf) as usize;

            let mut payload = vec![0u8; len];
            if stream.read_exact(&mut payload).await.is_err() {
                return;
            }

            // Header layout: api_key(2) + api_version(2) + request_id(4)
            let request_id = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);

            // Response: resp_type(1, 0=success) + request_id(4)
            let mut resp = Vec::with_capacity(5);
            resp.push(0u8);
            resp.extend_from_slice(&request_id.to_be_bytes());

            let resp_len = (resp.len() as i32).to_be_bytes();
            if stream.write_all(&resp_len).await.is_err()
                || stream.write_all(&resp).await.is_err()
                || stream.flush().await.is_err()
            {
                return;
            }
        }
    }

    /// Reads framed requests and echoes back error responses (resp_type=1).
    async fn mock_error_server(
        mut stream: tokio::io::DuplexStream,
        error: crate::proto::ErrorResponse,
    ) {
        use prost::Message;

        loop {
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).await.is_err() {
                return;
            }
            let len = i32::from_be_bytes(len_buf) as usize;

            let mut payload = vec![0u8; len];
            if stream.read_exact(&mut payload).await.is_err() {
                return;
            }

            let request_id = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);

            let mut err_buf = Vec::new();
            error.encode(&mut err_buf).expect("ErrorResponse encode");

            let mut resp = Vec::with_capacity(5 + err_buf.len());
            resp.push(1u8); // ERROR_RESPONSE
            resp.extend_from_slice(&request_id.to_be_bytes());
            resp.extend(err_buf);

            let resp_len = (resp.len() as i32).to_be_bytes();
            if stream.write_all(&resp_len).await.is_err()
                || stream.write_all(&resp).await.is_err()
                || stream.flush().await.is_err()
            {
                return;
            }
        }
    }

    // -- Recorder setup --------------------------------------------------

    // Each metrics test uses a local recorder on its current-thread Tokio runtime,
    // so concurrent real-RPC tests cannot change or consume its metric samples.

    fn server_api_versions(server_versions: &[PbApiVersion]) -> ServerApiVersions {
        ServerApiVersions::new(server_versions).unwrap()
    }

    type SnapshotEntry = (CompositeKey, Option<Unit>, Option<SharedString>, DebugValue);

    fn has_api_label(key: &CompositeKey, label: &str) -> bool {
        key.key()
            .labels()
            .any(|l| l.key() == LABEL_API_KEY && l.value() == label)
    }

    fn counter_for_label(entries: &[SnapshotEntry], metric_name: &str, label: &str) -> u64 {
        entries
            .iter()
            .find_map(|(key, _, _, value)| {
                if key.key().name() != metric_name || !has_api_label(key, label) {
                    return None;
                }
                match value {
                    DebugValue::Counter(v) => Some(*v),
                    _ => None,
                }
            })
            .unwrap_or(0)
    }

    fn gauge_for_label(entries: &[SnapshotEntry], metric_name: &str, label: &str) -> f64 {
        entries
            .iter()
            .find_map(|(key, _, _, value)| {
                if key.key().name() != metric_name || !has_api_label(key, label) {
                    return None;
                }
                match value {
                    DebugValue::Gauge(v) => Some(v.into_inner()),
                    _ => None,
                }
            })
            .unwrap_or(0.0)
    }

    fn counter_sum(entries: &[SnapshotEntry], metric_name: &str) -> u64 {
        entries
            .iter()
            .filter_map(|(key, _, _, value)| {
                if key.key().name() != metric_name {
                    return None;
                }
                match value {
                    DebugValue::Counter(v) => Some(*v),
                    _ => None,
                }
            })
            .sum()
    }

    fn histogram_sample_count_for_label(
        entries: &[SnapshotEntry],
        metric_name: &str,
        label: &str,
    ) -> usize {
        entries
            .iter()
            .find_map(|(key, _, _, value)| {
                if key.key().name() != metric_name || !has_api_label(key, label) {
                    return None;
                }
                match value {
                    DebugValue::Histogram(v) => Some(v.len()),
                    _ => None,
                }
            })
            .unwrap_or(0)
    }

    // -- Tests -----------------------------------------------------------

    #[tokio::test]
    async fn request_failure_distinguishes_closed_connection_from_partial_write() {
        let (conn, _server) = duplex_conn(4096);
        conn.close_if_idle(Instant::now(), Duration::ZERO).unwrap();
        assert!(matches!(
            conn.request_with_send_status(TestProduceRequest, &mut false, None)
                .await,
            Err(RequestFailure::NotSent(_))
        ));

        // Once any part of the frame reached the peer, a disconnect cannot prove rejection.
        let (conn, mut server) = duplex_conn(8);
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            let mut started = false;
            tokio::join!(
                conn.request_with_send_status(TestProduceRequest, &mut started, None),
                async {
                    server.read_u8().await.unwrap();
                    drop(server);
                }
            )
        })
        .await
        .expect("partial write did not fail after disconnect");
        assert!(matches!(result, Err(RequestFailure::MaybeSent(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn dispatch_cannot_start_writing_after_the_commit_deadline() {
        use futures::FutureExt;
        let (conn, _peer) = duplex_conn(4096);
        let lock = conn.stream_write.lock().await;
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut started = false;
        {
            let send =
                conn.dispatch_with_send_status(TestProduceRequest, &mut started, Some(deadline));
            tokio::pin!(send);
            assert!(send.as_mut().now_or_never().is_none());
            tokio::time::advance(Duration::from_secs(1)).await;
            drop(lock);
            assert!(
                matches!(send.await, Err(RequestFailure::NotSent(e)) if e.api_error() == Some(crate::rpc::FlussError::RequestTimeOut))
            );
        }
        assert!(!started);
    }

    /// ProduceLog-only version table, so `dispatch_request` skips the real handshake.
    fn produce_api_versions() -> ServerApiVersions {
        server_api_versions(&[PbApiVersion {
            api_key: 1014,
            min_version: 0,
            max_version: 0,
        }])
    }

    /// Connection over an in-memory duplex with ProduceLog already negotiated.
    fn duplex_conn(
        capacity: usize,
    ) -> (ServerConnectionInner<BufStream<DuplexStream>>, DuplexStream) {
        let (client, server) = tokio::io::duplex(capacity);
        let conn = ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));
        *conn.api_versions.lock() = Some(produce_api_versions());
        (conn, server)
    }

    /// Reads one request frame and returns its request id.
    async fn read_request_id(server: &mut (impl AsyncRead + Unpin)) -> i32 {
        let len = server.read_i32().await.unwrap();
        let mut frame = vec![0; len as usize];
        server.read_exact(&mut frame).await.unwrap();
        i32::from_be_bytes(frame[4..8].try_into().unwrap())
    }

    async fn write_empty_response(server: &mut (impl AsyncWrite + Unpin), request_id: i32) {
        server.write_i32(5).await.unwrap();
        server.write_u8(0).await.unwrap();
        server.write_i32(request_id).await.unwrap();
    }

    /// Metrics for the dispatched path are covered by the `request_` metrics tests below,
    /// which now run through `dispatch_request` + `PendingResponse::receive` as well.
    #[tokio::test]
    async fn dispatched_response_keeps_registration_until_ack() {
        let (conn, mut server) = duplex_conn(4096);
        let pending = conn.dispatch_request(TestProduceRequest).await.unwrap();
        assert!(matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.len() == 1));
        let request_id = read_request_id(&mut server).await;
        write_empty_response(&mut server, request_id).await;
        pending.receive().await.unwrap();
        assert!(matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.is_empty()));
    }

    #[tokio::test(start_paused = true)]
    async fn complete_frames_update_last_activity() {
        let (conn, mut server) = duplex_conn(1);
        let created_at = conn.last_activity();

        tokio::time::advance(Duration::from_secs(1)).await;
        let (pending, request_id) = tokio::join!(
            conn.dispatch_request(TestProduceRequest),
            read_request_id(&mut server)
        );
        let pending = pending.unwrap();
        assert_eq!(conn.last_activity(), created_at + Duration::from_secs(1));

        tokio::time::advance(Duration::from_secs(1)).await;
        server.write_i32(5).await.unwrap();
        server.write_u8(0).await.unwrap();
        assert_eq!(conn.last_activity(), created_at + Duration::from_secs(1));

        tokio::time::advance(Duration::from_secs(1)).await;
        server.write_i32(request_id).await.unwrap();
        pending.receive().await.unwrap();
        assert_eq!(conn.last_activity(), created_at + Duration::from_secs(3));
    }

    #[tokio::test]
    async fn cancelling_dispatched_response_unregisters_request() {
        let (conn, _server) = duplex_conn(4096);
        let pending = conn.dispatch_request(TestProduceRequest).await.unwrap();
        assert!(matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.len() == 1));
        drop(pending);
        assert!(matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.is_empty()));
    }

    #[tokio::test]
    async fn cancelled_partial_dispatch_still_poisoned_on_write_failure() {
        let (writer, server) = tokio::io::duplex(8);
        // Keep the read side open on its own transport: otherwise dropping the write
        // peer can poison through read EOF and mask a broken write-error path.
        let (reader, _read_peer) = tokio::io::duplex(8);
        let conn = ServerConnectionInner::new(
            BufStream::new(tokio::io::join(reader, writer)),
            usize::MAX,
            Arc::from("t"),
        );
        *conn.api_versions.lock() = Some(produce_api_versions());
        // A 12-byte frame cannot fit the 8-byte transport, so dropping this future leaves
        // the cancellation-safe write running in the background.
        assert!(
            conn.dispatch_request(TestProduceRequest)
                .now_or_never()
                .is_none()
        );
        assert!(matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.is_empty()));
        drop(server);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !conn.is_poisoned() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled write did not poison the connection");
        assert!(conn.dispatch_request(TestProduceRequest).await.is_err());
    }

    #[tokio::test]
    async fn dropping_connection_abandons_cancelled_partial_dispatch() {
        let (conn, mut server) = duplex_conn(8);
        let write_half = Arc::downgrade(&conn.stream_write);
        assert!(
            conn.dispatch_request(TestProduceRequest)
                .now_or_never()
                .is_none()
        );
        drop(conn);

        tokio::time::timeout(Duration::from_secs(1), async {
            while write_half.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the cancelled write must release the dropped connection's transport");

        let mut received = Vec::new();
        server.read_to_end(&mut received).await.unwrap();
        assert_eq!(received.len(), 8);
    }

    #[tokio::test]
    async fn cancelled_partial_dispatch_finishes_before_next_frame() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (conn, mut server) = duplex_conn(8);
            assert!(
                conn.dispatch_request(TestProduceRequest)
                    .now_or_never()
                    .is_none()
            );
            let (pending, ()) = tokio::join!(conn.dispatch_request(TestProduceRequest), async {
                // Cancellation must finish the first frame before the successor writes.
                for expected_id in 0..2 {
                    assert_eq!(read_request_id(&mut server).await, expected_id);
                }
                write_empty_response(&mut server, 1).await;
            });
            pending.unwrap().receive().await.unwrap();
            assert!(!conn.is_poisoned());
            assert!(
                matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.is_empty())
            );
        })
        .await
        .expect("cancelled partial write blocked its successor");
    }

    #[tokio::test]
    async fn request_records_metrics_for_reportable_api_key() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);

        let (client, server) = tokio::io::duplex(4096);
        tokio::spawn(mock_echo_server(server));

        let conn = ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));
        *conn.api_versions.lock() = Some(server_api_versions(&[PbApiVersion {
            api_key: 1014,
            min_version: 0,
            max_version: 0,
        }]));

        let before: Vec<_> = snapshotter.snapshot().into_vec();
        let request_before = counter_for_label(&before, CLIENT_REQUESTS_TOTAL, "produce_log");
        let response_before = counter_for_label(&before, CLIENT_RESPONSES_TOTAL, "produce_log");
        let latency_samples_before =
            histogram_sample_count_for_label(&before, CLIENT_REQUEST_LATENCY_MS, "produce_log");

        conn.request(TestProduceRequest).await.unwrap();

        let after: Vec<_> = snapshotter.snapshot().into_vec();
        let request_after = counter_for_label(&after, CLIENT_REQUESTS_TOTAL, "produce_log");
        let response_after = counter_for_label(&after, CLIENT_RESPONSES_TOTAL, "produce_log");
        let latency_samples_after =
            histogram_sample_count_for_label(&after, CLIENT_REQUEST_LATENCY_MS, "produce_log");
        assert_eq!(
            request_after - request_before,
            1,
            "produce_log request counter should increment by 1"
        );
        assert_eq!(
            response_after - response_before,
            1,
            "produce_log completion counter should increment by 1"
        );
        assert_eq!(
            latency_samples_after - latency_samples_before,
            1,
            "request latency histogram sample count should increment by 1 for produce_log"
        );
    }

    #[tokio::test]
    async fn request_skips_metrics_for_non_reportable_api_key() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);

        let (client, server) = tokio::io::duplex(4096);
        tokio::spawn(mock_echo_server(server));

        let conn = ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));
        *conn.api_versions.lock() = Some(server_api_versions(&[PbApiVersion {
            api_key: 1012,
            min_version: 0,
            max_version: 0,
        }]));
        let before: Vec<_> = snapshotter.snapshot().into_vec();
        let request_sum_before = counter_sum(&before, CLIENT_REQUESTS_TOTAL);
        let response_sum_before = counter_sum(&before, CLIENT_RESPONSES_TOTAL);

        conn.request(TestMetadataRequest).await.unwrap();

        let snapshot: Vec<_> = snapshotter.snapshot().into_vec();
        let request_sum_after = counter_sum(&snapshot, CLIENT_REQUESTS_TOTAL);
        let response_sum_after = counter_sum(&snapshot, CLIENT_RESPONSES_TOTAL);
        assert_eq!(
            request_sum_after, request_sum_before,
            "non-reportable API keys must not change request counters"
        );
        assert_eq!(
            response_sum_after, response_sum_before,
            "non-reportable API keys must not change response counters"
        );

        // No metric entry should carry a non-reportable API key label.
        let non_reportable = snapshot
            .iter()
            .any(|(key, _, _, _)| has_api_label(key, "metadata"));
        assert!(
            !non_reportable,
            "non-reportable API keys must not appear in metrics"
        );
    }

    #[tokio::test]
    async fn request_records_completion_metrics_when_send_fails() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);

        let (client, server) = tokio::io::duplex(64);
        drop(server); // force write failure on request path
        let conn = ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));
        *conn.api_versions.lock() = Some(server_api_versions(&[PbApiVersion {
            api_key: 1014,
            min_version: 0,
            max_version: 0,
        }]));

        let before: Vec<_> = snapshotter.snapshot().into_vec();
        let request_before = counter_for_label(&before, CLIENT_REQUESTS_TOTAL, "produce_log");
        let response_before = counter_for_label(&before, CLIENT_RESPONSES_TOTAL, "produce_log");
        let bytes_received_before =
            counter_for_label(&before, CLIENT_BYTES_RECEIVED_TOTAL, "produce_log");
        let result = conn.request(TestProduceRequest).await;
        assert!(
            result.is_err(),
            "request should fail when transport is closed"
        );
        let after: Vec<_> = snapshotter.snapshot().into_vec();
        let request_after = counter_for_label(&after, CLIENT_REQUESTS_TOTAL, "produce_log");
        let response_after = counter_for_label(&after, CLIENT_RESPONSES_TOTAL, "produce_log");
        let bytes_received_after =
            counter_for_label(&after, CLIENT_BYTES_RECEIVED_TOTAL, "produce_log");
        let inflight_after = gauge_for_label(&after, CLIENT_REQUESTS_IN_FLIGHT, "produce_log");

        assert_eq!(
            request_after - request_before,
            1,
            "failed request should still count as request"
        );
        assert_eq!(
            response_after - response_before,
            1,
            "failed request should still count as a completion like Java ConnectionMetrics"
        );
        assert_eq!(
            bytes_received_after - bytes_received_before,
            0,
            "failed send should record zero received bytes"
        );
        assert_eq!(
            inflight_after, 0.0,
            "in-flight gauge must return to zero after failure"
        );
    }

    #[tokio::test]
    async fn request_records_completion_metrics_when_server_returns_api_error() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);

        let (client, server) = tokio::io::duplex(4096);
        tokio::spawn(mock_error_server(
            server,
            crate::proto::ErrorResponse {
                error_code: 1,
                error_message: Some("test error".to_string()),
            },
        ));

        let conn = ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));
        *conn.api_versions.lock() = Some(server_api_versions(&[PbApiVersion {
            api_key: 1014,
            min_version: 0,
            max_version: 0,
        }]));

        let before: Vec<_> = snapshotter.snapshot().into_vec();
        let response_before = counter_for_label(&before, CLIENT_RESPONSES_TOTAL, "produce_log");
        let bytes_received_before =
            counter_for_label(&before, CLIENT_BYTES_RECEIVED_TOTAL, "produce_log");

        let result = conn.request(TestProduceRequest).await;
        assert!(
            matches!(result, Err(Error::FlussAPIError { .. })),
            "request should fail with FlussAPIError when server returns error_response"
        );

        let after: Vec<_> = snapshotter.snapshot().into_vec();
        let response_after = counter_for_label(&after, CLIENT_RESPONSES_TOTAL, "produce_log");
        let bytes_received_after =
            counter_for_label(&after, CLIENT_BYTES_RECEIVED_TOTAL, "produce_log");
        let inflight_after = gauge_for_label(&after, CLIENT_REQUESTS_IN_FLIGHT, "produce_log");

        assert_eq!(
            response_after - response_before,
            1,
            "API error response should count as completion like Java"
        );
        assert_eq!(
            bytes_received_after - bytes_received_before,
            0,
            "API error response should record zero body bytes like Java onRequestFailure"
        );
        assert_eq!(
            inflight_after, 0.0,
            "in-flight gauge must return to zero after API error"
        );
    }

    #[tokio::test]
    async fn authentication_errors_redact_server_details() {
        use crate::rpc::FlussError;
        use crate::rpc::message::AuthenticateRequest;

        for error in [
            FlussError::AuthenticateException,
            FlussError::RetriableAuthenticateException,
        ] {
            let (client, server) = tokio::io::duplex(4096);
            let server_task = tokio::spawn(mock_error_server(
                server,
                crate::proto::ErrorResponse {
                    error_code: error.code(),
                    error_message: Some(
                        "gateway-private user-private password-private".to_string(),
                    ),
                },
            ));
            let conn =
                ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));
            let request = AuthenticateRequest::new_plain_with_authorization_id(
                "gateway-private",
                "password-private",
                Some("user-private"),
            );
            let result = conn.request(request).await.unwrap_err();
            assert_eq!(result.api_error(), Some(error));
            assert_eq!(result.is_retriable(), error.is_retriable());
            for output in [format!("{result}"), format!("{result:?}")] {
                for secret in ["gateway-private", "user-private", "password-private"] {
                    assert!(!output.contains(secret));
                }
            }
            drop(conn);
            server_task.await.unwrap();
        }
    }

    /// A plaintext client on a TLS listener gets a `SERVER_FAILURE` frame, which has no request
    /// id, and then the server closes the connection.
    #[tokio::test]
    async fn server_failure_fails_the_connection_with_the_server_error() {
        use crate::rpc::FlussError;
        use prost::Message;

        let (client, mut server) = tokio::io::duplex(4096);
        let server_task = tokio::spawn(async move {
            let mut len_buf = [0u8; 4];
            server.read_exact(&mut len_buf).await.unwrap();
            let mut request = vec![0u8; i32::from_be_bytes(len_buf) as usize];
            server.read_exact(&mut request).await.unwrap();

            let mut frame = vec![2u8]; // SERVER_FAILURE
            crate::proto::ErrorResponse {
                error_code: FlussError::AuthenticateException.code(),
                error_message: Some("Listener 'CLIENT' requires TLS".to_string()),
            }
            .encode(&mut frame)
            .unwrap();
            server
                .write_all(&(frame.len() as i32).to_be_bytes())
                .await
                .unwrap();
            server.write_all(&frame).await.unwrap();
            // Dropping the stream closes the connection.
        });
        let conn = ServerConnectionInner::new(BufStream::new(client), usize::MAX, Arc::from("t"));

        // The request in flight and every later request fail with the server's error.
        for _ in 0..2 {
            let error = conn
                .request(ApiVersionsRequest::new("fluss-rust", "test"))
                .await
                .unwrap_err();
            assert_eq!(
                error.api_error(),
                Some(FlussError::AuthenticateException),
                "{error}"
            );
            assert!(!error.is_retriable(), "{error}");
            assert!(error.to_string().contains("requires TLS"), "{error}");
        }
        server_task.await.unwrap();
    }

    #[test]
    fn sasl_config_debug_redacts_credentials() {
        let client = RpcClient::new().with_sasl_and_authorization_id(
            "gateway-private".to_string(),
            "password-private".to_string(),
            Some("user-private".to_string()),
        );
        let debug = format!("{client:?}");
        for secret in ["gateway-private", "user-private", "password-private"] {
            assert!(!debug.contains(secret));
        }
    }

    #[tokio::test]
    async fn server_api_versions_negotiation() {
        assert_eq!(
            resolve_api_version_for(None, ApiKey::ApiVersion).unwrap(),
            ApiVersion(0)
        );

        assert_eq!(
            resolve_api_version_for(None, ApiKey::PutKv).unwrap(),
            ApiVersion(3)
        );

        assert_eq!(
            resolve_api_version_for(None, ApiKey::AlterTable).unwrap(),
            ApiVersion(1)
        );

        let server_versions = vec![
            // PutKv: server v0..v3, client v0..v3 → negotiated v3
            PbApiVersion {
                api_key: 1016,
                min_version: 0,
                max_version: 3,
            },
            // ProduceLog: server v0..v2, client v0..v1 → negotiated v1
            PbApiVersion {
                api_key: 1014,
                min_version: 0,
                max_version: 2,
            },
            // Disjoint: server v5..v7, client v0..v1 → error
            PbApiVersion {
                api_key: 1015,
                min_version: 5,
                max_version: 7,
            },
            // Unknown key (9999) → skipped
            PbApiVersion {
                api_key: 9999,
                min_version: 0,
                max_version: 5,
            },
        ];
        let negotiated = server_api_versions(&server_versions);

        // Successful negotiation cases
        assert_eq!(
            negotiated.highest_available_version(ApiKey::PutKv).unwrap(),
            ApiVersion(3)
        );

        let old_server_versions = server_api_versions(&[PbApiVersion {
            api_key: 1016,
            min_version: 0,
            max_version: 2,
        }]);
        assert_eq!(
            old_server_versions
                .highest_available_version(ApiKey::PutKv)
                .unwrap(),
            ApiVersion(2)
        );
        assert_eq!(
            negotiated
                .highest_available_version(ApiKey::ProduceLog)
                .unwrap(),
            ApiVersion(1)
        );

        // Disjoint range → error
        assert!(
            negotiated
                .highest_available_version(ApiKey::FetchLog)
                .unwrap_err()
                .to_string()
                .contains(&format!(
                    "The server does not support {:?}",
                    ApiKey::FetchLog
                ))
        );

        // Unknown key is skipped → not in map → error
        assert!(
            negotiated
                .highest_available_version(ApiKey::Unknown(9999))
                .is_err()
        );

        // Key not advertised by server → error
        assert!(
            server_api_versions(&[])
                .highest_available_version(ApiKey::FetchLog)
                .is_err()
        );
    }

    async fn dispatch_fetch_log(
        request: &crate::rpc::message::FetchLogRequest,
        min_version: i32,
        max_version: i32,
    ) -> Vec<u8> {
        let (conn, mut server) = duplex_conn(4096);
        *conn.api_versions.lock() = Some(server_api_versions(&[PbApiVersion {
            api_key: 1015,
            min_version,
            max_version,
        }]));
        let _pending = conn.dispatch_request(request).await.unwrap();
        server.read_message(4096).await.unwrap()
    }

    #[tokio::test]
    async fn ordinary_fetch_log_preserves_projection_and_filter_across_versions() {
        use crate::proto::{
            FetchLogRequest, PbFetchLogReqForBucket, PbFetchLogReqForTable, PbPredicate,
        };
        use prost::Message;
        let body = FetchLogRequest {
            follower_server_id: -1,
            tables_req: vec![PbFetchLogReqForTable {
                table_id: 42,
                projection_pushdown_enabled: true,
                projected_fields: vec![2, 0],
                buckets_req: vec![PbFetchLogReqForBucket {
                    bucket_id: 3,
                    fetch_offset: 19,
                    ..Default::default()
                }],
                filter_schema_id: Some(7),
                filter_predicate: Some(PbPredicate {
                    leaf: Some(crate::proto::PbLeafPredicate {
                        function: 6,
                        field_id: 2,
                        literals: vec![],
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let request = crate::rpc::message::FetchLogRequest::new(body.clone());
        for (min, max) in [(0, 0), (0, 1), (1, 1)] {
            let frame = dispatch_fetch_log(&request, min, max).await;
            assert_eq!(i16::from_be_bytes([frame[2], frame[3]]), max as i16);
            assert_eq!(&frame[REQUEST_HEADER_LENGTH..], body.encode_to_vec());
        }
    }

    #[tokio::test]
    async fn fetch_log_sends_variant_hints_only_to_v1_peers() {
        use crate::proto::{FetchLogRequest, PbFetchLogReqForTable, PbVariantFieldProjection};
        use prost::Message;

        let request = crate::rpc::message::FetchLogRequest::new(FetchLogRequest {
            tables_req: vec![PbFetchLogReqForTable {
                projection_pushdown_enabled: true,
                projected_fields: vec![2],
                variant_field_projections: vec![PbVariantFieldProjection {
                    column_index: Some(2),
                    field_names: vec!["city".into()],
                }],
                ..Default::default()
            }],
            ..Default::default()
        });
        // A retry against a newer peer must still carry the original hints.
        for version in [0, 1] {
            let frame = dispatch_fetch_log(&request, 0, version).await;
            assert_eq!(i16::from_be_bytes([frame[2], frame[3]]), version as i16);
            let body = FetchLogRequest::decode(&frame[REQUEST_HEADER_LENGTH..]).unwrap();
            let table = &body.tables_req[0];
            assert!(table.projection_pushdown_enabled);
            assert_eq!(table.projected_fields, [2]);
            if version == 0 {
                assert!(table.variant_field_projections.is_empty());
            } else {
                assert_eq!(table.variant_field_projections[0].field_names, ["city"]);
            }
        }
    }

    #[test]
    fn snapshot_metadata_version_negotiates_with_legacy_servers() {
        for server_max in [0, 1] {
            let negotiated = server_api_versions(&[PbApiVersion {
                api_key: 1024,
                min_version: 0,
                max_version: server_max,
            }]);
            let expected = if cfg!(feature = "kv-snapshot") {
                server_max as i16
            } else {
                0
            };
            assert_eq!(
                negotiated
                    .highest_available_version(ApiKey::GetKvSnapshotMetadata)
                    .unwrap(),
                ApiVersion(expected),
            );
        }
    }

    #[test]
    fn server_api_versions_returns_error_for_out_of_range_api_key() {
        let api_key = i32::from(i16::MAX) + 1;
        let error = ServerApiVersions::new(&[PbApiVersion {
            api_key,
            min_version: 0,
            max_version: 0,
        }])
        .unwrap_err();

        assert!(matches!(
            error,
            Error::UnexpectedError { message, .. }
                if message.contains("api_key") && message.contains(&api_key.to_string())
        ));
    }

    #[test]
    fn server_api_versions_returns_error_for_out_of_range_min_version() {
        let min_version = i32::from(i16::MAX) + 1;
        let error = ServerApiVersions::new(&[PbApiVersion {
            api_key: 1014,
            min_version,
            max_version: 0,
        }])
        .unwrap_err();

        assert!(matches!(
            error,
            Error::UnexpectedError { message, .. }
                if message.contains("min_version") && message.contains(&min_version.to_string())
        ));
    }

    #[test]
    fn server_api_versions_returns_error_for_out_of_range_max_version() {
        let max_version = i32::from(i16::MIN) - 1;
        let error = ServerApiVersions::new(&[PbApiVersion {
            api_key: 1014,
            min_version: 0,
            max_version,
        }])
        .unwrap_err();

        assert!(matches!(
            error,
            Error::UnexpectedError { message, .. }
                if message.contains("max_version") && message.contains(&max_version.to_string())
        ));
    }

    #[test]
    fn server_type_validation() {
        // Happy path: server advertises the expected type.
        assert!(
            validate_server_type(
                &ServerType::CoordinatorServer,
                Some(ServerType::CoordinatorServer.to_type_id()),
            )
            .is_ok()
        );
        assert!(
            validate_server_type(
                &ServerType::TabletServer,
                Some(ServerType::TabletServer.to_type_id()),
            )
            .is_ok()
        );
        assert!(
            validate_server_type(
                &ServerType::Unknown,
                Some(ServerType::CoordinatorServer.to_type_id()),
            )
            .is_ok()
        );
        assert!(
            validate_server_type(
                &ServerType::Unknown,
                Some(ServerType::TabletServer.to_type_id()),
            )
            .is_ok()
        );
        assert!(validate_server_type(&ServerType::Unknown, Some(99),).is_ok());

        // Mismatch: connected to a coordinator while expecting a tablet server
        // (and vice versa).
        let err = validate_server_type(
            &ServerType::TabletServer,
            Some(ServerType::CoordinatorServer.to_type_id()),
        )
        .unwrap_err();
        assert!(
            matches!(err, Error::InvalidServerType { .. }),
            "expected InvalidServerType, got: {err:?}"
        );

        assert!(matches!(
            validate_server_type(
                &ServerType::CoordinatorServer,
                Some(ServerType::TabletServer.to_type_id()),
            ),
            Err(Error::InvalidServerType { .. })
        ));

        validate_server_type(&ServerType::TabletServer, None).ok();
        // Unknown / unmapped type id is treated as Unknown, which still fails
        // when the client expects a concrete server type.
        assert!(matches!(
            validate_server_type(&ServerType::CoordinatorServer, Some(99),),
            Err(Error::InvalidServerType { .. })
        ));
    }

    // -- Connection cache ------------------------------------------------

    #[tokio::test]
    async fn connect_timeout_bounds_api_negotiation_and_authentication() {
        use prost::Message;

        for stalled_api in [ApiKey::ApiVersion, ApiKey::Authenticate] {
            let connect_timeout = Duration::from_secs(60);
            let negotiation_time = Duration::from_secs(40);
            let listener = bind().await;
            let client = Arc::new(
                RpcClient::new()
                    .with_timeout(connect_timeout)
                    .with_sasl("user".to_string(), "password".to_string()),
            );
            let server = node(1, port(&listener), ServerType::TabletServer);
            let connecting = {
                let client = Arc::clone(&client);
                tokio::spawn(async move { client.get_connection(&server).await })
            };
            let (mut stream, _) = listener.accept().await.unwrap();
            loop {
                let len = stream.read_i32().await.unwrap();
                let mut request = vec![0; len as usize];
                stream.read_exact(&mut request).await.unwrap();
                let api = ApiKey::from(i16::from_be_bytes([request[0], request[1]]));
                if api == stalled_api {
                    break;
                }
                assert_eq!(api, ApiKey::ApiVersion);
                tokio::time::pause();
                tokio::time::advance(negotiation_time).await;
                tokio::time::resume();
                let mut response = vec![0];
                response.extend_from_slice(&request[4..8]);
                crate::proto::ApiVersionsResponse {
                    api_versions: vec![PbApiVersion {
                        api_key: i32::from(i16::from(ApiKey::Authenticate)),
                        min_version: 0,
                        max_version: 0,
                    }],
                    server_type: Some(ServerType::TabletServer.to_type_id()),
                }
                .encode(&mut response)
                .unwrap();
                stream.write_i32(response.len() as i32).await.unwrap();
                stream.write_all(&response).await.unwrap();
            }

            tokio::time::pause();
            tokio::time::advance(if stalled_api == ApiKey::ApiVersion {
                connect_timeout
            } else {
                connect_timeout - negotiation_time
            })
            .await;
            tokio::time::resume();

            let error = tokio::time::timeout(Duration::from_secs(2), connecting)
                .await
                .expect("the configured connect timeout also bounds the handshake")
                .unwrap()
                .unwrap_err();
            assert!(error.is_retriable(), "{stalled_api:?}: {error}");
            assert!(client.cached_endpoints().is_empty());
            assert_closed(&mut stream).await;
        }
    }

    async fn bind() -> TcpListener {
        TcpListener::bind("127.0.0.1:0").await.unwrap()
    }

    fn node(id: i32, port: u16, server_type: ServerType) -> ServerNode {
        ServerNode::new(id, "127.0.0.1".to_string(), u32::from(port), server_type)
    }

    fn port(listener: &TcpListener) -> u16 {
        listener.local_addr().unwrap().port()
    }

    async fn accept_handshake(
        listener: &TcpListener,
        server_type: &ServerType,
        before_reply: impl FnOnce(),
    ) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        answer_api_versions(&mut stream, server_type, before_reply).await;
        stream
    }

    /// Reads one request frame and returns its API key, request ID and body.
    async fn read_request(stream: &mut (impl AsyncRead + Unpin)) -> (ApiKey, [u8; 4], Vec<u8>) {
        let len = stream.read_i32().await.unwrap();
        let mut request = vec![0u8; len as usize];
        stream.read_exact(&mut request).await.unwrap();
        let api_key = ApiKey::from(i16::from_be_bytes([request[0], request[1]]));
        let request_id = request[4..8].try_into().unwrap();
        (
            api_key,
            request_id,
            request.split_off(REQUEST_HEADER_LENGTH),
        )
    }

    async fn write_response(
        stream: &mut (impl AsyncWrite + Unpin),
        request_id: [u8; 4],
        body: impl prost::Message,
    ) {
        let mut reply = vec![0u8];
        reply.extend_from_slice(&request_id);
        body.encode(&mut reply).unwrap();
        stream.write_i32(reply.len() as i32).await.unwrap();
        stream.write_all(&reply).await.unwrap();
        stream.flush().await.unwrap();
    }

    /// Answers the API version check, advertising the `Authenticate` API.
    async fn answer_api_versions(
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        server_type: &ServerType,
        before_reply: impl FnOnce(),
    ) {
        let (api_key, request_id, _) = read_request(stream).await;
        assert_eq!(api_key, ApiKey::ApiVersion);
        before_reply();
        let response = crate::proto::ApiVersionsResponse {
            api_versions: vec![PbApiVersion {
                api_key: i32::from(i16::from(ApiKey::Authenticate)),
                min_version: 0,
                max_version: 0,
            }],
            server_type: Some(server_type.to_type_id()),
        };
        write_response(stream, request_id, response).await;
    }

    async fn connect(
        client: &RpcClient,
        node: &ServerNode,
        listener: &TcpListener,
    ) -> (ServerConnection, TcpStream) {
        connect_with(client, node, listener, || {}).await
    }

    async fn connect_with(
        client: &RpcClient,
        node: &ServerNode,
        listener: &TcpListener,
        before_reply: impl FnOnce(),
    ) -> (ServerConnection, TcpStream) {
        let (connection, stream) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                client.get_connection(node),
                accept_handshake(listener, node.server_type(), before_reply)
            )
        })
        .await
        .unwrap_or_else(|_| panic!("no new connection to {}", node.url()));
        (connection.unwrap(), stream)
    }

    fn endpoint(node: &ServerNode) -> String {
        ConnectionKey::from(node).to_string()
    }

    async fn assert_closed(stream: &mut TcpStream) {
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut buf))
            .await
            .expect("the connection was not closed");
        assert_eq!(read.unwrap(), 0);
    }

    #[tokio::test]
    async fn connections_are_cached_per_endpoint() {
        let (old_listener, new_listener) = (bind().await, bind().await);
        let client = RpcClient::new();
        let at_old = node(1, port(&old_listener), ServerType::TabletServer);
        let at_new = node(1, port(&new_listener), ServerType::TabletServer);

        let (old_connection, _old_stream) = connect(&client, &at_old, &old_listener).await;
        let (new_connection, _new_stream) = connect(&client, &at_new, &new_listener).await;
        assert!(!Arc::ptr_eq(&old_connection, &new_connection));

        let reused_old = client.get_connection(&at_old).await.unwrap();
        let reused_new = client.get_connection(&at_new).await.unwrap();
        assert!(Arc::ptr_eq(&reused_old, &old_connection));
        assert!(Arc::ptr_eq(&reused_new, &new_connection));

        client.disconnect_endpoint(&at_old);
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&at_new)])
        );
    }

    #[tokio::test]
    async fn disconnect_drops_every_endpoint_of_server() {
        let (old_listener, new_listener) = (bind().await, bind().await);
        let client = RpcClient::new();
        let at_old = node(1, port(&old_listener), ServerType::TabletServer);
        let at_new = node(1, port(&new_listener), ServerType::TabletServer);
        let other_server = node(2, port(&old_listener), ServerType::TabletServer);
        let mut connections = Vec::new();
        for (cached, listener) in [
            (&at_old, &old_listener),
            (&at_new, &new_listener),
            (&other_server, &old_listener),
        ] {
            connections.push(connect(&client, cached, listener).await);
        }

        client.disconnect(at_old.uid());
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&other_server)])
        );
    }

    #[tokio::test]
    async fn connections_to_superseded_endpoints_are_not_cached() {
        let (old_listener, new_listener) = (bind().await, bind().await);
        let client = RpcClient::new();
        let at_old = node(1, port(&old_listener), ServerType::TabletServer);
        let at_new = node(1, port(&new_listener), ServerType::TabletServer);

        let (connection, _old_stream) = connect_with(&client, &at_old, &old_listener, || {
            client.disconnect_superseded_endpoints(std::slice::from_ref(&at_new))
        })
        .await;
        assert!(client.cached_endpoints().is_empty());
        let released = Arc::downgrade(&connection);
        drop(connection);
        assert!(released.upgrade().is_none());

        let (_stale_connection, _stale_stream) = connect(&client, &at_old, &old_listener).await;
        connect(&client, &at_new, &new_listener).await;
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&at_new)])
        );

        client.disconnect_superseded_endpoints(std::slice::from_ref(&at_old));
        connect(&client, &at_old, &old_listener).await;
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&at_old)])
        );

        client.disconnect_superseded_endpoints(&[]);
        connect(&client, &at_new, &new_listener).await;
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&at_old), endpoint(&at_new)])
        );
    }

    #[tokio::test]
    async fn superseded_endpoints_are_disconnected() {
        let listener = bind().await;
        let old_port = port(&listener);
        let new_port = port(&bind().await);
        let client = RpcClient::new();
        let moved_coordinator = node(0, old_port, ServerType::CoordinatorServer);
        let moved_server = node(1, old_port, ServerType::TabletServer);
        let reusing_server = node(2, old_port, ServerType::TabletServer);
        let unlisted_server = node(3, old_port, ServerType::TabletServer);
        let bootstrap = node(-1, old_port, ServerType::Unknown);
        let mut connections = Vec::new();
        for cached in [
            &moved_coordinator,
            &moved_server,
            &reusing_server,
            &unlisted_server,
            &bootstrap,
        ] {
            connections.push(connect(&client, cached, &listener).await);
        }

        client.disconnect_superseded_endpoints(&[
            node(0, new_port, ServerType::CoordinatorServer),
            node(1, new_port, ServerType::TabletServer),
            reusing_server.clone(),
        ]);

        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([
                endpoint(&reusing_server),
                endpoint(&unlisted_server),
                endpoint(&bootstrap),
            ])
        );
    }

    /// Waits for `request` to fail with a retriable error because its connection closed, and
    /// returns for how long the connection was idle.
    async fn idle_time_of<T>(request: impl Future<Output = Result<T, Error>>) -> Duration {
        let error = tokio::time::timeout(Duration::from_secs(10), request)
            .await
            .ok()
            .and_then(Result::err)
            .expect("the request did not fail");
        assert!(error.is_retriable());
        match &error {
            Error::RpcError {
                source: RpcError::Poisoned(cause),
                ..
            } => match **cause {
                RpcError::IdleConnectionClosed(idle_time) => idle_time,
                _ => panic!("{error:?}"),
            },
            _ => panic!("{error:?}"),
        }
    }

    #[tokio::test]
    async fn idle_connections_are_closed() {
        let listener = bind().await;
        let max_idle_time = Duration::from_secs(600);
        let client = RpcClient::new();
        let first = node(1, port(&listener), ServerType::TabletServer);
        let second = node(2, port(&listener), ServerType::TabletServer);
        let (first_connection, mut first_stream) = connect(&client, &first, &listener).await;
        let (second_connection, mut second_stream) = connect(&client, &second, &listener).await;
        *second_connection.api_versions.lock() = Some(produce_api_versions());
        let pending = second_connection
            .dispatch_request(TestProduceRequest)
            .await
            .unwrap();

        let first_idle_at = first_connection.last_activity() + max_idle_time;
        let second_idle_at = second_connection.last_activity() + max_idle_time;
        assert!(first_idle_at < second_idle_at);
        let evict = |now| evict_idle_connections(&client.cache, now, max_idle_time);

        assert_eq!(
            evict(first_idle_at - Duration::from_nanos(1)),
            Some(first_idle_at)
        );
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&first), endpoint(&second)])
        );

        assert_eq!(evict(first_idle_at), Some(second_idle_at));
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&second)])
        );
        assert!(first_connection.is_poisoned());
        drop(first_connection);
        assert_closed(&mut first_stream).await;

        assert_eq!(
            evict_idle_connections(&client.cache, second_idle_at, Duration::MAX),
            None
        );
        assert_eq!(
            client.cached_endpoints(),
            HashSet::from([endpoint(&second)])
        );

        assert_eq!(evict(second_idle_at), Some(second_idle_at + max_idle_time));
        assert!(client.cached_endpoints().is_empty());
        read_request_id(&mut second_stream).await;
        assert_eq!(idle_time_of(pending.receive()).await, max_idle_time);
        drop(second_connection);
        assert_closed(&mut second_stream).await;
    }

    #[tokio::test(start_paused = true)]
    async fn closing_idle_connection_abandons_writes() {
        let max_idle_time = Duration::from_secs(600);
        // A frame cannot fit the 8-byte transport, so its write waits for the server to read.
        let (conn, mut server) = duplex_conn(8);
        let conn = Arc::new(conn);
        let created_at = conn.last_activity();
        tokio::time::advance(Duration::from_secs(1)).await;
        let dispatch = || {
            let conn = Arc::clone(&conn);
            let task = tokio::spawn(async move {
                conn.dispatch_request(TestProduceRequest)
                    .await
                    .map_err(RequestFailure::into_error)
            });
            async { task.await.unwrap() }
        };
        let (blocked, queued) = (dispatch(), dispatch());
        while !matches!(&*conn.state.lock(), ConnectionState::RequestMap(map) if map.len() == 2) {
            tokio::task::yield_now().await;
        }

        assert_eq!(
            conn.close_if_idle(created_at + max_idle_time, max_idle_time),
            None
        );
        let write_started_at = created_at + Duration::from_secs(1);
        assert_eq!(
            conn.close_if_idle(write_started_at + max_idle_time, max_idle_time),
            Some(max_idle_time)
        );
        assert_eq!(idle_time_of(blocked).await, max_idle_time);
        assert_eq!(idle_time_of(queued).await, max_idle_time);

        // Only the part of the first frame that fit was sent.
        drop(conn);
        let mut received = Vec::new();
        server.read_to_end(&mut received).await.unwrap();
        assert_eq!(received.len(), 8);
    }

    #[tokio::test]
    async fn idle_connections_are_closed_in_background() {
        let listener = bind().await;
        let max_idle_time = Duration::from_millis(100);
        let client = RpcClient::new().with_max_idle_time(max_idle_time);
        let server = node(1, port(&listener), ServerType::TabletServer);
        for _ in 0..2 {
            let (connection, mut stream) = connect(&client, &server, &listener).await;
            *connection.api_versions.lock() = Some(produce_api_versions());
            let (idle_time, _) = tokio::join!(
                idle_time_of(connection.request(TestProduceRequest)),
                read_request_id(&mut stream)
            );
            assert!(idle_time >= max_idle_time);
            drop(connection);
            assert_closed(&mut stream).await;
            assert!(client.cached_endpoints().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_eviction_stops_with_client() {
        let client = RpcClient::new().with_max_idle_time(Duration::from_secs(600));
        client.start_idle_eviction();
        let task = client.idle_eviction_task.get().unwrap().abort_handle();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!task.is_finished());

        let cache = Arc::downgrade(&client.cache);
        drop(client);
        assert!(cache.upgrade().is_none());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(task.is_finished());
    }

    #[test]
    fn idle_eviction_can_be_disabled() {
        for client in [
            RpcClient::new(),
            RpcClient::new().with_max_idle_time(Duration::ZERO),
        ] {
            client.start_idle_eviction();
            assert!(client.idle_eviction_task.get().is_none());
        }
    }

    mod tls {
        use super::*;
        use crate::proto::AuthenticateRequest as ProtoAuthenticateRequest;
        use fluss_test_cluster::certs::TestCertificates;
        use prost::Message;
        use std::path::{Path, PathBuf};
        use tokio::io::AsyncBufReadExt;
        use tokio_rustls::TlsAcceptor;
        use tokio_rustls::rustls::crypto::ring;
        use tokio_rustls::rustls::pki_types::pem::PemObject;
        use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
        use tokio_rustls::rustls::server::WebPkiClientVerifier;
        use tokio_rustls::rustls::{
            RootCertStore, ServerConfig, SupportedProtocolVersion, version,
        };

        const TLS12: &[&SupportedProtocolVersion] = &[&version::TLS12];
        const TLS13: &[&SupportedProtocolVersion] = &[&version::TLS13];
        const ALL_VERSIONS: &[&SupportedProtocolVersion] = &[&version::TLS12, &version::TLS13];

        struct Server {
            certificate: PathBuf,
            key: PathBuf,
            /// Requires a client certificate signed by this CA.
            client_ca: Option<PathBuf>,
            versions: &'static [&'static SupportedProtocolVersion],
        }

        impl Server {
            fn new(certificates: &TestCertificates) -> Self {
                Self {
                    certificate: certificates.server_certificate(),
                    key: certificates.server_key(),
                    client_ca: None,
                    versions: ALL_VERSIONS,
                }
            }

            fn acceptor(&self) -> TlsAcceptor {
                let provider = Arc::new(ring::default_provider());
                let builder = ServerConfig::builder_with_provider(provider.clone())
                    .with_protocol_versions(self.versions)
                    .unwrap();
                let builder = match &self.client_ca {
                    Some(ca) => {
                        let mut roots = RootCertStore::empty();
                        roots.add_parsable_certificates(read_certificates(ca));
                        builder.with_client_cert_verifier(
                            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                                .build()
                                .unwrap(),
                        )
                    }
                    None => builder.with_no_client_auth(),
                };
                let key = PrivateKeyDer::from_pem_file(&self.key).unwrap();
                let config = builder
                    .with_single_cert(read_certificates(&self.certificate), key)
                    .unwrap();
                TlsAcceptor::from(Arc::new(config))
            }
        }

        fn read_certificates(file: &Path) -> Vec<CertificateDer<'static>> {
            CertificateDer::pem_file_iter(file)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        }

        fn path(file: impl AsRef<Path>) -> Option<String> {
            Some(file.as_ref().to_string_lossy().into_owned())
        }

        fn tls_config(certificates: &TestCertificates) -> Config {
            Config {
                security_ssl_enabled: true,
                security_ssl_ca_path: path(certificates.ca()),
                ..Config::default()
            }
        }

        fn mtls_config(certificates: &TestCertificates) -> Config {
            Config {
                security_protocol: "mTLS".to_string(),
                security_ssl_certificate_path: path(certificates.client_certificate()),
                security_ssl_key_path: path(certificates.client_key()),
                ..tls_config(certificates)
            }
        }

        fn client(config: &Config) -> RpcClient {
            let client = RpcClient::new()
                .with_timeout(Duration::from_secs(10))
                .with_tls(crate::rpc::tls_client_config(config).unwrap().0);
            if config.is_mtls_enabled() {
                client.with_mutual_tls()
            } else if config.is_sasl_enabled() {
                client.with_sasl(
                    config.security_sasl_username.clone(),
                    config.security_sasl_password.clone(),
                )
            } else {
                client
            }
        }

        fn tls_node(host: &str, listener: &TcpListener) -> ServerNode {
            ServerNode::new(
                1,
                host.to_string(),
                u32::from(port(listener)),
                ServerType::TabletServer,
            )
        }

        /// Accepts one TLS connection and answers the API version check. If the client
        /// authenticates, also answers the authenticate request and returns it. Returns `None`
        /// if the handshake or a read fails.
        async fn serve(
            listener: &TcpListener,
            acceptor: TlsAcceptor,
            authenticates: bool,
        ) -> Option<(
            ProtoAuthenticateRequest,
            Option<Vec<CertificateDer<'static>>>,
        )> {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.ok()?;
            let peer_certificates = stream.get_ref().1.peer_certificates().map(<[_]>::to_vec);
            answer_api_versions(&mut stream, &ServerType::TabletServer, || {}).await;
            if !authenticates {
                return Some((ProtoAuthenticateRequest::default(), peer_certificates));
            }
            let (api_key, request_id, body) = read_request(&mut stream).await;
            assert_eq!(api_key, ApiKey::Authenticate);
            let request = ProtoAuthenticateRequest::decode(body.as_slice()).unwrap();
            write_response(
                &mut stream,
                request_id,
                crate::proto::AuthenticateResponse { challenge: None },
            )
            .await;
            Some((request, peer_certificates))
        }

        /// Connects `config` to a server on a local port, which `server_side` runs, and returns
        /// what both sides observed.
        async fn connect_tls<T>(
            config: &Config,
            host: &str,
            server_side: impl AsyncFnOnce(&TcpListener) -> T,
        ) -> (Result<ServerConnection, Error>, T) {
            let listener = bind().await;
            let client = client(config);
            let node = tls_node(host, &listener);
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(client.get_connection(&node), server_side(&listener))
            })
            .await
            .expect("the connection attempt did not finish")
        }

        fn assert_authentication_failure(result: Result<ServerConnection, Error>, reason: &str) {
            let error = result.expect_err("the connection must fail");
            assert_eq!(
                error.api_error(),
                Some(FlussError::AuthenticateException),
                "{error}"
            );
            assert!(!error.is_retriable(), "{error}");
            assert!(error.to_string().contains(reason), "{error}");
        }

        #[tokio::test]
        async fn tls_connects_and_checks_the_host_name() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let acceptor = Server::new(&certificates).acceptor();
            for versions in ["TLSv1.2", "TLSv1.3"] {
                let config = Config {
                    security_ssl_enabled_protocols: versions.to_string(),
                    ..tls_config(&certificates)
                };
                let (result, served) = connect_tls(&config, "localhost", async |listener| {
                    serve(listener, acceptor.clone(), false).await
                })
                .await;
                result.unwrap();
                assert!(served.is_some());
            }

            // The server certificate is valid for `localhost` only.
            let (result, _) = connect_tls(&tls_config(&certificates), "127.0.0.1", async |l| {
                serve(l, acceptor.clone(), false).await
            })
            .await;
            assert_authentication_failure(result, "not valid for name");

            let without_host_name_check = Config {
                security_ssl_endpoint_identification_algorithm: String::new(),
                ..tls_config(&certificates)
            };
            let (result, _) = connect_tls(&without_host_name_check, "127.0.0.1", async |l| {
                serve(l, acceptor.clone(), false).await
            })
            .await;
            result.unwrap();
        }

        #[tokio::test]
        async fn rejected_server_certificates_are_not_retriable() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let expired = Server {
                certificate: certificates.expired_certificate(),
                key: certificates.expired_key(),
                ..Server::new(&certificates)
            };
            let wrong_ca = Config {
                security_ssl_ca_path: path(certificates.other_ca()),
                ..tls_config(&certificates)
            };
            let without_host_name_check = Config {
                security_ssl_endpoint_identification_algorithm: String::new(),
                ..tls_config(&certificates)
            };
            for (server, config, reason) in [
                (
                    Server::new(&certificates),
                    &wrong_ca,
                    "invalid peer certificate: UnknownIssuer",
                ),
                (expired, &tls_config(&certificates), "certificate expired"),
                (
                    Server {
                        certificate: certificates.expired_certificate(),
                        key: certificates.expired_key(),
                        ..Server::new(&certificates)
                    },
                    &without_host_name_check,
                    "certificate expired",
                ),
            ] {
                let acceptor = server.acceptor();
                let (result, served) = connect_tls(config, "localhost", async |l| {
                    serve(l, acceptor, false).await
                })
                .await;
                assert!(served.is_none());
                assert_authentication_failure(result, reason);
            }
        }

        #[tokio::test]
        async fn tls_version_mismatch_is_not_retriable() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            for (client_versions, server_versions) in [("TLSv1.2", TLS13), ("TLSv1.3", TLS12)] {
                let config = Config {
                    security_ssl_enabled_protocols: client_versions.to_string(),
                    ..tls_config(&certificates)
                };
                let acceptor = Server {
                    versions: server_versions,
                    ..Server::new(&certificates)
                }
                .acceptor();
                let (result, served) = connect_tls(&config, "localhost", async |l| {
                    serve(l, acceptor, false).await
                })
                .await;
                assert!(served.is_none());
                assert_authentication_failure(result, "TLS connection to localhost:");
            }
        }

        #[tokio::test]
        async fn missing_client_certificate_is_not_retriable() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            // In TLS 1.3 the client finishes its handshake before the server checks the client
            // certificate, so the rejection arrives on the first read.
            for versions in [TLS12, TLS13] {
                let acceptor = Server {
                    client_ca: Some(certificates.ca()),
                    versions,
                    ..Server::new(&certificates)
                }
                .acceptor();
                let (result, served) =
                    connect_tls(&tls_config(&certificates), "localhost", async |l| {
                        serve(l, acceptor, false).await
                    })
                    .await;
                assert!(served.is_none());
                assert_authentication_failure(result, "received fatal alert: CertificateRequired");
            }
        }

        #[tokio::test]
        async fn authenticates_over_tls() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let acceptor = Server {
                client_ca: Some(certificates.ca()),
                ..Server::new(&certificates)
            }
            .acceptor();
            let client_certificate = read_certificates(&certificates.client_certificate());

            for versions in ["TLSv1.2", "TLSv1.3"] {
                let config = Config {
                    security_ssl_enabled_protocols: versions.to_string(),
                    ..mtls_config(&certificates)
                };
                let (result, served) = connect_tls(&config, "localhost", async |l| {
                    serve(l, acceptor.clone(), true).await
                })
                .await;
                result.unwrap();
                let (request, peer_certificates) = served.unwrap();
                assert_eq!(request.protocol, "mTLS");
                assert!(request.token.is_empty());
                assert_eq!(peer_certificates, Some(client_certificate.clone()));
            }

            let sasl = Config {
                security_protocol: "sasl".to_string(),
                security_sasl_username: "alice".to_string(),
                security_sasl_password: "alice-secret".to_string(),
                ..mtls_config(&certificates)
            };
            let (result, served) = connect_tls(&sasl, "localhost", async |l| {
                serve(l, acceptor.clone(), true).await
            })
            .await;
            result.unwrap();
            let (request, _) = served.unwrap();
            assert_eq!(request.protocol, "PLAIN");
            assert_eq!(request.token, b"\0alice\0alice-secret");
        }

        #[tokio::test]
        async fn plaintext_server_is_not_retriable() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            // A plaintext Fluss server answers with a frame that is not a TLS record.
            let listener = bind().await;
            let node = tls_node("localhost", &listener);
            let client = client(&tls_config(&certificates));
            let (result, ()) = tokio::join!(client.get_connection(&node), async {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut hello = [0u8; 5];
                stream.read_exact(&mut hello).await.unwrap();
                stream.write_i32(5).await.unwrap();
                stream.write_all(&[1, 0, 0, 0, 0]).await.unwrap();
            });
            assert_authentication_failure(result, "security.ssl.enabled.listeners");
            let requested_check = client.tls_handshake_failed.notified().now_or_never();
            assert!(requested_check.is_none());
        }

        #[tokio::test]
        async fn invalid_tls_server_name_is_not_retriable() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let listener = bind().await;
            let error = client(&tls_config(&certificates))
                .get_connection(&tls_node("not a host name", &listener))
                .await
                .expect_err("the connection must fail");
            assert!(!error.is_retriable(), "{error}");
            assert!(
                error.to_string().contains("Invalid TLS server name"),
                "{error}"
            );
        }

        #[tokio::test]
        async fn connection_closed_during_handshake_is_retriable() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let (result, ()) = connect_tls(&tls_config(&certificates), "localhost", async |l| {
                drop(l.accept().await.unwrap());
            })
            .await;
            let error = result.expect_err("the connection must fail");
            assert!(error.is_retriable(), "{error}");
        }

        /// A client whose reload task checks the files of `config` every `interval`.
        fn reloading_client(config: &Config, interval: Duration) -> RpcClient {
            let (tls, files) = crate::rpc::tls_client_config(config).unwrap();
            RpcClient::new()
                .with_timeout(Duration::from_secs(10))
                .with_tls(tls)
                .with_tls_reload(config.clone(), files, interval)
        }

        fn serve_connections(listener: TcpListener, acceptor: TlsAcceptor) -> JoinHandle<()> {
            tokio::spawn(async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let Ok(stream) = acceptor.accept(stream).await else {
                            return;
                        };
                        let mut stream = BufStream::new(stream);
                        answer_api_versions(&mut stream, &ServerType::TabletServer, || {}).await;
                        while stream.fill_buf().await.is_ok_and(|b| !b.is_empty()) {
                            let (_, request_id, _) = read_request(&mut stream).await;
                            let response = crate::proto::AuthenticateResponse { challenge: None };
                            write_response(&mut stream, request_id, response).await;
                        }
                    });
                }
            })
        }

        async fn connect_until(
            client: &RpcClient,
            node: &ServerNode,
            succeeds: bool,
        ) -> Result<ServerConnection, Error> {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    client.disconnect_endpoint(node);
                    let result = client.get_connection(node).await;
                    if result.is_ok() == succeeds {
                        return result;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the reload task did not pick up the changed file")
        }

        #[tokio::test]
        async fn new_connections_use_the_changed_ca_file() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let ca = dir.path().join("reloaded-ca.pem");
            std::fs::copy(certificates.ca(), &ca).unwrap();
            let config = Config {
                security_ssl_ca_path: path(&ca),
                ..tls_config(&certificates)
            };
            let listener = bind().await;
            let node = tls_node("localhost", &listener);
            let server = serve_connections(listener, Server::new(&certificates).acceptor());
            let client = reloading_client(&config, Duration::from_millis(20));
            let open = client.get_connection(&node).await.unwrap();

            std::fs::copy(certificates.other_ca(), &ca).unwrap();
            let error = connect_until(&client, &node, false).await.unwrap_err();
            assert!(error.to_string().contains("UnknownIssuer"), "{error}");
            open.request(AuthenticateRequest::new_mtls()).await.unwrap();

            std::fs::copy(certificates.ca(), &ca).unwrap();
            connect_until(&client, &node, true).await.unwrap();
            server.abort();
        }

        #[tokio::test]
        async fn new_connections_use_the_renewed_client_certificate() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let certificate = dir.path().join("renewed.crt");
            let key = dir.path().join("renewed.key");
            for versions in [TLS12, TLS13] {
                std::fs::copy(certificates.expired_certificate(), &certificate).unwrap();
                std::fs::copy(certificates.expired_key(), &key).unwrap();
                let config = Config {
                    security_ssl_certificate_path: path(&certificate),
                    security_ssl_key_path: path(&key),
                    ..mtls_config(&certificates)
                };
                let acceptor = Server {
                    client_ca: Some(certificates.ca()),
                    versions,
                    ..Server::new(&certificates)
                }
                .acceptor();
                let listener = bind().await;
                let node = tls_node("localhost", &listener);
                let server = serve_connections(listener, acceptor);
                let client = reloading_client(&config, Duration::from_secs(600));

                // The renewed files are in place, but the client still uses the expired
                // certificate. Only the rejected handshake can cause a check within the interval.
                std::fs::copy(certificates.client_certificate(), &certificate).unwrap();
                std::fs::copy(certificates.client_key(), &key).unwrap();
                assert_authentication_failure(
                    client.get_connection(&node).await,
                    "received fatal alert: CertificateExpired",
                );
                connect_until(&client, &node, true).await.unwrap();
                server.abort();
            }
        }

        #[tokio::test]
        async fn failed_handshake_checks_the_files_before_the_interval() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let ca = dir.path().join("reloaded-ca.pem");
            std::fs::copy(certificates.other_ca(), &ca).unwrap();
            let config = Config {
                security_ssl_ca_path: path(&ca),
                ..tls_config(&certificates)
            };
            let listener = bind().await;
            let node = tls_node("localhost", &listener);
            let server = serve_connections(listener, Server::new(&certificates).acceptor());
            let client = reloading_client(&config, Duration::from_secs(600));

            // The new CA file is in place, but the client still uses the one it started with.
            std::fs::copy(certificates.ca(), &ca).unwrap();
            assert_authentication_failure(client.get_connection(&node).await, "UnknownIssuer");
            connect_until(&client, &node, true).await.unwrap();
            server.abort();
        }

        #[tokio::test(start_paused = true)]
        async fn failed_handshakes_check_the_files_at_most_once_per_minimum_interval() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let ca = dir.path().join("reloaded-ca.pem");
            let config = Config {
                security_ssl_ca_path: path(&ca),
                ..tls_config(&certificates)
            };
            // Zero disables only the periodic check.
            for interval in [Duration::from_secs(600), Duration::ZERO] {
                std::fs::copy(certificates.ca(), &ca).unwrap();
                let client = reloading_client(&config, interval);
                assert!(client.tls_reload_task.is_some());
                let tls = client.tls.as_ref().unwrap();
                let start = Instant::now();
                let reloaded_after = async |new_ca: PathBuf| {
                    let before = tls.load_full();
                    std::fs::copy(new_ca, &ca).unwrap();
                    client.tls_handshake_failed.notify_one();
                    while Arc::ptr_eq(&before, &tls.load_full()) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    start.elapsed()
                };

                let first = reloaded_after(certificates.other_ca()).await;
                assert!(first < Duration::from_secs(1), "{first:?}");
                // The second failure waits for the minimum interval, but is not lost.
                let second = reloaded_after(certificates.ca()).await;
                assert!(second >= TLS_RELOAD_MIN_INTERVAL, "{second:?}");
                assert!(
                    second < TLS_RELOAD_MIN_INTERVAL + Duration::from_secs(1),
                    "{second:?}"
                );
            }
        }

        #[tokio::test]
        async fn failed_reload_keeps_the_current_certificates() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let ca = dir.path().join("reloaded-ca.pem");
            std::fs::copy(certificates.ca(), &ca).unwrap();
            let config = Arc::new(Config {
                security_ssl_ca_path: path(&ca),
                ..tls_config(&certificates)
            });
            let (initial, files) = crate::rpc::tls_client_config(&config).unwrap();
            let tls = ArcSwap::new(Arc::clone(&initial));
            let mut files = Arc::new(files);
            let mut last_error = None;

            std::fs::write(&ca, "not a certificate").unwrap();
            // The second check fails the same way, which the task logs at debug level only.
            for _ in 0..2 {
                reload_tls_once(&tls, &config, "", &mut files, &mut last_error).await;
                assert!(Arc::ptr_eq(&initial, &tls.load_full()));
                let error = last_error.as_deref().expect("an invalid CA file must fail");
                assert!(error.contains("holds no certificate"), "{error}");
            }

            std::fs::copy(certificates.other_ca(), &ca).unwrap();
            reload_tls_once(&tls, &config, "", &mut files, &mut last_error).await;
            let reloaded = tls.load_full();
            assert!(!Arc::ptr_eq(&initial, &reloaded));
            assert_eq!(last_error, None);

            // Unchanged files publish nothing.
            reload_tls_once(&tls, &config, "", &mut files, &mut last_error).await;
            assert!(Arc::ptr_eq(&reloaded, &tls.load_full()));
        }

        #[tokio::test]
        async fn reload_task_stops_with_client() {
            let dir = tempfile::tempdir().unwrap();
            let certificates = TestCertificates::generate(dir.path());
            let config = tls_config(&certificates);
            let client = reloading_client(&config, Duration::from_secs(600));
            let task = client.tls_reload_task.as_ref().unwrap().abort_handle();
            assert!(!task.is_finished());
            drop(client);
            tokio::time::timeout(Duration::from_secs(10), async {
                while !task.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("dropping the client must stop the reload task");
        }
    }
}
