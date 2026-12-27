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

use crate::client::metadata::Metadata;
use crate::config::{Config, DEFAULT_FILESYSTEM_SECURITY_TOKEN_RENEWAL_BACKOFF_MS};
use crate::error::{Error, FlussError, Result};
use crate::rpc::message::GetSecurityTokenRequest;
use crate::rpc::{RpcClient, RpcError};
use log::{debug, info, warn};
use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{oneshot, watch};

/// Default renewal time ratio - refresh at 80% of token lifetime
const DEFAULT_TOKEN_RENEWAL_RATIO: f64 = 0.8;
// Leave time for a retry within the initial wait even if the first RPC times out.
const INITIAL_TOKEN_RETRY_BACKOFF: Duration = Duration::from_secs(5);
const TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CREDENTIALS_WAIT_TIMEOUT: Duration = Duration::from_secs(60);
/// Minimum delay between refreshes
const MIN_RENEWAL_DELAY: Duration = Duration::from_secs(1);
/// Maximum delay between refreshes (7 days) - prevents overflow and ensures periodic refresh
const MAX_RENEWAL_DELAY: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// Default refresh interval for tokens without expiration (never expires)
const DEFAULT_NON_EXPIRING_REFRESH_INTERVAL: Duration = Duration::from_secs(7 * 24 * 60 * 60); // 7 day

/// Type alias for credentials properties receiver
/// - `None` = not yet fetched, should wait
/// - `Some(HashMap)` = fetched (may be empty if no auth needed)
pub type CredentialsReceiver = watch::Receiver<Option<HashMap<String, String>>>;

#[derive(Clone)]
pub(crate) struct RemoteStorageCredentials {
    pub(super) properties: CredentialsReceiver,
    pub(super) last_error: watch::Receiver<Option<Arc<Error>>>,
}

impl RemoteStorageCredentials {
    pub(crate) async fn get(&mut self) -> Result<HashMap<String, String>> {
        let result = tokio::time::timeout(CREDENTIALS_WAIT_TIMEOUT, async {
            tokio::select! {
                biased;
                result = self.properties.wait_for(Option::is_some) => {
                    result.map(|props| Ok(props.as_ref().unwrap().clone()))
                }
                result = self.last_error.wait_for(|error| {
                    error.as_ref().is_some_and(|e| !e.is_retriable())
                }) => {
                    result.map(|error| {
                        let error = error.as_ref().unwrap();
                        Err(match error.as_ref() {
                            Error::FlussAPIError { api_error } => Error::FlussAPIError {
                                api_error: api_error.clone(),
                            },
                            _ => Error::UnexpectedError {
                                message: "Failed to obtain remote storage credentials".into(),
                                source: Some(Box::new(Arc::clone(error))),
                            },
                        })
                    })
                }
            }
        })
        .await
        .map_err(|_| Error::IoUnexpectedError {
            message: format!("Timed out after {CREDENTIALS_WAIT_TIMEOUT:?} waiting for remote storage credentials"),
            source: match self.last_error.borrow().clone() {
                Some(error) => io::Error::new(io::ErrorKind::TimedOut, error),
                None => io::Error::from(io::ErrorKind::TimedOut),
            },
        })?;
        result.map_err(|_| Error::UnexpectedError {
            message: "Remote storage credential manager stopped".into(),
            source: None,
        })?
    }
}

#[derive(Debug, Deserialize)]
struct Credentials {
    access_key_id: String,
    access_key_secret: String,
    security_token: Option<String>,
}

/// Returns (opendal_key, needs_inversion)
/// needs_inversion is true for path_style_access -> enable_virtual_host_style conversion
fn convert_hadoop_key_to_opendal(hadoop_key: &str) -> Option<(String, bool)> {
    match hadoop_key {
        // S3 specific configurations
        "fs.s3a.endpoint" => Some(("endpoint".to_string(), false)),
        "fs.s3a.region" => Some(("region".to_string(), false)),
        "fs.s3a.path.style.access" => Some(("enable_virtual_host_style".to_string(), true)),
        "fs.s3a.connection.ssl.enabled" => None,
        // OSS specific configurations
        "fs.oss.endpoint" => Some(("endpoint".to_string(), false)),
        "fs.oss.region" => Some(("region".to_string(), false)),
        _ => None,
    }
}

/// Build remote filesystem props from credentials and additional info
fn build_remote_fs_props(
    credentials: &Credentials,
    addition_infos: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut props = HashMap::new();

    props.insert(
        "access_key_id".to_string(),
        credentials.access_key_id.clone(),
    );

    // S3 specific configurations
    props.insert(
        "secret_access_key".to_string(),
        credentials.access_key_secret.clone(),
    );

    // OSS specific configurations, todo: consider refactor it
    // to handle different conversion for different scheme in different method
    props.insert(
        "access_key_secret".to_string(),
        credentials.access_key_secret.clone(),
    );

    if let Some(token) = &credentials.security_token {
        // OpenDAL calls it `security_token` for OSS and `session_token` for S3.
        props.insert("security_token".to_string(), token.clone());
        props.insert("session_token".to_string(), token.clone());
    }

    for (key, value) in addition_infos {
        if let Some((opendal_key, transform)) = convert_hadoop_key_to_opendal(key) {
            let final_value = if transform {
                // Invert boolean value (path_style_access -> enable_virtual_host_style)
                if value == "true" {
                    "false".to_string()
                } else {
                    "true".to_string()
                }
            } else {
                value.clone()
            };
            props.insert(opendal_key, final_value);
        }
    }

    props
}

/// Manager for security tokens that refreshes tokens in a background task.
///
/// This follows the pattern from Java's `DefaultSecurityTokenManager`, where
/// a background thread periodically refreshes tokens based on their expiration time.
///
/// Uses `tokio::sync::watch` channel to broadcast token updates to consumers.
/// Consumers can subscribe by calling `subscribe()` to get a receiver.
///
/// The channel value is `Option<HashMap>`:
/// - `None` = not yet fetched, consumers should wait
/// - `Some(HashMap)` = fetched (may be empty if no auth needed)
///
/// # Example
/// ```ignore
/// let manager = SecurityTokenManager::new(rpc_client, metadata);
/// let credentials_rx = manager.subscribe();
/// manager.start();
///
/// // Consumer can get latest credentials via:
/// let props = credentials_rx.borrow().clone();
/// ```
pub struct SecurityTokenManager {
    rpc_client: Arc<RpcClient>,
    metadata: Arc<Metadata>,
    token_renewal_ratio: f64,
    renewal_retry_backoff: Duration,
    credentials: RemoteStorageCredentials,
    /// Taken on connection close so a queued download cannot restart refresh.
    refresh: Mutex<Option<RefreshState>>,
}

struct RefreshState {
    credentials_tx: watch::Sender<Option<HashMap<String, String>>>,
    error_tx: watch::Sender<Option<Arc<Error>>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl SecurityTokenManager {
    pub fn new(rpc_client: Arc<RpcClient>, metadata: Arc<Metadata>) -> Self {
        let (credentials_tx, properties) = watch::channel(None);
        let (error_tx, last_error) = watch::channel(None);
        Self {
            rpc_client,
            metadata,
            token_renewal_ratio: DEFAULT_TOKEN_RENEWAL_RATIO,
            renewal_retry_backoff: Duration::from_millis(
                DEFAULT_FILESYSTEM_SECURITY_TOKEN_RENEWAL_BACKOFF_MS,
            ),
            credentials: RemoteStorageCredentials {
                properties,
                last_error,
            },
            refresh: Mutex::new(Some(RefreshState {
                credentials_tx,
                error_tx,
                shutdown_tx: None,
            })),
        }
    }

    /// Subscribe to credential updates.
    /// Returns a receiver that always contains the latest credentials.
    /// Consumers can call `receiver.borrow()` to get the current value.
    pub fn subscribe(&self) -> CredentialsReceiver {
        self.credentials.properties.clone()
    }

    pub(super) fn with_config(mut self, config: &Config) -> Self {
        self.renewal_retry_backoff =
            Duration::from_millis(config.filesystem_security_token_renewal_backoff_ms);
        self
    }

    pub(crate) fn subscribe_for_download(&self) -> RemoteStorageCredentials {
        self.credentials.clone()
    }

    pub(super) fn credentials_for_download(&self) -> RemoteStorageCredentials {
        self.start();
        self.subscribe_for_download()
    }

    #[cfg(test)]
    pub(super) fn set_credentials_for_test(&self, result: Result<HashMap<String, String>>) {
        let refresh = self.refresh.lock();
        let state = refresh.as_ref().unwrap();
        match result {
            Ok(properties) => {
                state.credentials_tx.send_replace(Some(properties));
            }
            Err(error) => {
                state.error_tx.send_replace(Some(Arc::new(error)));
            }
        }
    }

    #[cfg(test)]
    pub(super) fn is_started(&self) -> bool {
        self.refresh
            .lock()
            .as_ref()
            .is_some_and(|state| state.shutdown_tx.is_some())
    }

    /// Start the background token refresh task if it has not already started.
    pub fn start(&self) {
        let mut refresh = self.refresh.lock();
        let Some(state) = refresh.as_mut() else {
            return;
        };
        if state.shutdown_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
            return;
        }

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        tokio::spawn(Self::token_refresh_loop(
            Arc::clone(&self.rpc_client),
            Arc::clone(&self.metadata),
            self.token_renewal_ratio,
            self.renewal_retry_backoff,
            state.credentials_tx.clone(),
            state.error_tx.clone(),
            shutdown_rx,
        ));
        state.shutdown_tx = Some(shutdown_tx);
        drop(refresh);
        info!("SecurityTokenManager started");
    }

    /// Stop the background task until the next call to `start`.
    pub fn stop(&self) {
        if let Some(state) = self.refresh.lock().as_mut() {
            state.shutdown_tx.take();
        }
    }

    /// Dropping the shutdown sender stops the task. Dropping the watch senders
    /// also wakes downloads still waiting for their first token.
    pub(super) fn close(&self) {
        self.refresh.lock().take();
    }

    /// Background task that periodically refreshes tokens.
    async fn token_refresh_loop(
        rpc_client: Arc<RpcClient>,
        metadata: Arc<Metadata>,
        token_renewal_ratio: f64,
        renewal_retry_backoff: Duration,
        credentials_tx: watch::Sender<Option<HashMap<String, String>>>,
        last_error: watch::Sender<Option<Arc<Error>>>,
        mut shutdown_rx: oneshot::Receiver<()>,
    ) {
        info!("Starting token refresh loop");

        loop {
            let result = tokio::select! {
                biased;
                _ = &mut shutdown_rx => break,
                result = tokio::time::timeout(TOKEN_REQUEST_TIMEOUT, Self::fetch_token(&rpc_client, &metadata)) => {
                    result.unwrap_or_else(|_| Err(Error::FlussAPIError {
                        api_error: FlussError::RequestTimeOut.to_api_error(Some(format!(
                            "Remote storage token request timed out after {TOKEN_REQUEST_TIMEOUT:?}"
                        ))),
                    }))
                }
            };

            let next_delay = match result {
                Ok((props, expiration_time)) => {
                    // Send credentials via watch channel (Some indicates fetched)
                    if let Err(e) = credentials_tx.send(Some(props)) {
                        debug!("No active subscribers for credentials update: {e:?}");
                    }
                    last_error.send_replace(None);

                    // Calculate next renewal delay based on expiration time
                    if let Some(exp_time) = expiration_time {
                        Self::calculate_renewal_delay(exp_time, token_renewal_ratio)
                    } else {
                        // No expiration time - token never expires, use long refresh interval
                        info!(
                            "Token has no expiration time (never expires), next refresh in {DEFAULT_NON_EXPIRING_REFRESH_INTERVAL:?}"
                        );
                        DEFAULT_NON_EXPIRING_REFRESH_INTERVAL
                    }
                }
                Err(e) => {
                    let waiting_for_first_token = credentials_tx.borrow().is_none();
                    let backoff = if waiting_for_first_token {
                        renewal_retry_backoff.min(INITIAL_TOKEN_RETRY_BACKOFF)
                    } else {
                        renewal_retry_backoff
                    };
                    warn!("Failed to obtain security token: {e:?}, will retry in {backoff:?}");
                    if waiting_for_first_token {
                        last_error.send_replace(Some(Arc::new(e)));
                    }
                    backoff
                }
            };

            debug!("Next token refresh in {next_delay:?}");

            // Wait for either the delay to elapse or shutdown signal
            tokio::select! {
                _ = tokio::time::sleep(next_delay) => {
                    // Continue to next iteration to refresh
                }
                _ = &mut shutdown_rx => {
                     info!("Token refresh loop received shutdown signal");
                    break;
                }
            }
        }
    }

    /// Fetch token from server.
    /// Returns the props and expiration time if available.
    async fn fetch_token(
        rpc_client: &Arc<RpcClient>,
        metadata: &Arc<Metadata>,
    ) -> Result<(HashMap<String, String>, Option<i64>)> {
        let cluster = metadata.get_cluster();
        let server_node = cluster.get_one_available_server().ok_or_else(|| {
            RpcError::ConnectionError("No tablet server available for token refresh".into())
        })?;

        let conn = rpc_client.get_connection(server_node).await?;
        let request = GetSecurityTokenRequest::new();
        let response = conn.request(request).await?;

        // The token may be empty if remote filesystem doesn't require authentication
        if response.token.is_empty() {
            info!("Empty token received, remote filesystem may not require authentication");
            return Ok((HashMap::new(), response.expiration_time));
        }

        let credentials: Credentials =
            serde_json::from_slice(&response.token).map_err(|e| Error::JsonSerdeError {
                message: format!("Error when parsing token from server: {e}"),
            })?;

        let mut addition_infos = HashMap::new();
        for kv in &response.addition_info {
            addition_infos.insert(kv.key.clone(), kv.value.clone());
        }

        let props = build_remote_fs_props(&credentials, &addition_infos);
        debug!("Security token fetched successfully");

        Ok((props, response.expiration_time))
    }

    /// Calculate the delay before next token renewal.
    /// Uses the renewal ratio to refresh before actual expiration.
    /// Caps the delay to MAX_RENEWAL_DELAY to prevent overflow and ensure periodic refresh.
    fn calculate_renewal_delay(expiration_time: i64, renewal_ratio: f64) -> Duration {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let time_until_expiry = expiration_time - now;
        if time_until_expiry <= 0 {
            // Token already expired, refresh immediately
            return MIN_RENEWAL_DELAY;
        }

        // Cap time_until_expiry to prevent overflow when casting to f64 and back
        let max_delay_ms = MAX_RENEWAL_DELAY.as_millis() as i64;
        let capped_time = time_until_expiry.min(max_delay_ms);

        let delay_ms = (capped_time as f64 * renewal_ratio) as u64;
        let delay = Duration::from_millis(delay_ms);

        debug!(
            "Calculated renewal delay: {delay:?} (expiration: {expiration_time}, now: {now}, ratio: {renewal_ratio})"
        );

        delay.clamp(MIN_RENEWAL_DELAY, MAX_RENEWAL_DELAY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::FlussConnection;

    #[tokio::test(start_paused = true)]
    async fn closing_connection_wakes_waiting_downloads_and_prevents_restart() {
        let metadata = Arc::new(Metadata::new_for_test(Arc::default()));
        let conn = FlussConnection::new_for_test(metadata);
        let manager = conn.security_token_manager();
        let mut credentials = manager.credentials_for_download();
        let mut waiting = std::pin::pin!(credentials.get());
        assert!(futures::poll!(&mut waiting).is_pending());

        conn.close(Duration::from_secs(1)).await.unwrap();
        let error = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("closing the connection should release pending downloads")
            .unwrap_err();
        assert!(error.to_string().contains("credential manager stopped"));
        let mut later = manager.credentials_for_download();
        assert!(!manager.is_started());
        assert!(matches!(
            later.get().await,
            Err(Error::UnexpectedError { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn credential_wait_reports_the_latest_error_on_timeout() {
        let (properties_tx, properties) = watch::channel(None);
        let (error_tx, last_error) = watch::channel(Some(Arc::new(Error::FlussAPIError {
            api_error: FlussError::SecurityTokenException.to_api_error(None),
        })));
        let mut credentials = RemoteStorageCredentials {
            properties,
            last_error,
        };
        assert_eq!(
            credentials.get().await.unwrap_err().api_error(),
            Some(FlussError::SecurityTokenException)
        );

        error_tx.send_replace(Some(Arc::new(Error::FlussAPIError {
            api_error: FlussError::NetworkException.to_api_error(None),
        })));
        let start = tokio::time::Instant::now();
        let Error::IoUnexpectedError { source, .. } = credentials.get().await.unwrap_err() else {
            panic!("expected the wait to time out after a retriable error");
        };
        assert_eq!(start.elapsed(), CREDENTIALS_WAIT_TIMEOUT);
        assert_eq!(source.kind(), io::ErrorKind::TimedOut);
        let cause = source
            .get_ref()
            .unwrap()
            .downcast_ref::<Arc<Error>>()
            .unwrap();
        assert_eq!(cause.api_error(), Some(FlussError::NetworkException));

        properties_tx.send(Some(HashMap::new())).unwrap();
        assert!(credentials.get().await.unwrap().is_empty());
    }

    #[test]
    fn convert_hadoop_key_to_opendal_maps_known_keys() {
        // S3 keys
        let (key, invert) = convert_hadoop_key_to_opendal("fs.s3a.endpoint").expect("key");
        assert_eq!(key, "endpoint");
        assert!(!invert);

        let (key, invert) = convert_hadoop_key_to_opendal("fs.s3a.path.style.access").expect("key");
        assert_eq!(key, "enable_virtual_host_style");
        assert!(invert);

        assert!(convert_hadoop_key_to_opendal("fs.s3a.connection.ssl.enabled").is_none());

        // OSS keys
        let (key, invert) = convert_hadoop_key_to_opendal("fs.oss.endpoint").expect("key");
        assert_eq!(key, "endpoint");
        assert!(!invert);

        let (key, invert) = convert_hadoop_key_to_opendal("fs.oss.region").expect("key");
        assert_eq!(key, "region");
        assert!(!invert);

        // Unknown key
        assert!(convert_hadoop_key_to_opendal("unknown.key").is_none());
    }

    #[test]
    fn calculate_renewal_delay_returns_correct_delay() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        // Token expires in 1 hour
        let expiration = now + 3600 * 1000;
        let delay = SecurityTokenManager::calculate_renewal_delay(expiration, 0.8);

        // Should be approximately 48 minutes (80% of 1 hour)
        let expected_min = Duration::from_secs(2800); // ~46.7 minutes
        let expected_max = Duration::from_secs(2900); // ~48.3 minutes
        assert!(
            delay >= expected_min && delay <= expected_max,
            "Expected delay between {expected_min:?} and {expected_max:?}, got {delay:?}"
        );
    }

    #[test]
    fn calculate_renewal_delay_handles_expired_token() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        // Token already expired
        let expiration = now - 1000;
        let delay = SecurityTokenManager::calculate_renewal_delay(expiration, 0.8);

        // Should return minimum delay
        assert_eq!(delay, MIN_RENEWAL_DELAY);
    }

    #[test]
    fn build_remote_fs_props_includes_all_fields() {
        let credentials = Credentials {
            access_key_id: "ak".to_string(),
            access_key_secret: "sk".to_string(),
            security_token: Some("token".to_string()),
        };
        let addition_infos =
            HashMap::from([("fs.s3a.path.style.access".to_string(), "true".to_string())]);

        let props = build_remote_fs_props(&credentials, &addition_infos);
        assert_eq!(props.get("access_key_id"), Some(&"ak".to_string()));
        assert_eq!(props.get("access_key_secret"), Some(&"sk".to_string()));
        assert_eq!(props.get("access_key_secret"), Some(&"sk".to_string()));
        assert_eq!(props.get("security_token"), Some(&"token".to_string()));
        assert_eq!(
            props.get("enable_virtual_host_style"),
            Some(&"false".to_string())
        );
    }

    #[cfg(feature = "storage-s3")]
    #[test]
    fn build_remote_fs_props_sets_s3_config() {
        use opendal::Configurator;

        let credentials = Credentials {
            access_key_id: "ak".to_string(),
            access_key_secret: "sk".to_string(),
            security_token: Some("token".to_string()),
        };
        let addition_infos = HashMap::from([
            ("fs.s3a.region".to_string(), "eu-west-1".to_string()),
            ("fs.s3a.endpoint".to_string(), "http://s3:9000".to_string()),
            ("fs.s3a.path.style.access".to_string(), "false".to_string()),
        ]);

        let props = build_remote_fs_props(&credentials, &addition_infos);
        // OpenDAL ignores names it doesn't know, so check the config instead of the names.
        let config = opendal::services::S3Config::from_iter(props).unwrap();
        assert_eq!(config.access_key_id.as_deref(), Some("ak"));
        assert_eq!(config.secret_access_key.as_deref(), Some("sk"));
        assert_eq!(config.session_token.as_deref(), Some("token"));
        assert_eq!(config.region.as_deref(), Some("eu-west-1"));
        assert_eq!(config.endpoint.as_deref(), Some("http://s3:9000"));
        assert!(config.enable_virtual_host_style);
    }
}
