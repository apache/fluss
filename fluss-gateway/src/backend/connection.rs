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

//! The connection cache for one configured Fluss cluster.
//!
//! Connections are indexed by effective Fluss user and multiplexed by `fluss-rs`. Service identity
//! mode shares one entry without an authorization ID.
//! Concurrent cold requests for the same user share one in-flight dial, including a completed dial
//! failure. A cancelled dialer drops its dial and wakes waiting requests to retry, and completed
//! dial failures are not cached for later requests.
//!
//! A full cache and the periodic cleaner both reclaim idle connections. Neither can evict a dial,
//! a waiter or a connection still held by a request. Shutdown drains request and cleaner tasks
//! before calling `ConnectionCache::close`.

use crate::backend::context::{ClusterContext, RequestContext};
use crate::backend::errors::map_fluss_error;
use crate::backend::types::ClusterId;
use crate::config::{ClusterConfig, IdentityMode};
use crate::error::{GatewayError, GatewayResult};
use crate::observability;
use fluss::client::FlussConnection;
use fluss::config::Config as NativeClientConfig;
use fluss::error::Error as FlussClientError;
use futures_util::future::join_all;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{
    Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// How often the process-owned cleaner scans every cluster cache.
const CLEANUP_INTERVAL: Duration = Duration::from_secs(30);

/// Per-connection budget for an idle close. Idle cleanup is best effort and must not stall later scans.
const CLEANER_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// The cluster and its service credentials are fixed for the lifetime of the cache.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ConnectionKey {
    Service,
    User(Arc<str>),
}

/// Opens and releases connections for one cluster.
///
/// The cache owns sharing and cleanup; this trait owns what a connection is, which lets those
/// algorithms be tested without a cluster.
pub(crate) trait Connector: Send + Sync + 'static {
    type Conn: Send + Sync + 'static;

    fn dial(
        &self,
        key: &ConnectionKey,
    ) -> impl Future<Output = Result<Self::Conn, FlussClientError>> + Send;

    /// Releases a connection, draining pending writes within `timeout`.
    fn close(
        &self,
        connection: Arc<Self::Conn>,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), FlussClientError>> + Send;
}

/// Dials the native Fluss client with the cluster's configured security protocol.
pub(crate) struct NativeConnector {
    config: NativeClientConfig,
}

impl NativeConnector {
    pub(crate) fn new(config: &ClusterConfig) -> Self {
        Self {
            config: config.native_client_config(),
        }
    }
}

impl Connector for NativeConnector {
    type Conn = FlussConnection;

    async fn dial(&self, key: &ConnectionKey) -> Result<FlussConnection, FlussClientError> {
        let mut config = self.config.clone();
        config.security_sasl_authorization_id = match key {
            ConnectionKey::Service => None,
            ConnectionKey::User(user) => Some(user.to_string()),
        };
        FlussConnection::new(config).await
    }

    async fn close(
        &self,
        connection: Arc<FlussConnection>,
        timeout: Duration,
    ) -> Result<(), FlussClientError> {
        connection.close(timeout).await
    }
}

#[derive(Clone, Debug)]
enum DialState {
    InFlight,
    Connected,
    Failed(GatewayError),
}

type DialReceiver = watch::Receiver<DialState>;
type DialSender = watch::Sender<DialState>;

/// One effective user's cache entry.
#[derive(Debug)]
struct CachedConnection<C> {
    /// Installed once for this entry and never replaced. Eviction removes the entire entry.
    connection: OnceLock<Arc<C>>,
    /// The single cold dial currently running for this user, without blocking dials for other users.
    in_flight: Mutex<Option<DialReceiver>>,
    /// Milliseconds relative to [`ConnectionCache::origin`], updated whenever a request acquires the
    /// entry. `fetch_max` prevents an older concurrent reader from moving the timestamp backwards.
    last_access_ms: AtomicU64,
}

enum DialAction<C> {
    Connected(Arc<C>),
    Dial(DialSender),
    Wait(DialReceiver),
}

impl<C> CachedConnection<C> {
    fn new(now_ms: u64) -> Self {
        Self {
            connection: OnceLock::new(),
            in_flight: Mutex::new(None),
            last_access_ms: AtomicU64::new(now_ms),
        }
    }

    fn touch(&self, now_ms: u64) {
        self.last_access_ms.fetch_max(now_ms, Ordering::Relaxed);
    }

    fn start_or_join_dial(&self) -> DialAction<C> {
        let mut in_flight = self.lock_in_flight();
        if let Some(connection) = self.connection.get() {
            return DialAction::Connected(connection.clone());
        }
        if let Some(receiver) = in_flight.as_ref() {
            return DialAction::Wait(receiver.clone());
        }
        let (sender, receiver) = watch::channel(DialState::InFlight);
        *in_flight = Some(receiver);
        DialAction::Dial(sender)
    }

    fn clear_in_flight(&self) {
        *self.lock_in_flight() = None;
    }

    fn lock_in_flight(&self) -> MutexGuard<'_, Option<DialReceiver>> {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Releases an entry's in-flight dial slot if the dialing caller is cancelled or unwinds.
struct DialGuard<'a, C> {
    entry: &'a CachedConnection<C>,
    sender: Option<DialSender>,
}

impl<'a, C> DialGuard<'a, C> {
    fn new(entry: &'a CachedConnection<C>, sender: DialSender) -> Self {
        Self {
            entry,
            sender: Some(sender),
        }
    }

    fn finish(mut self, state: DialState) {
        if let Some(sender) = self.sender.take() {
            // Clear the slot before publishing so callers arriving after this attempt retry
            // immediately instead of observing a completed failure.
            self.entry.clear_in_flight();
            let _ = sender.send_replace(state);
        }
    }
}

impl<C> Drop for DialGuard<'_, C> {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            self.entry.clear_in_flight();
            drop(sender);
        }
    }
}

struct CacheState<C> {
    closed: bool,
    entries: HashMap<ConnectionKey, Arc<CachedConnection<C>>>,
    /// Evicted connections belong to the cleaner even if the admitting request is cancelled.
    retired: Vec<Arc<C>>,
}

impl<C> CacheState<C> {
    fn ensure_open(&self) -> GatewayResult<()> {
        if self.closed {
            return Err(GatewayError::unavailable(
                "the Fluss connection cache is closed",
            ));
        }
        Ok(())
    }

    fn get(&self, key: &ConnectionKey) -> GatewayResult<Option<&Arc<CachedConnection<C>>>> {
        self.ensure_open()?;
        Ok(self.entries.get(key))
    }
}

/// The connections of one configured Fluss cluster, indexed by effective Fluss user.
pub(crate) struct ConnectionCache<K: Connector> {
    pub(super) cluster: ClusterContext,
    max_entries: usize,
    connector: K,
    idle_timeout_ms: u64,
    origin: Instant,
    state: RwLock<CacheState<K::Conn>>,
    cleanup_requested: Notify,
}

impl<K: Connector> ConnectionCache<K> {
    pub(crate) fn new(id: ClusterId, config: &ClusterConfig, connector: K) -> Self {
        Self {
            cluster: ClusterContext {
                id,
                identity_mode: config.identity_mode,
                service_account: config.service_account().unwrap_or("ANONYMOUS").into(),
            },
            max_entries: config.connection_max as usize,
            connector,
            idle_timeout_ms: u64::try_from(config.connection_idle_timeout.get().as_millis())
                .expect("bounded configuration durations fit u64 milliseconds"),
            origin: Instant::now(),
            state: RwLock::new(CacheState {
                closed: false,
                entries: HashMap::new(),
                retired: Vec::new(),
            }),
            cleanup_requested: Notify::new(),
        }
    }

    /// Returns the shared connection for the request's effective Fluss user.
    ///
    /// Concurrent cold requests share one in-flight dial: when that dial completes, its connection
    /// or failure is returned to all requests waiting on it, while later requests retry immediately
    /// without seeing a cached failure. The dial belongs to the dialing request; cancelling it drops
    /// the dial future and wakes waiting requests to retry.
    pub(crate) async fn connection(&self, ctx: &RequestContext) -> GatewayResult<Arc<K::Conn>> {
        let key = self.key_for(ctx)?;
        let entry = {
            let state = self.read_state();
            if let Some(entry) = state.get(&key)? {
                if let Some(connection) = entry.connection.get() {
                    entry.touch(self.elapsed_ms());
                    return Ok(connection.clone());
                }
                entry.clone()
            } else {
                drop(state);
                self.admit(&key)?
            }
        };
        self.dial_for(ctx, &key, &entry).await
    }

    async fn dial_for(
        &self,
        ctx: &RequestContext,
        key: &ConnectionKey,
        entry: &CachedConnection<K::Conn>,
    ) -> GatewayResult<Arc<K::Conn>> {
        loop {
            match entry.start_or_join_dial() {
                DialAction::Connected(connection) => {
                    entry.touch(self.elapsed_ms());
                    return Ok(connection);
                }
                DialAction::Dial(sender) => {
                    // Declare the guard before the dial future so cancellation drops the dial
                    // before releasing the slot to waiting callers.
                    let guard = DialGuard::new(entry, sender);
                    match self.connector.dial(key).await {
                        Ok(connection) => {
                            let connection = self.install(entry, connection);
                            guard.finish(DialState::Connected);
                            return Ok(connection);
                        }
                        Err(native) => {
                            let error = map_fluss_error(
                                "connect to Fluss",
                                native,
                                &self.cluster,
                                Some(ctx),
                            );
                            guard.finish(DialState::Failed(error.clone()));
                            return Err(error);
                        }
                    }
                }
                DialAction::Wait(mut receiver) => {
                    let Ok(state) = receiver
                        .wait_for(|state| !matches!(state, DialState::InFlight))
                        .await
                    else {
                        // The dialing caller was cancelled before completing; retry or join the
                        // next attempt if the cache is still open.
                        self.read_state().ensure_open()?;
                        continue;
                    };
                    match &*state {
                        DialState::Connected => {
                            let connection = entry
                                .connection
                                .get()
                                .expect("connected dial must install a connection")
                                .clone();
                            entry.touch(self.elapsed_ms());
                            return Ok(connection);
                        }
                        DialState::Failed(error) => return Err(error.clone()),
                        DialState::InFlight => {
                            unreachable!("wait_for only yields a terminal dial state")
                        }
                    }
                }
            }
        }
    }

    fn install(&self, entry: &CachedConnection<K::Conn>, connection: K::Conn) -> Arc<K::Conn> {
        let connection = Arc::new(connection);
        let installed = entry.connection.set(connection.clone());
        assert!(
            installed.is_ok(),
            "a single in-flight dial must allow only one connection installation"
        );
        entry.touch(self.elapsed_ms());
        observability::connection_created(self.cluster.id.as_str());
        log::info!("connected to Fluss cluster `{}`", self.cluster.id);
        connection
    }

    /// Each cluster drains independently of the requests that make room for new users.
    pub(crate) async fn run_cleaner(&self, shutdown: &CancellationToken) {
        let mut interval =
            tokio::time::interval_at(Instant::now() + CLEANUP_INTERVAL, CLEANUP_INTERVAL);
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                _ = interval.tick() => self.clean_expired().await,
                () = self.cleanup_requested.notified() => self.close_retired().await,
            }
        }
    }

    async fn clean_expired(&self) {
        self.retire_idle(&mut self.write_state());
        self.close_retired().await;
    }

    async fn close_retired(&self) {
        let connections = std::mem::take(&mut self.write_state().retired);
        let results = join_all(
            connections
                .into_iter()
                .map(|connection| self.connector.close(connection, CLEANER_CLOSE_TIMEOUT)),
        )
        .await;
        for result in results {
            if let Err(error) = result {
                log::warn!(
                    "failed to drain an idle Fluss connection of cluster `{}`: {error}",
                    self.cluster.id
                );
            }
            observability::connection_closed(self.cluster.id.as_str(), "idle");
        }
    }

    /// Closes and removes every cached connection. Idempotent.
    ///
    /// The process lifecycle must drain every request and stop the cleaner before calling this method.
    /// Consequently no dial or operation can race with the map drain; `closed` only prevents accidental
    /// requests after that lifecycle boundary from opening a connection the process would not own.
    pub(crate) async fn close(&self, timeout: Duration) -> GatewayResult<()> {
        let connections = {
            let mut state = self.write_state();
            if state.closed {
                return Ok(());
            }
            state.closed = true;
            // The cleaner may have stopped before the last in-flight request evicted a connection.
            let mut connections = std::mem::take(&mut state.retired);
            connections.extend(
                state
                    .entries
                    .drain()
                    .filter_map(|(_, entry)| entry.connection.get().cloned()),
            );
            connections
        };

        let results = join_all(
            connections
                .into_iter()
                .map(|connection| self.connector.close(connection, timeout)),
        )
        .await;
        let mut first_failure = None;
        for result in results {
            if let Err(error) = result {
                first_failure.get_or_insert_with(|| {
                    map_fluss_error("close the Fluss connection", error, &self.cluster, None)
                });
            }
            observability::connection_closed(self.cluster.id.as_str(), "shutdown");
        }
        first_failure.map_or(Ok(()), Err)
    }

    fn admit(&self, key: &ConnectionKey) -> GatewayResult<Arc<CachedConnection<K::Conn>>> {
        let mut state = self.write_state();
        if let Some(entry) = state.get(key)? {
            return Ok(entry.clone());
        }
        if state.entries.len() >= self.max_entries {
            self.retire_idle(&mut state);
            if state.entries.len() >= self.max_entries {
                return Err(GatewayError::resource_exhausted(
                    "cluster connection limit reached",
                ));
            }
            if !state.retired.is_empty() {
                self.cleanup_requested.notify_one();
            }
        }
        let entry = Arc::new(CachedConnection::new(self.elapsed_ms()));
        state.entries.insert(key.clone(), entry.clone());
        Ok(entry)
    }

    fn key_for(&self, ctx: &RequestContext) -> GatewayResult<ConnectionKey> {
        if self.cluster.identity_mode == IdentityMode::Service {
            return Ok(ConnectionKey::Service);
        }
        let user = ctx
            .principal()
            .verified_name()
            .ok_or_else(|| GatewayError::unauthenticated("user mode requires a verified caller"))?;
        // SASL treats a target equal to the authenticating account as a direct login.
        if user.as_ref() == self.cluster.service_account {
            return Err(GatewayError::unauthorized(
                "cannot act as the Gateway service account",
            ));
        }
        Ok(ConnectionKey::User(user.clone()))
    }

    fn retire_idle(&self, state: &mut CacheState<K::Conn>) {
        let now_ms = self.elapsed_ms();
        state.entries.retain(|_, entry| {
            // A dial or waiter pins its entry even if it outlives the idle timeout.
            let Some(entry) = Arc::get_mut(entry) else {
                return true;
            };
            let Some(connection) = entry.connection.get() else {
                return false; // Failed or cancelled dial with no remaining waiters.
            };
            let idle_ms = now_ms.saturating_sub(entry.last_access_ms.load(Ordering::Relaxed));
            // Bound the backlog if closing one batch takes longer than the idle timeout.
            if idle_ms < self.idle_timeout_ms
                || Arc::strong_count(connection) > 1
                || state.retired.len() >= self.max_entries
            {
                return true;
            }
            state.retired.push(connection.clone());
            false
        });
    }

    #[cfg(test)]
    fn live_count(&self) -> usize {
        self.read_state()
            .entries
            .values()
            .filter(|entry| entry.connection.get().is_some())
            .count()
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn read_state(&self) -> RwLockReadGuard<'_, CacheState<K::Conn>> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_state(&self) -> RwLockWriteGuard<'_, CacheState<K::Conn>> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::GatewayPrincipal;
    use crate::backend::errors::tests::api_failure;
    use crate::config::{ConfigDuration, ConnectionSecurityProtocol};
    use crate::error::ErrorKind;
    use fluss::error::FlussError;
    use futures_util::future::join_all;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct FakeConnection;

    #[derive(Clone)]
    enum Outcome {
        Connect,
        Fail(FlussError),
        Hang,
    }

    struct Dialer {
        dials: Mutex<Vec<ConnectionKey>>,
        closes: AtomicUsize,
        outcome: Mutex<Outcome>,
        latency: Duration,
        active_dials: AtomicUsize,
        max_active_dials: AtomicUsize,
    }

    impl Dialer {
        fn new(outcome: Outcome, latency: Duration) -> Arc<Self> {
            Arc::new(Self {
                dials: Mutex::new(Vec::new()),
                closes: AtomicUsize::new(0),
                outcome: Mutex::new(outcome),
                latency,
                active_dials: AtomicUsize::new(0),
                max_active_dials: AtomicUsize::new(0),
            })
        }

        fn connecting() -> Arc<Self> {
            Self::new(Outcome::Connect, Duration::ZERO)
        }

        fn set(&self, outcome: Outcome) {
            *self.outcome.lock().unwrap() = outcome;
        }

        fn dialed(&self) -> Vec<ConnectionKey> {
            self.dials.lock().unwrap().clone()
        }

        fn closes(&self) -> usize {
            self.closes.load(Ordering::SeqCst)
        }

        fn max_active_dials(&self) -> usize {
            self.max_active_dials.load(Ordering::SeqCst)
        }
    }

    struct ActiveDial(Arc<Dialer>);

    impl Drop for ActiveDial {
        fn drop(&mut self) {
            self.0.active_dials.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl Connector for Arc<Dialer> {
        type Conn = FakeConnection;

        async fn dial(&self, key: &ConnectionKey) -> Result<FakeConnection, FlussClientError> {
            self.dials.lock().unwrap().push(key.clone());
            let active = self.active_dials.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active_dials.fetch_max(active, Ordering::SeqCst);
            let _active = ActiveDial(self.clone());
            let outcome = self.outcome.lock().unwrap().clone();
            if !self.latency.is_zero() {
                tokio::time::sleep(self.latency).await;
            }
            match outcome {
                Outcome::Connect => Ok(FakeConnection),
                Outcome::Fail(error) => Err(api_failure(error)),
                Outcome::Hang => std::future::pending().await,
            }
        }

        fn close(
            &self,
            _connection: Arc<FakeConnection>,
            _timeout: Duration,
        ) -> impl Future<Output = Result<(), FlussClientError>> + Send {
            self.closes.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        }
    }

    fn cache(dialer: &Arc<Dialer>, config: ClusterConfig) -> ConnectionCache<Arc<Dialer>> {
        ConnectionCache::new(
            ClusterId::try_from("default").unwrap(),
            &config,
            dialer.clone(),
        )
    }

    fn service_cache(dialer: &Arc<Dialer>) -> ConnectionCache<Arc<Dialer>> {
        cache(dialer, service_config())
    }

    fn service_config() -> ClusterConfig {
        ClusterConfig {
            security_protocol: ConnectionSecurityProtocol::Sasl,
            service_account: Some("gateway_svc".to_string()),
            service_secret: Some(crate::config::Secret::new("secret")),
            ..ClusterConfig::default()
        }
    }

    fn context() -> RequestContext {
        RequestContext::for_test("default", Duration::from_secs(5))
    }

    fn user_config() -> ClusterConfig {
        ClusterConfig {
            identity_mode: IdentityMode::User,
            ..service_config()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_requests_share_one_dial_per_effective_user() {
        use ConnectionKey::{Service, User};
        let mut callers: [_; 32] = std::array::from_fn(|i| caller(["alice", "bob"][i % 2]));
        for (index, session) in [(0, "role/session-1"), (2, "role/session-2")] {
            callers[index] =
                context().with_principal(GatewayPrincipal::mapped(session, "alice").unwrap());
        }
        for (config, expected) in [
            (ClusterConfig::default(), vec![Service]),
            (service_config(), vec![Service]),
            (
                user_config(),
                vec![User("alice".into()), User("bob".into())],
            ),
        ] {
            let dialer = Dialer::new(Outcome::Connect, Duration::from_millis(50));
            let cache = cache(&dialer, config);
            let requests = callers.iter().map(|ctx| cache.connection(ctx));
            let connections = futures_util::future::try_join_all(requests).await.unwrap();
            let dialed = dialer.dialed();
            assert_eq!(dialed.len(), expected.len());
            assert!(expected.iter().all(|key| dialed.contains(key)));
            assert_eq!(dialer.max_active_dials(), expected.len());
            assert_eq!(
                Arc::ptr_eq(&connections[0], &connections[1]),
                expected.len() == 1
            );
            for (i, connection) in connections.iter().enumerate() {
                assert!(Arc::ptr_eq(connection, &connections[i % 2]));
            }
            cache.close(Duration::from_secs(1)).await.unwrap();
            assert_eq!(dialer.closes(), expected.len());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_waiters_share_a_failed_dial_without_caching_it() {
        let dialer = Dialer::new(
            Outcome::Fail(FlussError::NetworkException),
            Duration::from_millis(50),
        );
        let cache = service_cache(&dialer);
        let ctx = context();
        let failures: Vec<_> = join_all((0..8).map(|_| cache.connection(&ctx)))
            .await
            .into_iter()
            .map(Result::unwrap_err)
            .collect();

        assert_eq!(failures[0].kind(), ErrorKind::Unavailable);
        assert!(
            failures.windows(2).all(|pair| pair[0] == pair[1]),
            "every waiter must receive the shared dial failure"
        );
        assert_eq!(dialer.dialed().len(), 1);
        assert_eq!(dialer.max_active_dials(), 1);
        assert_eq!(cache.live_count(), 0);

        // Later requests do not see a cached failure and retry immediately.
        dialer.set(Outcome::Fail(FlussError::AuthenticateException));
        let retry_error = cache.connection(&ctx).await.unwrap_err();
        assert_eq!(retry_error.kind(), ErrorKind::Backend);
        assert_eq!(dialer.dialed().len(), 2);

        dialer.set(Outcome::Connect);
        assert!(cache.connection(&ctx).await.is_ok());
        assert_eq!(dialer.dialed().len(), 3);
        assert_eq!(dialer.max_active_dials(), 1);
        assert_eq!(cache.live_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn user_mode_shares_dial_failures_only_within_the_same_effective_user() {
        let dialer = Dialer::new(
            Outcome::Fail(FlussError::AuthorizationException),
            Duration::from_millis(50),
        );
        let cache = cache(&dialer, user_config());
        let alice_verified = caller("alice");
        let alice_mapped =
            context().with_principal(GatewayPrincipal::mapped("role/session-1", "alice").unwrap());
        let bob_1 = caller("bob");
        let bob_2 = caller("bob");

        let failures: Vec<_> = join_all([
            cache.connection(&alice_verified),
            cache.connection(&alice_mapped),
            cache.connection(&bob_1),
            cache.connection(&bob_2),
        ])
        .await
        .into_iter()
        .map(Result::unwrap_err)
        .collect();

        assert_eq!(failures[0].kind(), ErrorKind::Unauthorized);
        assert_eq!(failures[0], failures[1]);
        assert_eq!(failures[2].kind(), ErrorKind::Unauthorized);
        assert_eq!(failures[2], failures[3]);

        let dialed = dialer.dialed();
        assert_eq!(dialed.len(), 2);
        assert!(dialed.contains(&ConnectionKey::User("alice".into())));
        assert!(dialed.contains(&ConnectionKey::User("bob".into())));
        assert_eq!(dialer.max_active_dials(), 2);
        assert_eq!(cache.live_count(), 0);

        dialer.set(Outcome::Connect);
        let alice_conn = cache.connection(&alice_verified).await.unwrap();
        let bob_conn = cache.connection(&bob_1).await.unwrap();
        assert!(!Arc::ptr_eq(&alice_conn, &bob_conn));
        assert_eq!(dialer.dialed().len(), 4);
        assert_eq!(cache.live_count(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_request_retries_immediately_while_earlier_waiters_receive_their_failure() {
        let dialer = Dialer::new(
            Outcome::Fail(FlussError::NetworkException),
            Duration::from_millis(50),
        );
        let cache = service_cache(&dialer);
        let ctx = context();

        let mut leader = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut leader).is_pending());
        assert_eq!(dialer.dialed().len(), 1);

        // Poll one waiter just far enough to join the active attempt, then leave it unpolled until
        // after a subsequent request has already retried and succeeded.
        let mut waiter = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut waiter).is_pending());

        let leader_error = leader.await.unwrap_err();
        assert_eq!(leader_error.kind(), ErrorKind::Unavailable);
        assert_eq!(dialer.dialed().len(), 1);

        dialer.set(Outcome::Connect);
        assert!(cache.connection(&ctx).await.is_ok());
        assert_eq!(dialer.dialed().len(), 2);
        assert_eq!(cache.live_count(), 1);

        let waiter_error = waiter.await.unwrap_err();
        assert_eq!(waiter_error, leader_error);
        assert_eq!(dialer.dialed().len(), 2);
        assert_eq!(dialer.max_active_dials(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_the_dialer_wakes_waiters_to_share_a_retry() {
        let dialer = Dialer::new(Outcome::Hang, Duration::from_millis(50));
        let cache = service_cache(&dialer);
        let ctx = context();

        let mut leader = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut leader).is_pending());
        let mut waiters: Vec<_> = (0..4).map(|_| Box::pin(cache.connection(&ctx))).collect();
        for waiter in &mut waiters {
            assert!(futures_util::poll!(waiter.as_mut()).is_pending());
        }
        assert_eq!(dialer.dialed().len(), 1);

        dialer.set(Outcome::Fail(FlussError::NetworkException));
        drop(leader);

        let failures: Vec<_> = join_all(waiters)
            .await
            .into_iter()
            .map(Result::unwrap_err)
            .collect();
        assert_eq!(failures[0].kind(), ErrorKind::Unavailable);
        assert!(failures.windows(2).all(|pair| pair[0] == pair[1]));
        assert_eq!(dialer.dialed().len(), 2);
        assert_eq!(dialer.max_active_dials(), 1);
        assert_eq!(cache.live_count(), 0);

        // Repeat with recovery so woken waiters also share a newly established connection.
        dialer.set(Outcome::Hang);
        let mut leader = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut leader).is_pending());
        let mut waiters: Vec<_> = (0..4).map(|_| Box::pin(cache.connection(&ctx))).collect();
        for waiter in &mut waiters {
            assert!(futures_util::poll!(waiter.as_mut()).is_pending());
        }
        assert_eq!(dialer.dialed().len(), 3);

        dialer.set(Outcome::Connect);
        drop(leader);

        let connections: Vec<_> = join_all(waiters)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert!(
            connections
                .windows(2)
                .all(|pair| Arc::ptr_eq(&pair[0], &pair[1])),
            "woken waiters must share the recovered connection"
        );
        assert_eq!(dialer.dialed().len(), 4);
        assert_eq!(dialer.max_active_dials(), 1);
        assert_eq!(cache.live_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiter_reuses_a_connection_established_after_the_dialer_cancels() {
        let dialer = Dialer::new(Outcome::Hang, Duration::ZERO);
        let cache = service_cache(&dialer);
        let ctx = context();

        let mut leader = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut leader).is_pending());
        let mut waiter = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        assert_eq!(dialer.dialed().len(), 1);

        drop(leader);

        dialer.set(Outcome::Connect);
        let established = cache.connection(&ctx).await.unwrap();
        assert_eq!(dialer.dialed().len(), 2);
        assert_eq!(cache.live_count(), 1);

        let reused = waiter.await.unwrap();
        assert!(Arc::ptr_eq(&reused, &established));
        assert_eq!(dialer.dialed().len(), 2);
        assert_eq!(dialer.max_active_dials(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiter_pins_its_slot_across_dialer_cancellation_until_retry_completes() {
        let dialer = Dialer::new(Outcome::Hang, Duration::ZERO);
        let cache = cache(
            &dialer,
            ClusterConfig {
                connection_max: 1,
                connection_idle_timeout: ConfigDuration::from_secs(2),
                ..user_config()
            },
        );
        let (alice, bob) = (caller("alice"), caller("bob"));

        let mut leader = Box::pin(cache.connection(&alice));
        assert!(futures_util::poll!(&mut leader).is_pending());
        let mut waiter = Box::pin(cache.connection(&alice));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        assert_eq!(dialer.dialed().len(), 1);

        tokio::time::advance(Duration::from_secs(2)).await;
        drop(leader);

        // Even after the dialer cancels past the idle timeout, the pending waiter keeps its slot.
        assert_eq!(
            cache.connection(&bob).await.unwrap_err().kind(),
            ErrorKind::ResourceExhausted
        );

        dialer.set(Outcome::Fail(FlussError::NetworkException));
        assert_eq!(waiter.await.unwrap_err().kind(), ErrorKind::Unavailable);
        assert_eq!(dialer.dialed().len(), 2);

        dialer.set(Outcome::Connect);
        cache.connection(&bob).await.unwrap();
        assert_eq!(dialer.dialed().len(), 3);
        assert_eq!(dialer.max_active_dials(), 1);
        assert_eq!(cache.live_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiter_observes_cache_close_when_the_dialer_cancels() {
        let dialer = Dialer::new(Outcome::Hang, Duration::ZERO);
        let cache = service_cache(&dialer);
        let ctx = context();

        let mut leader = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut leader).is_pending());
        let mut waiter = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        assert_eq!(dialer.dialed().len(), 1);

        drop(leader);

        cache.close(Duration::from_secs(1)).await.unwrap();
        dialer.set(Outcome::Connect);

        let error = waiter.await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert_eq!(error.message(), "the Fluss connection cache is closed");
        assert_eq!(dialer.dialed().len(), 1);
        assert_eq!(cache.live_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn full_cache_reclaims_abandoned_and_idle_entries_before_the_next_scan() {
        let dialer = Dialer::new(Outcome::Hang, Duration::ZERO);
        let cache = cache(
            &dialer,
            ClusterConfig {
                connection_max: 1,
                connection_idle_timeout: ConfigDuration::from_secs(2),
                ..user_config()
            },
        );
        let shutdown = CancellationToken::new();
        let mut cleaner = std::pin::pin!(cache.run_cleaner(&shutdown));
        assert!(futures_util::poll!(&mut cleaner).is_pending());
        let (alice, bob) = (caller("alice"), caller("bob"));
        let mut pending = Box::pin(cache.connection(&alice));
        assert!(futures_util::poll!(&mut pending).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(
            cache.connection(&bob).await.unwrap_err().kind(),
            ErrorKind::ResourceExhausted
        );
        drop(pending);

        dialer.set(Outcome::Fail(FlussError::NetworkException));
        assert_eq!(
            cache.connection(&bob).await.unwrap_err().kind(),
            ErrorKind::Unavailable
        );
        dialer.set(Outcome::Connect);
        let active = cache.connection(&alice).await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(
            cache.connection(&bob).await.unwrap_err().kind(),
            ErrorKind::ResourceExhausted
        );
        drop(active);
        cache.connection(&bob).await.unwrap();
        assert_eq!(dialer.closes(), 0);
        assert!(futures_util::poll!(&mut cleaner).is_pending());
        assert_eq!(dialer.closes(), 1);
        shutdown.cancel();
        cleaner.await;
        assert_eq!(dialer.dialed().len(), 4);
        assert_eq!(dialer.max_active_dials(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_failed_entry_is_not_removed_while_redialing() {
        let dialer = Dialer::new(Outcome::Fail(FlussError::NetworkException), Duration::ZERO);
        let cache = cache(
            &dialer,
            ClusterConfig {
                connection_idle_timeout: ConfigDuration::from_secs(2),
                ..service_config()
            },
        );
        let ctx = context();
        assert!(cache.connection(&ctx).await.is_err());
        tokio::time::advance(Duration::from_secs(2)).await;

        dialer.set(Outcome::Hang);
        let mut retry = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut retry).is_pending());
        cache.clean_expired().await;
        let mut follower = Box::pin(cache.connection(&ctx));
        assert!(futures_util::poll!(&mut follower).is_pending());
        assert_eq!(dialer.dialed().len(), 2);

        drop(retry);
        dialer.set(Outcome::Connect);
        follower.await.unwrap();
        assert_eq!(dialer.max_active_dials(), 1);
        assert_eq!(cache.live_count(), 1);
    }

    fn caller(name: &str) -> RequestContext {
        context().with_principal(GatewayPrincipal::verified(name).unwrap())
    }

    #[tokio::test]
    async fn user_mode_never_falls_back_to_the_service_account() {
        let dialer = Dialer::connecting();
        let cache = cache(&dialer, user_config());
        let unverified = context().with_principal(GatewayPrincipal::unverified("anonymous"));
        for (ctx, kind) in [
            (context(), ErrorKind::Unauthenticated),
            (unverified, ErrorKind::Unauthenticated),
            (caller("gateway_svc"), ErrorKind::Unauthorized),
        ] {
            assert_eq!(cache.connection(&ctx).await.unwrap_err().kind(), kind);
        }
        assert!(dialer.dialed().is_empty());

        cache.connection(&caller("anonymous")).await.unwrap();
        assert_eq!(dialer.dialed(), [ConnectionKey::User("anonymous".into())]);
    }

    #[test]
    fn access_time_never_moves_backwards() {
        let entry = CachedConnection::<FakeConnection>::new(10);

        entry.touch(20);
        entry.touch(15);

        assert_eq!(entry.last_access_ms.load(Ordering::Relaxed), 20);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_cleanup_releases_and_recreates_the_service_connection() {
        let dialer = Dialer::connecting();
        let cache = cache(
            &dialer,
            ClusterConfig {
                connection_idle_timeout: ConfigDuration::from_secs(2),
                ..service_config()
            },
        );
        drop(cache.connection(&context()).await.unwrap());

        tokio::time::advance(Duration::from_millis(1999)).await;
        cache.clean_expired().await;
        assert_eq!(dialer.closes(), 0);
        assert_eq!(cache.live_count(), 1);

        tokio::time::advance(Duration::from_millis(1)).await;
        cache.clean_expired().await;
        assert_eq!(dialer.closes(), 1);
        assert_eq!(cache.live_count(), 0);

        drop(cache.connection(&context()).await.unwrap());
        assert_eq!(dialer.dialed().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn close_drains_retired_and_open_connections_once() {
        let dialer = Dialer::connecting();
        let cache = cache(
            &dialer,
            ClusterConfig {
                connection_max: 1,
                ..user_config()
            },
        );
        for user in ["alice", "bob"] {
            cache.connection(&caller(user)).await.unwrap();
            tokio::time::advance(Duration::from_millis(cache.idle_timeout_ms)).await;
        }
        // While the cleaner is behind, at most one batch can await a close.
        assert_eq!(
            cache.connection(&caller("carol")).await.unwrap_err().kind(),
            ErrorKind::ResourceExhausted
        );

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        cache.run_cleaner(&shutdown).await;
        assert_eq!(dialer.closes(), 0);
        cache.close(Duration::from_secs(1)).await.unwrap();
        cache.close(Duration::from_secs(1)).await.unwrap();
        assert_eq!(dialer.closes(), 2);
        assert_eq!(cache.live_count(), 0);

        let error = cache.connection(&caller("bob")).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert_eq!(error.message(), "the Fluss connection cache is closed");
        assert_eq!(dialer.dialed().len(), 2);
    }
}
