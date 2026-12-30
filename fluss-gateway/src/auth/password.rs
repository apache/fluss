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

//! Password credentials and built-in password verification.

use super::AuthenticationError::{Internal, ResourceExhausted, Unauthenticated};
use super::{
    AuthenticationError, Authenticator, GatewayPrincipal, MAX_PASSWORD_CREDENTIAL_BYTES, Secret,
    valid_principal,
};
use ring::digest::{Digest, SHA256, digest};
use ring::{hmac, rand::SystemRandom};
use std::collections::BTreeMap;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::sync::{OnceCell, Semaphore};

const MAX_USERS: usize = 1024;

/// Credentials for password authentication. Debug output redacts the password.
#[derive(Debug)]
pub struct PasswordCredentials {
    pub username: Arc<str>,
    pub password: Secret,
}

enum Password {
    Plain(Digest),
    Bcrypt(Secret, OnceCell<hmac::Tag>),
}

pub(crate) struct PasswordAuthenticator {
    users: BTreeMap<String, Password>,
    fallback: Password,
    bcrypt: Box<BcryptVerifier>,
}

struct BcryptVerifier {
    cache_key: hmac::Key,
    requests: Semaphore,
    workers: Arc<Semaphore>,
}

impl PasswordAuthenticator {
    #[cfg(test)]
    fn parse(raw: &str) -> Result<Self, String> {
        let limits = crate::config::RequestLimitsConfig::default();
        Self::parse_with_queue_capacity(raw, limits.write_max_concurrent_requests)
    }

    pub(crate) fn parse_with_queue_capacity(
        raw: &str,
        queue_capacity: u32,
    ) -> Result<Self, String> {
        if raw.is_empty() {
            return Err("at least one user is required".into());
        }
        let mut users = BTreeMap::new();
        let mut fallback = Password::Plain(digest(&SHA256, b""));
        let mut max_cost = 0;
        for (i, entry) in raw.split(',').enumerate() {
            let error = |reason| format!("user entry {}: {reason}", i + 1);
            let (name, value) = entry
                .trim_start()
                .split_once(':')
                .ok_or_else(|| error("expected username:password or username:bcrypt:<hash>"))?;
            if !valid_principal(name) || value.is_empty() || value.chars().any(char::is_control) {
                return Err(error("invalid username or password"));
            }
            let record = if let Some(hash) = value.strip_prefix("bcrypt:") {
                let cost = hash
                    .parse::<bcrypt::HashParts>()
                    .map_err(|_| error("malformed bcrypt hash"))?
                    .get_cost();
                if !(4..=14).contains(&cost) {
                    return Err(error("bcrypt cost must be between 4 and 14"));
                }
                let bcrypt = || Password::Bcrypt(Secret::new(hash), OnceCell::new());
                // Unknown usernames must also pay the cost of a bcrypt check.
                if cost > max_cost {
                    fallback = bcrypt();
                    max_cost = cost;
                }
                bcrypt()
            } else {
                if name.len() + value.len() > MAX_PASSWORD_CREDENTIAL_BYTES {
                    return Err(error(
                        "username and password exceed the credential size limit",
                    ));
                }
                Password::Plain(digest(&SHA256, value.as_bytes()))
            };
            if users.insert(name.to_owned(), record).is_some() {
                return Err(error("duplicate username"));
            }
            if users.len() > MAX_USERS {
                return Err(format!("at most {MAX_USERS} users are supported"));
            }
        }
        Ok(Self {
            users,
            fallback,
            bcrypt: Box::new(BcryptVerifier::new(queue_capacity)?),
        })
    }
}

impl BcryptVerifier {
    fn new(queue_capacity: u32) -> Result<Self, String> {
        let cache_key = hmac::Key::generate(hmac::HMAC_SHA256, &SystemRandom::new())
            .map_err(|_| "could not generate password cache key")?;
        let workers = std::thread::available_parallelism().map_or(2, |cores| cores.get().max(2));
        Ok(Self {
            cache_key,
            requests: Semaphore::new(workers + queue_capacity as usize),
            workers: Arc::new(Semaphore::new(workers)),
        })
    }

    async fn verify(
        &self,
        hash: &Secret,
        password: Secret,
        cache: Option<&OnceCell<hmac::Tag>>,
    ) -> Result<(), AuthenticationError> {
        let bytes = password.expose().as_bytes();
        if bytes.len() > 72 {
            return Err(Unauthenticated);
        }
        let matches = |tag: &hmac::Tag| hmac::verify(&self.cache_key, bytes, tag.as_ref()).is_ok();
        let cached = cache.and_then(OnceCell::get);
        if cached.is_some_and(matches) {
            return Ok(());
        }

        // Bound waiters for both a user's first check and a free bcrypt worker.
        let _request = self.requests.try_acquire().map_err(|_| ResourceExhausted)?;
        if let Some(cache) = cache
            && cached.is_none()
        {
            let tag = cache
                .get_or_try_init(|| async {
                    self.check(hash, password.clone()).await?;
                    Ok(hmac::sign(&self.cache_key, bytes))
                })
                .await?;
            // Waiters may have supplied a different password from the initializer.
            if matches(tag) {
                return Ok(());
            }
        }
        self.check(hash, password).await
    }

    async fn check(&self, hash: &Secret, password: Secret) -> Result<(), AuthenticationError> {
        let permit = self
            .workers
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Internal)?;
        let hash = hash.clone();
        let result = tokio::task::spawn_blocking(move || {
            // Cancelling the request cannot stop a running bcrypt computation.
            let _permit = permit;
            bcrypt::verify(password.expose(), hash.expose())
        })
        .await;
        match result {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => Err(Unauthenticated),
            _ => Err(Internal),
        }
    }
}

impl Authenticator for PasswordAuthenticator {
    const NAME: &'static str = crate::config::PASSWORD_MODE;
    type Credential = PasswordCredentials;

    async fn authenticate(
        &self,
        credentials: PasswordCredentials,
    ) -> Result<GatewayPrincipal, AuthenticationError> {
        let PasswordCredentials { username, password } = credentials;
        let record = self.users.get(username.as_ref());
        match record.unwrap_or(&self.fallback) {
            Password::Plain(expected) => {
                let actual = digest(&SHA256, password.expose().as_bytes());
                if !bool::from(actual.as_ref().ct_eq(expected.as_ref())) {
                    return Err(Unauthenticated);
                }
            }
            Password::Bcrypt(hash, verified) => {
                self.bcrypt
                    .verify(hash, password, record.map(|_| verified))
                    .await?;
            }
        }
        record.ok_or(Unauthenticated)?;
        GatewayPrincipal::verified(username)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_user_entries_are_rejected_without_exposing_credentials() {
        let high_cost = bcrypt::hash("private", 4)
            .unwrap()
            .replacen("$04$", "$15$", 1);
        for raw in [
            "",
            "alice",
            ":private",
            "alice:",
            "alice:private,",
            "alice:private,alice:other",
            "alice :private",
            "a\nlice:private",
            "alice:private\t",
            "alice:bcrypt:private",
            &format!("alice:bcrypt:{high_cost}"),
        ] {
            let error = PasswordAuthenticator::parse(raw)
                .err()
                .expect("invalid user table");
            assert!(!error.contains("private"), "{error}");
            assert!(!error.contains(&high_cost), "{error}");
        }
    }

    #[test]
    fn password_table_enforces_user_and_credential_limits() {
        let mut users = (0..MAX_USERS)
            .map(|i| format!("u{i}:password"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(PasswordAuthenticator::parse(&users).is_ok());
        users.push_str(",extra:password");
        assert!(PasswordAuthenticator::parse(&users).is_err());

        let mut entry = format!("a:{}", "x".repeat(MAX_PASSWORD_CREDENTIAL_BYTES - 1));
        assert!(PasswordAuthenticator::parse(&entry).is_ok());
        entry.push('x');
        assert!(PasswordAuthenticator::parse(&entry).is_err());
    }

    #[tokio::test]
    async fn concurrent_bcrypt_requests_share_the_check_but_verify_each_password() {
        use crate::config::{GatewayConfig, PASSWORD_MODE, ResolvedAuthentication};

        let hash = bcrypt::hash("secret", 4).unwrap();
        let mut config = GatewayConfig::default();
        config.security.authentication = PASSWORD_MODE.into();
        config.security.users = Some(Secret::new(format!(
            "alice:bcrypt:{hash},bob:bcrypt:{hash}"
        )));
        config.request_limits.write_max_concurrent_requests = 8;
        let modes = config.validate_with(|_| false).unwrap();
        let [ResolvedAuthentication::Password(auth)] = modes.as_slice() else {
            panic!("expected password authentication");
        };
        let check = |name: &str, password: &str| {
            auth.authenticate(PasswordCredentials {
                username: name.into(),
                password: Secret::new(password),
            })
        };
        assert_eq!(check("alice", "wrong").await, Err(Unauthenticated));
        assert_eq!(check("unknown", "secret").await, Err(Unauthenticated));

        let (valid, wrong) = tokio::join!(
            biased;
            futures_util::future::join_all((0..8).map(|_| check("alice", "secret"))),
            check("alice", "wrong"),
        );
        for result in valid {
            assert_eq!(result.unwrap().name(), "alice");
        }
        assert_eq!(wrong, Err(Unauthenticated));

        let bcrypt = &auth.bcrypt;
        let workers = bcrypt.workers.available_permits() as u32;
        let busy = bcrypt.workers.try_acquire_many(workers).unwrap();
        let _active = bcrypt.requests.try_acquire_many(workers).unwrap();
        let mut pending = std::pin::pin!(futures_util::future::join_all(
            (0..8).map(|_| check("bob", "secret"))
        ));
        assert!(futures_util::poll!(&mut pending).is_pending());
        assert_eq!(bcrypt.requests.available_permits(), 0);
        assert!(check("alice", "secret").await.is_ok());
        assert_eq!(check("alice", "wrong").await, Err(ResourceExhausted));
        assert_eq!(check("bob", "secret").await, Err(ResourceExhausted));
        assert_eq!(check("unknown", "secret").await, Err(ResourceExhausted));
        drop(busy);
        // Only one of Bob's requests should have claimed a worker.
        assert_eq!(bcrypt.workers.available_permits(), workers as usize - 1);
        assert!(pending.await.iter().all(Result::is_ok));
    }

    #[test]
    fn cancelling_a_request_does_not_release_queued_bcrypt_work() {
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                // Hold the only blocking thread so verification cannot finish before cancellation.
                let (release, wait) = std::sync::mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || wait.recv());
                let hash = bcrypt::hash("secret", 4).unwrap();
                let mut authenticator =
                    PasswordAuthenticator::parse(&format!("alice:bcrypt:{hash}")).unwrap();
                authenticator.bcrypt.workers = Arc::new(Semaphore::new(1));
                let credentials = || PasswordCredentials {
                    username: "alice".into(),
                    password: Secret::new("secret"),
                };
                {
                    let mut check = std::pin::pin!(authenticator.authenticate(credentials()));
                    assert!(futures_util::poll!(&mut check).is_pending());
                }
                assert_eq!(authenticator.bcrypt.workers.available_permits(), 0);
                let mut retry = std::pin::pin!(authenticator.authenticate(credentials()));
                assert!(futures_util::poll!(&mut retry).is_pending());
                release.send(()).unwrap();
                blocker.await.unwrap().unwrap();
                assert!(retry.await.is_ok());
            });
    }
}
