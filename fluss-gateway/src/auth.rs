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

pub use crate::backend::context::Principal;
use crate::config::{AuthenticationMode, Secret, SecurityConfig};
use async_trait::async_trait;
use ring::digest;
use std::collections::BTreeMap;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

pub(crate) const MAX_CREDENTIAL_BYTES: usize = 8 * 1024;
const MAX_PRINCIPAL_BYTES: usize = 256;

/// Credentials extracted by the frontend for one request.
pub enum Credential {
    Trust { username: Option<String> },
    Password { username: String, password: Secret },
}

/// Outcome of a failed verification, translated by the frontend into a protocol error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthenticationError {
    Unauthenticated,
    Forbidden,
    ResourceExhausted,
    /// The identity service could not complete verification.
    Unavailable,
    Internal,
}

/// Resolves one caller to the canonical Fluss principal. Instances are shared across requests.
#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(&self, credential: Credential) -> Result<Principal, AuthenticationError>;
}

/// Provider initialization failure; startup diagnostics omit error details that may contain secrets.
pub type AuthInitError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) fn builtin_mode(name: &str) -> Option<AuthenticationMode> {
    match name {
        "trust" => Some(AuthenticationMode::Trust),
        "password" => Some(AuthenticationMode::Password),
        _ => None,
    }
}

pub(crate) fn validate_config(config: &SecurityConfig) -> Result<(), String> {
    if config.authentication == "password" {
        parse_users(config.users.as_ref().map_or("", Secret::expose))
            .map_err(|error| format!("gateway.security.users: {error}"))?;
    }
    Ok(())
}

pub(crate) fn build(config: &SecurityConfig) -> Result<Arc<dyn Authenticator>, String> {
    Ok(match config.authentication.as_str() {
        "trust" => Arc::new(Trust),
        "password" => Arc::new(Password::new(parse_users(
            config.users.as_ref().map_or("", Secret::expose),
        )?)),
        _ => return Err("authentication provider is not built in".into()),
    })
}

pub(crate) fn valid_principal(name: &str) -> bool {
    let trimmed = name.trim();
    !trimmed.is_empty()
        && !trimmed.eq_ignore_ascii_case("ANONYMOUS")
        && name.len() <= MAX_PRINCIPAL_BYTES
        && !name.chars().any(char::is_control)
}

const MAX_STORE_ENTRIES: usize = 1024;
const MAX_BCRYPT_COST: u32 = 14;

#[derive(Clone)]
enum PasswordRecord {
    Plain([u8; 32]),
    Bcrypt(Secret),
}

type UserStore = BTreeMap<String, PasswordRecord>;

fn sha256(value: &[u8]) -> [u8; 32] {
    digest::digest(&digest::SHA256, value)
        .as_ref()
        .try_into()
        .expect("SHA-256 length")
}

fn parse_users(raw: &str) -> Result<UserStore, String> {
    let mut users = BTreeMap::new();
    for (position, entry) in raw.split(',').enumerate() {
        let entry = entry.trim_start();
        if entry.is_empty() {
            continue;
        }
        let error = |reason| format!("user entry {position}: {reason}");
        let (name, value) = entry
            .split_once(':')
            .ok_or_else(|| error("expected principal:secret or principal:bcrypt:<hash>"))?;
        let name = name.trim();
        if !valid_principal(name) {
            return Err(error("invalid principal"));
        }
        if value.is_empty()
            || value.len() > MAX_CREDENTIAL_BYTES
            || value.chars().any(char::is_control)
        {
            return Err(error(
                "secret must contain 1..=8192 bytes and no control characters",
            ));
        }
        let record = if let Some(hash) = value.strip_prefix("bcrypt:") {
            let parts = hash
                .parse::<bcrypt::HashParts>()
                .map_err(|_| error("malformed bcrypt hash"))?;
            if !(4..=MAX_BCRYPT_COST).contains(&parts.get_cost()) {
                return Err(error("bcrypt cost must be between 4 and 14"));
            }
            PasswordRecord::Bcrypt(Secret::new(hash))
        } else {
            // The frontend bounds the entire Authorization header, including Base64 expansion.
            let header_bytes = "Basic ".len() + 4 * (name.len() + 1 + value.len()).div_ceil(3);
            if header_bytes > MAX_CREDENTIAL_BYTES {
                return Err(error(
                    "secret exceeds maximum Basic authorization header length",
                ));
            }
            PasswordRecord::Plain(sha256(value.as_bytes()))
        };
        if users.insert(name.to_owned(), record).is_some() {
            return Err(error("duplicate principal"));
        }
        if users.len() > MAX_STORE_ENTRIES {
            return Err(error("too many users (maximum 1024)"));
        }
    }
    if users.is_empty() {
        return Err("must configure at least one user".into());
    }
    Ok(users)
}

struct Trust;

#[async_trait]
impl Authenticator for Trust {
    async fn authenticate(&self, credential: Credential) -> Result<Principal, AuthenticationError> {
        let Credential::Trust { username } = credential else {
            return Err(AuthenticationError::Unauthenticated);
        };
        let username = username.unwrap_or_default();
        if username.is_empty() {
            Ok(Principal::new("anonymous", BTreeMap::new()))
        } else if valid_principal(&username) {
            Ok(Principal::new(username, BTreeMap::new()))
        } else {
            Err(AuthenticationError::Unauthenticated)
        }
    }
}

struct Password {
    users: UserStore,
    dummy: Option<Secret>,
    permits: Arc<Semaphore>,
}

impl Password {
    fn new(users: UserStore) -> Self {
        let dummy = users
            .values()
            .filter_map(|record| match record {
                PasswordRecord::Bcrypt(hash) => Some(hash),
                _ => None,
            })
            .max_by_key(|hash| {
                hash.expose()
                    .parse::<bcrypt::HashParts>()
                    .expect("validated bcrypt hash")
                    .get_cost()
            })
            .cloned();
        Self {
            users,
            dummy,
            permits: Arc::new(Semaphore::new(4)),
        }
    }
}

#[async_trait]
impl Authenticator for Password {
    async fn authenticate(&self, credential: Credential) -> Result<Principal, AuthenticationError> {
        let Credential::Password { username, password } = credential else {
            return Err(AuthenticationError::Unauthenticated);
        };
        let record = self.users.get(&username);
        let exists = record.is_some();
        let record = record.cloned().unwrap_or_else(|| {
            self.dummy
                .clone()
                .map_or(PasswordRecord::Plain([0; 32]), PasswordRecord::Bcrypt)
        });
        let valid = match record {
            PasswordRecord::Plain(expected) => {
                bool::from(sha256(password.expose().as_bytes()).ct_eq(&expected))
            }
            PasswordRecord::Bcrypt(hash) => {
                if password.expose().len() > 72 {
                    return Err(AuthenticationError::Unauthenticated);
                }
                let permit = self
                    .permits
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| AuthenticationError::ResourceExhausted)?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    bcrypt::verify(password.expose(), hash.expose())
                        .map_err(|_| AuthenticationError::Internal)
                })
                .await
                .map_err(|_| AuthenticationError::Internal)??
            }
        };
        if valid && exists {
            Ok(Principal::new(username, BTreeMap::new()))
        } else {
            Err(AuthenticationError::Unauthenticated)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn password(name: &str, value: &str) -> Credential {
        Credential::Password {
            username: name.into(),
            password: Secret::new(value),
        }
    }

    #[test]
    fn principals_reject_reserved_name_case_insensitively() {
        for name in ["anonymous", "ANONYMOUS", "aNoNyMoUs", " ANONYMOUS "] {
            assert!(
                !valid_principal(name),
                "reserved principal accepted: {name}"
            );
        }
        assert!(valid_principal("用户"));
    }

    #[tokio::test]
    async fn password_verifies_plaintext_and_bcrypt() {
        let hash = bcrypt::hash("sensitive-password", 4).unwrap();
        let authenticator = build(&SecurityConfig {
            authentication: "password".into(),
            users: Some(Secret::new(format!("alice:plain-secret,bob:bcrypt:{hash}"))),
            ..Default::default()
        })
        .unwrap();
        for (name, secret) in [("alice", "plain-secret"), ("bob", "sensitive-password")] {
            assert_eq!(
                authenticator
                    .authenticate(password(name, secret))
                    .await
                    .unwrap()
                    .name(),
                name
            );
        }
        for (name, secret) in [
            ("alice", "wrong"),
            ("bob", "wrong"),
            ("unknown", "sensitive-password"),
        ] {
            assert_eq!(
                authenticator.authenticate(password(name, secret)).await,
                Err(AuthenticationError::Unauthenticated)
            );
        }
        assert_eq!(
            authenticator
                .authenticate(password("bob", &"x".repeat(73)))
                .await,
            Err(AuthenticationError::Unauthenticated)
        );
    }

    #[test]
    fn plaintext_passwords_must_fit_basic_header() {
        use base64::Engine;

        for (name, last_valid_length) in [
            ("a".to_owned(), 6136),
            ("alice".to_owned(), 6132),
            ("u".repeat(MAX_PRINCIPAL_BYTES), 5881),
            ("用户".to_owned(), 6131),
        ] {
            for length in [last_valid_length, last_valid_length + 1] {
                let secret = "p".repeat(length);
                let credentials = format!("{name}:{secret}");
                let header = format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD.encode(&credentials)
                );
                assert_eq!(
                    header.len() <= MAX_CREDENTIAL_BYTES,
                    length == last_valid_length
                );
                let parsed = parse_users(&credentials);
                assert_eq!(parsed.is_ok(), header.len() <= MAX_CREDENTIAL_BYTES);
                if let Err(error) = parsed {
                    assert!(!error.contains(&secret));
                }
            }
        }
    }

    #[test]
    fn cancelled_bcrypt_verification_retains_its_capacity_until_finished() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release, wait) = std::sync::mpsc::channel();
            let (started, ready) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.await.unwrap();

            let hash = bcrypt::hash("secret", 4).unwrap();
            let authenticator =
                Password::new(parse_users(&format!("alice:bcrypt:{hash}")).unwrap());
            let _reserved = authenticator.permits.acquire_many(3).await.unwrap();
            let mut verification =
                Box::pin(authenticator.authenticate(password("alice", "secret")));
            assert!(futures_util::poll!(&mut verification).is_pending());
            assert_eq!(
                authenticator
                    .authenticate(password("alice", "secret"))
                    .await,
                Err(AuthenticationError::ResourceExhausted)
            );
            drop(verification);
            assert_eq!(authenticator.permits.available_permits(), 0);

            release.send(()).unwrap();
            blocker.await.unwrap();
            let _finished = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                authenticator.permits.acquire(),
            )
            .await
            .unwrap()
            .unwrap();
        });
    }

    #[test]
    fn password_store_rejects_duplicate_and_malformed_entries_without_exposing_secrets() {
        for raw in [
            "",
            "alice",
            ":private-secret",
            "alice:private-secret,alice:other",
            "alice:bcrypt:private-secret",
            "alice:bcrypt:",
            "alice:private-secret\t",
            "a\nlice:private-secret",
            "anonymous:private-secret",
            "ANONYMOUS:private-secret",
            "aNoNyMoUs:private-secret",
        ] {
            let error = parse_users(raw).err().unwrap();
            assert!(!error.contains("private-secret"));
        }
    }
}
