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

use super::{
    AuthenticationError, GatewayPrincipal, MAX_PASSWORD_CREDENTIAL_BYTES, Secret, valid_principal,
};
use ring::digest::{Digest, SHA256, digest};
use std::collections::BTreeMap;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

const MAX_USERS: usize = 1024;
const MAX_BCRYPT_CHECKS: usize = 4;

/// Credentials for password authentication. Debug output redacts the password.
#[derive(Debug)]
pub struct PasswordCredentials {
    pub username: Arc<str>,
    pub password: Secret,
}

enum Password {
    Plain(Digest),
    Bcrypt(Secret),
}

pub(crate) struct PasswordAuthenticator {
    users: BTreeMap<String, Password>,
    fallback: Password,
    permits: Arc<Semaphore>,
}

impl PasswordAuthenticator {
    pub(crate) fn parse(raw: &str) -> Result<Self, String> {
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
                // Unknown usernames must also pay the cost of a bcrypt check.
                if cost > max_cost {
                    fallback = Password::Bcrypt(Secret::new(hash));
                    max_cost = cost;
                }
                Password::Bcrypt(Secret::new(hash))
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
            permits: Arc::new(Semaphore::new(MAX_BCRYPT_CHECKS)),
        })
    }

    pub(crate) async fn verify(
        &self,
        credentials: PasswordCredentials,
    ) -> Result<GatewayPrincipal, AuthenticationError> {
        use AuthenticationError::{Internal, ResourceExhausted, Unauthenticated};
        let PasswordCredentials { username, password } = credentials;
        let record = self.users.get(username.as_ref());
        let valid = match record.unwrap_or(&self.fallback) {
            Password::Plain(expected) => {
                let actual = digest(&SHA256, password.expose().as_bytes());
                bool::from(actual.as_ref().ct_eq(expected.as_ref()))
            }
            Password::Bcrypt(hash) => {
                if password.expose().len() > 72 {
                    return Err(Unauthenticated);
                }
                let permit = self
                    .permits
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ResourceExhausted)?;
                let hash = hash.clone();
                tokio::task::spawn_blocking(move || {
                    // Cancelling the request cannot stop a running bcrypt computation.
                    let _permit = permit;
                    bcrypt::verify(password.expose(), hash.expose()).map_err(|_| Internal)
                })
                .await
                .map_err(|_| Internal)??
            }
        };
        if valid && record.is_some() {
            GatewayPrincipal::verified(username)
        } else {
            Err(Unauthenticated)
        }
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
                let authenticator =
                    PasswordAuthenticator::parse(&format!("alice:bcrypt:{hash}")).unwrap();
                let credentials = |name: &str| PasswordCredentials {
                    username: name.into(),
                    password: Secret::new("secret"),
                };
                for _ in 0..MAX_BCRYPT_CHECKS {
                    let mut check = std::pin::pin!(authenticator.verify(credentials("alice")));
                    assert!(futures_util::poll!(&mut check).is_pending());
                }
                let unknown = std::pin::pin!(authenticator.verify(credentials("unknown")));
                assert_eq!(
                    futures_util::poll!(unknown),
                    std::task::Poll::Ready(Err(AuthenticationError::ResourceExhausted))
                );
                release.send(()).unwrap();
                blocker.await.unwrap().unwrap();
            });
    }
}
