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

//! HTTP caller authentication for the Gateway.

use crate::config::ConfigError;
pub use crate::config::Secret;
use async_trait::async_trait;
use axum::http::{HeaderMap, HeaderName, Method, Request, Uri, header};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ring::digest::{Digest, SHA256, digest};
use std::collections::BTreeMap;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

const BASIC_CHALLENGE: &str = "Basic realm=\"fluss-gateway\", charset=\"UTF-8\"";
const MAX_CREDENTIAL_BYTES: usize = 8192;
const MAX_USERS: usize = 1024;
const MAX_BCRYPT_CHECKS: usize = 4;

/// Failures carry no provider details or credentials into responses or logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthenticationError {
    Unauthenticated,
    Forbidden,
    ResourceExhausted,
    Unavailable,
    Internal,
}

/// The HTTP caller. Only verified names may be used for impersonation or attribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    name: Arc<str>,
    verified: bool,
}

impl Principal {
    /// Returns the authenticated caller. An invalid name is a provider error.
    pub fn new(name: impl Into<Arc<str>>) -> Result<Self, AuthenticationError> {
        let name = name.into();
        if !valid_principal(&name) {
            return Err(AuthenticationError::Internal);
        }
        Ok(Self {
            name,
            verified: true,
        })
    }

    pub(crate) fn unverified(name: Arc<str>) -> Self {
        Self {
            name,
            verified: false,
        }
    }

    /// Includes self-reported names in trust mode.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn verified_name(&self) -> Option<&Arc<str>> {
        self.verified.then_some(&self.name)
    }
}

/// Read-only HTTP metadata. The request body stays with the handler.
pub struct AuthenticationRequest<'a> {
    method: &'a Method,
    uri: &'a Uri,
    headers: &'a HeaderMap,
}

impl<'a, B> From<&'a Request<B>> for AuthenticationRequest<'a> {
    fn from(request: &'a Request<B>) -> Self {
        Self {
            method: request.method(),
            uri: request.uri(),
            headers: request.headers(),
        }
    }
}

impl AuthenticationRequest<'_> {
    pub fn method(&self) -> &Method {
        self.method
    }

    pub fn uri(&self) -> &Uri {
        self.uri
    }

    pub fn headers(&self) -> &HeaderMap {
        self.headers
    }

    /// Requires a single Basic credential with a non-empty username and password.
    pub fn basic_credentials(&self) -> Result<(Arc<str>, Secret), AuthenticationError> {
        self.parse_basic(|name, password| (Arc::<str>::from(name), Secret::new(password)))?
            .filter(|(name, password)| !name.is_empty() && !password.expose().is_empty())
            .ok_or(AuthenticationError::Unauthenticated)
    }

    fn parse_basic<T>(
        &self,
        extract: impl FnOnce(&str, &str) -> T,
    ) -> Result<Option<T>, AuthenticationError> {
        use AuthenticationError::Unauthenticated;
        let mut values = self.headers.get_all(header::AUTHORIZATION).iter();
        let Some(value) = values.next() else {
            return Ok(None);
        };
        if values.next().is_some() || value.as_bytes().len() > MAX_CREDENTIAL_BYTES {
            return Err(Unauthenticated);
        }
        let (_, encoded) = value
            .to_str()
            .ok()
            .and_then(|s| s.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("basic"))
            .ok_or(Unauthenticated)?;
        let decoded = STANDARD
            .decode(encoded.trim_start_matches(' '))
            .map_err(|_| Unauthenticated)?;
        let (username, password) = std::str::from_utf8(&decoded)
            .ok()
            .and_then(|s| s.split_once(':'))
            .ok_or(Unauthenticated)?;
        if password.chars().any(char::is_control)
            || (!username.is_empty() && !valid_principal(username))
        {
            return Err(Unauthenticated);
        }
        Ok(Some(extract(username, password)))
    }
}

/// Verifies an HTTP request and returns the caller's canonical identity.
///
/// One instance serves all requests concurrently. The Gateway drops the future on timeout
/// or disconnect. Implementations must bound any blocking work that survives cancellation.
#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(
        &self,
        request: &AuthenticationRequest<'_>,
    ) -> Result<Principal, AuthenticationError>;

    /// A single WWW-Authenticate challenge, including the HTTP authentication scheme.
    fn challenge(&self) -> &'static str;
}

#[derive(Clone)]
pub(crate) struct Authentication {
    provider: Option<Arc<dyn Authenticator>>,
    pub(crate) challenge: &'static str,
    pub(crate) scheme: &'static str,
}

impl Authentication {
    pub(crate) fn new(provider: Option<Arc<dyn Authenticator>>) -> Result<Self, ConfigError> {
        let challenge = provider
            .as_deref()
            .map_or(BASIC_CHALLENGE, Authenticator::challenge);
        let scheme = challenge.split(' ').next().unwrap_or_default();
        // Auth schemes and header names have the same HTTP token grammar.
        if HeaderName::from_bytes(scheme.as_bytes()).is_err()
            || !challenge.bytes().all(|b| (b' '..=b'~').contains(&b))
        {
            return Err(ConfigError::invalid(
                "invalid HTTP authentication challenge",
            ));
        }
        Ok(Self {
            provider,
            challenge,
            scheme,
        })
    }

    pub(crate) fn is_trust(&self) -> bool {
        self.provider.is_none()
    }

    pub(crate) async fn verify(
        &self,
        request: &AuthenticationRequest<'_>,
    ) -> Result<Principal, AuthenticationError> {
        if let Some(provider) = &self.provider {
            return provider.authenticate(request).await;
        }
        let name = request
            .parse_basic(|name, _| Arc::<str>::from(name))?
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "anonymous".into());
        Ok(Principal::unverified(name))
    }
}

fn valid_principal(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name == name.trim()
        && !name.eq_ignore_ascii_case("anonymous")
        && !name.chars().any(char::is_control)
}

enum Password {
    Plain(Digest),
    Bcrypt(Secret),
}

pub(crate) struct UserTable {
    users: BTreeMap<String, Password>,
    fallback: Password,
    permits: Arc<Semaphore>,
}

impl UserTable {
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
                let encoded = (name.len() + 1 + value.len()).div_ceil(3) * 4;
                if "Basic ".len() + encoded > MAX_CREDENTIAL_BYTES {
                    return Err(error("credentials exceed the Basic header limit"));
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
}

#[async_trait]
impl Authenticator for UserTable {
    async fn authenticate(
        &self,
        request: &AuthenticationRequest<'_>,
    ) -> Result<Principal, AuthenticationError> {
        use AuthenticationError::{Internal, ResourceExhausted, Unauthenticated};
        let (username, password) = request.basic_credentials()?;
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
                    // Cancelling the HTTP request cannot stop a running bcrypt computation.
                    let _permit = permit;
                    bcrypt::verify(password.expose(), hash.expose()).map_err(|_| Internal)
                })
                .await
                .map_err(|_| Internal)??
            }
        };
        if valid && record.is_some() {
            Principal::new(username)
        } else {
            Err(Unauthenticated)
        }
    }

    fn challenge(&self) -> &'static str {
        BASIC_CHALLENGE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn basic(raw: &str) -> String {
        format!("bAsIc  {}", STANDARD.encode(raw))
    }

    fn request(values: &[String]) -> Request<()> {
        let mut request = Request::builder();
        for value in values {
            request = request.header(header::AUTHORIZATION, value);
        }
        request.body(()).unwrap()
    }

    #[tokio::test]
    async fn trust_accepts_only_well_formed_optional_basic_credentials() {
        let trust = Authentication::new(None).unwrap();
        let verify_headers = async |values: &[String]| {
            trust
                .verify(&AuthenticationRequest::from(&request(values)))
                .await
        };
        for (raw, name) in [
            (None, "anonymous"),
            (Some(":ignored"), "anonymous"),
            (Some("alice:ignored"), "alice"),
        ] {
            let caller = verify_headers(raw.map(basic).as_slice()).await.unwrap();
            assert_eq!(caller.name(), name);
            assert!(caller.verified_name().is_none());
        }
        for values in [
            vec![basic("a:x"), basic("b:y")],
            vec!["Bearer secret".into()],
            vec!["Basic !!!".into()],
            vec![basic("no-colon")],
            vec![basic("anonymous:secret")],
            vec![basic("alice:bad\npassword")],
            vec![basic(&format!("{}:x", "a".repeat(257)))],
            vec![basic(&format!("a:{}", "x".repeat(MAX_CREDENTIAL_BYTES)))],
            vec![format!("Basic {}", STANDARD.encode([0xff, b':', b'x']))],
        ] {
            assert_eq!(
                verify_headers(&values).await,
                Err(AuthenticationError::Unauthenticated)
            );
        }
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
                let users = UserTable::parse(&format!("alice:bcrypt:{hash}")).unwrap();
                let alice = request(&[basic("alice:secret")]);
                let alice = AuthenticationRequest::from(&alice);
                let unknown = request(&[basic("unknown:secret")]);
                for _ in 0..MAX_BCRYPT_CHECKS {
                    let mut check = users.authenticate(&alice);
                    assert!(futures_util::poll!(&mut check).is_pending());
                }
                assert_eq!(
                    futures_util::poll!(users.authenticate(&AuthenticationRequest::from(&unknown))),
                    std::task::Poll::Ready(Err(AuthenticationError::ResourceExhausted))
                );
                release.send(()).unwrap();
                blocker.await.unwrap().unwrap();
            });
    }
}
