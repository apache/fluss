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

//! Protocol-independent credential verification and caller identities.

mod password;

pub use crate::config::Secret;
pub(crate) use password::PasswordAuthenticator;
pub use password::PasswordCredentials;
use std::sync::Arc;

pub(crate) const MAX_AUTHORIZATION_BYTES: usize = 8192;
/// Leave room for the Basic prefix, Base64 padding and the separator in `username:password`.
const MAX_PASSWORD_CREDENTIAL_BYTES: usize = (MAX_AUTHORIZATION_BYTES - "Basic ".len()) / 4 * 3 - 1;

/// Verifies credentials supplied by a protocol adapter. One instance serves concurrent requests.
pub trait Authenticator: Send + Sync {
    /// Unique name selected by `gateway.security.authentication` before initialization.
    /// Use ASCII letters, digits, `-` or `_`. The names `trust` and `password` are reserved.
    const NAME: &'static str;
    type Credential: Send;

    fn authenticate(
        &self,
        credential: Self::Credential,
    ) -> impl Future<Output = Result<GatewayPrincipal, AuthenticationError>> + Send;
}

/// Failures carry no authenticator details or credentials into responses or logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthenticationError {
    Unauthenticated,
    Forbidden,
    ResourceExhausted,
    Unavailable,
    Internal,
}

/// A Gateway request identity, including the Fluss user name and any verified caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewayPrincipal(Caller);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Caller {
    Anonymous,
    Unverified(Arc<str>),
    Direct(Arc<str>),
    Mapped { caller: Arc<str>, user: Arc<str> },
}

impl GatewayPrincipal {
    /// Use after verifying a caller whose name is also their Fluss user name.
    pub fn verified(name: impl Into<Arc<str>>) -> Result<Self, AuthenticationError> {
        Ok(Self(Caller::Direct(checked_name(name.into())?)))
    }

    /// Maps an authenticated caller to a Fluss user. Both names must come from a trusted
    /// authenticator. The caller is logged, so it must never contain credentials.
    pub fn mapped(
        caller: impl Into<Arc<str>>,
        fluss_user: impl Into<Arc<str>>,
    ) -> Result<Self, AuthenticationError> {
        Ok(Self(Caller::Mapped {
            caller: checked_name(caller.into())?,
            user: checked_name(fluss_user.into())?,
        }))
    }

    pub(crate) fn anonymous() -> Self {
        Self(Caller::Anonymous)
    }

    pub(crate) fn unverified(name: &str) -> Self {
        match name {
            "" => Self::anonymous(),
            name => Self(Caller::Unverified(name.into())),
        }
    }

    /// True only when the caller supplied no username in trust mode.
    pub fn is_anonymous(&self) -> bool {
        matches!(self.0, Caller::Anonymous)
    }

    /// Includes self-reported names in trust mode. Use [`Self::is_anonymous`] to distinguish
    /// the anonymous display name from a user named `anonymous`.
    pub fn name(&self) -> &str {
        match &self.0 {
            Caller::Anonymous => "anonymous",
            Caller::Unverified(name) | Caller::Direct(name) => name,
            Caller::Mapped { user, .. } => user,
        }
    }

    /// The original authenticated identity for attribution, before any user mapping.
    pub fn authenticated_caller(&self) -> Option<&str> {
        match &self.0 {
            Caller::Anonymous | Caller::Unverified(_) => None,
            Caller::Direct(name) | Caller::Mapped { caller: name, .. } => Some(name),
        }
    }

    /// Only the verified Fluss user may select a connection or be used for impersonation.
    pub(crate) fn verified_name(&self) -> Option<&Arc<str>> {
        match &self.0 {
            Caller::Anonymous | Caller::Unverified(_) => None,
            Caller::Direct(user) | Caller::Mapped { user, .. } => Some(user),
        }
    }
}

fn checked_name(name: Arc<str>) -> Result<Arc<str>, AuthenticationError> {
    valid_principal(&name)
        .then_some(name)
        .ok_or(AuthenticationError::Internal)
}

pub(crate) fn valid_principal(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name == name.trim()
        && !name.chars().any(char::is_control)
}
