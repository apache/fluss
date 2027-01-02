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

//! HTTP authentication middleware, credential extraction and challenges.

use super::{LoggedCaller, error_response, request_id};
use crate::auth::{
    AuthenticationError, Authenticator, GatewayPrincipal, MAX_AUTHORIZATION_BYTES,
    PasswordCredentials, Secret, valid_principal,
};
use crate::config::{ConfigError, TRUST_MODE};
use crate::error::GatewayError;
use async_trait::async_trait;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use std::net::SocketAddr;
use std::sync::Arc;

/// Read-only input to HTTP authentication.
pub struct HttpAuthContext<'a> {
    pub method: &'a Method,
    pub uri: &'a Uri,
    pub headers: &'a HeaderMap,
    /// Direct TCP peer, independent of any forwarded headers.
    pub peer_addr: Option<SocketAddr>,
    authorization: Option<&'a HeaderValue>,
}

impl<'a, B> TryFrom<&'a Request<B>> for HttpAuthContext<'a> {
    type Error = AuthenticationError;

    fn try_from(request: &'a Request<B>) -> Result<Self, Self::Error> {
        let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
        let authorization = values.next();
        if values.next().is_some()
            || authorization.is_some_and(|v| v.as_bytes().len() > MAX_AUTHORIZATION_BYTES)
        {
            return Err(AuthenticationError::Unauthenticated);
        }

        Ok(Self {
            authorization,
            method: request.method(),
            uri: request.uri(),
            headers: request.headers(),
            peer_addr: request
                .extensions()
                .get::<ConnectInfo<SocketAddr>>()
                .map(|peer| peer.0),
        })
    }
}

impl HttpAuthContext<'_> {
    /// Extracts one non-empty credential for the given case-insensitive HTTP scheme.
    pub fn credentials(&self, scheme: &str) -> Result<&str, AuthenticationError> {
        self.authorization
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(name, _)| name.eq_ignore_ascii_case(scheme))
            .map(|(_, value)| value.trim_start_matches(' '))
            .filter(|value| !value.is_empty())
            .ok_or(AuthenticationError::Unauthenticated)
    }

    /// Decodes HTTP Basic credentials and requires a non-empty username and password.
    pub fn basic_credentials(&self) -> Result<PasswordCredentials, AuthenticationError> {
        self.parse_basic(|username, password| {
            (!username.is_empty() && !password.is_empty()).then(|| PasswordCredentials {
                username: username.into(),
                password: Secret::new(password),
            })
        })?
        .ok_or(AuthenticationError::Unauthenticated)
    }

    /// Extracts a syntactically valid Bearer token. The authenticator must verify it.
    pub fn bearer_token(&self) -> Result<Secret, AuthenticationError> {
        let token = self.credentials("Bearer")?;
        let value = token.trim_end_matches('=');
        if value.is_empty()
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/".contains(&b))
        {
            return Err(AuthenticationError::Unauthenticated);
        }
        Ok(Secret::new(token))
    }

    fn parse_basic<T>(
        &self,
        extract: impl FnOnce(&str, &str) -> T,
    ) -> Result<T, AuthenticationError> {
        use AuthenticationError::Unauthenticated;
        let decoded = STANDARD
            .decode(self.credentials("Basic")?)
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
        Ok(extract(username, password))
    }
}

type Extractor<C> = fn(&HttpAuthContext<'_>) -> Result<C, AuthenticationError>;

/// Extracts credentials from HTTP request metadata.
pub struct HttpScheme<C> {
    /// HTTP authentication scheme used for routing, the 401 challenge and OpenAPI.
    pub name: &'static str,
    parameters: &'static str,
    extract: Extractor<C>,
}

/// HTTP Basic with a non-empty username and password.
pub fn basic() -> HttpScheme<PasswordCredentials> {
    HttpScheme::new(
        "Basic",
        r#"realm="fluss-gateway", charset="UTF-8""#,
        |request| request.basic_credentials(),
    )
}

/// HTTP Bearer with the scheme prefix removed.
pub fn bearer() -> HttpScheme<Secret> {
    HttpScheme::new("Bearer", "", |request| request.bearer_token())
}

#[async_trait]
trait HttpAuthenticator: Send + Sync {
    async fn authenticate(
        &self,
        request: &HttpAuthContext<'_>,
    ) -> Result<GatewayPrincipal, AuthenticationError>;
}

struct HttpAdapter<A: Authenticator> {
    extract: Extractor<A::Credential>,
    authenticator: A,
}

#[async_trait]
impl<A: Authenticator> HttpAuthenticator for HttpAdapter<A> {
    async fn authenticate(
        &self,
        request: &HttpAuthContext<'_>,
    ) -> Result<GatewayPrincipal, AuthenticationError> {
        self.authenticator
            .authenticate((self.extract)(request)?)
            .await
    }
}

pub(crate) struct HttpAuthState {
    authenticator: Option<Box<dyn HttpAuthenticator>>,
    challenge: HeaderValue,
    pub(super) authenticator_name: &'static str,
    pub(super) scheme: HeaderName,
}

impl<C> HttpScheme<C> {
    /// Use an empty string for schemes without challenge parameters.
    pub const fn new(name: &'static str, parameters: &'static str, extract: Extractor<C>) -> Self {
        Self {
            name,
            parameters,
            extract,
        }
    }

    pub(crate) fn bind<A: Authenticator<Credential = C> + 'static>(
        self,
        authenticator: A,
    ) -> Result<HttpAuthState, ConfigError> {
        let adapter = HttpAdapter {
            extract: self.extract,
            authenticator,
        };
        self.build(A::NAME, Some(Box::new(adapter)))
    }

    fn build(
        &self,
        authenticator_name: &'static str,
        authenticator: Option<Box<dyn HttpAuthenticator>>,
    ) -> Result<HttpAuthState, ConfigError> {
        let scheme = self.name;
        let parameters = self.parameters;
        let invalid = || ConfigError::invalid("invalid HTTP authentication challenge");
        // Auth schemes and header names share the HTTP token grammar.
        let name = HeaderName::from_bytes(scheme.as_bytes()).map_err(|_| invalid())?;
        if !parameters.bytes().all(|b| (b' '..=b'~').contains(&b)) {
            return Err(invalid());
        }
        let challenge = if parameters.is_empty() {
            HeaderValue::from_str(scheme)
        } else {
            HeaderValue::from_str(&format!("{scheme} {parameters}"))
        }
        .map_err(|_| invalid())?;
        Ok(HttpAuthState {
            authenticator,
            challenge,
            authenticator_name,
            scheme: name,
        })
    }
}

impl HttpAuthState {
    pub(crate) fn trust() -> Result<Self, ConfigError> {
        basic().build(TRUST_MODE, None)
    }

    fn select<'a>(schemes: &'a [Self], context: &HttpAuthContext<'_>) -> Option<&'a Self> {
        // A standalone plugin may extract credentials from other request metadata.
        if let [only] = schemes {
            return Some(only);
        }
        // The scheme alone can select a plugin that reads credentials from another header.
        let authorization = context.authorization?.as_bytes();
        let name = authorization.split(|&b| b == b' ').next()?;
        schemes
            .iter()
            .find(|auth| auth.scheme.as_str().as_bytes().eq_ignore_ascii_case(name))
    }

    pub(super) fn is_trust(&self) -> bool {
        self.authenticator.is_none()
    }

    async fn authenticate(
        &self,
        context: HttpAuthContext<'_>,
    ) -> Result<GatewayPrincipal, AuthenticationError> {
        if let Some(authenticator) = &self.authenticator {
            return authenticator.authenticate(&context).await;
        }
        match context.authorization {
            None => Ok(GatewayPrincipal::anonymous()),
            Some(_) => context.parse_basic(|name, _| GatewayPrincipal::unverified(name)),
        }
    }
}

/// Checks credentials before the route group's concurrency limit or any body reads.
pub(super) async fn authenticate(
    State(auth): State<Arc<[HttpAuthState]>>,
    mut request: Request,
    next: Next,
) -> Response {
    let result = match HttpAuthContext::try_from(&request) {
        Ok(context) => match HttpAuthState::select(&auth, &context) {
            Some(selected) => selected.authenticate(context).await,
            None => Err(AuthenticationError::Unauthenticated),
        },
        Err(error) => Err(error),
    };
    let mut response = match result {
        Ok(principal) => {
            request.headers_mut().remove(header::AUTHORIZATION);
            if let Some(caller) = request.extensions().get::<LoggedCaller>() {
                let _ = caller.set(principal.clone());
            }
            request.extensions_mut().insert(principal);
            next.run(request).await
        }
        Err(error) => error_response(&error.into(), &request_id(&request)),
    };
    if response.status() == StatusCode::UNAUTHORIZED {
        for scheme in auth.iter() {
            response
                .headers_mut()
                .append(header::WWW_AUTHENTICATE, scheme.challenge.clone());
        }
    }
    response
}

impl From<AuthenticationError> for GatewayError {
    fn from(error: AuthenticationError) -> Self {
        match error {
            AuthenticationError::Unauthenticated => Self::unauthenticated("authentication failed"),
            AuthenticationError::Forbidden => Self::unauthorized("access denied"),
            AuthenticationError::ResourceExhausted => {
                Self::resource_exhausted("too many authentication requests")
            }
            AuthenticationError::Unavailable => Self::unavailable("authenticator unavailable"),
            AuthenticationError::Internal => Self::internal("authentication failed internally"),
        }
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

    #[test]
    fn basic_credentials_require_both_fields_and_preserve_password_colons() {
        let parse = |raw| HttpAuthContext::try_from(&request(&[basic(raw)]))?.basic_credentials();
        let credentials = parse("alice:p:a:ss").unwrap();
        assert_eq!(credentials.username.as_ref(), "alice");
        assert_eq!(credentials.password.expose(), "p:a:ss");
        for raw in [":secret", "alice:", "alice"] {
            assert_eq!(
                parse(raw).unwrap_err(),
                AuthenticationError::Unauthenticated
            );
        }
    }

    #[test]
    fn bearer_token_requires_one_well_formed_credential() {
        let parse = |values: &[String]| HttpAuthContext::try_from(&request(values))?.bearer_token();
        assert_eq!(
            parse(&["bEaReR  a.b_-+/==".into()]).unwrap().expose(),
            "a.b_-+/=="
        );
        for values in [
            vec![],
            vec!["Bearer a.b_-+/==".into(), "Bearer other".into()],
            vec!["Bearer ".into()],
            vec!["Bearer a b".into()],
            vec!["Bearer a=b".into()],
            vec!["Bearer =".into()],
            vec![basic("alice:secret")],
        ] {
            assert_eq!(parse(&values), Err(AuthenticationError::Unauthenticated));
        }
    }

    #[tokio::test]
    async fn trust_accepts_only_well_formed_optional_basic_credentials() {
        let trust = HttpAuthState::trust().unwrap();
        let verify = async |values: &[String]| {
            let request = request(values);
            trust
                .authenticate(HttpAuthContext::try_from(&request)?)
                .await
        };

        for (raw, name, anonymous) in [
            (None, "anonymous", true),
            (Some(":ignored"), "anonymous", true),
            (Some("anonymous:ignored"), "anonymous", false),
            (Some("alice:ignored"), "alice", false),
        ] {
            let caller = verify(raw.map(basic).as_slice()).await.unwrap();
            assert_eq!(caller.name(), name);
            assert_eq!(caller.is_anonymous(), anonymous);
            assert!(caller.verified_name().is_none());
        }
        for values in [
            vec![basic("a:x"), basic("b:y")],
            vec!["Bearer secret".into()],
            vec!["Basic !!!".into()],
            vec![basic("no-colon")],
            vec![basic("alice:bad\npassword")],
            vec![basic(&format!("{}:x", "a".repeat(257)))],
            vec![basic(&format!("a:{}", "x".repeat(MAX_AUTHORIZATION_BYTES)))],
            vec![format!("Basic {}", STANDARD.encode([0xff, b':', b'x']))],
        ] {
            assert_eq!(
                verify(&values).await,
                Err(AuthenticationError::Unauthenticated)
            );
        }
    }
}
