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

use super::{error_response, request_id};
use crate::auth::{
    AuthenticationError, Authenticator, Credential, MAX_CREDENTIAL_BYTES, valid_principal,
};
use crate::config::{AuthenticationMode, Secret, SecurityConfig};
use crate::error::GatewayError;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderName, HeaderValue, header};
use axum::middleware::Next;
use axum::response::Response;
use axum::{Router, middleware};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::sync::Arc;

pub struct HttpAuthentication {
    mode: AuthenticationMode,
    authenticator: Arc<dyn Authenticator>,
}

pub(crate) fn validate_config(
    config: &SecurityConfig,
    mode: AuthenticationMode,
    loopback: bool,
) -> Result<(), String> {
    if mode == AuthenticationMode::Password && !loopback && !config.allow_insecure_transport {
        return Err("gateway.security.allow-insecure-transport must be true for credential authentication on a non-loopback plaintext listener".into());
    }
    Ok(())
}

impl HttpAuthentication {
    pub fn new(mode: AuthenticationMode, authenticator: Arc<dyn Authenticator>) -> Arc<Self> {
        Arc::new(Self {
            mode,
            authenticator,
        })
    }

    fn extract(&self, request: &Request) -> Result<Credential, AuthenticationError> {
        let authorization = single_header(request.headers(), &header::AUTHORIZATION)?;
        let Some(value) = authorization else {
            return if self.mode == AuthenticationMode::Trust {
                Ok(Credential::Trust { username: None })
            } else {
                Err(AuthenticationError::Unauthenticated)
            };
        };
        let (scheme, value) = value
            .split_once(' ')
            .ok_or(AuthenticationError::Unauthenticated)?;
        let value = value.trim_start_matches(' ');
        if scheme.eq_ignore_ascii_case("basic") {
            let decoded = STANDARD
                .decode(value)
                .map_err(|_| AuthenticationError::Unauthenticated)?;
            let decoded =
                std::str::from_utf8(&decoded).map_err(|_| AuthenticationError::Unauthenticated)?;
            let (username, password) = decoded
                .split_once(':')
                .ok_or(AuthenticationError::Unauthenticated)?;
            if !(valid_principal(username)
                || (username.is_empty() && self.mode == AuthenticationMode::Trust))
                || password.chars().any(char::is_control)
            {
                return Err(AuthenticationError::Unauthenticated);
            }
            return if self.mode == AuthenticationMode::Trust {
                Ok(Credential::Trust {
                    username: Some(username.to_owned()),
                })
            } else {
                Ok(Credential::Password {
                    username: username.to_owned(),
                    password: Secret::new(password),
                })
            };
        }
        Err(AuthenticationError::Unauthenticated)
    }

    fn failure(&self, error: AuthenticationError, request: &Request) -> Response {
        let mapped = match error {
            AuthenticationError::Unauthenticated => {
                GatewayError::unauthenticated("authentication failed")
            }
            AuthenticationError::Forbidden => {
                GatewayError::unauthorized("authentication policy rejected the request")
            }
            AuthenticationError::ResourceExhausted => {
                GatewayError::resource_exhausted("too many authentication verifications")
            }
            AuthenticationError::Internal => {
                GatewayError::internal("authentication failed internally")
            }
            AuthenticationError::Unavailable => {
                GatewayError::unavailable("authentication provider unavailable")
            }
        };
        let mut response = error_response(&mapped, &request_id(request));
        if error == AuthenticationError::Unauthenticated {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Basic realm=\"fluss-gateway\", charset=\"UTF-8\""),
            );
        }
        response
    }

    async fn authenticate(&self, mut request: Request, next: Next) -> Response {
        let credential = match self.extract(&request) {
            Ok(credential) => credential,
            Err(error) => return self.failure(error, &request),
        };
        match self.authenticator.authenticate(credential).await {
            Ok(principal)
                if valid_principal(principal.name())
                    || (self.mode == AuthenticationMode::Trust
                        && principal.name() == "anonymous") =>
            {
                request.headers_mut().remove(header::AUTHORIZATION);
                request.extensions_mut().insert(principal);
                next.run(request).await
            }
            Ok(_) => self.failure(AuthenticationError::Internal, &request),
            Err(error) => self.failure(error, &request),
        }
    }

    pub(crate) fn describe(&self, document: &mut Value) {
        let scheme = match self.mode {
            AuthenticationMode::Trust => {
                json!({"type":"http", "scheme":"basic", "description":"Optional username in trust mode. Missing or empty username uses an anonymous identity; passwords are not verified."})
            }
            AuthenticationMode::Password => json!({"type":"http", "scheme":"basic"}),
        };
        document["components"]["securitySchemes"]["basicAuth"] = scheme;
        let requirement = json!({"basicAuth": []});
        document["security"] = if self.mode == AuthenticationMode::Trust {
            json!([{}, requirement])
        } else {
            json!([requirement])
        };
        document["components"]["responses"]["AuthenticationFailed"] = json!({
            "description":"Authentication failed",
            "headers":{"WWW-Authenticate":{
                "description":"Challenge for the configured authentication scheme",
                "schema":{"type":"string"}
            }},
            "content":{"application/json":{"schema":{"$ref":"#/components/schemas/ErrorEnvelope"}}}
        });
        for (path, item) in document["paths"].as_object_mut().expect("OpenAPI paths") {
            for (method, operation) in item.as_object_mut().expect("path item") {
                if !["get", "post", "put", "patch", "delete", "head", "options"]
                    .contains(&method.as_str())
                {
                    continue;
                }
                if path == "/health" || path == "/ready" {
                    operation["security"] = json!([]);
                    continue;
                }
                if operation["responses"].get("401").is_none() {
                    operation["responses"]["401"] =
                        json!({"$ref":"#/components/responses/AuthenticationFailed"});
                }
                for (code, description) in [
                    (
                        "403",
                        "The caller is forbidden by Gateway policy or by Fluss ACLs.",
                    ),
                    ("429", "Authentication capacity is exhausted."),
                    ("500", "An internal authentication error occurred."),
                    ("503", "The authentication provider is unavailable."),
                ] {
                    if operation["responses"].get(code).is_none() {
                        operation["responses"][code] = json!({
                            "description": description,
                            "content":{"application/json":{"schema":{"$ref":"#/components/schemas/ErrorEnvelope"}}}
                        });
                    }
                }
            }
        }
    }
}

fn single_header<'a>(
    headers: &'a HeaderMap,
    name: &HeaderName,
) -> Result<Option<&'a str>, AuthenticationError> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() || value.as_bytes().len() > MAX_CREDENTIAL_BYTES {
        return Err(AuthenticationError::Unauthenticated);
    }
    std::str::from_utf8(value.as_bytes())
        .map(Some)
        .map_err(|_| AuthenticationError::Unauthenticated)
}

pub(crate) fn apply(router: Router, binding: Arc<HttpAuthentication>) -> Router {
    router
        .route_layer(middleware::from_fn(move |request: Request, next: Next| {
            let binding = binding.clone();
            async move { binding.authenticate(request, next).await }
        }))
        .method_not_allowed_fallback(|| async { axum::http::StatusCode::METHOD_NOT_ALLOWED })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Authenticator;
    use crate::backend::context::Principal;
    use crate::backend::fake::FakeFlussBackend;
    use crate::protocol::rest::{build_router, test_support};
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{Method, StatusCode};
    use http_body_util::BodyExt;
    use std::collections::BTreeMap;
    use std::time::Duration;
    use tower::ServiceExt;

    fn config(mode: AuthenticationMode) -> SecurityConfig {
        SecurityConfig {
            authentication: match mode {
                AuthenticationMode::Trust => "trust",
                AuthenticationMode::Password => "password",
            }
            .into(),
            users: Some(Secret::new("alice:private-secret")),
            ..Default::default()
        }
    }

    fn app(config: &SecurityConfig) -> (Router, Arc<FakeFlussBackend>) {
        let backend = Arc::new(FakeFlussBackend::new());
        let mut state = test_support::state_with_backend(backend.clone());
        state.authentication = HttpAuthentication::new(
            crate::auth::builtin_mode(&config.authentication).unwrap(),
            crate::auth::build(config).unwrap(),
        );
        state.readiness.set_serving();
        (build_router(state, &test_support::test_options()), backend)
    }

    fn basic(username: &str, password: &str) -> String {
        format!(
            "Basic {}",
            STANDARD.encode(format!("{username}:{password}"))
        )
    }

    fn request(value: Option<&str>) -> Request {
        let mut builder = Request::builder().uri("/v1/clusters/default/databases");
        if let Some(value) = value {
            builder = builder.header(header::AUTHORIZATION, value);
        }
        builder.body(Body::empty()).unwrap()
    }

    async fn json(response: Response) -> Value {
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
    }

    #[tokio::test]
    async fn trust_keeps_anonymous_requests_and_named_principals() {
        let (app, backend) = app(&config(AuthenticationMode::Trust));
        for (credential, name) in [
            (None, "anonymous"),
            (Some(basic("", "ignored")), "anonymous"),
            (Some(basic("alice", "ignored")), "alice"),
        ] {
            assert_eq!(
                app.clone()
                    .oneshot(request(credential.as_deref()))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
            let contexts = backend.contexts();
            let principal = contexts.last().unwrap().principal().unwrap();
            assert_eq!(principal.name(), name);
        }
        for name in ["anonymous", " anonymous "] {
            assert_eq!(
                app.clone()
                    .oneshot(request(Some(&basic(name, "ignored"))))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }
    }

    #[tokio::test]
    async fn password_rejects_before_backend_and_issues_basic_challenge() {
        let (app, backend) = app(&config(AuthenticationMode::Password));
        let wrong = basic("alice", "wrong");
        for value in [
            None,
            Some("invalid"),
            Some("Bearer wrong"),
            Some(wrong.as_str()),
        ] {
            let response = app.clone().oneshot(request(value)).await.unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(
                response.headers()[header::WWW_AUTHENTICATE],
                "Basic realm=\"fluss-gateway\", charset=\"UTF-8\""
            );
            let body = json(response).await;
            assert_eq!(body["error"]["code"], "unauthenticated");
            assert!(!body.to_string().contains("private-secret"));
        }
        assert!(backend.contexts().is_empty());
        assert_eq!(
            app.oneshot(request(Some(&basic("alice", "private-secret"))))
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(backend.contexts()[0].principal().unwrap().name(), "alice");
    }

    #[tokio::test]
    async fn malformed_basic_and_duplicate_authorization_do_not_fall_back_to_anonymous() {
        let (app, backend) = app(&config(AuthenticationMode::Trust));
        for value in [
            "Basic !!!".into(),
            format!("Basic {}", STANDARD.encode("no-colon")),
            basic(&"x".repeat(257), "x"),
            basic("alice", &"x".repeat(MAX_CREDENTIAL_BYTES)),
        ] {
            assert_eq!(
                app.clone()
                    .oneshot(request(Some(&value)))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let mut duplicate = request(Some(&basic("alice", "ignored")));
        duplicate.headers_mut().append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Basic Yjpj"),
        );
        assert_eq!(
            app.oneshot(duplicate).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert!(backend.contexts().is_empty());
    }

    #[tokio::test]
    async fn protected_routes_require_authentication_but_probes_do_not() {
        let backend = Arc::new(FakeFlussBackend::new());
        let mut state = test_support::state_with_backend(backend.clone());
        let config = config(AuthenticationMode::Password);
        state.authentication = HttpAuthentication::new(
            AuthenticationMode::Password,
            crate::auth::build(&config).unwrap(),
        );
        state.readiness.set_serving();
        let document = state.openapi.clone();
        let app = build_router(state, &test_support::test_options());
        for (path, item) in document.get().unwrap()["paths"].as_object().unwrap() {
            let uri = path
                .split('/')
                .map(|part| {
                    if part == "{cluster}" {
                        "default"
                    } else if part.starts_with('{') {
                        "fixture"
                    } else {
                        part
                    }
                })
                .collect::<Vec<_>>()
                .join("/");
            for method in item
                .as_object()
                .unwrap()
                .keys()
                .filter(|m| ["get", "post", "delete", "patch", "put"].contains(&m.as_str()))
            {
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method(Method::from_bytes(method.to_uppercase().as_bytes()).unwrap())
                            .uri(&uri)
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let expected = if path == "/health" || path == "/ready" {
                    200
                } else {
                    401
                };
                assert_eq!(response.status().as_u16(), expected, "{method} {path}");
            }
        }
        assert!(backend.contexts().is_empty());
    }

    #[test]
    fn config_rejects_insecure_password_transport() {
        for (address, allow_insecure_transport, valid) in [
            ("[::ffff:127.0.0.1]:0", false, true),
            ("0.0.0.0:0", false, false),
            ("0.0.0.0:0", true, true),
        ] {
            let mut gateway = crate::config::GatewayConfig {
                security: SecurityConfig {
                    allow_insecure_transport,
                    ..config(AuthenticationMode::Password)
                },
                ..Default::default()
            };
            gateway.server.rest.bind_address = address.parse().unwrap();
            assert_eq!(gateway.validate().is_ok(), valid, "{address}");
        }
    }

    struct TestAuthenticator;

    #[async_trait]
    impl Authenticator for TestAuthenticator {
        async fn authenticate(
            &self,
            credential: Credential,
        ) -> Result<Principal, AuthenticationError> {
            let Credential::Password { password, .. } = credential else {
                unreachable!()
            };
            match password.expose() {
                "reject" => Err(AuthenticationError::Unauthenticated),
                "forbidden" => Err(AuthenticationError::Forbidden),
                "busy" => Err(AuthenticationError::ResourceExhausted),
                "fail" => Err(AuthenticationError::Internal),
                "wait" => std::future::pending().await,
                _ => Ok(Principal::new("plugin-user", BTreeMap::new())),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn injected_authenticator_uses_the_same_router_and_deadline() {
        let backend = Arc::new(FakeFlussBackend::new());
        let mut state = test_support::state_with_backend(backend.clone());
        state.authentication =
            HttpAuthentication::new(AuthenticationMode::Password, Arc::new(TestAuthenticator));
        state.readiness.set_serving();
        let mut options = test_support::test_options();
        options.request_timeout = Duration::from_millis(30);
        let app = build_router(state, &options);
        for (password, status) in [
            ("ok", 200),
            ("reject", 401),
            ("forbidden", 403),
            ("busy", 429),
            ("fail", 500),
            ("wait", 504),
        ] {
            let response = app
                .clone()
                .oneshot(request(Some(&basic("alice", password))))
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), status);
            if status == 429 {
                assert!(response.headers().contains_key(header::RETRY_AFTER));
            }
        }
        assert_eq!(backend.contexts().len(), 1);
        assert_eq!(
            backend.contexts()[0].principal().unwrap().name(),
            "plugin-user"
        );
    }

    #[test]
    fn openapi_declares_the_selected_mode() {
        for mode in [AuthenticationMode::Trust, AuthenticationMode::Password] {
            let config = config(mode);
            let authentication =
                HttpAuthentication::new(mode, crate::auth::build(&config).unwrap());
            let mut state = test_support::test_state();
            state.authentication = authentication.clone();
            let document = state.openapi.clone();
            let _app = build_router(state, &test_support::test_options());
            let doc = document.get().unwrap();
            for path in ["/health", "/ready"] {
                assert_eq!(doc["paths"][path]["get"]["security"], json!([]));
                assert!(doc["paths"][path]["get"]["responses"].get("401").is_none());
                assert!(doc["paths"][path]["get"]["responses"].get("403").is_none());
            }
            for path in ["/v1/clusters", "/v1/clusters/{cluster}/databases"] {
                for code in ["401", "403", "429", "500", "503"] {
                    assert!(
                        doc["paths"][path]["get"]["responses"][code].is_object(),
                        "{path}: {code}"
                    );
                }
                assert_eq!(
                    doc["paths"][path]["get"]["responses"]["403"]["description"],
                    "The caller is forbidden by Gateway policy or by Fluss ACLs."
                );
            }
            let metadata = &doc["paths"]["/v1/clusters/{cluster}/databases"]["get"]["responses"];
            assert_eq!(
                metadata["429"]["description"],
                "Metadata concurrency limit exceeded"
            );
            let schemes = doc["components"]["securitySchemes"].as_object().unwrap();
            assert_eq!(schemes.len(), 1);
            assert_eq!(schemes["basicAuth"]["type"], "http");
            assert_eq!(schemes["basicAuth"]["scheme"], "basic");
            assert_eq!(
                doc["security"],
                if mode == AuthenticationMode::Trust {
                    json!([{}, {"basicAuth": []}])
                } else {
                    json!([{"basicAuth": []}])
                }
            );
            assert_eq!(
                doc["paths"]["/v1/clusters"]["get"]["responses"]["401"]["$ref"],
                "#/components/responses/AuthenticationFailed"
            );
            assert!(
                doc["components"]["responses"]["AuthenticationFailed"]["headers"]["WWW-Authenticate"]
                    .is_object()
            );
            let mut preserved = doc.clone();
            let policy = json!({
                "description": "Endpoint-specific access policy",
                "headers": {"X-Policy": {"schema": {"type": "string"}}}
            });
            preserved["paths"]["/v1/clusters/{cluster}/databases"]["get"]["responses"]["403"] =
                policy.clone();
            authentication.describe(&mut preserved);
            assert_eq!(
                preserved["paths"]["/v1/clusters/{cluster}/databases"]["get"]["responses"]["403"],
                policy
            );
            let once = preserved.clone();
            authentication.describe(&mut preserved);
            assert_eq!(preserved, once);
        }
    }
}
