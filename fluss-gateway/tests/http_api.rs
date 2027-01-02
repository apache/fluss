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

//! End-to-end HTTP tests over the full production wiring.
//!
//! These drive a real listener through a real HTTP client, so they exercise the lifecycle, the middleware stack,
//! and the router exactly as deployed.

mod support;

use fluss_gateway::GatewayBuilder;
use fluss_gateway::auth::{AuthenticationError, Authenticator, GatewayPrincipal, Secret};
use fluss_gateway::config::{ConfigDuration, GatewayConfig};
use fluss_gateway::lifecycle::{RunningGateway, start};
use fluss_gateway::protocol::rest::http_auth::{HttpAuthContext, HttpScheme};
use support::{Api, write_config};

fn gateway_config() -> GatewayConfig {
    let mut config = GatewayConfig::default();
    config.server.rest.bind_address = "127.0.0.1:0".parse().unwrap();
    config.server.metrics.enabled = false;
    config
}

/// One in-process gateway plus a client bound to its address.
async fn gateway(config: GatewayConfig) -> (RunningGateway, Api) {
    let gateway = start(config).await.expect("gateway starts");
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    (gateway, api)
}

async fn gateway_with_unselected_plugin(config: GatewayConfig) -> (RunningGateway, Api) {
    let gateway = GatewayBuilder::new()
        .register_authenticator(EXAMPLE, || -> Result<Directory, _> {
            panic!("unselected factory ran")
        })
        .unwrap()
        .start(config)
        .await
        .unwrap();
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    (gateway, api)
}

#[tokio::test]
async fn trust_accepts_optional_basic_credentials_without_loading_plugins() {
    let (gateway, api) = gateway_with_unselected_plugin(gateway_config()).await;
    api.get_ok("/v1/clusters").await;
    api.basic_auth("alice", "ignored")
        .get_ok("/v1/clusters")
        .await;
    let forwarded = api.auth("Bearer", "token");
    assert_eq!(forwarded.get("/v1/clusters").await.status(), 401);
    let health = forwarded.get_ok("/health").await;
    assert_eq!(health["status"], "ok");
    assert!(health["uptime_ms"].is_u64(), "{health}");
    assert_eq!(forwarded.get_ok("/ready").await["status"], "ready");

    gateway.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn password_authentication_matches_the_openapi_contract() {
    let mut config = gateway_config();
    config.security.authentication = "password".into();
    let password = "x".repeat(72);
    let hash = bcrypt::hash(&password, 4).unwrap();
    config.security.users = Some(Secret::new(format!(
        "anonymous:p:a:ss,bob:bcrypt:{hash},用户:密:码"
    )));
    let (gateway, api) = gateway_with_unselected_plugin(config).await;
    let head = api.request(reqwest::Method::HEAD, "/v1/clusters");
    assert_eq!(head.send().await.unwrap().status(), 401);
    let document = api
        .basic_auth("anonymous", "p:a:ss")
        .get_ok("/v1/openapi.json")
        .await;
    assert_eq!(document["security"], serde_json::json!([{"basicAuth": []}]));
    assert!(document["components"]["responses"]["AccessDenied"].is_object());

    for (path, item) in document["paths"].as_object().unwrap() {
        for (method, operation) in item.as_object().unwrap() {
            let Some(responses) = operation.get("responses") else {
                continue;
            };
            let method = reqwest::Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
            let response = api.request(method, path).send().await.unwrap();
            if matches!(path.as_str(), "/health" | "/ready") {
                assert_eq!(response.status(), 200, "{path}");
                continue;
            }
            assert_eq!(response.status(), 401, "{path}");
            assert_eq!(
                response.headers()["www-authenticate"],
                "Basic realm=\"fluss-gateway\", charset=\"UTF-8\""
            );
            for status in ["401", "403", "429", "500", "503"] {
                assert!(responses[status].is_object(), "{path} {status}");
            }
        }
    }

    for (user, password, expected) in [
        ("bob", password.as_str(), 200),
        ("bob", &format!("{password}x"), 401),
        ("bob", "wrong", 401),
        ("unknown", &password, 401),
        ("用户", "密:码", 200),
        ("anonymous", "wrong", 401),
        ("anonymous", "", 401),
        ("", "secret", 401),
    ] {
        let response = api.basic_auth(user, password).get("/v1/clusters").await;
        assert_eq!(response.status(), expected);
        let body = response.text().await.unwrap();
        assert!(password.is_empty() || !body.contains(password));
    }

    gateway.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn an_unknown_route_returns_the_shared_error_envelope() {
    let (gateway, api) = gateway(gateway_config()).await;

    let response = api.get("/v1/nope").await;
    assert_eq!(response.status(), 404);
    assert!(response.headers().contains_key("x-request-id"));
    let body: serde_json::Value = response.json().await.expect("JSON body");
    assert_eq!(body["error"]["code"], "not_found");
    assert!(body["error"]["request_id"].as_str().is_some());
    assert_eq!(
        body["error"].as_object().expect("error object").len(),
        3,
        "the error envelope carries code, message, and the correlating request id: {body}"
    );

    gateway.shutdown().await.expect("clean shutdown");
}

/// The duration families are exported as Prometheus histograms, which aggregate across gateway instances.
/// Without explicit buckets the exporter emits pre-computed summary quantiles instead, which do not.
#[tokio::test]
async fn metrics_endpoint_exports_histograms_and_gateway_identity() {
    let mut config = gateway_config();
    config.server.metrics.enabled = true;
    config.server.metrics.bind_address = config.server.rest.bind_address;
    config.server.gateway_id = Some("gateway-production".into());
    config.server.instance_id = Some("gateway-1".into());
    config.server.host = Some("192.0.2.10".into());
    let (gateway, api) = gateway(config).await;
    let metrics_address = gateway
        .metrics_addr()
        .expect("the metrics listener is bound");

    api.get_ok("/health").await;
    metrics::counter!("test_external_component_requests_total").increment(1);
    let exposition = Api::new(format!("http://{metrics_address}"))
        .get("/metrics")
        .await
        .text()
        .await
        .expect("metrics body");

    assert!(
        exposition.contains("# TYPE fluss_gateway_rest_request_duration_seconds histogram"),
        "duration is a histogram: {exposition}"
    );
    assert!(
        exposition.contains("fluss_gateway_rest_request_duration_seconds_bucket"),
        "histogram buckets are exported: {exposition}"
    );
    let identity_labels = [
        "gateway_id=\"gateway-production\"",
        "instance_id=\"gateway-1\"",
        "host=\"192.0.2.10\"",
    ];
    let samples = exposition
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect::<Vec<_>>();
    assert!(
        samples
            .iter()
            .any(|line| line.starts_with("test_external_component_requests_total")),
        "external component metric is exported: {exposition}"
    );
    for sample in samples {
        for label in identity_labels {
            assert!(sample.contains(label), "missing {label}: {sample}");
        }
    }

    gateway.shutdown().await.expect("clean shutdown");
}

/// A request whose declared body exceeds the configured limit answers 413 with the shared envelope.
///
/// Sent as a raw HTTP request that never writes the body: the gateway answers 413 (never 429)
/// before any payload exists, and reading instead of writing avoids racing the early close.
#[tokio::test]
async fn an_oversized_body_is_rejected_with_413_and_never_429() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let gateway = start(gateway_config()).await.unwrap();
    let address = gateway.local_addr();

    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let request = format!(
        "POST /v1/openapi.json HTTP/1.1\r\n\
         Host: {address}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         \r\n",
        64 * 1024 * 1024
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("send headers");

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("read response");
    let response = String::from_utf8_lossy(&response);
    assert!(
        response.starts_with("HTTP/1.1 413"),
        "expected 413, got: {response}"
    );
    assert!(response.contains("limit_exceeded"), "got: {response}");

    gateway.shutdown().await.expect("clean shutdown");
}

/// The gateway serves while Fluss is unreachable: cluster discovery answers from configuration, the
/// process reports itself ready, and only a request that actually needs the cluster fails — with 503,
/// on the cold connection path.
///
/// This is the property that lets a gateway be deployed before, or independently of, its clusters.
#[tokio::test]
async fn metadata_discovery_serves_while_fluss_is_unreachable() {
    let mut config = gateway_config();
    // Port 1 has no listener, so every connection attempt fails fast.
    let cluster = config.clusters.get_mut("default").expect("default cluster");
    cluster.bootstrap_servers = "127.0.0.1:1".to_string();
    cluster.connect_timeout = ConfigDuration::from_millis(200);

    let (gateway, api) = gateway(config).await;

    // Discovery is a configuration echo: the ID array carries no reachability field.
    assert_eq!(
        api.get_ok("/v1/clusters").await,
        serde_json::json!({"clusters": ["default"]})
    );
    assert_eq!(api.get_ok("/ready").await["status"], "ready");

    let response = api.get("/v1/clusters/default/databases").await;
    assert_eq!(response.status(), 503);
    let body: serde_json::Value = response.json().await.expect("JSON body");
    assert_eq!(body["error"]["code"], "unavailable");
    // The failure names the operation without leaking the bootstrap address.
    let message = body["error"]["message"].as_str().expect("a message");
    assert!(!message.contains("127.0.0.1"), "{message}");

    // An unconfigured cluster is a 404 that never touches a connection.
    assert_eq!(api.get("/v1/clusters/other/databases").await.status(), 404);
    // The gateway is still serving after all of that.
    assert_eq!(api.get_ok("/ready").await["status"], "ready");

    gateway.shutdown().await.expect("clean shutdown");
}

/// A connection that never completes a request head is closed, and none of these heads negotiates
/// HTTP/2. The per-request deadline cannot defend here, as it runs only after a complete head; the
/// plain http1 builder starts its timer at connection setup, so a silent socket is covered too, and
/// the HTTP/2 preface only fails head parsing.
#[tokio::test]
async fn connections_without_a_complete_head_are_closed_and_never_upgraded() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut config = gateway_config();
    config.server.rest.header_read_timeout = ConfigDuration::from_millis(300);
    let gateway = start(config).await.unwrap();
    for (case, head) in [
        ("a silent connection", b"".as_slice()),
        ("half a request head", b"GET /heal".as_slice()),
        (
            "an HTTP/2 preface",
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".as_slice(),
        ),
    ] {
        let mut socket = tokio::net::TcpStream::connect(gateway.local_addr())
            .await
            .expect("connect");
        socket.write_all(head).await.expect("send the head");

        // Reading to EOF returns only once the server closes, so a parked connection times out.
        let mut received = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            socket.read_to_end(&mut received),
        )
        .await
        .unwrap_or_else(|_| panic!("{case} was not closed"))
        .expect("read");
        let response = String::from_utf8_lossy(&received);
        assert!(
            received.is_empty() || response.starts_with("HTTP/1.1 4"),
            "{case}: expected a close or an HTTP/1 error, got: {response}"
        );
    }

    gateway.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn draining_rejects_guarded_routes_but_keeps_health_answering() {
    let (gateway, api) = gateway(gateway_config()).await;
    gateway.begin_shutdown();
    assert_eq!(api.get("/health").await.status(), 200);
    assert_eq!(api.get("/ready").await.status(), 503);
    assert_eq!(api.get("/v1/openapi.json").await.status(), 503);
}

struct Directory;
struct DirectoryToken(Secret);

const EXAMPLE: HttpScheme<DirectoryToken> =
    HttpScheme::new("Example", r#"realm="catalog""#, directory_token);

fn directory_token(request: &HttpAuthContext<'_>) -> Result<DirectoryToken, AuthenticationError> {
    assert!(matches!(request.method.as_str(), "GET" | "POST"));
    assert!(request.uri.path().starts_with("/v1/"));
    assert!(request.peer_addr.unwrap().ip().is_loopback());
    Ok(DirectoryToken(Secret::new(request.credentials("Example")?)))
}

impl Authenticator for Directory {
    const NAME: &'static str = "directory";
    type Credential = DirectoryToken;

    async fn authenticate(
        &self,
        DirectoryToken(token): DirectoryToken,
    ) -> Result<GatewayPrincipal, AuthenticationError> {
        match token.expose() {
            "valid" => GatewayPrincipal::mapped("directory-reader", "catalog-reader"),
            "invalid" => GatewayPrincipal::verified(""),
            "denied" => Err(AuthenticationError::Forbidden),
            "busy" => Err(AuthenticationError::ResourceExhausted),
            "offline" => Err(AuthenticationError::Unavailable),
            _ => Err(AuthenticationError::Unauthenticated),
        }
    }
}

#[tokio::test]
async fn registered_authenticator_is_selected_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let file = write_config(
        &dir,
        0,
        "gateway.security.authentication: directory\n\
         gateway.cluster.default.connection.identity-mode: user\n\
         gateway.cluster.default.connection.security.protocol: sasl\n\
         gateway.cluster.default.connection.service.account: catalog-reader\n\
         gateway.cluster.default.connection.service.secret: service-secret",
    );
    let gateway = GatewayBuilder::new()
        .register_authenticator(EXAMPLE, || Ok(Directory))
        .unwrap()
        .start_from_sources(Some(&file), &Default::default(), &Default::default())
        .await
        .unwrap();
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    let caller = |credential| api.auth(EXAMPLE.name, credential);
    let document = caller("valid").get_ok("/v1/openapi.json").await;
    assert_eq!(document["security"], serde_json::json!([{"httpAuth": []}]));
    assert_eq!(
        document["components"]["securitySchemes"]["httpAuth"]["scheme"],
        "example"
    );
    let responses = &document["paths"]["/v1/clusters/{cluster}/databases"]["get"]["responses"];
    for (status, original, auth) in [
        ("429", "Metadata concurrency", "Authentication capacity"),
        ("500", "Fluss backend", "Authentication failed internally"),
        ("503", "Fluss is unavailable", "Authenticator unavailable"),
    ] {
        let description = responses[status]["description"].as_str().unwrap();
        assert!(
            description.contains(original) && description.contains(auth),
            "{status} {description}"
        );
    }
    // A verified caller cannot impersonate the Gateway service account.
    let response = caller("valid")
        .request(reqwest::Method::POST, "/v1/clusters/default/databases")
        .header("x-forwarded-for", "192.0.2.1")
        .json(&serde_json::json!({"database": "sales"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    for (client, expected) in [
        (api.auth("Bearer", "valid"), 401),
        (caller("wrong"), 401),
        (caller("denied"), 403),
        (caller("busy"), 429),
        (caller("invalid"), 500),
        (caller("offline"), 503),
        (caller("valid"), 200),
    ] {
        let response = client.get("/v1/clusters").await;
        assert_eq!(response.status(), expected);
        if matches!(expected, 429 | 503) {
            assert!(response.headers().contains_key("retry-after"));
        }
        if expected == 401 {
            assert_eq!(
                response.headers()["www-authenticate"],
                r#"Example realm="catalog""#
            );
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["error"]["code"],
                "unauthenticated"
            );
        }
    }
    gateway.shutdown().await.unwrap();
}

struct ApiKey;

fn api_key(request: &HttpAuthContext<'_>) -> Result<Secret, AuthenticationError> {
    request
        .headers
        .get("x-api-key")
        .and_then(|key| key.to_str().ok())
        .map(Secret::new)
        .ok_or(AuthenticationError::Unauthenticated)
}

impl Authenticator for ApiKey {
    const NAME: &'static str = "api-key";
    type Credential = Secret;

    async fn authenticate(&self, key: Secret) -> Result<GatewayPrincipal, AuthenticationError> {
        match key.expose() {
            "valid" => GatewayPrincipal::verified("reader"),
            _ => Err(AuthenticationError::Unauthenticated),
        }
    }
}

#[tokio::test]
async fn one_listener_routes_by_scheme_regardless_of_configuration_order() {
    for modes in ["password, directory, api-key", "api-key,directory"] {
        let mut config = gateway_config();
        config.security.authentication = modes.into();
        let has_password = modes.contains("password");
        config.security.users = has_password.then(|| Secret::new("alice:secret"));
        let gateway = GatewayBuilder::new()
            .register_authenticator(EXAMPLE, || Ok(Directory))
            .unwrap()
            .register_authenticator(HttpScheme::new("Key", "", api_key), || Ok(ApiKey))
            .unwrap()
            .start(config)
            .await
            .unwrap();
        let api = Api::new(format!("http://{}", gateway.local_addr()));
        let path = "/v1/clusters";
        let basic = api.basic_auth("alice", "secret").get(path).await;
        assert_eq!(basic.status(), if has_password { 200 } else { 401 });
        let wrong = api.basic_auth("alice", "wrong").get(path).await;
        assert_eq!(wrong.status(), 401);

        // A valid X-Api-Key must not rescue a missing, failed or ambiguous scheme.
        for (headers, expected) in [
            (&["kEy"][..], 200),
            (&[], 401),
            (&["Basic"], 401),
            (&["eXaMpLe valid"], 200),
            (&["Example"], 401),
            (&["Example wrong"], 401),
            (&["Example offline"], 503),
            (&["Bearer valid"], 401),
            (&["Key", "Example valid"], 401),
        ] {
            let mut request = api
                .request(reqwest::Method::GET, path)
                .header("x-api-key", "valid");
            for &value in headers {
                request = request.header("authorization", value);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.status(), expected, "{modes}: {headers:?}");
        }

        let document = api
            .auth("Example", "valid")
            .get_ok("/v1/openapi.json")
            .await;
        let schemes = &document["components"]["securitySchemes"];
        assert_eq!(schemes["httpAuth_directory"]["scheme"], "example");
        assert_eq!(schemes["httpAuth_api-key"]["scheme"], "key");
        if has_password {
            let response = api.get(path).await;
            assert_eq!(response.status(), 401);
            let challenges = response.headers().get_all("www-authenticate");
            assert_eq!(
                challenges.iter().collect::<Vec<_>>(),
                [
                    r#"Basic realm="fluss-gateway", charset="UTF-8""#,
                    r#"Example realm="catalog""#,
                    "Key"
                ]
            );
            assert_eq!(
                document["security"],
                serde_json::json!([
                    {"basicAuth": []}, {"httpAuth_directory": []}, {"httpAuth_api-key": []}
                ])
            );
        }
        gateway.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn rejects_conflicting_authenticators_before_initializing_plugins() {
    for (modes, expected) in [
        ("trust,directory", "trust must be used alone"),
        ("directory,trust", "trust must be used alone"),
        ("directory,directory", "duplicate authenticator"),
        ("directory,unknown", "not registered"),
        ("directory,", "empty authenticator"),
        ("directory,password", "duplicate HTTP authentication scheme"),
        ("password,directory", "duplicate HTTP authentication scheme"),
        ("directory,api-key", "duplicate HTTP authentication scheme"),
    ] {
        let mut config = gateway_config();
        config.security.authentication = modes.into();
        let scheme = if modes.contains("password") {
            config.security.users = Some(Secret::new("alice:secret"));
            HttpScheme::new("bAsIc", "", directory_token)
        } else {
            EXAMPLE
        };
        let result = GatewayBuilder::new()
            .register_authenticator(scheme, || -> Result<Directory, _> {
                panic!("invalid configuration ran the plugin factory")
            })
            .unwrap()
            .register_authenticator(HttpScheme::new("eXaMpLe", "", api_key), || Ok(ApiKey))
            .unwrap()
            .start(config)
            .await;
        let error = result.err().unwrap().to_string();
        assert!(error.contains(expected), "{modes}: {error}");
    }
}

#[tokio::test]
async fn invalid_registrations_and_initialization_errors_are_rejected() {
    let mut config = gateway_config();
    config.security.authentication = Directory::NAME.into();
    let create = || Ok(Directory);
    let registered = || {
        GatewayBuilder::new()
            .register_authenticator(EXAMPLE, create)
            .unwrap()
    };
    assert!(
        registered()
            .register_authenticator(EXAMPLE, create)
            .is_err()
    );
    assert!(GatewayBuilder::new().start(config.clone()).await.is_err());

    for (name, parameters, authenticator, expected) in [
        (
            "Example",
            "",
            Err("private details".into()),
            Directory::NAME,
        ),
        ("", "", Ok(Directory), "challenge"),
        ("bad:scheme", "", Ok(Directory), "challenge"),
        (
            "Example",
            "\r\nx-extra: injected",
            Ok(Directory),
            "challenge",
        ),
    ] {
        let scheme = HttpScheme::new(name, parameters, directory_token);
        let result = GatewayBuilder::new()
            .register_authenticator(scheme, move || authenticator)
            .unwrap()
            .start(config.clone())
            .await;
        let error = result.err().unwrap().to_string();
        assert!(
            error.contains(expected) && !error.contains("private details"),
            "{error}"
        );
    }
    config.security.users = Some(Secret::new("alice:secret"));
    assert!(registered().start(config).await.is_err());
}
