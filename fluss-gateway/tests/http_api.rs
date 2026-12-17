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

use async_trait::async_trait;
use fluss_gateway::GatewayBuilder;
use fluss_gateway::auth::{
    AuthenticationError, AuthenticationRequest, Authenticator, Principal, Secret,
};
use fluss_gateway::lifecycle::RunningGateway;
use support::{Api, start_gateway, write_config};

/// One in-process gateway plus a client bound to its address.
async fn gateway() -> (RunningGateway, Api) {
    let gateway = start_gateway().await;
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    (gateway, api)
}

#[tokio::test]
async fn health_and_ready_answer_over_the_real_listener() {
    let (gateway, api) = gateway().await;

    let health = api.get_ok("/health").await;
    assert_eq!(health["status"], "ok");
    assert!(health["uptime_ms"].is_u64(), "{health}");
    assert_eq!(api.get_ok("/ready").await["status"], "ready");

    gateway.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn password_authentication_matches_the_openapi_contract() {
    let mut config = support::gateway_config(false);
    config.security.authentication = "password".into();
    let password = "x".repeat(72);
    let hash = bcrypt::hash(&password, 4).unwrap();
    config.security.users = Some(Secret::new(format!(
        "alice:p:a:ss,bob:bcrypt:{hash},用户:密:码"
    )));
    let gateway = fluss_gateway::lifecycle::start(config).await.unwrap();
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    let document = api
        .basic_auth("alice", "p:a:ss")
        .get_ok("/v1/openapi.json")
        .await;
    assert_eq!(document["security"], serde_json::json!([{"basicAuth": []}]));
    assert_eq!(document["openapi"], "3.1.0");
    assert_eq!(document["info"]["license"]["name"], "Apache-2.0");
    assert!(document["paths"]["/health"]["get"].is_object());
    assert!(document["components"]["schemas"]["ErrorEnvelope"].is_object());

    for (path, item) in document["paths"].as_object().unwrap() {
        for (method, operation) in item.as_object().unwrap() {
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
                assert!(
                    operation["responses"][status].is_object(),
                    "{path} {status}"
                );
            }
        }
    }

    for (user, password, expected) in [
        ("bob", password.as_str(), 200),
        ("bob", &format!("{password}x"), 401),
        ("alice", "wrong", 401),
        ("bob", "wrong", 401),
        ("unknown", &password, 401),
        ("用户", "密:码", 200),
        ("alice", "", 401),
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
    let (gateway, api) = gateway().await;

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
    let gateway = support::start_gateway_with_metrics().await;
    let api = Api::new(format!("http://{}", gateway.local_addr()));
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

    let (gateway, _api) = gateway().await;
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
    use fluss_gateway::config::{ConfigDuration, GatewayConfig};

    let mut config = GatewayConfig::default();
    config.server.rest.bind_address = "127.0.0.1:0".parse().expect("valid");
    config.server.metrics.enabled = false;
    // Port 1 has no listener, so every connection attempt fails fast.
    let cluster = config.clusters.get_mut("default").expect("default cluster");
    cluster.bootstrap_servers = "127.0.0.1:1".to_string();
    cluster.connect_timeout = ConfigDuration::from_millis(200);

    let gateway = fluss_gateway::lifecycle::start(config)
        .await
        .expect("the gateway starts without Fluss");
    let api = Api::new(format!("http://{}", gateway.local_addr()));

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

/// A gateway with a short header read timeout, for the connection-level tests.
async fn short_header_timeout_gateway() -> fluss_gateway::lifecycle::RunningGateway {
    let mut config = fluss_gateway::config::GatewayConfig::default();
    config.server.rest.bind_address = "127.0.0.1:0".parse().expect("valid");
    config.server.metrics.enabled = false;
    config.server.rest.header_read_timeout =
        fluss_gateway::config::ConfigDuration::from_millis(300);
    fluss_gateway::lifecycle::start(config)
        .await
        .expect("gateway starts")
}

/// A connection that never completes a request head is closed, and none of these heads negotiates
/// HTTP/2. The per-request deadline cannot defend here, as it runs only after a complete head; the
/// plain http1 builder starts its timer at connection setup, so a silent socket is covered too, and
/// the HTTP/2 preface only fails head parsing.
#[tokio::test]
async fn connections_without_a_complete_head_are_closed_and_never_upgraded() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let gateway = short_header_timeout_gateway().await;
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
    let gateway = support::start_gateway().await;
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    gateway.begin_shutdown();
    assert_eq!(api.get("/health").await.status(), 200);
    assert_eq!(api.get("/ready").await.status(), 503);
    assert_eq!(api.get("/v1/openapi.json").await.status(), 503);
}

struct Directory(&'static str);

#[async_trait]
impl Authenticator for Directory {
    async fn authenticate(
        &self,
        request: &AuthenticationRequest<'_>,
    ) -> Result<Principal, AuthenticationError> {
        assert_eq!(request.method(), "GET");
        assert!(request.uri().path().starts_with("/v1/"));
        let authorization = request.headers().get("authorization");
        match authorization.and_then(|v| v.to_str().ok()) {
            Some("Example valid") => Principal::new("catalog-reader"),
            Some("Example invalid") => Principal::new("anonymous"),
            Some("Example denied") => Err(AuthenticationError::Forbidden),
            Some("Example busy") => Err(AuthenticationError::ResourceExhausted),
            Some("Example offline") => Err(AuthenticationError::Unavailable),
            Some("Example wait") => std::future::pending().await,
            _ => Err(AuthenticationError::Unauthenticated),
        }
    }

    fn challenge(&self) -> &'static str {
        self.0
    }
}

#[tokio::test]
async fn registered_authenticator_is_selected_by_name_before_binding() {
    const CHALLENGE: &str = "Example realm=\"catalog\"";
    let unused = || -> Result<Directory, _> { panic!("unselected factory ran") };
    let builder = || {
        GatewayBuilder::new()
            .register_authenticator("unused", unused)
            .unwrap()
    };
    for name in ["trust", "password", "unused", "", " invalid "] {
        assert!(builder().register_authenticator(name, unused).is_err());
    }

    let dir = tempfile::tempdir().unwrap();
    let file = write_config(
        &dir,
        0,
        "gateway.rest.request-timeout: 1s\n\
         gateway.cluster.default.connection.identity-mode: user\n\
         gateway.cluster.default.connection.security.protocol: sasl\n\
         gateway.cluster.default.connection.service.account: catalog-reader\n\
         gateway.cluster.default.connection.service.secret: service-secret",
    );
    let mut env = [(
        "FLUSS_GATEWAY__SECURITY__AUTHENTICATION".into(),
        "directory".into(),
    )]
    .into();
    let registered = builder()
        .register_authenticator("directory", || Ok(Directory(CHALLENGE)))
        .unwrap();
    let load = |env: &_| registered.load_config(Some(&file), env, &Default::default());
    let config = load(&env).unwrap();
    env.insert(
        "FLUSS_GATEWAY__SECURITY__USERS".into(),
        "alice:secret".into(),
    );
    assert!(load(&env).is_err());
    assert!(builder().start(config.clone()).await.is_err());

    for (provider, expected) in [
        (Err("private details".into()), "directory"),
        (Ok(Directory("")), "challenge"),
        (Ok(Directory("bad:scheme")), "challenge"),
        (Ok(Directory("Example\r\nx-extra: injected")), "challenge"),
    ] {
        let result = builder()
            .register_authenticator("directory", move || provider)
            .unwrap()
            .start(config.clone())
            .await;
        let error = result.err().unwrap().to_string();
        assert!(
            error.contains(expected) && !error.contains("private details"),
            "{error}"
        );
    }

    let gateway = registered.start(config).await.unwrap();
    let api = Api::new(format!("http://{}", gateway.local_addr()));
    let caller = |credential| api.auth("Example", credential);
    let document = caller("valid").get_ok("/v1/openapi.json").await;
    assert_eq!(document["security"], serde_json::json!([{"httpAuth": []}]));
    assert_eq!(
        document["components"]["securitySchemes"]["httpAuth"]["scheme"],
        "example"
    );
    // A verified caller cannot impersonate the Gateway service account.
    let response = caller("valid").get("/v1/clusters/default/databases").await;
    assert_eq!(response.status(), 403);
    for (credential, expected) in [
        ("valid", 200),
        ("wrong", 401),
        ("denied", 403),
        ("busy", 429),
        ("invalid", 500),
        ("offline", 503),
        ("wait", 504),
    ] {
        let response = caller(credential).get("/v1/clusters").await;
        assert_eq!(response.status(), expected, "{credential}");
        if matches!(expected, 429 | 503) {
            assert!(response.headers().contains_key("retry-after"));
        }
        if expected == 401 {
            assert_eq!(response.headers()["www-authenticate"], CHALLENGE);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["error"]["code"],
                "unauthenticated"
            );
        }
    }
    gateway.shutdown().await.unwrap();
}
