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

//! HTTP and process helpers shared by the gateway test suites.
//!
//! The suites differ only in what serves the requests — an in-process gateway, the compiled binary, or the
//! binary alongside a dockerized Fluss cluster — so the client side and the process handling live here once.

// Each test binary uses a different subset of these helpers.
#![allow(dead_code)]

use base64::{Engine, engine::general_purpose::STANDARD};
use fluss_gateway::config::GatewayConfig;
use fluss_gateway::lifecycle::RunningGateway;
use reqwest::header::{AUTHORIZATION, HeaderMap};
use serde_json::Value;
use std::io::Write;
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

/// A thin REST client bound to one gateway base URL.
pub struct Api {
    client: reqwest::Client,
    base: String,
}

impl Api {
    /// Creates a test client bound to `base_url`.
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            base: base_url.into(),
        }
    }

    pub fn basic_auth(&self, username: &str, password: &str) -> Self {
        self.auth("Basic", &STANDARD.encode(format!("{username}:{password}")))
    }

    pub fn auth(&self, scheme: &str, credentials: &str) -> Self {
        let value = format!("{scheme} {credentials}").parse().unwrap();
        let headers = HeaderMap::from_iter([(AUTHORIZATION, value)]);
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .unwrap();
        Self {
            client,
            base: self.base.clone(),
        }
    }

    pub fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client.request(method, self.url(path))
    }

    /// Resolves one absolute request URL against the configured base URL.
    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// Sends a GET request and returns the raw response.
    pub async fn get(&self, path: &str) -> reqwest::Response {
        self.client
            .get(self.url(path))
            .send()
            .await
            .expect("GET request")
    }

    /// GET expecting 200, returning the parsed body.
    pub async fn get_ok(&self, path: &str) -> Value {
        let response = self.get(path).await;
        assert_eq!(response.status(), 200, "GET {path}");
        response.json().await.expect("JSON body")
    }

    pub async fn post(&self, path: &str, body: &Value) -> (u16, Option<String>, Value) {
        self.send(self.client.post(self.url(path)).json(body), path)
            .await
    }

    /// Sends an already-encoded JSON body and returns the raw response.
    pub async fn post_json_text(&self, path: &str, body: &str) -> reqwest::Response {
        self.client
            .post(self.url(path))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .expect("POST request")
    }

    /// POSTs an already-encoded JSON body and returns its successful JSON response.
    pub async fn post_json_text_ok(&self, path: &str, body: &str) -> Value {
        let response = self.post_json_text(path, body).await;
        let status = response.status();
        let payload: Value = response.json().await.expect("JSON body");
        assert!(
            status.is_success(),
            "POST {path} answered {status}: {payload}"
        );
        payload
    }

    pub async fn patch(&self, path: &str, body: &Value) -> (u16, Option<String>, Value) {
        self.send(self.client.patch(self.url(path)).json(body), path)
            .await
    }

    pub async fn delete(&self, path: &str) -> u16 {
        self.send(self.client.delete(self.url(path)), path).await.0
    }

    pub async fn post_created(&self, path: &str, body: &Value) -> (String, Value) {
        let (status, location, answered) = self.post(path, body).await;
        assert_eq!(status, 201, "POST {path}: {answered}");
        (
            location.unwrap_or_else(|| panic!("POST {path} answers a Location header")),
            answered,
        )
    }

    /// Reports an empty body as JSON null in test results.
    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        path: &str,
    ) -> (u16, Option<String>, Value) {
        let response = request.send().await.expect("request");
        let status = response.status().as_u16();
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .map(|value| {
                value
                    .to_str()
                    .unwrap_or_else(|_| panic!("{path} answers an ASCII Location"))
                    .to_string()
            });
        let bytes = response.bytes().await.expect("response body");
        let body = if bytes.is_empty() {
            Value::Null
        } else {
            Value::Object(
                serde_json::from_slice(&bytes)
                    .unwrap_or_else(|error| panic!("{path} answers a JSON object: {error}")),
            )
        };
        (status, location, body)
    }
}

/// Starts an in-process gateway over `lifecycle::start` with an ephemeral port and no metrics listener.
pub async fn start_gateway() -> RunningGateway {
    start(false).await
}

/// Starts an in-process gateway with the Prometheus listener bound to an ephemeral port.
pub async fn start_gateway_with_metrics() -> RunningGateway {
    let mut config = gateway_config(true);
    config.server.gateway_id = Some("gateway-production".to_string());
    config.server.instance_id = Some("gateway-1".to_string());
    config.server.host = Some("192.0.2.10".to_string());
    fluss_gateway::lifecycle::start(config)
        .await
        .expect("gateway starts")
}

async fn start(metrics: bool) -> RunningGateway {
    fluss_gateway::lifecycle::start(gateway_config(metrics))
        .await
        .expect("gateway starts")
}

pub fn gateway_config(metrics: bool) -> GatewayConfig {
    let mut config = GatewayConfig::default();
    config.server.rest.bind_address = "127.0.0.1:0".parse().expect("valid");
    config.server.metrics.enabled = metrics;
    config.server.metrics.bind_address = "127.0.0.1:0".parse().expect("valid");
    config
}

/// A command that runs the compiled gateway executable, so the suites exercise CLI parsing, configuration
/// loading, logging setup, and the production lifecycle exactly as an operator would.
pub fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_fluss-gateway"))
}

/// Polls `url` until it answers 200 or the deadline passes.
///
/// Async on purpose, and the only variant: `reqwest::blocking` panics with "Cannot drop a runtime in a
/// context where blocking is not allowed" when it is called from inside a tokio context, so a synchronous
/// helper is a trap for any suite that later becomes a `#[tokio::test]`.
pub async fn await_http_ok(url: &str, deadline: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < deadline {
        if reqwest::get(url)
            .await
            .is_ok_and(|response| response.status() == 200)
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Writes a `gateway.yaml` that serves REST on `port` with the metrics listener off.
pub fn write_config(dir: &tempfile::TempDir, port: u16, settings: &str) -> std::path::PathBuf {
    let path = dir.path().join("gateway.yaml");
    let mut file = std::fs::File::create(&path).expect("config file");
    writeln!(file, "gateway.rest.listen: 127.0.0.1:{port}").expect("write");
    writeln!(file, "gateway.metrics.enabled: false\n{settings}").expect("write");
    path
}

/// A port that was free a moment ago; the gateway binds it as a real listener afterwards.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

/// Kills the child on drop so a failing assertion never leaks a running gateway that could hold its port
/// into later tests.
pub struct ChildGuard(pub Child);

impl ChildGuard {
    /// Asks the gateway to shut down the way an orchestrator would.
    pub fn send_sigterm(&self) {
        // SAFETY: kill(2) with a live child pid owned by this test.
        unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) };
    }

    /// Waits for the process to exit, failing the test if it outlasts `within`.
    pub async fn wait_for_exit(&mut self, within: Duration) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().expect("wait") {
                return status;
            }
            assert!(
                start.elapsed() < within,
                "the gateway exited within {within:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
