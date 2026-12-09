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
//! Exercises the same public surface that an independently compiled distribution uses.

use async_trait::async_trait;
use fluss_gateway::GatewayBuilder;
use fluss_gateway::auth::{
    AuthInitError, AuthenticationError, Authenticator, Credential, Principal,
};
use fluss_gateway::config::{CliOverrides, GatewayConfig, Secret};
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct TestAuthenticator;

#[async_trait]
impl Authenticator for TestAuthenticator {
    async fn authenticate(&self, credential: Credential) -> Result<Principal, AuthenticationError> {
        let Credential::Password { username, password } = credential else {
            return Err(AuthenticationError::Unauthenticated);
        };
        match (username.as_str(), password.expose()) {
            ("reader", "valid") => Ok(Principal::new("catalog-reader", BTreeMap::new())),
            ("reader", "offline") => Err(AuthenticationError::Unavailable),
            _ => Err(AuthenticationError::Unauthenticated),
        }
    }
}

fn unused() -> Result<TestAuthenticator, AuthInitError> {
    panic!("unselected provider was initialized")
}

#[tokio::test]
async fn a_registered_provider_serves_authenticated_requests_from_a_shared_instance() {
    let calls = Arc::new(AtomicUsize::new(0));
    let factory_calls = calls.clone();
    let builder = GatewayBuilder::new()
        .register_authenticator("test-provider", move || {
            factory_calls.fetch_add(1, Ordering::Relaxed);
            Ok(TestAuthenticator)
        })
        .register_authenticator("unused", unused);
    let mut file = tempfile::NamedTempFile::new().unwrap();
    writeln!(file, "gateway.security.authentication: unused").unwrap();
    let env = BTreeMap::from([(
        "FLUSS_GATEWAY__SECURITY__AUTHENTICATION".to_string(),
        "test-provider".to_string(),
    )]);
    let mut config = builder
        .load_config(Some(file.path()), &env, &CliOverrides::default())
        .unwrap();
    config.server.rest.bind_address = "127.0.0.1:0".parse().unwrap();
    config.server.metrics.enabled = false;
    let cluster = config.clusters.get_mut("default").unwrap();
    cluster.identity_mode = fluss_gateway::config::IdentityMode::User;
    cluster.security_protocol = fluss_gateway::config::ConnectionSecurityProtocol::Sasl;
    cluster.service_account = Some("gateway".into());
    cluster.service_secret = Some(Secret::new("service-secret"));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let gateway = builder.start(config).await.unwrap();
    let url = format!("http://{}/v1/clusters", gateway.local_addr());
    let client = reqwest::Client::new();
    for (value, expected) in [
        ("valid", 200),
        ("wrong", 401),
        ("offline", 503),
        ("valid", 200),
    ] {
        let response = client
            .get(&url)
            .basic_auth("reader", Some(value))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), expected);
        if expected == 401 {
            assert_eq!(
                response.headers()["www-authenticate"],
                "Basic realm=\"fluss-gateway\", charset=\"UTF-8\""
            );
        }
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    gateway.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_registrations_and_settings_fail_before_factories_run() {
    let mut config = GatewayConfig::default();
    config.security.authentication = "test-provider".into();
    let builder = || GatewayBuilder::new().register_authenticator("test-provider", unused);
    for (invalid, detail) in [
        (GatewayBuilder::new(), "not registered"),
        (
            builder().register_authenticator("test-provider", unused),
            "already registered",
        ),
        (
            builder().register_authenticator("password", unused),
            "already registered",
        ),
        (
            builder().register_authenticator("trust", unused),
            "already registered",
        ),
        (
            builder().register_authenticator(" invalid ", unused),
            "invalid authentication provider name",
        ),
    ] {
        let err = invalid.start(config.clone()).await.err().expect(detail);
        assert!(err.to_string().contains(detail), "{err}");
    }
    config.server.rest.bind_address = "0.0.0.0:0".parse().unwrap();
    let error = builder().start(config.clone()).await.err().unwrap();
    assert!(error.to_string().contains("allow-insecure-transport"));
    config.security.allow_insecure_transport = true;
    config.security.users = Some(Secret::new("alice:local"));
    let error = builder().start(config).await.err().unwrap();
    assert!(
        error
            .to_string()
            .contains("requires built-in password authentication")
    );
}

#[tokio::test]
async fn initialization_failure_identifies_the_provider_without_exposing_private_configuration() {
    let builder = GatewayBuilder::new().register_authenticator("test-provider", || {
        Err::<TestAuthenticator, _>("sensitive factory detail".into())
    });
    let mut config = GatewayConfig::default();
    config.security.authentication = "test-provider".into();
    let error = builder.start(config).await.err().unwrap().to_string();
    assert!(error.contains("could not initialize authentication provider \"test-provider\""));
    assert!(!error.contains("sensitive factory detail"));
}
