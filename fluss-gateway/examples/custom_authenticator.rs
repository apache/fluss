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

//! Custom distribution with a single Bearer token for local testing.

use async_trait::async_trait;
use fluss_gateway::GatewayBuilder;
use fluss_gateway::auth::{AuthenticationError, GatewayPrincipal, Secret};
use fluss_gateway::lifecycle::RunError;
use fluss_gateway::protocol::rest::auth::{Challenge, HttpAuthContext, HttpAuthenticator};
use std::process::ExitCode;
use subtle::ConstantTimeEq;

struct ExampleAuthenticator {
    expected: Secret,
}

impl ExampleAuthenticator {
    fn new() -> Result<Self, RunError> {
        let token = std::env::var("EXAMPLE_BEARER_TOKEN")?;
        if token.is_empty() {
            return Err("empty example token".into());
        }
        Ok(Self {
            expected: Secret::new(token),
        })
    }
}

#[async_trait]
impl HttpAuthenticator for ExampleAuthenticator {
    fn name() -> &'static str {
        "example"
    }

    async fn authenticate(
        &self,
        request: &HttpAuthContext<'_>,
    ) -> Result<GatewayPrincipal, AuthenticationError> {
        let token = request.bearer_token()?;
        let valid = token
            .expose()
            .as_bytes()
            .ct_eq(self.expected.expose().as_bytes());
        if !bool::from(valid) {
            return Err(AuthenticationError::Unauthenticated);
        }
        GatewayPrincipal::verified("example-user")
    }

    fn challenge(&self) -> Challenge<'_> {
        Challenge {
            scheme: "Bearer",
            parameters: "",
        }
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode, RunError> {
    let gateway = GatewayBuilder::new().register_authenticator(ExampleAuthenticator::new)?;
    Ok(gateway.run_cli().await)
}
