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

use crate::auth::{self, AuthInitError, Authenticator};
use crate::config::{
    self, AuthenticationMode, CliOverrides, ConfigError, GatewayConfig, SecurityConfig,
};
use crate::lifecycle::{self, RunningGateway};
use crate::observability;
use clap::Parser;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

type Factory = Box<dyn FnOnce() -> Result<Arc<dyn Authenticator>, AuthInitError> + Send>;

struct Provider {
    name: &'static str,
    create: Factory,
}

/// Builds a Gateway with the authenticators linked into this distribution.
#[derive(Default)]
pub struct GatewayBuilder {
    providers: Vec<Provider>,
}

/// Command-line arguments. Everything else is configured through the `gateway.yaml` file or the environment.
#[derive(Debug, Parser)]
#[command(
    name = "fluss-gateway",
    about = "Stateless REST gateway for Apache Fluss",
    version
)]
struct Cli {
    /// Path to the `gateway.yaml` configuration file (YAML with flat dotted keys).
    #[arg(long, value_name = "FILE")]
    config: Option<PathBuf>,

    /// Overrides `gateway.rest.listen` (e.g. `127.0.0.1:8080`).
    #[arg(long, value_name = "ADDR")]
    bind_address: Option<String>,
}

impl GatewayBuilder {
    /// Creates a builder with the built-in authentication provider.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a named password verifier. Only the selected factory is called,
    /// once before binding listeners. The resulting authenticator serves all protected routes.
    #[must_use]
    pub fn register_authenticator<A, F>(mut self, name: &'static str, create: F) -> Self
    where
        A: Authenticator + 'static,
        F: FnOnce() -> Result<A, AuthInitError> + Send + 'static,
    {
        self.providers.push(Provider {
            name,
            create: Box::new(move || Ok(Arc::new(create()?))),
        });
        self
    }

    /// Loads settings using the same precedence as the CLI and validates the provider selection.
    /// Provider factories run only when the Gateway starts.
    pub fn load_config(
        &self,
        path: Option<&Path>,
        env: &BTreeMap<String, String>,
        cli: &CliOverrides,
    ) -> Result<GatewayConfig, ConfigError> {
        let config = config::read(path, env, cli)?;
        config.validate_with(self)?;
        Ok(config)
    }

    pub(crate) fn authentication_mode(
        &self,
        security: &SecurityConfig,
    ) -> Result<AuthenticationMode, String> {
        let mut names = BTreeSet::new();
        for provider in &self.providers {
            let name = provider.name;
            if name.trim().is_empty() || name != name.trim() || name.chars().any(char::is_control) {
                return Err("invalid authentication provider name".into());
            }
            if auth::builtin_mode(name).is_some() || !names.insert(name) {
                return Err(format!(
                    "authentication provider {name:?} is already registered"
                ));
            }
        }
        if let Some(mode) = auth::builtin_mode(&security.authentication) {
            auth::validate_config(security)?;
            return Ok(mode);
        }
        if !self
            .providers
            .iter()
            .any(|provider| provider.name == security.authentication)
        {
            return Err(format!(
                "gateway.security.authentication {:?} is not registered",
                security.authentication
            ));
        }
        if security.users.is_some() {
            return Err("gateway.security.users requires built-in password authentication".into());
        }
        Ok(AuthenticationMode::Password)
    }

    /// Validates settings and starts a Gateway with this distribution's providers.
    pub async fn start(self, config: GatewayConfig) -> Result<RunningGateway, lifecycle::RunError> {
        let mode = config.validate_with(&self)?;
        let authenticator = if auth::builtin_mode(&config.security.authentication).is_some() {
            auth::build(&config.security)?
        } else {
            let provider = self
                .providers
                .into_iter()
                .find(|provider| provider.name == config.security.authentication)
                .expect("the selected provider was validated");
            (provider.create)().map_err(|_| {
                // A provider error may contain its private configuration or credentials.
                ConfigError::Invalid(vec![format!(
                    "could not initialize authentication provider {:?}",
                    config.security.authentication
                )])
            })?
        };
        let authentication =
            crate::protocol::rest::auth::HttpAuthentication::new(mode, authenticator);
        lifecycle::start_with_authentication(config, authentication).await
    }

    /// Runs the shared CLI until shutdown. Configuration errors exit with 2 and runtime failures with 1.
    pub async fn run_cli(self) -> ExitCode {
        let cli = Cli::parse();
        let env: BTreeMap<String, String> = std::env::vars().collect();
        let overrides = CliOverrides {
            bind_address: cli.bind_address,
        };
        let config = match config::read(cli.config.as_deref(), &env, &overrides) {
            Ok(config) => config,
            Err(error) => {
                eprintln!("fluss-gateway: {error}");
                return ExitCode::from(2);
            }
        };
        observability::init_logging();
        let result = match self.start(config).await {
            Ok(gateway) => lifecycle::wait_for_shutdown(gateway).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) if error.is::<ConfigError>() => {
                eprintln!("fluss-gateway: {error}");
                ExitCode::from(2)
            }
            Err(error) => {
                log::error!("fluss-gateway failed: {error}");
                ExitCode::FAILURE
            }
        }
    }
}
