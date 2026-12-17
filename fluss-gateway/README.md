<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
-->

# Apache Fluss Gateway

A stateless REST gateway for Apache Fluss. It exposes REST APIs for writing to
Fluss tables and performing DDL operations, while keeping no session, cursor,
or replay state: any instance can serve any request behind a plain load
balancer.

The gateway ships as an executable. Its library target supports custom distributions.
It has its own Cargo workspace so its dependencies stay out of the `fluss-rust`
lock file and dependency inventories.

For the 1.0 preview scope and known limitations, see the
[Fluss Gateway documentation](../website/docs/gateway/index.md).

## Status

The gateway provides configuration validation, lifecycle management, request-id,
body-size and deadline middleware, and a Prometheus listener. Its REST API
currently supports:

- health, readiness, the generated OpenAPI document, and cluster discovery;
- paginated metadata reads for databases, tables, table definitions, and
  partitions;
- DDL operations to create and drop databases, create, alter, and drop tables,
  and add and drop partitions; and
- schema-aware batched append, upsert, and delete records through
  `POST /v1/clusters/{cluster}/databases/{database}/tables/{table}/records`,
  with per-entry outcomes.

The Gateway supports HTTP Basic authentication and SASL/PLAIN impersonation.
It opens connections lazily and shares them per cluster in `service` mode or
per cluster and verified user in `user` mode. See the
[security guide](../website/docs/gateway/index.md#security) for configuration.

## Custom HTTP authenticators

Depend on `fluss-gateway` by path and implement `fluss_gateway::auth::Authenticator`
with `#[async_trait::async_trait]`. In `authenticate`, use `request.basic_credentials()?`
for a username and redacted `Secret`, or inspect `method()`, `uri()` and `headers()`.
The request body stays with the handler. After verification, return
`Principal::new(name)` directly. This name identifies the caller in Gateway
access logs and serves as the Fluss authorization ID in `user` mode.
Use `Unauthenticated` for invalid credentials and `Unavailable` for provider outages.

Return one static HTTP challenge from `challenge()`, such as `Basic realm="directory"`.
The Gateway uses it for `WWW-Authenticate` on 401 and its scheme for OpenAPI.

Register the factory in your binary and set `gateway.security.authentication`
to its name, for example `directory`.

```rust
let gateway = GatewayBuilder::new()
    .register_authenticator("directory", Directory::from_env)?;
Ok(gateway.run_cli().await)
```

Only the selected factory runs, once before the listeners bind. Load provider
settings there using your own environment prefix. The shared instance must
support concurrent requests and cancellation. See [the integration test](tests/http_api.rs).

## Distribution and container

Build the host-architecture Linux binary distribution and local container
image:

```bash
just image
```

The recipe derives the Gateway version from `Cargo.toml`, uses
`docker/fluss-gateway/Dockerfile.build` to build the binary, and assembles the
image from that distribution. Set `GATEWAY_ARCH=amd64` or
`GATEWAY_ARCH=arm64` only when the selected buildx node is native for that
platform. See the
[deployment guide](../website/docs/install-deploy/deploying-gateway.md) for the
distribution layout, runtime configuration, and deployment examples.

## Prerequisites

- Rust toolchain managed by [rustup](https://rustup.rs); the workspace pins the
  channel in `rust-toolchain.toml` (stable with `rustfmt` and `clippy`)
- The declared minimum supported Rust version is 1.88, enforced by the
  `gateway-msrv` CI job
- [`just`](https://github.com/casey/just) for the recipes below

## Build and test

Run everything from this directory, or use the `just` recipes:

```bash
just build        # cargo build --all-targets
just test         # cargo test --all-targets
just test-e2e     # real Gateway + Dockerized Fluss cluster
just fmt-check    # cargo fmt --all -- --check
just clippy       # cargo clippy --all-targets -- -D warnings
just doc          # RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
just licenses     # cargo deny check licenses
just image        # build the Gateway container image
just image-smoke  # run container health and shutdown smoke tests
```

The E2E test requires Docker and a Fluss image with SASL/PLAIN impersonation.
It builds the `fluss-test-cluster` helper from `fluss-rust` and checks plaintext
and SASL connections, including writes by users with different ACLs. Set
`FLUSS_IMAGE` and `FLUSS_VERSION` to select the image. CI builds and uses
`fluss:dev` from the same source revision.

Plaintext is the default and must not carry service credentials. To use
SASL/PLAIN, configure all three options explicitly:

```yaml
gateway.cluster.default.connection.security.protocol: sasl
gateway.cluster.default.connection.service.account: gateway_svc
gateway.cluster.default.connection.service.secret: change-me
gateway.cluster.default.connection.idle-timeout: 10m
```

The MSRV can be verified locally with `cargo +1.88.0 check --all-targets`.

## CI

Gateway changes are gated by a dedicated workflow, `.github/workflows/gateway-ci.yml`
(build and tests on Linux/macOS, MSRV 1.88, license headers, dependency
licenses via `cargo-deny`, formatting, clippy, rustdoc). Gateway-only changes
are excluded from the Java CI, mirroring `fluss-rust`, and the gateway workflow
never builds the `fluss-rust` workspace. The container job builds the Gateway
against the in-tree client on native `amd64` and `arm64` runners, packages the
binary distribution, assembles the image from that distribution, and exercises
startup, health, readiness, non-root execution, configuration errors, and
SIGTERM draining.

## License enforcement

Like `fluss-rust`, the gateway carries its own license enforcement: source
headers are checked by `skywalking-eyes` (`.licenserc.yaml`) and dependency
licenses by `cargo-deny` (`deny.toml`). `LICENSE-bin` and `NOTICE-bin` are
generated from the normal Linux runtime dependency closure with
`scripts/generate_binary_license.py`; build, development, and procedural-macro
tooling is excluded because it is not linked into the distributed executable.
CI rejects drift in all three dependency records.
