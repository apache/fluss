---
sidebar_position: 2
---
# Configuration

## Connection Setup

```rust
use fluss::client::FlussConnection;
use fluss::config::Config;

let mut config = Config::default();
config.bootstrap_servers = "127.0.0.1:9123".to_string();

let conn = FlussConnection::new(config).await?;
```

## Connection Configurations

See the [`Config`](../api-reference.md#config) section in the API Reference for the full list of configuration options, types, and defaults.

## Writer Buffer and Retries

To limit how long a write can wait for buffer space, set these fields before opening
the connection. This example allows 128 MiB of buffered writes and waits up to two
seconds for space. The timeout does not bound the wait for a server acknowledgment.

```rust
config.writer_buffer_memory_size = 128 * 1024 * 1024;
config.writer_buffer_wait_timeout_ms = 2000;
```

Idempotent writes are enabled by default. Keep `writer_acks` at `"all"` or `"-1"`,
`writer_retries` positive and `writer_max_inflight_requests_per_bucket` between 1 and 5.
Retries of the same batch are deduplicated. Submitting the same row twice is still
two writes. For long-lived writers that may stay idle past the server's writer state
expiration window, see [Writer ID Recovery](../api-reference.md#writer-id-recovery).

## SASL Authentication

To connect to a Fluss cluster with SASL/PLAIN authentication enabled:

```rust
let mut config = Config::default();
config.bootstrap_servers = "127.0.0.1:9123".to_string();
config.security_protocol = "sasl".to_string();
config.security_sasl_mechanism = "PLAIN".to_string();
config.security_sasl_username = "admin".to_string();
config.security_sasl_password = "admin-secret".to_string();

let conn = FlussConnection::new(config).await?;
```

## TLS

To connect to a listener that the server lists in `security.ssl.enabled.listeners`:

```rust
let mut config = Config::default();
config.bootstrap_servers = "fluss.example.com:9123".to_string();
config.security_ssl_enabled = true;
// Unset uses the system trust store.
config.security_ssl_ca_path = Some("/etc/fluss/tls/ca.crt".to_string());

let conn = FlussConnection::new(config).await?;
```

The client checks that the server certificate is valid for the host name in `bootstrap_servers`
and for the host names the servers advertise. Set
`security_ssl_endpoint_identification_algorithm` to an empty string to skip this check.

A rejected certificate fails `FlussConnection::new` with `AuthenticateException`, which is not
retried. A client with TLS enabled fails the same way against a listener without TLS.

The client reads the CA, certificate and key files once, when `FlussConnection::new` runs, and
does not reload them. To use renewed certificates, create a new `FlussConnection`.

## mTLS Authentication

To authenticate with a client certificate on a listener that the server maps to `mTLS` in
`security.protocol.map`:

```rust
let mut config = Config::default();
config.bootstrap_servers = "fluss.example.com:9123".to_string();
config.security_protocol = "mTLS".to_string();
config.security_ssl_enabled = true;
config.security_ssl_ca_path = Some("/etc/fluss/tls/ca.crt".to_string());
config.security_ssl_certificate_path = Some("/etc/fluss/tls/tls.crt".to_string());
config.security_ssl_key_path = Some("/etc/fluss/tls/tls.key".to_string());

let conn = FlussConnection::new(config).await?;
```

The key file must hold one unencrypted PKCS#8 key (`BEGIN PRIVATE KEY`), as on the server. See
[PEM Files](../../../security/authentication.md#pem-files) for how to
convert other key formats and for a cert-manager example.

SASL over TLS uses `security_protocol = "sasl"` together with `security_ssl_enabled = true`.
