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

## Certificate Renewal

Every `security_ssl_reload_interval_ms`, 300000 (5 minutes) by default, the client reads the CA,
certificate and key files again. When their contents changed, new connections use the new files.
Open connections keep the certificates of their TLS handshake until they close, for example after
`connection_max_idle_time_ms` without reads or writes.

A failed TLS handshake also triggers this check, at most once every 10 seconds, because the server
may already use a certificate that only the new files trust, or reject the old client certificate.
The connection attempt with the failed handshake still returns `AuthenticateException`.

On Kubernetes, mount the Secret as a volume without `subPath`. Kubernetes does not update a file
mounted with `subPath`, so the client never sees the renewed certificate.

When a file is missing or invalid, the client keeps the certificates it loaded before and logs a
warning. It reads the files again at the next check.

Set `security_ssl_reload_interval_ms` to `0` to disable the periodic check. A failed TLS handshake
still triggers a check. The client checks only the configured files.
