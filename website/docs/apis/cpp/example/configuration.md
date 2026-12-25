---
sidebar_position: 2
---
# Configuration

## Connection Setup

```cpp
#include "fluss.hpp"

fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";

fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);

if (!result.Ok()) {
    std::cerr << "Connection failed: " << result.error_message << std::endl;
}
```

## Connection Configurations

All fields have sensible defaults. Only `bootstrap_servers` typically needs to be set.

See the [`Configuration`](../api-reference.md#configuration) section in the API Reference for the full list of configuration fields, types, and defaults.

## Writer Buffer and Retries

To limit how long a write can wait for buffer space, set these fields before opening
the connection. This example allows 128 MiB of buffered writes and waits up to two
seconds for space. The timeout does not bound the wait for a server acknowledgment.

```cpp
config.writer_buffer_memory_size = 128 * 1024 * 1024;
config.writer_buffer_wait_timeout_ms = 2000;
```

Idempotent writes are enabled by default. Keep `writer_acks` at `"all"` or `"-1"`,
`writer_retries` positive and `writer_max_inflight_requests_per_bucket` between 1 and 5.
Retries of the same batch are deduplicated. Submitting the same row twice is still
two writes.

## SASL Authentication

To connect to a Fluss cluster with SASL/PLAIN authentication enabled:

```cpp
fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
config.security_protocol = "sasl";
config.security_sasl_mechanism = "PLAIN";
config.security_sasl_username = "admin";
config.security_sasl_password = "admin-secret";

fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);
```

A service can run requests as an end user, so that Fluss applies that user's ACLs, by
setting the SASL/PLAIN authorization ID. The service still authenticates with its own
username and password, and the server must grant it the target user in
`security.sasl.listener.name.{listenerName}.plain.proxy-users`:

```cpp
fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
config.security_protocol = "sasl";
config.security_sasl_mechanism = "PLAIN";
config.security_sasl_username = "gateway";
config.security_sasl_password = "gateway-secret";
config.security_sasl_authorization_id = "alice";

fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);
```

When the authorization ID is empty, the authenticated user is used.
