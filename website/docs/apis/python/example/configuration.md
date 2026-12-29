---
sidebar_position: 2
---
# Configuration

## Connection Setup

```python
import fluss

config = fluss.Config({"bootstrap.servers": "127.0.0.1:9123"})
conn = await fluss.FlussConnection.create(config)
```

The connection also supports async context managers:

```python
async with await fluss.FlussConnection.create(config) as conn:
    ...
```

## Connection Configurations

Configuration options can be set either via dict keys in the `Config()` constructor, or via Python property setters.

See the [`Config`](../api-reference.md#config) section in the API Reference for the full list of options, their config keys, and descriptions.

## Writer Buffer and Retries

To limit how long a write can wait for buffer space, set these fields before opening
the connection. This example allows 128 MiB of buffered writes and waits up to two
seconds for space. The timeout does not bound the wait for a server acknowledgment.

```python
config.writer_buffer_memory_size = 128 * 1024 * 1024
config.writer_buffer_wait_timeout_ms = 2000
```

Idempotent writes are enabled by default. Keep `writer_acks` at `"all"` or `"-1"`,
`writer_retries` positive and `writer_max_inflight_requests_per_bucket` between 1 and 5.
Retries of the same batch are deduplicated. Submitting the same row twice is still
two writes. For long-lived writers that may stay idle past the server's writer state
expiration window, see [Writer ID Recovery](../api-reference.md#writer-id-recovery).

## SASL Authentication

To connect to a Fluss cluster with SASL/PLAIN authentication enabled:

```python
config = fluss.Config({
    "bootstrap.servers": "127.0.0.1:9123",
    "security.protocol": "sasl",
    "security.sasl.mechanism": "PLAIN",
    "security.sasl.username": "admin",
    "security.sasl.password": "admin-secret",
})
conn = await fluss.FlussConnection.create(config)
```

A service can run requests as an end user, so that Fluss applies that user's ACLs, by
setting the SASL/PLAIN authorization ID. The service still authenticates with its own
username and password, and the server must grant it the target user in
`security.sasl.listener.name.{listenerName}.plain.proxy-users`:

```python
config = fluss.Config({
    "bootstrap.servers": "127.0.0.1:9123",
    "security.protocol": "sasl",
    "security.sasl.mechanism": "PLAIN",
    "security.sasl.username": "gateway",
    "security.sasl.password": "gateway-secret",
    "security.sasl.authorization-id": "alice",
})
conn = await fluss.FlussConnection.create(config)
```

When the authorization ID is unset or empty, the authenticated user is used.

## Connection Lifecycle

Remember to close the connection when done:

```python
await conn.close()
```
